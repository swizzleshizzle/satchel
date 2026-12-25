package move

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/job"
	"satchel/internal/provider/vast"
)

// events are those of a move that works, which are the steps that can fail.
func events(t *testing.T, local bool) []string {
	w := newWorld(t)
	move := w.toVast
	if local {
		move = w.rented().toLocal
	}
	require.NoError(t, move())
	steps := slices.Clone(w.events)
	slices.Sort(steps)
	return slices.Compact(steps)
}

// Every step of a move fails in turn, for good. Whatever happens, the session is
// in one piece.
func TestEveryStepFailingLeavesOneCopy(t *testing.T) {
	refused := errors.New("this step fails")
	// after is where the session is when a step fails only once the lease moved.
	for _, local := range []bool{false, true} {
		before, after := "local", "vast:7"
		if local {
			before, after = after, before
		}
		steps := events(t, local)
		if !local {
			require.Subset(t, steps, []string{"pause " + home, "readFile " + home, "mint"})
		}
		// What a move that works never does is added where it happens.
		cases := map[string][]string{}
		for _, step := range steps {
			cases[step] = []string{step}
		}
		if local {
			cases["destroy "+home] = []string{"destroy 7"}
			cases["destroy and lease"] = []string{"destroy 7", "lease local"}
		} else {
			// The agent here does not come back from the pause, so it needs a key.
			cases["rekey"] = []string{arriving + " restore", "lose " + home, "rekey " + home}
			cases["unpause"] = []string{arriving + " restore", "unpause " + home}
			cases["list"] = []string{"unclear", "list"}
			cases["destroy in a rollback"] = []string{arriving + " restore", "destroy 7"}
			cases["destroy and lease in a rollback"] = []string{"half a lease", "lease local", "destroy 7"}
		}
		for step, failing := range cases {
			t.Run(before+" "+step, func(t *testing.T) {
				w := newWorld(t)
				move := w.toVast
				if local {
					move = w.rented().toLocal
				}
				for _, event := range failing {
					switch {
					case event == "create":
						// The machine is rented by then, which the provider can only call unclear.
						w.fail(event, vast.ErrCreateUnclear)
					case event == "unclear":
						w.fail("create 1", vast.ErrCreateUnclear)
					case event == "half a lease":
						w.on["lease vast:7"] = func(context.Context) error {
							w.mu.Lock()
							defer w.mu.Unlock()
							w.replicas = [2]string{"vast:7", "vast:7"}
							return refused
						}
					case strings.HasPrefix(event, "lose "):
						w.on["pause "+home] = func(context.Context) error {
							w.mu.Lock()
							defer w.mu.Unlock()
							delete(w.devices, home)
							w.containers[home].node = ""
							return nil
						}
					default:
						w.fail(event, refused)
					}
				}
				started := w.clock()
				err := move()
				holder := w.holder()
				// Nothing but what is waited out for an outage takes long, and that
				// is not waited for twice over.
				took := w.clock().Sub(started)
				assert.Less(t, took, 2*persistFor+5*time.Minute, "the time that passed")
				if !slices.ContainsFunc(failing, waitedFor) {
					assert.Less(t, took, 5*time.Minute, "the time that passed")
				}
				require.Contains(t, []string{before, after}, holder)
				if holder == before && err == nil {
					t.Fatal("nothing moved and nothing was said")
				}
				switch {
				case step == "unpause":
					// Left paused, and said how to set it going.
					assert.ErrorContains(t, err, "unpause "+home)
					return
				case step == "destroy and lease in a rollback":
					// Two writes are owed; the next command makes them.
					assert.FileExists(t, note(w))
					assert.Contains(t, lastLine(err), "satchel destroy 7")
					return
				case step == "rekey":
					// Without a key the agent here cannot be reached, which is said.
					assert.ErrorContains(t, err, "reconnect the agent")
					assert.ErrorContains(t, err, "satchel run demo")
					return
				// A job that cannot be started is said to be stopped.
				case step == home+" resume" && local, step == arriving+" resume" && err != nil:
					w.ran = false
					assert.ErrorContains(t, err, "satchel run demo")
				}
				w.oneCopy(err, holder)
			})
		}
	}
}

func TestCtrlCBeforeTheLeaseMovesBackHomeKeepsTheHost(t *testing.T) {
	for _, step := range []string{home + " stop", home + " wait ready", arriving + " wait idle", arriving + " wait ready"} {
		w := newWorld(t).rented()
		ctx, cancel := context.WithCancel(context.Background())
		done := false
		w.on[step] = func(context.Context) error {
			if done {
				return nil
			}
			done = true
			cancel()
			return ctx.Err()
		}
		err := w.m.ToLocal(ctx, "demo")
		require.ErrorIs(t, err, context.Canceled, step)
		w.oneCopy(err, "vast:7")
		w.hasNot("destroy 7")
	}
}

func TestAnUnreachableHostIsNotMovedFrom(t *testing.T) {
	w := newWorld(t).rented()
	w.cutOff(time.Hour)
	err := w.toLocal()
	require.Error(t, err)
	w.oneCopy(err, "vast:7")
	w.hasNot(home+" stop", "destroy 7", "create container "+home+" as "+arriving)
}

// A host that dies while it restores is not waited for until the restore's own
// limit.
func TestAHostThatDiesDuringTheRestoreIsNoticed(t *testing.T) {
	for _, step := range []string{arriving + " configure", arriving + " wait ready", arriving + " secrets"} {
		w := newWorld(t)
		w.on[step] = func(ctx context.Context) error {
			w.mu.Lock()
			w.status = "offline"
			w.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(3 * time.Second):
				return errors.New("still waiting")
			}
		}
		err := w.toVast()
		assert.ErrorContains(t, err, "instance 7 is offline", step)
		w.oneCopy(err, "local")
	}
}

func TestTheRestoredSnapshotIsTheOneSaved(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		move, want := w.toVast, "local"
		if local {
			move, want = w.rented().toLocal, "vast:7"
		}
		w.restoredAs = "older"
		err := move()
		require.ErrorContains(t, err, `"older"`)
		w.oneCopy(err, want)
	}
}

func TestAStopTimeoutSaysThatTheJobWillProbablyExit(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		move := w.toVast
		if local {
			move = w.rented().toLocal
		}
		w.fail(home+" stop", job.ErrStopTimeout)
		err := move()
		assert.ErrorContains(t, err, "probably still exit")
		assert.ErrorContains(t, err, "satchel run demo")
	}
}

func TestAMissingSecretCopyIsSaid(t *testing.T) {
	w := newWorld(t).rented()
	w.m.Cfg.SecretFiles = append(w.m.Cfg.SecretFiles, "/root/.netrc")
	require.NoError(t, w.toLocal())
	assert.Contains(t, w.log.String(), "No copy of /root/.netrc is kept here")
}

func TestOffersAreSearchedAgainAfterALongSave(t *testing.T) {
	for saving, searches := range map[time.Duration]int{time.Minute: 1, 11 * time.Minute: 2} {
		w := newWorld(t)
		w.on[home+" wait ready"] = func(context.Context) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.now = w.now.Add(saving)
			return nil
		}
		require.NoError(t, w.toVast())
		assert.Equal(t, searches, w.count("search"), saving)
		w.inOrder(home+" wait ready", "pause "+home)
	}
}

func TestTheCPUWarningOutlivesAFailedHandOver(t *testing.T) {
	w := newWorld(t)
	w.facts[arriving] = w.facts[home]
	f := w.facts[arriving]
	f.CPUFlags = []string{"avx", "avx2"}
	w.facts[arriving] = f
	w.fail("remove "+home, errors.New("no"))
	require.Error(t, w.toVast())
	assert.Contains(t, w.log.String(), "has avx2")
}

func TestNoLinkToTheBinaryLeavesOneCopy(t *testing.T) {
	w := newWorld(t)
	w.m.Program = func(context.Context) (Program, error) { return Program{}, errors.New("no link") }
	err := w.toVast()
	require.ErrorContains(t, err, "no link")
	w.oneCopy(err, "local")
}

// A promote that fails for good leaves the other name, which the error gives.
func TestAFailedPromoteSaysWhichNameAnswers(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" promote "+home, errors.New("rename refused"))
	err := w.toVast()
	require.ErrorContains(t, err, "answers as "+arriving)
	w.oneCopy(err, "vast:7")
}

// waitedFor reports a step that is tried for as long as an outage may last.
func waitedFor(event string) bool {
	for _, part := range []string{"delete ", "destroy", "lease", "promote", "resume", "rekey", "list", "unclear", "create", "mint"} {
		if strings.Contains(event, part) {
			return true
		}
	}
	return false
}
