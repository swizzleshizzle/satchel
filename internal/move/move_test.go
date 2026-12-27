package move

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compat"
	"satchel/internal/compute"
	"satchel/internal/job"
	"satchel/internal/session"
	"satchel/internal/store"
)

func TestToVastHappyPathOrder(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{
		home + " facts", "readFile " + home, "search", "room",
		home + " configure", home + " stop", home + " snapshot", home + " wait ready", "confirm",
		"readFile " + home, "pause " + home,
		"delete " + arriving, "mint", "binURL", "create 1", "create",
		arriving + " wait idle", arriving + " configure", arriving + " restore", arriving + " wait ready", arriving + " secrets",
		"lease vast:7",
		arriving + " resume", arriving + " facts", "delete " + home, "delete ID n-home", "remove " + home, arriving + " promote " + home,
	}, w.events)
	assert.Equal(t, "vast:7", w.holder())

	r := w.requests[0]
	assert.Equal(t, image, r.Image)
	assert.Equal(t, 100, r.DiskGB)
	assert.Equal(t, compute.StartScript("cafe"), r.Script)
	assert.Regexp(t, `^satchel-demo-[0-9a-f]{8}$`, r.Label)
	secret := r.Env["SATCHEL_PROOF"]
	assert.Regexp(t, "^satchel-proof-[0-9a-f]{64}$", secret)
	assert.Equal(t, map[string]string{"SATCHEL_BIN_URL": binLink, "TS_AUTHKEY": mintedKey, "SATCHEL_PROOF": secret,
		"SATCHEL_SESSION": "demo", "SATCHEL_HOSTNAME": arriving}, r.Env)
	assert.False(t, w.settings[arriving].NewSession)
	assert.Equal(t, image, w.settings[arriving].BaseImage)

	out := w.log.String()
	for _, line := range []string{
		"Changes made on this machine after this point will not move. Only the job started with 'satchel run' restarts after the move.",
		"$0.500/hr including 100 GB of disk", "$0.010/GB (about $0.03 for this snapshot)", "3.0 GB",
		"ssh root@" + home,
	} {
		assert.Contains(t, out, line)
	}
}

func TestToVastJobWontStop(t *testing.T) {
	w := newWorld(t)
	w.fail(home+" stop", job.ErrStopTimeout)
	err := w.toVast()
	require.ErrorIs(t, err, job.ErrStopTimeout)
	assert.ErrorContains(t, err, "asked to stop but didn't exit in time")
	w.hasNot(home+" snapshot", "pause "+home, "create", "mint", home+" resume")
	assert.Equal(t, "local", w.holder())
}

// A stop that fails otherwise may have stopped the job all the same.
func TestAStopThatFailsOtherwiseResumesTheJob(t *testing.T) {
	for _, running := range []bool{true, false} {
		w := newWorld(t)
		if !running {
			w.idle()
		}
		w.fail(home+" stop", context.Canceled)
		require.Error(t, w.toVast())
		assert.Equal(t, running, w.count(home+" resume") == 1)
		w.hasNot("pause "+home, "create")
	}
}

// rolledBack checks what any failure after the pause must leave.
func (w *world) rolledBack() {
	w.t.Helper()
	w.has("destroy 7", "delete "+arriving, "unpause "+home)
	w.inOrder("unpause "+home, home+" resume")
	w.hasNot("remove "+home, "lease vast:7")
	assert.Equal(w.t, "local", w.holder())
}

func TestToVastRestoreFailsRollsBack(t *testing.T) {
	w := newWorld(t)
	broken := errors.New("disk full on the host")
	w.fail(arriving+" wait ready", broken)
	err := w.toVast()
	require.ErrorIs(t, err, broken)
	assert.ErrorContains(t, err, "restore on the rented machine")
	w.rolledBack()
}

func TestEveryFailureAfterThePauseRollsBack(t *testing.T) {
	for _, step := range []string{arriving + " configure", arriving + " restore", arriving + " secrets"} {
		w := newWorld(t)
		w.fail(step, errors.New("no"))
		require.Error(t, w.toVast())
		w.rolledBack()
	}
}

func TestSafeRequestsAreTriedAgain(t *testing.T) {
	w := newWorld(t)
	for _, step := range []string{home + " facts", arriving + " configure", arriving + " secrets"} {
		failed := false
		w.on[step] = func(context.Context) error {
			if failed {
				return nil
			}
			failed = true
			return errors.New("connection lost")
		}
	}
	require.NoError(t, w.toVast())
}

func TestToVastInstanceNeverBoots(t *testing.T) {
	t.Run("the wait times out", func(t *testing.T) {
		w := newWorld(t)
		w.fail(arriving+" wait idle", context.DeadlineExceeded)
		require.ErrorIs(t, w.toVast(), context.DeadlineExceeded)
		w.rolledBack()
	})
	t.Run("the instance has exited", func(t *testing.T) {
		w := newWorld(t)
		w.status = "exited"
		w.on[arriving+" wait idle"] = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("still waiting")
			}
		}
		assert.ErrorContains(t, w.toVast(), "instance 7 is exited")
		w.rolledBack()
	})
}

func TestToVastNoOffers(t *testing.T) {
	w := newWorld(t)
	w.offers = nil
	err := w.toVast()
	assert.ErrorContains(t, err, "CUDA 12.4")
	assert.ErrorContains(t, err, "610 to 899")
	w.hasNot(home+" stop", "pause "+home, "create", "unpause "+home)
}

func TestToVastNeedsRoomForReturn(t *testing.T) {
	w := newWorld(t)
	w.room = 5e8
	assert.ErrorContains(t, w.toVast(), "0.5 GB")
	w.hasNot(home+" stop", "pause "+home, "create")
}

func TestToVastRefusals(t *testing.T) {
	for name, spoil := range map[string]func(w *world){
		"not leased here": func(w *world) { w.setHolder("vast:9") },
		"not running":     func(w *world) { w.images = map[string]string{home: "exited"} },
		"no s3 replica":   func(w *world) { w.m.Cfg.Replicas = w.m.Cfg.Replicas[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			spoil(w)
			require.Error(t, w.toVast())
			w.hasNot(home+" stop", "create")
		})
	}
}

func TestToVastSkipsUnsupportedGPU(t *testing.T) {
	w := newWorld(t)
	w.offers = []compute.Offer{offer(1, 1200), offer(2, 890)}
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{"2"}, w.offerIDs)
}

func TestToVastOfferGone(t *testing.T) {
	w := newWorld(t)
	w.fail("create 1", compute.ErrOfferGone)
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{"1", "2"}, w.offerIDs)
	assert.Equal(t, w.requests[0].Label, w.requests[1].Label)
}

func TestToVastGivesUpAfterFiveGoneOffers(t *testing.T) {
	w := newWorld(t)
	w.offers = nil
	for id := 1; id <= 7; id++ {
		w.offers = append(w.offers, offer(id, 890))
		w.fail(fmt.Sprintf("create %d", id), compute.ErrOfferGone)
	}
	require.ErrorIs(t, w.toVast(), compute.ErrOfferGone)
	assert.Len(t, w.offerIDs, 5)
	w.has("unpause "+home, home+" resume")
}

func TestJobResumedOnlyIfItWasRunning(t *testing.T) {
	for name, broken := range map[string]error{"success": nil, "rollback": errors.New("no")} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t).idle()
			if broken != nil {
				w.fail(arriving+" restore", broken)
			}
			assert.ErrorIs(t, w.toVast(), broken)
			w.hasNot(home+" resume", arriving+" resume")
		})
	}
}

func TestToVastCancelRollsBack(t *testing.T) {
	w := newWorld(t)
	ctx, cancel := context.WithCancel(context.Background())
	w.on[arriving+" wait ready"] = func(context.Context) error {
		cancel()
		return ctx.Err()
	}
	for _, step := range []string{"destroy 7", "unpause " + home, home + " resume"} {
		w.on[step] = func(ctx context.Context) error { return ctx.Err() }
	}
	err := w.m.ToVast(ctx, "demo", compute.Need{})
	require.ErrorIs(t, err, context.Canceled)
	assert.NotContains(t, err.Error(), "not complete")
	w.rolledBack()
}

// A Ctrl-C while the machine is being rented must not leave its ID unknown.
func TestCancelDuringCreateDestroysWhatWasRented(t *testing.T) {
	w := newWorld(t)
	ctx, cancel := context.WithCancel(context.Background())
	w.on["create"] = func(creating context.Context) error {
		cancel()
		return creating.Err()
	}
	require.ErrorIs(t, w.m.ToVast(ctx, "demo", compute.Need{}), context.Canceled)
	w.has("destroy 7", "unpause "+home, home+" resume")
	w.hasNot(arriving + " wait idle")
}

func TestRollbackRetriesDestroy(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	unpaused := make(chan struct{})
	w.on["unpause "+home] = func(context.Context) error {
		close(unpaused)
		return nil
	}
	tries := 0
	w.on["destroy 7"] = func(context.Context) error {
		if tries++; tries < 3 {
			// Returns only once the container here is back, so the test hangs
			// and fails if that waited for this.
			select {
			case <-unpaused:
			case <-time.After(5 * time.Second):
				t.Error("the unpause waits for the destroy")
			}
			return errors.New("network down")
		}
		return nil
	}
	err := w.toVast()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not complete")
	assert.Equal(t, 3, w.count("destroy 7"))
}

func TestAMachineThatCannotBeDestroyedIsNamed(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	var waited time.Duration
	var mu sync.Mutex
	tries := 0
	w.on["destroy 7"] = func(context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		// What was waited for the machine to start does not count.
		if tries++; tries == 1 {
			waited = 0
		}
		return errors.New("network down")
	}
	w.m.Sleep = func(_ context.Context, d time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		waited += d
		return nil
	}
	err := w.toVast()
	assert.ErrorContains(t, err, "Instance 7 may still be billing")
	mu.Lock()
	defer mu.Unlock()
	assert.GreaterOrEqual(t, waited, 30*time.Minute)
	assert.Less(t, waited, 33*time.Minute)
	w.has(home + " resume")
}

func TestToVastUnclearCreate(t *testing.T) {
	w := newWorld(t)
	w.fail("create 1", fmt.Errorf("%w: %w", compute.ErrCreateUnclear, compute.ErrAuth))
	lists := 0
	w.on["list"] = func(context.Context) error {
		if lists++; lists == 2 {
			w.boot(w.requests[0])
			w.mu.Lock()
			defer w.mu.Unlock()
			w.instances["3"], w.labels["3"] = &machine{id: "other"}, "satchel-demo-00000000"
			w.instances["4"], w.labels["4"] = &machine{id: "mine"}, "mine"
		}
		return nil
	}
	require.ErrorIs(t, w.toVast(), compute.ErrCreateUnclear)
	assert.Equal(t, 1, w.count("destroy 7"))
	w.hasNot("destroy 3", "destroy 4", "create 2")
	w.has("unpause "+home, home+" resume")
}

func TestAnUnclearCreateThatNeverShowsIsSaid(t *testing.T) {
	w := newWorld(t)
	w.fail("create 1", compute.ErrCreateUnclear)
	err := w.toVast()
	require.Error(t, err)
	assert.Equal(t, 13, w.count("list")) // every 10 s for 2 minutes
	assert.Contains(t, w.log.String()+fmt.Sprint(err), "no machine labelled "+w.requests[0].Label)
}

func TestRollbackRekeysExpiredNode(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	w.on["unpause "+home] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.devices, home)
		return nil
	}
	require.Error(t, w.toVast())
	w.inOrder("unpause "+home, "delete "+home, "mint", "rekey "+home, home+" resume")
}

func TestAContainerThatStaysPausedIsNotReconnected(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	w.on["unpause "+home] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.devices, home)
		return errors.New("daemon gone")
	}
	err := w.toVast()
	assert.ErrorContains(t, err, "DOCKER_HOST=unix:///var/run/docker.sock /usr/bin/docker unpause "+home)
	w.hasNot("delete "+home, "rekey "+home)
}

func TestABusyAgentIsWaitedForBeforeTheResume(t *testing.T) {
	w := newWorld(t)
	w.fail(home+" wait ready", errors.New("no"))
	tries := 0
	w.on[home+" resume"] = func(context.Context) error {
		if tries++; tries < 20 {
			return agent.ErrBusy
		}
		return job.ErrRunning
	}
	err := w.toVast()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not complete")
}

func TestToVastPromoteFails(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" promote "+home, errors.New("no answer"))
	err := w.toVast()
	require.Error(t, err)
	assert.ErrorContains(t, err, arriving)
	assert.ErrorContains(t, err, "instance 7")
	w.hasNot("destroy 7", "unpause "+home, home+" resume")
	w.has(arriving + " resume")
	assert.Equal(t, "vast:7", w.holder())
}

func TestAFailedLeaseWriteIsUndone(t *testing.T) {
	w := newWorld(t)
	w.on["lease vast:7"] = func(context.Context) error {
		// One replica has it, another could not be written.
		w.mu.Lock()
		defer w.mu.Unlock()
		w.replicas[1] = "vast:7"
		w.replicas[0] = "vast:7"
		return errors.New("replica unreachable")
	}
	require.Error(t, w.toVast())
	w.inOrder("lease vast:7", "lease local")
	w.has("destroy 7", "unpause "+home)
	assert.Equal(t, "local", w.holder())
}

func TestALeaseTakenByAnotherIsLeftAlone(t *testing.T) {
	w := newWorld(t)
	w.fail("lease vast:7", session.ErrLeased)
	require.ErrorIs(t, w.toVast(), session.ErrLeased)
	w.hasNot("lease local")
}

func TestCPUWarning(t *testing.T) {
	w := newWorld(t)
	w.facts[arriving] = compat.Facts{CPUFlags: []string{"avx", "avx2"}}
	require.NoError(t, w.toVast())
	assert.Contains(t, w.log.String(), "This host's CPU has avx2, which your home machine lacks. "+
		"Packages compiled here may crash after you move back.")

	w = newWorld(t).rented()
	w.facts[home] = compat.Facts{CPUFlags: []string{"avx", "avx2"}}
	require.NoError(t, w.toLocal())
	out := w.log.String()
	assert.Less(t, strings.Index(out, "has avx2"), strings.Index(out, "Stopping the job"))
}

// lost is a terminal that goes away after one write.
type lost struct{ writes int }

func (l *lost) Write(p []byte) (int, error) {
	if l.writes++; l.writes > 1 {
		return 0, syscall.EPIPE
	}
	return len(p), nil
}

func TestMoveSurvivesLostTerminal(t *testing.T) {
	w := newWorld(t)
	var file bytes.Buffer
	terminal := &lost{}
	w.m.Log = NewLog(&file, terminal)
	require.NoError(t, w.m.ToVast(context.Background(), "demo", compute.Need{}))
	assert.Greater(t, terminal.writes, 2)
	for _, line := range []string{"Searching", "Stopping the job", "Saving", "Renting", "Waiting for", "Restoring", "now runs on"} {
		assert.Contains(t, file.String(), line)
	}
}

func TestHostGetsOnlyS3Replicas(t *testing.T) {
	names := func(s agent.Settings) (all []string) {
		for _, r := range s.Replicas {
			all = append(all, r.Name)
		}
		return all
	}
	w := newWorld(t)
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{"r2"}, names(w.settings[arriving]))

	w = newWorld(t).rented()
	require.NoError(t, w.toLocal())
	assert.Equal(t, []string{"local", "r2"}, names(w.settings[arriving]))
}

// An agent that is not told of them would save them.
func TestEveryAgentIsToldTheSecretFiles(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		move := w.toVast
		if local {
			move = w.rented().toLocal
		}
		w.m.Cfg.SecretFiles = append(w.m.Cfg.SecretFiles, "/work/.env")
		require.NoError(t, move())
		for _, name := range []string{home, arriving} {
			assert.Equal(t, w.m.Cfg.SecretFiles, w.settings[name].SecretFiles, name)
		}
	}
}

func TestSecretsNeverInCreateRequest(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, w.toVast())
	sent := fmt.Sprintf("%+v", w.requests)
	for _, secret := range []string{secretBytes, s3Secret, "access-KEY"} {
		assert.NotContains(t, sent, secret)
	}
	assert.Equal(t, secretBytes, string(w.pushed[arriving][0].Data))
}

// The copy kept here has to bring back the file as it was.
func TestSecretsComeHomeWithTheirOwner(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, w.toVast())
	kept, err := w.m.cachedSecrets("demo")
	require.NoError(t, err)
	want := secretFiles{{Path: "/root/.claude/.credentials.json", Mode: 0o600, Data: []byte(secretBytes), UID: 1000, GID: 1001}}
	assert.Equal(t, want, kept)

	w = newWorld(t).rented()
	require.NoError(t, writeSecrets(w.m.secretsPath("demo"), want))
	require.NoError(t, w.toLocal())
	assert.Equal(t, []agent.SecretFile(want), w.pushed[arriving])
	assert.Equal(t, "local", w.settings[arriving].Holder, "which is what keeps them on disk")
}

func TestToLocalHappyPath(t *testing.T) {
	w := newWorld(t).rented()
	require.NoError(t, w.toLocal())
	assert.Equal(t, []string{
		"checkImage", home + " facts", home + " configure", home + " fetch",
		home + " stop", home + " fetch", home + " snapshot", home + " wait ready", "confirm",
		"create container " + home + " as " + arriving,
		arriving + " wait idle", arriving + " configure", arriving + " restore", arriving + " wait ready", arriving + " secrets",
		"lease local",
		"destroy 7", "delete ID n-rental", arriving + " resume", "delete " + home, arriving + " promote " + home,
	}, w.events)
	assert.Equal(t, "local", w.holder())
	assert.Equal(t, secretBytes, string(w.pushed[arriving][0].Data))
	assert.Contains(t, w.log.String(), "Changes made on the rented host after this point will not move.")
	assert.Contains(t, w.log.String(), "ssh root@"+home)
}

func TestToLocalSaysThatCopiesWereLeftOut(t *testing.T) {
	w := newWorld(t).rented()
	w.leftOut = 100e9
	require.NoError(t, w.toLocal())
	for _, want := range []string{"safe in the replica they came from", "`satchel snapshot demo` and a move away can be refused",
		"needs 100.0 GB free beside", "`satchel check demo`"} {
		assert.Contains(t, w.log.String(), want)
	}
	assert.Contains(t, LeftOut("demo", 1), " 0.1 GB of them", "a little is not nothing")
}

// Nothing is paid for a machine that the session cannot be restored on.
func TestToVastRefusesADiskThatIsTooSmall(t *testing.T) {
	w := newWorld(t)
	w.size = 100<<30 + 1
	err := w.toVast()
	assert.ErrorContains(t, err, "disk_gb")
	assert.ErrorContains(t, err, "more than 101")
	assert.ErrorContains(t, err, "--disk")
	assert.Empty(t, w.requests)
	w.hasNot("pause " + home)
	w.oneCopy(err, "local")

	w = newWorld(t)
	w.size = 100 << 30 // whether it fits beside the image is not known
	require.NoError(t, w.toVast())
}

func TestToLocalStorageFull(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(home+" wait ready", &store.LimitError{Replica: "r2", Used: 9, Limit: 9, Size: 1})
	err := w.toLocal()
	require.ErrorIs(t, err, store.ErrStorageLimit)
	assert.ErrorContains(t, err, "LimitGB")
	assert.ErrorContains(t, err, "safe on the rented machine")
	assert.Contains(t, w.log.String(), "still billing")
	w.has(home + " resume")
	w.hasNot("destroy 7", "create container "+home+" as "+arriving)
}

func TestToLocalFailureKeepsRemote(t *testing.T) {
	for _, step := range []string{arriving + " wait ready", "lease local", arriving + " secrets"} {
		w := newWorld(t).rented()
		w.fail(step, errors.New("no"))
		require.Error(t, w.toLocal())
		w.has("remove "+home, "delete "+arriving, home+" resume")
		w.hasNot("destroy 7", "delete "+home)
		assert.Equal(t, "vast:7", w.holder())
	}
}

// What would make the move fail here is found before the remote job is stopped.
func TestToLocalRefuses(t *testing.T) {
	for name, spoil := range map[string]func(w *world){
		"leased here":        func(w *world) { w.setHolder("local") },
		"a container exists": func(w *world) { w.containers[home] = &machine{id: "old"} },
		"an unknown image":   func(w *world) { w.m.Cfg.BaseImage = "other:1" },
		"the image fails":    func(w *world) { w.fail("checkImage", errors.New("no such image")) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t).rented()
			spoil(w)
			require.Error(t, w.toLocal())
			w.hasNot(home+" stop", "remove "+home, "destroy 7")
		})
	}
	w := newWorld(t).rented()
	w.m.Cfg.BaseImage, w.m.Image = "other:1", image
	require.NoError(t, w.toLocal(), "an image the user names is trusted")
}

func TestStrayRentals(t *testing.T) {
	w := newWorld(t)
	w.setHolder("vast:1")
	all := []compute.Instance{
		{ID: "1", Label: "satchel-demo-11111111", DPH: 1}, {ID: "2", Label: "satchel-demo-22222222", DPH: 0.25},
		{ID: "3", Label: "somebody-elses", DPH: 1},
	}
	for _, in := range all {
		w.instances[in.ID], w.labels[in.ID] = &machine{}, in.Label
	}
	held, err := Held(context.Background(), []string{"demo"}, w.m.Leases)
	require.NoError(t, err)
	var warned bytes.Buffer
	WarnStrays(&warned, all, held)
	assert.Equal(t, "WARNING: rented machine 2 (satchel-demo-22222222, $0.250/hr) belongs to no session and is still billing: `satchel destroy 2` ends it\n",
		warned.String())

	assert.ErrorContains(t, w.m.DestroyStray(context.Background(), "1", held, false), `session "demo" runs on instance 1`)
	assert.ErrorContains(t, w.m.DestroyStray(context.Background(), "3", held, false), "not rented by satchel")
	assert.ErrorContains(t, w.m.DestroyStray(context.Background(), "9", held, false), "no instance 9")
	w.hasNot("destroy 1", "destroy 3", "destroy 9")
	require.NoError(t, w.m.DestroyStray(context.Background(), "2", held, false))
	w.has("destroy 2")
}

type unreadableLeases struct{ Leases }

func (unreadableLeases) Get(context.Context, string) (session.Lease, error) {
	return session.Lease{}, errors.New("replica unreachable")
}

func TestHeldKeepsEverySession(t *testing.T) {
	w := newWorld(t)
	w.setHolder("vast:1")
	held, err := Held(context.Background(), []string{"demo", "other"}, w.m.Leases)
	require.NoError(t, err)
	assert.Equal(t, map[string][]string{"1": {"demo", "other"}}, held)
}

func TestHeldFailsWhenALeaseCannotBeRead(t *testing.T) {
	_, err := Held(context.Background(), []string{"demo"}, unreadableLeases{})
	assert.Error(t, err)
}

// Deleted here, it is not to come back by way of the copy.
func TestASecretDeletedHereIsNotPushed(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, writeSecrets(w.m.secretsPath("demo"),
		secretFiles{{Path: "/root/.claude/.credentials.json", Data: []byte(secretBytes)}}))
	w.m.Runtime = empty{docker{w}}
	require.NoError(t, w.toVast())
	assert.Empty(t, w.pushed[arriving])
	assert.Contains(t, w.log.String(), "/root/.claude/.credentials.json is not in the session")
	kept, err := w.m.cachedSecrets("demo")
	require.NoError(t, err)
	assert.Empty(t, kept)
}

func TestSecretSizesAreCheckedBeforeAnythingIsStopped(t *testing.T) {
	w := newWorld(t)
	w.secret = make([]byte, agent.MaxSecretSize+1)
	err := w.toVast()
	require.ErrorContains(t, err, "nothing was changed")
	assert.ErrorContains(t, err, "/root/.claude/.credentials.json")
	w.hasNot(home+" stop", "search", "create 1")
}

// The machine is destroyed after the move, and with it whatever is only there.
func TestSecretsMadeOnTheHostComeHome(t *testing.T) {
	const login, env, gone = "/root/.claude/.credentials.json", "/work/.env", "/root/.netrc"
	w := newWorld(t).rented()
	w.m.Cfg.SecretFiles = []string{login, env, gone, "/root/never"}
	old := secretFiles{
		{Path: login, Mode: 0o600, Data: []byte("old"), UID: 1000, GID: 1001},
		{Path: gone, Mode: 0o600, Data: []byte("kept"), UID: 5, GID: 5},
	}
	require.NoError(t, writeSecrets(w.m.secretsPath("demo"), old))
	w.onHost = append(w.onHost, agent.SecretFile{Path: "/root/.bashrc", Data: []byte("planted")})
	// The job changes one more until it has stopped.
	w.on[home+" stop"] = func(context.Context) error {
		w.onHost = append(w.onHost, agent.SecretFile{Path: env, Mode: 0o600, Data: []byte("made there"), UID: 7, GID: 8})
		return nil
	}
	require.NoError(t, w.toLocal())
	want := []agent.SecretFile{
		{Path: login, Mode: 0o600, Data: []byte(secretBytes), UID: 1000, GID: 1001}, // whose it was
		{Path: env, Mode: 0o600, Data: []byte("made there"), UID: 7, GID: 8},
		old[1],
	}
	assert.Equal(t, want, w.pushed[arriving], "and nothing that is not listed")
	kept, err := w.m.cachedSecrets("demo")
	require.NoError(t, err)
	assert.Equal(t, want, []agent.SecretFile(kept))
	assert.Equal(t, 1, strings.Count(w.log.String(), gone+" is not on the rented machine"))
}

func TestASecretThatCannotBeFetchedStopsTheMove(t *testing.T) {
	refused := errors.New(`secret file "/work/.env": larger than 1048576 bytes`)
	w := newWorld(t).rented()
	w.fail(home+" fetch", refused)
	err := w.toLocal()
	require.ErrorContains(t, err, "nothing was changed")
	assert.ErrorContains(t, err, "/work/.env")
	w.hasNot(home+" stop", home+" snapshot", "destroy 7")
	w.oneCopy(err, "vast:7")

	// The job may have made it so just before it stopped.
	w = newWorld(t).rented()
	w.on[home+" fetch"] = func(context.Context) error {
		if w.count(home+" stop") > 0 {
			return refused
		}
		return nil
	}
	err = w.toLocal()
	require.ErrorContains(t, err, "/work/.env")
	w.hasNot(home+" snapshot", "destroy 7")
	w.oneCopy(err, "vast:7")
}

type empty struct{ docker }

func (empty) ReadFile(context.Context, string, string) ([]byte, bool, error) { return nil, false, nil }

// linked is a local folder that can hand out links.
type linked struct{ *backend.Local }

func (linked) PresignGet(_ context.Context, name string, ttl time.Duration) (string, error) {
	return fmt.Sprintf("link to %s for %s", name, ttl), nil
}

func (l linked) GetSized(ctx context.Context, name string, size int64) ([]byte, error) {
	data, err := l.Get(ctx, name)
	if err == nil && int64(len(data)) != size {
		return nil, backend.ErrOtherSize
	}
	return data, err
}

// What other parts put into their errors is not passed on.
func TestKeysAndLinksAreScrubbedFromErrors(t *testing.T) {
	w := newWorld(t)
	broken := fmt.Errorf("refused: %s %s %s tskey-auth-OTHER", mintedKey, binLink, s3Secret)
	w.fail("create 1", broken)
	err := w.toVast() // checks the usual secrets
	require.ErrorIs(t, err, broken)
	assert.NotContains(t, err.Error()+w.log.String(), "tskey-auth-OTHER")
}

func TestToLocalGoesOnWhileTheDestroyIsRetried(t *testing.T) {
	w := newWorld(t).rented()
	resumed := make(chan struct{})
	w.on[arriving+" resume"] = func(context.Context) error {
		close(resumed)
		return nil
	}
	tries := 0
	w.on["destroy 7"] = func(context.Context) error {
		switch tries++; tries {
		case 1:
			return errors.New("network down")
		case 2:
			select {
			case <-resumed:
			case <-time.After(5 * time.Second):
				t.Error("the job waits for the destroy")
			}
		}
		return nil
	}
	require.NoError(t, w.toLocal())
	assert.Equal(t, 2, w.count("destroy 7"))
}

func TestToLocalPromoteFails(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(arriving+" promote "+home, errors.New("no answer"))
	err := w.toLocal()
	assert.ErrorContains(t, err, "answers as "+arriving)
	w.has("destroy 7", arriving+" resume")
	w.hasNot("remove "+home, home+" resume")
	assert.Equal(t, "local", w.holder())
}
