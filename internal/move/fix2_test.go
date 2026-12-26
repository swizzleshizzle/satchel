package move

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/compute"
)

var broken = errors.New("broken")

// stuckRollback is a move to vast whose lease write fails part way and cannot be
// taken back, and whose machine cannot be destroyed.
func stuckRollback(t *testing.T) (*world, error) {
	w := newWorld(t)
	w.on["lease vast:7"] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.replicas = [2]string{"vast:7", "vast:7"}
		return broken
	}
	w.fail("lease local", broken)
	w.fail("destroy 7", broken)
	err := w.toVast()
	require.Error(t, err)
	return w, err
}

func lastLine(err error) string {
	if err == nil {
		return ""
	}
	lines := strings.Split(err.Error(), "\n")
	return lines[len(lines)-1]
}

func note(w *world) string { return filepath.Join(w.m.UndoneDir, "demo") }

// NB1: a job run on the host while a replica may say local ends in two copies.
func TestAStrandedMoveHomeOffersNoRunOnTheHost(t *testing.T) {
	w := newWorld(t).rented()
	w.on["lease local"] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.replicas = [2]string{"vast:7", "local"}
		return broken
	}
	w.fail("lease vast:7", broken)
	err := w.toLocal()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "satchel run")
	assert.ErrorContains(t, err, "satchel move demo --to local")
	assert.ErrorContains(t, err, "satchel up demo --take-over")
}

// NB2: what a rollback could not do is noted, and done by the next command.
func TestARollbackThatCannotBeFinishedIsNoted(t *testing.T) {
	w, err := stuckRollback(t)
	assert.Contains(t, lastLine(err), "satchel destroy 7")
	info, statErr := os.Stat(note(w))
	require.NoError(t, statErr)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	data, err := os.ReadFile(note(w))
	require.NoError(t, err)
	assert.Contains(t, string(data), w.requests[0].Label)

	// The storage and Vast work again.
	clear(w.on)
	w.events = nil
	err = w.toLocal()
	require.ErrorContains(t, err, "not on a rented machine")
	w.oneCopy(nil, "local")
	w.hasNot(arriving+" promote "+home, "delete "+home, arriving+" stop", arriving+" snapshot")
	assert.NoFileExists(t, note(w))
}

func TestANoteOutlivesAKilledRollback(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", broken)
	seen := false
	w.on["destroy 7"] = func(context.Context) error {
		_, err := os.Stat(note(w))
		seen = err == nil
		return nil
	}
	require.Error(t, w.toVast())
	assert.True(t, seen, "written before the rollback begins")
	assert.NoFileExists(t, note(w), "all was undone")
}

func TestAMoveDoesNotStartBesideAnUnfinishedRollback(t *testing.T) {
	w, _ := stuckRollback(t)
	w.events = nil
	err := w.toVast()
	require.Error(t, err)
	assert.Contains(t, lastLine(err), "7")
	w.hasNot("search", home+" stop", "create 1", arriving+" promote "+home)
}

// NB3: a host whose GPU tool fails must not hold the job back.
func TestTheJobStartsBeforeTheHostIsAskedAboutItself(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" facts", broken)
	// From the lease on: before it, the look at the rented machine moves the clock
	// on for as long as the test itself takes.
	var started time.Time
	w.on["lease vast:7"] = func(context.Context) error {
		started = w.clock()
		return nil
	}
	require.NoError(t, w.toVast())
	w.inOrder(arriving+" resume", arriving+" facts")
	assert.Less(t, w.clock().Sub(started), time.Minute)
	assert.Contains(t, w.log.String(), "could not compare")
}

// NB4: the agent here is told today's limits before the move's save.
func TestToVastTellsTheAgentHereTodaysSettingsBeforeItSaves(t *testing.T) {
	w := newWorld(t)
	w.m.Cfg.Replicas[0].Path = "/elsewhere"
	w.m.Cfg.Replicas[1].LimitGB = 20
	require.NoError(t, w.toVast())
	w.inOrder(home+" configure", home+" snapshot")
	sent := w.settings[home]
	require.Len(t, sent.Replicas, 2)
	// The folder is the one the container was made with.
	var paths []string
	for _, r := range sent.Replicas {
		paths = append(paths, r.Path)
	}
	assert.Contains(t, paths, "/opt/satchel/replica-0")
	assert.Equal(t, "local", sent.Holder)
	assert.Contains(t, w.log.String(), "new container")
}

// NB5: a rename while the old device keeps the name makes a third one.
func TestNoRenameWhileTheOldDeviceHoldsTheName(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		move, want := w.toVast, "vast:7"
		if local {
			move, want = w.rented().toLocal, "local"
		}
		w.fail("delete "+home, broken)
		err := move()
		require.ErrorContains(t, err, arriving)
		w.hasNot(arriving + " promote " + home)
		w.oneCopy(err, want)
	}
}

// A job that ran and ended although its start was not heard of is not run again.
func TestALostAnswerDoesNotStartTheJobTwice(t *testing.T) {
	w := newWorld(t)
	w.on[arriving+" resume"] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.instances[rentedID].runs++
		return errNoAnswer
	}
	require.NoError(t, w.toVast())
	assert.Equal(t, 1, w.count(arriving+" resume"))
}

func TestAMachineLeftBillingIsTheLastLine(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		move := w.toVast
		if local {
			move = w.rented().toLocal
		} else {
			w.fail(arriving+" restore", broken)
			w.fail(home+" resume", broken)
		}
		w.fail("destroy 7", broken)
		assert.Contains(t, lastLine(move()), "satchel destroy 7", "local %v", local)
	}
	w := newWorld(t)
	w.fail("destroy 7", compute.ErrAuth)
	w.fail(arriving+" restore", broken)
	assert.Contains(t, lastLine(w.toVast()), "Vast console")
}

// After a Ctrl-C the last poll's failure is beside the point.
func TestAnInterruptedMoveSaysSoFirst(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		if local {
			w.rented()
		}
		ctx, cancel := context.WithCancel(context.Background())
		w.on[arriving+" wait idle"] = func(context.Context) error {
			cancel()
			return fmt.Errorf("wait for the agent to be idle: %w", ctx.Err())
		}
		var err error
		if local {
			err = w.m.ToLocal(ctx, "demo")
		} else {
			err = w.m.ToVast(ctx, "demo", compute.Need{})
		}
		require.ErrorIs(t, err, context.Canceled)
		assert.True(t, strings.HasPrefix(err.Error(), "interrupted"), err.Error())
	}
}

func TestNoOfferNamesOnlyTheLimitsThatAreSet(t *testing.T) {
	w := newWorld(t)
	w.offers = nil
	err := w.m.ToVast(context.Background(), "demo", compute.Need{MaxDPH: 1})
	require.ErrorContains(t, err, "any GPU model")
	assert.ErrorContains(t, err, "at most $1.00/hr")
	assert.NotContains(t, err.Error(), `""`)
	assert.NotContains(t, err.Error(), "no limit")
}

// Without the container here the rented copy is the only one, and the note is
// about a state that is gone.
func TestANoteWithoutAContainerIsDropped(t *testing.T) {
	w := newWorld(t).rented()
	require.NoError(t, os.WriteFile(note(w), []byte(`{"instance":7,"label":"satchel-demo-0badcafe"}`), 0o600))
	require.NoError(t, w.toLocal())
	assert.NoFileExists(t, note(w))
}

// A satchel from before the ID was text reads the notes too.
func TestNotesKeepTheirForm(t *testing.T) {
	for text, u := range map[string]Undone{
		`{"instance":7,"label":"satchel-demo-0badcafe"}`: {Instance: "7", Label: "satchel-demo-0badcafe"},
		`{"instance":0,"label":"satchel-demo-0badcafe"}`: {Label: "satchel-demo-0badcafe"},
	} {
		w := newWorld(t)
		w.m.note("demo", u)
		data, err := os.ReadFile(filepath.Join(w.m.UndoneDir, "demo"))
		require.NoError(t, err)
		assert.Equal(t, text, string(data))
		got, there, err := ReadUndone(w.m.UndoneDir, "demo")
		require.NoError(t, err)
		assert.True(t, there)
		assert.Equal(t, u, got)
	}
}

// A leftover of a write that was cut off is no session's.
func TestNotesAreFoundByTheirNames(t *testing.T) {
	dir := t.TempDir()
	text := []byte(`{"instance":7,"label":"satchel-demo-0badcafe"}`)
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".tmp-123"), text, 0o600))
	_, ok := NotedFor(dir, "7", "")
	assert.False(t, ok)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "demo"), text, 0o600))
	name, ok := NotedFor(dir, "7", "")
	assert.True(t, ok)
	assert.Equal(t, "demo", name)
}

func TestADamagedNoteSaysWhatToDo(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, os.WriteFile(note(w), []byte(`{"inst`), 0o600))
	err := w.toVast()
	require.ErrorContains(t, err, note(w))
	assert.ErrorContains(t, err, "delete the note")
	assert.ErrorContains(t, err, "Vast console")
}

// Without a key nothing here can tell that the machine has been ended.
func TestANoteThatOnlyTheUserCanClearSaysHow(t *testing.T) {
	w := newWorld(t)
	w.fail("destroy 7", compute.ErrAuth)
	w.fail(arriving+" restore", broken)
	assert.Contains(t, lastLine(w.toVast()), "delete "+note(w), "in the rollback")
	assert.ErrorContains(t, w.m.Finish(context.Background(), "demo"), "delete "+note(w), "the key is refused")
	w.m.Provider = nil
	assert.ErrorContains(t, w.m.Finish(context.Background(), "demo"), "delete "+note(w), "there is no key")
	require.NoError(t, os.Remove(note(w)))
	assert.NoError(t, w.m.Finish(context.Background(), "demo"))

	// One that satchel can end is not to be forgotten by hand.
	w, _ = stuckRollback(t)
	assert.NotContains(t, w.m.Finish(context.Background(), "demo").Error(), "delete "+note(w))
}

func TestAnUnreachableHostHasAWayOut(t *testing.T) {
	w := newWorld(t).rented()
	delete(w.devices, home)
	assert.ErrorContains(t, w.toLocal(), "satchel destroy 7 --force")

	w = newWorld(t).rented()
	w.setHolder("vast:9") // which was never rented for it
	err := w.toLocal()
	require.Error(t, err)
	assert.ErrorContains(t, err, "If instance 9 has such a label, `satchel destroy 9 --force`")
	assert.ErrorContains(t, err, "loses the work since the last snapshot")
	assert.ErrorContains(t, err, "satchel up demo --take-over")
	assert.ErrorContains(t, err, "Vast console")
}
