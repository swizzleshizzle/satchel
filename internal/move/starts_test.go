package move

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/compute"
	"satchel/internal/proof"
	"satchel/internal/starts"
)

// holders is whose agents home knows.
func (w *world) holders() (all []string) {
	for holder := range w.known() {
		all = append(all, holder)
	}
	return all
}

// Between the delete of old devices and the rented machine's joining, another
// node can take the name. It may even be a host that had this session before, and
// knows its keys.
func TestToVastTellsNothingToWhoeverTakesTheName(t *testing.T) {
	for what, earlier := range map[string]bool{"a stranger": false, "an earlier host whose end was never confirmed": true} {
		t.Run(what, func(t *testing.T) {
			w := newWorld(t)
			taker := &machine{id: "taker", node: arriving, hostname: arriving, holder: "vast:7", secret: proof.New()}
			if earlier {
				w.started(starts.Start{ID: "satchel-demo-01dc0ffe", Holder: "vast:5", Secret: taker.secret})
			}
			w.on["create 1"] = func(context.Context) error {
				w.mu.Lock()
				defer w.mu.Unlock()
				w.devices[arriving] = taker
				return nil
			}
			err := w.toVast()
			require.ErrorIs(t, err, errNotProven)
			assert.NotContains(t, w.settings, arriving)
			assert.Empty(t, w.pushed)
			w.hasNot("lease vast:7")
			w.oneCopy(err, "local")
		})
	}
}

// Under the session's own name as well.
func TestToLocalAsksOnlyTheHolder(t *testing.T) {
	w := newWorld(t).rented()
	w.devices[home] = &machine{id: "taker", node: home, hostname: home, holder: "vast:7", secret: proof.New()}
	require.ErrorIs(t, w.toLocal(), errNotProven)
	w.hasNot(home+" stop", home+" snapshot")
	assert.Empty(t, w.settings)
	assert.Equal(t, "vast:7", w.holder())
}

func TestStartsFollowTheSession(t *testing.T) {
	w := newWorld(t)
	w.on["create 1"] = func(context.Context) error {
		// A kill now must not lose the machine.
		st, ok := w.known()[""]
		assert.True(t, ok)
		assert.Equal(t, w.requests[0].Label, st.ID)
		assert.Equal(t, w.requests[0].Env["SATCHEL_PROOF"], string(st.Secret))
		return nil
	}
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{"vast:7"}, w.holders())
	require.NoError(t, w.toLocal())
	assert.Equal(t, []string{"local"}, w.holders())
}

func TestStartsAfterAFailedMove(t *testing.T) {
	boom := errors.New("boom")
	for step, want := range map[string][]string{
		"mint":                 {"local"},
		"create 1":             {"local"},
		arriving + " restore":  {"local"},
		"lease vast:7":         {"local"},
		"checkImage unrelated": {"vast:7"}, // succeeds
	} {
		w := newWorld(t)
		w.fail(step, boom)
		err := w.toVast()
		assert.ElementsMatch(t, want, w.holders(), "%s: %v", step, err)
	}

	// One that may still come up is kept by its label.
	w := newWorld(t)
	w.fail("create 1", compute.ErrCreateUnclear)
	require.Error(t, w.toVast())
	assert.ElementsMatch(t, []string{"local", ""}, w.holders())

	w = newWorld(t).rented()
	w.fail(arriving+" restore", boom)
	require.Error(t, w.toLocal())
	assert.Equal(t, []string{"vast:7"}, w.holders())

	// Not confirmed gone, so not forgotten.
	w = newWorld(t).rented()
	w.fail("destroy 7", compute.ErrAuth)
	require.Error(t, w.toLocal())
	assert.ElementsMatch(t, []string{"local", "vast:7"}, w.holders())
	w.on = map[string]func(context.Context) error{}
	require.NoError(t, w.m.DestroyStray(context.Background(), rentedID, nil, false))
	assert.Equal(t, []string{"local"}, w.holders())
}

// A host that has copied its Tailscale state can call its device what it likes,
// and by hostname it would not be found.
func TestTheDeviceOfAGivenUpMachineIsDeletedByID(t *testing.T) {
	renamed := func(w *world) *machine {
		x := w.instances[rentedID]
		delete(w.devices, x.node)
		x.node = "innocent"
		w.devices["innocent"] = x
		return x
	}
	t.Run("after a move home", func(t *testing.T) {
		w := newWorld(t).rented()
		var x *machine
		w.on["destroy 7"] = func(context.Context) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			x = renamed(w)
			return nil
		}
		require.NoError(t, w.toLocal())
		assert.Empty(t, x.node)
		w.inOrder("destroy 7", "delete ID n-rental", arriving+" promote "+home)
	})
	t.Run("in a rollback", func(t *testing.T) {
		w := newWorld(t)
		var x *machine
		w.on[arriving+" restore"] = func(context.Context) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			x = renamed(w)
			return errors.New("boom")
		}
		w.oneCopy(w.toVast(), "local")
		assert.Empty(t, x.node)
	})
	t.Run("even if the machine cannot be destroyed", func(t *testing.T) {
		w := newWorld(t).rented()
		w.fail("destroy 7", compute.ErrAuth)
		require.Error(t, w.toLocal())
		w.has("delete ID n-rental")
	})
}

// A kill can come between the end of a machine and that of its device.
func TestSweepClearsUpAfterMachinesThatAreGone(t *testing.T) {
	w := newWorld(t).rented()
	require.NoError(t, w.m.Starts.Known("demo", "vast:7").Proven("satchel-demo-0badcafe", "n-rental"))
	gone := starts.Start{ID: "satchel-demo-01dc0ffe", Holder: "vast:5", Secret: proof.New(), Devices: []string{"n-old"}}
	unclear := starts.Start{ID: "satchel-demo-02dc0ffe", Secret: proof.New()}
	w.started(gone)
	w.started(unclear)
	w.m.Sweep(context.Background(), "demo")
	assert.Equal(t, []string{"vast:7"}, w.holders())
	w.has("delete ID n-old")
	w.hasNot("delete ID n-rental")

	// What the lease names is kept, whatever the list says: without its secret the
	// machine could not be reached again.
	w.instances[rentedID].gone = true
	w.m.Sweep(context.Background(), "demo")
	assert.Equal(t, []string{"vast:7"}, w.holders())

	// Nothing is taken for gone if Vast does not answer.
	w.started(gone)
	w.fail("list", errors.New("no answer"))
	w.m.Sweep(context.Background(), "demo")
	assert.ElementsMatch(t, []string{"vast:7", "vast:5"}, w.holders())
}

// The rollback cannot hear the agent here without its secret, and must not take
// that for a lost one.
func TestALostRecordCostsTheAgentHereNoDevice(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("boom"))
	w.on["unpause "+home] = func(context.Context) error { return w.m.Starts.Remove("demo", "run-home") }
	require.ErrorIs(t, w.toVast(), proof.ErrUnknown)
	w.has("unpause " + home)
	w.hasNot("delete "+home, "rekey "+home)
}

// joinedAndCutOff is a session here, with the machine that a killed move left
// behind: it has joined the tailnet, but has not proved itself.
func joinedAndCutOff(t *testing.T) *world {
	w := newWorld(t)
	require.NoError(t, w.m.Starts.Known("demo", "local").Proven("run-home", "n-home"))
	secret := proof.New()
	w.boot(compute.Machine{Label: "satchel-demo-0badcafe",
		Env: map[string]string{"SATCHEL_HOSTNAME": arriving, "SATCHEL_PROOF": string(secret)}})
	w.started(starts.Start{ID: "satchel-demo-0badcafe", Holder: "vast:7", Secret: secret})
	return w
}

// No ID is known of a device that has never proved itself, only its name.
func TestAMachineThatNeverProvedItselfLosesItsDevice(t *testing.T) {
	ctx := context.Background()
	for what, end := range map[string]func(w *world) error{
		"destroy": func(w *world) error { return w.m.DestroyStray(ctx, rentedID, nil, false) },
		"sweep": func(w *world) error {
			w.instances[rentedID].gone = true
			w.m.Sweep(ctx, "demo")
			return nil
		},
		"finish": func(w *world) error {
			w.m.note("demo", Undone{Instance: rentedID, Label: "satchel-demo-0badcafe"})
			return w.m.Finish(ctx, "demo")
		},
	} {
		t.Run(what, func(t *testing.T) {
			w := joinedAndCutOff(t)
			require.NoError(t, end(w))
			assert.NotContains(t, w.devices, arriving)
			assert.Contains(t, w.devices, home)
			assert.Equal(t, []string{"local"}, w.holders())
		})
	}
	t.Run("not while it is there", func(t *testing.T) {
		w := joinedAndCutOff(t)
		w.m.Sweep(ctx, "demo")
		assert.Contains(t, w.devices, arriving)
	})
	t.Run("again if it fails", func(t *testing.T) {
		w := joinedAndCutOff(t)
		w.fail("delete unproven "+arriving, errors.New("no answer"))
		require.NoError(t, w.m.DestroyStray(ctx, rentedID, nil, false))
		assert.Contains(t, w.log.String(), "WARNING")
		assert.ElementsMatch(t, []string{"local", "vast:7"}, w.holders())
		w.on = map[string]func(context.Context) error{}
		w.m.Sweep(ctx, "demo")
		assert.NotContains(t, w.devices, arriving)
		assert.Equal(t, []string{"local"}, w.holders())
	})
}

// The name is also that of a copy that a move has not finished with.
func TestADeviceThatMayBeInUseIsLeftAlone(t *testing.T) {
	ctx := context.Background()
	left := func(t *testing.T, w *world, x *machine) {
		w.devices[arriving] = x
		require.NoError(t, w.m.DestroyStray(ctx, rentedID, nil, false))
		assert.Same(t, x, w.devices[arriving])
	}
	t.Run("the container here", func(t *testing.T) {
		w := joinedAndCutOff(t)
		left(t, w, w.containers[home])
		assert.Equal(t, []string{"local"}, w.holders(), "it is known whose the name is")
	})
	for what, id := range map[string]string{"the container here, unproven": "run-home", "the container here, unknown": ""} {
		t.Run(what, func(t *testing.T) {
			w := joinedAndCutOff(t)
			require.NoError(t, w.m.Starts.Remove("demo", "run-home"))
			if id != "" {
				w.started(starts.Start{ID: id, Holder: "local", Secret: proof.New()})
			}
			left(t, w, w.containers[home])
			assert.Contains(t, w.holders(), "vast:7", "a later sweep tries again")
			assert.Contains(t, w.log.String(), "WARNING")
		})
	}
	t.Run("another machine", func(t *testing.T) {
		w := joinedAndCutOff(t)
		other := &machine{id: "other", node: arriving, hostname: arriving}
		w.instances["8"], w.labels["8"] = other, "satchel-demo-02dc0ffe"
		w.started(starts.Start{ID: "satchel-demo-02dc0ffe", Holder: "vast:8", Secret: proof.New()})
		left(t, w, other)
		assert.ElementsMatch(t, []string{"local", "vast:7", "vast:8"}, w.holders())
		// Once neither is there, nothing is in doubt.
		other.gone = true
		w.m.Sweep(ctx, "demo")
		assert.NotContains(t, w.devices, arriving)
		assert.Equal(t, []string{"local"}, w.holders())
	})
}

// Before the machine that has the files is destroyed.
func TestMovesWarnOfFilesNotSaved(t *testing.T) {
	for _, local := range []bool{false, true} {
		w := newWorld(t)
		move, last := w.toVast, "pause "+home
		if local {
			w = newWorld(t).rented()
			move, last = w.toLocal, "destroy 7"
		}
		w.notSaved = []string{"/root/.bashrc"}
		warned := false
		w.on[last] = func(context.Context) error {
			warned = strings.Contains(w.log.String(), "WARNING") && strings.Contains(w.log.String(), "/root/.bashrc")
			return nil
		}
		require.NoError(t, move())
		w.has(last)
		assert.True(t, warned, "local: %v", local)
	}
}
