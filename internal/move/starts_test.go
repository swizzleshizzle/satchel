package move

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/proof"
	"satchel/internal/provider/vast"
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
	w.fail("create 1", vast.ErrCreateUnclear)
	require.Error(t, w.toVast())
	assert.ElementsMatch(t, []string{"local", ""}, w.holders())

	w = newWorld(t).rented()
	w.fail(arriving+" restore", boom)
	require.Error(t, w.toLocal())
	assert.Equal(t, []string{"vast:7"}, w.holders())

	// Not confirmed gone, so not forgotten.
	w = newWorld(t).rented()
	w.fail("destroy 7", vast.ErrAuth)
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
		w.fail("destroy 7", vast.ErrAuth)
		require.Error(t, w.toLocal())
		w.has("delete ID n-rental")
	})
}

// A kill can come between the end of a machine and that of its device.
func TestSweepClearsUpAfterMachinesThatAreGone(t *testing.T) {
	w := newWorld(t).rented()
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

// A machine that cannot run the session loses its device even if it still bills,
// unless the lease names it. One that runs may be one that the user looks at.
func TestSweepUnplugsMachinesThatAreDead(t *testing.T) {
	for status, unplugged := range map[string]bool{"offline": true, "exited": true, "running": false, "loading": false} {
		w := newWorld(t).rented()
		w.started(starts.Start{ID: "satchel-demo-01dc0ffe", Holder: "vast:5", Secret: proof.New(), Devices: []string{"n-old"}})
		w.m.Provider = listed{w.m.Provider, []vast.Instance{
			{ID: 5, Label: "satchel-demo-01dc0ffe", Status: status}, {ID: 7, Label: "satchel-demo-0badcafe", Status: "offline"}}}
		w.m.Sweep(context.Background(), "demo")
		assert.Equal(t, unplugged, w.count("delete ID n-old") == 1, status)
		w.hasNot("delete ID n-rental")
		assert.ElementsMatch(t, []string{"vast:7", "vast:5"}, w.holders(), "%s: it is still there", status)
	}
}

// listed is Vast with these machines.
type listed struct {
	Provider
	all []vast.Instance
}

func (l listed) List(context.Context) ([]vast.Instance, error) { return l.all, nil }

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
