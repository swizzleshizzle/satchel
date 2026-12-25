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
