package move

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/provider/vast"
)

const outage = 10 * time.Minute

// dropsAt takes the network away when event happens, and fails it with err.
func (w *world) dropsAt(event string, d time.Duration, err error) {
	done := false
	w.on[event] = func(context.Context) error {
		if done {
			return nil
		}
		done = true
		w.cutOff(d)
		return err
	}
}

// 1: the rented agent keeps the limit it was given until it is told otherwise.
func TestToLocalTellsTheHostTodaysSettingsBeforeItSaves(t *testing.T) {
	w := newWorld(t).rented()
	w.m.Cfg.Replicas[1].LimitGB = 20
	require.NoError(t, w.toLocal())
	w.inOrder(home+" configure", home+" snapshot")
	sent := w.settings[home]
	require.Len(t, sent.Replicas, 1, "s3 replicas only")
	assert.Equal(t, 20.0, sent.Replicas[0].LimitGB)
	assert.Equal(t, image, sent.BaseImage)
	assert.False(t, sent.NewSession)
}

// 2: what needs the network is tried until it is back.
func TestTheNetworkIsWaitedForInBothDirections(t *testing.T) {
	for name, c := range map[string]struct {
		local  bool
		at     string
		err    error
		holder string
	}{
		"rollback to vast":  {at: arriving + " restore", err: errNoAnswer, holder: "local"},
		"hand-over to vast": {at: arriving + " facts", holder: "vast:7"},
		"rollback to here":  {local: true, at: arriving + " restore", err: errNoAnswer, holder: "vast:7"},
		"hand-over to here": {local: true, at: "delete " + home, holder: "local"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			move := w.toVast
			if c.local {
				w.rented()
				move = w.toLocal
			}
			w.dropsAt(c.at, outage, c.err)
			err := move()
			if c.err == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, c.err)
				assert.NotContains(t, err.Error(), "not complete")
			}
			w.oneCopy(err, c.holder)
			for _, x := range w.machines() {
				if !x.gone {
					assert.Equal(t, home, x.node, "%s has its name", x.id)
				}
			}
		})
	}
}

// 3: a lease that stays wrong is part of the outcome.
func TestALeaseThatCannotBePutBack(t *testing.T) {
	// stuck makes a lease write reach wrote and fail, and every write after it.
	stuck := func(w *world, to, back string, wrote [2]string) {
		w.on["lease "+to] = func(context.Context) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.replicas = wrote
			return errors.New("replica unreachable")
		}
		w.fail("lease "+back, errors.New("replica unreachable"))
	}
	t.Run("to vast", func(t *testing.T) {
		w := newWorld(t)
		stuck(w, "vast:7", "local", [2]string{"vast:7", "vast:7"})
		err := w.toVast()
		require.Error(t, err)
		assert.ErrorContains(t, err, "vast:7")
		assert.ErrorContains(t, err, "satchel up demo --take-over")
		assert.NotContains(t, w.log.String(), "Rolled back")
		w.has("unpause "+home, home+" resume", "destroy 7")
	})
	t.Run("to here, and it says local", func(t *testing.T) {
		w := newWorld(t).rented()
		stuck(w, "local", "vast:7", [2]string{"local", "local"})
		err := w.toLocal()
		require.ErrorContains(t, err, "completed")
		w.oneCopy(err, "local")
		w.hasNot("remove " + home)
	})
	t.Run("to here, and it still says the host", func(t *testing.T) {
		w := newWorld(t).rented()
		stuck(w, "local", "vast:7", [2]string{"vast:7", "local"})
		err := w.toLocal()
		require.ErrorContains(t, err, "vast:7")
		assert.ErrorContains(t, err, "satchel run demo")
		assert.ErrorContains(t, err, "--to local")
		// Either copy may be taken for the live one, so neither runs ahead.
		w.hasNot(home+" resume", "destroy 7")
	})
}

// 4: an outage must not end the search for a machine that may bill.
func TestTheSearchAfterAnUnclearCreateOutlastsAnOutage(t *testing.T) {
	w := newWorld(t)
	w.on["create 1"] = func(context.Context) error {
		w.boot(w.requests[0])
		w.cutOff(outage)
		return vast.ErrCreateUnclear
	}
	err := w.toVast()
	w.oneCopy(err, "local")
	assert.True(t, w.instances[rentedID].gone)
}

func TestAMachineThatMayStillShowIsPartOfTheError(t *testing.T) {
	for name, d := range map[string]time.Duration{"never listed": 0, "vast never answers": time.Hour} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.on["create 1"] = func(context.Context) error {
				if d > 0 {
					w.on["list"] = func(context.Context) error { return errNoAnswer }
				}
				return vast.ErrCreateUnclear
			}
			err := w.toVast()
			require.Error(t, err)
			assert.ErrorContains(t, err, w.requests[0].Label)
			assert.NotContains(t, w.log.String(), "no rented machine is left")
		})
	}
}

// 5: the job comes home with the session, even if the host still has the name.
func TestTheJobIsNotResumedOnTheHost(t *testing.T) {
	w := newWorld(t).rented()
	w.fail("delete "+home, errNoAnswer)
	w.fail("destroy 7", errNoAnswer)
	err := w.toLocal()
	require.Error(t, err)
	assert.False(t, w.instances[rentedID].job, "the job runs on the host")
	w.oneCopy(err, "local")
}

// 6: a session that was never given its name is still found and moved.
func TestAnUnpromotedSessionCanBeMoved(t *testing.T) {
	for name, local := range map[string]bool{"to here": true, "to vast": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			move, want := w.toVast, "vast:7"
			if local {
				w.rented()
				move, want = w.toLocal, "local"
			}
			w.unpromoted()
			err := move()
			require.NoError(t, err)
			w.oneCopy(err, want)
			for _, x := range w.machines() {
				if !x.gone {
					assert.Equal(t, home, x.node)
				}
			}
		})
	}
}

func TestAPausedLeftoverIsExplained(t *testing.T) {
	w := newWorld(t).rented()
	w.containers[home] = &machine{id: "old", paused: true}
	err := w.toLocal()
	require.Error(t, err)
	assert.ErrorContains(t, err, "left")
	assert.ErrorContains(t, err, "docker rm -f "+home)
	assert.ErrorContains(t, err, "vast:7")
	w.hasNot(home+" stop", "remove "+home)
}
