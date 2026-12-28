package move

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/store"
)

var errDamaged = fmt.Errorf("read chunk 12ab: %w", store.ErrCorrupt)

// The rented machine still has the files that are damaged in the storage.
func TestToLocalStoresDamagedDataAgain(t *testing.T) {
	w := newWorld(t).rented()
	w.on[arriving+" wait ready"] = func(context.Context) error {
		if w.count(home+" snapshot read back") == 0 {
			return errDamaged
		}
		return nil
	}
	require.NoError(t, w.toLocal())
	w.inOrder(arriving+" restore", home+" snapshot read back", "confirm", arriving+" restore", "lease local", "destroy 7")
	assert.Equal(t, 1, w.count(home+" snapshot"))
	assert.Equal(t, 2, w.count(arriving+" restore"))
	assert.Equal(t, "local", w.holder())
	assert.Contains(t, w.log.String(), "damaged")
}

func TestToLocalTriesARepairOnce(t *testing.T) {
	w := newWorld(t).rented()
	w.readBack = &agent.ReadBack{Repaired: 1}
	w.fail(arriving+" wait ready", errDamaged)
	err := w.toLocal()
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.ErrorContains(t, err, "still on the rented machine")
	assert.ErrorContains(t, err, "damaged or gone once more")
	assert.ErrorContains(t, err, "replace the key")
	assert.Equal(t, 1, w.count(home+" snapshot read back"))
	w.has("remove "+home, home+" resume")
	w.hasNot("destroy 7", "lease local")
	assert.Equal(t, "vast:7", w.holder())
}

func TestToLocalRepairFails(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(arriving+" wait ready", errDamaged)
	lost := errors.New("connection lost")
	w.fail(home+" snapshot read back", lost)
	err := w.toLocal()
	require.ErrorIs(t, err, lost)
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.ErrorContains(t, err, "could not be stored again")
	assert.NotContains(t, err.Error(), "replace the key", "nothing says that somebody damages it")
	assert.Equal(t, 1, w.count(arriving+" restore"))
	w.hasNot("destroy 7")
	assert.Equal(t, "vast:7", w.holder())
}

// It ignores what it is asked, and only saves.
func TestToLocalFromAnOlderAgentThatCannotRepair(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(arriving+" wait ready", errDamaged)
	err := w.toLocal()
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.ErrorContains(t, err, "older satchel")
	assert.ErrorContains(t, err, "scp")
	assert.NotContains(t, err.Error(), "replace the key")
	assert.Equal(t, "vast:7", w.holder())
}

func TestToLocalSaysThatNotAllCouldBeRepaired(t *testing.T) {
	w := newWorld(t).rented()
	w.readBack = &agent.ReadBack{Failed: 2, Why: &agent.Failure{Message: "the blob is archived"}}
	w.fail(arriving+" wait ready", errDamaged)
	err := w.toLocal()
	assert.ErrorContains(t, err, "Not all of it could be stored again")
	assert.Contains(t, w.log.String(), "the blob is archived")
}

// Nothing was restored yet, so the advice about a restore would be wrong.
func TestDamageBeforeTheRestoreGetsNoAdviceAboutIt(t *testing.T) {
	w := newWorld(t).rented()
	w.fail("confirm", errDamaged)
	err := w.toLocal()
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.NotContains(t, err.Error(), "stored again")
	w.hasNot(home + " snapshot read back")

	w = newWorld(t)
	w.fail("confirm", errDamaged)
	err = w.toVast()
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.NotContains(t, err.Error(), "`satchel snapshot demo` stores it again")
}

// Any other failure says nothing about the storage, and reading it all takes long.
func TestToLocalRepairsOnlyDamage(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(arriving+" wait ready", errors.New("no"))
	require.Error(t, w.toLocal())
	w.hasNot(home + " snapshot read back")
}

func TestToVastSaysHowToRepair(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" wait ready", errDamaged)
	err := w.toVast()
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.ErrorContains(t, err, "`satchel snapshot demo` stores it again")
	w.rolledBack()
}
