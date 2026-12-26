package move

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/provider/vast"
)

// forgetsTheRental loses home's own note of the rented machine during the move:
// without it the move would not have begun.
func forgetsTheRental(w *world) {
	w.on["lease local"] = func(context.Context) error {
		return w.m.Starts.Remove("demo", "satchel-demo-0badcafe")
	}
}

// The lease was within the rented host's reach, so the number in it may be that
// of any machine on the account.
func TestToLocalEndsOnlyAMachineOfTheSession(t *testing.T) {
	for _, label := range []string{"satchel-other-0badcafe", "satchel-demo-x-0badcafe", "satchel-demo", "my own server"} {
		t.Run(label, func(t *testing.T) {
			w := newWorld(t).rented()
			w.labels[rentedID] = label
			forgetsTheRental(w)
			err := w.toLocal()
			w.hasNot("destroy 7")
			assert.Equal(t, 1, w.gets, "it was asked again")
			// The rest is done all the same.
			w.oneCopy(err, "local")
			w.inOrder(arriving+" resume", "delete "+home, arriving+" promote "+home)
			for _, want := range []string{"instance 7", "was not destroyed", "still be billing", "Vast console", "satchel ls"} {
				assert.ErrorContains(t, err, want)
			}
			assert.ErrorContains(t, err, label)
			assert.NotContains(t, w.log.String(), "Instance 7 is destroyed")
		})
	}
}

// What Vast answered when it was rented says as much as a label, which the user
// can change.
func TestToLocalEndsAMachineThatHomeRented(t *testing.T) {
	for _, label := range []string{"my training", ""} {
		w := newWorld(t).rented()
		w.labels[rentedID] = label
		err := w.toLocal()
		require.NoError(t, err, "%q", label)
		w.oneCopy(err, "local")
		assert.Equal(t, 1, w.count("destroy 7"))
	}
}

// Vast can answer without a label. That does not make the machine another's.
func TestToLocalAsksAgainIfThereIsNoLabel(t *testing.T) {
	w := newWorld(t).rented()
	forgetsTheRental(w)
	w.labels[rentedID] = ""
	w.on["get 7"] = func(context.Context) error {
		if w.gets == 3 {
			w.labels[rentedID] = "satchel-demo-0badcafe"
		}
		return nil
	}
	err := w.toLocal()
	require.NoError(t, err)
	w.oneCopy(err, "local")
	assert.Equal(t, 1, w.count("destroy 7"))

	w = newWorld(t).rented()
	forgetsTheRental(w)
	w.labels[rentedID] = ""
	err = w.toLocal()
	w.hasNot("destroy 7")
	assert.ErrorContains(t, err, "may still be billing")
	assert.ErrorContains(t, err, "no label")
	assert.ErrorContains(t, err, "end it in the Vast console")
	assert.NotContains(t, err.Error(), "satchel destroy", "it refuses a machine without a label")
}

// Not hearing what the label is does not make the machine another's.
func TestToLocalAsksAgainForTheLabel(t *testing.T) {
	w := newWorld(t).rented()
	left := 2
	w.on["get 7"] = func(context.Context) error {
		if left--; left >= 0 {
			return errNoAnswer
		}
		return nil
	}
	err := w.toLocal()
	require.NoError(t, err)
	w.oneCopy(err, "local")
	assert.Equal(t, 3, w.gets)
	assert.Equal(t, 1, w.count("destroy 7"))
}

func TestToLocalWithoutAnAnswerAboutTheMachine(t *testing.T) {
	for name, c := range map[string]struct {
		err  error
		want string // of the error, or none
	}{
		"no answer":     {errNoAnswer, "satchel destroy 7"},
		"a refused key": {vast.ErrAuth, "end it in the Vast console"},
		"gone already":  {vast.ErrNoInstance, ""},
	} {
		w := newWorld(t).rented()
		w.fail("get 7", c.err)
		err := w.toLocal()
		w.hasNot("destroy 7")
		if c.want == "" {
			assert.NoError(t, err, name)
			continue
		}
		w.oneCopy(err, "local")
		assert.ErrorIs(t, err, c.err, name)
		assert.ErrorContains(t, err, "Instance 7 may still be billing: ", name)
		assert.ErrorContains(t, err, c.want, name)
	}
}

// The host that a rollback could not end can write that the session is somewhere
// else. Its machine is ended all the same.
func TestAForgedLeaseDoesNotSpareTheMachineOfARollback(t *testing.T) {
	for _, known := range []bool{true, false} {
		w, _ := stuckRollback(t)
		clear(w.on)
		if !known {
			w.m.note("demo", Undone{Label: w.requests[0].Label})
		}
		w.setHolder("vast:999")
		w.fail("destroy 7", broken)
		assert.ErrorContains(t, w.m.Finish(context.Background(), "demo"), "Instance 7 may still be billing")
		assert.FileExists(t, note(w), "it is forgotten while it bills")
		clear(w.on)
		w.events = nil
		require.NoError(t, w.m.Finish(context.Background(), "demo"))
		assert.Equal(t, 1, w.count("destroy 7"))
		assert.NoFileExists(t, note(w))
		assert.Equal(t, "vast:999", w.holder(), "that is not for the note to say")
	}
}

// If only the label was noted, the machine can be the one that the lease names.
func TestTheMachineThatTheLeaseNamesOutlivesTheNote(t *testing.T) {
	w, _ := stuckRollback(t)
	clear(w.on)
	w.m.note("demo", Undone{Label: w.requests[0].Label})
	w.setHolder("vast:7")
	w.events = nil
	require.NoError(t, w.m.Finish(context.Background(), "demo"))
	w.hasNot("destroy 7")
	assert.NoFileExists(t, note(w))
}
