package move

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/provider/vast"
)

// The lease was within the rented host's reach, so the number in it may be that
// of any machine on the account.
func TestToLocalEndsOnlyAMachineOfTheSession(t *testing.T) {
	for _, label := range []string{"satchel-other-0badcafe", "satchel-demo-x-0badcafe", "satchel-demo", "my own server", ""} {
		t.Run(label, func(t *testing.T) {
			w := newWorld(t).rented()
			w.labels[rentedID] = label
			err := w.toLocal()
			w.hasNot("destroy 7")
			assert.Equal(t, 1, w.gets, "it was asked again")
			// The rest is done all the same.
			w.oneCopy(err, "local")
			w.inOrder(arriving+" resume", "delete "+home, arriving+" promote "+home)
			w.has("delete ID n-rental")

			for _, want := range []string{"instance 7", "was not destroyed", "still be billing", "Vast console", "satchel ls"} {
				assert.ErrorContains(t, err, want)
			}
			if label != "" {
				assert.ErrorContains(t, err, label)
			}
			assert.NotContains(t, w.log.String(), "Instance 7 is destroyed")
		})
	}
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
