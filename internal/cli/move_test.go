package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/job"
	"satchel/internal/move"
	"satchel/internal/provider/vast"
)

func TestOneCommandPerSessionAtATime(t *testing.T) {
	r := newRig(t)
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)

	for name, run := range map[string]func() error{
		"new": r.newSession,
		"up":  func() error { return r.up(false) },
		// A job or a snapshot that a move does not know of would be lost to it.
		"run":      func() error { return runJob(context.Background(), r.h, "demo", job.Spec{}) },
		"stop":     func() error { return runStop(context.Background(), r.h, "demo") },
		"snapshot": func() error { return runSnapshot(context.Background(), r.h, "demo") },
		"move": func() error {
			r.h.config.Vast.APIKey = "vast-KEY"
			return runMove(context.Background(), r.h, "demo", moveOptions{to: "vast"})
		},
	} {
		assert.ErrorContains(t, run(), "a move is running", name)
	}
	assert.Empty(t, r.events)
	other, err := r.h.lock("other")
	require.NoError(t, err)
	other()

	unlock()
	unlock, err = r.h.lock("demo")
	require.NoError(t, err)
	unlock()
}

// In a move home, the device under the session's own name is the rented
// machine's, which holds the work.
func TestAMoveHomeForgetsOnlyTheIncomingDevice(t *testing.T) {
	r := newRig(t)
	err := moveHome{r.h}.Create(context.Background(), "demo", "satchel-demo-incoming", "img:1", nil,
		func() error { return errors.New("restore failed") })
	require.ErrorContains(t, err, "restore failed")
	assert.Equal(t, []string{"satchel-demo-incoming", "satchel-demo-incoming"}, r.forgot)
	require.Len(t, r.specs, 1)
	assert.Equal(t, "satchel-demo", r.specs[0].Name)
	assert.Equal(t, "satchel-demo-incoming", r.specs[0].Hostname)
	assert.Contains(t, r.events, "remove")
}

func TestMoveFlags(t *testing.T) {
	for _, args := range [][]string{
		{"move", "demo"},
		{"move", "demo", "--to", "mars"},
		{"move", "demo", "--to", "local", "--gpu", "RTX_4090"},
		{"move", "demo", "--to", "vast", "--image", "img:1"},
		{"move", "demo", "--to", "vast", "--max-price", "0"},
		{"move", "demo", "--to", "vast", "--gpus", "0"},
		{"move", "demo", "--to", "vast", "--disk", "0"},
		{"move", "demo", "--to", "local", "--image", "--privileged"},
	} {
		t.Setenv("SATCHEL_HOME", t.TempDir())
		cmd := NewRootCmd()
		cmd.SetArgs(args)
		err := cmd.Execute()
		require.Error(t, err, "%v", args)
		assert.NotContains(t, err.Error(), "satchel init", "%v was let through", args)
	}
}

func TestMoveLogIsPrivate(t *testing.T) {
	r := newRig(t)
	f, err := r.h.moveLog("demo", time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	assert.Equal(t, r.h.dir+"/logs/move-demo-20260102T030405Z.log", f.Name())
	info, err := os.Stat(f.Name())
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

// rentals is a provider with fixed instances.
type rentals struct {
	move.Provider
	all       []vast.Instance
	destroyed []int64
	err       error
}

func (r *rentals) List(context.Context) ([]vast.Instance, error) { return r.all, r.err }
func (r *rentals) Destroy(_ context.Context, id int64) error {
	r.destroyed = append(r.destroyed, id)
	return nil
}

func TestStraysAreWarnedOfAndDestroyedOnRequest(t *testing.T) {
	r := newRig(t)
	r.lease("vast:1")
	stored := move.Stored{Store: r.h.store, Domain: r.h.domain}
	p := &rentals{all: []vast.Instance{{ID: 1, Label: "satchel-demo-11111111"}, {ID: 2, Label: "satchel-demo-22222222"}}}

	var warned bytes.Buffer
	r.h.warnStrays(context.Background(), &warned, "", stored, p)
	assert.Contains(t, warned.String(), "rented machine 2 ")
	assert.NotContains(t, warned.String(), "rented machine 1 ")

	var out bytes.Buffer
	require.Error(t, runDestroy(context.Background(), &out, r.h.config, r.h.dir, stored, p, r, 1, false))
	require.NoError(t, runDestroy(context.Background(), &out, r.h.config, r.h.dir, stored, p, r, 2, false))
	assert.Equal(t, []int64{2}, p.destroyed)

	p.err = errors.New("vast is down")
	warned.Reset()
	r.h.warnStrays(context.Background(), &warned, "", stored, p)
	assert.Contains(t, warned.String(), "could not look")
}

// A move that is running has rented its machine before a lease names it.
func TestTheMachineOfARunningMoveIsNoStray(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	stored := move.Stored{Store: r.h.store, Domain: r.h.domain}
	p := &rentals{all: []vast.Instance{{ID: 2, Label: "satchel-demo-22222222"}, {ID: 3, Label: "satchel-other-33333333"}}}
	warned := func(own string) string {
		var out bytes.Buffer
		r.h.warnStrays(context.Background(), &out, own, stored, p)
		return out.String()
	}
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)
	assert.NotContains(t, warned(""), "rented machine 2 ")
	assert.Contains(t, warned(""), "rented machine 3 ")
	// The move itself holds that lock, and an earlier one may have left this.
	assert.Contains(t, warned("demo"), "rented machine 2 ")

	unlock()
	assert.Contains(t, warned(""), "rented machine 2 ")
	assert.NoFileExists(t, r.h.dir+"/locks/other", "a label from Vast makes no file")
	unlock, err = r.h.lock("demo")
	require.NoError(t, err, "the look keeps no lock")
	unlock()
}
