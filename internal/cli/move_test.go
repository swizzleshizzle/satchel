package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/compute"
	"satchel/internal/job"
	"satchel/internal/move"
	"satchel/internal/starts"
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
	compute.Provider
	all       []compute.Instance
	destroyed []string
	err       error
}

func (r *rentals) List(context.Context) ([]compute.Instance, error) { return r.all, r.err }
func (r *rentals) Destroy(_ context.Context, id string) error {
	r.destroyed = append(r.destroyed, id)
	return nil
}

func TestStraysAreWarnedOfAndDestroyedOnRequest(t *testing.T) {
	r := newRig(t)
	r.lease("vast:1")
	stored := move.Stored{Store: r.h.store, Domain: r.h.domain}
	p := &rentals{all: []compute.Instance{{ID: "1", Label: "satchel-demo-11111111"}, {ID: "2", Label: "satchel-demo-22222222"}}}

	var warned bytes.Buffer
	r.h.warnStrays(context.Background(), &warned, "", stored, p)
	assert.Contains(t, warned.String(), "rented machine 2 ")
	assert.NotContains(t, warned.String(), "rented machine 1 ")

	var out bytes.Buffer
	require.Error(t, runDestroy(context.Background(), &out, r.h.config, r.h.dir, stored, p, r, r.h.tailnet, "1", false))
	require.NoError(t, runDestroy(context.Background(), &out, r.h.config, r.h.dir, stored, p, r, r.h.tailnet, "2", false))
	assert.Equal(t, []string{"2"}, p.destroyed)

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
	p := &rentals{all: []compute.Instance{{ID: "2", Label: "satchel-demo-22222222"}, {ID: "3", Label: "satchel-other-33333333"}}}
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

// goneRentals had its instances only when it was first asked.
type goneRentals struct {
	rentals
	asked int
}

func (g *goneRentals) List(context.Context) ([]compute.Instance, error) {
	if g.asked++; g.asked == 1 {
		return g.all, nil
	}
	return g.all[1:], nil
}

// A move home that ends during the look has destroyed its machine by then.
func TestAMachineThatIsGoneByNowIsNoStray(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	p := &goneRentals{rentals: rentals{all: []compute.Instance{{ID: "2", Label: "satchel-demo-22222222"}, {ID: "3", Label: "satchel-demo-33333333"}}}}
	var out bytes.Buffer
	r.h.warnStrays(context.Background(), &out, "", move.Stored{Store: r.h.store, Domain: r.h.domain}, p)
	assert.NotContains(t, out.String(), "rented machine 2 ")
	assert.Contains(t, out.String(), "rented machine 3 ")
}

// The look at a lock holds it for an instant, which must not refuse a command.
func TestALookAtTheLockRefusesNobody(t *testing.T) {
	r := newRig(t)
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)
	unlock()
	f, err := os.Open(r.h.dir + "/locks/demo")
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(f.Fd()), syscall.LOCK_SH))
	time.AfterFunc(lockAgain/10, func() { _ = f.Close() })
	unlock, err = r.h.lock("demo")
	require.NoError(t, err)
	unlock()
}

// A label can be changed in Vast, while what is noted here says whose it is.
func TestDestroyTakesTheLockOfTheSessionOnRecord(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.h.starts = starts.New(filepath.Join(r.h.dir, startsFolder)) // where destroy looks
	r.started("satchel-demo-22222222", "vast:2")
	stored := move.Stored{Store: r.h.store, Domain: r.h.domain}
	p := &rentals{all: []compute.Instance{{ID: "2", Label: "satchel-changed"}}}
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)
	defer unlock()
	assert.ErrorContains(t, runDestroy(context.Background(), io.Discard, r.h.config, r.h.dir, stored, p, r, r.h.tailnet, "2", false),
		"left alone")
	assert.Empty(t, p.destroyed)
}

func TestDestroyEndsAMachineOnRecordWhateverItsLabel(t *testing.T) {
	r := newRig(t)
	r.lease("vast:2")
	r.h.starts = starts.New(filepath.Join(r.h.dir, startsFolder)) // where destroy looks
	r.started("satchel-demo-22222222", "vast:2")
	p := &rentals{all: []compute.Instance{{ID: "2"}}}
	r.h.rentals = p
	require.ErrorContains(t, r.destroy("2", false), "`satchel destroy 2 --force`")
	assert.Empty(t, p.destroyed)
	require.NoError(t, r.destroy("2", true))
	assert.Equal(t, []string{"2"}, p.destroyed)
}
