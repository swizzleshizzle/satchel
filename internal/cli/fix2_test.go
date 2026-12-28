package cli

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compute"
	"satchel/internal/job"
	"satchel/internal/move"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/store"
)

// vastFake records what is destroyed.
type vastFake struct {
	compute.Provider
	destroyed *[]string
}

func (v vastFake) Get(context.Context, string) (compute.Instance, error) {
	return compute.Instance{ID: "7", Status: "running"}, nil
}
func (v vastFake) List(context.Context) ([]compute.Instance, error) {
	return []compute.Instance{{ID: "7", Label: "satchel-demo-0011aabb"}}, nil
}
func (v vastFake) Destroy(_ context.Context, id string) error {
	*v.destroyed = append(*v.destroyed, id)
	return nil
}

// leftover is a rig after a rollback that neither wrote the lease back nor
// destroyed the machine, whose agent is still under the other name.
func leftover(t *testing.T) (*rig, *[]string) {
	r := newRig(t)
	r.lease("vast:7")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.answers = map[string]agent.Status{
		"satchel-demo":          {State: "ready", Hostname: "satchel-demo", Holder: "local"},
		"satchel-demo-incoming": {State: "ready", Hostname: "satchel-demo-incoming", Holder: "vast:7"},
	}
	destroyed := &[]string{}
	r.h.rentals = vastFake{destroyed: destroyed}
	require.NoError(t, os.MkdirAll(filepath.Join(r.h.dir, "undone"), 0o700))
	require.NoError(t, os.WriteFile(noted(r), []byte(`{"instance":7,"label":"satchel-demo-0011aabb"}`), 0o600))
	return r, destroyed
}

func noted(r *rig) string { return filepath.Join(r.h.dir, "undone", "demo") }

// NB2: every command finishes the rollback and keeps to the container here.
func TestCommandsFinishAnUnfinishedRollback(t *testing.T) {
	ctx := context.Background()
	for name, run := range map[string]func(r *rig) error{
		"run":      func(r *rig) error { return runJob(ctx, r.h, "demo", job.Spec{}) },
		"stop":     func(r *rig) error { return runStop(ctx, r.h, "demo") },
		"snapshot": func(r *rig) error { return runSnapshot(ctx, r.h, "demo", false) },
	} {
		t.Run(name, func(t *testing.T) {
			r, destroyed := leftover(t)
			require.NoError(t, run(r))
			assert.Equal(t, []string{"7"}, *destroyed)
			assert.Equal(t, "local", r.holder())
			assert.Empty(t, r.promoted)
			assert.NotContains(t, r.forgot, "satchel-demo")
			assert.NoFileExists(t, noted(r))
			assert.Contains(t, r.errOut.String(), "rolled back")
		})
	}
}

func TestDestroyEndsTheMachineARollbackLeft(t *testing.T) {
	r, destroyed := leftover(t)
	require.NoError(t, runDestroy(context.Background(), &r.out, r.h.config, r.h.dir,
		move.Stored{Store: r.h.store, Domain: r.h.domain}, r.h.rentals, r, r.h.tailnet, "7", false))
	assert.Contains(t, *destroyed, "7")
	assert.Equal(t, "local", r.holder())
}

func TestUpTakesBackAfterARollback(t *testing.T) {
	r, _ := leftover(t)
	require.NoError(t, r.up(true))
	assert.Equal(t, "local", r.holder())
	assert.NotContains(t, r.out.String()+r.errOut.String(), "rm -f")
}

// With replicas that disagree, --take-over writes the lease to every one.
func TestUpTakeOverWritesTheLeaseToEveryReplica(t *testing.T) {
	r := newRig(t)
	first, second := backend.NewLocal("local", r.h.config.Replicas[0].Path), backend.NewLocal("other", t.TempDir())
	d, err := r.h.domain("demo")
	require.NoError(t, err)
	write := func(holder string, to backend.Backend) {
		st := store.New([]backend.Backend{to}, nil, chunker.Pol(r.h.config.ChunkerPol))
		require.NoError(t, st.PutSealed(context.Background(), d, "sessions/demo/lease",
			session.Lease{Session: "demo", Holder: holder}))
	}
	write("local", first)
	write("vast:7", second)
	r.h.store = store.New([]backend.Backend{first, second}, nil, chunker.Pol(r.h.config.ChunkerPol))
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.now = agent.Status{State: "ready", Holder: "local"}
	require.NoError(t, r.up(true))
	r.h.store = store.New([]backend.Backend{second}, nil, chunker.Pol(r.h.config.ChunkerPol))
	assert.Equal(t, "local", r.holder())
}

func TestNothingNamesRemovalOfAContainerThatMayHoldTheWork(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	r.h.rentals = rented{err: compute.ErrNoInstance}
	r.state = runtime.State{Status: "exited", Image: "img:1"}
	err := r.up(true)
	require.ErrorContains(t, err, "rename satchel-demo")
	assert.NotContains(t, err.Error(), "rm -f")
}

// NB4: the mounts were fixed when the container was made.
func TestSnapshotKeepsTheContainersLocalReplicas(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.h.config.Replicas[0].Path = t.TempDir()
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	require.Len(t, r.settings, 1)
	var paths []string
	for _, c := range r.settings[0].Replicas {
		paths = append(paths, c.Path)
	}
	assert.Contains(t, paths, replicaTarget+"0")
	assert.NotContains(t, paths, r.h.config.Replicas[0].Path)
	assert.Contains(t, r.errOut.String(), "new container")
}

func TestUpStoppedForgetsBothNames(t *testing.T) {
	r := stopped(t)
	r.save("img:snapshot")
	require.NoError(t, r.up(false))
	assert.Equal(t, []string{"satchel-demo", "satchel-demo-incoming"}, r.forgot)
}

// A rollback killed before it reconnected leaves a running container unheard.
func TestUpTakeOverReconnectsWhatAKilledRollbackLeft(t *testing.T) {
	r, _ := leftover(t)
	r.answers = map[string]agent.Status{}
	err := r.up(true)
	require.Error(t, err)
	assert.Contains(t, r.events, "rekey")
	assert.NotContains(t, err.Error(), " stop ")
	assert.NotContains(t, err.Error(), "rm -f")
}

// Docker makes an empty folder of a mounted one that is not there.
func TestUpDoesNotStartAContainerWhoseReplicaFolderIsGone(t *testing.T) {
	r := stopped(t)
	r.save("img:snapshot")
	r.binds = []runtime.Mount{{Source: "/nowhere/replica", Target: replicaTarget + "0"}}
	require.ErrorContains(t, r.up(false), "/nowhere/replica")
	assert.NotContains(t, r.events, "start")
}
