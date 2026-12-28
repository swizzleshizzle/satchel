package agent

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/crypt"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// damageAll overwrites the chunks given in the only replica.
func damageAll(t *testing.T, folder string, ids []crypt.ID) {
	t.Helper()
	for _, id := range ids {
		name := id.String()
		require.NoError(t, os.WriteFile(filepath.Join(folder, "chunks", name[:2], name), []byte("garbage"), 0o600))
	}
}

func TestSnapshotReadBackRepairsWhatHasNotChanged(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	set := newSettings(t)
	configure(t, c, set)
	h.put("work/a", "precious")
	require.NoError(t, c.Snapshot(t.Context()))
	first := waitState(t, c, "ready")
	conf := h.s.configured()
	m, idx, err := snapshot.Read(t.Context(), conf.store, conf.Domain, "demo", first.Saved())
	require.NoError(t, err)
	var files []crypt.ID
	for _, e := range idx.Entries {
		files = append(files, e.Chunks...)
	}
	require.NotEmpty(t, files)
	damageAll(t, set.Replicas[0].Path, append(files, m.Index...))

	// As before: a save only looks whether the data is there.
	require.NoError(t, c.Snapshot(t.Context()))
	quick := waitState(t, c, "ready")
	assert.Nil(t, quick.ReadBack, "it was not asked to")
	_, _, err = snapshot.Read(t.Context(), conf.store, conf.Domain, "demo", quick.Saved())
	require.ErrorIs(t, err, store.ErrCorrupt)
	require.NoError(t, c.Restore(t.Context(), quick.Saved()))
	_, err = c.WaitState(t.Context(), "ready", wait)
	require.ErrorIs(t, err, store.ErrCorrupt, "home can tell this from other failures")

	require.NoError(t, c.SnapshotReadBack(t.Context()))
	good := waitState(t, c, "ready")
	assert.NotEqual(t, quick.Snapshot, good.Snapshot)
	require.NotNil(t, good.ReadBack)
	assert.Positive(t, good.ReadBack.Repaired)
	assert.Zero(t, good.ReadBack.Failed)
	require.NoError(t, os.Remove(filepath.Join(h.root, "work/a")))
	require.NoError(t, c.Restore(t.Context(), good.Saved()))
	waitState(t, c, "ready")
	assert.Equal(t, "precious", h.read("work/a"))

	require.NoError(t, c.SnapshotReadBack(t.Context()))
	assert.Equal(t, &ReadBack{}, waitState(t, c, "ready").ReadBack, "only of the last save")
}
