package snapshot

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/envdiff"
	"satchel/internal/store"
)

const testBlock = 4096

// leaveFree makes the disk look as if it had only this much space left.
func leaveFree(t *testing.T, free int64) {
	t.Helper()
	was := diskSpace
	t.Cleanup(func() { diskSpace = was })
	diskSpace = func(int) (int64, int64, error) { return free, testBlock, nil }
}

func TestApplyRefusesWhatDoesNotFit(t *testing.T) {
	const size = 4 * testBlock
	for name, c := range map[string]struct {
		entries func(t *testing.T, st *store.Store) []Entry // beside a deleted file
		need    int64
	}{
		"one file": {func(t *testing.T, st *store.Store) []Entry {
			return []Entry{stored(t, st, "/new/deep/f", random(t, size))}
		}, size},
		// A few bytes of index can ask for any amount.
		"one chunk many times": {func(t *testing.T, st *store.Store) []Entry {
			e := stored(t, st, "/zeros", strings.Repeat("\x00", testBlock))
			e.Chunks, e.Size = slices.Repeat(e.Chunks, 5000), 5000*testBlock
			return []Entry{e}
		}, 5000 * testBlock},
		// Each takes a whole block.
		"many small files": {func(t *testing.T, st *store.Store) (all []Entry) {
			for i := range 2000 {
				all = append(all, stored(t, st, fmt.Sprintf("/small/%d", i), "x"))
			}
			return all
		}, 2000 * testBlock},
	} {
		t.Run(name, func(t *testing.T) {
			st, r := newStore(t)
			root := newRoot(t)
			link(t, root, "link", "/tmp")
			put(t, root, "empty", "")
			before := snapshotOf(t, root)
			idx := Index{Entries: append(c.entries(t, st), deleted("/empty"))}
			calls := r.calls.Load()

			leaveFree(t, c.need-1)
			err := Apply(ctx, st, domain, root, idx, envdiff.DefaultExcludes(), nil)
			assert.ErrorIs(t, err, ErrNoSpace)
			assert.Equal(t, before, snapshotOf(t, root))
			assert.Equal(t, calls, r.calls.Load(), "something was read")
		})
	}
}

func TestApplyTakesWhatJustFits(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	zeros := stored(t, st, "/zeros", strings.Repeat("\x00", testBlock))
	zeros.Chunks, zeros.Size = slices.Repeat(zeros.Chunks, 500), 500*testBlock
	entries := []Entry{zeros, stored(t, st, "/nothing", ""), folder("/dir"), symlink("/link", "x")}
	for i := range 2000 {
		entries = append(entries, stored(t, st, fmt.Sprintf("/small/%d", i), "x"))
	}
	leaveFree(t, 2500*testBlock)
	require.NoError(t, apply(st, root, Index{Entries: entries}))
	info, err := os.Stat(filepath.Join(root, "zeros"))
	require.NoError(t, err)
	assert.EqualValues(t, 500*testBlock, info.Size())
}

// Each file replaces the one that is there, so only the largest needs space.
func TestApplyOverATreeNeedsLittleSpace(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	const size = 16 * testBlock
	idx := Index{Entries: []Entry{
		stored(t, st, "/a/1", random(t, size)), stored(t, st, "/a/2", random(t, size)), stored(t, st, "/b", random(t, size)),
	}}
	require.NoError(t, apply(st, root, idx))

	leaveFree(t, size)
	assert.NoError(t, apply(st, root, idx))
	leaveFree(t, size-1)
	assert.ErrorIs(t, apply(st, root, idx), ErrNoSpace)

	// What is deleted makes room, but not if it stays under another name.
	next := Index{Entries: []Entry{deleted("/a/1"), stored(t, st, "/c", random(t, size))}}
	leaveFree(t, 0)
	require.NoError(t, os.Link(filepath.Join(root, "a/1"), filepath.Join(root, "other")))
	assert.ErrorIs(t, apply(st, root, next), ErrNoSpace)
	require.NoError(t, os.Remove(filepath.Join(root, "other")))
	assert.NoError(t, apply(st, root, next))

	// Nor does a file that a restore leaves alone.
	put(t, root, "secret", random(t, size))
	err := Apply(ctx, st, domain, root, Index{Entries: []Entry{deleted("/secret"), stored(t, st, "/d", random(t, size))}},
		nil, []string{"/secret"})
	assert.ErrorIs(t, err, ErrNoSpace)
}

func TestApplyFailsIfTheSpaceIsNotKnown(t *testing.T) {
	st, _ := newStore(t)
	was := diskSpace
	t.Cleanup(func() { diskSpace = was })
	diskSpace = func(int) (int64, int64, error) { return 0, 0, errNet }
	root := newRoot(t)
	assert.ErrorIs(t, apply(st, root, Index{Entries: []Entry{stored(t, st, "/f", "x")}}), errNet)
	assert.Empty(t, snapshotOf(t, root))
}

func TestDiskSpace(t *testing.T) {
	tr, err := openTree(t.TempDir())
	require.NoError(t, err)
	defer tr.close()
	free, block, err := diskSpace(tr.root)
	require.NoError(t, err)
	assert.Positive(t, free)
	assert.Positive(t, block)
}
