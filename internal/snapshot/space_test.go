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
	"satchel/internal/parallel"
	"satchel/internal/store"
)

const testBlock = 4096

// leaveFree makes the disk look as if it had only this much space left.
func leaveFree(t *testing.T, free int64) {
	t.Helper()
	was := diskSpace
	t.Cleanup(func() { diskSpace = was })
	diskSpace = func(int) (space, error) { return space{free: free, block: testBlock, inodes: unlimited}, nil }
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
	leaveFree(t, 2503*testBlock) // the two folders and the link take one each
	require.NoError(t, apply(st, root, Index{Entries: entries}))
	info, err := os.Stat(filepath.Join(root, "zeros"))
	require.NoError(t, err)
	assert.EqualValues(t, 500*testBlock, info.Size())
}

// Folders and links take space too, also the folders that are only named in the
// path of something else, each once.
func TestApplyCountsFoldersAndLinks(t *testing.T) {
	for name, c := range map[string]struct {
		entries []Entry
		blocks  int64
	}{
		"a deep folder":      {[]Entry{folder("/a" + strings.Repeat("/a", 49))}, 50},
		"above a link":       {[]Entry{symlink("/x/y/link", "z")}, 3},
		"shared":             {[]Entry{folder("/a"), folder("/a-b"), folder("/a/x/y"), folder("/a/x/z"), folder("/a/x")}, 5},
		"one that is here":   {[]Entry{folder("/here"), folder("/here/deep/new")}, 1},
		"in place of a file": {[]Entry{folder("/file"), folder("/file/new")}, 2},
		"a link here":        {[]Entry{symlink("/link", "other"), folder("/new")}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			st, _ := newStore(t)
			root := newRoot(t)
			mkdir(t, root, "here/deep", 0o755)
			put(t, root, "file", "")
			link(t, root, "link", "old")
			before := snapshotOf(t, root)
			leaveFree(t, c.blocks*testBlock-1)
			assert.ErrorIs(t, apply(st, root, Index{Entries: c.entries}), ErrNoSpace)
			assert.Equal(t, before, snapshotOf(t, root))
			leaveFree(t, c.blocks*testBlock)
			assert.NoError(t, apply(st, root, Index{Entries: c.entries}))
		})
	}
}

// A few entries can name very many folders, which must not all be remembered to
// count them. Only counted here: were they made, they would fill a disk.
func TestCountingFoldersTakesLittleMemory(t *testing.T) {
	tr, err := openTree(newRoot(t))
	require.NoError(t, err)
	defer tr.close()
	var entries []Entry
	for i := range 5000 {
		entries = append(entries, folder(fmt.Sprintf("/%d%s", i, strings.Repeat("/a", 1000))))
	}
	leaveFree(t, 5000*1001*testBlock)
	peak := peakHeap(func() { err = checkSpace(tr, entries, nil, nil) })
	assert.NoError(t, err)
	assert.Less(t, peak, uint64(50<<20))
	leaveFree(t, 5000*1001*testBlock-1)
	assert.ErrorIs(t, checkSpace(tr, entries, nil, nil), ErrNoSpace)
}

// A disk can run out of inodes long before it is full.
func TestApplyCountsInodes(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	put(t, root, "old", "x")
	put(t, root, "gone", "x")
	idx := Index{Entries: []Entry{stored(t, st, "/old", "y"), stored(t, st, "/dir/empty", ""), symlink("/dir/link", "x"),
		stored(t, st, "/new", "x"), deleted("/gone")}} // 4 more, and one less
	was := diskSpace
	t.Cleanup(func() { diskSpace = was })
	inodes := int64(2)
	diskSpace = func(int) (space, error) { return space{free: unlimited, block: testBlock, inodes: inodes}, nil }
	before := snapshotOf(t, root)
	err := apply(st, root, idx)
	assert.ErrorIs(t, err, ErrNoSpace)
	assert.ErrorContains(t, err, "4 more files and folders, and 3 are possible")
	assert.Equal(t, before, snapshotOf(t, root))
	inodes = 3
	assert.NoError(t, apply(st, root, idx))
}

// Each file replaces the one that is there, so only those that are written at
// once need space.
func TestApplyOverATreeNeedsLittleSpace(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	const size = 16 * testBlock
	idx := Index{Entries: []Entry{
		stored(t, st, "/a/1", random(t, size)), stored(t, st, "/a/2", random(t, size)), stored(t, st, "/b", random(t, size)),
	}}
	require.NoError(t, apply(st, root, idx))

	leaveFree(t, 3*size)
	assert.NoError(t, apply(st, root, idx))
	leaveFree(t, 3*size-1)
	assert.ErrorIs(t, apply(st, root, idx), ErrNoSpace)

	var many []Entry
	for i := range 2 * parallel.AtOnce {
		many = append(many, stored(t, st, fmt.Sprintf("/many/%d", i), random(t, (1+i%2)*testBlock)))
	}
	leaveFree(t, unlimited)
	require.NoError(t, apply(st, root, Index{Entries: many}))
	leaveFree(t, 2*parallel.AtOnce*testBlock)
	assert.NoError(t, apply(st, root, Index{Entries: many}))
	leaveFree(t, 2*parallel.AtOnce*testBlock-1)
	assert.ErrorIs(t, apply(st, root, Index{Entries: many}), ErrNoSpace)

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
	diskSpace = func(int) (space, error) { return space{}, errNet }
	root := newRoot(t)
	assert.ErrorIs(t, apply(st, root, Index{Entries: []Entry{stored(t, st, "/f", "x")}}), errNet)
	assert.Empty(t, snapshotOf(t, root))
}

func TestDiskSpace(t *testing.T) {
	tr, err := openTree(t.TempDir())
	require.NoError(t, err)
	defer tr.close()
	s, err := diskSpace(tr.root)
	require.NoError(t, err)
	assert.Positive(t, s.free)
	assert.Positive(t, s.block)
	assert.Positive(t, s.inodes)
}
