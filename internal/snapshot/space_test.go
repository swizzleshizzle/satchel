package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/crypt"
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
	peak := peakHeap(func() { _, err = checkSpace(tr, entries, nil, nil) })
	assert.NoError(t, err)
	// It counts garbage too, of which there is more on a busy machine. To remember
	// five million folders takes more than this for their map alone.
	assert.Less(t, peak, uint64(100<<20))
	leaveFree(t, 5000*1001*testBlock-1)
	_, err = checkSpace(tr, entries, nil, nil)
	assert.ErrorIs(t, err, ErrNoSpace)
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

// What comes from far away is also written to the replica here. That must not
// fill the disk, nor keep what fits without it from being restored.
func TestApplyLeavesOutCopiesThatDoNotFit(t *testing.T) {
	const files, chunk = 8, 16 * testBlock
	const need, copied = files * chunk, files * (chunk + testBlock + crypt.Overhead) // the most a sealed chunk can take
	const size, keep = 1 << 40, 1 << 30
	for name, c := range map[string]struct {
		free, elsewhere, size int64 // elsewhere is what is free on the replica's disk
		has                   int   // chunks the replica has already
		err                   error
		left                  bool
	}{
		"both fit":               {need + copied + keep, need + copied + keep, size, 0, nil, false},
		"only the files fit":     {need + copied + keep - 1, need + copied + keep - 1, size, 0, nil, true},
		"nothing but the files":  {need, need, size, 0, nil, true},
		"others write meanwhile": {need + copied + keep - 1, need + copied + keep + testBlock, size, 0, nil, true},
		"the files do not fit":   {need - 1, need - 1, size, 0, ErrNoSpace, false},
		"some are there":         {need + copied/2 + keep, need + copied/2 + keep, size, files / 2, nil, false},
		"another disk":           {need, need, size + 1, 0, nil, false},
		"another disk, emptier":  {need, need + size/100, size, 0, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			local, far := backend.NewLocal("home", t.TempDir()), newReplica(t, "far")
			st, all := store.New([]backend.Backend{far}, nil, testPol), store.New([]backend.Backend{local, far}, nil, testPol)
			var idx Index
			for i := range files {
				e := stored(t, st, fmt.Sprintf("/f%d", i), random(t, chunk))
				if i < c.has {
					stored(t, all, "/x", contents(t, st, Index{Entries: []Entry{e}})[e.Path])
				}
				idx.Entries = append(idx.Entries, e)
			}
			root := newRoot(t)
			was := diskSpace
			t.Cleanup(func() { diskSpace = was })
			diskSpace = func(fd int) (space, error) {
				at, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
				require.NoError(t, err)
				if at == local.Folder() {
					return space{free: c.elsewhere, block: testBlock, inodes: unlimited, size: c.size}, nil
				}
				return space{free: c.free, block: testBlock, inodes: unlimited, size: size}, nil
			}
			err := apply(all, root, idx)
			assert.Equal(t, c.left, all.LeftOut() > 0)
			if c.err != nil {
				assert.ErrorIs(t, err, c.err)
				assert.Empty(t, snapshotOf(t, root))
				return
			}
			require.NoError(t, err)
			assert.Len(t, snapshotOf(t, root), files)
			if !c.left {
				assert.Equal(t, files, objects(t, local))
				return
			}
			assert.Equal(t, c.has, objects(t, local))
			// A check makes up for it.
			var ids []crypt.ID
			for _, e := range idx.Entries {
				ids = append(ids, e.Chunks...)
			}
			health, err := all.Check(ctx, domain, ids)
			require.NoError(t, err)
			assert.Equal(t, 2, health.MinCopies)
			assert.Equal(t, files, objects(t, local))
		})
	}
}

// small is a replica on a disk of its own making.
type small struct {
	backend.Backend
	disk *backend.Space
	size bool // whether the disk says it
}

func (s small) Space(context.Context) (backend.Space, bool, error) { return *s.disk, s.size, nil }

func newSmall(t *testing.T, name string, disk *backend.Space) small {
	return small{Backend: backend.NewLocal(name, t.TempDir()), disk: disk, size: true}
}

// A replica that has no room for the snapshot must not be filled with half of it,
// nor the others be sent what then belongs to no snapshot.
func TestCaptureRefusesWhatTheDiskOfAReplicaCannotHold(t *testing.T) {
	const chunk = 16 * testBlock
	const keep = 64 * testBlock    // of a small disk, so that the file is no small addition
	const file = chunk + testBlock // sealed, in whole blocks
	const some = 4 * testBlock     // more than the index takes
	for name, c := range map[string]struct {
		free     int64
		here     int  // replicas on the disk
		has      bool // the first has the file already
		noSize   bool
		capped   int64 // of the far one, or 0
		refusals []string
	}{
		"fits":                               {keep + file + some, 1, false, false, 0, nil},
		"does not fit":                       {keep + file, 1, false, false, 0, []string{"home0"}},
		"fits once only":                     {keep + file + some, 2, false, false, 0, []string{"home0", "home1"}},
		"fits twice":                         {keep + 2*(file+some), 2, false, false, 0, nil},
		"one has it":                         {keep + file + 2*some, 2, true, false, 0, nil},
		"nothing new, and no room":           {keep/8 + some, 1, true, false, 0, nil},
		"nothing new, but not even an index": {keep / 8, 1, true, false, 0, []string{"home0"}},
		"no size is told":                    {0, 1, false, true, 0, nil},
		// What the replica here lacks is no matter of the cap of the other.
		"beside a cap": {keep + file + some, 1, false, false, some, nil},
	} {
		t.Run(name, func(t *testing.T) {
			disk := &backend.Space{Disk: 1, Free: c.free, Size: 10 * keep, Block: testBlock}
			far := newReplica(t, "far")
			var here, all []backend.Backend
			for i := range c.here {
				r := newSmall(t, fmt.Sprintf("home%d", i), disk)
				r.size = !c.noSize
				here = append(here, r)
			}
			all = append(slices.Clone(here), far)
			limits := map[string]int64{}
			root := newRoot(t)
			base := scan(t, root)
			content := random(t, chunk)
			put(t, root, "f", content)
			if c.has {
				_, err := store.New([]backend.Backend{here[0].(small).Backend}, nil, testPol).PutChunk(ctx, domain, []byte(content))
				require.NoError(t, err)
			}
			if c.capped > 0 {
				_, err := store.New([]backend.Backend{far}, nil, testPol).PutChunk(ctx, domain, []byte(content))
				require.NoError(t, err)
				limits["far"] = file + c.capped
			}
			before := objects(t, far)
			hereBefore := objects(t, here[0])
			st := store.New(all, limits, testPol)

			idx, err := Capture(ctx, st, domain, root, base, nil, nil)
			if c.refusals == nil {
				require.NoError(t, err)
				save(t, st, "", idx)
				return
			}
			require.ErrorIs(t, err, ErrNoSpace)
			for _, want := range append(c.refusals, fmt.Sprintf("%d are free", c.free), "nothing was saved") {
				assert.ErrorContains(t, err, want)
			}
			assert.Equal(t, before, objects(t, far))
			assert.Equal(t, hereBefore, objects(t, here[0]))
		})
	}
}

// Copies that are left out take no room from those of another replica.
func TestApplyMakesTheCopiesThatFit(t *testing.T) {
	const keep = 1 << 30
	for range 10 { // the replicas may be looked at in any order
		first, second, far := backend.NewLocal("first", t.TempDir()), backend.NewLocal("second", t.TempDir()), newReplica(t, "far")
		both := store.New([]backend.Backend{second, far}, nil, testPol)
		large, little := stored(t, both, "/large", random(t, 16*testBlock)), stored(t, store.New([]backend.Backend{far}, nil, testPol), "/little", "x")
		st := store.New([]backend.Backend{first, second, far}, nil, testPol)
		was := diskSpace
		diskSpace = func(int) (space, error) {
			// The files take 17 blocks, and the little one's copy no more than two.
			return space{free: 17*testBlock + keep + 2*testBlock, block: testBlock, inodes: unlimited, size: 1 << 40}, nil
		}
		err := apply(st, newRoot(t), Index{Entries: []Entry{large, little}})
		diskSpace = was
		require.NoError(t, err)
		assert.Zero(t, objects(t, first))
		assert.Equal(t, 2, objects(t, second))
	}
}

// Such as when home has all of the files but not the index that a rented machine
// wrote. Nothing is then left out that a snapshot would have to add.
func TestAnIndexIsCopiedIntoTheReserve(t *testing.T) {
	const keep = 1 << 30
	far := newReplica(t, "far")
	both := store.New([]backend.Backend{far}, nil, testPol)
	save(t, both, "", Index{Entries: []Entry{stored(t, both, "/f", "x")}})
	for _, room := range []bool{true, false} {
		disk := &backend.Space{Disk: 1, Free: keep / 8, Size: 1 << 40, Block: testBlock}
		if room {
			disk.Free += 4 * testBlock
		}
		here := newSmall(t, "home", disk)
		st := store.New([]backend.Backend{here, far}, nil, testPol)
		_, _, err := Latest(ctx, st, domain, "demo")
		require.NoError(t, err)
		assert.Equal(t, room, st.LeftOut() == 0)
		if room {
			assert.Equal(t, 2, objects(t, here), "the index and the manifest")
		}
	}
}

// The log of a job grows by a little all the time, which must not keep a session
// from being saved and moved as soon as the disk has less than the reserve.
func TestCaptureMayUseTheReserveForALittle(t *testing.T) {
	const keep = 80 * testBlock // an eighth of it is 10 blocks
	const some = 4 * testBlock  // more than the index takes
	for name, c := range map[string]struct {
		size, free int64
		fits       bool
	}{
		"a little":                     {4 * testBlock, keep/2 + 5*testBlock + some, true},
		"a little, but too much":       {4 * testBlock, keep/2 + 4*testBlock, false},
		"more, beside half of it":      {16 * testBlock, keep/2 + 17*testBlock + some, false},
		"more, beside nearly all":      {16 * testBlock, keep + 16*testBlock, false},
		"more, beside the whole of it": {16 * testBlock, keep + 17*testBlock + some, true},
	} {
		t.Run(name, func(t *testing.T) {
			disk := &backend.Space{Disk: 1, Free: c.free, Size: 10 * keep, Block: testBlock}
			here, far := newSmall(t, "home", disk), newReplica(t, "far")
			st := store.New([]backend.Backend{here, far}, nil, testPol)
			root := newRoot(t)
			base := scan(t, root)
			put(t, root, "f", random(t, int(c.size)))
			idx, err := Capture(ctx, st, domain, root, base, nil, nil)
			if c.fits {
				require.NoError(t, err)
				save(t, st, "", idx)
				return
			}
			require.ErrorIs(t, err, ErrNoSpace)
			assert.Zero(t, objects(t, far))
		})
	}
}
