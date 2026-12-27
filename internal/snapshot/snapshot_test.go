package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/envdiff"
	"satchel/internal/store"
)

const testPol = chunker.Pol(0x3DA3358B4DC173)

var (
	ctx      = context.Background()
	domain   = crypt.SessionDomain(crypt.Key{1}, "demo")
	errNet   = errors.New("network trouble")
	baseTime = time.Date(2020, 1, 2, 3, 4, 5, 123456789, time.UTC)
)

// replica is a local replica that can be slow or start failing.
type replica struct {
	backend.Backend
	root      string
	delay     time.Duration // of every call
	putsLeft  atomic.Int64  // puts that still work, if limitPuts
	limitPuts bool
	calls     atomic.Int64
	mu        sync.Mutex
	put       []string // names stored
	onExists  func()   // runs when a chunk has been read and is about to be stored
}

func newReplica(t *testing.T, name string) *replica {
	root := t.TempDir()
	return &replica{Backend: backend.NewLocal(name, root), root: root}
}

func (r *replica) call() {
	r.calls.Add(1)
	time.Sleep(r.delay)
}

func (r *replica) Put(ctx context.Context, name string, data []byte) error {
	r.call()
	if r.limitPuts && r.putsLeft.Add(-1) < 0 {
		return errNet
	}
	if err := r.Backend.Put(ctx, name, data); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.put = append(r.put, name)
	return nil
}

func (r *replica) Get(ctx context.Context, name string) ([]byte, error) {
	r.call()
	return r.Backend.Get(ctx, name)
}

func (r *replica) Exists(ctx context.Context, name string) (bool, error) {
	r.call()
	if r.onExists != nil {
		r.onExists()
	}
	return r.Backend.Exists(ctx, name)
}

func (r *replica) List(ctx context.Context, prefix string) ([]string, error) {
	r.call()
	return r.Backend.List(ctx, prefix)
}

func (r *replica) Usage(ctx context.Context) (int64, error) {
	r.call()
	return r.Backend.Usage(ctx)
}

func objects(t *testing.T, b backend.Backend) int {
	t.Helper()
	names, err := b.List(ctx, "")
	require.NoError(t, err)
	return len(names)
}

func newStore(t *testing.T) (*store.Store, *replica) {
	t.Helper()
	r := newReplica(t, "home")
	return store.New([]backend.Backend{r}, nil, testPol), r
}

func put(t *testing.T, root, p, content string) {
	t.Helper()
	full := filepath.Join(root, p)
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	require.NoError(t, os.Chmod(full, 0o644)) // independent of the umask
	require.NoError(t, os.Chtimes(full, baseTime, baseTime))
}

func mkdir(t *testing.T, root, p string, mode fs.FileMode) {
	t.Helper()
	full := filepath.Join(root, p)
	require.NoError(t, os.MkdirAll(full, 0o755))
	require.NoError(t, os.Chmod(full, mode))
}

func link(t *testing.T, root, p, target string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, p)), 0o755))
	require.NoError(t, os.Symlink(target, filepath.Join(root, p)))
}

func remove(t *testing.T, root, p string) {
	t.Helper()
	require.NoError(t, os.RemoveAll(filepath.Join(root, p)))
}

func random(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return string(b)
}

// newRoot is a temporary root whose read-only folders can still be cleaned up.
func newRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Cleanup(func() {
		assert.NoError(t, filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				return os.Chmod(p, 0o755)
			}
			return err
		}))
	})
	return root
}

// snapshotOf describes everything under root: type, mode, content and link.
func snapshotOf(t *testing.T, root string) map[string]string {
	t.Helper()
	all := map[string]string{}
	require.NoError(t, filepath.WalkDir(root, func(p string, _ fs.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		sys, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return errors.New("no owner")
		}
		what := fmt.Sprintf("%s %d:%d", info.Mode(), sys.Uid, sys.Gid)
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			what += fmt.Sprintf(" %d %x %d", len(data), sha256.Sum256(data), info.ModTime().UnixNano())
		case info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			what += fmt.Sprintf(" -> %s %d", target, info.ModTime().UnixNano())
		}
		all[strings.TrimPrefix(p, root)] = what
		return nil
	}))
	return all
}

func scan(t *testing.T, root string) envdiff.BaseIndex {
	t.Helper()
	base, err := envdiff.Scan(root, envdiff.DefaultExcludes())
	require.NoError(t, err)
	return base
}

func capture(t *testing.T, st *store.Store, root string, base envdiff.BaseIndex) Index {
	t.Helper()
	idx, err := Capture(ctx, st, domain, root, base, envdiff.DefaultExcludes(), nil)
	require.NoError(t, err)
	return idx
}

func apply(st *store.Store, root string, idx Index) error {
	return Apply(ctx, st, domain, root, idx, envdiff.DefaultExcludes(), nil)
}

func paths(idx Index) []string {
	var out []string
	for _, e := range idx.Entries {
		out = append(out, e.Path)
	}
	return out
}

func save(t *testing.T, st *store.Store, parent string, idx Index) Manifest {
	t.Helper()
	m := Manifest{
		ID: NewID(time.Now(), parent), Session: "demo", Parent: parent,
		Host: "host", BaseImage: "image:1", Created: baseTime,
	}
	_, err := Save(ctx, st, domain, m, idx)
	require.NoError(t, err)
	return m
}

// baseImage fills root like a fresh container.
func baseImage(t *testing.T, root string) {
	t.Helper()
	put(t, root, "etc/os", "linux")
	put(t, root, "etc/old", "to be deleted")
	put(t, root, "etc/hosts", "this host")
	put(t, root, "work/train.py", "print(1)")
}

// restored checks that idx, taken from session, turns a fresh base into the same
// tree, and that applying it again changes nothing.
func restored(t *testing.T, st *store.Store, session string, idx Index) string {
	t.Helper()
	target := newRoot(t)
	baseImage(t, target)
	for range 2 {
		require.NoError(t, apply(st, target, idx))
		assert.Equal(t, snapshotOf(t, session), snapshotOf(t, target))
	}
	return target
}

func TestRoundTrip(t *testing.T) {
	st, _ := newStore(t)
	session := newRoot(t)
	baseImage(t, session)
	base := scan(t, session)

	put(t, session, "work/my file ü.txt", "hello")
	put(t, session, "work/train.py", "print(1 + 1)")
	put(t, session, "work/empty.txt", "")
	put(t, session, "work/big", random(t, 3<<20))
	put(t, session, "work/run.sh", "#!/bin/sh")
	require.NoError(t, os.Chmod(filepath.Join(session, "work/run.sh"), 0o755))
	put(t, session, "work/suid", "x")
	require.NoError(t, os.Chmod(filepath.Join(session, "work/suid"), 0o755|fs.ModeSetuid))
	link(t, session, "work/latest", "my file ü.txt")
	link(t, session, "work/outside", "/nowhere/at/all")
	mkdir(t, session, "work/empty", 0o755)
	mkdir(t, session, "work/shared", 0o777|fs.ModeSticky)
	put(t, session, "work/locked/deep/f", "x")
	mkdir(t, session, "work/locked", 0o555)
	remove(t, session, "etc/old")

	idx := capture(t, st, session, base)
	assert.True(t, slices.IsSorted(paths(idx)), paths(idx))
	m := save(t, st, "", idx)
	got, gotIdx, err := Latest(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, m.ID, got.ID)
	assert.NotEmpty(t, got.Index)
	assert.Equal(t, idx, gotIdx)

	target := restored(t, st, session, gotIdx)
	info, err := os.Lstat(filepath.Join(target, "work/locked/deep"))
	require.NoError(t, err)
	want, err := os.Lstat(filepath.Join(session, "work/locked/deep"))
	require.NoError(t, err)
	assert.Equal(t, want.ModTime(), info.ModTime(), "folder times are restored too")
}

func TestRoundTripOddNames(t *testing.T) {
	st, _ := newStore(t)
	session := newRoot(t)
	baseImage(t, session)
	base := scan(t, session)

	put(t, session, "work/caf\xe9", "latin-1")
	put(t, session, "work/caf\xe8", "latin-1 too")
	put(t, session, "work/\xff/inside", "x")
	link(t, session, "work/oddlink", "caf\xe9")

	save(t, st, "", capture(t, st, session, base))
	_, idx, err := Latest(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Contains(t, paths(idx), "/work/caf\xe9")
	restored(t, st, session, idx)
}

func TestIndexJSON(t *testing.T) {
	idx := Index{Entries: []Entry{
		{Path: "/a\xe9", Mode: fs.ModeSymlink | 0o777, Link: "b\xff"},
		{Path: "/b", Mode: 0o644, Size: 1, Chunks: []crypt.ID{{1}}},
		{Path: "/c", Deleted: true},
	}}
	data, err := json.Marshal(idx)
	require.NoError(t, err)
	var back Index
	require.NoError(t, json.Unmarshal(data, &back))
	assert.Equal(t, idx, back)
}

// limited is a store over one replica that may hold limit bytes, all of them
// still free but for what is stored.
func limited(r *replica, limit int64) *store.Store {
	return store.New([]backend.Backend{r}, map[string]int64{r.Name(): limit}, testPol)
}

func TestCaptureRefusesBeforeUploading(t *testing.T) {
	r := newReplica(t, "cloud")
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "work/small", "x")
	put(t, root, "work/weights", random(t, 3<<20))

	_, err := Capture(ctx, limited(r, 1<<20), domain, root, base, nil, nil)
	require.ErrorIs(t, err, store.ErrStorageLimit)
	assert.Regexp(t, `needs \d{7} bytes, 1048576 are left`, err.Error())
	assert.Zero(t, objects(t, r))
}

func TestCaptureAllowsDedupedData(t *testing.T) {
	r := newReplica(t, "cloud")
	free := store.New([]backend.Backend{r}, nil, testPol)
	root := newRoot(t)
	base := scan(t, root)
	weights := random(t, 3<<20)
	_, _, err := free.PutBlob(ctx, domain, strings.NewReader(weights))
	require.NoError(t, err)
	used, err := r.Usage(ctx)
	require.NoError(t, err)
	put(t, root, "work/weights", weights)

	st := limited(r, used+1<<20) // the file is larger than the room left
	idx := capture(t, st, root, base)
	save(t, st, "", idx)
}

func TestEstimateCountsEachNewChunkOnce(t *testing.T) {
	r := newReplica(t, "cloud")
	st := limited(r, 1<<30)
	root := newRoot(t)
	base := scan(t, root)
	const size = 100_000 // one chunk
	same := random(t, size)
	put(t, root, "work/a", same)
	put(t, root, "work/b", same)
	put(t, root, "work/c", random(t, size))
	mkdir(t, root, "work/d", 0o755)

	estimate := func() int64 {
		n, err := Estimate(ctx, st, domain, root, base, nil, nil)
		require.NoError(t, err)
		return n
	}
	assert.EqualValues(t, 2*(size+40), estimate())
	assert.Zero(t, objects(t, r), "nothing is uploaded")
	capture(t, st, root, base)
	assert.Zero(t, estimate())
}

// peakHeap returns how far the heap rose above where it started while fn ran.
func peakHeap(fn func()) uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	start, peak := m.HeapAlloc, m.HeapAlloc
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapAlloc)
			select {
			case <-quit:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	fn()
	close(quit)
	<-done
	return peak - start
}

func TestStreamsLargeFile(t *testing.T) {
	if testing.Short() {
		t.Skip("reads 2 GiB")
	}
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	const size = 2 << 30
	f, err := os.Create(filepath.Join(root, "weights"))
	require.NoError(t, err)
	require.NoError(t, errors.Join(f.Truncate(size), f.Close()))

	var idx Index
	peak := peakHeap(func() { idx = capture(t, st, root, base) })
	t.Logf("peak heap %d MiB", peak>>20)
	assert.Less(t, peak, uint64(64<<20))
	require.Len(t, idx.Entries, 1)
	assert.EqualValues(t, size, idx.Entries[0].Size)
}

// memory keeps objects in a map, so that a test of timing does not time a disk.
type memory struct {
	backend.Backend // only for Name
	mu              sync.Mutex
	objects         map[string][]byte
}

func (m *memory) Put(_ context.Context, name string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[name] = slices.Clone(data)
	return nil
}

func (m *memory) Get(_ context.Context, name string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if data, ok := m.objects[name]; ok {
		return data, nil
	}
	return nil, backend.ErrNotFound
}

func (m *memory) Exists(_ context.Context, name string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objects[name]
	return ok, nil
}

func TestCaptureManySmallFiles(t *testing.T) {
	r := newReplica(t, "cloud")
	r.Backend = &memory{Backend: r.Backend, objects: map[string][]byte{}}
	st := store.New([]backend.Backend{r}, nil, testPol)
	root := newRoot(t)
	base := scan(t, root)
	for i := range 500 {
		put(t, root, fmt.Sprintf("site-packages/p%d/f%d", i%7, i), strconv.Itoa(i))
	}
	r.delay = 5 * time.Millisecond

	start := time.Now()
	idx := capture(t, st, root, base)
	took := time.Since(start)
	t.Logf("captured in %v", took)

	assert.Len(t, idx.Entries, 500+7+1)
	assert.True(t, slices.IsSorted(paths(idx)))
	// One at a time takes at least this long. Half of it leaves slack for -race
	// and a loaded machine, and still shows that files are worked on at once.
	serial := time.Duration(r.calls.Load()) * r.delay
	require.GreaterOrEqual(t, serial, 5*time.Second)
	assert.Less(t, took, serial/2)

	// Restoring works on as many at once.
	target := newRoot(t)
	r.calls.Store(0)
	start = time.Now()
	require.NoError(t, apply(st, target, idx))
	took = time.Since(start)
	t.Logf("restored in %v", took)
	assert.Less(t, took, time.Duration(r.calls.Load())*r.delay/2)
	assert.Equal(t, snapshotOf(t, root), snapshotOf(t, target))
}

func TestCaptureStopsAtTheFirstError(t *testing.T) {
	r := newReplica(t, "cloud")
	st := store.New([]backend.Backend{r}, nil, testPol)
	root := newRoot(t)
	base := scan(t, root)
	for i := range 500 {
		put(t, root, "f"+strconv.Itoa(i), strconv.Itoa(i))
	}
	r.limitPuts = true

	_, err := Capture(ctx, st, domain, root, base, nil, nil)
	assert.ErrorIs(t, err, errNet)
	assert.Less(t, r.calls.Load(), int64(200))
}

// onRead runs fn before each path is opened for reading.
func onRead(t *testing.T, fn func(p string)) {
	t.Helper()
	var mu sync.Mutex
	beforeRead = func(p string) {
		mu.Lock()
		defer mu.Unlock()
		fn(p)
	}
	t.Cleanup(func() { beforeRead = nil })
}

func TestCaptureStartsOverWhenAPathChanges(t *testing.T) {
	outside := t.TempDir()
	put(t, outside, "f", "secret")
	for name, change := range map[string]func(t *testing.T, root string){
		"the file vanishes": func(t *testing.T, root string) { remove(t, root, "work/d/f") },
		"the file becomes a pipe": func(t *testing.T, root string) {
			remove(t, root, "work/d/f")
			require.NoError(t, syscall.Mkfifo(filepath.Join(root, "work/d/f"), 0o600))
		},
		"the file becomes a link": func(t *testing.T, root string) {
			remove(t, root, "work/d/f")
			link(t, root, "work/d/f", filepath.Join(outside, "f"))
		},
		"its folder becomes a link": func(t *testing.T, root string) {
			remove(t, root, "work/d")
			link(t, root, "work/d", outside)
		},
		"its folder becomes a file": func(t *testing.T, root string) {
			remove(t, root, "work/d")
			put(t, root, "work/d", "now a file")
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, _ := newStore(t)
			session := newRoot(t)
			baseImage(t, session)
			base := scan(t, session)
			put(t, session, "work/d/f", "mine")
			done := false
			onRead(t, func(p string) {
				if p == "/work/d/f" && !done {
					done = true
					change(t, session)
				}
			})

			idx := capture(t, st, session, base)
			require.True(t, done)
			for _, e := range idx.Entries {
				assert.NotEqual(t, int64(len("secret")), e.Size, e.Path)
			}
			target := newRoot(t)
			baseImage(t, target)
			require.NoError(t, apply(st, target, idx))
			want := snapshotOf(t, session)
			delete(want, "/work/d/f") // a pipe is not captured
			got := snapshotOf(t, target)
			delete(got, "/work/d/f")
			assert.Equal(t, want, got)
		})
	}
}

func TestCaptureGivesUpWhenBusy(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "f", "x")
	names := []string{filepath.Join(root, "f"), filepath.Join(root, "g")}
	moves := 0
	onRead(t, func(string) {
		require.NoError(t, os.Rename(names[moves%2], names[(moves+1)%2]))
		moves++
	})

	_, err := Capture(ctx, st, domain, root, base, nil, nil)
	assert.ErrorIs(t, err, envdiff.ErrBusy)
	assert.Equal(t, 3, moves)
}

func TestCaptureReadsAFileThatGrows(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "log", "one")
	onRead(t, func(string) { require.NoError(t, os.WriteFile(filepath.Join(root, "log"), []byte("one two"), 0o644)) })

	idx := capture(t, st, root, base)
	require.Len(t, idx.Entries, 1)
	assert.EqualValues(t, 7, idx.Entries[0].Size)
}

func TestCaptureAndApplyRefuseAnEmptyRoot(t *testing.T) {
	st, _ := newStore(t)
	t.Chdir(t.TempDir())
	_, err := Capture(ctx, st, domain, "", envdiff.BaseIndex{}, nil, nil)
	assert.Error(t, err)
	assert.ErrorContains(t, Apply(ctx, st, domain, "", Index{}, nil, nil), "empty path")
}

func TestCrashBeforeManifestKeepsPrevious(t *testing.T) {
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "work/a", "first")

	// Fail on each put of the second snapshot in turn, until one succeeds.
	for n := 0; ; n++ {
		home, cloud := newReplica(t, "home"), newReplica(t, "cloud")
		st := store.New([]backend.Backend{home, cloud}, nil, testPol)
		put(t, root, "work/a", "first")
		first := save(t, st, "", capture(t, st, root, base))

		// Puts left are counted over the two replicas together.
		var left atomic.Int64
		left.Store(int64(n))
		broken := store.New([]backend.Backend{&sharedFailure{home, &left}, &sharedFailure{cloud, &left}}, nil, testPol)
		put(t, root, "work/a", "second")
		second := Manifest{ID: NewID(time.Now(), first.ID), Session: "demo", Parent: first.ID}
		idx, err := Capture(ctx, broken, domain, root, base, nil, nil)
		if err == nil {
			_, err = Save(ctx, broken, domain, second, idx)
		}

		visible := slices.Contains(cloud.put, "snapshots/demo/"+second.ID) ||
			slices.Contains(home.put, "snapshots/demo/"+second.ID)
		got, gotIdx, latestErr := Latest(ctx, st, domain, "demo")
		require.NoError(t, latestErr, "after %d puts", n)
		if !visible {
			require.ErrorIs(t, err, errNet)
			require.Equal(t, first.ID, got.ID, "after %d puts", n)
		} else {
			// A manifest on any replica is only there once all it needs is.
			require.Equal(t, second.ID, got.ID, "after %d puts", n)
		}
		target := newRoot(t)
		require.NoError(t, apply(st, target, gotIdx), "after %d puts", n)
		if err == nil {
			// Chunk and index on both, and the manifest on both.
			assert.Equal(t, 6, n)
			return
		}
		require.Less(t, n, 6)
	}
}

// sharedFailure fails every put once left is used up.
type sharedFailure struct {
	*replica
	left *atomic.Int64
}

func (f *sharedFailure) Put(ctx context.Context, name string, data []byte) error {
	if f.left.Add(-1) < 0 {
		return errNet
	}
	return f.replica.Put(ctx, name, data)
}

func TestNewID(t *testing.T) {
	now := time.Date(2026, 3, 4, 5, 6, 7, 800, time.FixedZone("x", 3600))
	assert.Regexp(t, `^20260304T040607Z-[0-9a-f]{8}$`, NewID(now, ""))
	assert.NotEqual(t, NewID(now, ""), NewID(now, ""))
}

func TestNewIDSortsAfterParent(t *testing.T) {
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	for name, behind := range map[string]time.Duration{"an hour": time.Hour, "the same second": 0} {
		// The highest suffix there is, so only the time can sort later.
		parent := now.Add(behind).Format("20060102T150405Z") + "-ffffffff"
		id := NewID(now, parent)
		assert.Greater(t, id, parent, name)
		assert.Equal(t, now.Add(behind+time.Second).Format("20060102T150405Z"), id[:16], name)
	}
}

func TestSaveRefuses(t *testing.T) {
	st, r := newStore(t)
	id := NewID(baseTime, "")
	for name, m := range map[string]Manifest{
		"no session":            {ID: id},
		"a slash in session":    {ID: id, Session: "a/b"},
		"no ID":                 {Session: "demo"},
		"not an ID":             {ID: "latest", Session: "demo"},
		"an ID before parent":   {ID: id, Session: "demo", Parent: NewID(baseTime.Add(time.Hour), "")},
		"an ID that is its own": {ID: id, Session: "demo", Parent: id},
	} {
		_, err := Save(ctx, st, domain, m, Index{})
		assert.Error(t, err, name)
	}
	bad := Index{Entries: []Entry{{Path: "relative"}}}
	_, err := Save(ctx, st, domain, Manifest{ID: id, Session: "demo"}, bad)
	assert.Error(t, err)
	assert.Zero(t, objects(t, r))

	for _, session := range []string{"", "a/b"} {
		_, _, err := Latest(ctx, st, domain, session)
		assert.ErrorContains(t, err, "session name", "%q", session)
	}
}

func TestLatest(t *testing.T) {
	st, _ := newStore(t)
	_, _, err := Latest(ctx, st, domain, "demo")
	assert.ErrorIs(t, err, ErrNoSnapshot)

	require.NoError(t, st.PutSealed(ctx, domain, "snapshots/demo/notes", "x"))
	require.NoError(t, st.PutSealed(ctx, domain, "snapshots/demo/zz", "x"))
	_, _, err = Latest(ctx, st, domain, "demo")
	assert.ErrorIs(t, err, ErrNoSnapshot)

	old := save(t, st, "", Index{})
	m := save(t, st, old.ID, Index{})
	got, _, err := Latest(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, m.ID, got.ID)

	// A manifest that does not match its name.
	for name, wrong := range map[string]Manifest{
		"ID":      {ID: old.ID, Session: "demo"},
		"session": {Session: "other"},
	} {
		id := NewID(time.Now(), m.ID)
		if wrong.ID == "" {
			wrong.ID = id
		}
		require.NoError(t, st.PutSealed(ctx, domain, "snapshots/demo/"+id, wrong))
		_, _, err = Latest(ctx, st, domain, "demo")
		assert.ErrorContains(t, err, id, name)
		m.ID = id
	}
}

func TestLatestNeverFallsBack(t *testing.T) {
	st, r := newStore(t)
	first := save(t, st, "", Index{})
	second := save(t, st, first.ID, Index{})
	name := "snapshots/demo/" + second.ID
	require.NoError(t, r.Backend.Put(ctx, name, []byte("damaged")))

	m, _, err := Latest(ctx, st, domain, "demo")
	assert.ErrorIs(t, err, store.ErrCorrupt)
	assert.ErrorContains(t, err, second.ID)
	assert.Empty(t, m.ID)
}

// stored gives the entry of a file holding content.
func stored(t *testing.T, st *store.Store, p, content string) Entry {
	t.Helper()
	ids, n, err := st.PutBlob(ctx, domain, strings.NewReader(content))
	require.NoError(t, err)
	return Entry{Path: p, Mode: 0o644, Size: n, Chunks: ids, MTime: baseTime.UnixNano(), UID: os.Getuid(), GID: os.Getgid()}
}

func folder(p string) Entry {
	return Entry{Path: p, Mode: fs.ModeDir | 0o755, UID: os.Getuid(), GID: os.Getgid()}
}

func symlink(p, target string) Entry {
	return Entry{Path: p, Mode: fs.ModeSymlink | 0o777, Link: target, UID: os.Getuid(), GID: os.Getgid()}
}

func deleted(p string) Entry { return Entry{Path: p, Deleted: true} }

func TestApplyRejectsEscape(t *testing.T) {
	st, _ := newStore(t)
	dir := t.TempDir()
	root, outside := filepath.Join(dir, "root"), filepath.Join(dir, "outside")
	mkdir(t, root, "work", 0o755)
	mkdir(t, dir, "outside", 0o755)
	link(t, root, "work/link", outside)

	for name, e := range map[string]Entry{
		"dots":             stored(t, st, "/../etc/x", "x"),
		"dots inside":      stored(t, st, "/work/../../etc/x", "x"),
		"through a link":   stored(t, st, "/work/link/x", "x"),
		"deeper":           stored(t, st, "/work/link/a/b", "x"),
		"folder via link":  folder("/work/link/sub"),
		"relative":         stored(t, st, "etc/x", "x"),
		"the root":         folder("/"),
		"a NUL":            stored(t, st, "/work/a\x00b", "x"),
		"not clean":        stored(t, st, "/work//x", "x"),
		"a trailing slash": folder("/work/x/"),
	} {
		assert.Error(t, apply(st, root, Index{Entries: []Entry{e}}), name)
	}
	// The snapshot's own link is no way out either.
	assert.Error(t, apply(st, root, Index{Entries: []Entry{symlink("/out", outside), stored(t, st, "/out/x", "x")}}))

	assert.Equal(t, []string{"/outside", "/root", "/root/work", "/root/work/link"}, sortedKeys(snapshotOf(t, dir)))

	// Deleting through a link does nothing, as the path is already gone.
	put(t, outside, "keep", "k")
	require.NoError(t, apply(st, root, Index{Entries: []Entry{deleted("/work/link/keep")}}))
	assert.FileExists(t, filepath.Join(outside, "keep"))
}

func sortedKeys(m map[string]string) []string {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func TestApplySkipsExcluded(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	baseImage(t, root)
	put(t, root, "etc/resolv.conf", "this resolver")
	before := snapshotOf(t, root)

	require.NoError(t, apply(st, root, Index{Entries: []Entry{
		stored(t, st, "/etc/hosts", "that host"),
		deleted("/etc/resolv.conf"),
		folder("/proc"),
		stored(t, st, "/root/.ssh/authorized_keys", "key"),
	}}))
	assert.Equal(t, before, snapshotOf(t, root))

	// A pattern that matches nothing would let through what it should keep out.
	assert.Error(t, Apply(ctx, st, domain, root, Index{}, envdiff.Excludes{"/root/[x"}, nil))
}

func TestApplyKeepsExcludedContents(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	put(t, root, "root/.ssh/key", "k")
	put(t, root, "root/notes", "n")

	// A deleted folder stays while it holds something that is not captured.
	require.NoError(t, apply(st, root, Index{Entries: []Entry{
		deleted("/root"), deleted("/root/notes"), deleted("/root/gone"), deleted("/never/was"),
	}}))
	assert.Equal(t, []string{"/root", "/root/.ssh", "/root/.ssh/key"}, sortedKeys(snapshotOf(t, root)))

	// Nor is it emptied to make way for something else.
	before := snapshotOf(t, root)
	for _, e := range []Entry{stored(t, st, "/root", "a file"), symlink("/root", "/elsewhere")} {
		err := apply(st, root, Index{Entries: []Entry{stored(t, st, "/a", "a"), e}})
		assert.ErrorContains(t, err, "/root")
		assert.Equal(t, before, snapshotOf(t, root))
	}
}

func TestApplyTypeChanges(t *testing.T) {
	st, _ := newStore(t)
	dir := newRoot(t)
	root, outside := filepath.Join(dir, "root"), filepath.Join(dir, "outside")
	put(t, outside, "f", "outside f")
	put(t, outside, "sub/g", "outside g")
	put(t, root, "a/f", "f")
	put(t, root, "a/sub/g", "g")
	put(t, root, "b", "a file")
	link(t, root, "c", outside)
	link(t, root, "d", outside)
	before := snapshotOf(t, outside)

	idx := Index{Entries: []Entry{
		symlink("/a", outside),
		deleted("/a/f"),
		deleted("/a/sub"),
		deleted("/a/sub/g"),
		folder("/b"),
		stored(t, st, "/b/x", "x"),
		stored(t, st, "/c", "was a link"),
		folder("/d"),
		stored(t, st, "/d/f", "inside"),
	}}
	for range 2 {
		require.NoError(t, apply(st, root, idx))
		got := snapshotOf(t, root)
		assert.Equal(t, []string{"/a", "/b", "/b/x", "/c", "/d", "/d/f"}, sortedKeys(got))
		assert.Contains(t, got["/a"], "-> "+outside+" ")
		assert.Equal(t, "d", got["/b"][:1])
		assert.Equal(t, "-", got["/c"][:1])
		assert.Equal(t, "d", got["/d"][:1])
		assert.Equal(t, before, snapshotOf(t, outside))
	}
}

func TestApplyBadEntryChangesNothing(t *testing.T) {
	st, _ := newStore(t)
	dir := newRoot(t)
	root := filepath.Join(dir, "root")
	mkdir(t, dir, "root", 0o755)
	baseImage(t, root)
	link(t, root, "link", "/tmp")
	put(t, root, "full/f", "x")
	before := snapshotOf(t, root)

	good := []Entry{
		deleted("/etc/old"),
		folder("/new"),
		stored(t, st, "/work/train.py", "changed"),
		symlink("/new/link", "x"),
	}
	for i := range 100 {
		good = append(good, stored(t, st, "/new/f"+strconv.Itoa(i), "x"))
	}
	file := stored(t, st, "/zz", "x")
	with := func(change func(*Entry)) Entry {
		e := file
		change(&e)
		return e
	}
	for name, bad := range map[string]Entry{
		"an escape":               with(func(e *Entry) { e.Path = "/../zz" }),
		"a duplicate":             good[1],
		"a pipe":                  with(func(e *Entry) { e.Mode = fs.ModeNamedPipe | 0o644 }),
		"unknown mode bits":       with(func(e *Entry) { e.Mode |= fs.ModeAppend }),
		"a negative size":         with(func(e *Entry) { e.Size = -1 }),
		"a size with no chunks":   with(func(e *Entry) { e.Chunks = nil }),
		"a size beyond chunks":    with(func(e *Entry) { e.Size = chunker.MaxSize + 1 }),
		"a negative owner":        with(func(e *Entry) { e.UID = -1 }),
		"a file with a target":    with(func(e *Entry) { e.Link = "x" }),
		"a link with no target":   symlink("/zz", ""),
		"a NUL in a target":       symlink("/zz", "a\x00"),
		"a name too long":         with(func(e *Entry) { e.Path = "/" + strings.Repeat("x", 256) }),
		"below a file":            with(func(e *Entry) { e.Path = "/etc/os/x" }),
		"below a link":            with(func(e *Entry) { e.Path = "/link/x" }),
		"below an indexed link":   with(func(e *Entry) { e.Path = "/new/link/x" }),
		"a folder that is in use": with(func(e *Entry) { e.Path = "/full" }),
	} {
		err := apply(st, root, Index{Entries: append(slices.Clone(good), bad)})
		assert.Error(t, err, name)
		assert.Equal(t, before, snapshotOf(t, root), name)
	}
}

func TestApplyCreatesMissingParents(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	require.NoError(t, apply(st, root, Index{Entries: []Entry{stored(t, st, "/a/b/c", "c")}}))
	for _, p := range []string{"a", "a/b"} {
		info, err := os.Lstat(filepath.Join(root, p))
		require.NoError(t, err)
		assert.Equal(t, fs.ModeDir|0o755, info.Mode(), p)
	}
}

func TestApplyFailureKeepsTheOldFile(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	put(t, root, "f", "old")
	before := snapshotOf(t, root)

	short := stored(t, st, "/f", "new content")
	short.Size--
	long := stored(t, st, "/f", "new content")
	long.Size++
	lost := stored(t, st, "/f", "new content")
	lost.Chunks = []crypt.ID{{9}}
	for name, e := range map[string]Entry{"too much": short, "too little": long, "a lost chunk": lost} {
		err := apply(st, root, Index{Entries: []Entry{e}})
		assert.ErrorContains(t, err, "/f", name)
		assert.Equal(t, before, snapshotOf(t, root), name) // no temporary file either
	}
}

func TestApplyNeverFollowsALinkThatAppears(t *testing.T) {
	st, _ := newStore(t)
	for name, e := range map[string]Entry{
		"a file": stored(t, st, "/work/d/x", "x"),
		"a link": symlink("/work/d/x", "y"),
	} {
		dir := newRoot(t)
		root, outside := filepath.Join(dir, "root"), filepath.Join(dir, "outside")
		mkdir(t, root, "work/d", 0o755)
		mkdir(t, dir, "outside", 0o755)
		var once sync.Once
		beforeWrite = func(string) {
			once.Do(func() {
				remove(t, root, "work/d")
				link(t, root, "work/d", outside)
			})
		}
		t.Cleanup(func() { beforeWrite = nil })

		assert.Error(t, apply(st, root, Index{Entries: []Entry{e}}), name)
		assert.Empty(t, snapshotOf(t, outside), name)
	}
}

// contents reads back every file in idx.
func contents(t *testing.T, st *store.Store, idx Index) map[string]string {
	t.Helper()
	all := map[string]string{}
	for _, e := range idx.Entries {
		if !e.Deleted && e.Mode.IsRegular() {
			var data strings.Builder
			require.NoError(t, st.GetBlob(ctx, domain, e.Chunks, &data))
			all[e.Path] = data.String()
		}
	}
	return all
}

const secret = "SECRET-TOKEN"

func TestCredentialsNeverCaptured(t *testing.T) {
	for name, setUp := range map[string]func(t *testing.T, root string){
		"a cache folder that is a link": func(t *testing.T, root string) {
			link(t, root, "root/.cache", "/work/cache")
			put(t, root, "work/cache/huggingface/token", secret)
			put(t, root, "work/cache/huggingface/stored_tokens", secret)
		},
		"a relative link that climbs past the root": func(t *testing.T, root string) {
			link(t, root, "root/.claude", "../../../../work/claude")
			put(t, root, "work/claude/.credentials.json", secret)
		},
		"a chain of links": func(t *testing.T, root string) {
			link(t, root, "root", "/home/me")
			link(t, root, "home/me/.ssh", "../../data/keys")
			put(t, root, "data/keys/id", secret)
		},
		"a credential that is a link": func(t *testing.T, root string) {
			link(t, root, "root/.netrc", "/work/netrc")
			put(t, root, "work/netrc", secret)
		},
		"a link to an odd name": func(t *testing.T, root string) {
			const odd = "work/[a]*?\\x/caf\xe9" // pattern characters, and not UTF-8
			link(t, root, "root/.git-credentials", "/"+odd)
			put(t, root, odd, secret)
		},
		"a link inside a credential folder": func(t *testing.T, root string) {
			link(t, root, "root/.ssh/id", "/work/key")
			put(t, root, "work/key", secret)
		},
		"a hard link": func(t *testing.T, root string) {
			put(t, root, "root/.claude/.credentials.json", secret)
			require.NoError(t, os.Link(filepath.Join(root, "root/.claude/.credentials.json"), filepath.Join(root, "work/copy")))
		},
		"a hard link into a credential folder": func(t *testing.T, root string) {
			put(t, root, "root/.ssh/deep/id", secret)
			require.NoError(t, os.Link(filepath.Join(root, "root/.ssh/deep/id"), filepath.Join(root, "work/copy")))
		},
		"a backup beside the credential": func(t *testing.T, root string) {
			put(t, root, "root/.netrc.bak", secret)
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, _ := newStore(t)
			root := newRoot(t)
			mkdir(t, root, "work", 0o755)
			base := scan(t, root)
			setUp(t, root)
			put(t, root, "work/mine", "mine")

			// Whatever the caller's excludes hold.
			for _, ex := range []envdiff.Excludes{nil, envdiff.DefaultExcludes()} {
				idx, err := Capture(ctx, st, domain, root, base, ex, nil)
				require.NoError(t, err)
				got := contents(t, st, idx)
				assert.Equal(t, "mine", got["/work/mine"])
				for p, content := range got {
					assert.NotEqual(t, secret, content, p)
				}
			}
		})
	}
}

func TestEstimateLeavesCredentialsOut(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	link(t, root, "root/.cache", "/work/cache")
	put(t, root, "work/cache/huggingface/token", secret)

	n, err := Estimate(ctx, st, domain, root, base, nil, nil)
	require.NoError(t, err)
	assert.Zero(t, n)
}

// A program writes a new credential to a temporary file and renames it into
// place while that file is being read.
func TestCredentialsNeverCapturedWhenRenamedIntoPlace(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	mkdir(t, root, "root/.claude", 0o755)
	base := scan(t, root)
	put(t, root, "root/.claude/new-123", secret)
	var once sync.Once
	r.onExists = func() {
		once.Do(func() {
			assert.NoError(t, os.Rename(filepath.Join(root, "root/.claude/new-123"), filepath.Join(root, "root/.claude/.credentials.json")))
		})
	}

	idx := capture(t, st, root, base)
	assert.Empty(t, contents(t, st, idx))
}

// Only credentials are looked for again: a checkpoint replaced as training goes
// on must not start the capture over.
func TestCaptureKeepsGoingWhenAFileIsReplaced(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "work/checkpoint", "one")
	diffs := 0
	afterDiff = func() { diffs++ }
	t.Cleanup(func() { afterDiff = nil })
	var once sync.Once
	r.onExists = func() {
		once.Do(func() {
			put(t, root, "work/next", "two")
			assert.NoError(t, os.Rename(filepath.Join(root, "work/next"), filepath.Join(root, "work/checkpoint")))
		})
	}

	idx := capture(t, st, root, base)
	assert.Equal(t, map[string]string{"/work/checkpoint": "one"}, contents(t, st, idx))
	assert.Equal(t, 1, diffs)
}

// Only credentials are followed: a link from an excluded folder to the work
// must not leave the work out.
func TestCaptureDoesNotResolveOtherExcludes(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	link(t, root, "mnt", "/work")
	put(t, root, "work/model", "weights")

	idx := capture(t, st, root, base)
	assert.Equal(t, map[string]string{"/work/model": "weights"}, contents(t, st, idx))
}

func TestCredentialLinkToTheRoot(t *testing.T) {
	st, _ := newStore(t)
	for name, at := range map[string]string{"a folder": "root/.ssh", "a file": "root/.netrc"} {
		root := newRoot(t)
		link(t, root, at, "/")
		_, err := Capture(ctx, st, domain, root, envdiff.BaseIndex{}, nil, nil)
		assert.ErrorContains(t, err, "the root", name)
	}
}

// A loop leads to no file, so there is nothing to keep out and nothing to stop
// the work being saved.
func TestCredentialLinkLoop(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	link(t, root, "root/.ssh", "/root/.ssh")
	put(t, root, "work/mine", "mine")

	idx := capture(t, st, root, base)
	assert.Equal(t, "mine", contents(t, st, idx)["/work/mine"])
}

func TestTypeChangeAfterDiff(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "work/out", "a file")
	var once sync.Once
	afterDiff = func() {
		once.Do(func() {
			remove(t, root, "work/out")
			put(t, root, "work/out/inner", "inside")
		})
	}
	t.Cleanup(func() { afterDiff = nil })

	idx := capture(t, st, root, base)
	assert.Equal(t, map[string]string{"/work/out/inner": "inside"}, contents(t, st, idx))
}

// A login that is refreshed frees its inode, which a new work file may get. Here
// the file itself is moved and written anew, which comes to the same.
func TestWorkInTheInodeOfAnOldCredential(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "root/.netrc", "hush")
	put(t, root, "work/out", "old")
	var once sync.Once
	afterDiff = func() {
		once.Do(func() {
			require.NoError(t, os.Rename(filepath.Join(root, "root/.netrc"), filepath.Join(root, "work/out")))
			put(t, root, "work/out", "new work")
			put(t, root, "root/.netrc", "refreshed")
		})
	}
	t.Cleanup(func() { afterDiff = nil })

	idx := capture(t, st, root, base)
	assert.Equal(t, map[string]string{"/work/out": "new work"}, contents(t, st, idx))
}

func TestCaptureStopsAtTheSizeAtOpening(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	start := random(t, 3<<20)
	put(t, root, "log", start)
	more := random(t, 1<<20)
	var mu sync.Mutex
	appends := 0
	r.onExists = func() {
		mu.Lock()
		defer mu.Unlock()
		// Bounded, so that reading to the end still ends.
		if appends++; appends > 10 {
			return
		}
		f, err := os.OpenFile(filepath.Join(root, "log"), os.O_APPEND|os.O_WRONLY, 0)
		if !assert.NoError(t, err) {
			return
		}
		_, err = f.WriteString(more)
		assert.NoError(t, errors.Join(err, f.Close()))
	}

	idx := capture(t, st, root, base)
	require.Positive(t, appends)
	require.Len(t, idx.Entries, 1)
	assert.EqualValues(t, len(start), idx.Entries[0].Size)
	assert.True(t, contents(t, st, idx)["/log"] == start)
}

func TestCaptureStoresAShrunkFileAsRead(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	// Chunks are stored beside the reading, so on a busy machine the file is read
	// on for a while before it is cut. The cut is far behind that.
	whole := random(t, 72<<20)
	const left = 64 << 20
	put(t, root, "log", whole)
	var once sync.Once
	r.onExists = func() {
		once.Do(func() { assert.NoError(t, os.Truncate(filepath.Join(root, "log"), left)) })
	}

	idx := capture(t, st, root, base)
	require.Len(t, idx.Entries, 1)
	assert.EqualValues(t, left, idx.Entries[0].Size)
	assert.True(t, contents(t, st, idx)["/log"] == whole[:left])
}

func TestCaptureLeavesExcludedFilesOut(t *testing.T) {
	st, _ := newStore(t)
	session := newRoot(t)
	baseImage(t, session)
	base := scan(t, session)
	put(t, session, "etc/hosts", "another host entirely")
	put(t, session, "tmp/scratch", "x")
	put(t, session, "root/.netrc", secret)
	put(t, session, "work/new", "new")

	idx := capture(t, st, session, base)
	// /root is a new folder; what is in it is excluded, as is all of /tmp.
	assert.Equal(t, []string{"/root", "/work/new"}, paths(idx))
}

func TestRoundTripFolderBecomesFile(t *testing.T) {
	st, _ := newStore(t)
	image := func(root string) {
		put(t, root, "work/out/a", "a")
		put(t, root, "work/out/deep/b", "b")
	}
	session := newRoot(t)
	image(session)
	base := scan(t, session)
	remove(t, session, "work/out")
	put(t, session, "work/out", "now a file")

	idx := capture(t, st, session, base)
	target := newRoot(t)
	image(target)
	require.NoError(t, apply(st, target, idx))
	assert.Equal(t, snapshotOf(t, session), snapshotOf(t, target))
}

func TestRoundTripOwners(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("only root can give files away")
	}
	st, _ := newStore(t)
	session := newRoot(t)
	baseImage(t, session)
	base := scan(t, session)
	put(t, session, "work/theirs/suid", "x")
	link(t, session, "work/theirs/link", "suid")
	for _, p := range []string{"work/theirs", "work/theirs/suid", "work/theirs/link"} {
		require.NoError(t, os.Lchown(filepath.Join(session, p), 1234, 2345))
	}
	// After the owner: changing it clears setuid.
	require.NoError(t, os.Chmod(filepath.Join(session, "work/theirs/suid"), 0o755|fs.ModeSetuid))

	idx := capture(t, st, session, base)
	target := restored(t, st, session, idx)
	got := snapshotOf(t, target)["/work/theirs/suid"]
	assert.True(t, strings.HasPrefix(got, "urwxr-xr-x 1234:2345 "), got)
}

// Where a link leads is a name, even if it reads as a pattern: it must neither
// take in other files nor stop the capture.
func TestCredentialLinkTargetIsNotAPattern(t *testing.T) {
	st, _ := newStore(t)
	for target, neighbour := range map[string]string{"k*": "kept", "k?": "ky", "[k]": "k", "[k": "k"} {
		root := newRoot(t)
		base := scan(t, root)
		link(t, root, "root/.netrc", "/work/"+target)
		put(t, root, "work/"+target, secret)
		put(t, root, "work/"+neighbour, "mine")

		idx := capture(t, st, root, base)
		assert.Equal(t, map[string]string{"/work/" + neighbour: "mine"}, contents(t, st, idx), target)
	}
}

func TestTokenizersAreCaptured(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	link(t, root, "root/.cache/huggingface", "/work/hf")
	for _, name := range []string{"token", "token.lock", "stored_tokens", "stored_tokens.lock"} {
		put(t, root, "work/hf/"+name, secret)
	}
	for _, name := range []string{"tokenizer.json", "tokenizers/x", "tokenized_data/y"} {
		put(t, root, "work/hf/"+name, "vocabulary")
	}

	idx := capture(t, st, root, base)
	assert.Equal(t, map[string]string{
		"/work/hf/tokenizer.json":   "vocabulary",
		"/work/hf/tokenizers/x":     "vocabulary",
		"/work/hf/tokenized_data/y": "vocabulary",
	}, contents(t, st, idx))
}

// Keys kept in a work folder would take all of it out of the snapshot.
func TestCredentialFolderLinkedToAWorkFolder(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	link(t, root, "root/.ssh", "/work")
	put(t, root, "work/model", "weights")

	for _, ex := range []envdiff.Excludes{nil, envdiff.DefaultExcludes()} {
		_, captured := Capture(ctx, st, domain, root, base, ex, nil)
		_, estimated := Estimate(ctx, st, domain, root, base, ex, nil)
		for _, err := range []error{captured, estimated} {
			assert.ErrorContains(t, err, "/root/.ssh leads to /work")
			assert.ErrorContains(t, err, "a folder of their own")
		}
	}

	// A folder of their own is all it takes.
	remove(t, root, "root/.ssh")
	link(t, root, "root/.ssh", "/work/keys")
	put(t, root, "work/keys/id", secret)
	assert.Equal(t, map[string]string{"/work/model": "weights"}, contents(t, st, capture(t, st, root, base)))
}

// A listed file is replaced by the credential file before it is opened, as a
// program keeping a backup might do, and a new credential takes its place.
func TestCredentialsNeverCapturedWhenMovedOntoAListedFile(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "root/.netrc", secret)
	put(t, root, "work/mine", "mine")
	put(t, root, "work/other", "other")
	var once sync.Once
	onRead(t, func(p string) {
		if p == "/work/mine" {
			once.Do(func() {
				require.NoError(t, os.Rename(filepath.Join(root, "root/.netrc"), filepath.Join(root, "work/mine")))
				put(t, root, "root/.netrc", "a newer secret")
			})
		}
	})

	idx := capture(t, st, root, base)
	assert.Equal(t, map[string]string{"/work/other": "other"}, contents(t, st, idx))
}

// A link can be replaced while it is being followed.
func TestCredentialLinkReplacedWhileFollowed(t *testing.T) {
	root := newRoot(t)
	put(t, root, "file", "x")
	tr, err := openTree(root)
	require.NoError(t, err)
	defer tr.close()

	for _, p := range []string{"/file", "/gone", "/file/below"} {
		_, err := targetOf(tr, p)
		assert.ErrorIs(t, err, errChanged, p)
	}
}

func TestLatestManifestReadsNoIndex(t *testing.T) {
	st, r := newStore(t)
	_, err := LatestManifest(ctx, st, domain, "demo")
	assert.ErrorIs(t, err, ErrNoSnapshot)

	saved := save(t, st, "", Index{})
	m, err := LatestManifest(ctx, st, domain, "demo")
	require.NoError(t, err)
	require.Equal(t, saved.ID, m.ID)
	require.NotEmpty(t, m.Index)
	for _, id := range m.Index {
		require.NoError(t, os.Remove(filepath.Join(r.root, "chunks", id.String()[:2], id.String())))
	}
	got, err := LatestManifest(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, m.ID, got.ID)
	assert.Equal(t, m.Index, got.Index)
	_, _, err = Latest(ctx, st, domain, "demo")
	assert.ErrorIs(t, err, store.ErrCorrupt)

	require.NoError(t, r.Backend.Put(ctx, "snapshots/demo/"+m.ID, []byte("damaged")))
	_, err = LatestManifest(ctx, st, domain, "demo")
	assert.ErrorIs(t, err, store.ErrCorrupt)
}

func TestLatestTime(t *testing.T) {
	st, r := newStore(t)
	_, _, err := LatestTime(ctx, st, "demo")
	assert.ErrorIs(t, err, ErrNoSnapshot)

	old := NewID(baseTime, "")
	newest := NewID(baseTime.Add(time.Hour), "")
	// Only the names are read, and what is not a snapshot ID is passed over.
	for _, name := range []string{old, newest, "zz"} {
		require.NoError(t, r.Backend.Put(ctx, "snapshots/demo/"+name, []byte("junk")))
	}
	id, at, err := LatestTime(ctx, st, "demo")
	require.NoError(t, err)
	assert.Equal(t, newest, id)
	assert.Equal(t, baseTime.Add(time.Hour).Truncate(time.Second), at)

	assert.True(t, ValidID(newest))
	// Fixed, so that it has letters to get wrong.
	for _, bad := range []string{"", "zz", newest + "0", "20200102T030405Z-ABCDEF01"} {
		assert.False(t, ValidID(bad), "%q", bad)
	}
}

// A past host still has the session's keys, so it can seal whatever it likes.
func TestAManifestSwappedUnderAPinnedIDIsNotRead(t *testing.T) {
	near, far := backend.NewLocal("near", t.TempDir()), backend.NewLocal("far", t.TempDir())
	both := store.New([]backend.Backend{near, far}, nil, testPol)
	m := Manifest{ID: NewID(time.Now(), ""), Session: "demo", BaseImage: "mine"}
	ref, err := Save(ctx, both, domain, m, Index{})
	require.NoError(t, err)
	require.True(t, ref.Pinned())

	forged := Manifest{ID: m.ID, Session: "demo", BaseImage: "forged"}
	_, err = Save(ctx, store.New([]backend.Backend{near}, nil, testPol), domain, forged, Index{})
	require.NoError(t, err)
	got, _, err := ReadManifest(ctx, both, domain, "demo", Ref{ID: m.ID})
	require.NoError(t, err)
	require.Equal(t, "forged", got.BaseImage, "the ID alone does not tell")

	got, _, err = Read(ctx, both, domain, "demo", ref)
	require.NoError(t, err)
	assert.Equal(t, "mine", got.BaseImage)
	got, again, err := ReadManifest(ctx, store.New([]backend.Backend{near}, nil, testPol), domain, "demo", Ref{ID: m.ID})
	require.NoError(t, err)
	assert.Equal(t, "mine", got.BaseImage, "the forged copy was replaced")
	assert.Equal(t, ref, again)

	_, err = Save(ctx, both, domain, forged, Index{})
	require.NoError(t, err)
	_, _, err = ReadManifest(ctx, both, domain, "demo", ref)
	assert.ErrorIs(t, err, store.ErrCorrupt)
	copies, err := both.CheckSealed(ctx, domain, "snapshots/demo/"+m.ID, ref.Digest)
	require.NoError(t, err)
	assert.Zero(t, copies.Valid)
}

func TestPinned(t *testing.T) {
	good := Ref{ID: "20260102T030405Z-01020304", Digest: strings.Repeat("ab", 32)}
	assert.True(t, good.Pinned())
	for _, bad := range []Ref{{}, {ID: good.ID}, {Digest: good.Digest}, {ID: "../x", Digest: good.Digest},
		{ID: good.ID, Digest: strings.Repeat("AB", 32)}, {ID: good.ID, Digest: "ab"}} {
		assert.False(t, bad.Pinned(), "%+v", bad)
	}
}
