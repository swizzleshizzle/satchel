package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/crypt"
)

// Sealing adds a 24-byte nonce and a 16-byte tag.
const sealOverhead = 40

const testPol = chunker.Pol(0x3DA3358B4DC173)

var (
	ctx    = context.Background()
	domain = crypt.SessionDomain(crypt.Key{1}, "demo")
	errNet = errors.New("network trouble")
)

// fake is a local replica whose calls can be made to fail or be watched. Its
// fields must be set while no call is running.
type fake struct {
	backend.Backend

	getErr, existsErr, putErr, listErr error
	usageFailures                      int                                 // how many readings fail before one works
	beforePut                          func(context.Context, string) error // may block
	beforeUsage                        func()
	afterGet                           func()
	others                             int64 // what other programs hold, on top of what is stored
	discard                            bool  // accept puts without storing them

	mu           sync.Mutex
	puts, usages int
}

func newFake(t *testing.T, name string) *fake {
	return &fake{Backend: backend.NewLocal(name, t.TempDir())}
}

func (f *fake) Put(ctx context.Context, name string, data []byte) error {
	f.mu.Lock()
	f.puts++
	f.mu.Unlock()
	if f.beforePut != nil {
		if err := f.beforePut(ctx, name); err != nil {
			return err
		}
	}
	if f.putErr != nil {
		return f.putErr
	}
	if f.discard {
		return nil
	}
	return f.Backend.Put(ctx, name, data)
}

func (f *fake) Get(ctx context.Context, name string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	data, err := f.Backend.Get(ctx, name)
	if f.afterGet != nil {
		f.afterGet()
	}
	return data, err
}

func (f *fake) Exists(ctx context.Context, name string) (bool, error) {
	if f.existsErr != nil {
		return false, f.existsErr
	}
	return f.Backend.Exists(ctx, name)
}

func (f *fake) List(ctx context.Context, prefix string) ([]string, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.Backend.List(ctx, prefix)
}

func (f *fake) Usage(ctx context.Context) (int64, error) {
	f.mu.Lock()
	f.usages++
	fail := f.usageFailures > 0
	if fail {
		f.usageFailures--
	}
	f.mu.Unlock()
	if f.beforeUsage != nil {
		f.beforeUsage()
	}
	if fail {
		return 0, errNet
	}
	used, err := f.Backend.Usage(ctx)
	return used + f.others, err
}

func (f *fake) calls() (puts, usages int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.puts, f.usages
}

// pair is a store over two replicas, the second limited if limit >= 0.
func pair(t *testing.T, limit int64) (*Store, *fake, *fake) {
	t.Helper()
	home, cloud := newFake(t, "home"), newFake(t, "cloud")
	limits := map[string]int64{}
	if limit >= 0 {
		limits["cloud"] = limit
	}
	return New([]backend.Backend{home, cloud}, limits, testPol), home, cloud
}

// plain returns n bytes that differ between seeds.
func plain(n, seed int) []byte {
	b := bytes.Repeat([]byte{'x'}, n)
	b[0], b[1] = byte(seed), byte(seed>>8)
	return b
}

func stored(t *testing.T, b backend.Backend) map[string]string {
	t.Helper()
	real := b
	if f, ok := b.(*fake); ok {
		real = f.Backend
	}
	names, err := real.List(ctx, "")
	require.NoError(t, err)
	objects := map[string]string{}
	for _, n := range names {
		data, err := real.Get(ctx, n)
		require.NoError(t, err)
		objects[n] = string(data)
	}
	return objects
}

func size(t *testing.T, b backend.Backend) int64 {
	t.Helper()
	var total int64
	for _, data := range stored(t, b) {
		total += int64(len(data))
	}
	return total
}

// raw writes to a replica behind the store's back, as another program would.
func raw(t *testing.T, f *fake, name string, data []byte) {
	t.Helper()
	require.NoError(t, f.Backend.Put(ctx, name, data))
}

func room(t *testing.T, s *Store) int64 {
	t.Helper()
	n, err := s.Room(ctx)
	require.NoError(t, err)
	return n
}

func TestDedup(t *testing.T) {
	s, home, cloud := pair(t, 1000)
	first, err := s.PutChunk(ctx, domain, []byte("hello"))
	require.NoError(t, err)
	second, err := s.PutChunk(ctx, domain, []byte("hello"))
	require.NoError(t, err)
	assert.Equal(t, first, second)
	assert.Equal(t, domain.ChunkID([]byte("hello")), first)
	for _, f := range []*fake{home, cloud} {
		puts, _ := f.calls()
		assert.Equal(t, 1, puts, f.Name())
		assert.Len(t, stored(t, f), 1, f.Name())
		assert.Contains(t, stored(t, f), "chunks/"+first.String()[:2]+"/"+first.String())
	}
	_, usages := cloud.calls()
	assert.Equal(t, 1, usages, "a chunk that is already there needs no reading")
	_, usages = home.calls()
	assert.Zero(t, usages, "an unlimited replica is never measured")
}

func TestPutChunkWritesOnlyWhereMissing(t *testing.T) {
	s, home, cloud := pair(t, 0)
	// The capped replica already has it, so its full cap does not matter.
	raw(t, cloud, chunkName(domain.ChunkID([]byte("hello"))), []byte("whatever"))
	_, err := s.PutChunk(ctx, domain, []byte("hello"))
	require.NoError(t, err)
	assert.Len(t, stored(t, home), 1)
	puts, usages := cloud.calls()
	assert.Zero(t, puts)
	assert.Zero(t, usages)
}

func TestGetRepairsCorruptReplica(t *testing.T) {
	s, home, cloud := pair(t, -1)
	id, err := s.PutChunk(ctx, domain, []byte("precious"))
	require.NoError(t, err)
	raw(t, home, chunkName(id), []byte("garbage"))

	got, err := s.GetChunk(ctx, domain, id)
	require.NoError(t, err)
	assert.Equal(t, "precious", string(got))
	assert.Equal(t, stored(t, cloud), stored(t, home))
}

func TestGetDetectsSwappedChunk(t *testing.T) {
	s, home, cloud := pair(t, -1)
	a, err := s.PutChunk(ctx, domain, []byte("chunk a"))
	require.NoError(t, err)
	b, err := s.PutChunk(ctx, domain, []byte("chunk b"))
	require.NoError(t, err)
	for _, f := range []*fake{home, cloud} {
		raw(t, f, chunkName(a), []byte(stored(t, f)[chunkName(b)]))
	}
	got, err := s.GetChunk(ctx, domain, a)
	assert.ErrorIs(t, err, ErrCorrupt)
	assert.Nil(t, got)
}

func TestGetChunkMissingEverywhere(t *testing.T) {
	s, _, _ := pair(t, -1)
	_, err := s.GetChunk(ctx, domain, crypt.ID{7})
	assert.ErrorIs(t, err, ErrCorrupt)
}

type note struct {
	Text string `json:"text"`
	N    int    `json:"n,omitempty"`
}

func TestSealedRoundTrip(t *testing.T) {
	s, home, cloud := pair(t, -1)
	require.NoError(t, s.PutSealed(ctx, domain, "snapshots/demo/a", note{Text: "one", N: 1}))
	var got note
	require.NoError(t, s.GetSealed(ctx, domain, "snapshots/demo/a", &got))
	assert.Equal(t, note{Text: "one", N: 1}, got)
	assert.Equal(t, stored(t, home), stored(t, cloud))
	opened, err := domain.Open(crypt.ObjectPlace("snapshots/demo/a"), []byte(stored(t, home)["snapshots/demo/a"]))
	require.NoError(t, err)
	assert.JSONEq(t, `{"text":"one","n":1}`, string(opened))
}

func TestGetSealedDetectsSwap(t *testing.T) {
	s, home, cloud := pair(t, -1)
	require.NoError(t, s.PutSealed(ctx, domain, "snapshots/demo/a", note{Text: "a"}))
	require.NoError(t, s.PutSealed(ctx, domain, "snapshots/demo/b", note{Text: "b"}))
	for _, f := range []*fake{home, cloud} {
		raw(t, f, "snapshots/demo/a", []byte(stored(t, f)["snapshots/demo/b"]))
	}
	var got note
	assert.ErrorIs(t, s.GetSealed(ctx, domain, "snapshots/demo/a", &got), ErrCorrupt)
	assert.Zero(t, got, "a rejected copy reached the caller")
}

func TestGetSealedRepairsMissing(t *testing.T) {
	s, home, cloud := pair(t, -1)
	require.NoError(t, New([]backend.Backend{cloud}, nil, testPol).PutSealed(ctx, domain, "snapshots/demo/a", note{Text: "far"}))
	require.Empty(t, stored(t, home))

	var got note
	require.NoError(t, s.GetSealed(ctx, domain, "snapshots/demo/a", &got))
	assert.Equal(t, "far", got.Text)
	assert.Equal(t, stored(t, cloud), stored(t, home))
}

// Replica 0 has no lease, and a newer one is written between the reader
// fetching the old one and returning it.
func TestGetSealedNeverRevertsNewerValue(t *testing.T) {
	s, _, cloud := pair(t, -1)
	const name = "sessions/demo/lease"
	require.NoError(t, New([]backend.Backend{cloud}, nil, testPol).PutSealed(ctx, domain, name, note{Text: "V1"}))
	var once sync.Once
	cloud.afterGet = func() {
		once.Do(func() { require.NoError(t, s.PutSealed(ctx, domain, name, note{Text: "V2"})) })
	}

	var got note
	require.NoError(t, s.GetSealed(ctx, domain, name, &got))
	require.NoError(t, s.GetSealed(ctx, domain, name, &got))
	assert.Equal(t, "V2", got.Text)
}

func TestGetSealedNeverRepairsSessions(t *testing.T) {
	s, home, cloud := pair(t, -1)
	const name = "sessions/demo/health"
	require.NoError(t, New([]backend.Backend{cloud}, nil, testPol).PutSealed(ctx, domain, name, note{Text: "far"}))
	for _, what := range []string{"missing", "invalid"} {
		if what == "invalid" {
			raw(t, home, name, []byte("garbage"))
		}
		var got note
		require.NoError(t, s.GetSealed(ctx, domain, name, &got), what)
		assert.Equal(t, "far", got.Text, what)
	}
	puts, _ := home.calls()
	assert.Zero(t, puts)
}

func TestGetSealedNoCopy(t *testing.T) {
	s, home, cloud := pair(t, -1)
	var got note
	assert.ErrorIs(t, s.GetSealed(ctx, domain, "sessions/demo/lease", &got), backend.ErrNotFound)

	raw(t, cloud, "sessions/demo/lease", []byte("garbage"))
	err := s.GetSealed(ctx, domain, "sessions/demo/lease", &got)
	assert.ErrorIs(t, err, ErrCorrupt)
	assert.NotErrorIs(t, err, backend.ErrNotFound)

	home.getErr = errNet
	err = s.GetSealed(ctx, domain, "sessions/demo/lease", &got)
	assert.ErrorIs(t, err, errNet)
	assert.NotErrorIs(t, err, ErrCorrupt)
	assert.NotErrorIs(t, err, backend.ErrNotFound)
}

func TestPutSealedFailureKeepsOldValue(t *testing.T) {
	s, home, cloud := pair(t, -1)
	require.NoError(t, s.PutSealed(ctx, domain, "sessions/demo/health", note{Text: "old"}))
	cloud.putErr = errNet
	assert.ErrorIs(t, s.PutSealed(ctx, domain, "sessions/demo/health", note{Text: "new"}), errNet)
	puts, _ := home.calls()
	assert.Equal(t, 1, puts, "the preferred replica was written after a failure")

	var got note
	require.NoError(t, s.GetSealed(ctx, domain, "sessions/demo/health", &got))
	assert.Equal(t, "old", got.Text)
}

func TestGetChunkReplicaDown(t *testing.T) {
	s, home, cloud := pair(t, -1)
	id, err := s.PutChunk(ctx, domain, []byte("precious"))
	require.NoError(t, err)

	home.getErr = errNet
	got, err := s.GetChunk(ctx, domain, id)
	require.NoError(t, err)
	assert.Equal(t, "precious", string(got))
	puts, _ := home.calls()
	assert.Equal(t, 1, puts, "a replica that did not answer was written to")

	raw(t, cloud, chunkName(id), []byte("garbage"))
	for _, what := range []string{"invalid", "missing"} {
		if what == "missing" {
			cloud.Backend = backend.NewLocal("cloud", t.TempDir())
		}
		_, err = s.GetChunk(ctx, domain, id)
		assert.ErrorIs(t, err, errNet, what)
		assert.NotErrorIs(t, err, ErrCorrupt, what)
	}
}

func TestGetReturnsDataWhenRepairFails(t *testing.T) {
	for what, breakRepair := range map[string]func(*Store, *fake){
		"put fails": func(_ *Store, home *fake) { home.putErr = errNet },
		"over the cap": func(s *Store, _ *fake) {
			s.quotas["home"] = &quota{limit: 3}
		},
	} {
		t.Run(what, func(t *testing.T) {
			s, home, cloud := pair(t, -1)
			id, err := New([]backend.Backend{cloud}, nil, testPol).PutChunk(ctx, domain, []byte("precious"))
			require.NoError(t, err)
			breakRepair(s, home)
			got, err := s.GetChunk(ctx, domain, id)
			require.NoError(t, err)
			assert.Equal(t, "precious", string(got))
			assert.Empty(t, stored(t, home))
		})
	}
}

func TestList(t *testing.T) {
	s, home, cloud := pair(t, -1)
	raw(t, home, "snapshots/demo/c", nil)
	raw(t, home, "snapshots/demo/a", nil)
	raw(t, cloud, "snapshots/demo/b", nil)
	raw(t, cloud, "snapshots/demo/a", nil)
	raw(t, cloud, "other", nil)
	got, err := s.List(ctx, "snapshots/demo/")
	require.NoError(t, err)
	assert.Equal(t, []string{"snapshots/demo/a", "snapshots/demo/b", "snapshots/demo/c"}, got)
}

func TestListFailsIfReplicaFails(t *testing.T) {
	s, home, cloud := pair(t, -1)
	raw(t, home, "snapshots/demo/a", nil)
	cloud.listErr = errNet
	got, err := s.List(ctx, "")
	assert.ErrorIs(t, err, errNet)
	assert.Nil(t, got)
}

func TestBlobRoundTrip(t *testing.T) {
	s, home, _ := pair(t, -1)
	data := make([]byte, 20<<20)
	rand.Read(data)
	ids, n, err := s.PutBlob(ctx, domain, bytes.NewReader(data))
	require.NoError(t, err)
	assert.EqualValues(t, len(data), n)
	assert.GreaterOrEqual(t, len(ids), 2)
	assert.Len(t, stored(t, home), len(ids))

	var out bytes.Buffer
	require.NoError(t, s.GetBlob(ctx, domain, ids, &out))
	assert.True(t, bytes.Equal(data, out.Bytes()), "got %d bytes", out.Len())

	ids, n, err = s.PutBlob(ctx, domain, bytes.NewReader(nil))
	require.NoError(t, err)
	assert.Empty(t, ids)
	assert.Zero(t, n)
}

// lastReadFails returns errNet together with its last bytes, then io.EOF.
type lastReadFails struct{ left int }

func (r *lastReadFails) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.left)
	if r.left -= n; r.left == 0 {
		return n, errNet
	}
	return n, nil
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errNet }

func TestBlobErrors(t *testing.T) {
	s, _, _ := pair(t, -1)
	// The chunker takes io.ErrUnexpectedEOF for a normal end, so a source that
	// was cut off would be saved as if whole.
	for _, broken := range []error{errNet, io.ErrUnexpectedEOF} {
		src := io.MultiReader(strings.NewReader("the first half"), iotest.ErrReader(broken))
		ids, _, err := s.PutBlob(ctx, domain, src)
		assert.ErrorIs(t, err, broken)
		assert.Nil(t, ids)
	}

	// An error that arrives with the bytes that fill a buffer, which io.ReadFull
	// drops: the one a short source is read into, and the chunker's.
	for _, n := range []int{chunker.MinSize, chunker.MinSize + 1, 2 * chunker.MinSize} {
		_, _, err := s.PutBlob(ctx, domain, &lastReadFails{left: n})
		assert.ErrorIs(t, err, errNet, "after %d bytes", n)
	}

	ids, _, err := s.PutBlob(ctx, domain, strings.NewReader("data"))
	require.NoError(t, err)
	assert.ErrorIs(t, s.GetBlob(ctx, domain, ids, failingWriter{}), errNet)
	assert.ErrorIs(t, s.GetBlob(ctx, domain, []crypt.ID{{9}}, io.Discard), ErrCorrupt)
}

// together returns a function that waits until it has been called n times.
func together(t *testing.T, n int32) func() {
	var calls atomic.Int32
	all := make(chan struct{})
	return func() {
		if calls.Add(1) == n {
			close(all)
		}
		select {
		case <-all:
		case <-time.After(10 * time.Second):
			t.Error("a chunk waits for another to finish")
		}
	}
}

// blob is random content of several chunks, and what a store calls them.
func blob(t *testing.T, n int) (data []byte, ids []crypt.ID) {
	t.Helper()
	data = make([]byte, n)
	rand.Read(data)
	s := New(nil, nil, testPol)
	require.NoError(t, s.Split(bytes.NewReader(data), func(plain []byte) error {
		ids = append(ids, domain.ChunkID(plain))
		return nil
	}))
	require.Greater(t, len(ids), 4)
	return data, ids
}

// Every chunk takes round trips to a replica far away.
func TestBlobStoresAndReadsSeveralChunksAtOnce(t *testing.T) {
	s, _, cloud := pair(t, -1)
	data, want := blob(t, 24<<20)
	meet := together(t, 4)
	cloud.beforePut = func(context.Context, string) error { meet(); return nil }
	ids, n, err := s.PutBlob(ctx, domain, bytes.NewReader(data))
	require.NoError(t, err)
	assert.EqualValues(t, len(data), n)
	assert.Equal(t, want, ids)
	assert.Empty(t, s.slots)

	far := New([]backend.Backend{cloud}, nil, testPol)
	cloud.afterGet = together(t, 4)
	var out bytes.Buffer
	require.NoError(t, far.GetBlob(ctx, domain, ids, &out))
	assert.True(t, bytes.Equal(data, out.Bytes()))
	assert.Empty(t, far.slots)
}

// The IDs and the content are in order whatever finishes first.
func TestBlobKeepsItsOrder(t *testing.T) {
	s, _, cloud := pair(t, -1)
	data, want := blob(t, 24<<20)
	var calls atomic.Int32
	earlierIsSlower := func() { time.Sleep(time.Duration(max(0, 10-calls.Add(1))) * 10 * time.Millisecond) }
	cloud.beforePut = func(context.Context, string) error { earlierIsSlower(); return nil }
	ids, _, err := s.PutBlob(ctx, domain, bytes.NewReader(data))
	require.NoError(t, err)
	assert.Equal(t, want, ids)

	calls.Store(0)
	cloud.afterGet = earlierIsSlower
	var out bytes.Buffer
	require.NoError(t, New([]backend.Backend{cloud}, nil, testPol).GetBlob(ctx, domain, ids, &out))
	assert.True(t, bytes.Equal(data, out.Bytes()))
}

// The chunks held are bounded for the whole store, and a blob that finds the
// others holding all of them still gets on.
func TestManyBlobsShareTheSlots(t *testing.T) {
	const blobs, slots = 6, 2
	s, _, cloud := pair(t, -1)
	s.slots = make(chan struct{}, slots)
	var now, most atomic.Int32
	busy := func() {
		n := now.Add(1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		time.Sleep(time.Millisecond)
		now.Add(-1)
	}
	cloud.beforePut = func(context.Context, string) error { busy(); return nil }
	far := New([]backend.Backend{cloud}, nil, testPol)
	far.slots = make(chan struct{}, slots)

	var running sync.WaitGroup
	for range blobs {
		data, _ := blob(t, 12<<20)
		running.Go(func() {
			ids, _, err := s.PutBlob(ctx, domain, bytes.NewReader(data))
			assert.NoError(t, err)
			var out bytes.Buffer
			assert.NoError(t, far.GetBlob(ctx, domain, ids, &out))
			assert.True(t, bytes.Equal(data, out.Bytes()))
		})
	}
	done := make(chan struct{})
	go func() { running.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("the blobs wait for each other")
	}
	// Each blob also has the chunk it is at, which it held before too.
	assert.LessOrEqual(t, most.Load(), int32(blobs+slots))
	assert.Empty(t, s.slots)
	assert.Empty(t, far.slots)
}

// A small file is not to wait for the chunks of large ones.
func TestABlobOfOneChunkNeedsNoSlot(t *testing.T) {
	s, _, _ := pair(t, -1)
	s.slots = make(chan struct{}) // never one free
	for _, n := range []int{4, chunker.MinSize, chunker.MinSize + 1} {
		ids, _, err := s.PutBlob(ctx, domain, bytes.NewReader(plain(n, 1)))
		require.NoError(t, err)
		require.Len(t, ids, 1)
		require.NoError(t, s.GetBlob(ctx, domain, ids, io.Discard))
	}
}

// The error is the one that ended the others, and nothing goes on after it.
func TestBlobReturnsTheFirstError(t *testing.T) {
	s, home, _ := pair(t, -1)
	data, ids := blob(t, 24<<20)
	var calls, running atomic.Int32
	wait := func(ctx context.Context) error {
		if calls.Add(1) == 3 {
			return errNet
		}
		running.Add(1)
		defer running.Add(-1)
		select {
		case <-ctx.Done():
			time.Sleep(20 * time.Millisecond)
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return errors.New("not told to stop")
		}
	}
	home.beforePut = func(ctx context.Context, _ string) error { return wait(ctx) }
	got, _, err := s.PutBlob(ctx, domain, bytes.NewReader(data))
	require.ErrorIs(t, err, errNet)
	assert.NotErrorIs(t, err, context.Canceled)
	assert.Nil(t, got)
	assert.Zero(t, running.Load())
	assert.Empty(t, s.slots)

	calls.Store(0)
	far := New([]backend.Backend{waitingGet{home, wait}}, nil, testPol)
	err = far.GetBlob(ctx, domain, ids, io.Discard)
	require.ErrorIs(t, err, errNet)
	assert.NotErrorIs(t, err, context.Canceled)
	assert.Zero(t, running.Load())
	assert.Empty(t, far.slots)
}

// waitingGet is a replica whose reads take as long as wait does.
type waitingGet struct {
	backend.Backend
	wait func(context.Context) error
}

func (w waitingGet) Get(ctx context.Context, name string) ([]byte, error) {
	if err := w.wait(ctx); err != nil {
		return nil, err
	}
	return w.Backend.Get(ctx, name)
}

func TestBlobStopsWithTheContext(t *testing.T) {
	s, home, _ := pair(t, -1)
	data, ids := blob(t, 24<<20)
	var running atomic.Int32
	var cancel context.CancelFunc
	wait := func(ctx context.Context) error {
		if running.Add(1) == 4 {
			cancel()
		}
		defer running.Add(-1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return errors.New("not told to stop")
		}
	}
	home.beforePut = func(ctx context.Context, _ string) error { return wait(ctx) }
	var ending context.Context
	ending, cancel = context.WithCancel(ctx)
	defer cancel()
	_, _, err := s.PutBlob(ending, domain, bytes.NewReader(data))
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, running.Load())
	assert.Empty(t, s.slots)

	far := New([]backend.Backend{waitingGet{home, wait}}, nil, testPol)
	ending, cancel = context.WithCancel(ctx)
	defer cancel()
	require.ErrorIs(t, far.GetBlob(ending, domain, ids, io.Discard), context.Canceled)
	assert.Zero(t, running.Load())
	assert.Empty(t, far.slots)
}

// What was read ahead when the writing fails gives its slots back.
func TestBlobGivesSlotsBackWhenWritingFails(t *testing.T) {
	s, _, _ := pair(t, -1)
	data, _ := blob(t, 12<<20)
	ids, _, err := s.PutBlob(ctx, domain, bytes.NewReader(data))
	require.NoError(t, err)
	require.ErrorIs(t, s.GetBlob(ctx, domain, ids, failingWriter{}), errNet)
	assert.Empty(t, s.slots)
	_, _, err = s.PutBlob(ctx, domain, io.MultiReader(bytes.NewReader(data), iotest.ErrReader(errNet)))
	require.ErrorIs(t, err, errNet)
	assert.Empty(t, s.slots)
}

func TestCheckCounts(t *testing.T) {
	s, home, cloud := pair(t, -1)
	a, err := s.PutChunk(ctx, domain, []byte("chunk a"))
	require.NoError(t, err)
	b, err := s.PutChunk(ctx, domain, []byte("chunk b"))
	require.NoError(t, err)
	cloud.Backend = backend.NewLocal("cloud", t.TempDir())
	raw(t, cloud, chunkName(a), []byte(stored(t, home)[chunkName(a)]))

	got, err := s.Check(ctx, domain, []crypt.ID{a, b, a})
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: 2, FullyReplicated: 2, Repaired: 1, MinCopies: 2}, got)
	assert.Equal(t, stored(t, home), stored(t, cloud))

	// One copy invalid, one missing, one chunk lost altogether.
	raw(t, home, chunkName(a), []byte("garbage"))
	lost := crypt.ID{5}
	raw(t, home, chunkName(lost), []byte("garbage"))
	got, err = s.Check(ctx, domain, []crypt.ID{a, b, lost})
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: 3, FullyReplicated: 2, Missing: 1, Corrupt: 1, Repaired: 1, Lost: 1}, got)
}

func TestCheckCountsRefusedRepairs(t *testing.T) {
	s, home, cloud := pair(t, 0)
	id, err := New([]backend.Backend{home}, nil, testPol).PutChunk(ctx, domain, []byte("chunk"))
	require.NoError(t, err)
	got, err := s.Check(ctx, domain, []crypt.ID{id})
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: 1, Missing: 1, MinCopies: 1}, got)
	assert.Empty(t, stored(t, cloud))
}

func TestCheckStopsRepairingAFullReplica(t *testing.T) {
	s, home, cloud := pair(t, 0)
	only := New([]backend.Backend{home}, nil, testPol)
	var ids []crypt.ID
	for _, data := range []string{"chunk a", "chunk b", "chunk c"} {
		id, err := only.PutChunk(ctx, domain, []byte(data))
		require.NoError(t, err)
		ids = append(ids, id)
	}
	got, err := s.Check(ctx, domain, ids)
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: 3, Missing: 3, MinCopies: 1}, got)
	_, usages := cloud.calls()
	assert.Equal(t, 1, usages, "each refusal costs a billed listing")
}

// With three replicas, neither the copy counts nor FullyReplicated says how close
// the worst chunk is to being lost.
func TestCheckDetailNamesTheWeakestAndTheLost(t *testing.T) {
	home, cloud, third := newFake(t, "home"), newFake(t, "cloud"), newFake(t, "third")
	s := New([]backend.Backend{home, cloud, third}, map[string]int64{"cloud": 0, "third": 0}, testPol)
	only := New([]backend.Backend{home}, nil, testPol)
	weak, err := only.PutChunk(ctx, domain, []byte("on one replica"))
	require.NoError(t, err)
	lost := crypt.ID{5}
	raw(t, home, chunkName(lost), []byte("garbage"))

	health, found, err := s.CheckDetail(ctx, domain, []crypt.ID{weak, lost, lost})
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 3, Chunks: 2, Missing: 4, Corrupt: 1, MinCopies: 0, Lost: 1}, health)
	// A lost chunk is not something one replica lacks and another could give.
	assert.Equal(t, Findings{Lost: []crypt.ID{lost}, Full: map[string]int{"cloud": 1, "third": 1}}, found)

	health, _, err = s.CheckDetail(ctx, domain, []crypt.ID{weak})
	require.NoError(t, err)
	assert.Equal(t, 1, health.MinCopies)
}

// Every read of a replica far away is a round trip, so they must not be made one
// after the other.
func TestCheckReadsSeveralChunksAtOnce(t *testing.T) {
	s, _, cloud := pair(t, -1)
	const together = 4
	var ids []crypt.ID
	for i := range together {
		id, err := s.PutChunk(ctx, domain, []byte{byte(i)})
		require.NoError(t, err)
		ids = append(ids, id)
	}
	var reads atomic.Int32
	all := make(chan struct{})
	cloud.afterGet = func() {
		if reads.Add(1) == together {
			close(all)
		}
		select {
		case <-all:
		case <-time.After(10 * time.Second):
			t.Error("a read waits for another to finish")
		}
	}
	health, err := s.Check(ctx, domain, ids)
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: together, FullyReplicated: together, MinCopies: 2}, health)
}

func TestCheckOfManyChunksCountsAndOrders(t *testing.T) {
	s, home, _ := pair(t, -1)
	only := New([]backend.Backend{home}, nil, testPol)
	var ids, lost []crypt.ID
	want := Health{Replicas: 2}
	for i := range 200 {
		data := fmt.Appendf(nil, "chunk %d", i)
		var id crypt.ID
		var err error
		switch {
		case i%10 == 3:
			id = crypt.ID{9, byte(i)}
			lost = append(lost, id)
			want.Lost++
			want.Missing += 2
		case i%10 == 7:
			id, err = only.PutChunk(ctx, domain, data)
			want.Repaired++
			want.FullyReplicated++
		default:
			id, err = s.PutChunk(ctx, domain, data)
			want.FullyReplicated++
		}
		require.NoError(t, err)
		ids = append(ids, id)
		want.Chunks++
	}
	health, found, err := s.CheckDetail(ctx, domain, append(ids, ids...))
	require.NoError(t, err)
	assert.Equal(t, want, health)
	assert.Equal(t, Findings{Lost: lost}, found)
}

// A record must never claim to survive the loss of -1 backends.
func TestCheckOfNothing(t *testing.T) {
	s, _, _ := pair(t, -1)
	health, found, err := s.CheckDetail(ctx, domain, nil)
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, MinCopies: 2}, health)
	assert.Zero(t, found)
}

func TestCheckFailsIfReplicaDoesNotAnswer(t *testing.T) {
	s, _, cloud := pair(t, -1)
	id, err := s.PutChunk(ctx, domain, []byte("chunk"))
	require.NoError(t, err)
	cloud.getErr = errNet
	got, err := s.Check(ctx, domain, []crypt.ID{id})
	assert.ErrorIs(t, err, errNet)
	assert.Zero(t, got)
}

func TestCheckFailsIfRepairFails(t *testing.T) {
	s, home, cloud := pair(t, -1)
	id, err := New([]backend.Backend{home}, nil, testPol).PutChunk(ctx, domain, []byte("chunk"))
	require.NoError(t, err)
	cloud.putErr = errNet
	got, err := s.Check(ctx, domain, []crypt.ID{id})
	assert.ErrorIs(t, err, errNet)
	assert.Zero(t, got)
}

func TestPutChunkFailsIfReplicaFails(t *testing.T) {
	s, home, cloud := pair(t, -1)
	cloud.putErr = errNet
	_, err := s.PutChunk(ctx, domain, []byte("a"))
	assert.ErrorIs(t, err, errNet)

	cloud.putErr, cloud.existsErr = nil, errNet
	before, _ := home.calls()
	_, err = s.PutChunk(ctx, domain, []byte("b"))
	assert.ErrorIs(t, err, errNet)
	after, _ := home.calls()
	assert.Equal(t, before, after, "written although a replica could not be asked")
}

func TestStorageLimitBlocksWrite(t *testing.T) {
	s, home, cloud := pair(t, 1000)
	raw(t, cloud, "someone-elses", make([]byte, 900))
	before := stored(t, cloud)

	_, err := s.PutChunk(ctx, domain, plain(200-sealOverhead, 1))
	require.ErrorIs(t, err, ErrStorageLimit)
	var limit *LimitError
	require.ErrorAs(t, err, &limit)
	assert.Equal(t, LimitError{Replica: "cloud", Used: 900, Limit: 1000, Size: 200}, *limit)
	for _, want := range []string{`"cloud"`, "900", "1000", "200"} {
		assert.Contains(t, err.Error(), want)
	}
	assert.Empty(t, stored(t, home))
	assert.Equal(t, before, stored(t, cloud))

	_, err = s.PutChunk(ctx, domain, plain(80-sealOverhead, 2))
	require.NoError(t, err)
	assert.EqualValues(t, 980, size(t, cloud))
}

func TestStorageLimitRefusesEveryKindOfWrite(t *testing.T) {
	s, home, cloud := pair(t, 10)
	assert.ErrorIs(t, s.PutSealed(ctx, domain, "snapshots/demo/a", note{}), ErrStorageLimit)
	assert.ErrorIs(t, s.PutBin(ctx, "cloud", "bin/satchel", make([]byte, 11)), ErrStorageLimit)
	_, _, err := s.PutBlob(ctx, domain, strings.NewReader("data"))
	assert.ErrorIs(t, err, ErrStorageLimit)
	assert.Empty(t, stored(t, home))
	assert.Empty(t, stored(t, cloud))

	// A limit of nothing is still a limit, and exactly full is allowed.
	require.NoError(t, s.PutBin(ctx, "cloud", "bin/satchel", make([]byte, 10)))
	assert.ErrorIs(t, s.PutBin(ctx, "cloud", "bin/other", []byte("x")), ErrStorageLimit)
}

func TestStorageLimitConcurrent(t *testing.T) {
	s, home, cloud := pair(t, 1000)
	var wg sync.WaitGroup
	var mu sync.Mutex
	succeeded := 0
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.PutChunk(ctx, domain, plain(100-sealOverhead, i))
			if err != nil {
				assert.ErrorIs(t, err, ErrStorageLimit)
				return
			}
			mu.Lock()
			succeeded++
			mu.Unlock()
		}()
	}
	wg.Wait()
	assert.LessOrEqual(t, size(t, cloud), int64(1000))
	// Readings taken during writes may count them twice, so fewer than ten
	// can get through, but never more.
	assert.LessOrEqual(t, succeeded, 10)
	assert.Positive(t, succeeded)
	assert.Equal(t, stored(t, cloud), stored(t, home), "a refused write changed a replica")
}

func TestStorageLimitNoFalseRefusal(t *testing.T) {
	s, _, cloud := pair(t, 1000)
	const name = "sessions/demo/health"
	value := strings.Repeat("a", 400-sealOverhead-len(`""`))
	for i := range 10 {
		require.NoError(t, s.PutSealed(ctx, domain, name, value), "write %d", i)
	}
	assert.EqualValues(t, 400, size(t, cloud))
}

func TestFailedWriteStaysCounted(t *testing.T) {
	for what, fail := range map[string]func(*fake) context.Context{
		"failed": func(f *fake) context.Context { f.putErr = errNet; return ctx },
		"cancelled": func(f *fake) context.Context {
			c, cancel := context.WithCancel(ctx)
			f.beforePut = func(context.Context, string) error { cancel(); return c.Err() }
			return c
		},
	} {
		t.Run(what, func(t *testing.T) {
			s, _, cloud := pair(t, 300)
			_, err := s.PutChunk(fail(cloud), domain, plain(200-sealOverhead, 1))
			require.Error(t, err)
			cloud.putErr, cloud.beforePut = nil, nil

			_, err = s.PutChunk(ctx, domain, plain(200-sealOverhead, 2))
			require.NoError(t, err)
			_, usages := cloud.calls()
			assert.Equal(t, 2, usages, "the failed write should have forced a second reading")
			assert.EqualValues(t, 100, room(t, s), "the reading did not clear the failed write")
		})
	}
}

func TestUnattemptedWriteIsReleased(t *testing.T) {
	s, home, _ := pair(t, 300)
	home.putErr = errNet
	_, err := s.PutChunk(ctx, domain, plain(200-sealOverhead, 1))
	require.ErrorIs(t, err, errNet)
	assert.EqualValues(t, 300, room(t, s))
}

func TestReadingAddsWritesInFlight(t *testing.T) {
	s, _, cloud := pair(t, 1000)
	started, release := make(chan struct{}), make(chan struct{})
	cloud.beforePut = func(_ context.Context, name string) error {
		if name == "bin/satchel" {
			close(started)
			<-release
		}
		return nil
	}
	done := make(chan error)
	go func() { done <- s.PutBin(ctx, "cloud", "bin/satchel", make([]byte, 400)) }()
	<-started

	assert.EqualValues(t, 600, room(t, s))
	assert.ErrorIs(t, s.PutBin(ctx, "cloud", "bin/big", make([]byte, 700)), ErrStorageLimit)
	close(release)
	require.NoError(t, <-done)
	assert.EqualValues(t, 600, room(t, s))
}

// A writer that has finished must not wait for another caller's reading, and
// that reading must still count the write it may have missed.
func TestWriteReturnsDuringReading(t *testing.T) {
	s, _, cloud := pair(t, 1000)
	writing, finish := make(chan struct{}), make(chan struct{})
	cloud.beforePut = func(context.Context, string) error {
		close(writing)
		<-finish
		return nil
	}
	written := make(chan error)
	go func() { written <- s.PutBin(ctx, "cloud", "bin/satchel", make([]byte, 400)) }()
	<-writing

	reading, resume := make(chan struct{}), make(chan struct{})
	cloud.beforeUsage = func() {
		close(reading)
		<-resume
	}
	left := make(chan int64)
	go func() {
		n, err := s.Room(ctx)
		assert.NoError(t, err)
		left <- n
	}()
	<-reading

	close(finish)
	select {
	case err := <-written:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Error("the write waited for the reading")
		defer func() { <-written }()
	}
	close(resume)
	// Counted twice, in the reading and on top of it: high, which is allowed.
	assert.EqualValues(t, 200, <-left)
}

// An uncapped replica has nothing to count, so writing to it, as a repair of
// the home copy does, must not wait for another replica to be measured.
func TestUncappedWriteDoesNotWaitForReading(t *testing.T) {
	s, home, cloud := pair(t, 1000)
	reading, resume := make(chan struct{}), make(chan struct{})
	cloud.beforeUsage = func() {
		close(reading)
		<-resume
	}
	done := make(chan error)
	go func() {
		_, err := s.Room(ctx)
		done <- err
	}()
	<-reading

	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	assert.NoError(t, s.PutBin(limited, "home", "bin/satchel", []byte("x")))
	assert.Len(t, stored(t, home), 1)
	close(resume)
	require.NoError(t, <-done)
}

func TestUsageReadAgainAfter100MB(t *testing.T) {
	cloud := newFake(t, "cloud")
	cloud.discard = true
	s := New([]backend.Backend{cloud}, map[string]int64{"cloud": 1e9}, testPol)
	data := make([]byte, 50e6)
	require.NoError(t, s.PutBin(ctx, "cloud", "bin/satchel", data))
	// Another program fills the bucket; only a new reading can tell.
	cloud.others = 1e9
	require.NoError(t, s.PutBin(ctx, "cloud", "bin/satchel", data), "not yet due")
	_, usages := cloud.calls()
	assert.Equal(t, 1, usages)

	assert.ErrorIs(t, s.PutBin(ctx, "cloud", "bin/satchel", data), ErrStorageLimit)
	puts, usages := cloud.calls()
	assert.Equal(t, 2, puts)
	assert.Equal(t, 2, usages)
}

// Two processes each count only their own writes between readings, so together
// they pass the cap they were given, but not the limit the user set.
func TestTwoStoresStayUnderTheLimit(t *testing.T) {
	const full = 10_000 // bytes; the re-read interval is scaled down to match
	limits := LimitsFor([]config.ReplicaConfig{{Name: "cloud", Kind: "s3", LimitGB: full / 1e9}})
	cloud := newFake(t, "cloud")
	var stores [2]*Store
	for i := range stores {
		stores[i] = New([]backend.Backend{cloud}, limits, testPol)
		stores[i].reread = 300
	}

	var refused [2]bool
	for n := 0; !refused[0] || !refused[1]; n++ {
		require.Less(t, n, 500, "never refused")
		i := n % 2
		err := stores[i].PutBin(ctx, "cloud", fmt.Sprintf("bin/%d", n), make([]byte, 100))
		if err != nil {
			require.ErrorIs(t, err, ErrStorageLimit)
			refused[i] = true
		}
	}
	assert.LessOrEqual(t, size(t, cloud), int64(full))
}

func TestUsageReadingRetries(t *testing.T) {
	s, _, cloud := pair(t, 1000)
	cloud.usageFailures = 2
	require.NoError(t, s.PutBin(ctx, "cloud", "bin/satchel", []byte("x")))
	_, usages := cloud.calls()
	assert.Equal(t, 3, usages)

	s, home, cloud := pair(t, 1000)
	cloud.usageFailures = 3
	_, err := s.PutChunk(ctx, domain, []byte("x"))
	assert.ErrorIs(t, err, errNet)
	assert.NotErrorIs(t, err, ErrStorageLimit)
	for _, f := range []*fake{home, cloud} {
		puts, _ := f.calls()
		assert.Zero(t, puts, "%s written without a reading", f.Name())
	}
	// The next write asks again.
	_, err = s.PutChunk(ctx, domain, []byte("x"))
	require.NoError(t, err)
}

func TestFailedReadingBeforeRefusal(t *testing.T) {
	s, _, cloud := pair(t, 100)
	require.NoError(t, s.PutBin(ctx, "cloud", "bin/satchel", make([]byte, 80)))
	cloud.usageFailures = 3
	err := s.PutBin(ctx, "cloud", "bin/other", make([]byte, 80))
	assert.ErrorIs(t, err, errNet)
	puts, _ := cloud.calls()
	assert.Equal(t, 1, puts)
}

func TestCancelledWriterStopsWaiting(t *testing.T) {
	s, _, cloud := pair(t, 1000)
	reading, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cloud.beforeUsage = func() {
		once.Do(func() { close(reading); <-release })
	}
	done := make(chan error)
	go func() { done <- s.PutBin(ctx, "cloud", "bin/satchel", []byte("x")) }()
	<-reading

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, s.PutBin(cancelled, "cloud", "bin/other", []byte("x")), context.Canceled)
	_, err := s.Room(cancelled)
	assert.ErrorIs(t, err, context.Canceled)
	close(release)
	require.NoError(t, <-done)
}

func TestUsageAndRoom(t *testing.T) {
	a, b, c := newFake(t, "a"), newFake(t, "b"), newFake(t, "c")
	replicas := []backend.Backend{a, b, c}
	raw(t, a, "x", make([]byte, 7))
	raw(t, b, "x", make([]byte, 30))
	raw(t, c, "x", make([]byte, 50))

	s := New(replicas, map[string]int64{"b": 100, "c": 60}, testPol)
	got, err := s.Usage(ctx)
	require.NoError(t, err)
	assert.Equal(t, []ReplicaUsage{{"a", 7, 0}, {"b", 30, 100}, {"c", 50, 60}}, got)
	assert.EqualValues(t, 10, room(t, s))
	_, usages := a.calls()
	assert.Equal(t, 1, usages, "Room has no use for an unlimited replica's usage")

	raw(t, c, "y", make([]byte, 40))
	assert.Zero(t, room(t, s), "over the limit is no room, not negative room")
	assert.EqualValues(t, math.MaxInt64, room(t, New(replicas, nil, testPol)))

	b.usageFailures = 3
	_, err = s.Usage(ctx)
	assert.ErrorIs(t, err, errNet)
	b.usageFailures = 3
	_, err = s.Room(ctx)
	assert.ErrorIs(t, err, errNet)
}

func TestPutBin(t *testing.T) {
	s, home, cloud := pair(t, -1)
	require.NoError(t, s.PutBin(ctx, "cloud", "bin/satchel", []byte("binary")))
	assert.Equal(t, map[string]string{"bin/satchel": "binary"}, stored(t, cloud))
	assert.Empty(t, stored(t, home))

	for _, name := range []string{"satchel", "bin", "bin/", "chunks/ab/x", "bin/../chunks/x", "/bin/satchel", "binx/satchel"} {
		assert.Error(t, s.PutBin(ctx, "cloud", name, []byte("x")), name)
	}
	assert.Error(t, s.PutBin(ctx, "nowhere", "bin/satchel", []byte("x")))
	puts, _ := cloud.calls()
	assert.Equal(t, 1, puts)
}

func TestS3LimitDefaultsTo9GB(t *testing.T) {
	for _, gb := range []float64{0, -1, math.NaN(), math.Inf(1), math.Inf(-1), 1e300, 1e10} {
		got := LimitsFor([]config.ReplicaConfig{{Name: "cloud", Kind: "s3", LimitGB: gb}})
		assert.Equal(t, map[string]int64{"cloud": 8_550_000_000}, got, "LimitGB %v", gb)
	}
}

func TestLimitsFor(t *testing.T) {
	var rcs []config.ReplicaConfig
	for name, gb := range map[string]float64{"none": 0, "negative": -1, "nan": math.NaN(), "inf": math.Inf(1), "huge": 1e300, "half": 0.5} {
		rcs = append(rcs, config.ReplicaConfig{Name: name, Kind: "local", LimitGB: gb})
	}
	rcs = append(rcs, config.ReplicaConfig{Name: "cloud", Kind: "s3", LimitGB: 12.5})
	slices.SortFunc(rcs, func(a, b config.ReplicaConfig) int { return strings.Compare(a.Name, b.Name) })
	assert.Equal(t, map[string]int64{"half": 475_000_000, "cloud": 11_875_000_000}, LimitsFor(rcs))
}

// split collects what Split hands out.
func split(t *testing.T, s *Store, r io.Reader) (chunks [][]byte, err error) {
	t.Helper()
	err = s.Split(r, func(plain []byte) error {
		chunks = append(chunks, slices.Clone(plain)) // the slice is reused
		return nil
	})
	return chunks, err
}

// Split must cut exactly where the chunker does, or nothing already stored would
// be found again. Short sources never reach the chunker.
func TestSplitMatchesTheChunker(t *testing.T) {
	s, _, _ := pair(t, -1)
	for _, n := range []int{0, 1, chunker.MinSize - 1, chunker.MinSize, chunker.MinSize + 1, chunker.MinSize + 100, 20 << 20} {
		data := make([]byte, n)
		_, err := rand.Read(data)
		require.NoError(t, err)

		var want [][]byte
		c := chunker.New(bytes.NewReader(data), testPol)
		for {
			chunk, err := c.Next(nil)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			want = append(want, slices.Clone(chunk.Data))
		}

		// Twice, the second time on reused buffers.
		for range 2 {
			got, err := split(t, s, bytes.NewReader(data))
			require.NoError(t, err)
			require.Equal(t, len(want), len(got), "size %d", n)
			for i := range want {
				require.True(t, bytes.Equal(want[i], got[i]), "size %d, chunk %d", n, i)
			}
		}
	}
}

func TestSplitCutOffSource(t *testing.T) {
	s, _, _ := pair(t, -1)
	for _, n := range []int{0, 100, chunker.MinSize + 1, 3 << 20} {
		for _, cut := range []error{io.ErrUnexpectedEOF, errNet} {
			r := io.MultiReader(bytes.NewReader(make([]byte, n)), iotest.ErrReader(cut))
			done := make(chan error, 1)
			go func() {
				_, err := split(t, s, r)
				done <- err
			}()
			select {
			case err := <-done:
				assert.ErrorIs(t, err, cut, "after %d bytes", n)
			case <-time.After(30 * time.Second):
				t.Fatalf("Split did not return after %d bytes and %v", n, cut)
			}
		}
	}
}

func TestSplitStopsAtTheCallersError(t *testing.T) {
	s, _, _ := pair(t, -1)
	for _, n := range []int{100, 3 << 20} {
		calls := 0
		err := s.Split(bytes.NewReader(make([]byte, n)), func([]byte) error {
			calls++
			return errNet
		})
		assert.ErrorIs(t, err, errNet)
		assert.Equal(t, 1, calls)
	}
}

func TestStoredNeedsEveryLimitedReplica(t *testing.T) {
	a, b, free := newFake(t, "a"), newFake(t, "b"), newFake(t, "free")
	s := New([]backend.Backend{free, a, b}, map[string]int64{"a": 1 << 30, "b": 1 << 30}, testPol)
	both, onlyA := domain.ChunkID([]byte("both")), domain.ChunkID([]byte("only a"))
	for _, f := range []*fake{a, b} {
		raw(t, f, chunkName(both), []byte("x"))
	}
	raw(t, a, chunkName(onlyA), []byte("x"))
	raw(t, free, chunkName(domain.ChunkID([]byte("only free"))), []byte("x"))
	// Not a chunk's name, so of no interest.
	raw(t, a, "chunks/zz/junk", []byte("x"))
	raw(t, b, "chunks/zz/junk", []byte("x"))

	got, err := s.Stored(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[crypt.ID]bool{both: true}, got)

	b.listErr = errNet
	_, err = s.Stored(ctx)
	assert.ErrorIs(t, err, errNet)
}

func TestStoredWithoutLimits(t *testing.T) {
	s, home, _ := pair(t, -1)
	raw(t, home, chunkName(domain.ChunkID(nil)), []byte("x"))
	got, err := s.Stored(ctx)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// A capture meets thousands of small files, which must not each cost the buffers
// that a large one needs.
func TestSplitSmallSourcesAllocateLittle(t *testing.T) {
	s, _, _ := pair(t, -1)
	data := make([]byte, 100)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const n = 100
	for range n {
		require.NoError(t, s.Split(bytes.NewReader(data), func([]byte) error { return nil }))
	}
	runtime.ReadMemStats(&after)
	// Under -race a pool drops some of what is put back, hence the slack.
	assert.Less(t, (after.TotalAlloc-before.TotalAlloc)/n, uint64(1<<20))
}

// holdFirstPut makes the first put to f wait for release, and fail with what is
// sent there. started is closed once it is waiting.
func holdFirstPut(f *fake) (started <-chan struct{}, release chan<- error) {
	waiting, result := make(chan struct{}), make(chan error)
	var first sync.Once
	f.beforePut = func(context.Context, string) (err error) {
		first.Do(func() {
			close(waiting)
			err = <-result
		})
		return err
	}
	return waiting, result
}

// putTwice stores one chunk from two callers, the second while the first is
// uploading it, and returns their errors once the upload ends with result.
func putTwice(t *testing.T, s *Store, f *fake, result error) (first, second error) {
	t.Helper()
	started, release := holdFirstPut(f)
	a, b := make(chan error, 1), make(chan error, 1)
	put := func(done chan error) {
		_, err := s.PutChunk(ctx, domain, []byte("the same"))
		done <- err
	}
	go put(a)
	<-started
	go put(b)
	// Long enough for the second to upload too, if nothing holds it back.
	time.Sleep(200 * time.Millisecond)
	release <- result
	return <-a, <-b
}

func TestPutChunkUploadsOnceForTwoCallers(t *testing.T) {
	cloud := newFake(t, "cloud")
	// Room for the chunk once, not twice.
	s := New([]backend.Backend{cloud}, map[string]int64{"cloud": sealOverhead + 8}, testPol)

	first, second := putTwice(t, s, cloud, nil)
	assert.NoError(t, first)
	assert.NoError(t, second)
	puts, _ := cloud.calls()
	assert.Equal(t, 1, puts)
}

func TestPutChunkWaiterDoesNotTrustAFailedUpload(t *testing.T) {
	s, home, cloud := pair(t, -1)

	first, second := putTwice(t, s, home, errNet)
	assert.ErrorIs(t, first, errNet)
	assert.NoError(t, second)
	assert.Len(t, stored(t, home), 1)
	assert.Len(t, stored(t, cloud), 1)
}

func TestPutChunkWaitEndsWithTheContext(t *testing.T) {
	s, home, _ := pair(t, -1)
	started, release := holdFirstPut(home)
	first := make(chan error, 1)
	go func() {
		_, err := s.PutChunk(ctx, domain, []byte("the same"))
		first <- err
	}()
	<-started

	cancelled, cancel := context.WithCancel(ctx)
	second := make(chan error, 1)
	go func() {
		_, err := s.PutChunk(cancelled, domain, []byte("the same"))
		second <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-second:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(30 * time.Second):
		t.Error("the wait did not end")
	}
	release <- nil
	assert.NoError(t, <-first)
}

func TestCheckSealedRestoresMissingAndCorruptCopies(t *testing.T) {
	s, home, cloud := pair(t, -1)
	const name = "snapshots/demo/a"
	require.NoError(t, s.PutSealed(ctx, domain, name, "value"))
	good := stored(t, home)[name]

	for _, damage := range []func(){
		func() { cloud.Backend = backend.NewLocal("cloud", t.TempDir()) },
		func() { raw(t, cloud, name, []byte("garbage")) },
		// Sealed with the right key, but another object's.
		func() {
			require.NoError(t, New([]backend.Backend{cloud}, nil, testPol).PutSealed(ctx, domain, "snapshots/demo/b", "other"))
			raw(t, cloud, name, []byte(stored(t, cloud)["snapshots/demo/b"]))
		},
	} {
		damage()
		got, err := s.CheckSealed(ctx, domain, name, "")
		require.NoError(t, err)
		assert.Equal(t, SealedCopies{Valid: 2}, got)
		assert.Equal(t, good, stored(t, cloud)[name])
	}
}

func TestCheckSealedSaysWhichReplicaIsFull(t *testing.T) {
	s, home, cloud := pair(t, 0)
	const name = "snapshots/demo/a"
	require.NoError(t, New([]backend.Backend{home}, nil, testPol).PutSealed(ctx, domain, name, "value"))
	got, err := s.CheckSealed(ctx, domain, name, "")
	require.NoError(t, err)
	assert.Equal(t, SealedCopies{Valid: 1, Full: []string{"cloud"}}, got)
	assert.Empty(t, stored(t, cloud))
}

func TestCheckSealedWithoutAValidCopy(t *testing.T) {
	s, home, _ := pair(t, -1)
	const name = "snapshots/demo/a"
	raw(t, home, name, []byte("garbage"))
	got, err := s.CheckSealed(ctx, domain, name, "")
	require.NoError(t, err)
	assert.Zero(t, got)
}

func TestCheckSealedFailures(t *testing.T) {
	s, home, cloud := pair(t, -1)
	const name = "snapshots/demo/a"
	require.NoError(t, New([]backend.Backend{home}, nil, testPol).PutSealed(ctx, domain, name, "value"))

	cloud.getErr = errNet
	_, err := s.CheckSealed(ctx, domain, name, "")
	assert.ErrorIs(t, err, errNet)
	cloud.getErr, cloud.putErr = nil, errNet
	_, err = s.CheckSealed(ctx, domain, name, "")
	assert.ErrorIs(t, err, errNet)

	// An old lease must never be copied over a newer one.
	require.NoError(t, New([]backend.Backend{home}, nil, testPol).PutSealed(ctx, domain, "sessions/demo/lease", "old"))
	cloud.putErr = nil
	_, err = s.CheckSealed(ctx, domain, "sessions/demo/lease", "")
	assert.Error(t, err)
	assert.NotContains(t, stored(t, cloud), "sessions/demo/lease")
}

// A lease and a health record replace themselves, so they cannot add up, and
// without them a full replica would keep a session from coming home.
func TestSmallSessionRecordsIgnoreTheCap(t *testing.T) {
	s, home, cloud := pair(t, 0)
	require.NoError(t, s.PutSealed(ctx, domain, "sessions/demo/lease", "local"))
	assert.Contains(t, stored(t, home), "sessions/demo/lease")
	assert.Contains(t, stored(t, cloud), "sessions/demo/lease")

	// The largest value that still fits, and one byte more.
	sealed := func(n int) int {
		open := New([]backend.Backend{newFake(t, "open")}, nil, testPol)
		require.NoError(t, open.PutSealed(ctx, domain, "sessions/demo/health", strings.Repeat("x", n)))
		return len(stored(t, open.replicas[0])["sessions/demo/health"])
	}
	most := 4096 - sealed(0)
	require.Equal(t, 4096, sealed(most))
	require.NoError(t, s.PutSealed(ctx, domain, "sessions/demo/health", strings.Repeat("x", most)))
	for name, n := range map[string]int{
		"sessions/demo/health": most + 1,
		"sessions/demo/lease":  5 * 1024,
		"snapshots/demo/a":     1,
	} {
		err := s.PutSealed(ctx, domain, name, strings.Repeat("x", n))
		assert.ErrorIs(t, err, ErrStorageLimit, "%s, %d", name, n)
	}
	_, err := s.PutChunk(ctx, domain, []byte("chunk"))
	assert.ErrorIs(t, err, ErrStorageLimit)

	usage, err := s.Usage(ctx)
	require.NoError(t, err)
	assert.Equal(t, size(t, cloud), usage[1].Used)
	assert.Positive(t, usage[1].Used)
}

// A session's files can hold anything, and whoever has the bucket's key can put
// a chunk under another name. No key of the session is needed for either.
func TestAChunkIsNoSealedObject(t *testing.T) {
	const name = "sessions/demo/lease"
	for _, content := range []string{
		`{"text":"forged"}`,
		`{"name":"` + name + `","value":{"text":"forged"}}`,
	} {
		s, home, cloud := pair(t, -1)
		id, err := s.PutChunk(ctx, domain, []byte(content))
		require.NoError(t, err)
		for _, f := range []*fake{home, cloud} {
			raw(t, f, name, []byte(stored(t, f)[chunkName(id)]))
		}
		var got note
		assert.ErrorIs(t, s.GetSealed(ctx, domain, name, &got), ErrCorrupt, content)
		assert.Zero(t, got, content)
	}
}

func TestASealedObjectIsNoChunk(t *testing.T) {
	s, home, cloud := pair(t, -1)
	require.NoError(t, s.PutSealed(ctx, domain, "snapshots/demo/a", "text"))
	id := domain.ChunkID([]byte(`"text"`)) // what the object holds
	for _, f := range []*fake{home, cloud} {
		raw(t, f, chunkName(id), []byte(stored(t, f)["snapshots/demo/a"]))
	}
	_, err := s.GetChunk(ctx, domain, id)
	assert.ErrorIs(t, err, ErrCorrupt)
}

// One planted on a replica must not keep the good copy from being read, nor the
// check from repairing it.
func TestAnOversizedCopyIsABadCopy(t *testing.T) {
	s, home, cloud := pair(t, -1)
	id, err := s.PutChunk(ctx, domain, []byte("precious"))
	require.NoError(t, err)
	const manifest = "snapshots/demo/a"
	require.NoError(t, s.PutSealed(ctx, domain, manifest, "value"))
	good := stored(t, cloud)
	plant := func() {
		for name := range good {
			raw(t, home, name, make([]byte, backend.MaxObject+1))
		}
	}

	plant()
	got, err := s.GetChunk(ctx, domain, id)
	require.NoError(t, err)
	assert.Equal(t, "precious", string(got))
	var value string
	require.NoError(t, s.GetSealed(ctx, domain, manifest, &value))
	assert.Equal(t, "value", value)
	assert.Equal(t, good, stored(t, home))

	plant()
	health, err := s.Check(ctx, domain, []crypt.ID{id})
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: 1, FullyReplicated: 1, Repaired: 1, MinCopies: 2}, health)
	copies, err := s.CheckSealed(ctx, domain, manifest, "")
	require.NoError(t, err)
	assert.Equal(t, SealedCopies{Valid: 2}, copies)
	assert.Equal(t, good, stored(t, home))

	for _, f := range []*fake{home, cloud} {
		raw(t, f, chunkName(id), make([]byte, backend.MaxObject+1))
	}
	_, err = s.GetChunk(ctx, domain, id)
	assert.ErrorIs(t, err, ErrCorrupt)
}

func TestPutSealedRefusesWhatCouldNotBeReadAgain(t *testing.T) {
	s, home, cloud := pair(t, -1)
	err := s.PutSealed(ctx, domain, "snapshots/demo/a", strings.Repeat("x", backend.MaxObject))
	assert.ErrorIs(t, err, backend.ErrTooLarge)
	assert.Empty(t, stored(t, home))
	assert.Empty(t, stored(t, cloud))
}

// shrinking is a replica on a disk that its puts fill.
type shrinking struct {
	*fake
	space *backend.Space
}

func (s shrinking) Space(context.Context) (backend.Space, bool, error) { return *s.space, true, nil }
func (s shrinking) Put(ctx context.Context, name string, data []byte) error {
	err := s.fake.Put(ctx, name, data)
	if err == nil {
		s.space.Free -= int64(len(data))
	}
	return err
}

// bigDisk has a reserve of 1 GiB.
func bigDisk(free int64) *backend.Space {
	return &backend.Space{Disk: 1, Free: free, Size: 1 << 40, Block: 1}
}

func TestNoWriteTakesADisksReserve(t *testing.T) {
	const keep = 1 << 30
	home, cloud := shrinking{newFake(t, "home"), bigDisk(keep + 99)}, newFake(t, "cloud")
	s := New([]backend.Backend{cloud, home}, nil, testPol)
	data := make([]byte, 100-crypt.Overhead)
	_, err := s.PutChunk(ctx, domain, data)
	require.ErrorIs(t, err, ErrNoSpace)
	var refused *SpaceError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, SpaceError{Replicas: []string{"home"}, Need: 100, Free: keep + 99, Keep: keep}, *refused)
	assert.Empty(t, stored(t, cloud), "one was written before the other was asked")

	home.space.Free = keep + 100
	_, err = s.PutChunk(ctx, domain, data)
	require.NoError(t, err)
	_, err = s.PutChunk(ctx, domain, []byte("more"))
	assert.ErrorIs(t, err, ErrNoSpace)
	_, err = s.PutChunk(Dip(ctx, ForFiles), domain, []byte("more"))
	assert.NoError(t, err)

	// The lease and a manifest are needed most when there is no room.
	home.space.Free = keep/ForIndex + 1000
	assert.NoError(t, s.PutSealed(ctx, domain, "snapshots/demo/1", "manifest"))
	assert.NoError(t, s.PutSealed(ctx, domain, "sessions/demo/lease", "local"))
	home.space.Free = 1000
	assert.ErrorIs(t, s.PutSealed(ctx, domain, "snapshots/demo/2", "manifest"), ErrNoSpace)
	assert.NoError(t, s.PutSealed(ctx, domain, "sessions/demo/lease", "local"))
	assert.EqualValues(t, math.MaxInt64, room(t, s), "a move asks for what a rented machine can save")
}

func TestASmallDiskKeepsATenth(t *testing.T) {
	assert.EqualValues(t, 100, backend.Space{Size: 1000}.Reserve())
	assert.EqualValues(t, 1<<30, backend.Space{Size: 1 << 40}.Reserve())
}

// As with a cap: the rest of the check goes on.
func TestCheckCallsAReplicaWithoutDiskSpaceFull(t *testing.T) {
	home, cloud := shrinking{newFake(t, "home"), bigDisk(1<<30 + 60)}, newFake(t, "cloud")
	only := New([]backend.Backend{cloud}, nil, testPol)
	var ids []crypt.ID
	for _, data := range []string{"chunk a", "chunk b", "chunk c"} {
		id, err := only.PutChunk(ctx, domain, []byte(data))
		require.NoError(t, err)
		ids = append(ids, id)
	}
	require.NoError(t, only.PutSealed(ctx, domain, "snapshots/demo/1", "manifest"))
	s := New([]backend.Backend{home, cloud}, nil, testPol)
	health, found, err := s.CheckDetail(ctx, domain, ids)
	require.NoError(t, err)
	assert.Equal(t, Health{Replicas: 2, Chunks: 3, FullyReplicated: 1, Missing: 2, Repaired: 1, MinCopies: 1}, health)
	assert.Equal(t, map[string]int{"home": 2}, found.Full)
	assert.ErrorIs(t, found.NoSpace["home"], ErrNoSpace)

	home.space.Free = 10
	copies, err := s.CheckSealed(ctx, domain, "snapshots/demo/1", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"home"}, copies.Full)
	assert.ErrorIs(t, copies.NoSpace["home"], ErrNoSpace)
}

func TestAReadThatCannotRepairForLackOfSpaceSaysSo(t *testing.T) {
	home, cloud := shrinking{newFake(t, "home"), bigDisk(1 << 30)}, newFake(t, "cloud")
	id, err := New([]backend.Backend{cloud}, nil, testPol).PutChunk(ctx, domain, []byte("x"))
	require.NoError(t, err)
	s := New([]backend.Backend{home, cloud}, nil, testPol)
	for range 2 {
		_, err = s.GetChunk(ctx, domain, id)
		require.NoError(t, err)
	}
	assert.EqualValues(t, 1+crypt.Overhead, s.LeftOut())
	assert.Empty(t, stored(t, home.fake))
}

func TestReplicasOnOneDiskAreFound(t *testing.T) {
	a, b := backend.NewLocal("a", t.TempDir()), backend.NewLocal("b", t.TempDir())
	disks, err := New([]backend.Backend{a, newFake(t, "far"), b}, nil, testPol).Disks(ctx)
	require.NoError(t, err)
	require.Len(t, disks, 1)
	assert.Equal(t, []string{"a", "b"}, disks[0].Replicas)
	assert.Positive(t, disks[0].Free)
	assert.Positive(t, disks[0].Block)
	assert.GreaterOrEqual(t, disks[0].Size, disks[0].Free)
}

func TestReadBackStoresADamagedChunkAgain(t *testing.T) {
	other := domain.Seal(crypt.ChunkPlace(domain.ChunkID([]byte("other"))), []byte("other"))
	for what, damage := range map[string][]byte{"garbage": []byte("garbage"), "empty": {}, "another chunk": other} {
		for _, both := range []bool{false, true} {
			s, home, cloud := pair(t, 1000)
			id, err := s.PutChunk(ctx, domain, []byte("precious"))
			require.NoError(t, err)
			raw(t, cloud, chunkName(id), damage)
			want := int64(1)
			if both {
				raw(t, home, chunkName(id), damage)
				want = 2
			}

			_, err = s.PutChunk(ctx, domain, []byte("precious"))
			require.NoError(t, err)
			assert.Equal(t, string(damage), stored(t, cloud)[chunkName(id)], "%s: not looked at without ReadBack", what)
			assert.Zero(t, s.Repaired())

			back, reading := ReadBack(ctx)
			again, err := s.PutChunk(back, domain, []byte("precious"))
			require.NoError(t, err)
			assert.Equal(t, id, again)
			assert.Equal(t, want, s.Repaired(), what)
			assert.Equal(t, want, reading.Repaired(), what)
			for _, f := range []*fake{home, cloud} {
				got, ok := openChunk(domain, id, []byte(stored(t, f)[chunkName(id)]))
				assert.True(t, ok, "%s on %s", what, f.Name())
				assert.Equal(t, "precious", string(got))
			}
		}
	}
}

func TestReadBackLeavesGoodChunksAndCountsNoNewOnes(t *testing.T) {
	s, home, cloud := pair(t, 1000)
	back, _ := ReadBack(ctx)
	for range 3 {
		_, err := s.PutChunk(back, domain, []byte("hello"))
		require.NoError(t, err)
	}
	_, err := s.PutChunk(readingBack(), domain, []byte("hello"))
	require.NoError(t, err)
	for _, f := range []*fake{home, cloud} {
		puts, _ := f.calls()
		assert.Equal(t, 1, puts, f.Name())
	}
	assert.Zero(t, s.Repaired(), "a chunk that was not there yet is no repair")
}

func TestReadBackReadsAChunkOnce(t *testing.T) {
	s, _, cloud := pair(t, -1)
	_, err := s.PutChunk(ctx, domain, []byte("zeros"))
	require.NoError(t, err)
	gets := 0
	cloud.afterGet = func() { gets++ }
	back, _ := ReadBack(ctx)
	for range 3 {
		_, err := s.PutChunk(back, domain, []byte("zeros"))
		require.NoError(t, err)
	}
	assert.Equal(t, 1, gets)
	_, err = s.PutChunk(readingBack(), domain, []byte("zeros"))
	require.NoError(t, err)
	assert.Equal(t, 2, gets, "the next save reads again")
}

func readingBack() context.Context {
	back, _ := ReadBack(ctx)
	return back
}

func TestReadBackTriesAgain(t *testing.T) {
	s, home, _ := pair(t, -1)
	id, err := s.PutChunk(ctx, domain, []byte("precious"))
	require.NoError(t, err)
	raw(t, home, chunkName(id), []byte("garbage"))
	tries := 0
	home.getErr = errNet
	s.replicas[0] = &flaky{fake: home, before: func() {
		if tries++; tries == readTries {
			home.getErr = nil
		}
	}}
	back, reading := ReadBack(ctx)
	_, err = s.PutChunk(back, domain, []byte("precious"))
	require.NoError(t, err)
	assert.EqualValues(t, 1, reading.Repaired())
	failed, _ := reading.Failed()
	assert.Zero(t, failed)
}

type flaky struct {
	*fake
	before func()
}

func (f *flaky) Get(ctx context.Context, name string) ([]byte, error) {
	f.before()
	return f.fake.Get(ctx, name)
}

// New work has to be saved whatever is wrong with what is there.
func TestReadBackGoesOnPastWhatItCannotReadOrReplace(t *testing.T) {
	s, _, cloud := pair(t, 60)
	id, err := s.PutChunk(ctx, domain, []byte("precious"))
	require.NoError(t, err)
	cloud.getErr = errNet
	back, reading := ReadBack(ctx)
	for range 2 {
		_, err = s.PutChunk(back, domain, []byte("precious"))
		require.NoError(t, err)
	}
	failed, why := reading.Failed()
	assert.EqualValues(t, 1, failed, "counted once")
	assert.ErrorIs(t, why, errNet)
	puts, _ := cloud.calls()
	assert.Equal(t, 1, puts, "what cannot be read is not known to be damaged")

	cloud.getErr = nil
	raw(t, cloud, chunkName(id), []byte("garbage of about the same size, forty-eight bytes."))
	back, reading = ReadBack(ctx)
	_, err = s.PutChunk(back, domain, []byte("precious"))
	require.NoError(t, err)
	failed, why = reading.Failed()
	assert.EqualValues(t, 1, failed)
	assert.ErrorIs(t, why, ErrStorageLimit)
	assert.Zero(t, reading.Repaired())

	_, err = s.PutChunk(back, domain, []byte("a new one that does not fit"))
	require.ErrorIs(t, err, ErrStorageLimit, "what is missing must be stored")
}

func TestReadBackFailsIfAReplicaIsGone(t *testing.T) {
	s, _, cloud := pair(t, -1)
	cloud.getErr, cloud.existsErr = errNet, errNet
	_, err := s.PutChunk(readingBack(), domain, []byte("precious"))
	require.ErrorIs(t, err, errNet, "whether the chunk is there is not known")
}
