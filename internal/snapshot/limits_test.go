package snapshot

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/store"
)

// limitIndex lowers what an index may be for one test.
func limitIndex(t *testing.T, bytes int64, entries int) {
	t.Helper()
	wasBytes, wasEntries := maxIndexBytes, maxIndexEntries
	t.Cleanup(func() { maxIndexBytes, maxIndexEntries = wasBytes, wasEntries })
	maxIndexBytes, maxIndexEntries = bytes, entries
}

// forge stores a snapshot with an index that Save would not have made, as a
// rented host can.
func forge(t *testing.T, st *store.Store, index []crypt.ID) {
	t.Helper()
	m := Manifest{ID: NewID(time.Now(), ""), Session: "demo", Index: index}
	require.NoError(t, st.PutSealed(ctx, domain, "snapshots/demo/"+m.ID, m))
}

func TestLatestRefusesAnEndlessIndex(t *testing.T) {
	st, _ := newStore(t)
	// JSON may hold any number of spaces, and one chunk any number of times.
	spaces, err := st.PutChunk(ctx, domain, []byte(strings.Repeat(" ", chunker.MaxSize)))
	require.NoError(t, err)
	end, err := st.PutChunk(ctx, domain, []byte(`{"Entries":null}`))
	require.NoError(t, err)
	forge(t, st, append(slices.Repeat([]crypt.ID{spaces}, 65), end)) // 520 MiB

	peak := peakHeap(func() { _, _, err = Latest(ctx, st, domain, "demo") })
	assert.ErrorIs(t, err, ErrIndexTooLarge)
	t.Logf("peak heap %d MiB", peak>>20)
	// With garbage, of which there is more on a busy machine.
	assert.Less(t, peak, uint64(900<<20))
}

// Entries that hold nothing take a hundred times more memory than text.
func TestLatestRefusesAnIndexOfNothing(t *testing.T) {
	st, _ := newStore(t)
	ids, _, err := st.PutBlob(ctx, domain, strings.NewReader(`{"Entries":[`+strings.Repeat(`{},`, 8<<20)+`{}]}`))
	require.NoError(t, err)
	forge(t, st, ids)
	peak := peakHeap(func() { _, _, err = Latest(ctx, st, domain, "demo") })
	assert.ErrorContains(t, err, "entry")
	t.Logf("peak heap %d MiB", peak>>20)
	assert.Less(t, peak, uint64(300<<20))
}

// Whatever Save lets through must fit in what is read for one entry.
func TestTheLargestFileCanBeReadAgain(t *testing.T) {
	st, _ := newStore(t)
	e := stored(t, st, "/"+strings.Repeat(strings.Repeat("\x01", nameMax)+"/", 15)+"f", "x")
	e.Chunks = slices.Repeat(e.Chunks, maxFileChunks)
	e.Size = int64(len(e.Chunks))
	save(t, st, "", Index{Entries: []Entry{e, folder("/z")}})
	_, got, err := Latest(ctx, st, domain, "demo")
	require.NoError(t, err)
	require.Len(t, got.Entries, 2)
	assert.Len(t, got.Entries[0].Chunks, maxFileChunks)

	e.Chunks = append(e.Chunks, e.Chunks[0])
	e.Size++
	_, err = Save(ctx, st, domain, Manifest{ID: NewID(time.Now(), ""), Session: "demo"}, Index{Entries: []Entry{e}})
	assert.ErrorIs(t, err, ErrIndexTooLarge)
}

func TestIndexLimitsHoldForSavingAndReading(t *testing.T) {
	entries := make([]Entry, 10)
	for i := range entries {
		entries[i] = folder(fmt.Sprintf("/folder%d", i))
	}
	idx := Index{Entries: entries}
	data, err := json.Marshal(idx)
	require.NoError(t, err)

	for name, c := range map[string]struct {
		bytes   int64
		entries int
		fits    bool
	}{
		"just fits":         {int64(len(data)), 10, true},
		"a byte too many":   {int64(len(data)) - 1, 10, false},
		"an entry too many": {int64(len(data)), 9, false},
	} {
		st, _ := newStore(t)
		limitIndex(t, 1<<20, 100)
		old := save(t, st, "", idx)
		limitIndex(t, c.bytes, c.entries)
		_, got, err := Latest(ctx, st, domain, "demo")
		_, saveErr := Save(ctx, st, domain, Manifest{ID: NewID(time.Now(), old.ID), Session: "demo", Parent: old.ID}, idx)
		if c.fits {
			require.NoError(t, err, name)
			assert.Equal(t, idx, got, name)
			assert.NoError(t, saveErr, name)
		} else {
			assert.ErrorIs(t, err, ErrIndexTooLarge, name)
			assert.ErrorIs(t, saveErr, ErrIndexTooLarge, name)
			id, _, err := LatestTime(ctx, st, "demo")
			require.NoError(t, err)
			assert.Equal(t, old.ID, id, "%s: it can be seen all the same", name)
		}
	}
}

// It is known before anything is uploaded.
func TestCaptureRefusesTooManyFiles(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	for i := range 5 {
		put(t, root, fmt.Sprintf("f%d", i), "x")
	}
	limitIndex(t, maxIndexBytes, 4)
	_, err := Capture(ctx, st, domain, root, base, nil, nil)
	assert.ErrorIs(t, err, ErrIndexTooLarge)
	assert.Zero(t, objects(t, r))
}

// hanging answers for one object, and for any other once the caller gives up.
type hanging struct {
	backend.Backend
	answers string
}

func (h hanging) Get(ctx context.Context, name string) ([]byte, error) {
	if strings.HasPrefix(name, "chunks/") && !strings.HasSuffix(name, h.answers) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return h.Backend.Get(ctx, name)
}

// Once it is clear that it is no index, the rest is not waited for.
func TestLatestDoesNotWaitForTheRestOfABadIndex(t *testing.T) {
	st, r := newStore(t)
	first, err := st.PutChunk(ctx, domain, []byte(`{"Other":[`))
	require.NoError(t, err)
	forge(t, st, []crypt.ID{first, {1}, {2}, {3}})
	slow := store.New([]backend.Backend{hanging{r, first.String()}}, nil, testPol)

	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, _, err = Latest(limited, slow, domain, "demo")
	assert.ErrorContains(t, err, "not a list of files")
	assert.NoError(t, limited.Err(), "it was waited for")
}

// A list that is too long is found out before hours of uploading, and what is
// told helps.
func TestCaptureRefusesTooLongAListBeforeUploading(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	for i := range 5 {
		put(t, root, fmt.Sprintf("f%d", i), "x")
	}
	limitIndex(t, 300, 100)
	_, err := Capture(ctx, st, domain, root, base, nil, nil)
	require.ErrorIs(t, err, ErrIndexTooLarge)
	assert.ErrorContains(t, err, "pack folders of many small files")
	assert.ErrorContains(t, err, "nothing on this machine was lost")
	assert.Zero(t, objects(t, r))
}

// Nothing that a scan finds has such a path, and it can name thousands of folders.
func TestTooLongAPathIsRefused(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	most := strings.Repeat("/d", unix.PathMax/2-1) + "/"
	require.Len(t, most, unix.PathMax-1)
	_, err := checkEntries([]Entry{folder(most[:len(most)-1])})
	assert.NoError(t, err)
	_, err = checkEntries([]Entry{folder(most[:len(most)-2] + "ee")})
	assert.NoError(t, err)
	assert.ErrorContains(t, apply(st, root, Index{Entries: []Entry{folder(most + "e")}}), "path too long")
	assert.Empty(t, snapshotOf(t, root))
}

// Only the fewest chunks a file can have count: more is not certain yet.
func TestCaptureCountsTheFewestChunks(t *testing.T) {
	st, r := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	put(t, root, "big", "")
	require.NoError(t, os.Truncate(filepath.Join(root, "big"), 2*chunker.MaxSize+1)) // zeros make the largest chunks
	was := maxFileChunks
	t.Cleanup(func() { maxFileChunks = was })

	maxFileChunks = 2
	_, err := Capture(ctx, st, domain, root, base, nil, nil)
	require.ErrorIs(t, err, ErrIndexTooLarge)
	assert.ErrorContains(t, err, "/big")
	assert.Zero(t, objects(t, r))

	maxFileChunks = was
	idx := capture(t, st, root, base)
	require.Len(t, idx.Entries, 1)
	data, err := json.Marshal(idx)
	require.NoError(t, err)
	least := int64(len(data)) - int64(len(idx.Entries[0].Chunks)-3)*idJSON - 40 // what goes around entries and chunks
	limitIndex(t, least, 100)
	_, err = Capture(ctx, st, domain, root, base, nil, nil)
	assert.ErrorIs(t, err, ErrIndexTooLarge)
	limitIndex(t, int64(len(data)), 100)
	idx = capture(t, st, root, base)
	save(t, st, "", idx)
}

func TestLatestRefusesWhatIsNoIndex(t *testing.T) {
	good, err := json.Marshal(folder("/a"))
	require.NoError(t, err)
	for text, fine := range map[string]bool{
		`{"Entries":null}`:                      true,
		`{"Entries":[]}`:                        true,
		`{"Entries":[` + string(good) + `]}`:    true,
		`{"Entries":[` + string(good) + `]} {}`: false,
		`{"Entries":[` + string(good) + `]`:     false,
		`{"Entries":[` + string(good):           false,
		`{"Entries":{}}`:                        false,
		`[]`:                                    false,
		`null`:                                  false,
		``:                                      false,
	} {
		st, _ := newStore(t)
		ids, _, err := st.PutBlob(ctx, domain, strings.NewReader(text))
		require.NoError(t, err)
		forge(t, st, ids)
		_, _, err = Latest(ctx, st, domain, "demo")
		assert.Equal(t, fine, err == nil, "%s: %v", text, err)
	}
}
