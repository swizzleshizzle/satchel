package session

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

const (
	noteName = "sessions/demo/confirmed"
	testPol  = chunker.Pol(0x3DA3358B4DC173)
)

func newBook(t *testing.T, st *store.Store) Book {
	t.Helper()
	return Book{Store: st, Dir: filepath.Join(t.TempDir(), "confirmed"), Keys: func(name string) (crypt.Domain, error) {
		return crypt.HomeDomain(crypt.Key{1}, name), ValidName(name)
	}}
}

// put saves a snapshot that sorts after parent, as anyone with the session's keys can.
func put(t *testing.T, st *store.Store, parent string) snapshot.Ref {
	t.Helper()
	ref, err := snapshot.Save(ctx, st, domain, snapshot.Manifest{ID: snapshot.NewID(time.Now(), parent), Session: "demo"}, snapshot.Index{})
	require.NoError(t, err)
	return ref
}

func look(t *testing.T, b Book) Look {
	t.Helper()
	l, err := b.Look(ctx, "demo")
	require.NoError(t, err)
	return l
}

func note(t *testing.T, r backend.Backend) []byte {
	t.Helper()
	data, err := r.Get(ctx, noteName)
	require.NoError(t, err)
	return data
}

func TestAForgedSnapshotDoesNotCount(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	_, err := b.Look(ctx, "demo")
	require.ErrorIs(t, err, snapshot.ErrNoSnapshot)

	mine := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", mine, "img"))
	assert.Empty(t, look(t, b).Warnings("demo"))
	forged := put(t, st, mine.ID)
	for _, l := range []func() (Look, error){
		func() (Look, error) { return b.Look(ctx, "demo") },
		func() (Look, error) { return b.Settle(ctx, "demo") },
	} {
		got, err := l()
		require.NoError(t, err)
		assert.Equal(t, mine, got.Snapshot)
		assert.Equal(t, []string{forged.ID}, got.Newer)
		assert.True(t, got.Confirmed)
		assert.False(t, got.Missing())
		assert.Contains(t, got.Warnings("demo")[0], forged.ID)
	}

	// The next save is later than what was forged, or not: both ways it counts.
	next := put(t, st, forged.ID)
	require.NoError(t, b.Confirm(ctx, "demo", next, "img"))
	assert.Equal(t, next, look(t, b).Snapshot)
	assert.Empty(t, look(t, b).Newer)
	require.NoError(t, b.Confirm(ctx, "demo", mine, "img"))
	l := look(t, b)
	assert.Equal(t, mine, l.Snapshot)
	assert.Equal(t, []string{forged.ID}, l.Newer, "the one that counted before is not asked about")
}

func TestAcceptPassesOverWhatIsNewer(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	mine := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", mine, "img"))
	forged := put(t, st, mine.ID)

	passed, err := b.Accept(ctx, "demo", mine, "img")
	require.NoError(t, err)
	assert.Equal(t, []string{forged.ID}, passed)
	assert.Empty(t, look(t, b).Newer)
	// Only that one: another is asked about.
	other := put(t, st, forged.ID)
	assert.Equal(t, []string{other.ID}, look(t, b).Newer)

	// What was passed over stays so when the session goes on from before it.
	between := snapshot.Ref{ID: mine.ID[:len(mine.ID)-8] + "ffffffff", Digest: mine.Digest}
	require.NoError(t, b.Confirm(ctx, "demo", between, "img"))
	assert.Equal(t, []string{other.ID}, look(t, b).Newer)

	passed, err = b.Accept(ctx, "demo", other, "img")
	require.NoError(t, err)
	assert.Empty(t, passed)
	assert.Equal(t, other, look(t, b).Snapshot)
}

// A past host may have added the newest one, so nothing but a save or the user
// makes the first note.
func TestNoSnapshotIsConfirmedByItself(t *testing.T) {
	st, replicas := newStore(t)
	b := newBook(t, st)
	put(t, st, "")
	newest := put(t, st, look(t, b).Snapshot.ID)
	for _, l := range []func() (Look, error){
		func() (Look, error) { return b.Look(ctx, "demo") },
		func() (Look, error) { return b.Settle(ctx, "demo") },
	} {
		got, err := l()
		require.NoError(t, err)
		assert.Equal(t, snapshot.Ref{ID: newest.ID}, got.Snapshot)
		assert.False(t, got.Confirmed)
		assert.Contains(t, got.Warnings("demo")[0], "no snapshot of \"demo\" is confirmed yet")
		_, err = replicas[0].Get(ctx, noteName)
		require.ErrorIs(t, err, backend.ErrNotFound)
		assert.NoFileExists(t, filepath.Join(b.Dir, "demo"))
	}
}

// This machine's copy decides, so a replica that refuses one stops nothing.
func TestANoteThatDoesNotReachTheStorageIsAWarning(t *testing.T) {
	_, replicas := newStore(t)
	cloud := &down{Backend: replicas[1], noPut: true}
	st := store.New([]backend.Backend{replicas[0], cloud}, nil, testPol)
	b := newBook(t, st)
	var warned []string
	b.Warn = func(line string) { warned = append(warned, line) }
	mine := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", mine, "img"))
	require.Len(t, warned, 1)
	assert.Equal(t, mine, look(t, b).Snapshot)

	cloud.noPut = false
	_, err := b.Settle(ctx, "demo")
	require.NoError(t, err)
	assert.Len(t, warned, 1)
	assert.Equal(t, note(t, replicas[0]), note(t, replicas[1]))
}

// One good and one damaged note, and none here: not enough to go on, but the good
// one's knowledge is not lost.
func TestAGoodNoteBesideADamagedOneIsKept(t *testing.T) {
	st, replicas := newStore(t)
	b := newBook(t, st)
	mine := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", mine, "img"))
	forged := put(t, st, mine.ID)
	_, err := b.Accept(ctx, "demo", mine, "img")
	require.NoError(t, err)
	require.NoError(t, replicas[0].Put(ctx, noteName, []byte("garbage")))
	b.Dir = t.TempDir()
	l, err := b.Look(ctx, "demo")
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.Equal(t, mine, l.Snapshot)
	between := snapshot.Ref{ID: mine.ID[:len(mine.ID)-8] + "ffffffff", Digest: mine.Digest}
	require.NoError(t, b.Confirm(ctx, "demo", between, "img"))
	assert.Empty(t, look(t, b).Newer, "%s was passed over before", forged.ID)
}

func TestANoteStaysSmall(t *testing.T) {
	st, replicas := newStore(t)
	b := newBook(t, st)
	var passed []string
	for i := range 1000 {
		passed = append(passed, fmt.Sprintf("20990101T000000Z-%08x", i))
	}
	require.NoError(t, b.set(ctx, "demo", 0, put(t, st, ""), "img", passed))
	assert.Less(t, len(note(t, replicas[0])), 4096, "what fits past every cap")
	assert.Equal(t, passed[900:], look(t, b).note.Passed)
}

func TestStateOfASnapshot(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	older := put(t, st, "")
	assert.Equal(t, "not known", look(t, b).State(older.ID))
	mine := put(t, st, older.ID)
	passed := put(t, st, mine.ID)
	_, err := b.Accept(ctx, "demo", mine, "img")
	require.NoError(t, err)
	added := put(t, st, passed.ID)
	l := look(t, b)
	assert.Equal(t, "img", l.Image)
	for id, want := range map[string]string{older.ID: "older", mine.ID: "confirmed", passed.ID: "passed over", added.ID: "NOT CONFIRMED"} {
		assert.Equal(t, want, l.State(id))
	}
}

// down is a replica that can be told not to answer.
type down struct {
	backend.Backend
	err   error
	noPut bool // of the note
}

func (d *down) Put(c context.Context, name string, data []byte) error {
	if d.noPut && name == noteName {
		return errors.New("refused")
	}
	return d.Backend.Put(c, name, data)
}

func (d *down) Get(c context.Context, name string) ([]byte, error) {
	if d.err != nil && name == noteName {
		return nil, d.err
	}
	return d.Backend.Get(c, name)
}

// Without a note here, only replicas that all answer can say that there is none.
func TestNothingIsConfirmedByAccident(t *testing.T) {
	gone := errors.New("no answer")
	for what, prepare := range map[string]func(cloud *down){
		"a replica that does not answer": func(cloud *down) { cloud.err = gone },
		"a damaged note":                 func(cloud *down) { require.NoError(t, cloud.Put(ctx, noteName, []byte("garbage"))) },
		// Whoever has the session's keys can seal, but not as home does.
		"a note of a past host's": func(cloud *down) {
			require.NoError(t, store.New([]backend.Backend{cloud}, nil, testPol).PutSealed(ctx, domain, noteName,
				Confirmed{Session: "demo", Number: 1 << 60, Snapshot: snapshot.Ref{ID: "20260102T030405Z-01020304", Digest: store.Digest(nil)}}))
		},
	} {
		t.Run(what, func(t *testing.T) {
			_, replicas := newStore(t)
			cloud := &down{Backend: replicas[1]}
			st := store.New([]backend.Backend{replicas[0], cloud}, nil, testPol)
			b := newBook(t, st)
			mine := put(t, st, "")
			prepare(cloud)
			_, err := b.Look(ctx, "demo")
			require.Error(t, err)
			_, err = b.Settle(ctx, "demo")
			require.Error(t, err)
			assert.NoFileExists(t, filepath.Join(b.Dir, "demo"))
			if cloud.err != nil {
				assert.ErrorIs(t, b.Confirm(ctx, "demo", mine, "img"), gone)
				return
			}
			// A save, or the user, can still say which counts.
			require.ErrorIs(t, err, store.ErrCorrupt)
			_, err = b.Accept(ctx, "demo", mine, "img")
			require.NoError(t, err)
			assert.Equal(t, mine, look(t, b).Snapshot)
		})
	}
}

func TestAnOlderNoteInTheStorageIsNotBelieved(t *testing.T) {
	st, replicas := newStore(t)
	b := newBook(t, st)
	first := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", first, "img"))
	old := note(t, replicas[0])
	second := put(t, st, first.ID)
	require.NoError(t, b.Confirm(ctx, "demo", second, "img"))
	latest := note(t, replicas[0])
	for _, r := range replicas {
		require.NoError(t, r.Put(ctx, noteName, old))
	}

	l := look(t, b)
	assert.Equal(t, second, l.Snapshot)
	assert.Contains(t, l.Warnings("demo")[0], "older or damaged note")
	_, err := b.Settle(ctx, "demo")
	require.NoError(t, err)
	assert.Empty(t, look(t, b).Warnings("demo"), "it was put right")

	// With one replica left alone, a new home machine finds the right one too.
	require.NoError(t, replicas[0].Put(ctx, noteName, old))
	require.NoError(t, replicas[1].Put(ctx, noteName, latest))
	b.Dir = t.TempDir()
	l, err = b.Settle(ctx, "demo")
	require.NoError(t, err)
	assert.Equal(t, second, l.Snapshot)
	assert.FileExists(t, filepath.Join(b.Dir, "demo"))
	assert.Equal(t, note(t, replicas[0]), note(t, replicas[1]))
}

// As after a restore of an old backup of this machine.
func TestANewerNoteInTheStorageIsUsed(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	first := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", first, "img"))
	backup, err := os.ReadFile(filepath.Join(b.Dir, "demo"))
	require.NoError(t, err)
	second := put(t, st, first.ID)
	require.NoError(t, b.Confirm(ctx, "demo", second, "img"))
	require.NoError(t, os.WriteFile(filepath.Join(b.Dir, "demo"), backup, 0o600))

	l, err := b.Settle(ctx, "demo")
	require.NoError(t, err)
	assert.Equal(t, second, l.Snapshot)
	assert.Empty(t, l.Warnings("demo"))
	b.Store, _ = newStore(t)
	kept, found, err := b.here("demo")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, second, kept.Snapshot, "renewed here")
}

func TestAConfirmedSnapshotThatIsGoneIsMissing(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	require.NoError(t, b.Confirm(ctx, "demo", put(t, st, ""), "img"))
	b.Store, _ = newStore(t)
	assert.True(t, look(t, b).Missing())
}

func TestADamagedNoteHereIsNamed(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	require.NoError(t, b.Confirm(ctx, "demo", put(t, st, ""), "img"))
	path := filepath.Join(b.Dir, "demo")
	require.NoError(t, os.WriteFile(path, []byte("{"), 0o600))
	_, err := b.Look(ctx, "demo")
	assert.ErrorContains(t, err, path)
}

func TestOnlyAPinnedSnapshotIsConfirmed(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	assert.Error(t, b.Confirm(ctx, "demo", snapshot.Ref{ID: put(t, st, "").ID}, "img"))
	assert.Error(t, b.Confirm(ctx, "Bad Name", put(t, st, ""), "img"))
}
