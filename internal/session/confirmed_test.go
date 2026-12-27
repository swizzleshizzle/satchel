package session

import (
	"context"
	"errors"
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
	require.NoError(t, b.Confirm(ctx, "demo", mine))
	assert.Empty(t, look(t, b).Warnings("demo"))
	forged := put(t, st, mine.ID)
	for _, l := range []func() (Look, error){
		func() (Look, error) { return b.Look(ctx, "demo") },
		func() (Look, error) { return b.Settle(ctx, "demo", domain) },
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
	require.NoError(t, b.Confirm(ctx, "demo", next))
	assert.Equal(t, next, look(t, b).Snapshot)
	assert.Empty(t, look(t, b).Newer)
	require.NoError(t, b.Confirm(ctx, "demo", mine))
	l := look(t, b)
	assert.Equal(t, mine, l.Snapshot)
	assert.Equal(t, []string{forged.ID}, l.Newer, "the one that counted before is not asked about")
}

func TestAcceptPassesOverWhatIsNewer(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	mine := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", mine))
	forged := put(t, st, mine.ID)

	passed, err := b.Accept(ctx, "demo", mine)
	require.NoError(t, err)
	assert.Equal(t, []string{forged.ID}, passed)
	assert.Empty(t, look(t, b).Newer)
	// Only that one: another is asked about.
	other := put(t, st, forged.ID)
	assert.Equal(t, []string{other.ID}, look(t, b).Newer)

	// What was passed over stays so when the session goes on from before it.
	between := snapshot.Ref{ID: mine.ID[:len(mine.ID)-8] + "ffffffff", Digest: mine.Digest}
	require.NoError(t, b.Confirm(ctx, "demo", between))
	assert.Equal(t, []string{other.ID}, look(t, b).Newer)

	passed, err = b.Accept(ctx, "demo", other)
	require.NoError(t, err)
	assert.Empty(t, passed)
	assert.Equal(t, other, look(t, b).Snapshot)
}

func TestTheFirstNoteIsForTheNewestSnapshot(t *testing.T) {
	st, replicas := newStore(t)
	b := newBook(t, st)
	put(t, st, "")
	newest := put(t, st, look(t, b).Snapshot.ID)
	l := look(t, b)
	assert.Equal(t, snapshot.Ref{ID: newest.ID}, l.Snapshot, "a look confirms nothing")
	assert.False(t, l.Confirmed)
	_, err := replicas[0].Get(ctx, noteName)
	require.ErrorIs(t, err, backend.ErrNotFound)

	l, err = b.Settle(ctx, "demo", domain)
	require.NoError(t, err)
	assert.Equal(t, newest, l.Snapshot)
	assert.Contains(t, l.Warnings("demo")[0], "is confirmed now")
	l, err = b.Settle(ctx, "demo", domain)
	require.NoError(t, err)
	assert.Empty(t, l.Warnings("demo"), "only once")
}

// down is a replica that can be told not to answer.
type down struct {
	backend.Backend
	err error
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
			_, err = b.Settle(ctx, "demo", domain)
			require.Error(t, err)
			assert.NoFileExists(t, filepath.Join(b.Dir, "demo"))
			if cloud.err != nil {
				assert.ErrorIs(t, b.Confirm(ctx, "demo", mine), gone)
				return
			}
			// A save, or the user, can still say which counts.
			require.ErrorIs(t, err, store.ErrCorrupt)
			_, err = b.Accept(ctx, "demo", mine)
			require.NoError(t, err)
			assert.Equal(t, mine, look(t, b).Snapshot)
		})
	}
}

func TestAnOlderNoteInTheStorageIsNotBelieved(t *testing.T) {
	st, replicas := newStore(t)
	b := newBook(t, st)
	first := put(t, st, "")
	require.NoError(t, b.Confirm(ctx, "demo", first))
	old := note(t, replicas[0])
	second := put(t, st, first.ID)
	require.NoError(t, b.Confirm(ctx, "demo", second))
	latest := note(t, replicas[0])
	for _, r := range replicas {
		require.NoError(t, r.Put(ctx, noteName, old))
	}

	l := look(t, b)
	assert.Equal(t, second, l.Snapshot)
	assert.Contains(t, l.Warnings("demo")[0], "older or damaged note")
	_, err := b.Settle(ctx, "demo", domain)
	require.NoError(t, err)
	assert.Empty(t, look(t, b).Warnings("demo"), "it was put right")

	// With one replica left alone, a new home machine finds the right one too.
	require.NoError(t, replicas[0].Put(ctx, noteName, old))
	require.NoError(t, replicas[1].Put(ctx, noteName, latest))
	b.Dir = t.TempDir()
	l, err = b.Settle(ctx, "demo", domain)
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
	require.NoError(t, b.Confirm(ctx, "demo", first))
	backup, err := os.ReadFile(filepath.Join(b.Dir, "demo"))
	require.NoError(t, err)
	second := put(t, st, first.ID)
	require.NoError(t, b.Confirm(ctx, "demo", second))
	require.NoError(t, os.WriteFile(filepath.Join(b.Dir, "demo"), backup, 0o600))

	l, err := b.Settle(ctx, "demo", domain)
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
	require.NoError(t, b.Confirm(ctx, "demo", put(t, st, "")))
	b.Store, _ = newStore(t)
	assert.True(t, look(t, b).Missing())
}

func TestADamagedNoteHereIsNamed(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	require.NoError(t, b.Confirm(ctx, "demo", put(t, st, "")))
	path := filepath.Join(b.Dir, "demo")
	require.NoError(t, os.WriteFile(path, []byte("{"), 0o600))
	_, err := b.Look(ctx, "demo")
	assert.ErrorContains(t, err, path)
}

func TestOnlyAPinnedSnapshotIsConfirmed(t *testing.T) {
	st, _ := newStore(t)
	b := newBook(t, st)
	assert.Error(t, b.Confirm(ctx, "demo", snapshot.Ref{ID: put(t, st, "").ID}))
	assert.Error(t, b.Confirm(ctx, "Bad Name", put(t, st, "")))
}
