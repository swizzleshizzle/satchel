package move

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

func TestBinLinkUploadsOnlyAChangedProgram(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	r := linked{backend.NewLocal("r2", dir)}
	st := store.New([]backend.Backend{r}, nil, 0x3DA3358B4DC173)
	path := t.TempDir() + "/satchel"
	require.NoError(t, os.WriteFile(path, []byte("one"), 0o700))
	link := BinLink(st, neverWhole{r}, path)
	stored := func() string {
		data, err := r.Get(ctx, "bin/satchel")
		require.NoError(t, err)
		return string(data)
	}

	p, err := link(ctx)
	require.NoError(t, err)
	assert.Equal(t, "link to bin/satchel for 30m0s", p.URL)
	sum := sha256.Sum256([]byte("one"))
	assert.Equal(t, hex.EncodeToString(sum[:]), p.Sum)
	assert.Equal(t, "one", stored())

	// Unchanged: what is there is not written again.
	require.NoError(t, os.Chtimes(filepath.Join(dir, "bin/satchel"), time.Unix(1, 0), time.Unix(1, 0)))
	_, err = link(ctx)
	require.NoError(t, err)
	info, err := os.Stat(filepath.Join(dir, "bin/satchel"))
	require.NoError(t, err)
	assert.Equal(t, time.Unix(1, 0), info.ModTime())

	// A rented machine could write it, and any note on it.
	for _, bad := range []string{"bad", "of another size"} {
		require.NoError(t, r.Put(ctx, "bin/satchel", []byte(bad)))
		_, err = link(ctx)
		require.NoError(t, err)
		assert.Equal(t, "one", stored())
	}

	require.NoError(t, os.WriteFile(path, []byte("two"), 0o700))
	_, err = link(ctx)
	require.NoError(t, err)
	assert.Equal(t, "two", stored())
}

// neverWhole fails a read that does not say how much it will take: a rented
// machine could have put something there that fills the memory.
type neverWhole struct{ linked }

func (neverWhole) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("read whatever its size")
}

func TestConfirmRefusesWhatTheAgentDidNotSave(t *testing.T) {
	ctx := context.Background()
	keys := crypt.SessionDomain(crypt.Key{1}, "demo")
	folder := t.TempDir()
	st := store.New([]backend.Backend{backend.NewLocal("r2", folder)}, nil, 0x3DA3358B4DC173)
	s := Stored{Store: st, Domain: func(string) (crypt.Domain, error) { return keys, nil },
		Book: session.Book{Store: st, Dir: t.TempDir(), Keys: func(string) (crypt.Domain, error) {
			return crypt.HomeDomain(crypt.Key{1}, "demo"), nil
		}},
		Warn: func(line string) { t.Error("warned: " + line) },
	}
	save := func(image, parent string) snapshot.Ref {
		ref, err := snapshot.Save(ctx, st, keys, snapshot.Manifest{ID: snapshot.NewID(time.Now(), parent), Session: "demo",
			BaseImage: image}, snapshot.Index{})
		require.NoError(t, err)
		return ref
	}
	first := save("img", "")
	require.NoError(t, s.Confirm(ctx, "demo", first, "img"))

	assert.ErrorContains(t, s.Confirm(ctx, "demo", save("other", first.ID), "img"), "another image")
	// A past host was quicker than home.
	swapped := save("img", first.ID)
	require.NoError(t, st.PutSealed(ctx, keys, "snapshots/demo/"+swapped.ID,
		snapshot.Manifest{ID: swapped.ID, Session: "demo", BaseImage: "img", Host: "forged"}))
	assert.ErrorIs(t, s.Confirm(ctx, "demo", swapped, "img"), store.ErrCorrupt)
	assert.ErrorContains(t, s.Confirm(ctx, "demo", snapshot.Ref{ID: swapped.ID}, "img"), "older version")

	s.Warn = func(string) {}
	got, err := s.Confirmed(ctx, "demo")
	require.NoError(t, err)
	assert.Equal(t, Saved{Image: "img"}, got)
	look, err := s.Book.Look(ctx, "demo")
	require.NoError(t, err)
	assert.Equal(t, first, look.Snapshot)

	// A session on a rented machine can come home without its last snapshot.
	require.NoError(t, st.PutSealed(ctx, keys, "snapshots/demo/"+first.ID, snapshot.Manifest{ID: first.ID, Session: "demo"}))
	got, err = s.Confirmed(ctx, "demo")
	require.NoError(t, err)
	assert.Equal(t, Saved{Image: "img", Size: -1}, got)

	// A move that is only being prepared confirms nothing.
	require.NoError(t, os.RemoveAll(s.Book.Dir))
	s.Book = session.Book{Store: st, Dir: t.TempDir(), Keys: func(string) (crypt.Domain, error) {
		return crypt.HomeDomain(crypt.Key{2}, "demo"), nil
	}}
	_, err = s.Confirmed(ctx, "demo")
	require.ErrorIs(t, err, store.ErrCorrupt)
	l := &toLocal{name: "demo", m: &Mover{Data: noStorage{s}}}
	_, err = l.trustedImage(ctx)
	require.ErrorContains(t, err, "satchel move demo --to local --image")
	l.m.Image = "img"
	named, err := l.trustedImage(ctx)
	require.NoError(t, err)
	assert.Equal(t, "img", named)
	require.NoError(t, os.Remove(filepath.Join(folder, "sessions", "demo", "confirmed")))
	_, err = s.Confirmed(ctx, "demo")
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(folder, "sessions", "demo", "confirmed"))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

// noStorage makes a Data of a Stored.
type noStorage struct{ Stored }

func (noStorage) WarnStorage(context.Context) {}

func TestConfirmGoesOnAfterCtrlC(t *testing.T) {
	keys := crypt.SessionDomain(crypt.Key{1}, "demo")
	st := store.New([]backend.Backend{backend.NewLocal("r2", t.TempDir())}, nil, 0x3DA3358B4DC173)
	b := session.Book{Store: st, Dir: t.TempDir(), Keys: func(string) (crypt.Domain, error) {
		return crypt.HomeDomain(crypt.Key{1}, "demo"), nil
	}}
	ref, err := snapshot.Save(context.Background(), st, keys,
		snapshot.Manifest{ID: snapshot.NewID(time.Now(), ""), Session: "demo", BaseImage: "img"}, snapshot.Index{})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, ConfirmSaved(ctx, b, keys, "demo", ref, "img"))
	look, err := b.Look(context.Background(), "demo")
	require.NoError(t, err)
	assert.Equal(t, ref, look.Snapshot)
}
