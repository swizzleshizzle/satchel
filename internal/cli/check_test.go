package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/cli"
	"satchel/internal/config"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

const configPath = "/somewhere/config.toml"

func check(t *testing.T, f fixture, name string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err = cli.RunCheck(ctx, &out, &errOut, f.book(), domain(t, name), name, configPath)
	return out.String(), errOut.String(), err
}

func saved(t *testing.T, f fixture, name string) session.HealthRecord {
	t.Helper()
	record, err := session.GetHealth(ctx, f.st, domain(t, name), name)
	require.NoError(t, err)
	return record
}

// fileChunk returns the only chunk of the file at p in the latest snapshot.
func fileChunk(t *testing.T, f fixture, name, p string) snapshot.Entry {
	t.Helper()
	_, idx, err := snapshot.Latest(ctx, f.st, domain(t, name), name)
	require.NoError(t, err)
	for _, e := range idx.Entries {
		if e.Path == p {
			require.Len(t, e.Chunks, 1)
			return e
		}
	}
	require.Fail(t, "no entry", p)
	return snapshot.Entry{}
}

func TestCheckRepairsAChunkMissingOnOneReplica(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one", "/b": "two", "/copy-of-a": "one"})
	id := fileChunk(t, f, "demo", "/a").Chunks[0]
	remove(t, id, f.remote)

	out, errOut, err := check(t, f, "demo")
	require.NoError(t, err)
	assert.Empty(t, errOut)
	assert.Equal(t, "demo: 2 copies · survives loss of any 1 backend(s) · verified just now\n"+
		"Repaired 1 copy that was missing or damaged.\n", out)
	assert.FileExists(t, chunkFile(f.remote, id))
	record := saved(t, f, "demo")
	assert.Equal(t, 1, record.Repaired)
	// The index is verified too, and each chunk once.
	assert.Equal(t, len(m.Index)+2, record.Chunks)
}

// Reading the snapshot already repairs the replica that is read first. Its owner
// has to hear of that too: it may be a disk that is failing.
func TestCheckSaysHowManyCopiesItRepaired(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one", "/b": "two"})
	require.Len(t, m.Index, 1)
	id := fileChunk(t, f, "demo", "/a").Chunks[0]
	require.NoError(t, os.WriteFile(chunkFile(f.home, id), []byte("junk"), 0o600))
	require.NoError(t, os.Remove(manifestFile(f.home, m)))
	remove(t, m.Index[0], f.home)

	out, _, err := check(t, f, "demo")
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(out, "verified just now\nRepaired 3 copies that were missing or damaged.\n"), out)
	out, _, err = check(t, f, "demo")
	require.NoError(t, err)
	assert.NotContains(t, out, "Repaired")

	// Also when something else is lost.
	remove(t, id, f.home, f.remote)
	remove(t, fileChunk(t, f, "demo", "/b").Chunks[0], f.remote)
	out, _, err = check(t, f, "demo")
	require.ErrorContains(t, err, "are lost")
	assert.True(t, strings.HasSuffix(out, "\nRepaired 1 copy that was missing or damaged.\n"), out)
}

func TestCheckNamesTheFilesThatAreLost(t *testing.T) {
	f := newFixture(t, nil)
	files := map[string]string{"/fine": "fine", "/odd\nname": "shared"}
	for i := range 11 {
		files[fmt.Sprintf("/f%02d", i)] = "shared"
	}
	f.save(t, "demo", time.Now(), files)
	remove(t, fileChunk(t, f, "demo", "/f00").Chunks[0], f.home, f.remote)

	out, errOut, err := check(t, f, "demo")
	require.ErrorContains(t, err, "1 of ")
	assert.True(t, strings.HasPrefix(out, "demo: DAMAGED: 1 of "), out)
	for i := range 10 {
		assert.Contains(t, errOut, fmt.Sprintf("  /f%02d\n", i))
	}
	assert.Contains(t, errOut, "and 2 more")
	assert.NotContains(t, errOut, "/f10")
	assert.NotContains(t, errOut, "/fine")
	assert.Equal(t, 1, saved(t, f, "demo").Lost)
}

func TestCheckQuotesLostFileNames(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/odd\x1bname": "content"})
	remove(t, fileChunk(t, f, "demo", "/odd\x1bname").Chunks[0], f.home, f.remote)
	_, errOut, err := check(t, f, "demo")
	require.Error(t, err)
	assert.Contains(t, errOut, `"/odd\x1bname"`)
	assert.NotContains(t, errOut, "\x1b")
}

// Without the index there is no list of files, but ls must still show the damage.
func TestCheckRecordsALostIndex(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	remove(t, m.Index[0], f.home, f.remote)

	out, errOut, err := check(t, f, "demo")
	require.Error(t, err)
	assert.True(t, strings.HasPrefix(out, "demo: DAMAGED: 1 of "), out)
	assert.Contains(t, errOut, "list of files")
	assert.Equal(t, 1, saved(t, f, "demo").Lost)
}

func TestCheckSaysWhenAReplicaIsFull(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/a": strings.Repeat("a", 4000)})
	id := fileChunk(t, f, "demo", "/a").Chunks[0]
	remove(t, id, f.remote)
	var held int64
	require.NoError(t, filepath.Walk(f.remote, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			held += info.Size()
		}
		return err
	}))
	// Room for the health record, not for the chunk.
	full := newFixtureOver(f, map[string]int64{"r2": held + 2000})

	out, errOut, err := check(t, full, "demo")
	require.NoError(t, err, "nothing is lost")
	assert.Equal(t, "demo: 1 copies · survives loss of any 0 backend(s) · verified just now\n", out)
	assert.Contains(t, errOut, `"r2"`)
	assert.Contains(t, errOut, "full")
	assert.Contains(t, errOut, "limit_gb")
	assert.Contains(t, errOut, configPath)
}

// The result is shown even when it cannot be kept.
func TestCheckShowsWhatItCannotSave(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	// A folder where the record belongs.
	require.NoError(t, os.MkdirAll(filepath.Join(f.remote, "sessions", "demo", "health", "x"), 0o700))
	out, _, err := check(t, f, "demo")
	require.ErrorContains(t, err, "may still show an older result")
	assert.Contains(t, out, "2 copies")
}

func manifestFile(root string, m snapshot.Manifest) string {
	return filepath.Join(root, "snapshots", m.Session, m.ID)
}

// Without the manifest nothing can be restored from a replica, whatever chunks
// it has.
func TestCheckRestoresAMissingManifest(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	require.NoError(t, os.Remove(manifestFile(f.remote, m)))

	out, errOut, err := check(t, f, "demo")
	require.NoError(t, err)
	assert.Empty(t, errOut)
	assert.Equal(t, "demo: 2 copies · survives loss of any 1 backend(s) · verified just now\n"+
		"Repaired 1 copy that was missing or damaged.\n", out)
	assert.FileExists(t, manifestFile(f.remote, m))
}

func TestCheckCountsAManifestAFullReplicaLacks(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	require.NoError(t, os.Remove(manifestFile(f.remote, m)))
	full := newFixtureOver(f, map[string]int64{"r2": 1})

	out, errOut, err := check(t, full, "demo")
	require.NoError(t, err)
	assert.Equal(t, "demo: 1 copies · survives loss of any 0 backend(s) · verified just now\n", out)
	assert.Contains(t, errOut, `replica "r2" is full`)
	assert.Contains(t, errOut, "manifest")
	assert.NotContains(t, errOut, "chunk(s)")
	assert.NoFileExists(t, manifestFile(f.remote, m))
}

const notChecked = " · confirmed snapshot not checked yet"

func health(t *testing.T, f fixture) string {
	t.Helper()
	out, errOut, err := list(t, f)
	require.NoError(t, err, errOut)
	return row(t, out, "demo")
}

func TestListSaysWhenTheNewestSnapshotIsNotTheCheckedOne(t *testing.T) {
	f := newFixture(t, nil)
	first := f.save(t, "demo", time.Now().Add(-time.Hour), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	assert.Equal(t, first.ID, saved(t, f, "demo").Snapshot)
	assert.NotContains(t, health(t, f), notChecked)

	f.save(t, "demo", time.Now(), map[string]string{"/a": "two"})
	assert.True(t, strings.HasSuffix(health(t, f), "verified just now"+notChecked), health(t, f))

	for name, record := range map[string]session.HealthRecord{
		"damaged": {Health: store.Health{Replicas: 2, Chunks: 3, Lost: 1}, Snapshot: first.ID, Checked: time.Now()},
		"no ID":   {Health: store.Health{Replicas: 2, Chunks: 3, MinCopies: 2}, Checked: time.Now()},
	} {
		require.NoError(t, session.SetHealth(ctx, f.st, domain(t, "demo"), "demo", record))
		assert.True(t, strings.HasSuffix(health(t, f), notChecked), "%s: %s", name, health(t, f))
	}
}

func TestCheckRecordsAnUnreadableSnapshot(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now().Add(-time.Hour), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "two"})
	for _, root := range []string{f.home, f.remote} {
		require.NoError(t, os.WriteFile(manifestFile(root, m), []byte("junk"), 0o600))
	}

	out, _, err := check(t, f, "demo")
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.Equal(t, "demo: DAMAGED: the confirmed snapshot can't be read · verified just now\n", out)
	assert.Equal(t, m.ID, saved(t, f, "demo").Snapshot)
	line := health(t, f)
	assert.True(t, strings.HasSuffix(line, "  DAMAGED: the confirmed snapshot can't be read · verified just now"), line)

	f.save(t, "demo", time.Now().Add(time.Hour), map[string]string{"/a": "three"})
	line = health(t, f)
	assert.True(t, strings.HasSuffix(line, "  DAMAGED: an older snapshot can't be read · verified just now"+notChecked), line)
}

// silent is a replica that does not answer for manifests.
type silent struct{ backend.Backend }

func (s silent) Get(ctx context.Context, name string) ([]byte, error) {
	if strings.HasPrefix(name, "snapshots/") {
		return nil, errors.New("no answer")
	}
	return s.Backend.Get(ctx, name)
}

func TestCheckLeavesTheRecordWhenAReplicaDoesNotAnswer(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	before := saved(t, f, "demo")
	require.NoError(t, os.WriteFile(manifestFile(f.home, m), []byte("junk"), 0o600))

	quiet := f
	quiet.st = store.New([]backend.Backend{backend.NewLocal("home", f.home), silent{backend.NewLocal("r2", f.remote)}}, nil, testPol)
	out, _, err := check(t, quiet, "demo")
	require.ErrorContains(t, err, "no answer")
	assert.Empty(t, out)
	assert.Equal(t, before, saved(t, f, "demo"))
}

// The chunks were checked and the manifest then could not be: what is lost must
// not be forgotten with it.
func TestCheckKeepsTheDamageWhenTheManifestCannotBeChecked(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	remove(t, fileChunk(t, f, "demo", "/a").Chunks[0], f.home, f.remote)
	require.NoError(t, os.Remove(manifestFile(f.remote, m)))
	// The manifest is missing there, and cannot be put back.
	stuck := f
	stuck.st = store.New([]backend.Backend{backend.NewLocal("home", f.home), readOnly{backend.NewLocal("r2", f.remote)}}, nil, testPol)

	out, errOut, err := check(t, stuck, "demo")
	require.ErrorContains(t, err, "read only")
	require.ErrorContains(t, err, "are lost")
	assert.True(t, strings.HasPrefix(out, "demo: DAMAGED: 1 of "), out)
	assert.Contains(t, errOut, "  /a\n")
	assert.Equal(t, 1, saved(t, f, "demo").Lost)
}

// With nothing lost there is no result to keep: half a check says nothing of
// whether the work is safe.
func TestCheckSaysTheOldResultStandsWhenTheManifestCannotBeChecked(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	before := saved(t, f, "demo")
	require.NoError(t, os.Remove(manifestFile(f.remote, m)))
	stuck := f
	stuck.st = store.New([]backend.Backend{backend.NewLocal("home", f.home), readOnly{backend.NewLocal("r2", f.remote)}}, nil, testPol)

	out, _, err := check(t, stuck, "demo")
	require.ErrorContains(t, err, "read only")
	require.ErrorContains(t, err, "may still show an older result")
	assert.Empty(t, out)
	assert.Equal(t, before, saved(t, f, "demo"))
}

// readOnly is a replica that takes no manifest.
type readOnly struct{ backend.Backend }

func (r readOnly) Put(ctx context.Context, name string, data []byte) error {
	if strings.HasPrefix(name, "snapshots/") {
		return errors.New("read only")
	}
	return r.Backend.Put(ctx, name, data)
}

// A replica that does not answer for manifests, while home has a good one, is
// not damage either.
func TestCheckLeavesTheRecordWhenTheSecondReplicaDoesNotAnswer(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	before := saved(t, f, "demo")

	quiet := f
	quiet.st = store.New([]backend.Backend{backend.NewLocal("home", f.home), silent{backend.NewLocal("r2", f.remote)}}, nil, testPol)
	out, _, err := check(t, quiet, "demo")
	require.ErrorContains(t, err, "no answer")
	assert.Empty(t, out)
	assert.Equal(t, before, saved(t, f, "demo"))
}

func TestCheckSavesItsResultWhenAReplicaIsFull(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	_, _, err := check(t, f, "demo")
	require.NoError(t, err)
	remove(t, fileChunk(t, f, "demo", "/a").Chunks[0], f.remote)
	full := newFixtureOver(f, map[string]int64{"r2": 1})

	_, _, err = check(t, full, "demo")
	require.NoError(t, err)
	assert.Equal(t, 1, saved(t, f, "demo").MinCopies)
	out, _, err := list(t, full)
	require.NoError(t, err)
	assert.Contains(t, row(t, out, "demo"), "1 copies")
}

func TestCheckWithoutASnapshot(t *testing.T) {
	f := newFixture(t, nil)
	out, _, err := check(t, f, "demo")
	require.ErrorIs(t, err, snapshot.ErrNoSnapshot)
	assert.Empty(t, out)
}

// A plain line that starts with a quote would read as a quoted path.
func TestPrintablePathQuotesALeadingQuote(t *testing.T) {
	assert.Equal(t, `"\"/a\""`, cli.PrintablePath(`"/a"`))
	assert.Equal(t, `/a "b"`, cli.PrintablePath(`/a "b"`))
}

func TestDebugIndex(t *testing.T) {
	f := newFixture(t, nil)
	d := domain(t, "demo")
	idx := snapshot.Index{Entries: []snapshot.Entry{
		{Path: "/a b/café"}, {Path: "/bad\xff"}, {Path: "/gone", Deleted: true}, {Path: "/line\nbreak"},
	}}
	for i := range idx.Entries {
		idx.Entries[i].Mode = 0o644
	}
	m := snapshot.Manifest{ID: snapshot.NewID(time.Now(), ""), Session: "demo"}
	ref, err := snapshot.Save(ctx, f.st, d, m, idx)
	require.NoError(t, err)
	require.NoError(t, f.book().Confirm(ctx, "demo", ref, ""))

	var out bytes.Buffer
	require.NoError(t, cli.RunDebugIndex(ctx, &out, &out, f.book(), d, "demo"))
	assert.Equal(t, "/a b/café\n\"/bad\\xff\"\n/gone\n\"/line\\nbreak\"\n", out.String())
}

// Through the real commands, over a real installation.
func TestCommandsUseTheConfig(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")
	_, err := run(t, home, "init", "--login", "you@example.com")
	require.NoError(t, err)

	out, err := run(t, home, "ls")
	require.NoError(t, err)
	assert.Contains(t, out, "NAME")

	for _, args := range [][]string{{"check", "Bad_Name"}, {"debug", "index", "Bad_Name"}} {
		_, err = run(t, home, args...)
		require.ErrorContains(t, err, "session name", "%q", args)
	}
	_, err = run(t, home, "check", "demo")
	require.ErrorIs(t, err, snapshot.ErrNoSnapshot)

	c, err := config.Load(home)
	require.NoError(t, err)
	c.ChunkerPol = 0
	require.NoError(t, config.Save(home, c))
	for _, args := range [][]string{{"ls"}, {"check", "demo"}, {"debug", "index", "demo"}} {
		_, err = run(t, home, args...)
		require.ErrorContains(t, err, "chunker_pol", "%q", args)
		require.ErrorContains(t, err, "restore", "%q", args)
		require.ErrorContains(t, err, "again", "%q", args)
	}
}

func TestCommandsBeforeInit(t *testing.T) {
	_, err := run(t, t.TempDir(), "ls")
	require.ErrorContains(t, err, "satchel init")
}

// noRoom is a replica on a disk that is full.
type noRoom struct{ backend.Backend }

func (noRoom) Space(context.Context) (backend.Space, bool, error) {
	return backend.Space{Free: 5, Size: 1 << 40, Block: 1}, true, nil
}

func TestCheckSaysWhichDiskIsFull(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	require.NoError(t, os.RemoveAll(filepath.Join(f.home, "chunks")))
	require.NoError(t, os.RemoveAll(filepath.Join(f.home, "snapshots")))
	f.st = store.New([]backend.Backend{noRoom{backend.NewLocal("home", f.home)}, backend.NewLocal("r2", f.remote)}, nil, testPol)
	_, errOut, err := check(t, f, "demo")
	require.NoError(t, err)
	assert.Contains(t, errOut, `replica "home" still lacks 2 chunk(s) and the snapshot's manifest`)
	assert.Contains(t, errOut, "5 are free on its disk")
	assert.NotContains(t, errOut, "limit_gb")
}

// roomForAnIndex is a replica on a disk with less than what is to be left on it,
// but of which a snapshot's index may still use some.
type roomForAnIndex struct{ backend.Backend }

func (roomForAnIndex) Space(context.Context) (backend.Space, bool, error) {
	return backend.Space{Free: 1 << 29, Size: 1 << 40, Block: 1}, true, nil
}

// A copy that is damaged is not found by a read that has had a good one first.
func TestCheckRepairsAnIndexFromTheReserve(t *testing.T) {
	f := newFixture(t, nil)
	m := f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	require.Len(t, m.Index, 1)
	home, far := backend.NewLocal("home", f.home), backend.NewLocal("r2", f.remote)
	names, err := home.List(ctx, "chunks/")
	require.NoError(t, err)
	require.Len(t, names, 2)
	for _, name := range names {
		require.NoError(t, home.Put(ctx, name, []byte("damaged")))
	}
	f.st = store.New([]backend.Backend{far, roomForAnIndex{home}}, nil, testPol)
	out, errOut, err := check(t, f, "demo")
	require.NoError(t, err)
	assert.Contains(t, errOut, `replica "home" still lacks 1 chunk(s)`, "that of the file")
	assert.Contains(t, out, "Repaired 1 copy")
	for _, name := range names {
		data, err := home.Get(ctx, name)
		require.NoError(t, err)
		assert.Equal(t, strings.HasSuffix(name, m.Index[0].String()), string(data) != "damaged", name)
	}
}
