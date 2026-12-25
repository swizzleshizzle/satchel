package cli_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/cli"
	"satchel/internal/config"
	"satchel/internal/session"
	"satchel/internal/snapshot"
)

const configPath = "/somewhere/config.toml"

func check(t *testing.T, f fixture, name string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err = cli.RunCheck(ctx, &out, &errOut, f.st, domain(t, name), name, configPath)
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
	assert.Equal(t, "demo: 2 copies · survives loss of any 1 backend(s) · verified just now\n", out)
	assert.FileExists(t, chunkFile(f.remote, id))
	record := saved(t, f, "demo")
	assert.Equal(t, 1, record.Repaired)
	// The index is verified too, and each chunk once.
	assert.Equal(t, len(m.Index)+2, record.Chunks)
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

// The result is shown even when there is no room left to keep it.
func TestCheckShowsWhatItCannotSave(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "demo", time.Now(), map[string]string{"/a": "one"})
	full := newFixtureOver(f, map[string]int64{"r2": 1})
	out, _, err := check(t, full, "demo")
	require.ErrorContains(t, err, "save")
	assert.Contains(t, out, "2 copies")
}

func TestCheckWithoutASnapshot(t *testing.T) {
	f := newFixture(t, nil)
	out, _, err := check(t, f, "demo")
	require.ErrorIs(t, err, snapshot.ErrNoSnapshot)
	assert.Empty(t, out)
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
	require.NoError(t, snapshot.Save(ctx, f.st, d, m, idx))

	var out bytes.Buffer
	require.NoError(t, cli.RunDebugIndex(ctx, &out, f.st, d, "demo"))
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
