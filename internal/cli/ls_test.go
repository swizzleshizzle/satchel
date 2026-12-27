package cli_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/cli"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

var ctx = context.Background()

const testPol = chunker.Pol(0x3DA3358B4DC173)

// fixture is a store over two folders, "home" and "r2".
type fixture struct {
	st           *store.Store
	home, remote string // the replicas' folders
	notes        string // where the book is
}

func newFixture(t *testing.T, limits map[string]int64) fixture {
	t.Helper()
	f := fixture{home: t.TempDir(), remote: t.TempDir(), notes: t.TempDir()}
	f.st = store.New([]backend.Backend{backend.NewLocal("home", f.home), backend.NewLocal("r2", f.remote)}, limits, testPol)
	return f
}

// newFixtureOver is a second store over the folders of f, with other limits.
func newFixtureOver(f fixture, limits map[string]int64) fixture {
	f.st = store.New([]backend.Backend{backend.NewLocal("home", f.home), backend.NewLocal("r2", f.remote)}, limits, testPol)
	return f
}

func (f fixture) book() session.Book {
	return session.Book{Store: f.st, Dir: f.notes, Keys: func(name string) (crypt.Domain, error) {
		return crypt.HomeDomain(crypt.Key{1}, name), session.ValidName(name)
	}}
}

func domainOf(name string) (crypt.Domain, error) {
	return crypt.SessionDomain(crypt.Key{1}, name), session.ValidName(name)
}

func domain(t *testing.T, name string) crypt.Domain {
	t.Helper()
	d, err := domainOf(name)
	require.NoError(t, err)
	return d
}

// save stores a snapshot of files, by path and content, taken at the time given,
// and confirms it.
func (f fixture) save(t *testing.T, name string, at time.Time, files map[string]string) snapshot.Manifest {
	t.Helper()
	d := domain(t, name)
	var idx snapshot.Index
	for p, content := range files {
		ids, size, err := f.st.PutBlob(ctx, d, strings.NewReader(content))
		require.NoError(t, err)
		idx.Entries = append(idx.Entries, snapshot.Entry{Path: p, Mode: 0o644, Size: size, Chunks: ids})
	}
	slices.SortFunc(idx.Entries, func(a, b snapshot.Entry) int { return strings.Compare(a.Path, b.Path) })
	m := snapshot.Manifest{ID: snapshot.NewID(at, ""), Session: name, Created: at}
	ref, err := snapshot.Save(ctx, f.st, d, m, idx)
	require.NoError(t, err)
	require.NoError(t, f.book().Confirm(ctx, name, ref, ""))
	saved, err := snapshot.LatestManifest(ctx, f.st, d, name)
	require.NoError(t, err)
	return saved
}

func chunkFile(root string, id crypt.ID) string {
	return filepath.Join(root, "chunks", id.String()[:2], id.String())
}

func remove(t *testing.T, id crypt.ID, roots ...string) {
	t.Helper()
	for _, root := range roots {
		require.NoError(t, os.Remove(chunkFile(root, id)))
	}
}

func list(t *testing.T, f fixture) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err = cli.RunList(ctx, &out, &errOut, f.book(), domainOf, time.Now())
	return out.String(), errOut.String(), err
}

// row returns the line of the table that starts with name.
func row(t *testing.T, table, name string) string {
	t.Helper()
	for line := range strings.Lines(table) {
		if strings.HasPrefix(line, name+" ") {
			return strings.TrimRight(line, "\n")
		}
	}
	require.Fail(t, "no row", "%q in:\n%s", name, table)
	return ""
}

func TestList(t *testing.T) {
	f := newFixture(t, nil)
	healthyAt := f.save(t, "healthy", time.Now().Add(-3*time.Hour), map[string]string{"/a": "one"})
	require.NoError(t, session.SetLease(ctx, f.st, domain(t, "healthy"), session.Lease{Session: "healthy", Holder: "local"}, ""))
	require.NoError(t, session.SetHealth(ctx, f.st, domain(t, "healthy"), "healthy", session.HealthRecord{
		Health: store.Health{Replicas: 2, Chunks: 2, FullyReplicated: 2, MinCopies: 2}, Snapshot: healthyAt.ID, Checked: time.Now().Add(-2 * time.Hour),
	}))
	require.NoError(t, session.SetLease(ctx, f.st, domain(t, "fresh"), session.Lease{Session: "fresh", Holder: "vast:7"}, ""))
	f.save(t, "no-lease", time.Now(), map[string]string{"/a": "one"})

	out, errOut, err := list(t, f)
	require.NoError(t, err)
	assert.Empty(t, errOut)
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	require.Len(t, lines, 4, out)
	assert.Equal(t, []string{"NAME", "HOLDER", "LAST", "SNAPSHOT", "HEALTH"}, strings.Fields(lines[0]))
	assert.Equal(t, []string{"fresh", "vast:7", "none", "never", "checked"}, strings.Fields(row(t, out, "fresh")))
	assert.Equal(t, []string{"no-lease", "unknown", "just", "now", "never", "checked"}, strings.Fields(row(t, out, "no-lease")))
	healthy := row(t, out, "healthy")
	assert.Equal(t, []string{"healthy", "local", "3h", "ago"}, strings.Fields(healthy)[:4])
	assert.True(t, strings.HasSuffix(healthy, "2 copies · survives loss of any 1 backend(s) · verified 2h ago"), healthy)
	// Aligned: every column starts where its heading does.
	for heading, value := range map[string]string{"HOLDER": "local", "LAST SNAPSHOT": "3h ago", "HEALTH": "2 copies"} {
		assert.Equal(t, strings.Index(lines[0], heading), strings.Index(healthy, value), heading)
	}
}

func TestListCarriesOnPastWhatItCannotRead(t *testing.T) {
	f := newFixture(t, nil)
	f.save(t, "broken", time.Now(), map[string]string{"/a": "one"})
	f.save(t, "fine", time.Now(), map[string]string{"/a": "one"})
	for _, root := range []string{f.home, f.remote} {
		dir := filepath.Join(root, "sessions", "broken")
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "lease"), []byte("junk"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "health"), []byte("junk"), 0o600))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "sessions", "Esc\x1b[2J"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, "sessions", "Esc\x1b[2J", "lease"), []byte("junk"), 0o600))
	}

	out, errOut, err := list(t, f)
	require.Error(t, err)
	assert.Equal(t, []string{"broken", "unreadable", "just", "now", "unreadable"}, strings.Fields(row(t, out, "broken")))
	assert.Equal(t, []string{"fine", "unknown", "just", "now", "never", "checked"}, strings.Fields(row(t, out, "fine")))
	assert.Contains(t, errOut, "broken")
	assert.NotContains(t, out+errOut, "\x1b")
}

func TestListStorage(t *testing.T) {
	for name, tc := range map[string]struct {
		used int
		warn bool
	}{
		"below":  {used: 799, warn: false},
		"at 80%": {used: 800, warn: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, map[string]int64{"r2": 1000})
			require.NoError(t, os.WriteFile(filepath.Join(f.remote, "data"), make([]byte, tc.used), 0o600))
			out, errOut, err := list(t, f)
			require.NoError(t, err)
			const line = "r2: 0.0 of 0.0 GB used\n"
			if tc.warn {
				assert.Equal(t, "WARNING: "+line, errOut)
				assert.NotContains(t, out, "GB used")
			} else {
				assert.Empty(t, errOut)
				assert.True(t, strings.HasSuffix(out, line), out)
			}
			// A replica without a limit has no line.
			assert.NotContains(t, out+errOut, "home:")
		})
	}
}

func TestStorageLineGivesWhatMayBeUsed(t *testing.T) {
	var out, errOut bytes.Buffer
	limit := store.LimitsFor([]config.ReplicaConfig{{Name: "r2", Kind: "s3", LimitGB: 9}})["r2"]
	cli.PrintStorage(&out, &errOut, []store.ReplicaUsage{{Name: "r2", Used: 3_200_000_000, Limit: limit}})
	assert.Equal(t, "r2: 3.2 of 8.6 GB used\n", out.String())
	assert.Empty(t, errOut.String())
}
