package agent

import (
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/snapshot"
)

// ownSecret is a file that only the settings say is a secret.
const ownSecret = "/root/.mytool/token"

// saved takes a snapshot and returns the paths in it.
func saved(t *testing.T, h *harness, c *Client) []string {
	t.Helper()
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")
	conf := h.s.configured()
	_, idx, err := snapshot.Latest(t.Context(), conf.store, conf.Domain, "demo")
	require.NoError(t, err)
	var paths []string
	for _, e := range idx.Entries {
		paths = append(paths, e.Path)
	}
	return paths
}

func TestConfiguredSecretFilesAreNotSaved(t *testing.T) {
	h := newHarness(t)
	h.put("etc/base", "x")
	c := h.serve(allowAll)
	s := newSettings(t)
	s.SecretFiles = []string{ownSecret}
	configure(t, c, s)
	h.put(ownSecret, "hush")
	h.put("work/train.py", "x")
	require.NoError(t, os.Link(filepath.Join(h.root, ownSecret), filepath.Join(h.root, "work/copy")))
	require.NoError(t, os.Symlink(ownSecret, filepath.Join(h.root, "work/link")))

	check := func(paths []string) {
		t.Helper()
		assert.Contains(t, paths, "/work/train.py")
		assert.NotContains(t, paths, ownSecret)
		assert.NotContains(t, paths, "/work/copy")
	}
	check(saved(t, h, c))

	// A restarted agent knows nothing until it is configured again.
	next := h.restarted()
	c = next.serve(allowAll)
	assert.ErrorIs(t, c.Snapshot(t.Context()), ErrNotConfigured)
	s.NewSession = false
	configure(t, c, s)
	check(saved(t, next, c))

	// Nor does a restore take it away.
	require.NoError(t, c.Restore(t.Context(), newest(t, next)))
	waitState(t, c, "ready")
	assert.Equal(t, "hush", h.read(ownSecret))
}

// An entry that protects nothing must not pass for one that does.
func TestConfigureRefusesBadSecretFiles(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	for _, bad := range []string{"", "/", "root/x", "~/.netrc", "/root/../x", "/root/x/", "/root/\x00", h.s.ShmDir + "/x"} {
		s := newSettings(t)
		s.SecretFiles = []string{"/root/good", bad}
		err := c.Configure(t.Context(), s)
		assert.ErrorContains(t, err, "400", bad)
		assert.ErrorContains(t, err, "secret file", bad)
	}
	assert.Nil(t, h.s.configured())
}

// homeSettings is the settings of an agent on the user's own machine.
func homeSettings(t *testing.T) Settings {
	t.Helper()
	s := newSettings(t)
	s.Holder = "local"
	s.SecretFiles = append(s.SecretFiles, ownSecret)
	return s
}

func assertOnDisk(t *testing.T, h *harness, path, content string) {
	t.Helper()
	info, err := os.Lstat(filepath.Join(h.root, path))
	require.NoError(t, err)
	assert.Equal(t, fs.FileMode(0o600), info.Mode(), "a file, for its owner only")
	assert.Equal(t, content, h.read(path))
	left, err := filepath.Glob(filepath.Join(h.root, filepath.Dir(path), "*.tmp-*"))
	require.NoError(t, err)
	assert.Empty(t, left)
	assert.NoDirExists(t, h.s.ShmDir)
}

func TestSecretsAtHomeOutliveARestart(t *testing.T) {
	h := newHarness(t)
	h.put("etc/base", "x")
	c := h.serve(allowAll)
	s := homeSettings(t)
	configure(t, c, s)
	h.put("root/.netrc", "old") // readable by all
	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{
		secretFile(ownSecret, "hush"), secretFile("/root/.netrc", "machine"),
	}))
	assertOnDisk(t, h, ownSecret, "hush")
	assertOnDisk(t, h, "root/.netrc", "machine")
	assert.NotContains(t, saved(t, h, c), ownSecret)

	// What a killed agent leaves half done holds the secret too.
	h.put(ownSecret+".tmp-123", "hush")
	next := h.restarted()
	c = next.serve(allowAll)
	s.NewSession = false
	configure(t, c, s)
	assert.Equal(t, "hush", h.read(ownSecret))
	paths := saved(t, next, c)
	assert.NotContains(t, paths, ownSecret)
	assert.NotContains(t, paths, ownSecret+".tmp-123")
}

func TestSecretsAtHomeReplaceALink(t *testing.T) {
	for name, target := range map[string]func(h *harness) string{
		"to memory":   func(h *harness) string { return filepath.Join(h.s.Root, "../oldshm/kept") },
		"to a file":   func(h *harness) string { return filepath.Join(h.root, "work/other") },
		"to nothing":  func(h *harness) string { return filepath.Join(h.root, "work/gone") },
		"to a folder": func(h *harness) string { return filepath.Join(h.root, "work") },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			c := h.serve(allowAll)
			configure(t, c, homeSettings(t))
			h.put("work/other", "mine")
			h.put("../oldshm/kept", "mine")
			require.NoError(t, os.MkdirAll(filepath.Join(h.root, filepath.Dir(ownSecret)), 0o755))
			require.NoError(t, os.Symlink(target(h), filepath.Join(h.root, ownSecret)))

			require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{secretFile(ownSecret, "hush")}))
			assertOnDisk(t, h, ownSecret, "hush")
			assert.Equal(t, "mine", h.read("work/other"))
			assert.Equal(t, "mine", h.read("../oldshm/kept"))
			assert.NoFileExists(t, filepath.Join(h.root, "work/gone"))
		})
	}
}

func TestSecretsAtHomeKeepTheirOwner(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("only root can give files away")
	}
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, homeSettings(t))
	f := secretFile(ownSecret, "hush")
	f.UID, f.GID = 1234, 2345
	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{f}))
	info, err := os.Lstat(filepath.Join(h.root, ownSecret))
	require.NoError(t, err)
	sys, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok)
	assert.Equal(t, [2]uint32{1234, 2345}, [2]uint32{sys.Uid, sys.Gid})
	assertOnDisk(t, h, ownSecret, "hush")
}

// On disk they would stay on a machine that is not the user's.
func TestSecretsNeedToKnowWhereTheyAre(t *testing.T) {
	for _, holder := range []string{"", "elsewhere", "Local"} {
		h := newHarness(t)
		c := h.serve(allowAll)
		s := homeSettings(t)
		s.Holder = holder
		configure(t, c, s)
		err := c.PushSecrets(t.Context(), []SecretFile{secretFile(ownSecret, "hush")})
		assert.ErrorContains(t, err, "400", holder)
		assert.NoFileExists(t, filepath.Join(h.root, ownSecret))
		assert.NoDirExists(t, h.s.ShmDir)
	}
}

// fetched is what the agent hands over, by path.
func fetched(t *testing.T, c *Client) map[string]SecretFile {
	t.Helper()
	files, err := c.FetchSecrets(t.Context())
	require.NoError(t, err)
	got := map[string]SecretFile{}
	for _, f := range files {
		got[f.Path] = f
	}
	return got
}

func TestSecretsAreHandedOver(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	_, err := c.FetchSecrets(t.Context())
	require.ErrorIs(t, err, ErrNotConfigured)
	s := settings(t) // on a rented machine
	s.SecretFiles = []string{ownSecret, "/root/.netrc", "/work/.env", "/root/gone"}
	configure(t, c, s)
	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{secretFile(ownSecret, "pushed"), secretFile("/root/.netrc", "pushed")}))

	// One is as it came, one has been written again, and one is new.
	require.NoError(t, os.Remove(filepath.Join(h.root, "root/.netrc")))
	h.put("root/.netrc", "changed")
	h.put("work/.env", "new")
	h.put("work/other", "not listed")
	got := fetched(t, c)
	require.Len(t, got, 3)
	assert.Equal(t, SecretFile{Path: ownSecret, Mode: 0o600, Data: []byte("pushed"), UID: NoOwner, GID: NoOwner}, got[ownSecret],
		"in memory it is the agent's, which says nothing of its owner")
	me := SecretFile{Mode: 0o600, UID: os.Geteuid(), GID: os.Getegid()}
	me.Path, me.Data = "/root/.netrc", []byte("changed")
	assert.Equal(t, me, got["/root/.netrc"])
	me.Path, me.Data = "/work/.env", []byte("new")
	assert.Equal(t, me, got["/work/.env"])

	// A restart of the container empties the memory.
	require.NoError(t, os.RemoveAll(h.s.ShmDir))
	assert.NotContains(t, fetched(t, c), ownSecret)
}

func TestSecretsThatCannotBeHandedOverAreNamed(t *testing.T) {
	for name, spoil := range map[string]func(h *harness, full string) error{
		"too large": func(h *harness, full string) error { return os.WriteFile(full, make([]byte, 1<<20+1), 0o600) },
		"a folder":  func(h *harness, full string) error { return os.Mkdir(full, 0o700) },
		"a pipe":    func(h *harness, full string) error { return syscall.Mkfifo(full, 0o600) },
		"a loop":    func(h *harness, full string) error { return os.Symlink(full, full) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			c := h.serve(allowAll)
			s := settings(t)
			s.SecretFiles = []string{"/root/.netrc", ownSecret}
			configure(t, c, s)
			h.put("root/.netrc", "fine")
			full := filepath.Join(h.root, ownSecret)
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o700))
			require.NoError(t, spoil(h, full))
			_, err := c.FetchSecrets(t.Context())
			require.ErrorContains(t, err, ownSecret)
		})
	}
}

func TestTheMostSecretsAreHandedOver(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	s := settings(t)
	s.SecretFiles = nil
	for i := range 16 {
		p := "/root/f" + strconv.Itoa(i)
		s.SecretFiles = append(s.SecretFiles, p)
		h.put(p, strings.Repeat("x", 1<<20))
	}
	configure(t, c, s)
	assert.Len(t, fetched(t, c), 16)
}

// The other end is a machine that is not the user's.
func TestFetchedSecretsAreChecked(t *testing.T) {
	for name, body := range map[string]string{
		"too large": `{"files":[{"path":"/a","data":"` + strings.Repeat("AAAA", 1<<20/3+2) + `"}]}`,
		"too many":  `{"files":[` + strings.Repeat(`{"path":"/a"},`, 16) + `{"path":"/a"}]}`,
		"an owner":  `{"files":[{"path":"/a","uid":-2}]}`,
		"a group":   `{"files":[{"path":"/a","gid":4294967295}]}`,
	} {
		c := answers(t, 0, reply(body))
		_, _ = c.FetchSecrets(t.Context()) // the first dial fails
		_, err := c.FetchSecrets(t.Context())
		assert.ErrorContains(t, err, "secret file", name)
	}
}

// Millions of empty files fit into a reply of the size allowed.
func TestFetchingSecretsStopsAtTheMostThereCanBe(t *testing.T) {
	const n = 1 << 20
	c := answers(t, 0, reply(`{"files":[`+strings.Repeat(`{},`, n)+`{}]}`))
	_, _ = c.FetchSecrets(t.Context()) // the first dial fails
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := c.FetchSecrets(t.Context())
	runtime.ReadMemStats(&after)
	require.ErrorContains(t, err, "more than 16 secret files")
	// The reply itself is 3 MB, and is read into a buffer that grows.
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(32<<20))
}
