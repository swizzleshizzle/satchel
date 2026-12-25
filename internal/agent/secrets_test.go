package agent

import (
	"io/fs"
	"os"
	"path/filepath"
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
	require.NoError(t, c.Restore(t.Context()))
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
