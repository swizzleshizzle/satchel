package agent

import (
	"os"
	"path/filepath"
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
