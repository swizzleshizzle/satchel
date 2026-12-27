package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// longAgo is when everything these tests put down was made, as a package's
// files carry the time they were packed at.
var longAgo = time.Unix(1_600_000_000, 0)

func (h *harness) putOld(p, content string) {
	h.t.Helper()
	h.put(p, content)
	require.NoError(h.t, os.Chtimes(filepath.Join(h.root, p), longAgo, longAgo))
}

// image is a machine that has just started from an image with these files.
func image(t *testing.T, files map[string]string) (*harness, *Client) {
	t.Helper()
	h := newHarness(t)
	h.put("etc/base", "x")
	for p, content := range files {
		h.putOld(p, content)
	}
	return h, h.serve(allowAll)
}

// arrive restores the session s onto a machine like that.
func arrive(t *testing.T, s Settings, files map[string]string) (*harness, *Client) {
	t.Helper()
	h, c := image(t, files)
	s.NewSession = false
	configure(t, c, s)
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	waitState(t, c, "ready")
	return h, c
}

// A rented machine's image is recorded after its launcher has put packages into
// it, which can be the very ones the user installed at home.
func TestWhatWasRestoredIsSavedAgain(t *testing.T) {
	atHome := map[string]string{"etc/conf": "image", "usr/gone": "image"}
	installed := map[string]string{"opt/pkg/a": "a", "opt/pkg/sub/b": "b"}
	for name, atHost := range map[string]map[string]string{
		// The deletion of usr/gone is news to this one.
		"packages there": installed,
		"also the image": {"opt/pkg/a": "a", "opt/pkg/sub/b": "b", "etc/conf": "image", "usr/gone": "image"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSettings(t)
			h, c := image(t, atHome)
			configure(t, c, s)
			for p, content := range installed {
				h.putOld(p, content)
			}
			h.putOld("etc/conf", "mine")
			require.NoError(t, os.Remove(filepath.Join(h.root, "usr/gone")))
			saved(t, h, c)

			for range 2 {
				h, c = arrive(t, s, atHost)
				saved(t, h, c)
				h, c = arrive(t, s, atHome)
				for p, content := range installed {
					assert.Equal(t, content, h.read(p))
				}
				assert.Equal(t, "mine", h.read("etc/conf"))
				assert.NoFileExists(t, filepath.Join(h.root, "usr/gone"))
				saved(t, h, c)
			}
		})
	}
}

// The image at home still has the file, so its removal has to be told.
func TestRemovingWhatWasRestoredIsSaved(t *testing.T) {
	files := map[string]string{"etc/conf": "image", "etc/other": "image"}
	s := newSettings(t)
	h, c := image(t, files)
	configure(t, c, s)
	h.putOld("etc/conf", "mine")
	saved(t, h, c)

	h, _ = arrive(t, s, files)
	require.NoError(t, os.Remove(filepath.Join(h.root, "etc/conf")))
	// The record is what a restarted agent has to go by.
	next := h.restarted()
	c = next.serve(allowAll)
	s.NewSession = false
	configure(t, c, s)
	paths := saved(t, next, c)
	assert.Contains(t, paths, "/etc/conf")
	assert.NotContains(t, paths, "/etc/other", "what the image has unchanged is not saved")

	h, _ = arrive(t, s, files)
	assert.NoFileExists(t, filepath.Join(h.root, "etc/conf"))
}

// Files with the names of a secret's copies are left out, but this is a folder.
func TestAFolderNamedLikeACopyOfASecretStaysDeleted(t *testing.T) {
	files := map[string]string{"work/token.old/keep": "image"}
	s := newSettings(t)
	s.SecretFiles = []string{"/work/token"}
	h, c := image(t, files)
	configure(t, c, s)
	require.NoError(t, os.RemoveAll(filepath.Join(h.root, "work/token.old")))
	saved(t, h, c)

	for range 2 {
		h, c = arrive(t, s, files)
		assert.NoDirExists(t, filepath.Join(h.root, "work/token.old"))
		saved(t, h, c)
	}
}

// A rented machine's launcher can remove what the image has before the record is
// made. The image at home still has it.
func TestRemovingWhatOnlyTheRestoreBroughtIsSaved(t *testing.T) {
	files := map[string]string{"etc/conf": "image"}
	s := newSettings(t)
	h, c := image(t, files)
	configure(t, c, s)
	h.putOld("etc/conf", "mine")
	h.putOld("opt/new", "mine")
	saved(t, h, c)

	h, c = arrive(t, s, nil)
	assert.Equal(t, "mine", h.read("etc/conf"))
	require.NoError(t, os.Remove(filepath.Join(h.root, "etc/conf")))
	require.NoError(t, os.RemoveAll(filepath.Join(h.root, "opt")))
	saved(t, h, c)

	// The image never had the second: that its removal is saved does no harm.
	h, c = arrive(t, s, files)
	assert.NoFileExists(t, filepath.Join(h.root, "etc/conf"))
	assert.NoDirExists(t, filepath.Join(h.root, "opt"))
	saved(t, h, c)
}

func TestARestoreNeedsItsRecordOfTheImage(t *testing.T) {
	files := map[string]string{"opt/a": "a"}
	s := newSettings(t)
	h, c := image(t, nil)
	configure(t, c, s)
	h.putOld("opt/a", "a")
	saved(t, h, c)

	h, c = image(t, files)
	s.NewSession = false
	configure(t, c, s)
	good := h.s.basePath
	h.s.basePath = filepath.Join(h.root, "etc/base/index") // below a file
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, "record")
	assertClosed(t, c)

	// As after a kill: the next agent wants the restore again.
	h.s.basePath = good
	next := h.restarted()
	c = next.serve(allowAll)
	configure(t, c, s)
	assertClosed(t, c)
	require.NoError(t, c.Restore(t.Context(), newest(t, next)))
	waitState(t, c, "ready")
	assert.Contains(t, saved(t, next, c), "/opt/a")
}
