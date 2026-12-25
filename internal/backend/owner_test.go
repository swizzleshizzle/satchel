//go:build unix

package backend

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// asRoot makes Local believe it is root, and hands its chowns to fn.
func asRoot(t *testing.T, euid int, fn func(path string, uid, gid int) error) {
	t.Helper()
	wasEuid, wasChown := geteuid, chown
	geteuid, chown = func() int { return euid }, fn
	t.Cleanup(func() { geteuid, chown = wasEuid, wasChown })
}

func TestLocalPutGivesWhatItMakesToTheRootsOwner(t *testing.T) {
	root := t.TempDir()
	info, err := os.Stat(root)
	require.NoError(t, err)
	owner := info.Sys().(*syscall.Stat_t)
	object := filepath.Join(root, "chunks", "ab", "abcd")
	var given []string
	asRoot(t, 0, func(path string, uid, gid int) error {
		assert.Equal(t, [2]int{int(owner.Uid), int(owner.Gid)}, [2]int{uid, gid})
		assert.NoFileExists(t, object, "before it can be seen")
		if strings.HasSuffix(path, tmpSuffix) {
			path = "temporary file"
		}
		given = append(given, path)
		return nil
	})

	require.NoError(t, NewLocal("home", root).Put(context.Background(), "chunks/ab/abcd", []byte("x")))
	assert.Equal(t, []string{filepath.Join(root, "chunks"), filepath.Join(root, "chunks", "ab"), "temporary file"}, given)
}

func TestLocalPutFailsIfItCannotGiveAway(t *testing.T) {
	for what, failOn := range map[string]string{"folder": "ab", "file": tmpSuffix} {
		root := t.TempDir()
		asRoot(t, 0, func(path string, _, _ int) error {
			if strings.HasSuffix(path, failOn) {
				return errors.New("not permitted")
			}
			return nil
		})
		b := NewLocal("home", root)
		assert.ErrorContains(t, b.Put(context.Background(), "chunks/ab/abcd", []byte("x")), "not permitted", what)
		names, err := b.List(context.Background(), "")
		require.NoError(t, err)
		assert.Empty(t, names, what)
		left, err := filepath.Glob(filepath.Join(root, "chunks", "ab", "*"))
		require.NoError(t, err)
		assert.Empty(t, left, what)
		// A folder that stayed would never be given away: it is not made again.
		if what == "folder" {
			assert.NoDirExists(t, filepath.Join(root, "chunks", "ab"))
		}
	}
}

func TestLocalPutLeavesOwnersAloneUnlessRoot(t *testing.T) {
	asRoot(t, 1000, func(string, int, int) error {
		t.Error("chown without being root")
		return nil
	})
	require.NoError(t, NewLocal("home", t.TempDir()).Put(context.Background(), "chunks/ab/abcd", []byte("x")))
}
