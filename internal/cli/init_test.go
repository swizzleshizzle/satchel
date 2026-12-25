package cli_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/require"

	"satchel/internal/cli"
	"satchel/internal/config"
)

// run executes the CLI against home, never the real ~/.satchel.
func run(t *testing.T, home string, args ...string) (string, error) {
	t.Helper()
	t.Setenv("SATCHEL_HOME", home)
	var out bytes.Buffer
	cmd := cli.NewRootCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func requireMode(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, mode, fi.Mode().Perm(), path)
}

func TestInitRequiresLogin(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")
	for _, args := range [][]string{{"init"}, {"init", "--login", ""}} {
		_, err := run(t, home, args...)
		require.ErrorContains(t, err, "login", "%q", args)
		require.NoDirExists(t, home)
	}
}

func TestInitCreatesConfigKeyAndReplica(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")
	out, err := run(t, home, "init", "--login", "you@example.com", "--login", "other@example.com")
	require.NoError(t, err)

	replica := filepath.Join(home, "replica")
	requireMode(t, home, 0o700)
	requireMode(t, filepath.Join(home, "config.toml"), 0o600)
	requireMode(t, filepath.Join(home, "root.key"), 0o600)
	requireMode(t, replica, 0o700)

	key, err := os.ReadFile(filepath.Join(home, "root.key"))
	require.NoError(t, err)
	require.Len(t, key, 32)
	require.NotContains(t, out, string(key))
	require.NotContains(t, out, hex.EncodeToString(key))
	require.NotContains(t, out, base64.StdEncoding.EncodeToString(key))

	c, err := config.Load(home)
	require.NoError(t, err)
	require.Equal(t, []string{"you@example.com", "other@example.com"}, c.AllowedLogins)
	require.Equal(t, []config.ReplicaConfig{{Name: "local", Kind: "local", Path: replica}}, c.Replicas)
	require.True(t, chunker.Pol(c.ChunkerPol).Irreducible())
}

func TestInitMakesDistinctKeys(t *testing.T) {
	var keys [2][]byte
	for i := range keys {
		home := t.TempDir()
		_, err := run(t, home, "init", "--login", "you@example.com")
		require.NoError(t, err)
		keys[i], err = os.ReadFile(filepath.Join(home, "root.key"))
		require.NoError(t, err)
	}
	require.NotEqual(t, keys[0], keys[1])
}

// A relative SATCHEL_HOME must not leave a replica path that depends on the
// directory a later command happens to run in.
func TestInitStoresAbsoluteReplicaPath(t *testing.T) {
	work := t.TempDir()
	t.Chdir(work)
	_, err := run(t, "rel", "init", "--login", "you@example.com")
	require.NoError(t, err)
	c, err := config.Load(filepath.Join(work, "rel"))
	require.NoError(t, err)
	require.True(t, filepath.IsAbs(c.Replicas[0].Path), c.Replicas[0].Path)
}

func TestInitTwiceLeavesFilesUnchanged(t *testing.T) {
	home := t.TempDir()
	_, err := run(t, home, "init", "--login", "you@example.com")
	require.NoError(t, err)
	read := func() (string, string) {
		key, err := os.ReadFile(filepath.Join(home, "root.key"))
		require.NoError(t, err)
		cfg, err := os.ReadFile(filepath.Join(home, "config.toml"))
		require.NoError(t, err)
		return string(key), string(cfg)
	}
	key, cfg := read()
	_, err = run(t, home, "init", "--login", "other@example.com")
	require.ErrorContains(t, err, "root.key")
	key2, cfg2 := read()
	require.Equal(t, key, key2)
	require.Equal(t, cfg, cfg2)
}

func TestInitRefusesWhenEitherFileExists(t *testing.T) {
	for existing, absent := range map[string]string{"root.key": "config.toml", "config.toml": "root.key"} {
		t.Run(existing, func(t *testing.T) {
			home := t.TempDir()
			path := filepath.Join(home, existing)
			require.NoError(t, os.WriteFile(path, []byte("mine"), 0o600))

			_, err := run(t, home, "init", "--login", "you@example.com")
			require.ErrorContains(t, err, existing)
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "mine", string(got))
			require.NoFileExists(t, filepath.Join(home, absent))
			require.NoDirExists(t, filepath.Join(home, "replica"))
		})
	}
}

// A file where the replica folder belongs makes init fail after the key is written.
func TestInitPartialFailureRemovesOnlyWhatItCreated(t *testing.T) {
	home := t.TempDir()
	blocker := filepath.Join(home, "replica")
	require.NoError(t, os.WriteFile(blocker, []byte("mine"), 0o600))

	_, err := run(t, home, "init", "--login", "you@example.com")
	require.ErrorContains(t, err, "replica")
	require.NoFileExists(t, filepath.Join(home, "root.key"))
	require.NoFileExists(t, filepath.Join(home, "config.toml"))
	require.FileExists(t, blocker)
}

func TestInitKeepsExistingReplicaFolder(t *testing.T) {
	home := t.TempDir()
	kept := filepath.Join(home, "replica", "chunk")
	require.NoError(t, os.MkdirAll(filepath.Dir(kept), 0o755))
	require.NoError(t, os.WriteFile(kept, []byte("data"), 0o600))

	_, err := run(t, home, "init", "--login", "you@example.com")
	require.NoError(t, err)
	require.FileExists(t, kept)
	requireMode(t, filepath.Join(home, "replica"), 0o700)
}
