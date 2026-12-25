package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"satchel/internal/config"
)

func TestSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	c := config.Default()
	c.Replicas = []config.ReplicaConfig{{Name: "r2", Kind: "s3", Bucket: "b"}}
	require.NoError(t, config.Save(dir, c))
	got, err := config.Load(dir)
	require.NoError(t, err)
	require.Equal(t, c, got)
	fi, _ := os.Stat(filepath.Join(dir, "config.toml"))
	require.Equal(t, os.FileMode(0600), fi.Mode().Perm())
}

func TestDefaults(t *testing.T) {
	c := config.Default()
	require.Equal(t, "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime", c.BaseImage)
	require.Equal(t, []int{8888, 6006}, c.ForwardPorts)
	require.Equal(t, 8, c.MemoryGB)
	require.Equal(t, 2, c.ShmGB)
	require.Empty(t, c.AllowedLogins)
	require.Contains(t, c.SecretFiles, "/root/.claude/.credentials.json")
	require.Equal(t, "/usr/bin/docker", c.DockerBin)
	require.Equal(t, "unix:///var/run/docker.sock", c.DockerHost)
	require.Equal(t, 100, c.DiskGB)
	require.Equal(t, "https://console.vast.ai", c.Vast.BaseURL)
	require.Equal(t, "-", c.Tailscale.Tailnet)
	require.Empty(t, c.Replicas)
}

// Later code compares and re-saves loaded configs, so a save and load must not
// turn an empty list into an absent one, or bring a default back.
func TestSaveLoadKeepsEmptyAndNilSlices(t *testing.T) {
	cases := map[string]config.Config{
		"zero":    {},
		"default": config.Default(),
		"empty": {
			Replicas:      []config.ReplicaConfig{},
			ForwardPorts:  []int{},
			AllowedLogins: []string{},
			SecretFiles:   []string{},
		},
		"filled": {
			Replicas: []config.ReplicaConfig{
				{Name: "local", Kind: "local", Path: "/data/replica", LimitGB: 2.5},
				{Name: "r2", Kind: "s3", Endpoint: "https://s3.example.com", Bucket: "b",
					AccessKey: "ak", SecretKey: "sk", Region: "auto"},
			},
			Vast:          config.VastConfig{APIKey: "k", BaseURL: "https://vast.example.com"},
			Tailscale:     config.TailscaleConfig{OAuthClientID: "id", OAuthClientSecret: "s", Tailnet: "example.com"},
			ForwardPorts:  []int{1},
			AllowedLogins: []string{"you@example.com"},
			SecretFiles:   []string{"/a"},
			ChunkerPol:    0x3DA3358B4DC173,
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, config.Save(dir, c))
			got, err := config.Load(dir)
			require.NoError(t, err)
			require.Equal(t, c, got)
		})
	}
}

func TestSaveTightensExistingFileMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0o644))
	require.NoError(t, config.Save(dir, config.Default()))
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "no temp file left behind")
}

func TestLoadMissingFile(t *testing.T) {
	_, err := config.Load(t.TempDir())
	require.ErrorIs(t, err, os.ErrNotExist)
}

// A decode error must not quote the file, which holds keys.
func TestLoadErrorDoesNotEchoSecrets(t *testing.T) {
	dir := t.TempDir()
	bad := "[vast]\napi_key = \"hunter2\" trailing\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.toml"), []byte(bad), 0o600))
	_, err := config.Load(dir)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "hunter2")
}

func TestDir(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SATCHEL_HOME", "")
	require.Equal(t, filepath.Join(home, ".satchel"), config.Dir())
	t.Setenv("SATCHEL_HOME", "/elsewhere")
	require.Equal(t, "/elsewhere", config.Dir())
}
