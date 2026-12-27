package config_test

import (
	"errors"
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
// turn an empty list into an absent one, or put a default back over it. A nil
// list is absent from the file, so that one does load as its default.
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
			want := c
			if name == "zero" {
				// A nil list is not written, so it loads as the default.
				d := config.Default()
				want.ForwardPorts, want.AllowedLogins, want.SecretFiles = d.ForwardPorts, d.AllowedLogins, d.SecretFiles
			}
			require.Equal(t, want, got)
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

func load(t *testing.T, doc string) (config.Config, error) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.toml"), []byte(doc), 0o600))
	return config.Load(dir)
}

func TestLoadFillsDefaults(t *testing.T) {
	got, err := load(t, "")
	require.NoError(t, err)
	require.Equal(t, config.Default(), got)

	// Set keys replace their default, including longer and shorter lists; the
	// rest of the same table keeps its own.
	got, err = load(t, `
forward_ports = [1]
secret_files = ["/a", "/b"]
memory_gb = 0

[vast]
api_key = "k"

[tailscale]
oauth_client_id = "id"
`)
	require.NoError(t, err)
	want := config.Default()
	want.ForwardPorts = []int{1}
	want.SecretFiles = []string{"/a", "/b"}
	want.MemoryGB = 0
	want.Vast.APIKey = "k"
	want.Tailscale.OAuthClientID = "id"
	require.Equal(t, want, got)

	got, err = load(t, "forward_ports = []\nsecret_files = []\n")
	require.NoError(t, err)
	require.Equal(t, []int{}, got.ForwardPorts)
	require.Equal(t, []string{}, got.SecretFiles)
}

func TestLoadRejectsUnknownKey(t *testing.T) {
	cases := map[string]struct{ doc, key, line string }{
		"top level": {
			doc: "base_image = \"SECRET-before\"\nmemroy_gb = \"SECRET-on\"\ndocker_bin = \"SECRET-after\"\n",
			key: "memroy_gb", line: "line 2",
		},
		"in replicas": {
			doc: "[[replicas]]\nname = \"r2\"\naccess_key = \"SECRET-before\"\nlimitgb = \"SECRET-on\"\nsecret_key = \"SECRET-after\"\n",
			key: "replicas.limitgb", line: "line 4",
		},
		"in vast": {
			doc: "[vast]\napi_key = \"SECRET-before\"\napikey = \"SECRET-on\"\n",
			key: "vast.apikey", line: "line 3",
		},
		"table": {
			doc: "[tailscal]\noauth_client_secret = \"SECRET-after\"\n",
			key: "tailscal", line: "line 1",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, tc.doc)
			require.ErrorContains(t, err, tc.key)
			require.ErrorContains(t, err, tc.line)
			requireNoSecret(t, err)
		})
	}

	// Every mistake is listed, so that they can be fixed in one go.
	_, err := load(t, "one = 1\ntwo = 2\n")
	require.ErrorContains(t, err, "one")
	require.ErrorContains(t, err, "two")
}

// A decode error must not quote the file, which holds keys.
func TestLoadErrorDoesNotEchoSecrets(t *testing.T) {
	cases := map[string]string{
		"syntax":          "[vast]\napi_key = \"SECRET\" trailing\n",
		"unquoted":        "[vast]\napi_key = SECRET\n",
		"unterminated":    "[vast]\napi_key = \"SECRET\n",
		"wrong type":      "memory_gb = \"SECRET\"\n",
		"number too big":  "memory_gb = 98765432109876543210\n",
		"negative number": "chunker_pol = -9876543210\n",
		"duplicate":       "[vast]\napi_key = \"SECRET\"\napi_key = \"SECRET\"\n",
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, doc)
			require.ErrorContains(t, err, "config.toml")
			requireNoSecret(t, err)
		})
	}
}

// requireNoSecret checks the whole error chain, since a caller may unwrap it.
func requireNoSecret(t *testing.T, err error) {
	t.Helper()
	for ; err != nil; err = errors.Unwrap(err) {
		for _, secret := range []string{"SECRET", "987654321"} {
			require.NotContains(t, err.Error(), secret)
		}
	}
}

// The file holds cloud keys, so one that others can get at is refused, and left
// as it is for the user to look at.
func TestLoadRefusesFileOpenToOthers(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, config.Save(dir, config.Default()))
	path := config.Path(dir)
	for _, mode := range []os.FileMode{0o640, 0o620, 0o610, 0o604, 0o602, 0o601, 0o666} {
		// Chmod, unlike WriteFile, is not narrowed by the umask.
		require.NoError(t, os.Chmod(path, mode))
		got, err := config.Load(dir)
		require.ErrorContains(t, err, "chmod 600 "+path, "mode %o", mode)
		require.Zero(t, got)
		fi, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, mode, fi.Mode().Perm(), "Load changed the mode")
	}
	for _, mode := range []os.FileMode{0o600, 0o400, 0o700} {
		require.NoError(t, os.Chmod(path, mode))
		_, err := config.Load(dir)
		require.NoError(t, err, "mode %o", mode)
	}
}

func TestPathIsWhereSaveWrites(t *testing.T) {
	dir := t.TempDir()
	require.Equal(t, filepath.Join(dir, "config.toml"), config.Path(dir))
	require.NoError(t, config.Save(dir, config.Default()))
	require.FileExists(t, config.Path(dir))
}

func TestDir(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SATCHEL_HOME", "")
	require.Equal(t, filepath.Join(home, ".satchel"), config.Dir())
	t.Setenv("SATCHEL_HOME", "/elsewhere")
	require.Equal(t, "/elsewhere", config.Dir())
}

// What an agent would refuse must not wait until a move to show.
func TestLoadChecksSecretFiles(t *testing.T) {
	many := make([]string, 17)
	for i := range many {
		many[i] = "/work/secret" + string(rune('a'+i))
	}
	for name, files := range map[string][]string{
		"too many": many, "relative": {"/a", "work/.env"}, "home": {"~/.netrc"}, "empty": {""}, "the root": {"/"},
		"a folder's slash": {"/work/keys/"}, "not clean": {"/work/../x"}, "in memory": {"/dev/shm/satchel/x"},
	} {
		c := config.Default()
		c.SecretFiles = files
		dir := t.TempDir()
		require.NoError(t, config.Save(dir, c))
		_, err := config.Load(dir)
		require.ErrorContains(t, err, "secret_files", name)
		if name == "relative" {
			require.ErrorContains(t, err, "entry 2")
		}
	}
	c := config.Default()
	c.SecretFiles = many[:16]
	dir := t.TempDir()
	require.NoError(t, config.Save(dir, c))
	_, err := config.Load(dir)
	require.NoError(t, err)
}

// The key for Vast goes with every request, and can rent machines.
func TestLoadWantsHTTPSForVast(t *testing.T) {
	for url, fine := range map[string]bool{
		"https://console.vast.ai": true, "HTTPS://vast.example.com:8443/api": true, "": true,
		"http://127.0.0.1:4010": true, "http://localhost:4010": true, "http://[::1]:4010/": true,
		"http://console.vast.ai": false, "http://192.0.2.7:4010": false, "http://[2001:db8::1]": false,
		"http://127.0.0.1.example.com": false, "http://127.0.0.1@vast.example.com": false, "http://localhost.example.com": false,
		"console.vast.ai": false, "ftp://127.0.0.1": false, "https://": false, "https:console.vast.ai": false,
		"http://0.0.0.0:1": false, "://pasted-KEY": false,
	} {
		dir := t.TempDir()
		c := config.Default()
		c.Vast.BaseURL = url
		require.NoError(t, config.Save(dir, c))
		_, err := config.Load(dir)
		if fine {
			require.NoError(t, err, url)
			continue
		}
		require.ErrorContains(t, err, "base_url", url)
		require.ErrorContains(t, err, "https://", url)
		require.NotContains(t, err.Error(), "KEY")
	}
}

func TestAddress(t *testing.T) {
	for endpoint, want := range map[string]struct {
		address           string
		secure, unguarded bool
	}{
		"account.example.com":           {"account.example.com", true, false},
		"https://account.example.com/":  {"account.example.com", true, false},
		"HTTPS://account.example.com/":  {"account.example.com", true, false},
		"HTTP://account.example.com":    {"account.example.com", false, true},
		"http://account.example.com:90": {"account.example.com:90", false, true},
		"http://192.0.2.7/":             {"192.0.2.7", false, true},
		"http://127.0.0.1.example.com":  {"127.0.0.1.example.com", false, true},
		"http://127.0.0.1:9000":         {"127.0.0.1:9000", false, false},
		"http://127.8.8.8":              {"127.8.8.8", false, false},
		"http://LocalHost:9000/":        {"LocalHost:9000", false, false},
		"http://[::1]:9000":             {"[::1]:9000", false, false},
	} {
		r := config.ReplicaConfig{Kind: "s3", Endpoint: endpoint}
		address, secure := r.Address()
		require.Equal(t, want.address, address, endpoint)
		require.Equal(t, want.secure, secure, endpoint)
		require.Equal(t, want.unguarded, r.Unprotected(), endpoint)
		r.Kind = "azure-blob"
		require.Equal(t, want.unguarded, r.Unprotected(), endpoint)
		require.True(t, r.Remote())
		r.Kind = "local"
		require.False(t, r.Remote())
		require.False(t, r.Unprotected(), "a folder has no endpoint")
	}
}
