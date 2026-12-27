// Package config reads and writes satchel's config file, which holds the
// user's storage, Vast and Tailscale keys.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

const fileName = "config.toml"

// Config is the content of config.toml. The lists use omitzero so that a nil
// list is not written and loads as its default, while an empty one stays empty;
// without it a nil list is written as [] and loads as empty.
type Config struct {
	Replicas      []ReplicaConfig `toml:"replicas,omitzero"`
	Vast          VastConfig      `toml:"vast"`
	Tailscale     TailscaleConfig `toml:"tailscale"`
	BaseImage     string          `toml:"base_image"`
	DockerBin     string          `toml:"docker_bin"`
	DockerHost    string          `toml:"docker_host"`
	DiskGB        int             `toml:"disk_gb"`
	MemoryGB      int             `toml:"memory_gb"`
	ShmGB         int             `toml:"shm_gb"`
	ForwardPorts  []int           `toml:"forward_ports,omitzero"`
	AllowedLogins []string        `toml:"allowed_logins,omitzero"`
	SecretFiles   []string        `toml:"secret_files,omitzero"`
	ChunkerPol    uint64          `toml:"chunker_pol"`
}

// ReplicaConfig describes one place where session data is stored.
type ReplicaConfig struct {
	Name      string `toml:"name"`
	Kind      string `toml:"kind"` // "s3", "azure-blob" or "local"
	Endpoint  string `toml:"endpoint"`
	Bucket    string `toml:"bucket"`
	AccessKey string `toml:"access_key"`
	SecretKey string `toml:"secret_key"`
	Region    string `toml:"region"`
	Path      string `toml:"path"`
	// Account, Container and AccountKey are for azure-blob.
	Account    string `toml:"account,omitempty"`
	Container  string `toml:"container,omitempty"`
	AccountKey string `toml:"account_key,omitempty"`
	// Token is what an agent gets in place of SecretKey or AccountKey, if the
	// service has something to give: see backend.Lend. It is never in the file.
	Token string `toml:"-"`
	// LimitGB caps the replica's size. For s3 and azure-blob, 0 means 9, never "unlimited";
	// for local, 0 means no limit.
	LimitGB float64 `toml:"limit_gb"`
}

// Remote reports a replica that machines other than this one can reach.
func (r ReplicaConfig) Remote() bool { return r.Kind == "s3" || r.Kind == "azure-blob" }

// Secrets is all of r that must not be shown.
func (r ReplicaConfig) Secrets() []string {
	// Token can be several.
	return append([]string{r.AccessKey, r.SecretKey, r.AccountKey}, strings.Fields(r.Token)...)
}

// Address returns the host, with the port if any, of a remote replica's endpoint,
// and whether it is reached over https, which it is unless it says http://.
func (r ReplicaConfig) Address() (address string, secure bool) {
	address, secure = r.Endpoint, true
	if scheme, rest, found := strings.Cut(address, "://"); found {
		switch strings.ToLower(scheme) {
		case "http":
			address, secure = rest, false
		case "https":
			address = rest
		}
	}
	return strings.TrimSuffix(address, "/"), secure
}

// Unprotected reports a remote replica that is reached over a network without
// encryption.
func (r ReplicaConfig) Unprotected() bool {
	address, secure := r.Address()
	if !r.Remote() || secure {
		return false
	}
	u, err := url.Parse("http://" + address)
	return err != nil || !isLocal(u)
}

// isLocal reports a URL that names this machine itself. No name but localhost is
// looked up or trusted.
func isLocal(u *url.URL) bool {
	host := u.Hostname()
	ip, err := netip.ParseAddr(host)
	return strings.EqualFold(host, "localhost") || err == nil && ip.IsLoopback()
}

// VastConfig holds Vast.ai access.
type VastConfig struct {
	APIKey  string `toml:"api_key"`
	BaseURL string `toml:"base_url"`
}

// TailscaleConfig holds the OAuth client used to join machines to the tailnet.
type TailscaleConfig struct {
	OAuthClientID     string `toml:"oauth_client_id"`
	OAuthClientSecret string `toml:"oauth_client_secret"`
	Tailnet           string `toml:"tailnet"` // "-" is the client's own tailnet
}

// Default returns the settings a new installation starts with. It has no
// replicas and no allowed logins: those are specific to the user.
func Default() Config {
	return Config{
		Vast:          VastConfig{BaseURL: "https://console.vast.ai"},
		Tailscale:     TailscaleConfig{Tailnet: "-"},
		BaseImage:     "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime",
		DockerBin:     "/usr/bin/docker",
		DockerHost:    "unix:///var/run/docker.sock",
		DiskGB:        100,
		MemoryGB:      8,
		ShmGB:         2,
		ForwardPorts:  []int{8888, 6006},
		AllowedLogins: []string{},
		SecretFiles:   []string{"/root/.claude/.credentials.json"},
	}
}

// Dir is the folder for config and secrets: $SATCHEL_HOME, else ~/.satchel.
// It is empty if neither can be determined, which Load and Save reject rather
// than fall back to the current directory.
func Dir() string {
	if d := os.Getenv("SATCHEL_HOME"); d != "" {
		return d
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".satchel")
}

// ErrNoDir reports that Dir could not name a folder.
var ErrNoDir = errors.New("no config folder: set SATCHEL_HOME or HOME")

// Path is where the config file of dir lives.
func Path(dir string) string { return filepath.Join(dir, fileName) }

// Load reads dir/config.toml over Default(): a missing key keeps its default and
// an empty list stays empty. The user edits the file by hand, so an unknown key
// is an error; a mistyped limit_gb must not go unnoticed. The file holds keys,
// so one that other users can read or write is refused, and errors never show a
// value from it.
func Load(dir string) (Config, error) {
	if dir == "" {
		return Config{}, ErrNoDir
	}
	path := Path(dir)
	data, err := readPrivate(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	c := Default()
	dec := toml.NewDecoder(bytes.NewReader(data)).DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("parse %s: %w", path, redact(err))
	}
	if err := c.checkSecretFiles(); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	if err := c.Vast.check(); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// check refuses an address that would send the key over a network unencrypted.
// Without an address nothing can be sent. The value is not shown.
func (v VastConfig) check() error {
	if v.BaseURL == "" {
		return nil
	}
	u, err := url.Parse(v.BaseURL)
	if err != nil || u.Host == "" || u.Scheme != "https" && (u.Scheme != "http" || !isLocal(u)) {
		return errors.New("base_url under [vast] must start with https://, as your key for Vast is sent there " +
			"(http:// is allowed only to this machine itself)")
	}
	return nil
}

// MaxSecretFiles is how many secret files a session may have.
const MaxSecretFiles = 16

// secretsShm is where a rented machine keeps secret files, in memory.
const secretsShm = "/dev/shm/satchel"

// CheckSecretPath refuses a path that no secret file can have. An entry that
// names nothing would leave the user's secret unprotected.
func CheckSecretPath(p string) error {
	if !strings.HasPrefix(p, "/") || filepath.Clean(p) != p || p == "/" || strings.ContainsRune(p, 0) {
		return errors.New("not a clean absolute path below the root")
	}
	return nil
}

// checkSecretFiles finds here, and not in the middle of a move, what an agent
// would refuse. It says which entry is wrong but does not show it.
func (c Config) checkSecretFiles() error {
	if n := len(c.SecretFiles); n > MaxSecretFiles {
		return fmt.Errorf("secret_files has %d entries: at most %d are allowed", n, MaxSecretFiles)
	}
	for i, p := range c.SecretFiles {
		err := CheckSecretPath(p)
		if err == nil && (p == secretsShm || strings.HasPrefix(p, secretsShm+"/")) {
			err = errors.New("that is where satchel keeps secrets")
		}
		if err != nil {
			return fmt.Errorf("secret_files, entry %d: %w", i+1, err)
		}
	}
	return nil
}

// readPrivate reads path unless other users can read or write it. It leaves the
// mode alone: the user should learn that the keys may have been seen.
func readPrivate(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// Checked on the open file, so it cannot be swapped between check and read.
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s is open to other users: run chmod 600 %s", path, path)
	}
	return io.ReadAll(f)
}

// redact replaces a decode error with one built only from key names and
// positions. The library's messages and long forms can quote values, so the
// original is deliberately not wrapped.
func redact(err error) error {
	var unknown *toml.StrictMissingError
	if errors.As(err, &unknown) {
		msgs := make([]string, len(unknown.Errors))
		for i, e := range unknown.Errors {
			line, _ := e.Position()
			msgs[i] = fmt.Sprintf("unknown key %q at line %d", strings.Join(e.Key(), "."), line)
		}
		return errors.New(strings.Join(msgs, "; "))
	}
	var bad *toml.DecodeError
	if errors.As(err, &bad) {
		line, column := bad.Position()
		msg := fmt.Sprintf("invalid TOML or wrong type of value at line %d, column %d", line, column)
		if key := bad.Key(); len(key) > 0 {
			msg += fmt.Sprintf(" (key %q)", strings.Join(key, "."))
		}
		return errors.New(msg)
	}
	return errors.New("a value has the wrong type or is out of range")
}

// Save writes c to dir/config.toml with mode 0600, replacing any previous file
// in one step so that a crash cannot leave the keys half written.
func Save(dir string, c Config) (err error) {
	if dir == "" {
		return ErrNoDir
	}
	data, err := toml.Marshal(c)
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config folder: %w", err)
	}
	// CreateTemp makes the file 0600, whatever mode the old config had.
	f, err := os.CreateTemp(dir, fileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	defer func() {
		if err == nil {
			return
		}
		if rmErr := os.Remove(f.Name()); rmErr != nil {
			err = errors.Join(err, fmt.Errorf("remove temporary config: %w", rmErr))
		}
	}()
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	if err := os.Rename(f.Name(), Path(dir)); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	return nil
}
