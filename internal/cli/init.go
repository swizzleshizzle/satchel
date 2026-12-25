package cli

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/restic/chunker"
	"github.com/spf13/cobra"

	"satchel/internal/config"
)

const (
	rootKeyName = "root.key"
	rootKeySize = 32
)

func newInitCmd() *cobra.Command {
	var logins []string
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the config, the root key and a local replica",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			dir, err := initDir(logins)
			if err != nil {
				return fmt.Errorf("init: %w", err)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Initialised %s\n", dir)
			return nil
		},
	}
	cmd.Flags().StringArrayVar(&logins, "login", nil, "Tailscale login allowed to connect (repeatable)")
	if err := cmd.MarkFlagRequired("login"); err != nil {
		panic(err) // only possible if the flag above is renamed
	}
	return cmd
}

// saveConfig is a variable so that a test can make the last step of init fail.
var saveConfig = config.Save

// initDir sets up satchel's folder and returns its path. It refuses to touch an
// existing installation, and on failure removes only what it created.
func initDir(logins []string) (dir string, err error) {
	trimmed := make([]string, len(logins))
	for i, l := range logins {
		if trimmed[i] = strings.TrimSpace(l); trimmed[i] == "" {
			return "", errors.New("--login must not be empty")
		}
	}
	dir = config.Dir()
	if dir == "" {
		return "", config.ErrNoDir
	}
	// The replica path is stored, so it must not depend on the working directory.
	if dir, err = filepath.Abs(dir); err != nil {
		return "", fmt.Errorf("resolve config folder: %w", err)
	}

	if err := checkNotInitialised(dir); err != nil {
		return "", err
	}

	pol, err := chunker.RandomPolynomial()
	if err != nil {
		return "", fmt.Errorf("choose chunker polynomial: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create config folder: %w", err)
	}

	var created []string
	defer func() {
		if err == nil {
			return
		}
		for _, path := range slices.Backward(created) {
			if rmErr := os.Remove(path); rmErr != nil {
				err = errors.Join(err, fmt.Errorf("clean up: %w", rmErr))
			}
		}
	}()

	keyPath := filepath.Join(dir, rootKeyName)
	if err := writeRootKey(keyPath); err != nil {
		return "", err
	}
	created = append(created, keyPath)

	replica := filepath.Join(dir, "replica")
	made, err := ensurePrivateDir(replica)
	if made {
		created = append(created, replica)
	}
	if err != nil {
		return "", fmt.Errorf("create local replica: %w", err)
	}

	c := config.Default()
	c.Replicas = []config.ReplicaConfig{{Name: "local", Kind: "local", Path: replica}}
	c.AllowedLogins = trimmed
	c.ChunkerPol = uint64(pol)
	// Last, because Save is all or nothing and so needs no clean-up of its own.
	if err := saveConfig(dir, c); err != nil {
		return "", err
	}
	return dir, nil
}

// checkNotInitialised reports an error if dir holds a root key or a config.
// config.toml comes to hold the user's keys, so it is as precious as root.key.
func checkNotInitialised(dir string) error {
	exists := func(path string) (bool, error) {
		switch _, err := os.Lstat(path); {
		case err == nil:
			return true, nil
		case errors.Is(err, fs.ErrNotExist):
			return false, nil
		default:
			return false, fmt.Errorf("check for existing files: %w", err)
		}
	}
	keyPath, configPath := filepath.Join(dir, rootKeyName), config.Path(dir)
	hasKey, err := exists(keyPath)
	if err != nil {
		return err
	}
	hasConfig, err := exists(configPath)
	if err != nil {
		return err
	}
	switch {
	case hasKey && !hasConfig:
		return fmt.Errorf("%s already exists but %s does not, so it may be left over from an interrupted init. "+
			"The key may still protect stored data: if you are unsure, move it away rather than delete it",
			keyPath, configPath)
	case hasKey:
		return fmt.Errorf("%s already exists, not overwriting it", keyPath)
	case hasConfig:
		return fmt.Errorf("%s already exists, not overwriting it", configPath)
	}
	return nil
}

// writeRootKey creates path holding a new random key. It never replaces a file,
// and leaves none behind if it fails.
func writeRootKey(path string) (err error) {
	key := make([]byte, rootKeySize)
	if _, err := rand.Read(key); err != nil {
		return fmt.Errorf("generate root key: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create root key: %w", err)
	}
	_, err = f.Write(key)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write root key: %w", errors.Join(err, os.Remove(path)))
	}
	return nil
}

// ensurePrivateDir makes path a folder with mode 0700, and reports whether it
// had to create it.
func ensurePrivateDir(path string) (made bool, err error) {
	err = os.Mkdir(path, 0o700)
	switch {
	case err == nil:
		made = true
	case !errors.Is(err, fs.ErrExist):
		return false, err
	}
	fi, err := os.Stat(path)
	if err != nil {
		return made, err
	}
	if !fi.IsDir() {
		return made, fmt.Errorf("%s is not a folder", path)
	}
	return made, os.Chmod(path, 0o700)
}
