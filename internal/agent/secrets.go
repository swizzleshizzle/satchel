package agent

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"satchel/internal/config"
)

// checkSecretPath refuses a path that a secret file cannot have.
func checkSecretPath(shm, p string) error {
	if err := config.CheckSecretPath(p); err != nil {
		return fmt.Errorf("secret file %q: %w", p, err)
	}
	if p == shm || strings.HasPrefix(p, shm+"/") {
		return fmt.Errorf("secret file %q: that is where secrets are kept", p)
	}
	return nil
}

// validOwner says whether a file can be given to who f says. The highest ID means
// "leave as it is" to chown.
func validOwner(f SecretFile) bool {
	return f.UID >= 0 && f.GID >= 0 && uint64(f.UID) < 1<<32-1 && uint64(f.GID) < 1<<32-1
}

// checkSecrets refuses the whole request if any of its files cannot be written.
func checkSecrets(root, shm string, configured []string, files []SecretFile) error {
	if len(files) > maxSecretFiles {
		return fmt.Errorf("%d secret files: at most %d are allowed", len(files), maxSecretFiles)
	}
	for _, f := range files {
		p := f.Path
		if err := checkSecretPath(shm, p); err != nil {
			return err
		}
		switch {
		// It would be in the next snapshot.
		case !slices.Contains(configured, p):
			return fmt.Errorf("secret file %q: the settings do not list it", p)
		case len(f.Data) > maxSecretSize:
			return fmt.Errorf("secret file %q: larger than %d bytes", p, maxSecretSize)
		case !validOwner(f):
			return fmt.Errorf("secret file %q: invalid owner %d:%d", p, f.UID, f.GID)
		}
		if info, err := os.Lstat(filepath.Join(root, p)); err == nil && info.IsDir() {
			return fmt.Errorf("secret file %q: is a folder", p)
		}
	}
	return nil
}

// secretsInMemory says where the copy that holder names keeps its secrets: on a
// rented machine never on its disk, and on the user's own on nothing else, so
// that they outlast a restart. An agent that was not told which it is does
// neither.
func secretsInMemory(holder string) (bool, error) {
	switch {
	case holder == "local":
		return false, nil
	case strings.HasPrefix(holder, "vast:"):
		return true, nil
	}
	return false, fmt.Errorf("the settings do not say whether this machine is rented (holder %q), "+
		"so it is not known where secret files may be kept", holder)
}

// storeSecrets puts each file at its path below root, as an ordinary file that
// belongs to who it did. Only the settings keep it out of a snapshot.
func storeSecrets(root string, files []SecretFile) error {
	for _, f := range files {
		// Folders on the way may be links: it is the user's own file system. A
		// link at the path itself, as an older restore may have left, is
		// replaced and not followed.
		path := filepath.Join(root, f.Path)
		err := os.MkdirAll(filepath.Dir(path), 0o700)
		if err == nil {
			err = writeOwned(path, f.Data, 0o600, f.UID, f.GID)
		}
		if err != nil {
			return fmt.Errorf("secret file %q: %w", f.Path, err)
		}
	}
	return nil
}

// writeSecrets keeps each file's content in shm, which is in memory, and puts a
// link to it at the file's path below root. A snapshot then holds only the link.
func writeSecrets(root, shm string, files []SecretFile) error {
	if err := os.MkdirAll(shm, 0o700); err != nil {
		return fmt.Errorf("create the secrets folder: %w", err)
	}
	// It may have been there already, or the umask may have had its say.
	if err := os.Chmod(shm, 0o700); err != nil {
		return fmt.Errorf("create the secrets folder: %w", err)
	}
	for _, f := range files {
		if err := writeSecret(root, shm, f); err != nil {
			return fmt.Errorf("secret file %q: %w", f.Path, err)
		}
	}
	return nil
}

// keptAt is where in shm the secret file at path p is kept.
func keptAt(shm, p string) string {
	sum := sha256.Sum256([]byte(p))
	return filepath.Join(shm, hex.EncodeToString(sum[:]))
}

// readSecrets reads those of the secret files at paths that exist below root. One
// that cannot be handed over whole fails it all: the caller may be about to end
// the only machine that has it.
func readSecrets(root, shm string, paths []string) ([]SecretFile, error) {
	var files []SecretFile
	for _, p := range paths {
		f, err := readSecret(root, shm, p)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("secret file %q: %w", p, err)
		}
		files = append(files, f)
	}
	return files, nil
}

func readSecret(root, shm, p string) (s SecretFile, err error) {
	// Links are followed: writeSecrets makes one. Without O_NONBLOCK a pipe would
	// be waited for.
	f, err := os.OpenFile(filepath.Join(root, p), os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return SecretFile{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return SecretFile{}, err
	}
	sys, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return SecretFile{}, errors.New("is not a file")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSecretSize+1))
	if err != nil {
		return SecretFile{}, err
	}
	if len(data) > maxSecretSize {
		return SecretFile{}, fmt.Errorf("larger than %d bytes", maxSecretSize)
	}
	s = SecretFile{Path: p, Mode: 0o600, Data: data, UID: int(sys.Uid), GID: int(sys.Gid)}
	if kept, err := os.Stat(keptAt(shm, p)); err == nil && os.SameFile(info, kept) {
		s.UID, s.GID = NoOwner, NoOwner
	}
	return s, nil
}

func writeSecret(root, shm string, f SecretFile) error {
	kept := keptAt(shm, f.Path)
	if err := writeAtomic(kept, f.Data, 0o600); err != nil {
		return err
	}
	// Folders on the way may be links: it is the user's own file system.
	link := filepath.Join(root, f.Path)
	if err := os.MkdirAll(filepath.Dir(link), 0o700); err != nil {
		return err
	}
	// Made beside it and renamed over it, so there is never a moment without.
	tmp := filepath.Join(filepath.Dir(link), ".satchel-secret-"+rand.Text())
	if err := os.Symlink(kept, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, link); err != nil {
		return errors.Join(err, os.Remove(tmp))
	}
	return nil
}

// writeAtomic puts data at path with the given mode, leaving on failure whatever
// was there.
func writeAtomic(path string, data []byte, mode fs.FileMode) error {
	return writeOwned(path, data, mode, -1, -1)
}

// writeOwned is writeAtomic for a file that belongs to uid and gid; -1 leaves
// them as they come.
func writeOwned(path string, data []byte, mode fs.FileMode, uid, gid int) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(f.Name()))
		}
	}()
	_, err = f.Write(data)
	// Only root may give files away.
	if err == nil && os.Geteuid() == 0 {
		err = f.Chown(uid, gid)
	}
	if err == nil {
		// The umask must not decide.
		err = f.Chmod(mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
