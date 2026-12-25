package move

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"satchel/internal/agent"
)

// The session's secret files are left out of snapshots. A move reads them where
// the session is, keeps a copy here, and hands them to the new agent.

const secretsFile = "files.json"

type secretFiles []agent.SecretFile

func (m *Mover) secretsPath(name string) string {
	return filepath.Join(m.SecretsDir, name, secretsFile)
}

// cachedSecrets returns the kept copies of the files that are still configured.
func (m *Mover) cachedSecrets(name string) (secretFiles, error) {
	data, err := os.ReadFile(m.secretsPath(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	var files secretFiles
	if err == nil {
		// The decoder's own message is left out: it may quote a secret.
		if json.Unmarshal(data, &files) != nil {
			err = errors.New("it is damaged")
		}
	}
	if err != nil {
		return nil, fmt.Errorf("read the kept secret files %s: %w", m.secretsPath(name), err)
	}
	return slices.DeleteFunc(files, func(f agent.SecretFile) bool {
		return !slices.Contains(m.Cfg.SecretFiles, f.Path)
	}), nil
}

// readSecrets reads the secret files out of the container here.
func (m *Mover) readSecrets(ctx context.Context, name string) (secretFiles, error) {
	var files secretFiles
	for _, path := range m.Cfg.SecretFiles {
		data, found, err := m.Runtime.ReadFile(ctx, containerName(name), path)
		if err != nil {
			return nil, err
		}
		if len(data) > agent.MaxSecretSize {
			return nil, fmt.Errorf("secret file %q is larger than %d bytes, so it cannot be moved", path, agent.MaxSecretSize)
		}
		var uid, gid int
		if found {
			if uid, gid, found, err = m.Runtime.Owner(ctx, containerName(name), path); err != nil {
				return nil, err
			}
		}
		if found {
			files = append(files, agent.SecretFile{Path: path, Mode: 0o600, Data: data, UID: uid, GID: gid})
		}
	}
	return files, nil
}

// keepSecrets reads the secret files out of the container here and keeps them in
// place of the copies from before. One that has been deleted here is dropped.
func (m *Mover) keepSecrets(ctx context.Context, name string) (secretFiles, error) {
	kept, err := m.cachedSecrets(name)
	if err != nil {
		return nil, err
	}
	files, err := m.readSecrets(ctx, name)
	if err != nil {
		return nil, err
	}
	for _, f := range kept {
		if files.find(f.Path) == nil {
			m.say("%s is not in the session any more, so it does not move, and the copy kept here is dropped.", f.Path)
		}
	}
	if err := writeSecrets(m.secretsPath(name), files); err != nil {
		return nil, fmt.Errorf("keep the secret files: %w", err)
	}
	return files, nil
}

// find returns the file at path, or nil.
func (s secretFiles) find(path string) *agent.SecretFile {
	for i := range s {
		if s[i].Path == path {
			return &s[i]
		}
	}
	return nil
}

// fetchSecrets has the rented machine hand over its secret files, which end with
// it, and keeps them here. A listed file that it does not have stays as it was
// kept, which is said if last is set. Only what is listed here is taken, whatever
// the machine sends.
func (m *Mover) fetchSecrets(ctx context.Context, name string, a AgentAPI, last bool) (secretFiles, error) {
	kept, err := m.cachedSecrets(name)
	if err != nil {
		return nil, err
	}
	var there secretFiles
	err = m.retry(ctx, func() error {
		there, err = a.FetchSecrets(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	var files secretFiles
	for _, path := range m.Cfg.SecretFiles {
		had, f := kept.find(path), there.find(path)
		switch {
		case f != nil:
			got := *f
			got.Mode = 0o600
			// It came from the copy here, so it is still whose that was.
			if got.UID == agent.NoOwner {
				got.UID, got.GID = 0, 0
				if had != nil {
					got.UID, got.GID = had.UID, had.GID
				}
			}
			files = append(files, got)
		case had != nil:
			files = append(files, *had)
			if last {
				m.say("%s is not on the rented machine any more; the copy kept here comes back.", path)
			}
		case last:
			m.say("%s is neither on the rented machine nor kept here: log in again in the session if it needs it.", path)
		}
	}
	if err := writeSecrets(m.secretsPath(name), files); err != nil {
		return nil, fmt.Errorf("keep the secret files: %w", err)
	}
	return files, nil
}

// writeSecrets replaces the file at path in one step, readable by its owner only.
func writeSecrets(path string, files secretFiles) (err error) {
	data, err := json.Marshal(files)
	if err != nil {
		return err
	}
	return writeAtomic(path, data)
}

// writeAtomic replaces the file at path in one step, readable by its owner only.
func writeAtomic(path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// CreateTemp makes it 0600.
	f, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(f.Name()))
		}
	}()
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func (m *Mover) pushSecrets(ctx context.Context, a AgentAPI, files secretFiles) error {
	if len(files) == 0 {
		return nil
	}
	return m.retry(ctx, func() error { return a.PushSecrets(ctx, files) })
}
