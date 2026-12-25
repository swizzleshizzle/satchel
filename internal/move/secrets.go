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

// The session's secret files are left out of snapshots. A move reads them here,
// keeps a copy while the session is away, and hands them to the new agent.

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

// keepSecrets reads the secret files out of the container here and keeps them.
// A file the container lacks keeps its old copy: a version that held them in
// memory here too may have brought the session home, and a restart of the
// container since then leaves that copy as the only one.
func (m *Mover) keepSecrets(ctx context.Context, name string) (secretFiles, error) {
	kept, err := m.cachedSecrets(name)
	if err != nil {
		return nil, err
	}
	var files secretFiles
	for _, path := range m.Cfg.SecretFiles {
		data, found, err := m.Runtime.ReadFile(ctx, containerName(name), path)
		if err != nil {
			return nil, err
		}
		var uid, gid int
		if found {
			if uid, gid, found, err = m.Runtime.Owner(ctx, containerName(name), path); err != nil {
				return nil, err
			}
		}
		if found {
			files = append(files, agent.SecretFile{Path: path, Mode: 0o600, Data: data, UID: uid, GID: gid})
		} else if i := slices.IndexFunc(kept, func(f agent.SecretFile) bool { return f.Path == path }); i >= 0 {
			files = append(files, kept[i])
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
