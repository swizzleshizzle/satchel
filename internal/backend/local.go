package backend

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// tmpSuffix marks a file that is still being written. Object names may not end
// in it, so a leftover from an interrupted Put is never taken for an object.
const tmpSuffix = ".tmp"

// Local keeps each object as a file under a folder.
type Local struct{ name, root string }

// NewLocal returns a backend over the folder root, which the first Put creates
// if needed.
func NewLocal(name, root string) *Local { return &Local{name: name, root: root} }

// Name is the replica's configured name.
func (l *Local) Name() string { return l.name }

// Put writes data to a temporary file beside its destination and renames it
// into place, so a reader sees the old content or the new, never part of one.
func (l *Local) Put(ctx context.Context, name string, data []byte) error {
	path, err := l.path(ctx, name)
	if err != nil {
		return l.fail("put", name, err)
	}
	if err := writeAtomic(ctx, path, data); err != nil {
		return l.fail("put", name, err)
	}
	return nil
}

func writeAtomic(ctx context.Context, path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// CreateTemp gives every writer its own file, with mode 0600.
	f, err := os.CreateTemp(dir, "put-*"+tmpSuffix)
	if err != nil {
		return err
	}
	defer func() {
		if err == nil {
			return
		}
		if rmErr := os.Remove(f.Name()); rmErr != nil {
			err = errors.Join(err, fmt.Errorf("remove temporary file: %w", rmErr))
		}
	}()
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// Get returns the content of the object, or ErrNotFound.
func (l *Local) Get(ctx context.Context, name string) ([]byte, error) {
	path, err := l.stat(ctx, name)
	if err != nil {
		return nil, l.fail("get", name, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, l.fail("get", name, err)
	}
	return data, nil
}

// Exists reports whether there is an object with this name.
func (l *Local) Exists(ctx context.Context, name string) (bool, error) {
	_, err := l.stat(ctx, name)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, l.fail("look up", name, err)
	}
	return true, nil
}

// stat returns the object's file path, or ErrNotFound if there is no object. A
// folder is not an object, and nothing is found "inside" a file.
func (l *Local) stat(ctx context.Context, name string) (string, error) {
	path, err := l.path(ctx, name)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return "", ErrNotFound
	case err != nil:
		return "", err
	case info.IsDir():
		return "", ErrNotFound
	}
	return path, nil
}

// List returns the names that start with prefix.
func (l *Local) List(ctx context.Context, prefix string) ([]string, error) {
	// The prefix is only compared with names, never opened. These are refused
	// because they can only be a caller's mistake.
	if strings.HasPrefix(prefix, "/") || strings.Contains(prefix, "//") || strings.Contains(prefix, "..") {
		return nil, fmt.Errorf("replica %q: list %q: invalid prefix", l.name, prefix)
	}
	var names []string
	err := l.walk(ctx, func(name string, d fs.DirEntry) error {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("replica %q: list %q: %w", l.name, prefix, err)
	}
	// The walk goes folder by folder, which is not the order of whole names.
	slices.Sort(names)
	return names, nil
}

// Usage is the total size of every object in the folder.
func (l *Local) Usage(ctx context.Context) (int64, error) {
	var total int64
	err := l.walk(ctx, func(_ string, d fs.DirEntry) error {
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("replica %q: measure usage: %w", l.name, err)
	}
	return total, nil
}

// walk calls fn for every object. A folder that does not exist yet holds none.
func (l *Local) walk(ctx context.Context, fn func(name string, d fs.DirEntry) error) error {
	if err := l.ready(ctx); err != nil {
		return err
	}
	// Unlike filepath.WalkDir, this follows a root that is a symlink, which
	// would otherwise look empty.
	return fs.WalkDir(os.DirFS(l.root), ".", func(name string, d fs.DirEntry, err error) error {
		if name == "." && errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Temporary files are skipped by name alone: a concurrent Put may have
		// renamed this one away already.
		if d.IsDir() || strings.HasSuffix(name, tmpSuffix) {
			return nil
		}
		return fn(name, d)
	})
}

func (l *Local) ready(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.root == "" {
		return errors.New("no folder configured")
	}
	return nil
}

// path turns an object name into a file path under the root. Names can come from
// a bucket that rented hosts can write to, so anything that could leave the
// root is refused.
func (l *Local) path(ctx context.Context, name string) (string, error) {
	if err := l.ready(ctx); err != nil {
		return "", err
	}
	if !fs.ValidPath(name) || name == "." || strings.HasSuffix(name, tmpSuffix) {
		return "", errors.New("invalid object name")
	}
	// Localize also refuses what only some systems treat as a separator.
	local, err := filepath.Localize(name)
	if err != nil {
		return "", fmt.Errorf("invalid object name: %w", err)
	}
	return filepath.Join(l.root, local), nil
}

func (l *Local) fail(op, name string, err error) error {
	return fmt.Errorf("replica %q: %s %q: %w", l.name, op, name, err)
}
