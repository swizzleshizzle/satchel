package backend

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// tmpSuffix marks a file that is still being written. Object names may not end
// in it, so a leftover from an interrupted Put is never taken for an object.
const tmpSuffix = ".tmp"

// syncDir makes the entries of a folder durable. It is a variable so that tests
// can see what is synced and make it fail.
var syncDir = func(dir string) error {
	// Windows cannot flush a folder handle; NTFS journals the entries itself.
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Both are variables so that tests can stand in for root.
var (
	geteuid     = os.Geteuid
	chown       = os.Lchown
	fchown      = (*os.File).Chown
	folderOwner = ownerOf
)

// Local keeps each object as a file under a folder. The folder must exist, and
// may be a symlink; inside it there may be only folders and regular files.
type Local struct{ name, root string }

// What Local makes belongs, when it runs as root, to whoever owns the folder:
// an agent writes into a replica that the user must still be able to read.

// NewLocal returns a backend over the folder root. It never creates it: a
// missing folder usually means an unmounted disk.
func NewLocal(name, root string) *Local { return &Local{name: name, root: root} }

// Name is the replica's configured name.
func (l *Local) Name() string { return l.name }

// Folder is where the objects are on this machine.
func (l *Local) Folder() string { return l.root }

// Put writes data to a temporary file beside its destination and renames it
// into place, so a reader sees the old content or the new, never part of one.
// When it returns nil the object survives a power cut.
func (l *Local) Put(ctx context.Context, name string, data []byte) error {
	path, err := l.path(ctx, name)
	if err != nil {
		return l.fail("put", name, err)
	}
	if err := l.write(ctx, name, path, data); err != nil {
		return l.fail("put", name, err)
	}
	return nil
}

func (l *Local) write(ctx context.Context, name, path string, data []byte) error {
	folders, err := l.makeFolders(name)
	if err != nil {
		return err
	}
	// The rename would silently replace a link rather than follow it.
	if _, err := l.lookup(name); err != nil {
		return err
	}
	if err := writeAtomic(ctx, path, data, l.giveAway); err != nil {
		return err
	}
	// Each folder up to the root is synced, not only those made here, because a
	// concurrent Put may have made one and not yet synced it.
	for _, dir := range slices.Backward(folders) {
		if err := syncDir(dir); err != nil {
			return fmt.Errorf("sync folder: %w", err)
		}
	}
	return nil
}

// makeFolders creates what is missing of the folders above name and returns all
// of them, the root first. It makes one level at a time so that it can neither
// create the root nor pass through a link.
func (l *Local) makeFolders(name string) ([]string, error) {
	dir := l.root
	folders := []string{dir}
	parts := strings.Split(name, "/")
	for _, part := range parts[:len(parts)-1] {
		dir = filepath.Join(dir, part)
		err := os.Mkdir(dir, 0o700)
		made := err == nil
		if err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("%q is not a folder", part)
		}
		if err := l.giveAwayFolder(dir, info, made); err != nil {
			return nil, err
		}
		folders = append(folders, dir)
	}
	return folders, nil
}

// owner returns who is to own what is made here: the folder's owner, if this is
// root, and otherwise nobody, as there is then nothing to change.
func (l *Local) owner() (uid, gid int, change bool, err error) {
	if geteuid() != 0 {
		return 0, 0, false, nil
	}
	info, err := os.Stat(l.root)
	if err != nil {
		return 0, 0, false, fmt.Errorf("find the folder's owner: %w", err)
	}
	uid, gid, change = folderOwner(info)
	return uid, gid, change, nil
}

// giveAwayFolder gives away a folder that was just made, or one that still has
// another owner: a chown failed, or the process ended before it.
func (l *Local) giveAwayFolder(dir string, info fs.FileInfo, made bool) error {
	uid, gid, change, err := l.owner()
	if err != nil || !change {
		return err
	}
	if has, group, ok := folderOwner(info); !made && ok && has == uid && group == gid {
		return nil
	}
	if err := chown(dir, uid, gid); err != nil {
		err = fmt.Errorf("give %s the folder's owner: %w", dir, err)
		// Left there, it would shut its owner out until something is put in it
		// again.
		if made {
			err = errors.Join(err, os.Remove(dir))
		}
		return err
	}
	return nil
}

// giveAway gives an open file to the folder's owner. Through the handle, so that
// it is this file whatever has happened to its name.
func (l *Local) giveAway(f *os.File) error {
	uid, gid, change, err := l.owner()
	if err != nil || !change {
		return err
	}
	if err := fchown(f, uid, gid); err != nil {
		return fmt.Errorf("give %s the folder's owner: %w", f.Name(), err)
	}
	return nil
}

// writeAtomic writes data to path through a temporary file, which own is run on
// before it takes the name.
func writeAtomic(ctx context.Context, path string, data []byte, own func(*os.File) error) (err error) {
	// CreateTemp gives every writer its own file, with mode 0600.
	f, err := os.CreateTemp(filepath.Dir(path), "put-*"+tmpSuffix)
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
	// Before the sync, which then makes the new owner durable too.
	if err == nil {
		err = own(f)
	}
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

// Get returns the content of the object, or ErrNotFound or ErrTooLarge.
func (l *Local) Get(ctx context.Context, name string) ([]byte, error) {
	path, err := l.stat(ctx, name)
	if err != nil {
		return nil, l.fail("get", name, err)
	}
	data, err := readFile(path)
	if err != nil {
		return nil, l.fail("get", name, err)
	}
	return data, nil
}

func readFile(path string) (data []byte, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return readObject(f, info.Size())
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

// stat returns the object's file path, or ErrNotFound if there is no object.
func (l *Local) stat(ctx context.Context, name string) (string, error) {
	path, err := l.path(ctx, name)
	if err != nil {
		return "", err
	}
	found, err := l.lookup(name)
	if err != nil {
		return "", err
	}
	if !found {
		return "", ErrNotFound
	}
	return path, nil
}

// lookup reports whether there is a file for name, checking every step below the
// root so that no link is followed. A folder is not an object, and nothing is
// found "inside" a file.
func (l *Local) lookup(name string) (bool, error) {
	path := l.root
	parts := strings.Split(name, "/")
	for i, part := range parts {
		path = filepath.Join(path, part)
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if info.IsDir() {
			continue
		}
		if !info.Mode().IsRegular() {
			return false, fmt.Errorf("%q is a link or a special file", part)
		}
		return i == len(parts)-1, nil
	}
	return false, nil
}

// List returns the names that start with prefix.
func (l *Local) List(ctx context.Context, prefix string) ([]string, error) {
	// The prefix is only compared with names, never opened. These are refused
	// because they can only be a caller's mistake.
	if strings.HasPrefix(prefix, "/") || strings.Contains(prefix, "//") || strings.Contains(prefix, "..") {
		return nil, clean(fmt.Errorf("replica %q: list %q: invalid prefix", l.name, prefix))
	}
	var names []string
	err := l.walk(ctx, func(name string, d fs.DirEntry) error {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
		return nil
	})
	if err != nil {
		return nil, clean(fmt.Errorf("replica %q: list %q: %w", l.name, prefix, err))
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
		return 0, clean(fmt.Errorf("replica %q: measure usage: %w", l.name, err))
	}
	return total, nil
}

// walk calls fn for every object. It fails on a link or special file, since
// what is behind one would be missing from a listing or a total.
func (l *Local) walk(ctx context.Context, fn func(name string, d fs.DirEntry) error) error {
	if err := l.ready(ctx); err != nil {
		return err
	}
	// Unlike filepath.WalkDir, this follows a root that is a symlink, which
	// would otherwise look empty.
	return fs.WalkDir(os.DirFS(l.root), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%q is a link or a special file", name)
		}
		// Temporary files are skipped by name alone: a concurrent Put may have
		// renamed this one away already.
		if strings.HasSuffix(name, tmpSuffix) {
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
	info, err := os.Stat(l.root)
	if err != nil {
		return fmt.Errorf("folder is not available: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a folder", l.root)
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
	return clean(fmt.Errorf("replica %q: %s %q: %w", l.name, op, name, err))
}
