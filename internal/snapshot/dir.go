package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

// A tree is a folder that is read or written without following any symlink below
// it, even one that appears meanwhile. Every path is walked one folder at a time
// from the open root, and whatever is then done to the last name is done through
// the open folder that holds it. os.Root will not do: it follows links that stay
// inside the root, and everything stays inside "/".
type tree struct{ root int }

// A handle on a folder that can only be used to reach what is in it, which needs
// no permission to read it.
const folderFlags = unix.O_PATH | unix.O_DIRECTORY

func openTree(root string) (tree, error) {
	// Clean would turn "" into the current folder.
	if root == "" {
		return tree{}, errors.New("open root: empty path")
	}
	fd, err := openAt(unix.AT_FDCWD, filepath.Clean(root), folderFlags, 0)
	if err != nil {
		return tree{}, fmt.Errorf("open root %s: %w", root, err)
	}
	return tree{root: fd}, nil
}

func (t tree) close() { closeFD(t.root) }

// closeFD closes a handle that nothing was written through, so that there is
// nothing to learn from how closing it went.
func closeFD(fd int) { _ = unix.Close(fd) }

// openAt opens name in the open folder dir, never following it if it is a link.
func openAt(dir int, name string, flags int, mode uint32) (int, error) {
	for {
		fd, err := unix.Openat(dir, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode)
		if err != unix.EINTR {
			return fd, err
		}
	}
}

// parent opens the folder that holds p, a clean absolute path other than "/",
// and returns it with p's last name. With create, folders that are missing are
// made, with mode 0755. The caller closes the handle.
func (t tree) parent(p string, create bool) (dir int, name string, err error) {
	names := strings.Split(p[1:], "/")
	dir, err = openAt(t.root, ".", folderFlags, 0)
	if err != nil {
		return -1, "", err
	}
	for _, part := range names[:len(names)-1] {
		next, err := openAt(dir, part, folderFlags, 0)
		if create && errors.Is(err, unix.ENOENT) {
			next, err = makeFolderAt(dir, part, 0o755)
		}
		closeFD(dir)
		if err != nil {
			return -1, "", fmt.Errorf("open folder %q: %w", part, err)
		}
		dir = next
	}
	return dir, names[len(names)-1], nil
}

// makeFolderAt creates a folder, or takes the one that has just appeared, and
// opens it.
func makeFolderAt(dir int, name string, mode uint32) (int, error) {
	err := unix.Mkdirat(dir, name, mode)
	made := err == nil
	if err != nil && !errors.Is(err, unix.EEXIST) {
		return -1, err
	}
	fd, err := openAt(dir, name, folderFlags, 0)
	if err != nil {
		return -1, err
	}
	// The umask must not decide.
	if made {
		if err := chmodFolder(fd, mode); err != nil {
			closeFD(fd)
			return -1, err
		}
	}
	return fd, nil
}

// chmodFolder sets the mode of an open folder. The handle's entry in /proc leads
// to that very folder, and works without permission to read it.
func chmodFolder(fd int, mode uint32) error {
	return unix.Chmod(fmt.Sprintf("/proc/self/fd/%d", fd), mode)
}

// lstatAt describes name in dir, itself if it is a link.
func lstatAt(dir int, name string) (st unix.Stat_t, err error) {
	err = unix.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	return st, err
}

// readlinkAt returns the target of the link name in dir, or of the link that dir
// is a handle on if name is "".
func readlinkAt(dir int, name string) (string, error) {
	// Linux keeps targets shorter than this.
	buf := make([]byte, unix.PathMax)
	n, err := unix.Readlinkat(dir, name, buf)
	if err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

// The mode bits of fs.FileMode that are kept, beside the type.
const specialBits = fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky

// fileMode converts a mode from stat as package os does.
func fileMode(unixMode uint32) fs.FileMode {
	mode := fs.FileMode(unixMode & 0o777)
	switch unixMode & unix.S_IFMT {
	case unix.S_IFREG:
	case unix.S_IFDIR:
		mode |= fs.ModeDir
	case unix.S_IFLNK:
		mode |= fs.ModeSymlink
	default:
		mode |= fs.ModeIrregular
	}
	if unixMode&unix.S_ISUID != 0 {
		mode |= fs.ModeSetuid
	}
	if unixMode&unix.S_ISGID != 0 {
		mode |= fs.ModeSetgid
	}
	if unixMode&unix.S_ISVTX != 0 {
		mode |= fs.ModeSticky
	}
	return mode
}

// permissions is the reverse of fileMode, without the type.
func permissions(mode fs.FileMode) uint32 {
	bits := uint32(mode.Perm())
	if mode&fs.ModeSetuid != 0 {
		bits |= unix.S_ISUID
	}
	if mode&fs.ModeSetgid != 0 {
		bits |= unix.S_ISGID
	}
	if mode&fs.ModeSticky != 0 {
		bits |= unix.S_ISVTX
	}
	return bits
}

// parallel is how many files are worked on at once: there can be thousands of
// small ones, and each takes a few round trips to a replica.
const parallel = 16

// forEach calls fn for 0 to n-1, several at once. The first error cancels the
// context of the others, stops any more from starting, and is returned.
func forEach(ctx context.Context, n int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(parallel, n) {
		workers.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(ctx, i); err != nil {
					cancel(err) // only the first cause is kept
					return
				}
			}
		})
	}
	workers.Wait()
	return context.Cause(ctx)
}
