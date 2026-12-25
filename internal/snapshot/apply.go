package snapshot

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/restic/chunker"
	"golang.org/x/sys/unix"

	"satchel/internal/crypt"
	"satchel/internal/envdiff"
	"satchel/internal/parallel"
	"satchel/internal/store"
)

const (
	nameMax = 255
	// tmpPrefix starts the name of a file or link that is being restored.
	tmpPrefix = ".satchel-restore-"
)

// Tests use this to change the tree while it is being written.
var beforeWrite func(p string)

// ErrNoSpace reports files that do not fit on the disk they are restored to.
var ErrNoSpace = errors.New("not enough disk space")

// diskSpace returns how many bytes can still be written to the disk that an open
// folder is on, and the size of its blocks. Tests replace it.
var diskSpace = func(folder int) (free, block int64, err error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(folder, &st); err != nil {
		return 0, 0, fmt.Errorf("find the free disk space: %w", err)
	}
	block = st.Frsize
	if block <= 0 {
		block = max(st.Bsize, 1)
	}
	// One without a size, such as a tmpfs that has no limit, does not say.
	if st.Blocks == 0 || st.Bavail > uint64(unlimited/block) {
		return unlimited, block, nil
	}
	return int64(st.Bavail) * block, block, nil
}

// unlimited leaves room to add to it.
const unlimited = math.MaxInt64 / 2

// checkEntries refuses an index that could not be restored whatever it were
// restored onto, or that names anything outside the root. It returns the entries
// by path.
func checkEntries(entries []Entry) (map[string]*Entry, error) {
	byPath := make(map[string]*Entry, len(entries))
	for i := range entries {
		e := &entries[i]
		if err := checkEntry(e); err != nil {
			return nil, fmt.Errorf("index entry %q: %w", e.Path, err)
		}
		if byPath[e.Path] != nil {
			return nil, fmt.Errorf("index entry %q: listed twice", e.Path)
		}
		byPath[e.Path] = e
	}
	for p, e := range byPath {
		if e.Deleted {
			continue
		}
		for above := path.Dir(p); above != "/"; above = path.Dir(above) {
			if a := byPath[above]; a != nil && !a.Deleted && !a.Mode.IsDir() {
				return nil, fmt.Errorf("index entry %q: %q is not a folder", p, above)
			}
		}
	}
	return byPath, nil
}

func checkEntry(e *Entry) error {
	p := e.Path
	if !strings.HasPrefix(p, "/") || p == "/" || path.Clean(p) != p || strings.ContainsRune(p, 0) {
		return errors.New("not a clean absolute path below the root")
	}
	for name := range strings.SplitSeq(p[1:], "/") {
		if len(name) > nameMax {
			return errors.New("name too long")
		}
	}
	if e.Deleted {
		return nil
	}
	switch {
	case e.Mode&^(fs.ModePerm|specialBits|fs.ModeDir|fs.ModeSymlink) != 0 || e.Mode&fs.ModeDir != 0 && e.Mode&fs.ModeSymlink != 0:
		return fmt.Errorf("unsupported mode %v", e.Mode)
	// The highest ID means "leave as it is" to chown.
	case e.UID < 0 || e.GID < 0 || uint64(e.UID) >= 1<<32-1 || uint64(e.GID) >= 1<<32-1:
		return fmt.Errorf("invalid owner %d:%d", e.UID, e.GID)
	case e.Mode&fs.ModeSymlink != 0:
		if e.Link == "" || len(e.Link) >= unix.PathMax || strings.ContainsRune(e.Link, 0) {
			return errors.New("invalid link target")
		}
	case e.Link != "":
		return errors.New("a link target on something that is not a link")
	}
	if !e.Mode.IsRegular() {
		if e.Size != 0 || len(e.Chunks) != 0 {
			return errors.New("content on something that is not a file")
		}
		return nil
	}
	if e.Size < 0 || (e.Size == 0) != (len(e.Chunks) == 0) || e.Size > int64(len(e.Chunks))*chunker.MaxSize {
		return fmt.Errorf("size %d does not go with %d chunks", e.Size, len(e.Chunks))
	}
	return nil
}

// Apply makes what is under root match idx: it writes what the index holds and
// removes what it lists as deleted, leaving alone everything that matches ex and
// the files in secretFiles.
// The whole index is checked, against root and the free space there too, before
// anything is changed. No symlink under root is ever followed.
//
// Each file and link is made beside its destination and renamed into place, so a
// failure leaves the old one or the new, though a whole restore is not atomic
// and can be run again.
func Apply(ctx context.Context, st *store.Store, d crypt.Domain, root string, idx Index, ex envdiff.Excludes, secretFiles []string) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("restore into %s: %w", root, err)
		}
	}()
	ex = slices.Concat(ex, envdiff.SecretFiles(secretFiles))
	if err := ex.Validate(); err != nil {
		return err
	}
	entries := slices.Clone(idx.Entries)
	byPath, err := checkEntries(entries)
	if err != nil {
		return err
	}
	// Sorted by path, a folder comes before what is in it.
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	var removed, folders, files, links []Entry
	for _, e := range entries {
		switch {
		case !e.Deleted && ex.MatchEntry(e.Path, e.Mode.IsDir()):
		// What a deleted one was is not known, only what is here now.
		case e.Deleted && ex.MatchEntry(e.Path, true):
		case e.Deleted:
			removed = append(removed, e)
		case e.Mode.IsDir():
			folders = append(folders, e)
		case e.Mode&fs.ModeSymlink != 0:
			links = append(links, e)
		default:
			files = append(files, e)
		}
	}

	t, err := openTree(root)
	if err != nil {
		return err
	}
	defer t.close()
	kept := slices.Concat(folders, files, links)
	slices.SortFunc(kept, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	if err := checkAgainst(t, kept, byPath, ex); err != nil {
		return err
	}
	if err := checkSpace(t, files, removed, ex); err != nil {
		return err
	}

	// Deletions come first, so that none goes through a link made here, and what
	// is in a folder goes before the folder.
	for _, e := range slices.Backward(removed) {
		if err := step(ctx, e, func() error { return removeDeleted(t, e.Path, ex) }); err != nil {
			return err
		}
	}
	for _, e := range kept {
		if err := step(ctx, e, func() error { return prepare(t, e) }); err != nil {
			return err
		}
	}
	err = parallel.ForEach(ctx, len(files), func(ctx context.Context, i int) error {
		return step(ctx, files[i], func() error {
			return replace(t, files[i], func(dir int, tmp string) error {
				return writeFile(ctx, st, d, dir, tmp, files[i])
			})
		})
	})
	if err != nil {
		return err
	}
	for _, e := range links {
		err := step(ctx, e, func() error {
			return replace(t, e, func(dir int, tmp string) error { return makeLink(dir, tmp, e) })
		})
		if err != nil {
			return err
		}
	}
	// Last, and from the bottom up: a mode can forbid writing into a folder, and
	// writing into it changes its time.
	for _, e := range slices.Backward(folders) {
		if err := step(ctx, e, func() error { return finishFolder(t, e) }); err != nil {
			return err
		}
	}
	return nil
}

func step(ctx context.Context, e Entry, fn func() error) error {
	err := ctx.Err()
	if err == nil {
		err = fn()
	}
	if err != nil {
		return fmt.Errorf("%s: %w", e.Path, err)
	}
	return nil
}

// checkAgainst refuses, before anything is changed, entries that what is under
// the root now does not allow: one below something that is not a folder and that
// the index does not make into one, and one that is to replace a folder holding
// more than the index deletes. kept is sorted by path.
func checkAgainst(t tree, kept []Entry, byPath map[string]*Entry, ex envdiff.Excludes) error {
	there := map[string]bool{"/": true} // whether each path is a folder now
	var isFolder func(p string) (bool, error)
	isFolder = func(p string) (bool, error) {
		if folder, ok := there[p]; ok {
			return folder, nil
		}
		above, err := isFolder(path.Dir(p))
		if err != nil || !above {
			return false, err // nothing below is there yet
		}
		st, found, err := find(t, p)
		if err != nil {
			return false, err
		}
		folder := found && st.Mode&unix.S_IFMT == unix.S_IFDIR
		if e := byPath[p]; found && !folder && (e == nil || e.Deleted || !e.Mode.IsDir()) {
			return false, fmt.Errorf("%q is not a folder", p)
		}
		there[p] = folder
		return folder, nil
	}
	for _, e := range kept {
		above, err := isFolder(path.Dir(e.Path))
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		if !above || e.Mode.IsDir() {
			continue
		}
		st, found, err := find(t, e.Path)
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		if found && st.Mode&unix.S_IFMT == unix.S_IFDIR {
			if err := checkEmptied(t, e.Path, byPath, ex); err != nil {
				return fmt.Errorf("%s: cannot replace the folder: %w", e.Path, err)
			}
		}
	}
	return nil
}

// disk is what a restore does to one filesystem, in bytes.
type disk struct {
	free, block int64
	added       int64 // by the files written
	replaced    int64 // what those take that they replace
	deleted     int64
	largest     int64 // file written
}

// checkSpace refuses, before anything is changed, files that do not fit on the
// disks they go to. A few chunks can be named any number of times, so a small
// snapshot can ask for any amount. What is replaced or deleted counts as free,
// though in a container a file of the image goes on taking its space.
func checkSpace(t tree, files, removed []Entry, ex envdiff.Excludes) error {
	disks := map[uint64]*disk{}
	on := map[string]*disk{} // by folder
	var diskOf func(folder string) (*disk, error)
	diskOf = func(folder string) (*disk, error) {
		if d := on[folder]; d != nil {
			return d, nil
		}
		fd, _, err := t.parent(path.Join(folder, "x"), false)
		var d *disk
		switch {
		case err == nil:
			d, err = diskAt(fd, disks)
			closeFD(fd)
		// It is made in the folder above, in place of what is there.
		case notThere(err) && folder != "/":
			d, err = diskOf(path.Dir(folder))
		}
		if err != nil {
			return nil, err
		}
		on[folder] = d
		return d, nil
	}
	for _, e := range files {
		d, err := diskOf(path.Dir(e.Path))
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		size := (e.Size + d.block - 1) / d.block * d.block
		d.added += size
		d.largest = max(d.largest, size)
		there, err := taken(t, e.Path)
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		d.replaced += there
	}
	for _, e := range removed {
		if ex.Match(e.Path) {
			continue // a file stays
		}
		there, err := taken(t, e.Path)
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		if there == 0 {
			continue
		}
		d, err := diskOf(path.Dir(e.Path))
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		d.deleted += there
	}
	for _, d := range disks {
		// A file is there twice until the new one takes the name.
		need, free := max(d.added-d.replaced, d.largest), d.free+d.deleted
		if need > free {
			return fmt.Errorf("%w: the files need %d bytes more, and %d are free", ErrNoSpace, need, free)
		}
	}
	return nil
}

func diskAt(folder int, disks map[uint64]*disk) (*disk, error) {
	var st unix.Stat_t
	if err := unix.Fstat(folder, &st); err != nil {
		return nil, err
	}
	d := disks[uint64(st.Dev)]
	if d == nil {
		free, block, err := diskSpace(folder)
		if err != nil {
			return nil, err
		}
		d = &disk{free: free, block: block}
		disks[uint64(st.Dev)] = d
	}
	return d, nil
}

// taken is the space that removing the file at p gives back.
func taken(t tree, p string) (int64, error) {
	st, found, err := find(t, p)
	if notThere(err) {
		return 0, nil
	}
	if err != nil || !found || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink > 1 {
		return 0, err
	}
	return st.Blocks * 512, nil // whatever the size of the disk's own blocks
}

// notThere reports that a path leads through something that is gone or is no
// folder. A link in the way is not followed.
func notThere(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP)
}

// find describes what is at p, if anything. The folders above p must be there.
func find(t tree, p string) (unix.Stat_t, bool, error) {
	dir, name, err := t.parent(p, false)
	if err != nil {
		return unix.Stat_t{}, false, err
	}
	defer closeFD(dir)
	st, err := lstatAt(dir, name)
	if errors.Is(err, unix.ENOENT) {
		return st, false, nil
	}
	return st, err == nil, err
}

// checkEmptied checks that the deletions leave the folder at p empty.
func checkEmptied(t tree, p string, byPath map[string]*Entry, ex envdiff.Excludes) error {
	dir, name, err := t.parent(p, false)
	if err != nil {
		return err
	}
	defer closeFD(dir)
	fd, err := openAt(dir, name, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), p)
	names, err := f.Readdirnames(-1)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	for _, name := range names {
		child := p + "/" + name
		st, found, err := find(t, child)
		if err != nil {
			return err
		}
		folder := found && st.Mode&unix.S_IFMT == unix.S_IFDIR
		if e := byPath[child]; e == nil || !e.Deleted || ex.MatchEntry(child, folder) {
			return fmt.Errorf("%q would be left in it", child)
		}
		if folder {
			if err := checkEmptied(t, child, byPath, ex); err != nil {
				return err
			}
		}
	}
	return nil
}

// removeDeleted removes what is at p. A folder that is not empty by now stays,
// since it may hold excluded files. So does a file that ex names only as a file.
func removeDeleted(t tree, p string, ex envdiff.Excludes) error {
	dir, name, err := t.parent(p, false)
	if notThere(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer closeFD(dir)
	st, err := lstatAt(dir, name)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	flags := 0
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		flags = unix.AT_REMOVEDIR
	} else if ex.Match(p) {
		return nil
	}
	err = unix.Unlinkat(dir, name, flags)
	if errors.Is(err, unix.ENOENT) || flags != 0 && (errors.Is(err, unix.ENOTEMPTY) || errors.Is(err, unix.EEXIST)) {
		return nil
	}
	return err
}

// prepare makes the folders above e and, if e is a folder, the folder itself,
// writable until finishFolder gives it its own mode.
func prepare(t tree, e Entry) error {
	dir, name, err := t.parent(e.Path, true)
	if err != nil {
		return err
	}
	defer closeFD(dir)
	if !e.Mode.IsDir() {
		return nil
	}
	st, err := lstatAt(dir, name)
	switch {
	case errors.Is(err, unix.ENOENT):
	case err != nil:
		return err
	case st.Mode&unix.S_IFMT != unix.S_IFDIR:
		if err := unix.Unlinkat(dir, name, 0); err != nil {
			return fmt.Errorf("make way for the folder: %w", err)
		}
	}
	fd, err := makeFolderAt(dir, name, 0o700)
	if err != nil {
		return err
	}
	defer closeFD(fd)
	var now unix.Stat_t
	if err := unix.Fstat(fd, &now); err != nil {
		return err
	}
	if now.Mode&0o700 != 0o700 {
		return chmodFolder(fd, now.Mode&0o7777|0o700)
	}
	return nil
}

// asRoot reports whether owners can be restored: only root may give files away.
func asRoot() bool { return os.Geteuid() == 0 }

// setOwner must come before the mode is set: changing the owner clears setuid.
func setOwner(dir int, name string, e Entry) error {
	if !asRoot() {
		return nil
	}
	if err := unix.Fchownat(dir, name, e.UID, e.GID, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("set owner: %w", err)
	}
	return nil
}

func setTime(dir int, name string, e Entry) error {
	times := []unix.Timespec{{Nsec: unix.UTIME_OMIT}, unix.NsecToTimespec(e.MTime)}
	if err := unix.UtimesNanoAt(dir, name, times, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("set modification time: %w", err)
	}
	return nil
}

func finishFolder(t tree, e Entry) error {
	dir, name, err := t.parent(e.Path, false)
	if err != nil {
		return err
	}
	defer closeFD(dir)
	fd, err := openAt(dir, name, folderFlags, 0)
	if err != nil {
		return err
	}
	defer closeFD(fd)
	if err := setOwner(dir, name, e); err != nil {
		return err
	}
	if err := chmodFolder(fd, permissions(e.Mode)); err != nil {
		return fmt.Errorf("set mode: %w", err)
	}
	return setTime(dir, name, e)
}

// replace has create make e under a temporary name beside its destination, then
// renames it into place. The temporary is removed on any failure.
func replace(t tree, e Entry, create func(dir int, tmp string) error) (err error) {
	if beforeWrite != nil {
		beforeWrite(e.Path)
	}
	dir, name, err := t.parent(e.Path, false)
	if err != nil {
		return err
	}
	defer closeFD(dir)

	var suffix [8]byte
	rand.Read(suffix[:]) // never returns an error: it crashes the program instead
	tmp := tmpPrefix + hex.EncodeToString(suffix[:])
	defer func() {
		if err == nil {
			return
		}
		if rmErr := unix.Unlinkat(dir, tmp, 0); rmErr != nil && !errors.Is(rmErr, unix.ENOENT) {
			err = errors.Join(err, fmt.Errorf("remove temporary file %s: %w", tmp, rmErr))
		}
	}()
	if err := create(dir, tmp); err != nil {
		return err
	}
	// Only an empty folder can be removed, which is all that may be.
	if st, err := lstatAt(dir, name); err == nil && st.Mode&unix.S_IFMT == unix.S_IFDIR {
		if err := unix.Unlinkat(dir, name, unix.AT_REMOVEDIR); err != nil {
			return fmt.Errorf("remove the folder in the way: %w", err)
		}
	}
	return unix.Renameat(dir, tmp, dir, name)
}

func makeLink(dir int, tmp string, e Entry) error {
	if err := unix.Symlinkat(e.Link, dir, tmp); err != nil {
		return err
	}
	if err := setOwner(dir, tmp, e); err != nil {
		return err
	}
	return setTime(dir, tmp, e)
}

// errLonger reports content that is longer than its entry says.
var errLonger = errors.New("content is longer than the index says")

// atMost writes to w, refusing more than left bytes with the error beyond.
type atMost struct {
	w      io.Writer
	left   int64
	beyond error
}

func (a *atMost) Write(p []byte) (int, error) {
	if int64(len(p)) > a.left {
		return 0, a.beyond
	}
	n, err := a.w.Write(p)
	a.left -= int64(n)
	return n, err
}

func writeFile(ctx context.Context, st *store.Store, d crypt.Domain, dir int, tmp string, e Entry) (err error) {
	fd, err := openAt(dir, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), e.Path)
	defer func() { err = errors.Join(err, f.Close()) }()
	w := &atMost{w: f, left: e.Size, beyond: errLonger}
	if err := st.GetBlob(ctx, d, e.Chunks, w); err != nil {
		return err
	}
	if w.left != 0 {
		return fmt.Errorf("content is %d bytes shorter than the index says", w.left)
	}
	if err := setOwner(dir, tmp, e); err != nil {
		return err
	}
	if err := unix.Fchmod(fd, permissions(e.Mode)); err != nil {
		return fmt.Errorf("set mode: %w", err)
	}
	// After the last write, which would change the time again.
	return setTime(dir, tmp, e)
}
