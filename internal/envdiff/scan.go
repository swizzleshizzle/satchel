package envdiff

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

// FileStat is what is compared to decide whether a path changed.
type FileStat struct {
	Mode     fs.FileMode
	Size     int64
	MTime    int64 // unix nanos
	UID, GID int
	Link     string
}

// Differs stands in a BaseIndex for a path that is to count as changed whatever
// is there now, and as deleted if nothing is. No scan records it.
var Differs = FileStat{Size: -1}

// BaseIndex maps a path inside the container to its state.
type BaseIndex map[string]FileStat

// Linux names are arbitrary bytes, but JSON strings replace anything that is not
// UTF-8, which would later look like a deletion and an addition. Such names are
// stored as base64. A real key always starts with "/", so the prefix is unambiguous.
const rawKeyPrefix = "base64:"

type storedStat struct {
	FileStat
	RawLink []byte `json:",omitempty"`
}

// MarshalJSON keeps names that are not valid UTF-8 intact.
func (b BaseIndex) MarshalJSON() ([]byte, error) {
	stored := make(map[string]storedStat, len(b))
	for p, st := range b {
		s := storedStat{FileStat: st}
		if !utf8.ValidString(st.Link) {
			s.Link, s.RawLink = "", []byte(st.Link)
		}
		if !utf8.ValidString(p) {
			p = rawKeyPrefix + base64.StdEncoding.EncodeToString([]byte(p))
		}
		stored[p] = s
	}
	return json.Marshal(stored)
}

// UnmarshalJSON reverses MarshalJSON.
func (b *BaseIndex) UnmarshalJSON(data []byte) error {
	var stored map[string]storedStat
	if err := json.Unmarshal(data, &stored); err != nil {
		return fmt.Errorf("decode base index: %w", err)
	}
	index := make(BaseIndex, len(stored))
	for p, s := range stored {
		if encoded, ok := strings.CutPrefix(p, rawKeyPrefix); ok {
			raw, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return fmt.Errorf("decode base index path %q: %w", p, err)
			}
			p = string(raw)
		}
		if s.RawLink != nil {
			s.Link = string(s.RawLink)
		}
		index[p] = s.FileStat
	}
	*b = index
	return nil
}

// ErrBusy means the filesystem was still changing after every attempt to scan it.
var ErrBusy = errors.New("filesystem kept changing during the scan")

// errChanged marks an attempt during which the tree changed shape.
var errChanged = errors.New("changed during the scan")

const scanAttempts = 3

// Kernels stamp files from a clock that only ticks every few milliseconds, so two
// changes within one tick leave the same ctime. A stamp is trusted to show the
// next change only once it is older than any tick.
const settleTime = 20 * time.Millisecond

// Tests use these to change the tree at exact moments: after a folder has been
// listed, and between a folder's lstat and its opening.
var onListed, onOpen func(p string)

// Scan records every regular file, folder and symlink under root that is not
// excluded. The root itself is not an entry. It fails rather than return a
// partial index, because whatever is missing from a scan looks deleted, and
// returns ErrBusy if the entries of its folders would not hold still.
func Scan(root string, ex Excludes) (BaseIndex, error) {
	if err := ex.Validate(); err != nil {
		return nil, err
	}
	// Clean would turn "" into the current folder.
	if root == "" {
		return nil, errors.New("scan root: empty path")
	}
	root = filepath.Clean(root)
	info, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("scan root: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("scan root %s: not a folder", root)
	}
	// Entries are reached through it; without it every one would seem to vanish.
	if _, err := os.Stat(fdDir); err != nil {
		return nil, fmt.Errorf("scan needs /proc: %w", err)
	}

	for attempt := 1; ; attempt++ {
		index, err := scanStable(root, ex)
		switch {
		case err == nil:
			return index, nil
		case !errors.Is(err, errChanged):
			return nil, fmt.Errorf("scan %s: %w", root, err)
		case attempt == scanAttempts:
			return nil, fmt.Errorf("scan %s: %w: %w", root, ErrBusy, err)
		}
	}
}

// scanStable walks the tree once and then checks that no folder gained, lost or
// renamed an entry meanwhile. Nothing less will do: a file renamed from a folder
// not yet listed into one already listed is never seen to disappear.
func scanStable(root string, ex Excludes) (BaseIndex, error) {
	folder, err := openFolder(root)
	if err != nil {
		return nil, err
	}
	w := walker{ex: ex, index: BaseIndex{}, folders: map[string]syscall.Timespec{}}
	// An error opening the root stays fatal: a missing root is not a busy filesystem.
	statted, err := folder.Stat()
	if err == nil {
		err = w.enter(folder, "", statted)
	}
	if err := errors.Join(err, folder.Close()); err != nil {
		return nil, err
	}
	// ctime, unlike mtime, cannot be put back by whatever changed the folder.
	for p, was := range w.folders {
		info, err := os.Lstat(root + p)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", cmp.Or(p, "/"), changed(err))
		}
		if sys, ok := info.Sys().(*syscall.Stat_t); !ok || sys.Ctim != was {
			return nil, fmt.Errorf("%s: %w", cmp.Or(p, "/"), errChanged)
		}
	}
	return w.index, nil
}

type walker struct {
	ex    Excludes
	index BaseIndex
	// folders holds each listed folder's ctime from just before its listing; the
	// root's key is "".
	folders map[string]syscall.Timespec
}

// Entries are addressed through the open handle of their folder, so that no part
// of the path can be swapped for a symlink and followed somewhere excluded.
const fdDir = "/proc/self/fd"

func openFolder(name string) (*os.File, error) {
	return os.OpenFile(name, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
}

// changed marks errors that mean the entry is no longer what it was.
func changed(err error) error {
	for _, target := range []error{fs.ErrNotExist, syscall.ENOTDIR, syscall.ELOOP} {
		if errors.Is(err, target) {
			return fmt.Errorf("%w: %w", errChanged, err)
		}
	}
	return err
}

// record adds the listed entries of the open folder at p, and all below them.
func (w *walker) record(folder *os.File, p string, entries []fs.DirEntry) error {
	if onListed != nil {
		onListed(cmp.Or(p, "/"))
	}
	for _, entry := range entries {
		child := p + "/" + entry.Name()
		if w.ex.MatchEntry(child, entry.IsDir()) {
			continue
		}
		if err := w.add(fmt.Sprintf("%s/%d/%s", fdDir, folder.Fd(), entry.Name()), child); err != nil {
			return err
		}
	}
	return nil
}

// add records one entry. Only the lstat says what it is: for a mount point the
// listing reports the type underneath, and the folder's ctime check already
// catches an entry that was replaced since the listing.
func (w *walker) add(via, p string) error {
	info, err := os.Lstat(via)
	if err != nil {
		return fmt.Errorf("%s: %w", p, changed(err))
	}
	kind := info.Mode().Type()
	if kind != 0 && kind != fs.ModeDir && kind != fs.ModeSymlink {
		return nil // sockets, pipes and devices
	}
	sys, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("read owner of %s: unsupported filesystem", p)
	}
	st := FileStat{
		Mode:  info.Mode(),
		Size:  info.Size(),
		MTime: info.ModTime().UnixNano(),
		UID:   int(sys.Uid),
		GID:   int(sys.Gid),
	}
	if kind == fs.ModeSymlink {
		if st.Link, err = os.Readlink(via); err != nil {
			// EINVAL: no longer a symlink.
			if errors.Is(err, syscall.EINVAL) {
				err = errChanged
			}
			return fmt.Errorf("%s: %w", p, changed(err))
		}
	}
	w.index[p] = st
	if kind != fs.ModeDir {
		return nil
	}

	if onOpen != nil {
		onOpen(p)
	}
	folder, err := openFolder(via)
	if err != nil {
		return fmt.Errorf("%s: %w", p, changed(err))
	}
	err = w.enter(folder, p, info)
	return errors.Join(err, folder.Close())
}

// enter walks an opened folder after checking it is the one that was statted.
func (w *walker) enter(folder *os.File, p string, statted fs.FileInfo) error {
	name := cmp.Or(p, "/")
	opened, ctime, err := statFolder(folder)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if !os.SameFile(statted, opened) {
		return fmt.Errorf("%s: %w", name, errChanged)
	}
	if age := time.Since(time.Unix(ctime.Unix())); age < settleTime {
		time.Sleep(min(settleTime-age, settleTime))
		_, after, err := statFolder(folder)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if after != ctime {
			return fmt.Errorf("%s: %w", name, errChanged)
		}
	}
	w.folders[p] = ctime

	entries, err := folder.ReadDir(-1)
	if err != nil {
		return fmt.Errorf("%s: %w", name, changed(err))
	}
	return w.record(folder, p, entries)
}

func statFolder(folder *os.File) (fs.FileInfo, syscall.Timespec, error) {
	info, err := folder.Stat()
	if err != nil {
		return nil, syscall.Timespec{}, err
	}
	sys, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, syscall.Timespec{}, errors.New("unsupported filesystem")
	}
	return info, sys.Ctim, nil
}

// Kind says how a path differs from the base scan.
type Kind int

// The kinds of change.
const (
	Added Kind = iota
	Modified
	Deleted
)

// Change is one path that differs from the base scan.
type Change struct {
	Path string
	Kind Kind
	Type fs.FileMode // the type found now; zero for a deleted path
}

// Diff compares what is under root now with base. The result is sorted by path.
// A file that has been replaced by a socket, pipe or device counts as Deleted,
// since those are not captured. It returns ErrBusy as Scan does.
func Diff(root string, base BaseIndex, ex Excludes) ([]Change, error) {
	current, err := Scan(root, ex)
	if err != nil {
		return nil, err
	}
	var changes []Change
	for p, now := range current {
		was, ok := base[p]
		switch {
		case !ok:
			changes = append(changes, Change{p, Added, now.Mode.Type()})
		case modified(was, now):
			changes = append(changes, Change{p, Modified, now.Mode.Type()})
		}
	}
	for p, was := range base {
		// base may come from a scan with fewer excludes; an excluded path must not be deleted.
		// An index from an earlier version also holds "/", which Scan no longer lists.
		// A marked path may have been a folder. If it was a file that ex names only
		// as a file, a restore leaves that alone.
		folder := was == Differs || was.Mode.IsDir()
		if _, ok := current[p]; !ok && p != "/" && !ex.MatchEntry(p, folder) {
			changes = append(changes, Change{Path: p, Kind: Deleted})
		}
	}
	slices.SortFunc(changes, func(a, b Change) int { return strings.Compare(a.Path, b.Path) })
	return changes, nil
}

func modified(was, now FileStat) bool {
	// A folder's size and time change whenever anything inside it does.
	if was.Mode == now.Mode && now.Mode.IsDir() {
		return was.UID != now.UID || was.GID != now.GID
	}
	return was != now
}
