package envdiff

import (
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

// Scan records every regular file, folder and symlink under root that is not
// excluded. It fails rather than return a partial index, because whatever is
// missing from a scan looks deleted.
func Scan(root string, ex Excludes) (BaseIndex, error) {
	if err := ex.validate(); err != nil {
		return nil, err
	}
	// WalkDir would not descend into a symlinked root and would report nothing.
	info, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("scan root: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("scan root %s: not a folder", root)
	}

	index := BaseIndex{}
	err = filepath.WalkDir(root, func(full string, d fs.DirEntry, walkErr error) error {
		p, err := containerPath(root, full)
		if err != nil {
			return err
		}
		if walkErr != nil {
			if p != "/" && errors.Is(walkErr, fs.ErrNotExist) {
				delete(index, p) // recorded just before its listing failed
				return nil
			}
			return walkErr
		}
		if ex.Match(p) {
			// SkipDir on a file would also skip the rest of its folder.
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		st, keep, err := statEntry(full, d)
		if errors.Is(err, fs.ErrNotExist) && p != "/" {
			return nil
		}
		if err != nil {
			return err
		}
		if keep {
			index[p] = st
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", root, err)
	}
	return index, nil
}

// containerPath turns a path under root into the path the session sees.
func containerPath(root, full string) (string, error) {
	rel, err := filepath.Rel(root, full)
	if err != nil {
		return "", fmt.Errorf("locate %s under %s: %w", full, root, err)
	}
	if rel == "." {
		return "/", nil
	}
	return "/" + rel, nil
}

// statEntry reports keep=false for sockets, pipes and devices.
func statEntry(full string, d fs.DirEntry) (st FileStat, keep bool, err error) {
	if !slices.Contains([]fs.FileMode{0, fs.ModeDir, fs.ModeSymlink}, d.Type()) {
		return FileStat{}, false, nil
	}
	info, err := d.Info()
	if err != nil {
		return FileStat{}, false, err
	}
	sys, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return FileStat{}, false, fmt.Errorf("read owner of %s: unsupported filesystem", full)
	}
	st = FileStat{
		Mode:  info.Mode(),
		Size:  info.Size(),
		MTime: info.ModTime().UnixNano(),
		UID:   int(sys.Uid),
		GID:   int(sys.Gid),
	}
	if info.Mode().Type() == fs.ModeSymlink {
		if st.Link, err = os.Readlink(full); err != nil {
			return FileStat{}, false, err
		}
	}
	return st, true, nil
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
}

// Diff compares what is under root now with base. The result is sorted by path.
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
			changes = append(changes, Change{p, Added})
		case modified(was, now):
			changes = append(changes, Change{p, Modified})
		}
	}
	for p := range base {
		// base may come from a scan with fewer excludes; an excluded path must not be deleted.
		if _, ok := current[p]; !ok && !ex.Match(p) {
			changes = append(changes, Change{p, Deleted})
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
