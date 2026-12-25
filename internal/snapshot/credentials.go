package snapshot

import (
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	"satchel/internal/envdiff"
)

// An exclude pattern names one place, but a secret can be reached by others:
// through a link, such as a cache folder moved to a larger disk, through a hard
// link, or because a program writes it under a temporary name first. So the
// patterns of envdiff.Credentials, and of envdiff.SecretFiles for the user's own,
// are followed to where they lead, and the files there are known by identity too.
// No other exclude is followed: a link from /mnt to the work folder must not
// leave the work out.

// identity is what a file is, whatever it is called.
type identity struct{ dev, ino uint64 }

func identityOf(st unix.Stat_t) identity { return identity{uint64(st.Dev), st.Ino} }

// version is a file with what it held when it was seen. It tells a credential
// that has been moved from a new file that was given the freed inode.
type version struct {
	identity
	mtime, size int64
}

// credentials is where the secrets under a root are.
type credentials struct {
	paths    envdiff.Excludes // the places that the patterns lead to
	files    map[identity]bool
	versions map[version]bool // of the same files
}

// maxLinks is how many links the kernel follows for one path. Past that no file
// can be reached, so there is nothing further to keep out.
const maxLinks = 40

// part is one name of a path still to be walked. Only the names of our own
// patterns are patterns; those in the target of a link are just names.
type part struct {
	name string
	glob bool
}

func parts(p string, pattern bool) []part {
	var all []part
	for name := range strings.SplitSeq(p, "/") {
		all = append(all, part{name, pattern && strings.ContainsAny(name, `*?[\`)})
	}
	return all
}

func findCredentials(t tree, secretFiles []string) (credentials, error) {
	c := credentials{files: map[identity]bool{}, versions: map[version]bool{}}
	for _, p := range secretFiles {
		if err := checkFile(t, p); err != nil {
			return credentials{}, fmt.Errorf("find secret file %s: %w", p, err)
		}
	}
	for _, pattern := range slices.Concat(envdiff.Credentials(), envdiff.SecretFiles(secretFiles)) {
		pattern, onlyFiles := strings.CutPrefix(pattern, envdiff.OnlyFiles)
		name := strings.Trim(pattern, "/")
		if strings.HasSuffix(pattern, "/") {
			if err := checkOwnFolder(t, "/"+name); err != nil {
				return credentials{}, fmt.Errorf("find credentials %s: %w", pattern, err)
			}
		}
		if err := c.resolve(t, nil, parts(name, true), 0, onlyFiles); err != nil {
			return credentials{}, fmt.Errorf("find credentials %s: %w", pattern, err)
		}
	}
	return c, nil
}

// checkOwnFolder refuses a credential folder that leads to a folder directly
// below the root, such as a work folder. All of it would be left out, and
// nothing would say so until the work was missing.
func checkOwnFolder(t tree, p string) error {
	at, _, _, err := walk(t, nil, parts(p, false), 0)
	if err != nil || len(at) != 1 {
		return err
	}
	st, found, err := lookUp(t, "/"+at[0])
	if err != nil || !found || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return err
	}
	return fmt.Errorf("%s leads to /%s, all of which would be left out of the snapshot: move the keys into a folder of their own", p, at[0])
}

// checkFile refuses a path that the user has called a secret file and that leads
// to a folder: all that is in it would be left out, and nothing would say so.
func checkFile(t tree, p string) error {
	at, _, _, err := walk(t, nil, parts(p, false), 0)
	if err != nil {
		return err
	}
	st, found, err := lookUp(t, "/"+strings.Join(at, "/"))
	if err != nil {
		return err
	}
	if len(at) == 0 || found && st.Mode&unix.S_IFMT == unix.S_IFDIR {
		return fmt.Errorf("%s is a folder: list the files in it instead", p)
	}
	return nil
}

// resolve adds to c what the names in todo lead to from the folder at, or with
// onlyFiles only if that is no folder.
func (c *credentials) resolve(t tree, at []string, todo []part, links int, onlyFiles bool) error {
	at, todo, links, err := walk(t, at, todo, links)
	if err != nil {
		return err
	}
	kind := ""
	if onlyFiles {
		kind = envdiff.OnlyFiles
	}
	if len(todo) == 0 {
		if onlyFiles {
			st, found, err := lookUp(t, "/"+strings.Join(at, "/"))
			if err != nil || len(at) == 0 || found && st.Mode&unix.S_IFMT == unix.S_IFDIR {
				return err
			}
		}
		if len(at) == 0 {
			return errors.New("it leads to the root, which would leave everything out")
		}
		p := "/" + strings.Join(at, "/")
		c.paths = append(c.paths, kind+envdiff.Literal(p))
		return c.remember(t, p)
	}

	// A pattern: it stays one, for files that do not exist yet, and each file
	// that matches it now may be a link to somewhere else.
	folder := "/" + strings.Join(at, "/")
	pattern := envdiff.Literal(strings.TrimSuffix(folder, "/"))
	for _, next := range todo {
		if next.glob {
			pattern += "/" + next.name
		} else {
			pattern += "/" + envdiff.Literal(next.name)
		}
	}
	c.paths = append(c.paths, kind+pattern)

	names, err := list(t, folder)
	if err != nil {
		return err
	}
	for _, name := range names {
		matched, err := path.Match(todo[0].name, name)
		if err != nil {
			return err
		}
		if matched {
			rest := append([]part{{name: name}}, todo[1:]...)
			if err := c.resolve(t, slices.Clone(at), rest, links, onlyFiles); err != nil {
				return err
			}
		}
	}
	return nil
}

// walk follows todo from the folder at, the names of which are all real ones,
// until it ends or reaches a pattern. Links are followed as inside a container
// whose root is that of the tree. A name that does not exist is kept as it is.
func walk(t tree, at []string, todo []part, links int) ([]string, []part, int, error) {
	for len(todo) > 0 && !todo[0].glob {
		name := todo[0].name
		todo = todo[1:]
		switch name {
		case "", ".":
			continue
		case "..": // the root is its own parent
			at = at[:max(len(at)-1, 0)]
			continue
		}
		at = append(at, name)
		p := "/" + strings.Join(at, "/")
		st, found, err := lookUp(t, p)
		if err != nil {
			return nil, nil, 0, err
		}
		if !found || st.Mode&unix.S_IFMT != unix.S_IFLNK || links == maxLinks {
			continue
		}
		target, err := targetOf(t, p)
		if err != nil {
			return nil, nil, 0, err
		}
		links++
		at = at[:len(at)-1]
		if strings.HasPrefix(target, "/") {
			at = nil
		}
		todo = append(parts(target, false), todo...)
	}
	return at, todo, links, nil
}

// remember records the identity of the file at p, or of every file in the folder
// there. A link in such a folder leads to a secret as well.
func (c *credentials) remember(t tree, p string) error {
	st, found, err := lookUp(t, p)
	if err != nil || !found {
		return err
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFREG:
		c.add(st)
	case unix.S_IFDIR:
		names, err := list(t, p)
		if err != nil {
			return err
		}
		for _, name := range names {
			if err := c.remember(t, p+"/"+name); err != nil {
				return err
			}
		}
	case unix.S_IFLNK:
		at, _, _, err := walk(t, nil, parts(p, false), 0)
		if err != nil {
			return err
		}
		// Only a file: a link to a folder is not followed into all of it.
		st, found, err := lookUp(t, "/"+strings.Join(at, "/"))
		if err != nil {
			return err
		}
		if found && st.Mode&unix.S_IFMT == unix.S_IFREG {
			c.add(st)
		}
	}
	return nil
}

func (c *credentials) add(st unix.Stat_t) {
	c.files[identityOf(st)] = true
	c.versions[version{identityOf(st), st.Mtim.Nano(), st.Size}] = true
}

// missing reports errors that mean there is nothing at a path.
func missing(err error) bool {
	for _, target := range []error{unix.ENOENT, unix.ENOTDIR, unix.ELOOP, unix.ENAMETOOLONG} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// lookUp describes what is at p, a clean absolute path, if anything.
func lookUp(t tree, p string) (unix.Stat_t, bool, error) {
	if p == "/" {
		return unix.Stat_t{}, false, nil
	}
	st, found, err := find(t, p)
	if missing(err) {
		return st, false, nil
	}
	return st, found, err
}

// targetOf returns the target of the link that was just found at p. If there is
// no link there any more, the error is errChanged.
func targetOf(t tree, p string) (target string, err error) {
	dir, name, err := t.parent(p, false)
	if err == nil {
		defer closeFD(dir)
		target, err = readlinkAt(dir, name)
	}
	// EINVAL: something other than a link is there now.
	if missing(err) || errors.Is(err, unix.EINVAL) {
		err = fmt.Errorf("%s: %w: %w", p, errChanged, err)
	}
	return target, err
}

// list returns the names in the folder at p, or none if there is no folder.
func list(t tree, p string) (names []string, err error) {
	dir, name := t.root, "."
	if p != "/" {
		dir, name, err = t.parent(p, false)
		if missing(err) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		defer closeFD(dir)
	}
	fd, err := openAt(dir, name, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if missing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), p)
	names, err = f.Readdirnames(-1)
	return names, errors.Join(err, f.Close())
}
