// Package envdiff records what a session's filesystem looked like at first start
// and finds what has changed since.
package envdiff

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// Excludes lists paths that are never captured. A pattern is an exact path, a
// folder ending in "/", or a path.Match glob on the full path. With OnlyFiles
// before it, it matches no folder, nor what is in one.
type Excludes []string

// OnlyFiles starts a pattern that no folder matches.
const OnlyFiles = "file:"

// Credentials lists the secrets among the default excludes. Excluding them by
// these names is not enough where they can be reached by other names, through a
// link for one: whoever reads the files has to look for that.
func Credentials() Excludes {
	// The stars take in the copies that programs leave beside such a file. Beside
	// the Hugging Face tokens a letter may not follow: tokenizers and tokenized
	// data are kept there, and they are part of the work.
	return Excludes{
		"/root/.ssh/", "/etc/ssh/ssh_host_*",
		"/root/.claude/.credentials.json*", "/root/.netrc*", "/root/.git-credentials*",
		"/root/.cache/huggingface/token", "/root/.cache/huggingface/token[^a-z]*",
		"/root/.cache/huggingface/stored_tokens", "/root/.cache/huggingface/stored_tokens[^a-z]*",
	}
}

// SecretFiles returns the patterns for the files at paths, which the user has
// said are secrets, and for the copies that programs leave beside such a file.
// They are to be used as those of Credentials are. A folder with the name of a
// copy is work. A bare star would take in too
// much here: beside a "token" there may be a token.py.
func SecretFiles(paths []string) Excludes {
	var ex Excludes
	for _, p := range paths {
		dir, base := path.Split(p)
		hidden := Literal(dir + "." + base) // as vim names it
		p = Literal(p)
		// ".tmp-" is also what the agent writes such a file under at first. A
		// letter may not follow: a token.tmpl is work.
		ex = append(ex, p)
		for _, name := range []string{
			p + "~", p + ".~*~", p + ".tmp", p + ".tmp[^a-z]*", p + ".bak*", p + ".old", p + ".orig",
			p + ".new", p + ".prev", p + ".[0-9]*", p + ".sw?", hidden + ".sw?",
		} {
			ex = append(ex, OnlyFiles+name)
		}
	}
	return ex
}

// Literal returns the pattern that matches p and nothing else.
func Literal(p string) string {
	if !strings.ContainsAny(p, `*?[\`) {
		return p
	}
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`).Replace(p)
}

// DefaultExcludes keeps out kernel and scratch filesystems, host-specific files,
// the host's GPU driver, credentials and satchel's own files.
func DefaultExcludes() Excludes {
	return slices.Concat(Credentials(), Excludes{
		"/proc/", "/sys/", "/dev/", "/run/", "/tmp/", "/var/tmp/", "/mnt/", "/media/", "/lost+found/",
		"/etc/hostname", "/etc/hosts", "/etc/resolv.conf", "/etc/mtab",
		"/usr/lib/wsl/",
		"/usr/lib/x86_64-linux-gnu/libcuda*",
		"/usr/lib/x86_64-linux-gnu/libnvidia*",
		"/usr/lib/x86_64-linux-gnu/libnvcuvid*",
		"/usr/lib/x86_64-linux-gnu/libnvoptix*",
		"/usr/lib/x86_64-linux-gnu/lib*_nvidia*",
		"/usr/lib/x86_64-linux-gnu/vdpau/libvdpau_nvidia*",
		"/usr/lib/x86_64-linux-gnu/libdxcore.so",
		"/usr/lib/i386-linux-gnu/libcuda*",
		"/usr/lib/i386-linux-gnu/libnvidia*",
		"/usr/lib/firmware/nvidia/",
		"/usr/bin/nvidia-*",
		"/var/lib/satchel/", "/opt/satchel/", "/var/log/satchel.log",
		"/root/.cache/huggingface/hub/",
		"/var/cache/apt/",
	})
}

// Match reports whether p, or any folder above it, matches a pattern. p is a
// clean absolute path.
func (e Excludes) Match(p string) bool { return e.MatchEntry(p, false) }

// MatchEntry is Match for a path that is known to be a folder or not.
func (e Excludes) MatchEntry(p string, folder bool) bool {
	for _, pattern := range e {
		if name, ok := strings.CutPrefix(pattern, OnlyFiles); ok {
			if !folder && matchFile(name, p) {
				return true
			}
			continue
		}
		if matchPattern(strings.TrimSuffix(pattern, "/"), p) {
			return true
		}
	}
	return false
}

func matchFile(pattern, p string) bool {
	// Most files are elsewhere, and this runs for every one.
	plain := strings.IndexAny(pattern, `*?[\`)
	if plain < 0 {
		return p == pattern
	}
	if !strings.HasPrefix(p, pattern[:plain]) {
		return false
	}
	ok, err := path.Match(pattern, p)
	return err == nil && ok
}

func matchPattern(pattern, p string) bool {
	// Slicing instead of splitting: this runs for every file in the filesystem.
	if len(p) >= len(pattern) && p[:len(pattern)] == pattern &&
		(len(p) == len(pattern) || p[len(pattern)] == '/') {
		return true
	}
	if !strings.ContainsAny(pattern, `*?[\`) {
		return false
	}
	for end := 1; end <= len(p); end++ {
		if end < len(p) && p[end] != '/' {
			continue
		}
		// A malformed pattern matches nothing here; Scan rejects it up front.
		if ok, err := path.Match(pattern, p[:end]); err == nil && ok {
			return true
		}
	}
	return false
}

// Validate refuses patterns that would silently match nothing.
func (e Excludes) Validate() error {
	for _, pattern := range e {
		pattern = strings.TrimPrefix(pattern, OnlyFiles)
		if !strings.HasPrefix(pattern, "/") {
			return fmt.Errorf("exclude pattern %q must start with /", pattern)
		}
		if _, err := path.Match(pattern, ""); err != nil {
			return fmt.Errorf("exclude pattern %q: %w", pattern, err)
		}
	}
	return nil
}
