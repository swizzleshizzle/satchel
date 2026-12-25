// Package envdiff records what a session's filesystem looked like at first start
// and finds what has changed since.
package envdiff

import (
	"fmt"
	"path"
	"strings"
)

// Excludes lists paths that are never captured. A pattern is an exact path, a
// folder ending in "/", or a path.Match glob on the full path.
type Excludes []string

// DefaultExcludes keeps out kernel and scratch filesystems, host-specific files,
// the host's GPU driver, credentials and satchel's own files.
func DefaultExcludes() Excludes {
	return Excludes{
		"/proc/", "/sys/", "/dev/", "/run/", "/tmp/", "/var/tmp/", "/mnt/", "/media/", "/lost+found/",
		"/etc/hostname", "/etc/hosts", "/etc/resolv.conf", "/etc/mtab",
		"/root/.ssh/", "/etc/ssh/ssh_host_*",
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
		"/root/.claude/.credentials.json", "/root/.netrc", "/root/.git-credentials",
		"/root/.cache/huggingface/hub/", "/root/.cache/huggingface/token",
		"/root/.cache/huggingface/stored_tokens",
		"/var/cache/apt/",
	}
}

// Match reports whether p, or any folder above it, matches a pattern. p is a
// clean absolute path.
func (e Excludes) Match(p string) bool {
	for _, pattern := range e {
		if matchPattern(strings.TrimSuffix(pattern, "/"), p) {
			return true
		}
	}
	return false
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

func (e Excludes) validate() error {
	for _, pattern := range e {
		if !strings.HasPrefix(pattern, "/") {
			return fmt.Errorf("exclude pattern %q must start with /", pattern)
		}
		if _, err := path.Match(pattern, ""); err != nil {
			return fmt.Errorf("exclude pattern %q: %w", pattern, err)
		}
	}
	return nil
}
