package job

import (
	"bytes"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// fedByGroup reports whether p's stdin is a pipe that another of the members
// holds open for writing: the "tee" of "train | tee log". Whatever cannot be
// read, because it has gone or for any other reason, counts as not so.
//
// Two orphans that write to each other's stdin spare each other; StopTimeout
// still bounds the Stop.
func fedByGroup(p proc, members []proc) bool {
	stdin, err := os.Readlink(procPath(p.pid, "fd/0"))
	if err != nil || !strings.HasPrefix(stdin, "pipe:[") {
		return false
	}
	for _, q := range members {
		if q.pid != p.pid && writesTo(q.pid, stdin) {
			return true
		}
	}
	return false
}

// writesTo reports whether the process holds the pipe open for writing.
func writesTo(pid int, pipe string) bool {
	fds, err := os.ReadDir(procPath(pid, "fd"))
	if err != nil {
		return false
	}
	for _, fd := range fds {
		if link, err := os.Readlink(procPath(pid, "fd/"+fd.Name())); err != nil || link != pipe {
			continue
		}
		info, err := os.ReadFile(procPath(pid, "fdinfo/"+fd.Name()))
		if err == nil && writable(info) {
			return true
		}
	}
	return false
}

// writable reads the access mode from the octal "flags" line of an fdinfo file.
func writable(fdinfo []byte) bool {
	for _, line := range bytes.Split(fdinfo, []byte("\n")) {
		value, found := bytes.CutPrefix(line, []byte("flags:"))
		if !found {
			continue
		}
		flags, err := strconv.ParseUint(string(bytes.TrimSpace(value)), 8, 64)
		mode := flags & syscall.O_ACCMODE
		return err == nil && (mode == syscall.O_WRONLY || mode == syscall.O_RDWR)
	}
	return false
}

func procPath(pid int, name string) string {
	return "/proc/" + strconv.Itoa(pid) + "/" + name
}
