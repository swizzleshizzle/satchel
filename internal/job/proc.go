package job

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"syscall"
)

// proc is what /proc/<pid>/stat says about one process.
type proc struct {
	pid, ppid, pgrp int
	start           uint64 // with pid, tells a process from a later one reusing it
	state           byte
}

// A zombie still answers signal 0, and on a rented host the agent may be PID 1
// with nothing reaping them, so liveness is read from the state.
func (p proc) live() bool { return p.state != 'Z' && p.state != 'X' }

// scanProc makes one pass over /proc for the live members of a process group.
func scanProc(pgrp int) ([]proc, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, fmt.Errorf("list processes: %w", err)
	}
	var found []proc
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue // not a process
		}
		p, ok, err := readProc(pid)
		if err != nil {
			return nil, err
		}
		if ok && p.pgrp == pgrp && p.live() {
			found = append(found, p)
		}
	}
	return found, nil
}

// readProc reads one process. ok is false if it has gone.
func readProc(pid int) (p proc, ok bool, err error) {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return proc{}, false, nil
	}
	if err != nil {
		return proc{}, false, fmt.Errorf("read process state: %w", err)
	}
	p, err = parseStat(data)
	if err != nil {
		return proc{}, false, fmt.Errorf("process %d: %w", pid, err)
	}
	p.pid = pid
	return p, true, nil
}

// parseStat reads every field of proc but the PID from a stat line.
func parseStat(data []byte) (proc, error) {
	// The command name may itself hold spaces and parentheses, so the fixed
	// fields are those after the last ")". They begin with field 3, the state.
	end := bytes.LastIndexByte(data, ')')
	fields := bytes.Fields(data[end+1:])
	const ppid, pgrp, start = 4 - 3, 5 - 3, 22 - 3
	if end < 0 || len(fields) <= start || len(fields[0]) != 1 {
		return proc{}, fmt.Errorf("malformed stat line %q", data)
	}
	p := proc{state: fields[0][0]}
	var errParent, errGroup, errStart error
	p.ppid, errParent = strconv.Atoi(string(fields[ppid]))
	p.pgrp, errGroup = strconv.Atoi(string(fields[pgrp]))
	p.start, errStart = strconv.ParseUint(string(fields[start]), 10, 64)
	if err := errors.Join(errParent, errGroup, errStart); err != nil {
		return proc{}, fmt.Errorf("malformed stat line %q: %w", data, err)
	}
	return p, nil
}

// signalProc sends SIGTERM to the orphan that a scan found, and to nothing
// else: its PID may have been reused since.
func signalProc(p proc) error {
	// Taken before the check: on current kernels the handle is a pidfd, which
	// stays with this process even if the PID moves on.
	handle, err := os.FindProcess(p.pid)
	if err != nil {
		return fmt.Errorf("find process %d: %w", p.pid, err)
	}
	defer handle.Release()

	now, ok, err := readProc(p.pid)
	if err != nil || !ok || !now.live() || now.pgrp != p.pgrp || now.start != p.start {
		return err
	}
	// A scan is not atomic, so make sure it really has no parent in the group.
	parent, ok, err := readProc(now.ppid)
	if err != nil || (ok && parent.live() && parent.pgrp == p.pgrp) {
		return err
	}
	if err := handle.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("signal process %d: %w", p.pid, err)
	}
	return nil
}
