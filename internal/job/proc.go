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

// groupAlive reports whether any process in the group pgrp is still running.
// Signal 0 cannot tell: it also succeeds on zombies, and on a rented host the
// agent may be PID 1 with nothing reaping them.
func groupAlive(pgrp int) (bool, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false, fmt.Errorf("list processes: %w", err)
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue // not a process
		}
		data, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			continue // it has gone since the listing
		}
		if err != nil {
			return false, fmt.Errorf("read process state: %w", err)
		}
		state, group, err := parseStat(data)
		if err != nil {
			return false, fmt.Errorf("process %s: %w", e.Name(), err)
		}
		if group == pgrp && state != 'Z' && state != 'X' {
			return true, nil
		}
	}
	return false, nil
}

// parseStat takes the state and process group from a /proc/<pid>/stat line.
func parseStat(data []byte) (state byte, pgrp int, err error) {
	// The command name may itself hold spaces and parentheses, so the fixed
	// fields are those after the last ")": state, parent, group.
	end := bytes.LastIndexByte(data, ')')
	fields := bytes.Fields(data[end+1:])
	if end < 0 || len(fields) < 3 || len(fields[0]) != 1 {
		return 0, 0, fmt.Errorf("malformed stat line %q", data)
	}
	pgrp, err = strconv.Atoi(string(fields[2]))
	if err != nil {
		return 0, 0, fmt.Errorf("malformed stat line %q: %w", data, err)
	}
	return fields[0][0], pgrp, nil
}
