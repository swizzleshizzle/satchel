package cli

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// lock keeps a second move, `new` or `up` of a session away until unlock is
// called: each of them would undo what the other has half done. The name must
// have been checked, as it becomes a file's. The kernel drops the lock if the
// process dies.
func (h home) lock(name string) (unlock func(), err error) {
	dir := filepath.Join(h.dir, "locks")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("lock session %q: %w", name, err)
	}
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("lock session %q: %w", name, err)
	}
	// Never removed: a lock on a removed file would keep nobody out.
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = errors.New("another move, `new` or `up` of it is running on this machine")
		}
		return nil, fmt.Errorf("lock session %q: %w", name, errors.Join(err, f.Close()))
	}
	// Closing is what unlocks, and there is nothing to do if it fails.
	return func() { _ = f.Close() }, nil
}
