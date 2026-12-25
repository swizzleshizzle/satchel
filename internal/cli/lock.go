package cli

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// lockAgain is how long lock waits before its second and last try.
const lockAgain = 50 * time.Millisecond

// lock keeps every other command that changes a session away until unlock is
// called: each would undo what the other has half done, and a move would lose a
// job that was started, or a snapshot taken, beside it. The name must have been
// checked, as it becomes a file's. The kernel drops the lock if the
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
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		// It may only have been locked, which holds it for an instant.
		time.Sleep(lockAgain)
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	}
	if err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = errors.New("a move is running on this machine, or another command for this session (`new`, `up`, `run`, `stop`, " +
				"`snapshot` or `destroy`): try again once it is done")
		}
		return nil, fmt.Errorf("lock session %q: %w", name, errors.Join(err, f.Close()))
	}
	// Closing is what unlocks, and there is nothing to do if it fails.
	return func() { _ = f.Close() }, nil
}

// locked reports whether a command holds the session's lock right now. It does
// not wait for it, and gives it back at once.
func (h home) locked(name string) bool {
	f, err := os.Open(filepath.Join(h.dir, "locks", name))
	if err != nil {
		return false // without a file nobody has ever held it
	}
	// Closing is what unlocks, and there is nothing to do if it fails.
	defer func() { _ = f.Close() }()
	// Shared, so that two of these do not take each other for a command.
	return errors.Is(syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB), syscall.EWOULDBLOCK)
}
