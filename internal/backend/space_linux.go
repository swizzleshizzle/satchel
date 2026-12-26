package backend

import (
	"context"
	"fmt"
	"math"

	"golang.org/x/sys/unix"
)

// Space returns the space on the disk that the folder is on. known is false if
// the filesystem does not say how large it is.
func (l *Local) Space(context.Context) (s Space, known bool, err error) {
	var st unix.Stat_t
	var fs unix.Statfs_t
	if err = unix.Stat(l.root, &st); err == nil {
		err = unix.Statfs(l.root, &fs)
	}
	if err != nil {
		return Space{}, false, clean(fmt.Errorf("replica %q: find the free disk space: %w", l.name, err))
	}
	block := fs.Frsize
	if block <= 0 {
		block = max(fs.Bsize, 1)
	}
	if most := uint64(math.MaxInt64 / 4 / block); fs.Blocks == 0 || fs.Blocks > most || fs.Bavail > most {
		return Space{}, false, nil
	}
	return Space{Disk: uint64(st.Dev), Free: int64(fs.Bavail) * block, Size: int64(fs.Blocks) * block, Block: block}, true, nil
}
