package backend

// Space describes the disk that a replica on this machine is on.
type Space struct {
	Disk  uint64 // the same for two folders on one filesystem, also from inside a container
	Free  int64  // bytes that can still be written
	Size  int64  // of the whole disk
	Block int64
}

// reserve is what satchel leaves free on a disk of 10 GiB or more.
const reserve = 1 << 30

// Reserve is what satchel is to leave free for whatever else writes to the disk,
// such as the job itself: 1 GiB, or a tenth of a small disk.
func (s Space) Reserve() int64 { return min(reserve, s.Size/10) }
