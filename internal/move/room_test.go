package move

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/session"
	"satchel/internal/store"
)

// A restore writes as root, which may use the last of a disk that this user
// cannot. The lease is this user's to write.
func TestToLocalMakesSureOfRoomForTheLease(t *testing.T) {
	for name, c := range map[string]struct {
		free int64
		full bool
	}{"none": {0, true}, "a little": {leaseRoom - 1, true}, "enough": {leaseRoom, false}} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t).rented()
			w.disks = []store.Disk{
				{Space: backend.Space{Disk: 1, Free: 1 << 40}, Replicas: []string{"other"}},
				{Space: backend.Space{Disk: 2, Free: c.free}, Replicas: []string{"local"}},
			}
			err := w.toLocal()
			if !c.full {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, store.ErrNoSpace)
			assert.ErrorContains(t, err, `"local"`)
			assert.ErrorContains(t, err, "Free some space on this machine")
			assert.NotContains(t, err.Error(), "rollback is not complete")
			w.hasNot("lease local", "lease vast:7", "destroy 7")
			w.inOrder(arriving+" restore", "remove "+home, home+" resume")
			w.oneCopy(err, "vast:7")
		})
	}
}

// fullUntil makes every write of the lease reach the replica far away only, as
// the disk here is full, until there is room.
func (w *world) fullUntil(room func() bool) {
	for _, holder := range []string{"local", "vast:7"} {
		w.on["lease "+holder] = func(context.Context) error {
			if room() {
				return nil
			}
			w.mu.Lock()
			defer w.mu.Unlock()
			w.replicas[1] = holder
			return fmt.Errorf("replica %q: %w", "local", syscall.ENOSPC)
		}
	}
}

// Something else may fill the disk after the look at it. What makes room again is
// the end of the container here.
func TestALeaseThatFindsNoRoomIsPutBackOnceTheContainerIsGone(t *testing.T) {
	w := newWorld(t).rented()
	w.fullUntil(func() bool { return w.count("remove "+home) > 0 })
	began := w.clock()
	err := w.toLocal()
	require.ErrorIs(t, err, syscall.ENOSPC)
	assert.ErrorContains(t, err, "Free some space on this machine")
	assert.Equal(t, [2]string{"vast:7", "vast:7"}, w.replicas)
	w.inOrder("lease local", "remove "+home, "lease vast:7", home+" resume")
	w.hasNot("destroy 7")
	w.oneCopy(err, "vast:7")
	assert.Less(t, w.clock().Sub(began), time.Minute)
}

// The first write may fail in another way, and only the way back find no room.
func TestALeaseThatCannotBePutBackForLackOfRoomWaitsForTheContainerToGo(t *testing.T) {
	w := newWorld(t).rented()
	w.fullUntil(func() bool { return w.count("remove "+home) > 0 })
	w.on["lease local"] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.replicas[1] = "local"
		return broken
	}
	began := w.clock()
	err := w.toLocal()
	require.ErrorIs(t, err, broken)
	assert.Equal(t, [2]string{"vast:7", "vast:7"}, w.replicas)
	w.has(home + " resume")
	w.oneCopy(err, "vast:7")
	assert.Less(t, w.clock().Sub(began), time.Minute)
}

// A container that cannot be removed goes on holding the room.
func TestNoRoomIsNotWaitedForWhileTheContainerIsThere(t *testing.T) {
	w := newWorld(t).rented()
	w.fullUntil(func() bool { return false })
	w.fail("remove "+home, errors.New("no docker"))
	began := w.clock()
	err := w.toLocal()
	require.ErrorIs(t, err, syscall.ENOSPC)
	assert.ErrorContains(t, err, "replicas may disagree")
	assert.ErrorContains(t, err, "Free some space on this machine")
	w.hasNot(home+" resume", "destroy 7")
	assert.Less(t, w.clock().Sub(began), time.Minute)
}

// crowded is a replica on a disk that has no room at all.
type crowded struct{ backend.Backend }

func (crowded) Put(_ context.Context, name string, _ []byte) error {
	return &fs.PathError{Op: "write", Path: name, Err: syscall.ENOSPC}
}

func TestAWriteOfTheLeaseSaysThatThereIsNoRoom(t *testing.T) {
	s := Stored{
		Store:  store.New([]backend.Backend{crowded{backend.NewLocal("local", t.TempDir())}}, nil, 0),
		Domain: data{}.Keys,
	}
	err := s.Set(context.Background(), session.Lease{Session: "demo", Holder: "local"}, "")
	assert.True(t, noRoom(err), "%v", err)
}
