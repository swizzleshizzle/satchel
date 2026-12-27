package move

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"time"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// What a move takes from the replicas.

const (
	binName = "bin/satchel"
	// linkLifetime only has to last until the machine has fetched the binary.
	linkLifetime = 30 * time.Minute
	// confirmWait is for a few small objects.
	confirmWait = 2 * time.Minute
)

// Stored is the sessions as the replicas hold them. It is a Leases, and all of
// a Data but the warning.
type Stored struct {
	Store  *store.Store
	Domain func(name string) (crypt.Domain, error) // checks the name
	// Book says which snapshots count. Only a Data needs it.
	Book session.Book
	// Warn is told what the user should know of them.
	Warn func(line string)
}

// Keys implements Data.
func (s Stored) Keys(name string) (crypt.Domain, error) { return s.Domain(name) }

// Room implements Data.
func (s Stored) Room(ctx context.Context) (int64, error) { return s.Store.Room(ctx) }

// Disks implements Data.
func (s Stored) Disks(ctx context.Context) ([]store.Disk, error) { return s.Store.Disks(ctx) }

// Get implements Leases.
func (s Stored) Get(ctx context.Context, name string) (session.Lease, error) {
	d, err := s.Domain(name)
	if err != nil {
		return session.Lease{}, err
	}
	return session.GetLease(ctx, s.Store, d, name)
}

// Set implements Leases.
func (s Stored) Set(ctx context.Context, l session.Lease, expectHolder string) error {
	d, err := s.Domain(l.Session)
	if err != nil {
		return err
	}
	return session.SetLease(ctx, s.Store, d, l, expectHolder)
}

// Confirmed implements Data.
func (s Stored) Confirmed(ctx context.Context, name string) (Saved, error) {
	d, err := s.Domain(name)
	if err != nil {
		return Saved{}, err
	}
	look, err := s.Book.Settle(ctx, name)
	if err != nil {
		return Saved{}, err
	}
	for _, line := range look.Warnings(name) {
		s.Warn(line)
	}
	saved := Saved{Image: look.Image, Size: -1}
	m, idx, err := snapshot.Read(ctx, s.Store, d, name, look.Snapshot)
	if err != nil && saved.Image == "" {
		// Its list of files may be all that is damaged.
		if m, _, err = snapshot.ReadManifest(ctx, s.Store, d, name, look.Snapshot); err != nil {
			return Saved{}, err
		}
		saved.Image = m.BaseImage
		return saved, nil
	}
	if err != nil {
		return saved, nil // home noted the image itself
	}
	saved.Image, saved.Size = m.BaseImage, 0
	for _, e := range idx.Entries {
		saved.Size += e.Size
	}
	return saved, nil
}

// Confirm implements Data.
func (s Stored) Confirm(ctx context.Context, name string, ref snapshot.Ref, image string) error {
	d, err := s.Domain(name)
	if err != nil {
		return err
	}
	if err := ConfirmSaved(ctx, s.Book, d, name, ref, image); err != nil {
		return fmt.Errorf("snapshot %s was saved, but satchel could not note that it counts: %w", ref.ID, err)
	}
	return nil
}

// ConfirmSaved makes the snapshot that an agent says it has just saved count, if
// it is stored as the agent says and was made from image, or from any if that is
// "". What is stored alone proves nothing: a past host can swap the manifest
// before home reads it. It goes on when ctx ends, as what is saved by then would
// otherwise be asked about.
func ConfirmSaved(ctx context.Context, b session.Book, d crypt.Domain, name string, ref snapshot.Ref, image string) error {
	if !ref.Pinned() {
		return fmt.Errorf("the session's agent did not say what is in it, as it is of an older version of satchel. "+
			"If the session is on this machine, restart the container %s, then run `satchel up %s`, and `satchel run %s` if it had "+
			"a job. If not, bring it home with the older version", containerName(name), name, name)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), confirmWait)
	defer cancel()
	m, _, err := snapshot.ReadManifest(ctx, b.Store, d, name, ref)
	if err != nil {
		return err
	}
	if image != "" && m.BaseImage != image {
		return fmt.Errorf("it names another image than the session was made from: %q", m.BaseImage)
	}
	return b.Confirm(ctx, name, ref, m.BaseImage)
}

// Replica is one that can hand out links.
type Replica interface {
	Name() string
	// GetSized returns backend.ErrOtherSize for an object that is not of this
	// size, without reading all of it.
	GetSized(ctx context.Context, name string, size int64) ([]byte, error)
	backend.Presigner
}

// Program is satchel's own binary, as a rented machine gets it.
type Program struct {
	URL string // to download it, which is a credential
	Sum string // its SHA-256 in hex
}

// BinLink returns a function that gives a link to download the program at path,
// having put it on the replica first if it is not the one there.
func BinLink(st *store.Store, r Replica, path string) func(ctx context.Context) (Program, error) {
	return func(ctx context.Context) (Program, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return Program{}, fmt.Errorf("read the satchel binary: %w", err)
		}
		// The program itself is looked at: a note beside it would prove nothing,
		// as every machine rented so far could write both. It could also have made
		// it too large to be read here.
		there, err := r.GetSized(ctx, binName, int64(len(data)))
		if err != nil && !errors.Is(err, backend.ErrNotFound) && !errors.Is(err, backend.ErrOtherSize) {
			return Program{}, err
		}
		if err != nil || !bytes.Equal(there, data) {
			if err := st.PutBin(ctx, r.Name(), binName, data); err != nil {
				return Program{}, err
			}
		}
		url, err := r.PresignGet(ctx, binName, linkLifetime)
		if err != nil {
			return Program{}, err
		}
		sum := sha256.Sum256(data)
		return Program{URL: url, Sum: hex.EncodeToString(sum[:])}, nil
	}
}
