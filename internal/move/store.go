package move

import (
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
	sumName = "bin/satchel.sha256"
	// linkLifetime only has to last until the machine has fetched the binary.
	linkLifetime = 30 * time.Minute
)

// Stored is the sessions as the replicas hold them. It is a Leases, and all of
// a Data but the warning.
type Stored struct {
	Store  *store.Store
	Domain func(name string) (crypt.Domain, error) // checks the name
}

// Keys implements Data.
func (s Stored) Keys(name string) (crypt.Domain, error) { return s.Domain(name) }

// Room implements Data.
func (s Stored) Room(ctx context.Context) (int64, error) { return s.Store.Room(ctx) }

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

// Latest implements Data.
func (s Stored) Latest(ctx context.Context, name string) (Saved, error) {
	d, err := s.Domain(name)
	if err != nil {
		return Saved{}, err
	}
	m, idx, err := snapshot.Latest(ctx, s.Store, d, name)
	if err != nil {
		return Saved{}, err
	}
	saved := Saved{Image: m.BaseImage}
	for _, e := range idx.Entries {
		saved.Size += e.Size
	}
	return saved, nil
}

// Replica is one that can hand out links.
type Replica interface {
	Name() string
	Get(ctx context.Context, name string) ([]byte, error)
	backend.Presigner
}

// BinLink returns a function that gives a link to download the program at path,
// having put it on the replica first if it is not the one there.
func BinLink(st *store.Store, r Replica, path string) func(ctx context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read the satchel binary: %w", err)
		}
		digest := sha256.Sum256(data)
		sum := hex.EncodeToString(digest[:])
		there, err := r.Get(ctx, sumName)
		if err != nil && !errors.Is(err, backend.ErrNotFound) {
			return "", err
		}
		if string(there) != sum {
			// The sum last, so that it never speaks for a program that is not there.
			if err := st.PutBin(ctx, r.Name(), binName, data); err != nil {
				return "", err
			}
			if err := st.PutBin(ctx, r.Name(), sumName, []byte(sum)); err != nil {
				return "", err
			}
		}
		return r.PresignGet(ctx, binName, linkLifetime)
	}
}
