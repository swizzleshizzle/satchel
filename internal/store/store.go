// Package store keeps a session's encrypted chunks and objects in every
// replica. It never returns data it has not verified, and never takes a capped
// replica past its limit.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/restic/chunker"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/crypt"
)

var (
	// ErrStorageLimit reports a write that was refused, unsent, because it could
	// take a replica past its limit. The error is a *LimitError.
	ErrStorageLimit = errors.New("storage limit reached")
	// ErrCorrupt reports that every replica answered and none holds a valid copy.
	ErrCorrupt = errors.New("no valid copy")
)

// LimitError says which replica refused a write, and by how much.
type LimitError struct {
	Replica           string
	Used, Limit, Size int64 // bytes; Size is that of the refused write
}

func (e *LimitError) Error() string {
	return fmt.Sprintf("replica %q: %v: %d of %d bytes used, cannot write %d more",
		e.Replica, ErrStorageLimit, e.Used, e.Limit, e.Size)
}

// Unwrap makes a LimitError match ErrStorageLimit.
func (e *LimitError) Unwrap() error { return ErrStorageLimit }

const (
	defaultS3LimitGB = 9
	// rereadAfter is how much may be written before a replica is measured again,
	// so that what other programs write is noticed.
	rereadAfter = 250_000_000
	usageTries  = 3
)

// LimitsFor gives the cap in bytes of each replica that has one. An s3 replica
// always has one: a value that cannot be a cap means the default, not none.
func LimitsFor(rcs []config.ReplicaConfig) map[string]int64 {
	limits := map[string]int64{}
	for _, rc := range rcs {
		bytes := rc.LimitGB * 1e9
		// Written this way round so that NaN, which TOML accepts, is not usable.
		usable := bytes > 0 && bytes < math.MaxInt64
		switch {
		case usable:
			limits[rc.Name] = int64(bytes)
		case rc.Kind != "local":
			limits[rc.Name] = defaultS3LimitGB * 1e9
		}
	}
	return limits
}

// Store replicates to several backends, the first being the one reads prefer.
// It is safe for concurrent use.
type Store struct {
	replicas []backend.Backend
	pol      chunker.Pol

	// gate is a lock over the counts in quotas. It makes checking and reserving
	// on several replicas one step, and is held while a replica is measured, so
	// that no write can start during a reading. It is never held while data is
	// sent, nor needed to finish a write. A channel, so that a caller whose
	// context ends can stop waiting for it.
	gate   chan struct{}
	quotas map[string]*quota // by replica name; only the limited ones
}

// quota is the running count of one limited replica. It may run high, never low:
// only a new reading lowers used.
type quota struct {
	limit     int64
	used      int64 // the last reading plus everything reserved since
	sinceRead int64 // reserved since the last reading
	read      bool  // whether there has been a reading
	// inflight is what writes that have not returned have reserved. It grows
	// only under gate but shrinks without it, so a finished write never waits.
	inflight atomic.Int64
}

// New returns a store over replicas. limits caps replicas by name, in bytes;
// one that is absent has no cap. pol is the chunker's polynomial.
func New(replicas []backend.Backend, limits map[string]int64, pol chunker.Pol) *Store {
	s := &Store{replicas: replicas, pol: pol, gate: make(chan struct{}, 1), quotas: map[string]*quota{}}
	for name, limit := range limits {
		s.quotas[name] = &quota{limit: limit}
	}
	return s
}

func (s *Store) lock(ctx context.Context) error {
	select {
	case s.gate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait to count storage: %w", ctx.Err())
	}
}

func (s *Store) unlock() { <-s.gate }

// readUsage measures a replica. A reading can fail because another program's
// upload finished part way through it, so it is tried more than once.
func readUsage(ctx context.Context, r backend.Backend) (used int64, err error) {
	for range usageTries {
		if used, err = r.Usage(ctx); err == nil {
			return used, nil
		}
		if ctx.Err() != nil {
			break
		}
	}
	return 0, fmt.Errorf("read storage usage: %w", err)
}

// refresh replaces a replica's count with a new reading. The caller holds gate.
func (q *quota) refresh(ctx context.Context, r backend.Backend) error {
	// Taken before the reading: a write that finishes during it may be missed by
	// it, so must still be added.
	inflight := q.inflight.Load()
	used, err := readUsage(ctx, r)
	if err != nil {
		return err
	}
	// The reading may or may not include writes then in flight.
	q.used, q.sinceRead, q.read = used+inflight, 0, true
	return nil
}

// reserve counts size bytes against every capped replica in targets, or against
// none if any of them cannot take it. The caller must call release once it has
// finished with all of them, whether or not it wrote: what was not written stays
// counted until the next reading.
func (s *Store) reserve(ctx context.Context, size int64, targets []backend.Backend) (release func(), err error) {
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()

	var held []*quota
	for _, r := range targets {
		q := s.quotas[r.Name()]
		if q == nil {
			continue
		}
		fresh := false
		if !q.read || q.sinceRead >= rereadAfter {
			if err := q.refresh(ctx, r); err != nil {
				return nil, err
			}
			fresh = true
		}
		// The count may have run high, so never refuse on an old reading.
		if size > q.limit-q.used && !fresh {
			if err := q.refresh(ctx, r); err != nil {
				return nil, err
			}
		}
		if size > q.limit-q.used {
			return nil, &LimitError{Replica: r.Name(), Used: q.used, Limit: q.limit, Size: size}
		}
		held = append(held, q)
	}
	for _, q := range held {
		q.used += size
		q.inflight.Add(size)
		q.sinceRead += size
	}
	return func() {
		for _, q := range held {
			q.inflight.Add(-size)
		}
	}, nil
}

// write is the only way anything is stored. It puts data on the targets in
// order, stopping at the first failure, after reserving room on all of them.
func (s *Store) write(ctx context.Context, name string, data []byte, targets ...backend.Backend) error {
	release, err := s.reserve(ctx, int64(len(data)), targets)
	if err != nil {
		return fmt.Errorf("write %q: %w", name, err)
	}
	defer release()
	for _, r := range targets {
		if err := r.Put(ctx, name, data); err != nil {
			return fmt.Errorf("write %q: %w", name, err)
		}
	}
	return nil
}

// ReplicaUsage is how full one replica is, in bytes. A Limit of 0 means none.
type ReplicaUsage struct {
	Name        string
	Used, Limit int64
}

// Usage measures every replica, in order.
func (s *Store) Usage(ctx context.Context) ([]ReplicaUsage, error) {
	var all []ReplicaUsage
	for _, r := range s.replicas {
		used, err := readUsage(ctx, r)
		if err != nil {
			return nil, err
		}
		u := ReplicaUsage{Name: r.Name(), Used: used}
		if q := s.quotas[r.Name()]; q != nil {
			u.Limit = q.limit // never changes, so needs no lock
		}
		all = append(all, u)
	}
	return all, nil
}

// Room measures the capped replicas and returns the least space left on any of
// them, counting writes in flight, or math.MaxInt64 if none is capped.
func (s *Store) Room(ctx context.Context) (int64, error) {
	room := int64(math.MaxInt64)
	if len(s.quotas) == 0 {
		return room, nil
	}
	if err := s.lock(ctx); err != nil {
		return 0, err
	}
	defer s.unlock()
	for _, r := range s.replicas {
		q := s.quotas[r.Name()]
		if q == nil {
			continue
		}
		if err := q.refresh(ctx, r); err != nil {
			return 0, err
		}
		room = min(room, max(q.limit-q.used, 0))
	}
	return room, nil
}

func chunkName(id crypt.ID) string {
	hex := id.String()
	return "chunks/" + hex[:2] + "/" + hex
}

// openChunk returns the plaintext if sealed really is the chunk called id.
func openChunk(d crypt.Domain, id crypt.ID, sealed []byte) ([]byte, bool) {
	plain, err := d.Open(sealed)
	if err != nil || d.ChunkID(plain) != id {
		return nil, false
	}
	return plain, true
}

// PutChunk stores plain on every replica that lacks it and returns its ID.
func (s *Store) PutChunk(ctx context.Context, d crypt.Domain, plain []byte) (crypt.ID, error) {
	id := d.ChunkID(plain)
	name := chunkName(id)
	var missing []backend.Backend
	for _, r := range s.replicas {
		ok, err := r.Exists(ctx, name)
		if err != nil {
			return crypt.ID{}, fmt.Errorf("store chunk %s: %w", id, err)
		}
		if !ok {
			missing = append(missing, r)
		}
	}
	if len(missing) == 0 {
		return id, nil
	}
	if err := s.write(ctx, name, d.Seal(plain), missing...); err != nil {
		return crypt.ID{}, fmt.Errorf("store chunk %s: %w", id, err)
	}
	return id, nil
}

// readValid tries the replicas in order until valid accepts a copy, then
// rewrites the missing and invalid copies on the replicas before it. With no
// valid copy it returns why a replica did not answer, if one did not: a good
// copy may be there. Otherwise it returns ErrCorrupt if there was any copy, and
// backend.ErrNotFound if there was none.
func (s *Store) readValid(ctx context.Context, name string, valid func(sealed []byte) bool) error {
	var bad []backend.Backend
	var unanswered error
	invalid := false
	for _, r := range s.replicas {
		sealed, err := r.Get(ctx, name)
		switch {
		case errors.Is(err, backend.ErrNotFound):
			bad = append(bad, r)
		case err != nil:
			unanswered = errors.Join(unanswered, err)
		case valid(sealed):
			for _, b := range bad {
				// The caller has its data, so a repair that fails or does not fit
				// is left for Check to report.
				_ = s.write(ctx, name, sealed, b)
			}
			return nil
		default:
			bad = append(bad, r)
			invalid = true
		}
	}
	switch {
	case unanswered != nil:
		return unanswered
	case invalid:
		return ErrCorrupt
	}
	return backend.ErrNotFound
}

// GetChunk returns the chunk's verified plaintext.
func (s *Store) GetChunk(ctx context.Context, d crypt.Domain, id crypt.ID) ([]byte, error) {
	var plain []byte
	err := s.readValid(ctx, chunkName(id), func(sealed []byte) (ok bool) {
		plain, ok = openChunk(d, id, sealed)
		return ok
	})
	// A chunk that was asked for and is nowhere has been lost.
	if errors.Is(err, backend.ErrNotFound) {
		err = ErrCorrupt
	}
	if err != nil {
		return nil, fmt.Errorf("read chunk %s: %w", id, err)
	}
	return plain, nil
}

// errSource stands in for a source's error on its way through the chunker,
// which takes io.ErrUnexpectedEOF, as from a cut-off download, for a normal end
// and can then loop forever.
var errSource = errors.New("source failed")

// sourceReader keeps the source's own error and gives the chunker errSource.
type sourceReader struct {
	r   io.Reader
	err error
}

func (s *sourceReader) Read(p []byte) (int, error) {
	// Repeated because io.ReadFull drops an error that fills its buffer.
	if s.err != nil {
		return 0, errSource
	}
	n, err := s.r.Read(p)
	if err != nil && err != io.EOF {
		s.err, err = err, errSource
	}
	return n, err
}

// PutBlob splits r into chunks, stores them, and returns their IDs in order and
// the number of bytes read. It holds one chunk at a time.
func (s *Store) PutBlob(ctx context.Context, d crypt.Domain, r io.Reader) ([]crypt.ID, int64, error) {
	src := &sourceReader{r: r}
	chunks := chunker.New(src, s.pol)
	buf := make([]byte, chunker.MaxSize)
	var ids []crypt.ID
	var total int64
	for {
		chunk, err := chunks.Next(buf)
		if src.err != nil {
			return nil, 0, fmt.Errorf("store blob: read: %w", src.err)
		}
		if err == io.EOF {
			return ids, total, nil
		}
		if err != nil {
			return nil, 0, fmt.Errorf("store blob: split: %w", err)
		}
		id, err := s.PutChunk(ctx, d, chunk.Data)
		if err != nil {
			return nil, 0, fmt.Errorf("store blob: %w", err)
		}
		ids = append(ids, id)
		total += int64(len(chunk.Data))
	}
}

// GetBlob writes the chunks' plaintext to w. On error w holds only a part.
func (s *Store) GetBlob(ctx context.Context, d crypt.Domain, ids []crypt.ID, w io.Writer) error {
	for _, id := range ids {
		plain, err := s.GetChunk(ctx, d, id)
		if err != nil {
			return fmt.Errorf("read blob: %w", err)
		}
		if _, err := w.Write(plain); err != nil {
			return fmt.Errorf("read blob: write: %w", err)
		}
	}
	return nil
}

// sealedObject is what PutSealed encrypts. It holds the object's name, so that
// one object put in another's place is noticed.
type sealedObject struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

// PutSealed stores v, encrypted, under name on all replicas. It writes them in
// reverse order, so the one reads prefer changes last and a write that fails
// part way leaves the old value in effect.
func (s *Store) PutSealed(ctx context.Context, d crypt.Domain, name string, v any) error {
	value, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode %q: %w", name, err)
	}
	data, err := json.Marshal(sealedObject{Name: name, Value: value})
	if err != nil {
		return fmt.Errorf("encode %q: %w", name, err)
	}
	targets := slices.Clone(s.replicas)
	slices.Reverse(targets)
	return s.write(ctx, name, d.Seal(data), targets...)
}

// GetSealed decodes into v what PutSealed stored under name. It returns
// backend.ErrNotFound if no replica has the object.
func (s *Store) GetSealed(ctx context.Context, d crypt.Domain, name string, v any) error {
	var value json.RawMessage
	err := s.readValid(ctx, name, func(sealed []byte) bool {
		data, err := d.Open(sealed)
		if err != nil {
			return false
		}
		var object sealedObject
		if json.Unmarshal(data, &object) != nil || object.Name != name {
			return false
		}
		value = object.Value
		return true
	})
	if err != nil {
		return fmt.Errorf("read %q: %w", name, err)
	}
	if err := json.Unmarshal(value, v); err != nil {
		return fmt.Errorf("decode %q: %w", name, err)
	}
	return nil
}

// List returns, sorted, the names under prefix on any replica. It fails if one
// cannot be listed: a partial answer could make an old object look the latest.
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	var all []string
	for _, r := range s.replicas {
		names, err := r.List(ctx, prefix)
		if err != nil {
			return nil, fmt.Errorf("list %q: %w", prefix, err)
		}
		all = append(all, names...)
	}
	slices.Sort(all)
	return slices.Compact(all), nil
}

// PutBin writes satchel's own binary, or its checksum, unencrypted to the one
// replica named. The name must be under bin/.
func (s *Store) PutBin(ctx context.Context, replica, name string, data []byte) error {
	if !fs.ValidPath(name) || !strings.HasPrefix(name, "bin/") {
		return fmt.Errorf("write %q: only names under bin/ are stored unencrypted", name)
	}
	for _, r := range s.replicas {
		if r.Name() == replica {
			return s.write(ctx, name, data, r)
		}
	}
	return fmt.Errorf("write %q: no replica %q", name, replica)
}

// Health is what Check found. Chunks and FullyReplicated count distinct chunks;
// Missing, Corrupt and Repaired count copies.
type Health struct {
	Replicas, Chunks, FullyReplicated, Missing, Corrupt, Repaired int
}

// Check verifies every copy of the chunks on every replica and rewrites the bad
// ones from a good one. A repair refused by a storage limit leaves its copy
// counted as bad. Check fails, with no counts, if a replica does not answer or
// a repair fails for any other reason.
func (s *Store) Check(ctx context.Context, d crypt.Domain, ids []crypt.ID) (Health, error) {
	health := Health{Replicas: len(s.replicas)}
	seen := map[crypt.ID]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		health.Chunks++

		name := chunkName(id)
		var good []byte
		var missing, corrupt []backend.Backend
		for _, r := range s.replicas {
			sealed, err := r.Get(ctx, name)
			if errors.Is(err, backend.ErrNotFound) {
				missing = append(missing, r)
				continue
			}
			if err != nil {
				return Health{}, fmt.Errorf("check chunk %s: %w", id, err)
			}
			if _, ok := openChunk(d, id, sealed); ok {
				good = sealed
			} else {
				corrupt = append(corrupt, r)
			}
		}

		// repair returns how many of the copies are still bad.
		repair := func(bad []backend.Backend) (left int, err error) {
			for _, r := range bad {
				if good == nil {
					left++
					continue
				}
				switch err := s.write(ctx, name, good, r); {
				case err == nil:
					health.Repaired++
				case errors.Is(err, ErrStorageLimit):
					left++
				default:
					return 0, fmt.Errorf("repair chunk %s: %w", id, err)
				}
			}
			return left, nil
		}
		stillMissing, err := repair(missing)
		if err != nil {
			return Health{}, err
		}
		stillCorrupt, err := repair(corrupt)
		if err != nil {
			return Health{}, err
		}
		health.Missing += stillMissing
		health.Corrupt += stillCorrupt
		if stillMissing+stillCorrupt == 0 {
			health.FullyReplicated++
		}
	}
	return health, nil
}
