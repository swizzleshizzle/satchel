// Package store keeps a session's encrypted chunks and objects in every
// replica. It never returns data it has not verified, and counts what it writes
// so as to keep capped replicas within their limits (see Store).
package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/restic/chunker"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/parallel"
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

// ErrNoSpace reports what does not fit on a disk. From a Store it is a
// *SpaceError: a write that was refused, unsent.
var ErrNoSpace = errors.New("not enough disk space")

// SpaceError says which replicas refused a write, for which they needed Need more
// bytes, as their disk has only Free, of which Keep are to be left.
type SpaceError struct {
	Replicas         []string // several if they share the disk
	Need, Free, Keep int64
}

func (e *SpaceError) Error() string {
	return fmt.Sprintf("%v for replica %s: %d bytes more are needed, and %d are free on its disk, of which satchel "+
		"leaves %d for other programs", ErrNoSpace, quoted(e.Replicas), e.Need, e.Free, e.Keep)
}

// Unwrap makes a SpaceError match ErrNoSpace.
func (e *SpaceError) Unwrap() error { return ErrNoSpace }

func quoted(names []string) string {
	all := make([]string, len(names))
	for i, name := range names {
		all[i] = fmt.Sprintf("%q", name)
	}
	return strings.Join(all, " and ")
}

const (
	defaultS3LimitGB = 9
	// capBytesPerGB holds 5% of the user's limit back, for what a count misses:
	// see Store.
	capBytesPerGB = 950_000_000
	// maxUncapped is the largest sealed lease or health record written without
	// regard to the cap: see write.
	maxUncapped = 4096
	// rereadAfter is how much may be written before a replica is measured again,
	// so that what other programs write is noticed.
	rereadAfter = 100_000_000
	usageTries  = 3
	// sharedSlots suits a far away replica. A chunk can be 8 MiB, and is held
	// twice while it is sealed, and three times while a stored copy is read back.
	sharedSlots = 16
)

// LimitsFor gives the cap in bytes of each replica that has one: 95% of its
// LimitGB. A remote replica always has one: a value that cannot be a limit means
// the default, not none.
func LimitsFor(rcs []config.ReplicaConfig) map[string]int64 {
	limits := map[string]int64{}
	for _, rc := range rcs {
		gb := rc.LimitGB
		// Written this way round so that NaN, which TOML accepts, is not usable.
		usable := gb > 0 && gb*1e9 < math.MaxInt64
		if !usable {
			if rc.Kind == "local" {
				continue
			}
			gb = defaultS3LimitGB
		}
		limits[rc.Name] = int64(gb * capBytesPerGB)
	}
	return limits
}

// Store replicates to several backends, the first being the one reads prefer.
// It is safe for concurrent use.
//
// One Store never starts a write that its count says would take a replica past
// its cap, but for the small records that write lets through. The count is the last reading plus what this Store has written since,
// so it misses what others, such as satchel on another machine, have written
// since that reading, and a write that failed here but was committed after it.
// The part of the user's limit that LimitsFor holds back is for those; it makes
// passing the limit unlikely, not impossible.
//
// Nor does it start one that would leave too little free on the disk of a replica
// on this machine: see Reserve of backend.Space, and Dip.
type Store struct {
	replicas []backend.Backend
	pol      chunker.Pol
	reread   int64 // rereadAfter; a field so that tests can scale it down

	// gate is a lock over the counts in quotas. It makes checking and reserving
	// on several replicas one step, and is held while a replica is measured, so
	// that no counted write can start during a reading (a write to replicas
	// without a cap does not take it). It is never held while data is sent, nor
	// needed to finish a write. A channel, so that a caller whose context ends
	// can stop waiting for it.
	gate   chan struct{}
	quotas map[string]*quota // by replica name; only the limited ones

	// slots has an item for each chunk that a blob holds beside the one it is at.
	// They are bounded for the whole Store because many blobs are worked on at
	// once. A blob never waits for one: it does without, so none can hold up
	// another.
	slots chan struct{}

	repaired atomic.Int64 // see Repaired

	// uploading holds the chunks being stored now, each with a channel that is
	// closed once that attempt is over, however it went.
	mu        sync.Mutex
	uploading map[crypt.ID]chan struct{}
	leftOut   map[string]int64 // size by replica and name; see LeftOut
}

// quota is one Store's running count of a limited replica. Of this Store's own
// writes it may count too much until the next reading, which alone lowers used.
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
	s := &Store{replicas: replicas, pol: pol, reread: rereadAfter, gate: make(chan struct{}, 1), quotas: map[string]*quota{},
		slots: make(chan struct{}, sharedSlots), uploading: map[crypt.ID]chan struct{}{},
		leftOut: map[string]int64{}}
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
	// With nothing to count there is no reason to wait behind a reading. quotas
	// does not change after New, so this needs no lock.
	if !slices.ContainsFunc(targets, func(r backend.Backend) bool { return s.quotas[r.Name()] != nil }) {
		return func() {}, nil
	}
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
		if !q.read || q.sinceRead >= s.reread {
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
//
// Small objects under sessions/ are written without that: each replaces itself,
// so they cannot add up, and a full replica must not stop a session coming home
// or leave an old health record standing. Usage still counts them.
func (s *Store) write(ctx context.Context, name string, data []byte, targets ...backend.Backend) error {
	if !strings.HasPrefix(name, "sessions/") || len(data) > maxUncapped {
		if strings.HasPrefix(name, "snapshots/") {
			ctx = Dip(ctx, ForIndex) // a manifest is as small
		}
		if err := checkDisks(ctx, int64(len(data)), targets); err != nil {
			return fmt.Errorf("write %q: %w", name, err)
		}
		release, err := s.reserve(ctx, int64(len(data)), targets)
		if err != nil {
			return fmt.Errorf("write %q: %w", name, err)
		}
		defer release()
	}
	for _, r := range targets {
		if err := r.Put(ctx, name, data); err != nil {
			return fmt.Errorf("write %q: %w", name, err)
		}
	}
	return nil
}

// Into how many parts Dip divides the reserve of a disk, of which one is left.
const (
	// ForFiles is for a snapshot whose files fitted beside the whole reserve when
	// it was begun, so that a little that others write does not end it, and for one
	// that adds only a little.
	ForFiles = 2
	// ForIndex is for what describes a snapshot: small beside its files, and
	// written also if no file is new.
	ForIndex = 8
)

type dip struct{}

// Dip returns a context with which writes may use a disk's reserve, but for one
// of so many parts of it.
func Dip(ctx context.Context, parts int64) context.Context {
	return context.WithValue(ctx, dip{}, parts)
}

// onDisk is a replica on this machine.
type onDisk interface {
	Space(ctx context.Context) (s backend.Space, known bool, err error)
}

// checkDisks refuses a write that would leave too little on the disk of any
// target. The disk is asked each time, as others write to it. A few writes at once
// can each pass and together take a little of what is to be left.
func checkDisks(ctx context.Context, size int64, targets []backend.Backend) error {
	parts, ok := ctx.Value(dip{}).(int64)
	if !ok {
		parts = 1
	}
	for _, r := range targets {
		on, ok := r.(onDisk)
		if !ok {
			continue
		}
		s, known, err := on.Space(ctx)
		if err != nil {
			return err
		}
		if keep := s.Reserve() / parts; known && size > s.Free-keep {
			return &SpaceError{Replicas: []string{r.Name()}, Need: size, Free: s.Free, Keep: keep}
		}
	}
	return nil
}

// Disk is one that replicas are on.
type Disk struct {
	backend.Space
	Replicas []string // in order
}

// Disks returns the disks of the replicas on this machine that say how much space
// they have.
func (s *Store) Disks(ctx context.Context) ([]Disk, error) {
	var all []Disk
	for _, r := range s.replicas {
		on, ok := r.(onDisk)
		if !ok {
			continue
		}
		space, known, err := on.Space(ctx)
		if err != nil {
			return nil, err
		}
		if !known {
			continue
		}
		i := slices.IndexFunc(all, func(d Disk) bool { return d.Disk == space.Disk })
		if i < 0 {
			i, all = len(all), append(all, Disk{Space: space})
		}
		all[i].Replicas = append(all[i].Replicas, r.Name())
	}
	return all, nil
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
// them, counting writes in flight, or math.MaxInt64 if none is capped. The space
// on disks is no part of it: see Disks.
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
	plain, err := d.Open(crypt.ChunkPlace(id), sealed)
	if err != nil || d.ChunkID(plain) != id {
		return nil, false
	}
	return plain, true
}

// claim waits until no other caller is storing the chunk, and then keeps others
// out until done is called. Two at once would both send it, and count it twice
// against a cap.
func (s *Store) claim(ctx context.Context, id crypt.ID) (done func(), err error) {
	for {
		s.mu.Lock()
		other := s.uploading[id]
		if other == nil {
			mine := make(chan struct{})
			s.uploading[id] = mine
			s.mu.Unlock()
			return func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				delete(s.uploading, id)
				close(mine)
			}, nil
		}
		s.mu.Unlock()
		// Whether it succeeded is not passed on: the replicas are asked again.
		select {
		case <-other:
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for another upload: %w", ctx.Err())
		}
	}
}

type readBack struct{}

// readTries is how often ReadBack reads a copy, as a download can break off.
const readTries = 3

// Reading is what one save with ReadBack has found.
type Reading struct {
	mu       sync.Mutex
	done     map[crypt.ID]bool // chunks that need no second look
	repaired int64
	failed   int64
	why      error
}

// Repaired is how many damaged copies have been stored again.
func (r *Reading) Repaired() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.repaired
}

// Failed is how many copies are there but could not be read, or are damaged and
// could not be replaced, and why the first of them could not.
func (r *Reading) Failed() (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed, r.why
}

func (r *Reading) isDone(id crypt.ID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.done[id]
}

func (r *Reading) finish(id crypt.ID, repaired int64, failed []error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done[id] = true
	r.repaired += repaired
	r.failed += int64(len(failed))
	if r.why == nil && len(failed) > 0 {
		r.why = failed[0]
	}
}

// ReadBack returns a context with which PutChunk reads the copies that are stored
// already, and replaces the damaged ones, instead of only looking whether there
// are any. This costs a download of all that is stored of what is put, once for
// each chunk. A copy that cannot be read or replaced does not fail the save, which
// is then no worse than one without this: see Failed.
func ReadBack(ctx context.Context) (context.Context, *Reading) {
	r := &Reading{done: map[crypt.ID]bool{}}
	return context.WithValue(ctx, readBack{}, r), r
}

// look says whether r has the chunk. If the copy is to be read it also says whether
// that is damaged, or in unread why it could not be read though it is there.
func look(ctx context.Context, r backend.Backend, d crypt.Domain, id crypt.ID, read bool) (there, damaged bool, unread, err error) {
	name := chunkName(id)
	for range readTries {
		if !read {
			break
		}
		var sealed []byte
		sealed, unread = readCopy(ctx, r, name)
		if errors.Is(unread, backend.ErrNotFound) {
			return false, false, nil, nil
		}
		if unread == nil {
			_, ok := openChunk(d, id, sealed)
			return true, !ok, nil, nil
		}
		if ctx.Err() != nil {
			return false, false, nil, unread
		}
	}
	there, err = r.Exists(ctx, name)
	if err != nil || !there {
		return false, false, nil, err
	}
	return true, false, unread, nil
}

// PutChunk stores plain on every replica that lacks it and returns its ID. A
// damaged copy counts as lacking only with ReadBack.
func (s *Store) PutChunk(ctx context.Context, d crypt.Domain, plain []byte) (crypt.ID, error) {
	id := d.ChunkID(plain)
	name := chunkName(id)
	done, err := s.claim(ctx, id)
	if err != nil {
		return crypt.ID{}, fmt.Errorf("store chunk %s: %w", id, err)
	}
	defer done()
	reading, read := ctx.Value(readBack{}).(*Reading)
	if read && reading.isDone(id) {
		return id, nil
	}
	var missing, damaged []backend.Backend
	var failed []error
	for _, r := range s.replicas {
		there, bad, unread, err := look(ctx, r, d, id, read)
		switch {
		case err != nil:
			return crypt.ID{}, fmt.Errorf("store chunk %s: %w", id, err)
		case !there:
			missing = append(missing, r)
		case bad:
			damaged = append(damaged, r)
		case unread != nil:
			failed = append(failed, fmt.Errorf("read chunk %s: %w", id, unread))
		}
	}
	if len(missing)+len(damaged) == 0 {
		if read {
			reading.finish(id, 0, failed)
		}
		return id, nil
	}
	sealed := d.Seal(crypt.ChunkPlace(id), plain)
	if len(missing) > 0 {
		if err := s.write(ctx, name, sealed, missing...); err != nil {
			return crypt.ID{}, fmt.Errorf("store chunk %s: %w", id, err)
		}
	}
	var repaired int64
	for _, r := range damaged {
		err := s.write(ctx, name, sealed, r)
		if ctx.Err() != nil {
			return crypt.ID{}, fmt.Errorf("store chunk %s: %w", id, errors.Join(err, ctx.Err()))
		}
		if err != nil {
			failed = append(failed, fmt.Errorf("replace a damaged copy: %w", err))
			continue
		}
		repaired++
		s.repaired.Add(1)
	}
	if read {
		reading.finish(id, repaired, failed)
	}
	return id, nil
}

// readCopy is r.Get, but that a copy too large to be satchel's is returned as an
// empty one, which is not valid either: the replica did answer.
func readCopy(ctx context.Context, r backend.Backend, name string) ([]byte, error) {
	sealed, err := r.Get(ctx, name)
	if errors.Is(err, backend.ErrTooLarge) {
		return nil, nil
	}
	return sealed, err
}

// readValid tries the replicas in order until valid accepts a copy, then, if
// repair is set, rewrites the missing and invalid copies on the replicas before
// it. Only an object that is never rewritten may be repaired: a newer value can
// arrive between reading a copy and writing it elsewhere. With no valid copy it
// returns why a replica did not answer, if one did not: a good copy may be
// there. Otherwise it returns ErrCorrupt if there was any copy, and
// backend.ErrNotFound if there was none.
func (s *Store) readValid(ctx context.Context, name string, repair bool, valid func(sealed []byte) bool) error {
	var bad []backend.Backend
	var unanswered error
	invalid := false
	for _, r := range s.replicas {
		sealed, err := readCopy(ctx, r, name)
		switch {
		case errors.Is(err, backend.ErrNotFound):
			bad = append(bad, r)
		case err != nil:
			unanswered = errors.Join(unanswered, err)
		case valid(sealed):
			if !repair {
				return nil
			}
			for _, b := range bad {
				if isLeftOut(ctx, b.Name()) {
					s.leaveOut(b, name, sealed)
					continue
				}
				// The caller has its data, so a repair that fails or does not fit
				// is left for Check to report.
				err := s.write(ctx, name, sealed, b)
				if err == nil {
					s.repaired.Add(1)
				}
				if errors.Is(err, ErrNoSpace) {
					s.leaveOut(b, name, sealed)
				}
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

// Repaired is how many missing or invalid copies this Store has rewritten, those
// that a mere read or a save with ReadBack came across included.
func (s *Store) Repaired() int64 { return s.repaired.Load() }

type leaveOut struct{}

// LeaveOut returns a context with which reads do not repair what the named
// replicas lack. It is left for Check, or for the next time it is stored.
func LeaveOut(ctx context.Context, replicas []string) context.Context {
	return context.WithValue(ctx, leaveOut{}, replicas)
}

func isLeftOut(ctx context.Context, replica string) bool {
	names, _ := ctx.Value(leaveOut{}).([]string)
	return slices.Contains(names, replica)
}

func (s *Store) leaveOut(r backend.Backend, name string, sealed []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leftOut[r.Name()+"/"+name] = int64(len(sealed))
}

// LeftOut is the size in bytes of the copies that this Store's reads have left
// bad because of LeaveOut or because their disk has no room.
func (s *Store) LeftOut() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total int64
	for _, size := range s.leftOut {
		total += size
	}
	return total
}

// Folders returns the folder of each replica that is one on this machine, by the
// replica's name.
func (s *Store) Folders() map[string]string {
	folders := map[string]string{}
	for _, r := range s.replicas {
		if l, ok := r.(interface{ Folder() string }); ok {
			folders[r.Name()] = l.Folder()
		}
	}
	return folders
}

// GetChunk returns the chunk's verified plaintext.
func (s *Store) GetChunk(ctx context.Context, d crypt.Domain, id crypt.ID) ([]byte, error) {
	var plain []byte
	err := s.readValid(ctx, chunkName(id), true, func(sealed []byte) (ok bool) {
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

// Splitting is done with these, kept for reuse: a capture works on many files at
// once, and most are far smaller than the chunker's buffers.
var (
	// A source no longer than MinSize is a single chunk. The extra byte tells
	// whether it is longer.
	heads = sync.Pool{New: func() any { return new([chunker.MinSize + 1]byte) }}
	// splitters are for longer sources.
	splitters sync.Pool
)

type splitter struct {
	chunker *chunker.Chunker
	chunk   [chunker.MaxSize]byte
}

// Split cuts r into chunks as PutBlob does and hands each to fn in order, holding
// one at a time. fn must not keep the slice, which is reused. A source that fails,
// or is cut off, is an error; an error from fn stops the split and is returned as
// it is.
func (s *Store) Split(r io.Reader, fn func(plain []byte) error) error {
	src := &sourceReader{r: r}
	head := heads.Get().(*[chunker.MinSize + 1]byte)
	defer heads.Put(head)
	n, err := io.ReadFull(src, head[:])
	// ReadFull drops an error that comes with the bytes that fill the buffer.
	if src.err != nil {
		return fmt.Errorf("read: %w", src.err)
	}
	switch {
	case err == io.EOF:
		return nil
	case err == io.ErrUnexpectedEOF: // the source ended: src would hide a real one
		return fn(head[:n])
	case err != nil:
		return fmt.Errorf("read: %w", err)
	}

	rest := io.MultiReader(bytes.NewReader(head[:]), src)
	sp, _ := splitters.Get().(*splitter)
	if sp == nil {
		sp = &splitter{chunker: chunker.New(rest, s.pol)}
	} else {
		sp.chunker.Reset(rest, s.pol)
	}
	defer splitters.Put(sp)
	for {
		chunk, err := sp.chunker.Next(sp.chunk[:])
		if src.err != nil {
			return fmt.Errorf("read: %w", src.err)
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("split: %w", err)
		}
		if err := fn(chunk.Data); err != nil {
			return err
		}
	}
}

// trySlot takes a slot if one is free; giveSlot gives it back.
func (s *Store) trySlot() bool {
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *Store) giveSlot() { <-s.slots }

// PutBlob splits r into chunks, stores them, several at once, and returns their
// IDs in order and the number of bytes read. It holds the chunk it is at and, in
// slots, copies of those before it that are still being stored.
func (s *Store) PutBlob(ctx context.Context, d crypt.Domain, r io.Reader) ([]crypt.ID, int64, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex // guards ids, which grows while earlier ones are filled in
	var ids []crypt.ID
	var total int64
	put := func(i int, plain []byte) error {
		id, err := s.PutChunk(ctx, d, plain)
		if err != nil {
			cancel(err) // only the first cause is kept
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		ids[i] = id
		return nil
	}
	var storing sync.WaitGroup
	err := s.Split(r, func(plain []byte) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		mu.Lock()
		i := len(ids)
		ids = append(ids, crypt.ID{})
		mu.Unlock()
		total += int64(len(plain))
		// Only the last chunk is this short: there is nothing to go on to.
		if len(plain) < chunker.MinSize || !s.trySlot() {
			return put(i, plain)
		}
		own := bytes.Clone(plain) // Split reuses it
		storing.Go(func() {
			defer s.giveSlot()
			_ = put(i, own) // the cause has its error
		})
		return nil
	})
	if err != nil {
		cancel(err)
	}
	storing.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, 0, fmt.Errorf("store blob: %w", err)
	}
	return ids, total, nil
}

// Stored returns the chunks already on every replica that has a cap, from one
// listing of each: those that cost no room to store again. It is empty when no
// replica has one.
func (s *Store) Stored(ctx context.Context) (map[crypt.ID]bool, error) {
	var stored map[crypt.ID]bool
	for _, r := range s.replicas {
		if s.quotas[r.Name()] == nil {
			continue
		}
		on, err := chunksOn(ctx, r)
		if err != nil {
			return nil, err
		}
		if stored != nil {
			maps.DeleteFunc(on, func(id crypt.ID, _ bool) bool { return !stored[id] })
		}
		stored = on
	}
	if stored == nil {
		stored = map[crypt.ID]bool{}
	}
	return stored, nil
}

// StoredOn returns the chunks that the named replica has, whether or not they are
// good.
func (s *Store) StoredOn(ctx context.Context, replica string) (map[crypt.ID]bool, error) {
	for _, r := range s.replicas {
		if r.Name() == replica {
			return chunksOn(ctx, r)
		}
	}
	return nil, fmt.Errorf("list stored chunks: no replica %q", replica)
}

func chunksOn(ctx context.Context, r backend.Backend) (map[crypt.ID]bool, error) {
	names, err := r.List(ctx, "chunks/")
	if err != nil {
		return nil, fmt.Errorf("list stored chunks: %w", err)
	}
	on := make(map[crypt.ID]bool, len(names))
	for _, name := range names {
		// Anything else under chunks/ is not a chunk.
		if id, err := crypt.ParseID(path.Base(name)); err == nil && chunkName(id) == name {
			on[id] = true
		}
	}
	return on, nil
}

// GetBlob writes the chunks' plaintext to w, in order, reading several at once.
// It holds the chunk that is to be written next and, in slots, those read ahead.
// On error w holds only a part.
func (s *Store) GetBlob(ctx context.Context, d crypt.Domain, ids []crypt.ID, w io.Writer) error {
	ctx, cancel := context.WithCancelCause(ctx)
	var ahead []chan []byte // the chunks after the one that is next, each with a slot
	var reading sync.WaitGroup
	defer func() {
		cancel(nil)
		reading.Wait()
		for range ahead {
			s.giveSlot()
		}
	}()
	// get returns nothing if it fails, and the cause then has the error.
	get := func(id crypt.ID) []byte {
		plain, err := s.GetChunk(ctx, d, id)
		if err != nil {
			cancel(err) // only the first cause is kept
		}
		return plain
	}
	started := 0 // how many of ids have been read or are being read
	for i, id := range ids {
		// The next one is read here, without a slot, unless that has begun: were
		// it to wait for one, those ahead of it could hold them all.
		here := started == i
		if here {
			started++
		}
		for started < len(ids) && s.trySlot() {
			id, result := ids[started], make(chan []byte, 1)
			ahead = append(ahead, result)
			reading.Go(func() { result <- get(id) })
			started++
		}
		var plain []byte
		if here {
			plain = get(id)
		} else {
			plain = <-ahead[0]
		}
		if ctx.Err() != nil {
			return fmt.Errorf("read blob: %w", context.Cause(ctx))
		}
		if _, err := w.Write(plain); err != nil {
			return fmt.Errorf("read blob: write: %w", err)
		}
		if !here {
			ahead = ahead[1:]
			s.giveSlot()
		}
	}
	return nil
}

// PutSealed stores v, encrypted, under name on all replicas. It writes them in
// reverse order, so the one reads prefer changes last: if a write fails part way,
// and that replica holds a valid old copy and answers reads, the old value stays
// in effect.
// Callers must not write one name from two places at once, or replicas can be
// left disagreeing.
func (s *Store) PutSealed(ctx context.Context, d crypt.Domain, name string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode %q: %w", name, err)
	}
	sealed := d.Seal(crypt.ObjectPlace(name), data)
	if len(sealed) > backend.MaxObject {
		return fmt.Errorf("write %q: %w", name, backend.ErrTooLarge) // and could not be read again
	}
	targets := slices.Clone(s.replicas)
	slices.Reverse(targets)
	return s.write(ctx, name, sealed, targets...)
}

// GetSealed decodes into v what PutSealed stored under name. It returns
// backend.ErrNotFound if no replica has the object. Only names under snapshots/,
// which are never rewritten, are repaired: repairing a lease could put an old
// one over a newer one, even one written by another process.
func (s *Store) GetSealed(ctx context.Context, d crypt.Domain, name string, v any) error {
	_, err := s.GetSealedAs(ctx, d, name, "", v)
	return err
}

// Digest is what tells one value stored by PutSealed from any other: the SHA-256
// of its JSON, in hex.
func Digest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

// GetSealedAs is GetSealed for the value with this Digest, or for any if it is "",
// and returns the digest. A copy with another value counts as damaged, however
// well it is sealed: a past host still has the session's keys.
func (s *Store) GetSealedAs(ctx context.Context, d crypt.Domain, name, digest string, v any) (string, error) {
	var value json.RawMessage
	err := s.readValid(ctx, name, strings.HasPrefix(name, "snapshots/"), func(sealed []byte) (ok bool) {
		value, ok = openSealedAs(d, name, digest, sealed)
		return ok
	})
	if err != nil {
		return "", fmt.Errorf("read %q: %w", name, err)
	}
	if err := json.Unmarshal(value, v); err != nil {
		return "", fmt.Errorf("decode %q: %w: %w", name, ErrCorrupt, err)
	}
	return Digest(value), nil
}

// EachSealed returns what every replica has under name, for a value of which the
// replicas may hold different ones, and how many replicas lack it. Beside the
// values that could be read, the error says why if a replica did not answer, and
// matches ErrCorrupt if all did and a copy is damaged.
func (s *Store) EachSealed(ctx context.Context, d crypt.Domain, name string) (values []json.RawMessage, missing int, err error) {
	var damaged, unanswered error
	for _, r := range s.replicas {
		sealed, err := readCopy(ctx, r, name)
		switch {
		case errors.Is(err, backend.ErrNotFound):
			missing++
		case err != nil:
			unanswered = errors.Join(unanswered, err)
		default:
			value, ok := openSealed(d, name, sealed)
			if ok {
				values = append(values, value)
				continue
			}
			damaged = errors.Join(damaged, fmt.Errorf("the copy on %q: %w", r.Name(), ErrCorrupt))
		}
	}
	// What did not answer may hold what the damaged copy did.
	if unanswered != nil {
		return values, missing, fmt.Errorf("read %q: %w", name, unanswered)
	}
	if damaged != nil {
		return values, missing, fmt.Errorf("read %q: %w", name, damaged)
	}
	return values, missing, nil
}

// SealedCopies is what CheckSealed found of one object.
type SealedCopies struct {
	Valid int // after repairs
	// Full is the replicas that still lack it, having refused it for lack of
	// room. Without any valid copy there is nothing to give them.
	Full []string
	// NoSpace has the refusals of those of them that lack it on their disk.
	NoSpace map[string]error
}

// CheckSealed is CheckDetail for one object stored by PutSealed. Only a name
// under snapshots/ is accepted: those are never rewritten, while copying an old
// lease or record could put it over a newer one. digest is as for GetSealedAs.
func (s *Store) CheckSealed(ctx context.Context, d crypt.Domain, name, digest string) (SealedCopies, error) {
	if !strings.HasPrefix(name, "snapshots/") {
		return SealedCopies{}, fmt.Errorf("check %q: only objects under snapshots/ can be repaired", name)
	}
	var found SealedCopies
	var good []byte
	var bad []backend.Backend
	for _, r := range s.replicas {
		sealed, err := readCopy(ctx, r, name)
		if errors.Is(err, backend.ErrNotFound) {
			bad = append(bad, r)
			continue
		}
		if err != nil {
			return SealedCopies{}, fmt.Errorf("check %q: %w", name, err)
		}
		if _, ok := openSealedAs(d, name, digest, sealed); ok {
			good = sealed
			found.Valid++
		} else {
			bad = append(bad, r)
		}
	}
	if good == nil {
		return found, nil
	}
	for _, r := range bad {
		switch err := s.write(ctx, name, good, r); {
		case err == nil:
			found.Valid++
			s.repaired.Add(1)
		case errors.Is(err, ErrStorageLimit), errors.Is(err, ErrNoSpace):
			found.Full = append(found.Full, r.Name())
			noteNoSpace(&found.NoSpace, r, err)
		default:
			return SealedCopies{}, fmt.Errorf("repair %q: %w", name, err)
		}
	}
	return found, nil
}

// openSealed returns the value if sealed really is the object called name.
func openSealed(d crypt.Domain, name string, sealed []byte) (json.RawMessage, bool) {
	value, err := d.Open(crypt.ObjectPlace(name), sealed)
	if err != nil || !json.Valid(value) {
		return nil, false
	}
	return value, true
}

// openSealedAs is openSealed for the value with this digest, or for any if it is "".
func openSealedAs(d crypt.Domain, name, digest string, sealed []byte) (json.RawMessage, bool) {
	value, ok := openSealed(d, name, sealed)
	if !ok || digest != "" && Digest(value) != digest {
		return nil, false
	}
	return value, true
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

// Health is what Check found. Chunks, FullyReplicated and Lost count distinct
// chunks; Missing, Corrupt and Repaired count copies. MinCopies is the fewest
// valid copies of any chunk after repairs, and Lost the chunks with none.
type Health struct {
	Replicas, Chunks, FullyReplicated, Missing, Corrupt, Repaired int
	MinCopies, Lost                                               int
}

// Findings says which chunks and replicas are behind the counts of a Health. It
// is apart from it because a Health is kept as a record, and these are not.
type Findings struct {
	Lost []crypt.ID // the chunks with no valid copy
	// Full has, for each replica that refused a repair for lack of room, the
	// chunks it still lacks that another holds. No other repair can fail and
	// leave a result.
	Full map[string]int
	// NoSpace has the refusals of those of them that lack it on their disk.
	NoSpace map[string]error
}

// Check is CheckDetail without the findings.
func (s *Store) Check(ctx context.Context, d crypt.Domain, ids []crypt.ID) (Health, error) {
	health, _, err := s.CheckDetail(ctx, d, ids)
	return health, err
}

// CheckDetail verifies every copy of the chunks on every replica and rewrites
// the bad ones from a good one. Once a replica refuses a repair for lack of
// room, its other bad copies are left, and counted as bad, without trying. It
// fails, with no results, if a replica does not answer or a repair fails for any
// other reason.
func (s *Store) CheckDetail(ctx context.Context, d crypt.Domain, ids []crypt.ID) (Health, Findings, error) {
	seen := map[crypt.ID]bool{}
	var distinct []crypt.ID
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			distinct = append(distinct, id)
		}
	}
	c := checker{
		store:  s,
		health: Health{Replicas: len(s.replicas), Chunks: len(distinct), MinCopies: len(s.replicas)},
		full:   map[string]bool{},
	}
	// A chunk is small and a replica far away, so waiting for one answer at a
	// time would take most of a check.
	lost := make([]bool, len(distinct))
	err := parallel.ForEach(ctx, len(distinct), func(ctx context.Context, i int) (err error) {
		lost[i], err = c.chunk(ctx, d, distinct[i])
		return err
	})
	if err != nil {
		return Health{}, Findings{}, err
	}
	for i, id := range distinct {
		if lost[i] {
			c.found.Lost = append(c.found.Lost, id)
		}
	}
	return c.health, c.found, nil
}

// checker is one CheckDetail. Copies are read several at a time, but repaired
// one at a time: after a refusal no other repair is tried on that replica.
type checker struct {
	store *Store

	mu     sync.Mutex // held for a chunk's repairs, and guards what follows
	health Health
	found  Findings        // Lost is left to CheckDetail, which knows the order
	full   map[string]bool // replicas that have refused a repair
}

// chunk checks and repairs one chunk, and reports whether no valid copy exists.
func (c *checker) chunk(ctx context.Context, d crypt.Domain, id crypt.ID) (lost bool, err error) {
	name := chunkName(id)
	var good []byte
	var missing, corrupt []backend.Backend
	for _, r := range c.store.replicas {
		sealed, err := readCopy(ctx, r, name)
		if errors.Is(err, backend.ErrNotFound) {
			missing = append(missing, r)
			continue
		}
		if err != nil {
			return false, fmt.Errorf("check chunk %s: %w", id, err)
		}
		if _, ok := openChunk(d, id, sealed); ok {
			good = sealed
		} else {
			corrupt = append(corrupt, r)
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	stillMissing, err := c.repair(ctx, id, good, missing)
	if err != nil {
		return false, err
	}
	stillCorrupt, err := c.repair(ctx, id, good, corrupt)
	if err != nil {
		return false, err
	}
	c.health.Missing += stillMissing
	c.health.Corrupt += stillCorrupt
	if stillMissing+stillCorrupt == 0 {
		c.health.FullyReplicated++
	}
	copies := len(c.store.replicas) - stillMissing - stillCorrupt
	c.health.MinCopies = min(c.health.MinCopies, copies)
	if copies == 0 {
		c.health.Lost++
	}
	return copies == 0, nil
}

// repair writes good, unless it is nil, to the replicas whose copy is bad, and
// returns how many are still bad. The caller holds mu.
func (c *checker) repair(ctx context.Context, id crypt.ID, good []byte, bad []backend.Backend) (left int, err error) {
	for _, r := range bad {
		if good == nil {
			left++
			continue
		}
		// Every further refusal would cost a billed listing.
		if c.full[r.Name()] {
			left++
			c.found.full(r.Name())
			continue
		}
		switch err := c.store.write(ctx, chunkName(id), good, r); {
		case err == nil:
			c.health.Repaired++
			c.store.repaired.Add(1)
		case errors.Is(err, ErrStorageLimit), errors.Is(err, ErrNoSpace):
			c.full[r.Name()] = true
			noteNoSpace(&c.found.NoSpace, r, err)
			c.found.full(r.Name())
			left++
		default:
			return 0, fmt.Errorf("repair chunk %s: %w", id, err)
		}
	}
	return left, nil
}

func noteNoSpace(all *map[string]error, r backend.Backend, err error) {
	if !errors.Is(err, ErrNoSpace) {
		return
	}
	if *all == nil {
		*all = map[string]error{}
	}
	(*all)[r.Name()] = err
}

func (f *Findings) full(replica string) {
	if f.Full == nil {
		f.Full = map[string]int{}
	}
	f.Full[replica]++
}
