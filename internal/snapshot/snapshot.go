// Package snapshot saves what a session has changed in its filesystem since the
// base image, and writes it back onto a fresh copy of that image.
//
// An index holds regular files, folders and symlinks, with their mode, owner and
// modification time. Sockets, pipes and devices are left out. Hard links become
// separate files, extended attributes (file capabilities among them) are not
// kept, and the holes of sparse files are filled with zeros.
//
// Nothing here follows a symlink below the root it is given, and nothing stored
// is ever deleted.
package snapshot

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/restic/chunker"
	"golang.org/x/sys/unix"

	"satchel/internal/crypt"
	"satchel/internal/envdiff"
	"satchel/internal/parallel"
	"satchel/internal/store"
)

// Entry is one path that differs from the base image.
type Entry struct {
	Path     string
	Mode     fs.FileMode
	MTime    int64 // unix nanos
	Size     int64 // of a regular file: the bytes its chunks hold
	UID, GID int
	Link     string     `json:",omitempty"`
	Chunks   []crypt.ID `json:",omitempty"`
	Deleted  bool       `json:",omitempty"` // then only Path means anything
}

// Index is every difference from the base image, sorted by path.
type Index struct{ Entries []Entry }

// Paths and link targets are arbitrary bytes, which JSON strings cannot hold.
// Those that are not UTF-8 are encoded as envdiff.BaseIndex encodes them. A real
// path starts with "/", so the prefix is unambiguous.
const rawPathPrefix = "base64:"

type plainEntry Entry // without the methods

type storedEntry struct {
	plainEntry
	RawLink []byte `json:",omitempty"`
}

// MarshalJSON keeps names that are not valid UTF-8 intact.
func (e Entry) MarshalJSON() ([]byte, error) {
	s := storedEntry{plainEntry: plainEntry(e)}
	if !utf8.ValidString(e.Link) {
		s.Link, s.RawLink = "", []byte(e.Link)
	}
	if !utf8.ValidString(e.Path) {
		s.Path = rawPathPrefix + base64.StdEncoding.EncodeToString([]byte(e.Path))
	}
	return json.Marshal(s)
}

// UnmarshalJSON reverses MarshalJSON.
func (e *Entry) UnmarshalJSON(data []byte) error {
	var s storedEntry
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("decode index entry: %w", err)
	}
	if encoded, ok := strings.CutPrefix(s.Path, rawPathPrefix); ok {
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return fmt.Errorf("decode index path %q: %w", s.Path, err)
		}
		s.Path = string(raw)
	}
	if s.RawLink != nil {
		s.Link = string(s.RawLink)
	}
	*e = Entry(s.plainEntry)
	return nil
}

// Manifest describes one snapshot. It is stored last, so that a snapshot is only
// visible once everything it refers to is stored.
type Manifest struct {
	ID, Session, Parent, Host, BaseImage string
	Created                              time.Time
	Index                                []crypt.ID // the chunks of the index
}

const (
	idTimeLayout = "20060102T150405Z"
	idRandom     = 4 // bytes
	idLength     = len(idTimeLayout) + 1 + 2*idRandom
)

// NewID returns an ID that sorts by time and, if parent is an ID, after it: the
// clock of a rented host can be behind that of the host that made the parent.
func NewID(now time.Time, parent string) string {
	at := now.UTC().Truncate(time.Second)
	// Within one second the random part would decide, so that is not after.
	if was, ok := idTime(parent); ok && !at.After(was) {
		at = was.Add(time.Second)
	}
	var suffix [idRandom]byte
	rand.Read(suffix[:]) // never returns an error: it crashes the program instead
	return at.Format(idTimeLayout) + "-" + hex.EncodeToString(suffix[:])
}

// idTime returns the time in id, if id is a snapshot ID.
func idTime(id string) (time.Time, bool) {
	if len(id) != idLength || id[len(idTimeLayout)] != '-' {
		return time.Time{}, false
	}
	suffix := id[len(idTimeLayout)+1:]
	if raw, err := hex.DecodeString(suffix); err != nil || hex.EncodeToString(raw) != suffix {
		return time.Time{}, false
	}
	at, err := time.Parse(idTimeLayout, id[:len(idTimeLayout)])
	return at, err == nil
}

// Ref names one snapshot and pins what is in it. The digest is of the manifest,
// which names the chunks of the index, which names those of every file, and a
// chunk's name is made from its content.
type Ref struct {
	ID     string `json:"id"`
	Digest string `json:"digest"` // store.Digest of the manifest
}

// Pinned reports whether r names a snapshot and its content.
func (r Ref) Pinned() bool {
	sum, err := hex.DecodeString(r.Digest)
	return ValidID(r.ID) && err == nil && len(sum) == sha256.Size && hex.EncodeToString(sum) == r.Digest
}

// ErrNoSnapshot reports a session that has never been saved.
var ErrNoSnapshot = errors.New("no snapshot")

// snapshotPrefix is where a session's manifests are.
func snapshotPrefix(session string) (string, error) {
	if session == "" || strings.Contains(session, "/") {
		return "", fmt.Errorf("invalid session name %q", session)
	}
	return "snapshots/" + session + "/", nil
}

// Save stores the index and then the manifest, which makes the snapshot visible.
// The chunks idx names must be stored already, as Capture leaves them.
//
// An error does not always mean that nothing became visible: a manifest that
// reached one replica and not another is a complete snapshot.
func Save(ctx context.Context, st *store.Store, d crypt.Domain, m Manifest, idx Index) (Ref, error) {
	prefix, err := snapshotPrefix(m.Session)
	if err != nil {
		return Ref{}, fmt.Errorf("save snapshot: %w", err)
	}
	// Latest passes over other names.
	if _, ok := idTime(m.ID); !ok {
		return Ref{}, fmt.Errorf("save snapshot: %q is not a snapshot ID", m.ID)
	}
	if m.Parent != "" && m.ID <= m.Parent {
		return Ref{}, fmt.Errorf("save snapshot %s: it does not sort after its parent %s", m.ID, m.Parent)
	}
	if err := checkIndexEntries(len(idx.Entries)); err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: %w", m.ID, err)
	}
	for _, e := range idx.Entries {
		if err := checkFileChunks(e.Path, int64(len(e.Chunks))); err != nil {
			return Ref{}, fmt.Errorf("save snapshot %s: %w", m.ID, err)
		}
	}
	if _, err := checkEntries(idx.Entries); err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: %w", m.ID, err)
	}
	data, err := json.Marshal(idx)
	if err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: encode index: %w", m.ID, err)
	}
	if err := checkIndexBytes(int64(len(data))); err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: %w", m.ID, err)
	}
	if m.Index, _, err = st.PutBlob(store.Dip(ctx, store.ForIndex), d, bytes.NewReader(data)); err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: index: %w", m.ID, err)
	}
	manifest, err := json.Marshal(m)
	if err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: encode manifest: %w", m.ID, err)
	}
	if err := st.PutSealed(ctx, d, prefix+m.ID, json.RawMessage(manifest)); err != nil {
		return Ref{}, fmt.Errorf("save snapshot %s: manifest: %w", m.ID, err)
	}
	return Ref{ID: m.ID, Digest: store.Digest(manifest)}, nil
}

// Read returns the snapshot that ref names. Without a digest it returns whatever
// is stored under the ID, which a past host can have put there.
func Read(ctx context.Context, st *store.Store, d crypt.Domain, session string, ref Ref) (Manifest, Index, error) {
	m, _, err := ReadManifest(ctx, st, d, session, ref)
	if err != nil {
		return Manifest{}, Index{}, err
	}
	idx, err := loadIndex(ctx, st, d, m)
	if err != nil {
		return Manifest{}, Index{}, fmt.Errorf("read snapshot %s of %q: %w", m.ID, session, err)
	}
	return m, idx, nil
}

// ReadManifest is Read without the index, for a caller that wants to look at an
// index too damaged to read. It returns the pinned ref of what it read.
func ReadManifest(ctx context.Context, st *store.Store, d crypt.Domain, session string, ref Ref) (Manifest, Ref, error) {
	prefix, err := snapshotPrefix(session)
	if err != nil {
		return Manifest{}, Ref{}, fmt.Errorf("read snapshot: %w", err)
	}
	if !ValidID(ref.ID) {
		return Manifest{}, Ref{}, fmt.Errorf("read snapshot: %q is not a snapshot ID", ref.ID)
	}
	var m Manifest
	digest, err := st.GetSealedAs(ctx, d, prefix+ref.ID, ref.Digest, &m)
	if err == nil && (m.ID != ref.ID || m.Session != session) {
		err = fmt.Errorf("its manifest is that of snapshot %q of session %q: %w", m.ID, m.Session, store.ErrCorrupt)
	}
	if err != nil {
		return Manifest{}, Ref{}, fmt.Errorf("read snapshot %s of %q: %w", ref.ID, session, err)
	}
	return m, Ref{ID: ref.ID, Digest: digest}, nil
}

// Pin returns the ref of a snapshot that only its ID is known of. It fails if the
// replicas hold different ones under that ID, as only one can be the real one.
func Pin(ctx context.Context, st *store.Store, d crypt.Domain, session, id string) (Ref, error) {
	prefix, err := snapshotPrefix(session)
	if err != nil {
		return Ref{}, fmt.Errorf("read snapshot: %w", err)
	}
	if !ValidID(id) {
		return Ref{}, fmt.Errorf("read snapshot: %q is not a snapshot ID", id)
	}
	copies, _, err := st.EachSealed(ctx, d, prefix+id)
	if err != nil && !errors.Is(err, store.ErrCorrupt) {
		return Ref{}, err
	}
	if len(copies) == 0 {
		return Ref{}, fmt.Errorf("read snapshot %s of %q: %w", id, session, store.ErrCorrupt)
	}
	ref := Ref{ID: id, Digest: store.Digest(copies[0])}
	for _, other := range copies[1:] {
		if store.Digest(other) != ref.Digest {
			return Ref{}, fmt.Errorf("snapshot %s of %q is not the same in every replica, so someone with access to the "+
				"storage has replaced it in one of them, and nothing shows which is the real one. If you are sure of one replica, such as the folder "+
				"on this machine, delete snapshots/%s/%s in the others and try again", id, session, session, id)
		}
	}
	return ref, nil
}

// Latest returns the session's newest snapshot, or ErrNoSnapshot. If the newest
// cannot be read it fails: going back to an older one would silently lose work.
// Nothing may be restored from what it says, as a past host can add snapshots:
// see session.Book.
func Latest(ctx context.Context, st *store.Store, d crypt.Domain, session string) (Manifest, Index, error) {
	id, err := latestID(ctx, st, session)
	if err != nil {
		return Manifest{}, Index{}, err
	}
	return Read(ctx, st, d, session, Ref{ID: id})
}

// LatestManifest is Latest without reading the index.
func LatestManifest(ctx context.Context, st *store.Store, d crypt.Domain, session string) (Manifest, error) {
	id, err := latestID(ctx, st, session)
	if err != nil {
		return Manifest{}, err
	}
	m, _, err := ReadManifest(ctx, st, d, session, Ref{ID: id})
	return m, err
}

// LatestTime returns when the session's newest snapshot was taken, or
// ErrNoSnapshot. It reads only the names, so it says nothing about whether the
// snapshot can be read.
func LatestTime(ctx context.Context, st *store.Store, session string) (string, time.Time, error) {
	id, err := latestID(ctx, st, session)
	if err != nil {
		return "", time.Time{}, err
	}
	at, _ := idTime(id) // latestID returns only IDs
	return id, at, nil
}

// ValidID reports whether id is a snapshot ID.
func ValidID(id string) bool {
	_, ok := idTime(id)
	return ok
}

// Time returns when the snapshot with this ID was taken, as its ID has it.
func Time(id string) time.Time {
	at, _ := idTime(id)
	return at
}

// IDs returns the IDs of the session's snapshots, the oldest first. It says
// nothing about whether they can be read, or who made them.
func IDs(ctx context.Context, st *store.Store, session string) ([]string, error) {
	prefix, err := snapshotPrefix(session)
	if err != nil {
		return nil, fmt.Errorf("find snapshots: %w", err)
	}
	names, err := st.List(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("find the snapshots of %q: %w", session, err)
	}
	// Sorted, and so are IDs by age.
	var ids []string
	for _, name := range names {
		if id := strings.TrimPrefix(name, prefix); ValidID(id) {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func latestID(ctx context.Context, st *store.Store, session string) (string, error) {
	ids, err := IDs(ctx, st, session)
	if err != nil {
		return "", err
	}
	if len(ids) == 0 {
		return "", fmt.Errorf("session %q: %w", session, ErrNoSnapshot)
	}
	return ids[len(ids)-1], nil
}

// What Latest reads of an index at most, and so what Save stores: a rented host
// can have stored any, and chunks can repeat, so what is stored says little of
// what it would take to read. A small file takes some 220 bytes, so there can be
// about 2.4 million of them, and each chunk 67. At twice the bytes, saving would
// take more than half the memory that a container has by default. Variables so
// that tests can lower them.
var (
	maxIndexBytes   int64 = 512 << 20
	maxIndexEntries       = 4_000_000
	maxFileChunks         = 900_000 // about 1.3 TB
)

// maxEntryBytes bounds one entry, which the decoder holds as a whole: it is
// more than the chunks and the path and link of any file take.
const maxEntryBytes = 64 << 20

// ErrIndexTooLarge reports a session of too many files for one snapshot.
var ErrIndexTooLarge = errors.New("the snapshot's list of files is too large")

// loadIndex decodes the index as it is read, so that its limits are checked
// before memory is used for what is beyond them. Copies that a replica lacks may
// use the reserve of its disk, as they may when a snapshot is saved.
func loadIndex(ctx context.Context, st *store.Store, d crypt.Domain, m Manifest) (Index, error) {
	ctx, cancel := context.WithCancel(store.Dip(ctx, store.ForIndex))
	defer cancel()
	r, w := io.Pipe()
	read := make(chan struct{})
	go func() {
		defer close(read)
		limited := &atMost{w: w, left: maxIndexBytes, beyond: ErrIndexTooLarge}
		_ = w.CloseWithError(st.GetBlob(ctx, d, m.Index, limited)) // always nil
	}()
	idx, err := decodeIndex(r)
	// Both end the reading if the decoder has given up.
	cancel()
	_ = r.Close() // always nil
	<-read
	if err != nil {
		return Index{}, fmt.Errorf("index: %w", err)
	}
	return idx, nil
}

// perEntry reads from r at most left bytes, which is set anew for each entry.
type perEntry struct {
	r    io.Reader
	left int
}

func (p *perEntry) Read(b []byte) (int, error) {
	if p.left <= 0 {
		return 0, fmt.Errorf("%w: one entry takes more than %d bytes", ErrIndexTooLarge, maxEntryBytes)
	}
	n, err := p.r.Read(b[:min(len(b), p.left)])
	p.left -= n
	return n, err
}

// decodeIndex decodes what json.Marshal makes of an Index. Each entry is checked
// before the next is read: one that holds nothing takes far more memory than text.
func decodeIndex(r io.Reader) (Index, error) {
	limited := &perEntry{r: r, left: maxEntryBytes}
	dec := json.NewDecoder(limited)
	next := func(want ...json.Token) (json.Token, error) {
		got, err := dec.Token()
		if err == nil && !slices.Contains(want, got) {
			err = errors.New("not a list of files")
		}
		if err != nil {
			return nil, fmt.Errorf("decode: %w", err)
		}
		return got, nil
	}
	if _, err := next(json.Delim('{')); err != nil {
		return Index{}, err
	}
	if _, err := next("Entries"); err != nil {
		return Index{}, err
	}
	list, err := next(json.Delim('['), nil)
	if err != nil {
		return Index{}, err
	}
	var idx Index
	if list != nil {
		idx.Entries = []Entry{}
		for dec.More() {
			if len(idx.Entries) == maxIndexEntries {
				return Index{}, fmt.Errorf("%w: more than %d entries", ErrIndexTooLarge, maxIndexEntries)
			}
			var e Entry
			if err := dec.Decode(&e); err != nil {
				return Index{}, fmt.Errorf("decode: %w", err)
			}
			if err := checkEntry(&e); err != nil {
				return Index{}, fmt.Errorf("entry %q: %w", e.Path, err)
			}
			idx.Entries = append(idx.Entries, e)
			limited.left = maxEntryBytes
		}
		if _, err := next(json.Delim(']')); err != nil {
			return Index{}, err
		}
	}
	if _, err := next(json.Delim('}')); err != nil {
		return Index{}, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return Index{}, errors.Join(errors.New("decode: more than a list of files"), err)
	}
	return idx, nil
}

// packAdvice ends the error for a list that is too long to save.
const packAdvice = "delete or pack folders of many small files, then save again; nothing on this machine was lost"

func checkIndexEntries(n int) error {
	if n > maxIndexEntries {
		return fmt.Errorf("%w: it has %d entries, and %d is the most: %s", ErrIndexTooLarge, n, maxIndexEntries, packAdvice)
	}
	return nil
}

func checkIndexBytes(n int64) error {
	if n > maxIndexBytes {
		return fmt.Errorf("%w: it takes %d bytes or more, and %d is the most: %s", ErrIndexTooLarge, n, maxIndexBytes, packAdvice)
	}
	return nil
}

func checkFileChunks(p string, n int64) error {
	if n > int64(maxFileChunks) {
		return fmt.Errorf("%w: the file %q has %d chunks or more, and %d is the most: split or delete it, then save again; "+
			"nothing on this machine was lost", ErrIndexTooLarge, p, n, maxFileChunks)
	}
	return nil
}

// checkIndexFits refuses, before anything is uploaded, entries without chunks yet
// whose index is sure to be refused by Save.
func checkIndexFits(entries []Entry) error {
	if err := checkIndexEntries(len(entries)); err != nil {
		return err
	}
	var least int64
	for _, e := range entries {
		chunks := (e.Size + chunker.MaxSize - 1) / chunker.MaxSize
		if err := checkFileChunks(e.Path, chunks); err != nil {
			return err
		}
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("encode index: %w", err)
		}
		least += int64(len(data)) + 1 + idJSON*chunks
	}
	return checkIndexBytes(least)
}

// errChanged marks an attempt during which a path vanished or changed type.
var errChanged = errors.New("changed while it was captured")

const captureAttempts = 3

// Tests use these to change the tree just after the diff, and then before each
// path is opened.
var (
	afterDiff  func()
	beforeRead func(p string)
)

// startingOver runs fn again for as long as the tree changes under it, then
// gives up with envdiff.ErrBusy.
func startingOver[T any](fn func() (T, error)) (T, error) {
	for attempt := 1; ; attempt++ {
		v, err := fn()
		if err == nil || !errors.Is(err, errChanged) {
			return v, err
		}
		if attempt == captureAttempts {
			var zero T
			return zero, fmt.Errorf("%w: %w", envdiff.ErrBusy, err)
		}
	}
}

// Capture stores the content of everything under root that differs from base and
// returns the index of the differences. Nothing is uploaded unless the snapshot
// fits under the storage cap and on the disks of the replicas here: if it does
// not, the error matches store.ErrStorageLimit or store.ErrNoSpace. It returns envdiff.ErrBusy if paths kept vanishing or
// changing type. A file that shrinks while it is read is stored as read; one
// that grows is read up to the size it had when opened.
//
// The credentials that envdiff.Credentials names, and those in secretFiles, which
// are clean absolute paths, are left out, whatever ex holds and under whatever
// name they are found.
func Capture(ctx context.Context, st *store.Store, d crypt.Domain, root string, base envdiff.BaseIndex, ex envdiff.Excludes, secretFiles []string) (Index, error) {
	// Every credential file seen by any try. One that is moved makes a try start
	// over, and the next must still know it under its new name.
	seen := map[version]bool{}
	idx, err := startingOver(func() (Index, error) { return captureOnce(ctx, st, d, root, base, ex, secretFiles, seen) })
	if err != nil {
		return Index{}, fmt.Errorf("capture %s: %w", root, err)
	}
	return idx, nil
}

func captureOnce(ctx context.Context, st *store.Store, d crypt.Domain, root string, base envdiff.BaseIndex, ex envdiff.Excludes, secretFiles []string, seen map[version]bool) (Index, error) {
	t, entries, first, err := changed(root, base, ex, secretFiles, seen)
	if err != nil {
		return Index{}, err
	}
	defer t.close()
	if err := checkIndexFits(entries); err != nil {
		return Index{}, err
	}
	if err := checkRoom(ctx, st, d, t, entries); err != nil {
		return Index{}, err
	}
	ctx = store.Dip(ctx, store.ForFiles)
	files := make([]identity, len(entries)) // of the files read
	err = parallel.ForEach(ctx, len(entries), func(ctx context.Context, i int) error {
		if entries[i].Deleted {
			return nil
		}
		e, file, err := read(ctx, st, d, t, entries[i])
		if err != nil {
			return fmt.Errorf("%s: %w", entries[i].Path, err)
		}
		entries[i], files[i] = e, file
		return nil
	})
	if err != nil {
		return Index{}, err
	}
	// A file that was read under another name may have been renamed onto a
	// credential's since: a program's temporary file.
	now, err := findCredentials(t, secretFiles)
	if err != nil {
		return Index{}, err
	}
	maps.Copy(seen, now.versions)
	for i, file := range files {
		// Or one that was a credential's and has been moved under the name read.
		if first.files[file] || now.files[file] {
			return Index{}, fmt.Errorf("%s: %w: it is a credential now", entries[i].Path, errChanged)
		}
	}
	// Paths are read at different moments, so a folder can have been replaced
	// after something below it was read. Such an index could not be restored.
	if _, err := checkEntries(entries); err != nil {
		return Index{}, fmt.Errorf("%w: %w", errChanged, err)
	}
	return Index{Entries: entries}, nil
}

// changed opens root and describes what differs from base, sorted by path and
// without content, leaving out credentials under whatever name. The caller
// closes the tree.
func changed(root string, base envdiff.BaseIndex, ex envdiff.Excludes, secretFiles []string, seen map[version]bool) (tree, []Entry, credentials, error) {
	t, err := openTree(root)
	if err != nil {
		return tree{}, nil, credentials{}, err
	}
	entries, secrets, err := differences(t, root, base, ex, secretFiles, seen)
	if err != nil {
		t.close()
		return tree{}, nil, credentials{}, err
	}
	return t, entries, secrets, nil
}

func differences(t tree, root string, base envdiff.BaseIndex, ex envdiff.Excludes, secretFiles []string, seen map[version]bool) ([]Entry, credentials, error) {
	secrets, err := findCredentials(t, secretFiles)
	if err != nil {
		return nil, credentials{}, err
	}
	maps.Copy(seen, secrets.versions)
	changes, err := envdiff.Diff(root, base, slices.Concat(ex, envdiff.SecretFiles(secretFiles), secrets.paths))
	if err != nil {
		return nil, credentials{}, err
	}
	if afterDiff != nil {
		afterDiff()
	}
	var entries []Entry
	for _, c := range changes {
		if c.Kind == envdiff.Deleted {
			// The scan also misses a file that has become a secret since it was
			// recorded. It is left out, but must not be called deleted.
			st, there, err := lookUp(t, c.Path)
			if err != nil {
				return nil, credentials{}, fmt.Errorf("%s: %w", c.Path, gone(err))
			}
			if there && st.Mode&unix.S_IFMT != unix.S_IFDIR {
				continue
			}
			entries = append(entries, Entry{Path: c.Path, Deleted: true})
			continue
		}
		e, file, err := describe(t, c.Path, c.Type)
		if err != nil {
			return nil, credentials{}, fmt.Errorf("%s: %w", c.Path, gone(err))
		}
		// A hard link to a credential, or what was one before it was moved. The
		// inode alone does not say so: a new work file may have been given it.
		if e.Mode.IsRegular() && seen[version{file, e.MTime, e.Size}] {
			continue
		}
		entries = append(entries, e)
	}
	return entries, secrets, nil
}

// gone marks errors that mean a path is no longer what it was.
func gone(err error) error {
	for _, target := range []error{unix.ENOENT, unix.ENOTDIR, unix.ELOOP, unix.ENXIO, unix.ENODEV} {
		if errors.Is(err, target) {
			return fmt.Errorf("%w: %w", errChanged, err)
		}
	}
	return err
}

// describe describes p, which the diff found to be of the given type. A folder
// that has appeared there since would otherwise be saved without its contents,
// which the diff did not list.
func describe(t tree, p string, found fs.FileMode) (Entry, identity, error) {
	dir, name, err := t.parent(p, false)
	if err != nil {
		return Entry{}, identity{}, err
	}
	defer closeFD(dir)
	st, err := lstatAt(dir, name)
	if err != nil {
		return Entry{}, identity{}, err
	}
	e := entryOf(p, st)
	if e.Mode.Type() != found {
		return Entry{}, identity{}, errChanged
	}
	if found == fs.ModeSymlink {
		if e.Link, err = readlinkAt(dir, name); errors.Is(err, unix.EINVAL) {
			err = errChanged // no longer a link
		}
	}
	return e, identityOf(st), err
}

func entryOf(p string, st unix.Stat_t) Entry {
	e := Entry{Path: p, Mode: fileMode(st.Mode), MTime: st.Mtim.Nano(), UID: int(st.Uid), GID: int(st.Gid)}
	if e.Mode.IsRegular() {
		e.Size = st.Size
	}
	return e
}

// open opens the path of e, which must still be of the same type, and describes
// it and says which file it is, from the handle.
func open(t tree, e Entry) (*os.File, Entry, identity, error) {
	if beforeRead != nil {
		beforeRead(e.Path)
	}
	dir, name, err := t.parent(e.Path, false)
	if err != nil {
		return nil, Entry{}, identity{}, gone(err)
	}
	defer closeFD(dir)

	var flags int
	switch e.Mode.Type() {
	case fs.ModeDir:
		flags = folderFlags
	case fs.ModeSymlink:
		flags = unix.O_PATH // a handle on the link itself
	default:
		// Without O_NONBLOCK, a file swapped for a pipe would hang until written.
		flags = unix.O_RDONLY | unix.O_NONBLOCK
	}
	fd, err := openAt(dir, name, flags, 0)
	if err != nil {
		return nil, Entry{}, identity{}, gone(err)
	}
	f := os.NewFile(uintptr(fd), e.Path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, Entry{}, identity{}, errors.Join(err, f.Close())
	}
	now := entryOf(e.Path, st)
	if now.Mode.Type() != e.Mode.Type() {
		return nil, Entry{}, identity{}, errors.Join(errChanged, f.Close())
	}
	return f, now, identityOf(st), nil
}

// content reads a file up to the size it had when it was opened, so that one
// growing faster than it can be stored does not go on for ever.
func content(f *os.File, opened Entry) io.Reader { return io.LimitReader(f, opened.Size) }

// read returns the entry as it is now, having stored the content of a file, and
// says which file that was.
func read(ctx context.Context, st *store.Store, d crypt.Domain, t tree, e Entry) (now Entry, file identity, err error) {
	f, now, id, err := open(t, e)
	if err != nil {
		return Entry{}, identity{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	switch now.Mode.Type() {
	case fs.ModeSymlink:
		now.Link, err = readlinkAt(int(f.Fd()), "")
	case 0:
		now.Chunks, now.Size, err = st.PutBlob(ctx, d, content(f, now))
		file = id
	}
	return now, file, err
}

const (
	manifestRoom = 4096 // bytes: more than a manifest takes, but for its chunk IDs
	idJSON       = 67   // bytes: a chunk ID in JSON, quoted, with its comma
)

// mostChunks is the most chunks that size bytes can be split into.
func mostChunks(size int64) int64 {
	if size == 0 {
		return 0
	}
	return size/chunker.MinSize + 1
}

// indexRoom is at least what storing the index and manifest of entries takes.
func indexRoom(entries []Entry) (int64, error) {
	index := int64(1024)
	for _, e := range entries {
		data, err := json.Marshal(e)
		if err != nil {
			return 0, fmt.Errorf("encode index: %w", err)
		}
		index += int64(len(data)) + 12 + idJSON*mostChunks(e.Size)
	}
	chunks := mostChunks(index)
	return index + crypt.Overhead*chunks + manifestRoom + idJSON*chunks, nil
}

// adding is what a snapshot would add to a place that holds some chunks already.
type adding struct {
	stored map[crypt.ID]bool
	block  int64 // each chunk takes whole ones
	bytes  int64
}

func (a *adding) size(chunks, bytes int64) int64 {
	return bytes + chunks*(crypt.Overhead+a.block-1)
}

// littleOf is which part of a disk's reserve a snapshot may add and still count as
// a small addition.
const littleOf = 8

// checkRoom refuses a snapshot that would not fit under the storage cap, or on
// the disk of a replica on this machine.
func checkRoom(ctx context.Context, st *store.Store, d crypt.Domain, t tree, entries []Entry) error {
	room, err := st.Room(ctx)
	if err != nil {
		return err
	}
	disks, err := st.Disks(ctx)
	if err != nil {
		return err
	}
	if room == math.MaxInt64 && len(disks) == 0 {
		return nil
	}
	index, err := indexRoom(entries)
	if err != nil {
		return err
	}
	// Cheap first: everything as if none of it were stored yet.
	var all, chunks int64
	for _, e := range entries {
		all += e.Size
		chunks += mostChunks(e.Size)
	}
	var short []*adding
	capped := &adding{block: 1}
	if room != math.MaxInt64 && capped.size(chunks, all) > room-index {
		if capped.stored, err = st.Stored(ctx); err != nil {
			return err
		}
		short = append(short, capped)
	}
	on := make([][]*adding, len(disks)) // by disk, for each of its replicas
	for i, disk := range disks {
		everything := adding{block: disk.Block}
		if need := everything.size(chunks, all) + index; need*int64(len(disk.Replicas)) <= disk.Free-disk.Reserve() {
			continue
		}
		for _, name := range disk.Replicas {
			stored, err := st.StoredOn(ctx, name)
			if err != nil {
				return err
			}
			on[i] = append(on[i], &adding{stored: stored, block: disk.Block})
		}
		short = append(short, on[i]...)
	}
	if len(short) == 0 {
		return nil
	}
	if err := addNew(ctx, st, d, t, entries, short); err != nil {
		return err
	}
	if capped.bytes > room-index {
		return fmt.Errorf("%w: the snapshot needs %d bytes, %d are left", store.ErrStorageLimit, capped.bytes+index, room)
	}
	for i, disk := range disks {
		var files int64
		for _, a := range on[i] {
			files += a.bytes
		}
		need, keep := files+index*int64(len(on[i])), disk.Reserve()
		switch {
		// With no file to add, as when the session only moves, what describes the
		// snapshot may use the reserve.
		case files == 0:
			keep /= store.ForIndex
		// Logs grow all the time, so a little more may use some of it: as much as
		// the writes of a snapshot that fits may.
		case need <= keep/littleOf:
			keep /= store.ForFiles
		}
		if len(on[i]) > 0 && need > disk.Free-keep {
			return fmt.Errorf("nothing was saved, to any replica: %w",
				&store.SpaceError{Replicas: disk.Replicas, Need: need, Free: disk.Free, Keep: keep})
		}
	}
	return nil
}

// Estimate returns how many bytes of file content Capture would add to a capped
// replica: the sealed size of each chunk that is not stored yet, counted once.
// The index and manifest come on top. It uploads nothing.
func Estimate(ctx context.Context, st *store.Store, d crypt.Domain, root string, base envdiff.BaseIndex, ex envdiff.Excludes, secretFiles []string) (int64, error) {
	n, err := startingOver(func() (int64, error) {
		t, entries, _, err := changed(root, base, ex, secretFiles, map[version]bool{})
		if err != nil {
			return 0, err
		}
		defer t.close()
		stored, err := st.Stored(ctx)
		if err != nil {
			return 0, err
		}
		a := &adding{stored: stored, block: 1}
		err = addNew(ctx, st, d, t, entries, []*adding{a})
		return a.bytes, err
	})
	if err != nil {
		return 0, fmt.Errorf("estimate %s: %w", root, err)
	}
	return n, nil
}

// addNew adds up the content that is not stored yet, each chunk once, in each of
// the places. It uploads nothing.
func addNew(ctx context.Context, st *store.Store, d crypt.Domain, t tree, entries []Entry, places []*adding) error {
	var mu sync.Mutex // guards the places
	return parallel.ForEach(ctx, len(entries), func(ctx context.Context, i int) (err error) {
		e := entries[i]
		if e.Deleted || !e.Mode.IsRegular() {
			return nil
		}
		f, opened, _, err := open(t, e)
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		defer func() { err = errors.Join(err, f.Close()) }()
		err = st.Split(content(f, opened), func(plain []byte) error {
			id := d.ChunkID(plain)
			mu.Lock()
			defer mu.Unlock()
			for _, a := range places {
				if !a.stored[id] {
					a.stored[id] = true
					a.bytes += (int64(len(plain)) + crypt.Overhead + a.block - 1) / a.block * a.block
				}
			}
			return ctx.Err()
		})
		if err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
		return nil
	})
}
