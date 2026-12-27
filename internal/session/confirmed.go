package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"satchel/internal/atomicfile"
	"satchel/internal/crypt"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// Confirmed is home's note of which snapshot of a session counts: the last one
// that an agent reported to home itself. A past host still has the session's keys,
// and for a day can write to the storage, so the newest snapshot there may be forged.
type Confirmed struct {
	Session  string
	Number   int64 // goes up with each note
	Snapshot snapshot.Ref
	// Passed are newer snapshots that the user was told of and did not take.
	Passed []string `json:",omitempty"`
}

func (c Confirmed) valid(session string) bool {
	return c.Session == session && c.Number > 0 && c.Snapshot.Pinned()
}

func (c Confirmed) same(as Confirmed) bool {
	return c.Number == as.Number && c.Snapshot == as.Snapshot && slices.Equal(c.Passed, as.Passed)
}

// Book has the notes of all sessions, each in every replica and in a folder here.
// Whoever writes a session's must hold its lock.
type Book struct {
	Store *store.Store
	// Keys gives home's own keys for a session, having checked its name.
	Keys func(name string) (crypt.Domain, error)
	// Dir is out of reach of the containers, which can write to a replica here.
	Dir string
}

// Look is which snapshot of a session counts, and what the user should know of it.
type Look struct {
	// Snapshot is the confirmed one. If none ever was, it is the newest, not pinned.
	Snapshot snapshot.Ref
	// Confirmed is that there is a note. Adopted is that Settle has just made the
	// first one, for the newest snapshot.
	Confirmed, Adopted bool
	// Newer are later snapshots that were neither confirmed nor passed over, the
	// oldest first.
	Newer []string
	// All are the IDs of all that are there.
	All []string
	// Outdated is that a replica has an older note than this machine, or a damaged one.
	Outdated bool

	note   Confirmed
	behind bool // a copy of the note is missing or another
}

// Missing reports a confirmed snapshot that is no longer in the storage.
func (l Look) Missing() bool {
	_, there := slices.BinarySearch(l.All, l.Snapshot.ID)
	return !there
}

// Warnings are lines for the user, none of which stops a command.
func (l Look) Warnings(name string) []string {
	var lines []string
	if l.Adopted {
		lines = append(lines, fmt.Sprintf("Session %q had no confirmed snapshot yet, as it was last saved by an older version "+
			"or by a command that was cut off. Its newest one, %s, is confirmed now.", name, l.Snapshot.ID))
	}
	if l.Outdated {
		lines = append(lines, fmt.Sprintf("WARNING: the storage has an older or damaged note of which snapshot of %q counts, "+
			"so the one on this machine is used. A command that was cut off can leave that; otherwise someone "+
			"with access to the storage has put it there.", name))
	}
	if len(l.Newer) > 0 {
		lines = append(lines, fmt.Sprintf("WARNING: %s of %q, newer than %s, which counts. A save that was cut off can leave "+
			"that; otherwise someone with access to the storage has added it. It is not used unless you accept it.",
			Unconfirmed(l.Newer), name, l.Snapshot.ID))
	}
	return lines
}

// maxShown is how many snapshots a message names.
const maxShown = 3

// Unconfirmed names the newest of ids, which are sorted, for a message.
func Unconfirmed(ids []string) string {
	if len(ids) == 1 {
		return "there is an unconfirmed snapshot " + ids[0]
	}
	return fmt.Sprintf("there are %d unconfirmed snapshots (%s)", len(ids), Newest(ids))
}

// Newest names the newest of ids, which are sorted, the newest first.
func Newest(ids []string) string {
	shown := slices.Clone(ids[max(0, len(ids)-maxShown):])
	slices.Reverse(shown)
	text := strings.Join(shown, ", ")
	if len(ids) > maxShown {
		text += ", and older ones"
	}
	return text
}

func (b Book) path(name string) (string, error) {
	if err := ValidName(name); err != nil {
		return "", err
	}
	return filepath.Join(b.Dir, name), nil
}

// here reads this machine's own copy.
func (b Book) here(name string) (c Confirmed, found bool, err error) {
	path, err := b.path(name)
	if err != nil {
		return Confirmed{}, false, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return Confirmed{}, false, nil
	}
	if err != nil {
		return Confirmed{}, false, fmt.Errorf("read which snapshot counts: %w", err)
	}
	if json.Unmarshal(data, &c) != nil || !c.valid(name) {
		return Confirmed{}, false, fmt.Errorf("the note %s of which snapshot counts is damaged. Delete the file: "+
			"the copy in the storage is then used", path)
	}
	return c, true, nil
}

// note returns the note with the highest number. That there is none is only said
// if every replica has answered so, or a past host could have its own snapshot
// taken for the first one by getting in the way of an answer.
func (b Book) note(ctx context.Context, name string) (l Look, err error) {
	d, err := b.Keys(name)
	if err != nil {
		return Look{}, err
	}
	object, err := objectName(name, "confirmed")
	if err != nil {
		return Look{}, err
	}
	best, found, err := b.here(name)
	if err != nil {
		return Look{}, err
	}
	local, mine := found, best
	values, missing, failed := b.Store.EachSealed(ctx, d, object)
	var stored []Confirmed
	for _, value := range values {
		var c Confirmed
		if json.Unmarshal(value, &c) != nil || !c.valid(name) {
			failed = errors.Join(failed, fmt.Errorf("a note that is not of session %q: %w", name, store.ErrCorrupt))
			continue
		}
		stored = append(stored, c)
		// This machine's is preferred: nobody else can have changed it.
		if !found || c.Number > best.Number {
			best, found = c, true
		}
	}
	if failed != nil && !local {
		return Look{}, fmt.Errorf("find out which snapshot of %q counts: %w", name, failed)
	}
	if !found {
		return Look{}, nil
	}
	l = Look{Snapshot: best.Snapshot, Confirmed: true, note: best,
		Outdated: errors.Is(failed, store.ErrCorrupt), behind: failed != nil || missing > 0 || !local || !mine.same(best)}
	for _, c := range stored {
		if !c.same(best) {
			l.Outdated, l.behind = true, true
		}
	}
	return l, nil
}

// Look says which snapshot of a session counts, without changing anything. It
// returns snapshot.ErrNoSnapshot for a session that was never saved.
func (b Book) Look(ctx context.Context, name string) (Look, error) {
	l, err := b.note(ctx, name)
	if err != nil {
		return Look{}, err
	}
	if l.All, err = snapshot.IDs(ctx, b.Store, name); err != nil {
		return Look{}, err
	}
	if !l.Confirmed {
		if len(l.All) == 0 {
			return Look{}, fmt.Errorf("session %q: %w", name, snapshot.ErrNoSnapshot)
		}
		l.Snapshot.ID = l.All[len(l.All)-1]
		return l, nil
	}
	for _, id := range l.All {
		if id > l.Snapshot.ID && !slices.Contains(l.note.Passed, id) {
			l.Newer = append(l.Newer, id)
		}
	}
	return l, nil
}

// Settle is Look for a command that will use the snapshot. It confirms the newest
// one of a session that has no note at all, and renews copies of the note.
func (b Book) Settle(ctx context.Context, name string, d crypt.Domain) (Look, error) {
	l, err := b.Look(ctx, name)
	if err != nil {
		return Look{}, err
	}
	if l.Confirmed {
		if l.behind {
			// The snapshot can be used all the same, and the next command tries again.
			_ = b.write(ctx, name, l.note)
		}
		return l, nil
	}
	_, ref, err := snapshot.ReadManifest(ctx, b.Store, d, name, l.Snapshot)
	if err != nil {
		return Look{}, err
	}
	if err := b.set(ctx, name, 0, ref, nil); err != nil {
		return Look{}, err
	}
	l.Snapshot, l.Confirmed, l.Adopted = ref, true, true
	return l, nil
}

// Confirm notes that ref is the snapshot that counts, as the agent that home was
// talking to has just saved it.
func (b Book) Confirm(ctx context.Context, name string, ref snapshot.Ref) error {
	l, err := b.note(ctx, name)
	// The new note takes the place of a damaged one.
	if err != nil && !errors.Is(err, store.ErrCorrupt) {
		return err
	}
	passed := l.note.Passed
	// As when a machine's clock was ahead. The user must not be asked about it.
	if l.Confirmed {
		passed = append(slices.Clone(passed), l.Snapshot.ID)
	}
	return b.set(ctx, name, l.note.Number, ref, passed)
}

// Accept notes that ref counts because the user said so. It returns the newer
// snapshots, which are passed over from now on.
func (b Book) Accept(ctx context.Context, name string, ref snapshot.Ref) (passed []string, err error) {
	l, err := b.note(ctx, name)
	if err != nil && !errors.Is(err, store.ErrCorrupt) {
		return nil, err
	}
	all, err := snapshot.IDs(ctx, b.Store, name)
	if err != nil {
		return nil, err
	}
	passed = slices.DeleteFunc(all, func(id string) bool { return id <= ref.ID })
	return passed, b.set(ctx, name, l.note.Number, ref, passed)
}

func (b Book) set(ctx context.Context, name string, last int64, ref snapshot.Ref, passed []string) error {
	if !ref.Pinned() {
		return fmt.Errorf("confirm the snapshot of %q: its ID or digest is not valid", name)
	}
	passed = slices.DeleteFunc(slices.Clone(passed), func(id string) bool { return id <= ref.ID })
	slices.Sort(passed)
	return b.write(ctx, name, Confirmed{
		// From the time, so that it also rises if every copy of the last one is lost.
		Session: name, Number: max(last+1, time.Now().Unix()), Snapshot: ref, Passed: slices.Compact(passed),
	})
}

func (b Book) write(ctx context.Context, name string, c Confirmed) error {
	path, err := b.path(name)
	if err != nil {
		return err
	}
	d, err := b.Keys(name)
	if err != nil {
		return err
	}
	object, err := objectName(name, "confirmed")
	if err != nil {
		return err
	}
	data, err := json.Marshal(c)
	if err != nil {
		return fmt.Errorf("note which snapshot of %q counts: %w", name, err)
	}
	// Here first: if it ends in between, this one is right and the storage behind.
	if err := atomicfile.Write(path, data); err != nil {
		return fmt.Errorf("note which snapshot of %q counts: %w", name, err)
	}
	if err := b.Store.PutSealed(ctx, d, object, c); err != nil {
		return fmt.Errorf("note which snapshot of %q counts: %w", name, err)
	}
	return nil
}
