// Package session is the registry of sessions: which exist, where the live copy
// of each is, and how safe its data was when last verified. It is all kept in
// the replicas, beside the data it describes.
package session

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

var (
	validName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,30}$`)
	// validHolder is the home machine or a rented one.
	validHolder = regexp.MustCompile(`^(local|vast:[0-9]+)$`)
)

// ValidName reports whether s may name a session. Names become part of object
// names and key derivations, and are printed, so nothing else may be used.
func ValidName(s string) error {
	switch {
	case !validName.MatchString(s):
		return fmt.Errorf("invalid session name %q: use 1 to 31 lowercase letters, digits and hyphens, not starting with a hyphen", s)
	// A session's hostname is satchel-<name>.
	case strings.HasSuffix(s, "-incoming"):
		return fmt.Errorf("invalid session name %q: it must not end in -incoming, which marks a session's second node during a move", s)
	case strings.HasPrefix(s, "cli-"):
		return fmt.Errorf("invalid session name %q: it must not start with cli-, which names the nodes of satchel's own commands", s)
	}
	return nil
}

func objectName(session, kind string) (string, error) {
	if err := ValidName(session); err != nil {
		return "", err
	}
	return "sessions/" + session + "/" + kind, nil
}

// Lease says where the live copy of a session is, so that nobody starts a
// second one.
type Lease struct {
	Session string
	Holder  string // "local" or "vast:<id>"
	Since   time.Time
}

// ErrLeased reports a lease that is not held by whom the caller expected.
var ErrLeased = errors.New("session is leased elsewhere")

// GetLease returns the session's lease, or backend.ErrNotFound if it has none.
func GetLease(ctx context.Context, st *store.Store, d crypt.Domain, session string) (Lease, error) {
	name, err := objectName(session, "lease")
	if err != nil {
		return Lease{}, err
	}
	var l Lease
	if err := st.GetSealed(ctx, d, name, &l); err != nil {
		return Lease{}, fmt.Errorf("read lease of %q: %w", session, err)
	}
	// A rented host holds the session's key, so even a sealed value is checked
	// before it is believed or shown. The value is left out of the error.
	if l.Session != session || !validHolder.MatchString(l.Holder) {
		return Lease{}, fmt.Errorf("read lease of %q: its content is not a lease of this session", session)
	}
	return l, nil
}

// SetLease stores l if the session's lease is held by expectHolder, where ""
// means that it has no lease yet.
//
// It reads, compares, then writes, and the storage offers nothing to make that
// one step: two machines doing it at the same moment are not protected from each
// other in this version. Both would be told that they hold the session.
func SetLease(ctx context.Context, st *store.Store, d crypt.Domain, l Lease, expectHolder string) error {
	name, err := objectName(l.Session, "lease")
	if err != nil {
		return err
	}
	if !validHolder.MatchString(l.Holder) {
		return fmt.Errorf("set lease of %q: holder %q is neither \"local\" nor \"vast:<number>\"", l.Session, l.Holder)
	}
	current, err := GetLease(ctx, st, d, l.Session)
	// Only a lease that is not there counts as none: one that cannot be read may
	// be held by a running machine.
	if err != nil && !errors.Is(err, backend.ErrNotFound) {
		return fmt.Errorf("set lease: %w", err)
	}
	if current.Holder != expectHolder {
		return fmt.Errorf("set lease of %q: %w: held by %q, expected %q", l.Session, ErrLeased, current.Holder, expectHolder)
	}
	if err := st.PutSealed(ctx, d, name, l); err != nil {
		return fmt.Errorf("set lease of %q: %w", l.Session, err)
	}
	return nil
}

// Sessions returns, sorted, the name of every session that has a snapshot or a
// record, so that a new one is listed before its first snapshot. Anyone who can
// write to a replica chooses these names, so those that are not valid are left
// out.
func Sessions(ctx context.Context, st *store.Store) ([]string, error) {
	var sessions []string
	for _, prefix := range []string{"snapshots/", "sessions/"} {
		names, err := st.List(ctx, prefix)
		if err != nil {
			return nil, fmt.Errorf("list sessions: %w", err)
		}
		for _, name := range names {
			session, _, inFolder := strings.Cut(strings.TrimPrefix(name, prefix), "/")
			if inFolder && ValidName(session) == nil {
				sessions = append(sessions, session)
			}
		}
	}
	slices.Sort(sessions)
	return slices.Compact(sessions), nil
}

// HealthRecord is what the last check of a session found, and when.
type HealthRecord struct {
	store.Health
	Snapshot   string // the ID that was checked
	Unreadable bool   // that snapshot could not be read, so no chunk was counted
	Checked    time.Time
}

// String is the one line that tells the user whether their work is safe, for a
// check of the snapshot that counts.
func (h HealthRecord) String() string { return h.line("the confirmed snapshot") }

// Beside is String for when counts is the ID of the confirmed snapshot. A result
// for an older one says nothing of the newer work. counts is empty if it is not known.
func (h HealthRecord) Beside(counts string) string {
	if h.Snapshot != "" && h.Snapshot == counts {
		return h.String()
	}
	if counts == "" { // the checked one may well be it
		return h.line("the snapshot that was checked") + " · whether it is the confirmed one is not known"
	}
	return h.line("an older snapshot") + " · confirmed snapshot not checked yet"
}

func (h HealthRecord) line(checked string) string {
	verified := Ago(time.Now(), h.Checked)
	if h.Unreadable {
		return "DAMAGED: " + checked + " can't be read · verified " + verified
	}
	if h.Lost > 0 {
		return fmt.Sprintf("DAMAGED: %d of %d chunks have no valid copy · verified %s", h.Lost, h.Chunks, verified)
	}
	return fmt.Sprintf("%d copies · survives loss of any %d backend(s) · verified %s", h.MinCopies, h.MinCopies-1, verified)
}

// Ago says how long before now t was, in whole minutes, hours or days. A time
// after now, from a wrong clock, is "just now".
func Ago(now, t time.Time) string {
	switch age := now.Sub(t); {
	case age < time.Minute:
		return "just now"
	case age < time.Hour:
		return fmt.Sprintf("%dm ago", age/time.Minute)
	case age < 24*time.Hour:
		return fmt.Sprintf("%dh ago", age/time.Hour)
	default:
		return fmt.Sprintf("%dd ago", age/(24*time.Hour))
	}
}

// GetHealth returns the session's health record, or backend.ErrNotFound if it
// has never been checked.
func GetHealth(ctx context.Context, st *store.Store, d crypt.Domain, session string) (HealthRecord, error) {
	name, err := objectName(session, "health")
	if err != nil {
		return HealthRecord{}, err
	}
	var h HealthRecord
	if err := st.GetSealed(ctx, d, name, &h); err != nil {
		return HealthRecord{}, fmt.Errorf("read health of %q: %w", session, err)
	}
	// As with a lease, what a rented host may have sealed is checked: a record
	// that no check would make could read as safe.
	if !h.plausible() {
		return HealthRecord{}, fmt.Errorf("read health of %q: its content is not a health record", session)
	}
	return h, nil
}

func (h HealthRecord) plausible() bool {
	if h.Snapshot != "" && !snapshot.ValidID(h.Snapshot) {
		return false
	}
	if h.MinCopies < 0 || h.MinCopies > h.Replicas || h.Lost < 0 || h.Lost > h.Chunks {
		return false
	}
	// An unreadable snapshot has no chunks or copies to count.
	return h.Unreadable || h.Chunks >= 1 && (h.Lost > 0 || h.MinCopies >= 1)
}

// SetHealth replaces the session's health record.
func SetHealth(ctx context.Context, st *store.Store, d crypt.Domain, session string, h HealthRecord) error {
	name, err := objectName(session, "health")
	if err != nil {
		return err
	}
	if err := st.PutSealed(ctx, d, name, h); err != nil {
		return fmt.Errorf("save health of %q: %w", session, err)
	}
	return nil
}
