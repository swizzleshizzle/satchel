package move

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"satchel/internal/atomicfile"
	"satchel/internal/compute"
	"satchel/internal/session"
)

// A rollback to this machine may not get the lease written back or the rented
// machine destroyed, or be killed first. Until it has, the lease and the tailnet
// may point at the copy that was abandoned, so it is noted on disk, and whoever
// next acts on the session finishes it.

// Undone is what a rollback still owes.
type Undone struct {
	Instance string // "" if only the label is known
	Label    string
}

// wireUndone has the ID as a number, 0 if it is not known.
type wireUndone struct {
	Instance int64  `json:"instance"`
	Label    string `json:"label"`
}

// MarshalJSON implements json.Marshaler.
func (u Undone) MarshalJSON() ([]byte, error) {
	w := wireUndone{Label: u.Label}
	if u.Instance != "" {
		var err error
		if w.Instance, err = strconv.ParseInt(u.Instance, 10, 64); err != nil {
			return nil, err
		}
	}
	return json.Marshal(w)
}

// UnmarshalJSON implements json.Unmarshaler.
func (u *Undone) UnmarshalJSON(data []byte) error {
	var w wireUndone
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*u = Undone{Label: w.Label}
	if w.Instance != 0 {
		u.Instance = strconv.FormatInt(w.Instance, 10)
	}
	return nil
}

// ReadUndone returns the note on a session, if there is one. dir "" keeps none.
func ReadUndone(dir, name string) (u Undone, there bool, err error) {
	if dir == "" {
		return u, false, nil
	}
	path := filepath.Join(dir, name)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return u, false, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &u)
	}
	if err != nil {
		return u, false, fmt.Errorf("the note %s on a rolled back move of %q cannot be read. It names a rented machine "+
			"that may still be billing: end it in the Vast console if it is there, delete the note, then run "+
			"`satchel up %s --take-over`, which writes the lease back: %w", path, name, name, err)
	}
	return u, true, nil
}

// NotedFor returns the session whose note is about this machine.
func NotedFor(dir string, id string, label string) (name string, ok bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}
	for _, e := range entries {
		// A note that was being written when satchel was killed has another name.
		if session.ValidName(e.Name()) != nil {
			continue
		}
		u, there, err := ReadUndone(dir, e.Name())
		if err == nil && there && (u.Instance == id || label != "" && u.Label == label) {
			return e.Name(), true
		}
	}
	return "", false
}

func (m *Mover) note(name string, u Undone) {
	if m.UndoneDir == "" {
		return
	}
	data, err := json.Marshal(u)
	if err == nil {
		err = atomicfile.Write(filepath.Join(m.UndoneDir, name), data)
	}
	if err != nil {
		m.say("WARNING: could not note what the rollback has to do, should it be cut off: %v", err)
	}
}

func (m *Mover) unnote(name string) {
	if m.UndoneDir == "" {
		return
	}
	if err := os.Remove(filepath.Join(m.UndoneDir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		m.say("WARNING: could not remove the note on the rolled back move: %v", err)
	}
}

// Finish does what an earlier rollback of the session still owes, trying each
// part once. The session's lock must be held. Without a container here the note
// is only dropped: the rented copy may then be the only one.
func (m *Mover) Finish(ctx context.Context, name string) error {
	u, there, err := ReadUndone(m.UndoneDir, name)
	if err != nil || !there {
		return err
	}
	state, err := m.Runtime.State(ctx, containerName(name))
	if err != nil {
		return err
	}
	if state.Status == "" {
		// Left, it could later be taken to be about a container that a move
		// home has only half made.
		m.unnote(name)
		return nil
	}
	m.say("A move of %q was rolled back but not cleared up; finishing that now...", name)
	ctx, cancel := context.WithTimeout(ctx, cleanupWait)
	defer cancel()
	l, lease := m.Leases.Get(ctx, name)
	if lease == nil {
		if l.Holder != "local" && l.Holder != compute.Holder(cmp.Or(u.Instance, "0")) {
			// The session has moved on since, or a rented host says so: the machine is
			// no longer needed either way, unless it is the one that the lease names.
			err := m.destroyNoted(ctx, u, l.Holder)
			if err == nil {
				m.unnote(name)
			}
			return m.clearByHand(name, err)
		}
		// Written even if it reads local: another replica may not.
		lease = m.setLease(ctx, name, l.Holder, "local")
	}
	if lease != nil {
		lease = fmt.Errorf("write the lease back to this machine: %w", lease)
	}
	destroyed := m.destroyNoted(ctx, u, "")
	if lease == nil && destroyed == nil {
		m.unnote(name)
		return nil
	}
	if lease == nil {
		destroyed = m.clearByHand(name, destroyed)
	}
	// The machine last, so that what may be billing ends the message.
	return errors.Join(lease, destroyed)
}

// clearByHand adds to err, about a machine that only the Vast console can end,
// how to clear the note on it: without a key nothing here can tell that it has
// been ended.
func (m *Mover) clearByHand(name string, err error) error {
	if m.UndoneDir == "" || err == nil || m.Provider != nil && !vastRefused(err) {
		return err
	}
	return fmt.Errorf("%w. Once it is ended there, delete %s, or satchel will go on saying this", err,
		filepath.Join(m.UndoneDir, name))
}

// destroyNoted ends the machine of a note, but for one that is spared, named as a
// lease would.
func (m *Mover) destroyNoted(ctx context.Context, u Undone, spared string) error {
	if m.Provider == nil {
		return fmt.Errorf("there is no api_key under [vast] in the config, so instance %s (%s) may still be billing: "+
			"end it in the Vast console", cmp.Or(u.Instance, "0"), u.Label)
	}
	ids := []string{u.Instance}
	if u.Instance == "" {
		all, err := m.Provider.List(ctx)
		if err != nil {
			return fmt.Errorf("a machine labelled %s may be billing, see in the Vast console: %w", u.Label, err)
		}
		ids = nil
		for _, in := range all {
			if in.Label == u.Label && compute.Holder(in.ID) != spared {
				ids = append(ids, in.ID)
			}
		}
	}
	var failed []error
	for _, id := range ids {
		if err := m.Provider.Destroy(ctx, id); err != nil {
			failed = append(failed, stillBilling(id, err))
			continue
		}
		m.say("Instance %s is destroyed.", id)
		m.ended(ctx, id, u.Label)
	}
	return errors.Join(failed...)
}

// stillBilling ends with what to do about a machine that could not be destroyed.
func stillBilling(id string, err error) error {
	how := fmt.Sprintf("end it with `satchel destroy %s`", id)
	// With a key that Vast refuses satchel cannot, and without a label it will not.
	if vastRefused(err) || errors.Is(err, errNoLabel) {
		how = "end it in the Vast console"
	}
	return fmt.Errorf("instance %s could not be destroyed: %w\nInstance %s may still be billing: %s", id, err, id, how)
}

// finishEarlier clears up after an earlier move before a new one starts.
func (m *Mover) finishEarlier(ctx context.Context, name string) error {
	if _, err := m.Data.Keys(name); err != nil { // checks the name, which becomes a file's
		return fmt.Errorf("nothing was changed: %w", err)
	}
	if err := m.Finish(ctx, name); err != nil {
		return m.clean(fmt.Errorf("nothing was moved, as an earlier move is not cleared up: %w", err))
	}
	m.Sweep(ctx, name)
	return nil
}
