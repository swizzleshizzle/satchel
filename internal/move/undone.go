package move

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// A rollback to this machine may not get the lease written back or the rented
// machine destroyed, or be killed first. Until it has, the lease and the tailnet
// may point at the copy that was abandoned, so it is noted on disk, and whoever
// next acts on the session finishes it.

// Undone is what a rollback still owes.
type Undone struct {
	Instance int64  `json:"instance"` // 0 if only the label is known
	Label    string `json:"label"`
}

// ReadUndone returns the note on a session, if there is one. dir "" keeps none.
func ReadUndone(dir, name string) (u Undone, there bool, err error) {
	if dir == "" {
		return u, false, nil
	}
	data, err := os.ReadFile(filepath.Join(dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return u, false, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &u)
	}
	if err != nil {
		return u, false, fmt.Errorf("read the note on the rolled back move of %q: %w", name, err)
	}
	return u, true, nil
}

// NotedFor returns the session whose note is about this machine.
func NotedFor(dir string, id int64, label string) (name string, ok bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}
	for _, e := range entries {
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
		err = writeAtomic(filepath.Join(m.UndoneDir, name), data)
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
		if l.Holder != "local" && l.Holder != fmt.Sprintf("vast:%d", u.Instance) {
			// The session has moved on since.
			m.unnote(name)
			return nil
		}
		// Written even if it reads local: another replica may not.
		lease = m.setLease(ctx, name, l.Holder, "local")
	}
	if lease != nil {
		lease = fmt.Errorf("write the lease back to this machine: %w", lease)
	}
	destroyed := m.destroyNoted(ctx, u)
	if lease == nil && destroyed == nil {
		m.unnote(name)
		return nil
	}
	// The machine last, so that what may be billing ends the message.
	return errors.Join(lease, destroyed)
}

func (m *Mover) destroyNoted(ctx context.Context, u Undone) error {
	if m.Provider == nil {
		return fmt.Errorf("there is no api_key under [vast] in the config, so instance %d (%s) may still be billing: "+
			"end it in the Vast console", u.Instance, u.Label)
	}
	ids := []int64{u.Instance}
	if u.Instance == 0 {
		all, err := m.Provider.List(ctx)
		if err != nil {
			return fmt.Errorf("a machine labelled %s may be billing, see in the Vast console: %w", u.Label, err)
		}
		ids = nil
		for _, in := range all {
			if in.Label == u.Label {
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
		m.say("Instance %d is destroyed.", id)
	}
	return errors.Join(failed...)
}

// stillBilling ends with what to do about a machine that could not be destroyed.
func stillBilling(id int64, err error) error {
	how := fmt.Sprintf("end it with `satchel destroy %d`", id)
	// With a key that Vast refuses, satchel cannot.
	if vastRefused(err) {
		how = "end it in the Vast console"
	}
	return fmt.Errorf("instance %d could not be destroyed: %w\nInstance %d may still be billing: %s", id, err, id, how)
}

// finishEarlier clears up after an earlier move before a new one starts.
func (m *Mover) finishEarlier(ctx context.Context, name string) error {
	if _, err := m.Data.Keys(name); err != nil { // checks the name, which becomes a file's
		return fmt.Errorf("nothing was changed: %w", err)
	}
	if err := m.Finish(ctx, name); err != nil {
		return m.clean(fmt.Errorf("nothing was moved, as an earlier move is not cleared up: %w", err))
	}
	return nil
}
