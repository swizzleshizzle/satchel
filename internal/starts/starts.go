// Package starts is what home remembers of each agent that it has started: the
// secret it proves itself with, what it runs on, and the devices it has proved
// itself from. An agent that is not in here gets no keys and is not believed.
//
// It is written before the container or machine is started, so that a kill in
// between loses nothing.
package starts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	"satchel/internal/atomicfile"
	"satchel/internal/compute"
	"satchel/internal/proof"
	"satchel/internal/session"
)

// Local is the holder of the container on this machine.
const Local = "local"

// Start is one start of an agent. It names what the agent runs on as the
// session's lease would: Local or "vast:<id>".
type Start struct {
	// ID tells the start from others of the session. For a rented machine it is
	// the machine's label, for a container its RunID.
	ID     string       `json:"-"`
	Holder string       `json:"holder"` // "" until it is known which machine was rented
	Secret proof.Secret `json:"secret"`
	// Devices are the network's IDs of those it has proved itself from and that
	// have not been deleted.
	Devices []string `json:"devices,omitempty"`
}

// Store keeps the starts in a folder, each in a file of its own. Whoever changes
// a session's must hold the session's lock.
type Store struct {
	dir string
	mu  sync.Mutex // makes changing a start one step
}

// New returns the store in dir, which need not exist.
func New(dir string) *Store { return &Store{dir: dir} }

var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

func (s *Store) path(name, id string) (string, error) {
	if err := session.ValidName(name); err != nil {
		return "", err
	}
	if !validID.MatchString(id) {
		return "", fmt.Errorf("%q cannot name a start", id)
	}
	return filepath.Join(s.dir, name, id), nil
}

func (s *Store) read(name, id string) (Start, error) {
	path, err := s.path(name, id)
	if err != nil {
		return Start{}, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Start{}, err
	}
	st := Start{ID: id}
	// The decoder's own message is left out: it may quote the secret.
	bad := json.Unmarshal(data, &st) != nil
	if !bad {
		_, err = proof.Parse(string(st.Secret))
	}
	if bad || err != nil {
		return Start{}, fmt.Errorf("the record %s is damaged. Delete the file. If it was of the container here, that is "+
			"all: its secret is read from docker again. If it was of a rented machine, satchel cannot reach that any more: "+
			"copy your work out over your own ssh, then use `satchel destroy <instance> --force`", path)
	}
	return st, nil
}

func (s *Store) write(name string, st Start) error {
	path, err := s.path(name, st.ID)
	if err != nil {
		return err
	}
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return atomicfile.Write(path, data)
}

// Add notes a start of the session's agent.
func (s *Store) Add(name string, st Start) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.write(name, st); err != nil {
		return fmt.Errorf("note the start of the agent: %w", err)
	}
	s.removeLeftovers(name)
	return nil
}

// removeLeftovers removes what a kill left half written, which holds a secret as
// well. s.mu must be held, and name have been checked. What cannot be removed is tried again the next time.
func (s *Store) removeLeftovers(name string) {
	dir := filepath.Join(s.dir, name)
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// change does nothing to a start that has been removed.
func (s *Store) change(name, id string, f func(*Start)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.read(name, id)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err == nil {
		f(&st)
		err = s.write(name, st)
	}
	if err != nil {
		return fmt.Errorf("change the record of the agent: %w", err)
	}
	return nil
}

// SetHolder notes what the agent of a start turned out to run on.
func (s *Store) SetHolder(name, id, holder string) error {
	return s.change(name, id, func(st *Start) { st.Holder = holder })
}

// Remove forgets a start, which need not exist.
func (s *Store) Remove(name, id string) error {
	path, err := s.path(name, id)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLeftovers(name)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("forget the start of the agent: %w", err)
	}
	return nil
}

// Delete removes the device with an ID from the network. It succeeds if there is
// none.
type Delete func(ctx context.Context, device string) error

// Unplug deletes the devices of the starts of a session that which picks.
func (s *Store) Unplug(ctx context.Context, name string, del Delete, which func(Start) bool) error {
	return s.giveUp(ctx, name, del, which, false)
}

// Retire forgets the starts of a session that which picks, as what they ran on is
// gone, having deleted their devices. One with a device that could not be deleted
// is kept, for another try.
func (s *Store) Retire(ctx context.Context, name string, del Delete, which func(Start) bool) error {
	return s.giveUp(ctx, name, del, which, true)
}

func (s *Store) giveUp(ctx context.Context, name string, del Delete, which func(Start) bool, forget bool) error {
	all, err := s.Of(name)
	if err != nil {
		return err
	}
	var failed []error
	for _, st := range all {
		if !which(st) {
			continue
		}
		plugged := false
		for _, device := range st.Devices {
			err := del(ctx, device)
			if err == nil {
				err = s.change(name, st.ID, func(st *Start) {
					st.Devices = slices.DeleteFunc(st.Devices, func(d string) bool { return d == device })
				})
			}
			if err != nil {
				plugged = true
				failed = append(failed, err)
			}
		}
		if forget && !plugged {
			failed = append(failed, s.Remove(name, st.ID))
		}
	}
	return errors.Join(failed...)
}

// Here picks the containers of this machine.
func Here(st Start) bool { return st.Holder == Local }

// Rented picks the rented machine with this ID, or with this label if that
// is not "".
func Rented(id, label string) func(Start) bool {
	holder := compute.Holder(id)
	return func(st Start) bool { return st.Holder == holder || label != "" && st.ID == label }
}

// Of returns the starts of a session.
func (s *Store) Of(name string) ([]Start, error) {
	if err := session.ValidName(name); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(s.dir, name))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read which agents satchel has started: %w", err)
	}
	var all []Start
	for _, e := range entries {
		// One that was being written when satchel was killed, or what an editor left.
		if !validID.MatchString(e.Name()) {
			continue
		}
		st, err := s.read(name, e.Name())
		// Removed since the folder was read.
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read which agents satchel has started: %w", err)
		}
		all = append(all, st)
	}
	return all, nil
}

// All returns the starts of every session, by its name. Beside an error it returns
// those of the sessions that could be read.
func (s *Store) All() (map[string][]Start, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read which agents satchel has started: %w", err)
	}
	all := map[string][]Start{}
	var failed []error
	for _, e := range entries {
		if session.ValidName(e.Name()) != nil {
			continue
		}
		of, err := s.Of(e.Name())
		if err != nil {
			failed = append(failed, err)
			continue
		}
		all[e.Name()] = of
	}
	return all, errors.Join(failed...)
}

// HasDevice reports whether an agent of any session has proved itself from device.
func (s *Store) HasDevice(device string) (bool, error) {
	all, err := s.All()
	for _, of := range all {
		if slices.ContainsFunc(of, func(st Start) bool { return slices.Contains(st.Devices, device) }) {
			return true, nil
		}
	}
	return false, err
}

// Known is the session's agents on holder, for a client that is to talk to no
// other. A holder of "" means that it is unknown: then it is the only one that is
// noted, and none if there are more, as one of them may be an earlier host. It
// reads them anew each time.
func (s *Store) Known(name, holder string) proof.Known { return known{s, name, holder} }

type known struct {
	store        *Store
	name, holder string
}

func (k known) Secrets() (map[string]proof.Secret, error) {
	all, err := k.store.Of(k.name)
	if err != nil {
		return nil, err
	}
	if k.holder == "" && len(all) > 1 {
		return nil, fmt.Errorf("%w: satchel has started more than one for session %q, and cannot tell which has it now",
			proof.ErrUnknown, k.name)
	}
	secrets := map[string]proof.Secret{}
	for _, st := range all {
		if k.holder == "" || st.Holder == k.holder {
			secrets[st.ID] = st.Secret
		}
	}
	if len(secrets) > 0 {
		return secrets, nil
	}
	where, still := k.holder, ""
	switch k.holder {
	case Local:
	case "":
		where = "any machine"
	default:
		still = ". While that machine runs, your own ssh into the session still works, so copy your work out before you destroy it"
	}
	return nil, fmt.Errorf("%w (session %q on %s, looked for in %s)%s", proof.ErrUnknown, k.name, where, k.store.dir, still)
}

func (k known) Proven(id, device string) error {
	all, err := k.store.Of(k.name)
	if err != nil {
		return err
	}
	// Most times it is there already, and nothing has to be written.
	if slices.ContainsFunc(all, func(st Start) bool { return st.ID == id && slices.Contains(st.Devices, device) }) {
		return nil
	}
	return k.store.change(k.name, id, func(st *Start) { st.Devices = append(st.Devices, device) })
}
