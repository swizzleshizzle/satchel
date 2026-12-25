package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"satchel/internal/snapshot"
)

// sessionRecord is what the agent must still know about its files after a
// restart. It holds nothing secret.
type sessionRecord struct {
	Snapshot string `json:"snapshot"`  // the one last saved or restored
	Partial  bool   `json:"restoring"` // a restore began and has not finished
}

var errRestoreNeeded = errors.New("the session has to be restored first")

// loadSession reads the record, if there is one. One that cannot be read is an
// error: taken for no record, a half restored system could be saved.
func (s *Server) loadSession() error {
	_, err := os.Lstat(s.statePath)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	var data []byte
	if err == nil {
		data, err = os.ReadFile(s.statePath)
	}
	var rec *sessionRecord
	if err == nil {
		err = json.Unmarshal(data, &rec)
	}
	if err == nil && rec == nil {
		err = errors.New("it records nothing")
	}
	if err == nil && rec.Snapshot != "" && !snapshot.ValidID(rec.Snapshot) {
		err = errors.New("it names no snapshot ID")
	}
	if err != nil {
		return fmt.Errorf("read the session's record %s: %w", s.statePath, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot, s.partial = rec.Snapshot, rec.Partial
	return nil
}

// record writes the record to disk, and only then takes it as true.
func (s *Server) record(id string, partial bool) error {
	data, err := json.Marshal(sessionRecord{Snapshot: id, Partial: partial})
	if err == nil {
		err = os.MkdirAll(filepath.Dir(s.statePath), 0o700)
	}
	if err == nil {
		err = writeAtomic(s.statePath, data, 0o600)
	}
	if err != nil {
		return fmt.Errorf("write the session's record: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot, s.partial = id, partial
	return nil
}

// mustRestore says why what is on disk may not be saved or run from, if it may
// not. It is called with mu held.
func (s *Server) mustRestore(c *configuration) error {
	switch {
	case s.partial:
		return fmt.Errorf("%w: a restore did not finish, so restore again", errRestoreNeeded)
	case !c.NewSession && s.snapshot == "":
		return fmt.Errorf("%w: nothing has been restored here, so restore it", errRestoreNeeded)
	}
	return nil
}
