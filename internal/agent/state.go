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
	// Own is set once the session was called new here: its tree is then the
	// session's own, whether or not a save has been noted.
	Own bool `json:"own"`
	// Hostname is the name a rename gave the node. The container keeps being
	// started with its first one.
	Hostname string `json:"hostname,omitempty"`
	Holder   string `json:"holder,omitempty"`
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
	if err == nil && rec.Hostname != "" && !validHostname.MatchString(rec.Hostname) {
		err = errors.New("it names no hostname")
	}
	if err != nil {
		return fmt.Errorf("read the session's record %s: %w", s.statePath, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot, s.partial, s.own, s.renamed, s.holder = rec.Snapshot, rec.Partial, rec.Own, rec.Hostname, rec.Holder
	if rec.Hostname != "" {
		s.hostname = rec.Hostname
	}
	return nil
}

// record notes the last snapshot and whether a restore is unfinished.
func (s *Server) record(id string, partial bool) error {
	return s.writeRecord(func(r *sessionRecord) { r.Snapshot, r.Partial = id, partial })
}

// recordOwn notes that the tree here is the session's own.
func (s *Server) recordOwn() error {
	return s.writeRecord(func(r *sessionRecord) { r.Own = true })
}

// recordHostname notes the name the node was given.
func (s *Server) recordHostname(hostname string) error {
	return s.writeRecord(func(r *sessionRecord) { r.Hostname = hostname })
}

// writeRecord writes the changed record to disk, and only then takes it as true.
func (s *Server) writeRecord(change func(*sessionRecord)) error {
	// Or a configure and an operation could each write the other's change away.
	s.recordMu.Lock()
	defer s.recordMu.Unlock()
	s.mu.Lock()
	rec := sessionRecord{Snapshot: s.snapshot, Partial: s.partial, Own: s.own, Hostname: s.renamed, Holder: s.holder}
	s.mu.Unlock()
	change(&rec)
	data, err := json.Marshal(rec)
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
	s.snapshot, s.partial, s.own, s.renamed, s.holder = rec.Snapshot, rec.Partial, rec.Own, rec.Hostname, rec.Holder
	return nil
}

// recordHolder notes which copy of the session this is.
func (s *Server) recordHolder(holder string) error {
	return s.writeRecord(func(r *sessionRecord) { r.Holder = holder })
}

// mustRestore says why what is on disk may not be saved or run from, if it may
// not. It is called with mu held.
func (s *Server) mustRestore() error {
	switch {
	case s.partial:
		return fmt.Errorf("%w: a restore did not finish, so restore again", errRestoreNeeded)
	case !s.own && s.snapshot == "":
		return fmt.Errorf("%w: nothing has been restored here, so restore it", errRestoreNeeded)
	}
	return nil
}
