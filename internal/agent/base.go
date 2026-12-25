package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"

	"satchel/internal/envdiff"
	"satchel/internal/snapshot"
)

// load reads what the agent keeps on disk, before it serves anything.
func (s *Server) load() error {
	if err := s.loadBase(); err != nil {
		return err
	}
	return s.loadSession()
}

// loadBase reads the record of the pristine image, making it at the first start.
func (s *Server) loadBase() error {
	// Lstat, so that a broken link does not pass for a first start.
	_, err := os.Lstat(s.basePath)
	if errors.Is(err, fs.ErrNotExist) {
		return s.scanBase()
	}
	// Whatever else is wrong, the image must not be scanned again: what has
	// changed since would become part of it and be missing from every snapshot.
	var data []byte
	if err == nil {
		data, err = os.ReadFile(s.basePath)
	}
	var base envdiff.BaseIndex
	if err == nil {
		err = json.Unmarshal(data, &base)
	}
	if err == nil && len(base) == 0 {
		err = errors.New("it lists nothing")
	}
	if err != nil {
		return fmt.Errorf("read the base image's index %s: %w", s.basePath, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.base = base
	return nil
}

func (s *Server) scanBase() error {
	log.Print("first start: recording the base image")
	base, err := envdiff.Scan(s.Root, envdiff.DefaultExcludes())
	if err != nil {
		return fmt.Errorf("record the base image: %w", err)
	}
	return s.writeBase(base)
}

// rebase changes the record so that the next snapshot tells of everything that
// the restored one did. A machine can have had some of it from the start: a
// rented one's image is recorded after its launcher has added packages. Compared
// with that they would look unchanged, and be missing from the next snapshot.
func (s *Server) rebase(restored snapshot.Index) error {
	s.mu.Lock()
	base := maps.Clone(s.base)
	s.mu.Unlock()
	for _, e := range restored.Entries {
		// What the record has is marked, not dropped: if it is removed here, that
		// has to be saved too, as the image at home may have it.
		if _, known := base[e.Path]; known || e.Deleted {
			base[e.Path] = envdiff.Differs
		}
	}
	return s.writeBase(base)
}

// writeBase takes base for the record once it is on disk.
func (s *Server) writeBase(base envdiff.BaseIndex) error {
	data, err := json.Marshal(base)
	if err != nil {
		return fmt.Errorf("record the base image: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(s.basePath), 0o700); err != nil {
		return fmt.Errorf("record the base image: %w", err)
	}
	if err := writeAtomic(s.basePath, data, 0o600); err != nil {
		return fmt.Errorf("record the base image: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.base = base
	return nil
}
