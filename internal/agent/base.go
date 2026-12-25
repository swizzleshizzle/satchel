package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	"satchel/internal/envdiff"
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
	s.base = base
	return nil
}

func (s *Server) scanBase() error {
	log.Print("first start: recording the base image")
	base, err := envdiff.Scan(s.Root, envdiff.DefaultExcludes())
	if err != nil {
		return fmt.Errorf("record the base image: %w", err)
	}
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
	s.base = base
	return nil
}
