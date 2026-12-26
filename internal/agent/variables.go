package agent

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"

	"satchel/internal/envdiff"
)

// maxVariables is more than a file of variables holds.
const maxVariables = 1 << 20

// variableFiles are the files that hold a secret this agent was started with. A
// provider's image can write the variables of its container to one, and in a
// snapshot an earlier host of the session could read it, and pass as this agent.
//
// They are looked for where images are known to write such things: anywhere in /etc,
// and among the files right in / and /root. One that cannot be read is an error: it
// may be one of these, and may as well be the user's work.
func (s *Server) variableFiles() (found []string, err error) {
	ex := envdiff.DefaultExcludes()
	var failed []error
	look := func(path string) {
		p := "/" + strings.TrimPrefix(strings.TrimPrefix(path, s.Root), "/")
		if ex.MatchEntry(p, false) {
			return // it is not saved anyway
		}
		holds, err := s.holdsVariables(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			failed = append(failed, fmt.Errorf("check %s for this agent's secrets: %w", clean(p), err))
		case holds:
			log.Printf("not saved: %s, as it holds a secret of this agent", clean(p))
			found = append(found, p)
		}
	}
	// A folder that cannot be read ends the capture, which says so.
	_ = filepath.WalkDir(filepath.Join(s.Root, "etc"), func(path string, e fs.DirEntry, err error) error {
		if err == nil && e.Type().IsRegular() {
			look(path)
		}
		return nil
	})
	for _, dir := range []string{s.Root, filepath.Join(s.Root, "root")} {
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if e.Type().IsRegular() {
				look(filepath.Join(dir, e.Name()))
			}
		}
	}
	return found, errors.Join(failed...)
}

func (s *Server) holdsVariables(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxVariables))
	for _, secret := range s.startedWith {
		if bytes.Contains(data, []byte(secret)) {
			return true, nil
		}
	}
	return false, err
}
