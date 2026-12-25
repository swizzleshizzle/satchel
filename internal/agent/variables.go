package agent

import (
	"bytes"
	"errors"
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
// and among the files right in / and /root. A file that cannot be read is taken for
// one.
func (s *Server) variableFiles() envdiff.Excludes {
	var found envdiff.Excludes
	look := func(path string) {
		holds, err := s.holdsVariables(path)
		if errors.Is(err, fs.ErrNotExist) || err == nil && !holds {
			return
		}
		p := "/" + strings.TrimPrefix(strings.TrimPrefix(path, s.Root), "/")
		if err != nil {
			log.Printf("not saved: %s, as it cannot be checked for this agent's secrets: %v", clean(p), err)
		} else {
			log.Printf("not saved: %s, as it holds a secret of this agent. Put variables of your own in another file", clean(p))
		}
		found = append(found, envdiff.OnlyFiles+envdiff.Literal(p))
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
	return found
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
