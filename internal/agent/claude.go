package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
)

const (
	claudeSettings = "root/.claude/settings.json"
	retentionKey   = "cleanupPeriodDays"
	retentionDays  = "3650"
)

// EnsureClaudeRetention keeps Claude Code under root from deleting its old
// conversations, unless the user has said how long to keep them. Every other
// setting stays. A file that is not a JSON object is left alone and logged: it
// is the user's to mend.
func EnsureClaudeRetention(root string) error {
	path := filepath.Join(root, claudeSettings)
	mode := fs.FileMode(0o600)
	settings := map[string]json.RawMessage{}
	switch info, err := os.Lstat(path); {
	case errors.Is(err, fs.ErrNotExist):
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return fmt.Errorf("Claude settings: %w", err)
		}
	case err != nil:
		return fmt.Errorf("Claude settings: %w", err)
	default:
		if info.Mode()&fs.ModeSymlink != 0 {
			// Writing over the link would leave the file it names as it was.
			if path, err = filepath.EvalSymlinks(path); err != nil {
				log.Printf("Claude settings left alone, the link cannot be followed: %v", err)
				return nil
			}
			if info, err = os.Stat(path); err != nil {
				return fmt.Errorf("Claude settings: %w", err)
			}
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("Claude settings: %w", err)
		}
		mode = info.Mode().Perm()
		// "null" decodes without error, into no map.
		if err := json.Unmarshal(data, &settings); err != nil || settings == nil {
			log.Printf("Claude settings left alone: %s does not hold a JSON object", path)
			return nil
		}
	}
	if _, ok := settings[retentionKey]; ok {
		return nil
	}
	settings[retentionKey] = json.RawMessage(retentionDays)

	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(settings); err != nil {
		return fmt.Errorf("Claude settings: %w", err)
	}
	if err := writeAtomic(path, out.Bytes(), mode); err != nil {
		return fmt.Errorf("Claude settings: %w", err)
	}
	return nil
}
