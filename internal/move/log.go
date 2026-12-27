package move

import (
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"unicode"

	"satchel/internal/backend"
	"satchel/internal/proof"
)

// NewLog returns a writer to a move's log file and to the terminal. A move is
// usually started over ssh and outlives it, so what the terminal does with a
// write is ignored, and the file is written first.
func NewLog(file, terminal io.Writer) io.Writer { return &tee{file: file, terminal: terminal} }

type tee struct {
	mu             sync.Mutex
	file, terminal io.Writer
}

func (t *tee) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n, err := t.file.Write(p)
	// The terminal may be gone; the file has it.
	_, _ = t.terminal.Write(p)
	return n, err
}

// say prints one line about the move.
func (m *Mover) say(format string, args ...any) {
	line := m.scrub(fmt.Sprintf(format, args...))
	m.mu.Lock()
	defer m.mu.Unlock()
	// A log that cannot be written must not stop a move half way.
	_, _ = fmt.Fprintln(m.Log, line)
}

// hide notes a key or link that was made for this move.
func (m *Mover) hide(secret string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hidden = append(m.hidden, secret)
}

var (
	tailnetKey = regexp.MustCompile(`tskey-[A-Za-z0-9_-]+`)
	signedURL  = regexp.MustCompile(`https?://[^\s"']*(?:X-Amz-|sig=)[^\s"']*`)
)

// scrub makes text fit to show and to keep: without keys or signed links, and
// unable to steer a terminal. Errors of other parts, and of a rented host, end
// up in it.
func (m *Mover) scrub(text string) string {
	m.mu.Lock()
	secrets := append([]string{m.Cfg.Tailscale.OAuthClientSecret, m.Cfg.Vast.APIKey}, m.hidden...)
	m.mu.Unlock()
	text = backend.RedactLent(proof.Redact(text))
	for _, r := range m.Cfg.Replicas {
		secrets = append(secrets, r.Secrets()...)
	}
	for _, secret := range secrets {
		// Replacing something very short would only garble the message.
		if len(secret) >= 4 {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	text = signedURL.ReplaceAllString(tailnetKey.ReplaceAllString(text, "[redacted]"), "[redacted]")
	return strings.Map(func(r rune) rune {
		if r == '\n' || unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, text)
}

// scrubbed is an error with a text that may be shown. It matches what the
// original did.
type scrubbed struct {
	text string
	err  error
}

func (e scrubbed) Error() string { return e.text }
func (e scrubbed) Unwrap() error { return e.err }

func (m *Mover) clean(err error) error {
	if err == nil {
		return nil
	}
	return scrubbed{m.scrub(err.Error()), err}
}
