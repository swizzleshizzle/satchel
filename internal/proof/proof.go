// Package proof lets home tell the agent it started from whoever else answers to
// the agent's name. Each start gets a secret of its own; home sends a random
// nonce, and the agent answers with a MAC over it and the address home reached it
// at. An impostor that passes the question on to the real agent gets an answer
// for the real one's address, not for its own.
//
// It knows nothing of the network: a peer is whatever string names it at both
// ends, and a device whatever the network can delete it by.
package proof

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sync"
)

const (
	// Env is the variable that an agent is given its secret in.
	Env = "SATCHEL_PROOF"
	// NonceSize is the length of what home asks with.
	NonceSize = 32

	// prefix makes a secret recognisable in a text.
	prefix = "satchel-proof-"
	// label keeps these MACs apart from any other use of the secret.
	label = "satchel agent proof v1\n"
)

var (
	// ErrUnknown reports that home has no secret to know the agent by. Trying
	// again will not mend that.
	ErrUnknown = errors.New("satchel does not know which agent to expect")
	// ErrWrong reports an answer that the agent sought would not have given.
	ErrWrong = errors.New("its proof is wrong")
	// ErrNotNoted reports a right answer from a device that home could not note.
	// It is refused all the same, as nobody would know which device to delete.
	ErrNotNoted = errors.New("it proved itself, but that could not be noted")

	whole    = regexp.MustCompile(`^` + prefix + `[0-9a-f]{64}$`)
	anywhere = regexp.MustCompile(prefix + `[0-9a-f]+`)
)

// Secret is what one started agent proves itself with.
type Secret string

// New returns a random secret.
func New() Secret { return Secret(prefix + hex.EncodeToString(random(32))) }

// random returns n random bytes. The program ends if there are none to be had.
func random(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b) // never fails
	return b
}

// Parse returns text as a secret. Its error does not show the text.
func Parse(text string) (Secret, error) {
	if !whole.MatchString(text) {
		return "", errors.New("not a proof secret")
	}
	return Secret(text), nil
}

// Format keeps the secret out of logs and error messages.
func (s Secret) Format(f fmt.State, _ rune) { _, _ = fmt.Fprint(f, "[redacted]") }

// Redact removes every secret from text.
func Redact(text string) string { return anywhere.ReplaceAllString(text, "[redacted]") }

// Answer is the agent's answer to nonce for who reached it as peer.
func (s Secret) Answer(nonce []byte, peer string) ([]byte, error) {
	switch {
	// With an empty key anyone could give the answer.
	case !whole.MatchString(string(s)):
		return nil, errors.New("there is no secret to prove anything with")
	case len(nonce) != NonceSize:
		return nil, fmt.Errorf("the nonce is not %d bytes", NonceSize)
	case peer == "":
		return nil, errors.New("it is not known at which address the question arrived")
	}
	mac := hmac.New(sha256.New, []byte(s))
	// The peer is the only part whose length varies, and comes last.
	mac.Write([]byte(label))
	mac.Write(nonce)
	mac.Write([]byte(peer))
	return mac.Sum(nil), nil
}

// Known is the agents that would do as the one sought.
type Known interface {
	// Secrets returns their secrets by the ID of the start, or an error that
	// matches ErrUnknown if there are none.
	Secrets() (map[string]Secret, error)
	// Proven notes the device that the agent of a start has proved itself from.
	Proven(id, device string) error
}

// Verifier remembers which peers have proved to be an agent that is Known.
type Verifier struct {
	known Known

	mu     sync.Mutex
	proven map[string]string // the device by peer
}

// NewVerifier returns a Verifier to which nobody has proved anything.
func NewVerifier(known Known) *Verifier {
	return &Verifier{known: known, proven: map[string]string{}}
}

// Proven reports whether device has proved itself as peer.
func (v *Verifier) Proven(peer, device string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	was, ok := v.proven[peer]
	return ok && was == device
}

// Verify has device, reached as peer, prove itself. ask sends the nonce to it and
// returns its answer.
func (v *Verifier) Verify(peer, device string, ask func(nonce []byte) ([]byte, error)) error {
	secrets, err := v.known.Secrets()
	if err != nil {
		return err
	}
	if len(secrets) == 0 {
		return ErrUnknown
	}
	nonce := random(NonceSize)
	answer, err := ask(nonce)
	if err != nil {
		return err
	}
	for id, secret := range secrets {
		want, err := secret.Answer(nonce, peer)
		if err != nil {
			return err
		}
		if !hmac.Equal(want, answer) {
			continue
		}
		if err := v.known.Proven(id, device); err != nil {
			return fmt.Errorf("%w: %w", ErrNotNoted, err)
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		v.proven[peer] = device
		return nil
	}
	return ErrWrong
}
