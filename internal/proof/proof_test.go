package proof

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// known is a Known in memory.
type known struct {
	secrets map[string]Secret
	proven  []string
	err     error
}

func (k *known) Secrets() (map[string]Secret, error) { return k.secrets, nil }
func (k *known) Proven(id, device string) error {
	k.proven = append(k.proven, id+" "+device)
	return k.err
}

func TestSecretForm(t *testing.T) {
	a, b := New(), New()
	assert.NotEqual(t, a, b)
	got, err := Parse(string(a))
	require.NoError(t, err)
	assert.Equal(t, a, got)
	for _, text := range []string{"", "x", string(a) + "0", " " + string(a), strings.ToUpper(string(a)), string(a) + "\n"} {
		_, err := Parse(text)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), string(a)[len(prefix):])
	}
}

func TestSecretIsNotPrinted(t *testing.T) {
	s := New()
	hidden := string(s)[len(prefix):]
	for _, format := range []string{"%v", "%s", "%q", "%x", "%+v", "%#v"} {
		assert.NotContains(t, fmt.Sprintf(format, struct{ S Secret }{s}), hidden, format)
		assert.NotContains(t, fmt.Sprintf(format, s), hidden, format)
	}
	assert.Equal(t, "a [redacted] b", Redact("a "+string(s)+" b"))
	// It has to survive being written down.
	data, err := json.Marshal(s)
	require.NoError(t, err)
	assert.Equal(t, `"`+string(s)+`"`, string(data))
}

func TestAnswerDependsOnEverything(t *testing.T) {
	s, nonce, other := New(), random(NonceSize), random(NonceSize)
	answer := func(s Secret, nonce []byte, peer string) string {
		a, err := s.Answer(nonce, peer)
		require.NoError(t, err)
		return string(a)
	}
	first := answer(s, nonce, "100.64.0.1")
	assert.Equal(t, first, answer(s, nonce, "100.64.0.1"))
	assert.NotEqual(t, first, answer(New(), nonce, "100.64.0.1"))
	assert.NotEqual(t, first, answer(s, other, "100.64.0.1"))
	assert.NotEqual(t, first, answer(s, nonce, "100.64.0.2"))

	for what, err := range map[string]error{
		"no secret":   second(Secret("").Answer(nonce, "p")),
		"short nonce": second(s.Answer(nonce[1:], "p")),
		"no peer":     second(s.Answer(nonce, "")),
	} {
		assert.Error(t, err, what)
	}
}

func second(_ []byte, err error) error { return err }

func TestVerify(t *testing.T) {
	mine, others := New(), New()
	as := func(s Secret, peer string) func([]byte) ([]byte, error) {
		return func(nonce []byte) ([]byte, error) { return s.Answer(nonce, peer) }
	}
	for what, c := range map[string]struct {
		ask  func([]byte) ([]byte, error)
		want error
	}{
		"the agent":               {as(mine, "here"), nil},
		"another session's":       {as(others, "here"), ErrWrong},
		"relayed to the real one": {as(mine, "there"), ErrWrong},
		"nothing":                 {func([]byte) ([]byte, error) { return nil, nil }, ErrWrong},
		"the nonce itself":        {func(n []byte) ([]byte, error) { return n, nil }, ErrWrong},
	} {
		t.Run(what, func(t *testing.T) {
			k := &known{secrets: map[string]Secret{"s1": mine, "s2": New()}}
			v := NewVerifier(k)
			assert.False(t, v.Proven("here", "d1"))
			assert.ErrorIs(t, v.Verify("here", "d1", c.ask), c.want)
			assert.Equal(t, c.want == nil, v.Proven("here", "d1"))
			assert.False(t, v.Proven("there", "d1"), "another address proves itself again")
			assert.False(t, v.Proven("here", "d2"), "as does another device at the same one")
			if c.want == nil {
				assert.Equal(t, []string{"s1 d1"}, k.proven)
			} else {
				assert.Empty(t, k.proven)
			}
		})
	}
}

func TestVerifyAsksNobodyItCouldNotKnow(t *testing.T) {
	v := NewVerifier(&known{})
	assert.ErrorIs(t, v.Verify("here", "d1", func([]byte) ([]byte, error) {
		t.Error("asked")
		return nil, nil
	}), ErrUnknown)
}

func TestVerifyNeedsTheDeviceNoted(t *testing.T) {
	s := New()
	k := &known{secrets: map[string]Secret{"s1": s}, err: errors.New("disk full")}
	v := NewVerifier(k)
	assert.ErrorContains(t, v.Verify("here", "d1", func(n []byte) ([]byte, error) { return s.Answer(n, "here") }), "disk full")
	assert.False(t, v.Proven("here", "d1"))
}

func TestNoncesDiffer(t *testing.T) {
	s := New()
	v := NewVerifier(&known{secrets: map[string]Secret{"s1": s}})
	seen := map[string]bool{}
	for range 5 {
		require.NoError(t, v.Verify("here", "d1", func(n []byte) ([]byte, error) {
			seen[string(n)] = true
			return s.Answer(n, "here")
		}))
	}
	assert.Len(t, seen, 5)
}
