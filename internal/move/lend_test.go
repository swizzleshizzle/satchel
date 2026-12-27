package move

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNoSessionGetsTheSecretKeyOfR2(t *testing.T) {
	for name, move := range map[string]func(*world) error{
		"away": func(w *world) error { return w.toVast() },
		"back": func(w *world) error { return w.rented().toLocal() },
	} {
		w := newWorld(t)
		w.m.Cfg.Replicas[1].Endpoint = "https://account1.r2.cloudflarestorage.com"
		require.NoError(t, move(w), name)
		for _, agent := range []string{home, arriving} {
			s, sent := w.settings[agent]
			require.True(t, sent, agent)
			assert.NotContains(t, fmt.Sprintf("%+v", s.Replicas), s3Secret, name)
			token := s.Replicas[len(s.Replicas)-1].Token
			require.NotEmpty(t, token, name)
			claims, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
			require.NoError(t, err)
			assert.Contains(t, string(claims), `"chunks/","snapshots/demo/"`, name)
			assert.Equal(t, "key [redacted]", w.m.scrub("key "+strings.Fields(token)[0]))
		}
		assert.NotContains(t, w.log.String(), "your own key", name)
	}
}

func TestAMoveWarnsWhenTheHostGetsTheUsersKey(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, w.toVast())
	assert.Contains(t, w.log.String(), `WARNING: the rented machine gets your own key for the replica "r2"`)
}
