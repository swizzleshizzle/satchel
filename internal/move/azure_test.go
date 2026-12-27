package move

import (
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/config"
)

var accountKey = base64.StdEncoding.EncodeToString([]byte("of the account"))

func onAzure(w *world) {
	w.m.Cfg.Replicas[1] = config.ReplicaConfig{
		Name: "work", Kind: backend.AzureKind, Account: "testaccount", Container: "satchel", AccountKey: accountKey,
	}
}

// The key opens the user's whole storage account.
func TestNoSessionGetsTheKeyOfAnAzureAccount(t *testing.T) {
	check := func(w *world, name string) {
		t.Helper()
		s, sent := w.settings[name]
		require.True(t, sent, name)
		assert.NotContains(t, fmt.Sprintf("%+v", s.Replicas), accountKey, name)
		last := s.Replicas[len(s.Replicas)-1]
		assert.Equal(t, "work", last.Name)
		assert.Contains(t, last.Token, "sp=rcwl", name)
		_, err := backend.Open(s.Replicas[len(s.Replicas)-1:])
		assert.NoError(t, err, "an agent can use what it is sent")
	}
	w := newWorld(t)
	onAzure(w)
	require.NoError(t, w.toVast())
	check(w, home)
	check(w, arriving)

	w = newWorld(t).rented()
	onAzure(w)
	require.NoError(t, w.toLocal())
	check(w, home)
	check(w, arriving)
}

func TestAzureTokensAreNotShown(t *testing.T) {
	w := newWorld(t)
	onAzure(w)
	link := "https://testaccount.blob.core.windows.net/satchel/bin/satchel?se=2026&sig=SIGNED%3D&sp=r"
	got := w.m.scrub("get " + link + " refused, key " + accountKey)
	assert.Equal(t, "get [redacted] refused, key [redacted]", got)
	assert.NotContains(t, w.m.scrub(`{"url":"https://a.example.com/b?sp=r\u0026sig=SIGNED"}`), "SIGNED")
}
