package network

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsUser(t *testing.T) {
	logins := []string{"you@example.com"}
	assert.True(t, Peer{Login: "You@Example.com"}.IsUser(logins))
	assert.False(t, Peer{Login: "friend@example.com"}.IsUser(logins))
	assert.False(t, Peer{Login: "you@example.com"}.IsUser(nil))
	assert.False(t, Peer{Home: true}.IsUser(logins))
	assert.False(t, Peer{}.IsUser([]string{""}))
}
