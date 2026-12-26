// Package network is what satchel needs of a network that connects home, the
// sessions and the user's devices. It knows no such network: each has a package of
// its own.
package network

import (
	"errors"
	"slices"
	"strings"
)

// ErrRefused is matched by errors of a network that trying again will not mend.
var ErrRefused = errors.New("the network refused")

// Peer is who is at the other end of a connection, as the network vouches for it.
// The zero Peer, used when that is unknown, is allowed nothing.
type Peer struct {
	Home  bool   // it is satchel on the home machine, which may control an agent
	Login string // whose device it is; "" for satchel's own nodes
}

// IsUser reports whether p may use SSH and forwards: it must be a device of one of
// the user's logins.
func (p Peer) IsUser(logins []string) bool {
	return p.Login != "" && slices.ContainsFunc(logins, func(login string) bool { return strings.EqualFold(login, p.Login) })
}

// Device is one that joined the network as a session. Whoever runs it chose its
// names.
type Device struct {
	ID             string // what it is deleted by
	Name, Hostname string
}
