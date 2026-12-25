package mesh

import (
	"slices"
	"strings"
)

const (
	tagSession = "tag:satchel"     // session containers
	tagCLI     = "tag:satchel-cli" // the home CLI
)

// Peer is who is at the other end of a tailnet connection. The zero Peer, used
// when that is unknown, is allowed nothing.
type Peer struct {
	Login string // empty for a tagged node
	Tags  []string
	ID    string // Tailscale's ID of the node, which the API can delete it by
}

// AllowControl reports whether p may control an agent.
func AllowControl(p Peer) bool { return slices.Contains(p.Tags, tagCLI) }

// AllowUser reports whether p may use SSH and forwards: it must be a machine of
// one of the user's logins, not a tagged one.
func AllowUser(p Peer, logins []string) bool {
	if len(p.Tags) != 0 || p.Login == "" {
		return false
	}
	return slices.ContainsFunc(logins, func(login string) bool { return strings.EqualFold(login, p.Login) })
}
