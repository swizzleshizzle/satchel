package mesh

import (
	"slices"

	"satchel/internal/network"
)

const (
	tagSession = "tag:satchel"     // session containers
	tagCLI     = "tag:satchel-cli" // the home CLI
)

// Peer is who is at the other end of a tailnet connection.
type Peer struct {
	Login string // empty for a tagged node
	Tags  []string
	ID    string // Tailscale's ID of the node, which the API can delete it by
}

// vouch says what a peer is to an agent. A tagged node is nobody's device, even if
// Tailscale gives a login with it.
func vouch(p Peer) network.Peer {
	if len(p.Tags) != 0 {
		return network.Peer{Home: slices.Contains(p.Tags, tagCLI)}
	}
	return network.Peer{Login: p.Login}
}
