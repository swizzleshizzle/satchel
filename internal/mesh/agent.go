package mesh

import (
	"context"
	"net"

	gossh "golang.org/x/crypto/ssh"

	"satchel/internal/network"
)

// AgentNode is the place of a session's agent in the tailnet, and what it serves
// there.
type AgentNode struct{ *Node }

// StartAgent is Start for an agent.
func StartAgent(ctx context.Context, hostname, authKey, stateDir string) (*AgentNode, error) {
	n, err := Start(ctx, hostname, authKey, stateDir)
	if err != nil {
		return nil, err
	}
	return &AgentNode{n}, nil
}

// Identify returns who is at remoteAddr. On any doubt it returns the zero Peer and
// an error.
func (n *AgentNode) Identify(ctx context.Context, remoteAddr string) (network.Peer, error) {
	p, err := n.WhoIs(ctx, remoteAddr)
	if err != nil {
		return network.Peer{}, err
	}
	return vouch(p), nil
}

// ProofPeer is what the proof of an agent is tied to: the address that the other
// end of conn dialled.
func (n *AgentNode) ProofPeer(conn net.Conn) (string, bool) { return LocalPeer(conn) }

// SSH is the function SSH on this node.
func (n *AgentNode) SSH(ctx context.Context, hostKey gossh.Signer, allow func(remoteAddr string) bool) error {
	return SSH(ctx, n.Node, hostKey, allow)
}

// Forward is the function Forward on this node.
func (n *AgentNode) Forward(ctx context.Context, port int, allow func(remoteAddr string) bool) error {
	return Forward(ctx, n.Node, port, allow)
}

// SOCKS is the function SOCKS on this node.
func (n *AgentNode) SOCKS(ctx context.Context, addr string) error { return SOCKS(ctx, n.Node, addr) }
