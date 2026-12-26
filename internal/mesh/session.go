package mesh

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"

	"tailscale.com/net/tsaddr"

	"satchel/internal/network"
)

// How the CLI reaches the agent of a session. A name proves nothing: the network
// the CLI is on can answer it, and any device can take it.

// LookupSession returns the addresses that hostname has in the tailnet. Others
// that the name resolves to are left out.
func (n *Node) LookupSession(ctx context.Context, hostname string) ([]string, error) {
	ips, err := n.lookup(ctx, "tcp", hostname)
	if err != nil {
		return nil, fmt.Errorf("look up %s: %w", hostname, err)
	}
	var peers []string
	for _, ip := range ips {
		if tsaddr.IsTailscaleIP(ip.Unmap()) {
			peers = append(peers, ip.Unmap().String())
		}
	}
	switch {
	case len(ips) == 0:
		return nil, fmt.Errorf("look up %s: no addresses", hostname)
	case len(peers) == 0:
		return nil, fmt.Errorf("look up %s: it has no address in the tailnet, only others, which are not connected to", hostname)
	}
	return peers, nil
}

// DialSession connects to port of the session's node at peer, an address that
// LookupSession returned, and returns the node's ID. Any other node, and any
// address that is no node's, is refused before a connection is made.
func (n *Node) DialSession(ctx context.Context, peer, port string) (net.Conn, string, error) {
	ip, err := netip.ParseAddr(peer)
	if err != nil || !tsaddr.IsTailscaleIP(ip) {
		return nil, "", fmt.Errorf("%q is not a tailnet address, so it is not connected to", peer)
	}
	id, err := n.sessionAt(ctx, peer)
	if err != nil {
		return nil, "", err
	}
	conn, err := n.tailnet(ctx, "tcp", net.JoinHostPort(peer, port))
	if err != nil {
		return nil, "", fmt.Errorf("dial %s: %w", peer, err)
	}
	// tsnet connects over the machine's own network if the node has left since.
	if from, ok := addrOf(conn.LocalAddr()); !ok || !slices.Contains(n.own(), from) {
		return nil, "", errors.Join(fmt.Errorf("dial %s: the connection did not go through the tailnet", peer), conn.Close())
	}
	// The address may have gone to another node before the connection was made.
	now, err := n.sessionAt(ctx, peer)
	if err == nil && now != id {
		err = fmt.Errorf("dial %s: another device has taken the address", peer)
	}
	if err != nil {
		return nil, "", errors.Join(err, conn.Close())
	}
	return conn, id, nil
}

// sessionAt returns the ID of the session's node at peer.
func (n *Node) sessionAt(ctx context.Context, peer string) (string, error) {
	// Without a port, or an address that is no node's could be taken for one that
	// a node here connects from.
	who, err := n.WhoIs(ctx, peer)
	switch {
	case err != nil:
		return "", err
	case !slices.Contains(who.Tags, tagSession):
		return "", fmt.Errorf("the device at %s does not have %s, so it is not spoken to", peer, tagSession)
	case who.ID == "":
		return "", fmt.Errorf("identify %s: the node has no ID", peer)
	}
	return who.ID, nil
}

// LocalPeer returns the address that the other end of conn, a connection made to
// this node, dialled: what LookupSession gave it.
func LocalPeer(conn net.Conn) (string, bool) {
	ip, ok := addrOf(conn.LocalAddr())
	return ip.String(), ok
}

func addrOf(addr net.Addr) (netip.Addr, bool) {
	text, ok := network.AddrText(addr)
	if !ok {
		return netip.Addr{}, false
	}
	at, err := netip.ParseAddrPort(text)
	return at.Addr().Unmap(), err == nil
}
