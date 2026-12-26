package mesh

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/tailcfg"
)

// addressed is a connection between two addresses that carries nothing.
type addressed struct {
	net.Conn
	local, remote net.Addr
	closed        bool
}

func (a *addressed) LocalAddr() net.Addr  { return a.local }
func (a *addressed) RemoteAddr() net.Addr { return a.remote }
func (a *addressed) Close() error         { a.closed = true; return nil }

func tcpAddr(s string) net.Addr { return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(s)) }

// cliAt is a CLI's node in a tailnet with the given nodes, by address.
func cliAt(t *testing.T, nodes map[string]*tailcfg.Node, names map[string][]netip.Addr) (n *Node, dialled *[]string, conn *addressed) {
	t.Helper()
	dialled, conn = new([]string), &addressed{local: tcpAddr("100.64.0.9:4000")}
	return &Node{
		dial: func(context.Context, string, string) (net.Conn, error) {
			t.Error("the dial that may leave the tailnet was used")
			return nil, errors.New("not this one")
		},
		lookup: func(_ context.Context, _, host string) ([]netip.Addr, error) {
			ips, ok := names[host]
			if !ok {
				return nil, errors.New("no such host")
			}
			return ips, nil
		},
		tailnet: func(_ context.Context, _, addr string) (net.Conn, error) {
			*dialled = append(*dialled, addr)
			return conn, nil
		},
		own: func() []netip.Addr { return []netip.Addr{netip.MustParseAddr("100.64.0.9"), {}} },
		whois: func(_ context.Context, addr string) (*apitype.WhoIsResponse, error) {
			node, ok := nodes[addr]
			if !ok {
				return nil, errors.New("no peer")
			}
			return &apitype.WhoIsResponse{Node: node, UserProfile: &tailcfg.UserProfile{LoginName: "you@example.com"}}, nil
		},
	}, dialled, conn
}

func addrs(all ...string) (ips []netip.Addr) {
	for _, a := range all {
		ips = append(ips, netip.MustParseAddr(a))
	}
	return ips
}

func TestLookupSessionLeavesOutOtherNetworks(t *testing.T) {
	n, _, _ := cliAt(t, nil, map[string][]netip.Addr{
		"lan":     addrs("192.168.1.5", "10.0.0.5", "127.0.0.1", "2001:db8::1"),
		"mixed":   addrs("192.168.1.5", "100.64.0.1", "fd7a:115c:a1e0::1"),
		"mapped":  addrs("::ffff:100.64.0.1", "::ffff:192.168.1.5"),
		"nothing": nil,
	})
	_, err := n.LookupSession(t.Context(), "lan")
	assert.ErrorContains(t, err, "no address in the tailnet")
	got, err := n.LookupSession(t.Context(), "mixed")
	require.NoError(t, err)
	assert.Equal(t, []string{"100.64.0.1", "fd7a:115c:a1e0::1"}, got)
	got, err = n.LookupSession(t.Context(), "mapped")
	require.NoError(t, err)
	assert.Equal(t, []string{"100.64.0.1"}, got)
	for _, host := range []string{"nothing", "unknown"} {
		_, err = n.LookupSession(t.Context(), host)
		assert.Error(t, err, host)
	}
}

func TestDialSessionConnectsToSessionsOnly(t *testing.T) {
	nodes := map[string]*tailcfg.Node{
		"100.64.0.1": {StableID: "n1", Tags: []string{"tag:satchel"}},
		"100.64.0.2": {StableID: "n2", Tags: []string{"tag:satchel-cli", "tag:other"}},
		"100.64.0.3": {StableID: "n3"},
		"100.64.0.4": {Tags: []string{"tag:satchel"}},
		// Not possible, but it must not matter.
		"192.168.1.5": {StableID: "n5", Tags: []string{"tag:satchel"}},
	}
	n, dialled, conn := cliAt(t, nodes, nil)
	got, id, err := n.DialSession(t.Context(), "100.64.0.1", "7777")
	require.NoError(t, err)
	assert.Same(t, conn, got)
	assert.Equal(t, "n1", id)
	assert.Equal(t, []string{"100.64.0.1:7777"}, *dialled)

	for what, peer := range map[string]string{
		"another tag": "100.64.0.2", "a user's machine": "100.64.0.3", "no ID": "100.64.0.4", "the LAN": "192.168.1.5",
		// tsnet would dial it on the machine's own network.
		"no node's address": "100.64.0.99",
		"a name":            "satchel-demo", "nothing": "",
	} {
		n, dialled, _ := cliAt(t, nodes, nil)
		_, _, err := n.DialSession(t.Context(), peer, "7777")
		assert.Error(t, err, what)
		assert.Empty(t, *dialled, what)
	}
}

// The node can leave between the look and the dial.
func TestDialSessionRefusesAConnectionOutsideTheTailnet(t *testing.T) {
	n, _, conn := cliAt(t, map[string]*tailcfg.Node{"100.64.0.1": {StableID: "n1", Tags: []string{"tag:satchel"}}}, nil)
	for _, local := range []net.Addr{tcpAddr("192.168.1.7:4000"), nil, (*net.TCPAddr)(nil)} {
		conn.local, conn.closed = local, false
		_, _, err := n.DialSession(t.Context(), "100.64.0.1", "7777")
		assert.ErrorContains(t, err, "did not go through the tailnet")
		assert.True(t, conn.closed)
	}
}

func TestLocalPeerIsWhatTheOtherEndDialled(t *testing.T) {
	for local, want := range map[string]string{
		"100.64.0.1:7777": "100.64.0.1", "[::ffff:100.64.0.1]:7777": "100.64.0.1", "[fd7a:115c:a1e0::1]:7777": "fd7a:115c:a1e0::1",
	} {
		got, ok := LocalPeer(&addressed{local: tcpAddr(local)})
		assert.True(t, ok)
		assert.Equal(t, want, got)
	}
	for _, local := range []net.Addr{nil, (*net.TCPAddr)(nil), &net.UnixAddr{Name: "x"}} {
		_, ok := LocalPeer(&addressed{local: local})
		assert.False(t, ok)
	}
}

// The address can also go to another session's node between the look and the dial.
// The secret would then be proved by one and the keys sent to the other.
func TestDialSessionLooksAgainOnceConnected(t *testing.T) {
	first := map[string]*tailcfg.Node{"100.64.0.1": {StableID: "n1", Tags: []string{"tag:satchel"}}}
	for what, now := range map[string]*tailcfg.Node{
		"another session's": {StableID: "n2", Tags: []string{"tag:satchel"}},
		"no longer tagged":  {StableID: "n1", Tags: []string{"tag:other"}},
		"nobody's":          nil,
	} {
		nodes := maps.Clone(first)
		n, _, conn := cliAt(t, nodes, nil)
		dial := n.tailnet
		n.tailnet = func(ctx context.Context, network, addr string) (net.Conn, error) {
			delete(nodes, "100.64.0.1")
			if now != nil {
				nodes["100.64.0.1"] = now
			}
			return dial(ctx, network, addr)
		}
		_, _, err := n.DialSession(t.Context(), "100.64.0.1", "7777")
		assert.Error(t, err, what)
		assert.True(t, conn.closed, what)
	}
}
