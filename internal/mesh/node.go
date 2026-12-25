package mesh

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/envknob"
	"tailscale.com/ipn"
	"tailscale.com/logtail"
	"tailscale.com/net/tsaddr"
	"tailscale.com/tsnet"
	"tailscale.com/types/logger"
)

// attemptTimeout bounds one address of a name that has more to try.
const attemptTimeout = 10 * time.Second

type (
	dialFunc   func(ctx context.Context, network, addr string) (net.Conn, error)
	lookupFunc func(ctx context.Context, network, host string) ([]netip.Addr, error)
)

// Node is this machine's place in the tailnet. Its parts are functions so that
// the services can be tested without one.
type Node struct {
	listen func(network, addr string) (net.Listener, error)
	dial   dialFunc
	// lookup also asks the resolver of the machine's own network, so what it
	// returns can be anything.
	lookup lookupFunc
	// tailnet leaves the tailnet for an address that no peer has.
	tailnet dialFunc
	own     func() []netip.Addr // this node's addresses
	whois   func(ctx context.Context, remoteAddr string) (*apitype.WhoIsResponse, error)
	rename  func(ctx context.Context, hostname string) error
	close   func() error
}

// Start joins the tailnet as hostname and returns once the node is up.
// stateDir keeps the node's identity; authKey may be empty if it already holds
// one.
func Start(ctx context.Context, hostname, authKey, stateDir string) (*Node, error) {
	if stateDir == "" {
		// tsnet would pick a folder of its own.
		return nil, errors.New("join tailnet: no state folder")
	}
	disableTailscaleLogs()
	srv := &tsnet.Server{
		Hostname:  hostname,
		AuthKey:   authKey,
		Dir:       stateDir,
		Ephemeral: true,
		// Its logs can show keys and login URLs; without UserLogf it would
		// write the latter to the standard logger.
		Logf:     logger.Discard,
		UserLogf: logger.Discard,
	}
	if _, err := srv.Up(ctx); err != nil {
		return nil, errors.Join(startError(ctx, err, authKey), srv.Close())
	}
	client, err := srv.LocalClient()
	if err != nil {
		return nil, errors.Join(startError(ctx, err, authKey), srv.Close())
	}
	return &Node{
		listen: srv.Listen,
		dial:   splitDial(srv.LookupIP, srv.Dial, (&net.Dialer{}).DialContext),
		lookup: srv.LookupIP, tailnet: srv.Dial,
		own: func() []netip.Addr {
			v4, v6 := srv.TailscaleIPs()
			return []netip.Addr{v4, v6}
		},
		whois: client.WhoIs,
		rename: func(ctx context.Context, hostname string) error {
			_, err := client.EditPrefs(ctx, &ipn.MaskedPrefs{Prefs: ipn.Prefs{Hostname: hostname}, HostnameSet: true})
			return err
		},
		close: srv.Close,
	}, nil
}

// disableTailscaleLogs stops tsnet from sending its logs to Tailscale and from
// buffering them on disk. It lasts for the whole process and must come before
// the server starts.
func disableTailscaleLogs() {
	// Uploads get a transport that drops them, and network flow logs stay off.
	envknob.SetNoLogsNoSupport()
	// The first does not stop the buffer files being filled; this drops every
	// line before it gets there.
	logtail.Disable()
}

// startError hides the auth key in an error from tsnet. It does not wrap err,
// whose text would still hold the key.
func startError(ctx context.Context, err error, authKey string) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("join tailnet: %w", ctxErr)
	}
	return fmt.Errorf("join tailnet: %s", redact(err.Error(), authKey))
}

// Rename gives the node a new hostname while it stays connected. An ephemeral
// node must not be restarted for this: closing it logs it out.
func (n *Node) Rename(ctx context.Context, hostname string) error {
	switch {
	case hostname == "":
		// Tailscale would fall back to the machine's own name.
		return errors.New("rename node: no hostname")
	case n.rename == nil:
		return errors.New("rename node: not joined to a tailnet")
	}
	if err := n.rename(ctx, hostname); err != nil {
		return fmt.Errorf("rename node to %s: %w", hostname, err)
	}
	return nil
}

// Listen accepts connections made to this node over the tailnet.
func (n *Node) Listen(network, addr string) (net.Listener, error) {
	ln, err := n.listen(network, addr)
	if err != nil {
		return nil, fmt.Errorf("listen on tailnet %s: %w", addr, err)
	}
	return ln, nil
}

// Dial connects to addr, over the tailnet if it is a tailnet address and
// directly if not.
func (n *Node) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	return n.dial(ctx, network, addr)
}

// Close leaves the tailnet and closes its listeners and connections.
func (n *Node) Close() error {
	if err := n.close(); err != nil {
		return fmt.Errorf("leave tailnet: %w", err)
	}
	return nil
}

// WhoIs identifies the tailnet peer at remoteAddr. On any doubt it returns the
// zero Peer and an error.
func (n *Node) WhoIs(ctx context.Context, remoteAddr string) (Peer, error) {
	who, err := n.whois(ctx, remoteAddr)
	switch {
	case err != nil:
		return Peer{}, fmt.Errorf("identify %s: %w", remoteAddr, err)
	case who == nil || who.Node == nil:
		return Peer{}, fmt.Errorf("identify %s: unknown node", remoteAddr)
	case len(who.Node.Tags) != 0:
		return Peer{Tags: slices.Clone(who.Node.Tags), ID: string(who.Node.StableID)}, nil
	case who.UserProfile == nil:
		return Peer{}, fmt.Errorf("identify %s: unknown user", remoteAddr)
	}
	return Peer{Login: who.UserProfile.LoginName, ID: string(who.Node.StableID)}, nil
}

// splitDial sends only tailnet addresses through tailnet. tsnet could dial the
// others too, but the connections it makes on the host's network cannot be
// half-closed, and a name like localhost could be sent to the tailnet's DNS
// servers.
//
// "Tailnet address" means one in Tailscale's own ranges. LAN addresses behind a
// subnet router are therefore dialled directly and aren't reached through the
// tailnet.
func splitDial(
	lookup lookupFunc,
	tailnet, direct dialFunc,
) dialFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("dial: %w", err)
		}
		if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
			return direct(ctx, network, addr)
		}
		var ips []netip.Addr
		if ip, err := netip.ParseAddr(host); err == nil {
			ips = []netip.Addr{ip}
		} else if ips, err = lookup(ctx, network, host); err != nil {
			return nil, fmt.Errorf("dial %s: %w", addr, err)
		}
		var first error
		for i, ip := range ips {
			dial := direct
			if tsaddr.IsTailscaleIP(ip) {
				dial = tailnet
			}
			attempt, cancel := ctx, context.CancelFunc(func() {})
			if i < len(ips)-1 {
				attempt, cancel = context.WithTimeout(ctx, attemptTimeout)
			}
			conn, err := dial(attempt, network, net.JoinHostPort(ip.String(), port))
			cancel()
			if err == nil {
				return conn, nil
			}
			if first == nil {
				first = err
			}
		}
		if first == nil {
			first = errors.New("no addresses")
		}
		return nil, fmt.Errorf("dial %s: %w", addr, first)
	}
}
