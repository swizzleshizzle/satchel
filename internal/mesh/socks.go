package mesh

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"

	"github.com/things-go/go-socks5"
)

// SOCKS serves a SOCKS5 proxy on a localhost address, through which programs in
// the container reach the tailnet and everything else.
func SOCKS(ctx context.Context, n *Node, addr string) error {
	// It asks for no password, so it must not be reachable from elsewhere.
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("SOCKS proxy: %w", err)
	}
	if ip, err := netip.ParseAddr(host); host != "localhost" && (err != nil || !ip.IsLoopback()) {
		return fmt.Errorf("SOCKS proxy: %s is not a localhost address", addr)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("SOCKS proxy: %w", err)
	}
	return serveSOCKS(ctx, ln, n.Dial)
}

func serveSOCKS(ctx context.Context, ln net.Listener, dial dialFunc) error {
	err := serve(ctx, ln, func(ctx context.Context, conn net.Conn) {
		// Made per connection so that dials, and what they open, end with ctx.
		server := socks5.NewServer(
			socks5.WithResolver(noResolver{}),
			// BIND and UDP ASSOCIATE would open listeners of their own.
			socks5.WithRule(&socks5.PermitCommand{EnableConnect: true}),
			socks5.WithDial(func(_ context.Context, network, addr string) (net.Conn, error) {
				target, err := dial(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return closeWith(ctx, target), nil
			}),
		)
		// The client has had its reply; a failed connection is not our error.
		_ = server.ServeConn(conn)
	})
	if err != nil {
		return fmt.Errorf("SOCKS proxy: %w", err)
	}
	return nil
}

// noResolver leaves names to the dialer. The library's resolver would ask the
// system's DNS, which does not know the tailnet's names.
type noResolver struct{}

func (noResolver) Resolve(ctx context.Context, _ string) (context.Context, net.IP, error) {
	return ctx, nil, nil
}

// boundConn is a connection that is closed when its context ends.
type boundConn struct {
	net.Conn
	stop func() bool
}

func closeWith(ctx context.Context, conn net.Conn) net.Conn {
	return &boundConn{Conn: conn, stop: context.AfterFunc(ctx, func() { conn.Close() })}
}

func (c *boundConn) Close() error {
	c.stop()
	return c.Conn.Close()
}

func (c *boundConn) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return errors.ErrUnsupported
}
