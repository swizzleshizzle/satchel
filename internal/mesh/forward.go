package mesh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
)

// serve handles each connection of ln until ctx is cancelled. It then closes ln
// and the connections, waits for the handlers and returns nil.
func serve(ctx context.Context, ln net.Listener, handle func(context.Context, net.Conn)) error {
	ctx, cancel := context.WithCancel(ctx)
	var handlers sync.WaitGroup
	defer handlers.Wait()
	defer cancel()
	defer ln.Close()
	defer context.AfterFunc(ctx, func() { ln.Close() })()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept: %w", err)
		}
		handlers.Go(func() {
			defer conn.Close()
			// Unblocks a handler that is reading or writing.
			defer context.AfterFunc(ctx, func() { conn.Close() })()
			handle(ctx, conn)
		})
	}
}

// Forward serves the node's port by connecting to the same port on localhost,
// for the peers that allow accepts.
func Forward(ctx context.Context, n *Node, port int, allow func(remoteAddr string) bool) error {
	if allow == nil {
		return errors.New("forward: no access rule")
	}
	ln, err := n.Listen("tcp", ":"+strconv.Itoa(port))
	if err != nil {
		return fmt.Errorf("forward port %d: %w", port, err)
	}
	backend := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	err = serve(ctx, ln, func(ctx context.Context, conn net.Conn) {
		if !allow(conn.RemoteAddr().String()) {
			return
		}
		// Nothing listening yet is ordinary; the caller just sees the
		// connection close.
		local, err := (&net.Dialer{}).DialContext(ctx, "tcp", backend)
		if err != nil {
			return
		}
		defer local.Close()
		defer context.AfterFunc(ctx, func() { local.Close() })()
		proxy(conn, local)
	})
	if err != nil {
		return fmt.Errorf("forward port %d: %w", port, err)
	}
	return nil
}

// proxy copies both ways until both directions end. One side finishing its
// sending is passed on as a half-close; a failure ends both.
func proxy(a, b net.Conn) {
	var wg sync.WaitGroup
	pipe := func(dst, src net.Conn) {
		if _, err := io.Copy(dst, src); err == nil {
			if half, ok := dst.(interface{ CloseWrite() error }); ok && half.CloseWrite() == nil {
				return
			}
		}
		a.Close()
		b.Close()
	}
	wg.Go(func() { pipe(a, b) })
	wg.Go(func() { pipe(b, a) })
	wg.Wait()
}
