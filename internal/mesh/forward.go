package mesh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strconv"
	"sync"
	"syscall"
	"time"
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
	var pause time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !temporary(err) {
				return fmt.Errorf("accept: %w", err)
			}
			pause = min(max(2*pause, 5*time.Millisecond), time.Second)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(pause):
			}
			continue
		}
		pause = 0
		handlers.Go(func() {
			defer conn.Close()
			// Unblocks a handler that is reading or writing.
			defer context.AfterFunc(ctx, func() { conn.Close() })()
			handle(ctx, conn)
		})
	}
}

// temporary reports whether Accept may work again shortly: the process or the
// system is out of files, or the caller gave up while queued.
func temporary(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.ECONNABORTED)
}

// PeerAddr returns the address of the other end of conn, and false if it has
// none, in which case the connection must be refused. gVisor's connections
// return nil once reset.
func PeerAddr(conn net.Conn) (string, bool) { return addrText(conn.RemoteAddr()) }

// addrText is the text of an address that may be missing.
func addrText(addr net.Addr) (string, bool) {
	if addr == nil {
		return "", false
	}
	// An interface can be non-nil and still hold a nil pointer.
	if v := reflect.ValueOf(addr); v.Kind() == reflect.Pointer && v.IsNil() {
		return "", false
	}
	return addr.String(), true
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
		if remote, ok := PeerAddr(conn); !ok || !allow(remote) {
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
