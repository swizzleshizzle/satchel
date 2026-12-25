package mesh

import (
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	gossh "golang.org/x/crypto/ssh"
)

// loopbackDialTimeout is ample: the other end is on this machine.
const loopbackDialTimeout = 10 * time.Second

// destination is what a client asks a direct-tcpip channel to lead to.
type destination struct {
	Host       string
	Port       uint32
	OriginHost string
	OriginPort uint32
}

// addresses returns where to connect, and none if that is not allowed. Names are
// compared and never looked up: what they resolve to could be anywhere.
func (d destination) addresses() []string {
	if d.Port < 1 || d.Port > 65535 {
		return nil
	}
	port := strconv.Itoa(int(d.Port))
	four, six := net.JoinHostPort("127.0.0.1", port), net.JoinHostPort("::1", port)
	switch strings.ToLower(d.Host) {
	case "127.0.0.1":
		return []string{four}
	case "::1":
		return []string{six}
	case "localhost":
		return []string{four, six}
	}
	return nil
}

// forwardLocal connects a client to a port that only programs in the session can
// reach. ctx ends with the SSH connection.
func forwardLocal(ctx context.Context, newChan gossh.NewChannel) {
	// Rejecting and accepting fail only if the client has left.
	var to destination
	if err := gossh.Unmarshal(newChan.ExtraData(), &to); err != nil {
		_ = newChan.Reject(gossh.ConnectionFailed, "malformed request")
		return
	}
	addresses := to.addresses()
	if len(addresses) == 0 {
		_ = newChan.Reject(gossh.Prohibited, "only localhost can be forwarded to")
		return
	}
	dialer := net.Dialer{Timeout: loopbackDialTimeout}
	var local net.Conn
	var err error
	for _, address := range addresses {
		if local, err = dialer.DialContext(ctx, "tcp", address); err == nil {
			break
		}
	}
	if err != nil {
		_ = newChan.Reject(gossh.ConnectionFailed, err.Error())
		return
	}
	defer local.Close()
	ch, requests, err := newChan.Accept()
	if err != nil {
		return
	}
	tunnel(ctx, ch, requests, local.(*net.TCPConn))
}

// tunnel copies both ways until both directions have ended, passing the end of
// one on as a half-close.
//
// A read from the channel ends alike when the client has finished sending and
// when it is gone. Only the end of the channel's requests tells the second, and
// local, which may be silent for good, is closed then.
func tunnel(ctx context.Context, ch gossh.Channel, requests <-chan *gossh.Request, local *net.TCPConn) {
	sent := make(chan struct{})
	go func() {
		gossh.DiscardRequests(requests)
		// What the client sent before it closed the channel still arrives, but
		// a program that does not read it cannot outlast the connection.
		select {
		case <-sent:
		case <-ctx.Done():
			select {
			case <-sent:
			case <-time.After(drainGrace):
			}
		}
		local.Close()
	}()

	var copies sync.WaitGroup
	copies.Go(func() {
		defer close(sent)
		// If local takes no more it may still have something to say, so a
		// failure ends this direction only.
		_, _ = io.Copy(local, ch)
		_ = local.CloseWrite()
	})
	copies.Go(func() {
		_, err := io.Copy(ch, local)
		if err == nil {
			err = ch.CloseWrite()
		}
		if err != nil {
			// local was cut off, and the client has to hear of it.
			_ = ch.Close()
		}
	})
	copies.Wait()
	_ = ch.Close()
}
