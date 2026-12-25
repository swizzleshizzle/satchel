package agent

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"golang.org/x/crypto/hkdf"
	gossh "golang.org/x/crypto/ssh"

	"satchel/internal/crypt"
	"satchel/internal/mesh"
)

const (
	whoisTimeout = 5 * time.Second
	socksAddr    = "127.0.0.1:1055"
	// drainTime is how long an answer that is being sent has when a node goes.
	drainTime = 2 * time.Second
)

// Node is the agent's place in the tailnet, and what it serves there. Each
// service runs until its context ends.
type Node interface {
	Listen(network, addr string) (net.Listener, error)
	WhoIs(ctx context.Context, remoteAddr string) (mesh.Peer, error)
	Rename(ctx context.Context, hostname string) error
	Close() error
	SSH(ctx context.Context, hostKey gossh.Signer, allow func(remoteAddr string) bool) error
	Forward(ctx context.Context, port int, allow func(remoteAddr string) bool) error
	SOCKS(ctx context.Context) error
}

type meshNode struct{ *mesh.Node }

func (n meshNode) SSH(ctx context.Context, hostKey gossh.Signer, allow func(string) bool) error {
	return mesh.SSH(ctx, n.Node, hostKey, allow)
}

func (n meshNode) Forward(ctx context.Context, port int, allow func(string) bool) error {
	return mesh.Forward(ctx, n.Node, port, allow)
}

func (n meshNode) SOCKS(ctx context.Context) error { return mesh.SOCKS(ctx, n.Node, socksAddr) }

func startNode(ctx context.Context, hostname, authKey, stateDir string) (Node, error) {
	n, err := mesh.Start(ctx, hostname, authKey, stateDir)
	if err != nil {
		return nil, err
	}
	return meshNode{n}, nil
}

// hostKey is the session's SSH host key, the same on whatever machine it is, so
// that ssh does not warn of an attack after a move.
func hostKey(d crypt.Domain) (gossh.Signer, error) {
	secret := append(append([]byte{}, d.Enc[:]...), d.IDKey[:]...)
	seed := make([]byte, ed25519.SeedSize)
	if _, err := io.ReadFull(hkdf.New(sha256.New, secret, nil, []byte("satchel ssh host key")), seed); err != nil {
		return nil, fmt.Errorf("derive the host key: %w", err)
	}
	signer, err := gossh.NewSignerFromKey(ed25519.NewKeyFromSeed(seed))
	if err != nil {
		return nil, fmt.Errorf("derive the host key: %w", err)
	}
	return signer, nil
}

// whois identifies a peer, never waiting long to be told.
func whois(n Node, remoteAddr string) (mesh.Peer, error) {
	ctx, cancel := context.WithTimeout(context.Background(), whoisTimeout)
	defer cancel()
	return n.WhoIs(ctx, remoteAddr)
}

// allowUser is the access rule of SSH and forwards on n. It reads the logins at
// each connection; before configure there are none.
func (s *Server) allowUser(n Node) func(remoteAddr string) bool {
	return func(remoteAddr string) bool {
		c := s.configured()
		if c == nil {
			return false
		}
		peer, err := whois(n, remoteAddr)
		if err != nil {
			log.Printf("refused: %v", err)
			return false
		}
		return mesh.AllowUser(peer, c.AllowedLogins)
	}
}

// allowControl is the access rule of the control API on n.
func allowControl(n Node) access {
	return func(r *http.Request) (bool, error) {
		peer, err := whois(n, r.RemoteAddr)
		if err != nil {
			log.Printf("not served: %v", err)
			return false, err
		}
		return mesh.AllowControl(peer), nil
	}
}

// peerListener refuses a connection that does not say where it is from, and
// keeps what the others said: a connection can lose its address later.
type peerListener struct{ net.Listener }

func (l peerListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if addr, ok := mesh.PeerAddr(conn); ok {
			return peerConn{conn, peerAddr(addr)}, nil
		}
		// There is nothing to learn from how closing it goes.
		_ = conn.Close()
	}
}

type peerConn struct {
	net.Conn
	remote peerAddr
}

func (c peerConn) RemoteAddr() net.Addr { return c.remote }

type peerAddr string

func (peerAddr) Network() string  { return "tcp" }
func (a peerAddr) String() string { return string(a) }

// services is what one node serves. All of it ends with the node.
type services struct {
	node   Node
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	http   *http.Server

	mu       sync.Mutex
	closed   bool
	ssh      bool
	forwards map[int]func() // stops the forward of a port and waits for it
}

// startServices serves the control API and the SOCKS proxy on n.
func (s *Server) startServices(ctx context.Context, n Node) (*services, error) {
	ln, err := n.Listen("tcp", ":"+controlPort)
	if err != nil {
		return nil, err
	}
	v := &services{node: n, forwards: map[int]func(){}}
	v.ctx, v.cancel = context.WithCancel(ctx)
	v.http = &http.Server{
		Handler:           s.guarded(allowControl(n)),
		ConnContext:       arrivedAt,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	v.wg.Go(func() {
		if err := v.http.Serve(peerListener{ln}); !errors.Is(err, http.ErrServerClosed) {
			log.Printf("control API: %v", err)
		}
	})
	v.serve("SOCKS proxy", func() error { return n.SOCKS(v.ctx) })
	return v, nil
}

// serve runs a service that should not end before the node does.
func (v *services) serve(name string, run func() error) {
	v.wg.Go(func() {
		if err := run(); err != nil {
			log.Printf("%s: %v", name, err)
		}
	})
}

// serveUsers starts SSH and the forwards of ports, or, if they are already
// running, changes which ports are forwarded.
func (v *services) serveUsers(key gossh.Signer, ports []int, allow func(string) bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return
	}
	if !v.ssh {
		v.ssh = true
		v.serve("SSH", func() error { return v.node.SSH(v.ctx, key, allow) })
	}
	for port, stop := range v.forwards {
		if !slices.Contains(ports, port) {
			stop()
			delete(v.forwards, port)
		}
	}
	for _, port := range ports {
		if v.forwards[port] != nil {
			continue
		}
		ctx, cancel := context.WithCancel(v.ctx)
		done := make(chan struct{})
		v.serve(fmt.Sprintf("forward of port %d", port), func() error {
			defer close(done)
			return v.node.Forward(ctx, port, allow)
		})
		v.forwards[port] = func() {
			cancel()
			<-done
		}
	}
}

// close ends the services and leaves the tailnet.
func (v *services) close() {
	v.mu.Lock()
	v.closed = true
	v.mu.Unlock()
	v.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), drainTime)
	defer cancel()
	if err := v.http.Shutdown(ctx); err != nil {
		// What is left is cut off.
		if err := errors.Join(err, v.http.Close()); err != nil {
			log.Printf("control API: %v", err)
		}
	}
	v.wg.Wait()
	if err := v.node.Close(); err != nil {
		log.Print(err)
	}
}

// applyAccess serves SSH and the forwards, if the agent has been configured and
// has a node.
func (s *Server) applyAccess() {
	// Or two configures at once could apply the older one last.
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	s.mu.Lock()
	v, c := s.current, s.conf
	s.mu.Unlock()
	if s.applying != nil && c != nil {
		s.applying(c)
	}
	if v != nil && c != nil {
		v.serveUsers(c.hostKey, c.ForwardPorts, s.allowUser(v.node))
	}
}

// join starts a node under the current name and its services.
func (s *Server) join(ctx context.Context) error {
	s.mu.Lock()
	hostname, key := s.hostname, s.authKey
	s.mu.Unlock()
	if err := os.MkdirAll(s.stateDir, 0o700); err != nil {
		return fmt.Errorf("join tailnet: %w", err)
	}
	joining, cancel := context.WithTimeout(ctx, s.joinTimeout)
	defer cancel()
	n, err := s.start(joining, hostname, key, s.stateDir)
	if err != nil {
		return err
	}
	v, err := s.startServices(ctx, n)
	if err != nil {
		return errors.Join(err, n.Close())
	}
	s.mu.Lock()
	s.current = v
	s.mu.Unlock()
	s.applyAccess()
	log.Printf("joined the tailnet as %s", hostname)
	return nil
}

func (s *Server) leave() {
	s.mu.Lock()
	v := s.current
	s.current = nil
	s.mu.Unlock()
	if v != nil {
		v.close()
	}
}

func (s *Server) joined() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current != nil
}

// serveNode keeps the agent in the tailnet until ctx ends, taking new keys.
func (s *Server) serveNode(ctx context.Context) {
	defer s.leave()
	pause := s.retryMin
	var asked chan<- error // who is waiting to hear how the next join goes
	for ctx.Err() == nil {
		var retry <-chan time.Time
		if !s.joined() {
			err := s.join(ctx)
			if asked != nil {
				asked <- err
				asked = nil
			}
			if err != nil {
				log.Printf("%s; trying again in %s", s.redact(err.Error()), pause)
				retry = time.After(pause)
				pause = min(2*pause, s.retryMax)
			} else {
				pause = s.retryMin
			}
		}
		select {
		case <-ctx.Done():
		case <-retry:
		case r := <-s.rekeys:
			s.leave()
			// tsnet ignores a new key while it has one stored.
			if err := emptyFolder(s.stateDir); err != nil {
				r.done <- fmt.Errorf("empty the node's state folder: %w", err)
				continue
			}
			s.keepOut(r.key)
			s.mu.Lock()
			s.authKey = r.key
			s.mu.Unlock()
			asked, pause = r.done, s.retryMin
		}
	}
	if asked != nil {
		asked <- errors.New("the agent is stopping")
	}
}

// emptyFolder removes what is in dir, which need not exist.
func emptyFolder(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}
