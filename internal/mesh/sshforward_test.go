package mesh

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gossh "golang.org/x/crypto/ssh"
)

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	data := make([]byte, n)
	_, err := rand.Read(data)
	require.NoError(t, err)
	return data
}

// backend serves one connection of ln, and closes it when the test ends.
func backend(t *testing.T, ln net.Listener, handle func(c *net.TCPConn)) (done chan struct{}) {
	t.Helper()
	done = make(chan struct{})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * wait))
		handle(c.(*net.TCPConn))
	}()
	return done
}

func tcpPort(ln net.Listener) string { return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port) }

func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(wait):
		t.Fatal(what)
	}
}

// Each side finishes sending while it still hears the other.
func TestSSHForwardsToLoopback(t *testing.T) {
	for host, listenOn := range map[string]string{
		"127.0.0.1": "127.0.0.1:0", "localhost": "127.0.0.1:0", "::1": "[::1]:0", "LocalHost": "[::1]:0",
	} {
		t.Run(host, func(t *testing.T) {
			ln, err := net.Listen("tcp", listenOn)
			if err != nil && listenOn != "127.0.0.1:0" {
				t.Skip("no IPv6 here")
			}
			require.NoError(t, err)
			defer ln.Close()
			c, _ := connect(t)
			// More than a channel's window.
			question, answer := randomBytes(t, 5<<20), randomBytes(t, 5<<20)

			for _, clientFirst := range []bool{true, false} {
				var got []byte
				done := backend(t, ln, func(b *net.TCPConn) {
					if clientFirst {
						got, _ = io.ReadAll(b)
						_, _ = b.Write(answer)
						return
					}
					_, _ = b.Write(answer)
					_ = b.CloseWrite()
					got, _ = io.ReadAll(b)
				})
				conn, err := c.Dial("tcp", net.JoinHostPort(host, tcpPort(ln)))
				require.NoError(t, err)
				half := conn.(interface{ CloseWrite() error })
				var heard []byte
				if clientFirst {
					_, err = conn.Write(question)
					require.NoError(t, err)
					require.NoError(t, half.CloseWrite())
					heard, err = io.ReadAll(conn)
					require.NoError(t, err)
				} else {
					heard, err = io.ReadAll(conn)
					require.NoError(t, err)
					_, err = conn.Write(question)
					require.NoError(t, err)
					require.NoError(t, half.CloseWrite())
				}
				waitFor(t, done, "the backend did not finish")
				assert.True(t, bytes.Equal(question, got), "to the backend")
				assert.True(t, bytes.Equal(answer, heard), "from the backend")
				conn.Close()
			}
		})
	}
}

func TestSSHForwardsNowhereElse(t *testing.T) {
	// It listens on every address, so that a connection would be seen.
	ln, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	defer ln.Close()
	var reached atomic.Bool
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			reached.Store(true)
			c.Close()
		}
	}()
	port := tcpPort(ln)

	c, _ := connect(t)
	for _, addr := range []string{
		"192.0.2.1:" + port, "example.com:" + port, "0.0.0.0:" + port, "[::]:" + port, ":" + port,
		"127.0.0.2:" + port, "localhost.example.com:" + port, "localhost.:" + port, "[::ffff:127.0.0.1]:" + port,
		"127.1:" + port, "127.0.0.1:0", "127.0.0.1:65536",
	} {
		host, portText, err := net.SplitHostPort(addr)
		require.NoError(t, err)
		n, err := strconv.Atoi(portText)
		require.NoError(t, err)
		// Not through Dial, which looks at the address itself.
		_, _, err = c.OpenChannel("direct-tcpip", gossh.Marshal(&destination{Host: host, Port: uint32(n)}))
		var refused *gossh.OpenChannelError
		if assert.True(t, errors.As(err, &refused), "%s: %v", addr, err) {
			assert.Equal(t, gossh.Prohibited, refused.Reason, addr)
		}
	}
	assert.False(t, reached.Load())

	_, _, err = c.OpenChannel("direct-tcpip", []byte("junk"))
	assert.Error(t, err)

	// Nothing listening is another answer.
	gone := listen(t)
	gone.Close()
	_, err = c.Dial("tcp", gone.Addr().String())
	var refused *gossh.OpenChannelError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, gossh.ConnectionFailed, refused.Reason)
}

func TestSSHForwardsEndWithTheConnection(t *testing.T) {
	for name, end := range map[string]func(c *gossh.Client, conn net.Conn, stop func()){
		"client drops":   func(c *gossh.Client, _ net.Conn, _ func()) { c.Close() },
		"forward closes": func(_ *gossh.Client, conn net.Conn, _ func()) { conn.Close() },
		"server stops":   func(_ *gossh.Client, _ net.Conn, stop func()) { stop() },
		"after half of it": func(c *gossh.Client, conn net.Conn, _ func()) {
			_ = conn.(interface{ CloseWrite() error }).CloseWrite()
			time.Sleep(50 * time.Millisecond)
			c.Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, stop := connect(t)
			ln := listen(t)
			accepted, speak, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
			// It never closes by itself, and says nothing, which would give the
			// end away, until the forward should be gone.
			backend(t, ln, func(b *net.TCPConn) {
				close(accepted)
				_, _ = io.Copy(io.Discard, b)
				<-speak
				for {
					if _, err := b.Write([]byte("x")); err != nil {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				close(ended)
			})
			conn, err := c.Dial("tcp", ln.Addr().String())
			require.NoError(t, err)
			waitFor(t, accepted, "no connection")
			end(c, conn, stop)
			assert.Eventually(t, func() bool { return !goroutinesIn("mesh.forwardLocal") && !goroutinesIn("mesh.tunnel") },
				wait, 20*time.Millisecond, "the forward was not released")
			close(speak)
			waitFor(t, ended, "the backend's connection stayed open")
		})
	}
}

// The end of the channel can overtake what a slow backend has still to read.
func TestSSHForwardDeliversWhatWasSentBeforeTheClose(t *testing.T) {
	c, _ := connect(t)
	ln := listen(t)
	// More than the system would hold for it.
	sent := randomBytes(t, 16<<20)
	var got []byte
	done := backend(t, ln, func(b *net.TCPConn) {
		part := make([]byte, 64<<10)
		for {
			n, err := b.Read(part)
			got = append(got, part[:n]...)
			if err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	})
	conn, err := c.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	_, err = conn.Write(sent)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	waitFor(t, done, "the backend did not finish")
	assert.True(t, bytes.Equal(sent, got), "%d of %d bytes arrived", len(got), len(sent))
}

func TestSSHForwardTellsOfALostBackend(t *testing.T) {
	c, _ := connect(t)
	ln := listen(t)
	backend(t, ln, func(b *net.TCPConn) {
		_, _ = b.Read(make([]byte, 1))
		_ = b.SetLinger(0) // closing is a reset
	})
	conn, err := c.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	_, err = conn.Write([]byte("x"))
	require.NoError(t, err)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_, _ = io.Copy(io.Discard, conn)
	}()
	waitFor(t, ended, "the client was not told")
}

func TestSSHRefusedLoginGetsNeitherForwardsNorFiles(t *testing.T) {
	addr, stop := startSSH(t, signer(t), func(string) bool { return false })
	ln := listen(t)
	var reached atomic.Bool
	backend(t, ln, func(*net.TCPConn) { reached.Store(true) })
	// There is no connection to ask for either on.
	_, err := gossh.Dial("tcp", addr, &gossh.ClientConfig{
		User: "root", HostKeyCallback: gossh.InsecureIgnoreHostKey(), Timeout: wait,
	})
	assert.Error(t, err)
	stop()
	assert.False(t, reached.Load())
}

// A login that is taken off the list keeps the connection it has, but opens
// nothing more over it.
func TestSSHAsksTheAccessRuleForEachForwardAndFileSession(t *testing.T) {
	var refused atomic.Bool
	key := signer(t)
	addr, _ := startSSH(t, key, func(remote string) bool { return remote != "" && !refused.Load() })
	c := client(t, addr, key.PublicKey())
	ln := listen(t)
	var reached atomic.Int32
	go func() {
		for {
			b, err := ln.Accept()
			if err != nil {
				return
			}
			reached.Add(1)
			b.Close()
		}
	}()
	conn, err := c.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	conn.Close()
	files(t, c)
	require.Eventually(t, func() bool { return reached.Load() == 1 }, wait, 10*time.Millisecond)

	refused.Store(true)
	_, err = c.Dial("tcp", ln.Addr().String())
	var no *gossh.OpenChannelError
	require.ErrorAs(t, err, &no)
	assert.Equal(t, gossh.Prohibited, no.Reason)
	_, err = sftp.NewClient(c)
	assert.Error(t, err)
	assert.EqualValues(t, 1, reached.Load())
}
