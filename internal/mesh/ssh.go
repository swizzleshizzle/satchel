package mesh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/creack/pty"
	"github.com/gliderlabs/ssh"
	gossh "golang.org/x/crypto/ssh"
)

const (
	socksAddr = "127.0.0.1:1055"
	shellPath = "/bin/bash"
	// hangupGrace is how long processes have to leave after a hangup.
	hangupGrace = 2 * time.Second
	// drainGrace is how long a terminal's last output may take after its shell
	// has exited.
	drainGrace = time.Second
)

// SSH serves shells on the node's port 22 to the peers that allow accepts. The
// tailnet has already authenticated them, so there is no password or key login.
// Only shells and commands are offered: no file transfer or forwarding.
func SSH(ctx context.Context, n *Node, hostKey gossh.Signer, allow func(remoteAddr string) bool) error {
	// Without one the library would make up a key.
	if hostKey == nil {
		return errors.New("ssh: no host key")
	}
	if allow == nil {
		return errors.New("ssh: no access rule")
	}
	ln, err := n.Listen("tcp", ":22")
	if err != nil {
		return fmt.Errorf("ssh: %w", err)
	}

	var running group
	server := &ssh.Server{
		HostSigners: []ssh.Signer{hostKey},
		// Returning nil closes the connection before the handshake.
		ConnCallback: func(_ ssh.Context, conn net.Conn) net.Conn {
			if !allow(conn.RemoteAddr().String()) {
				return nil
			}
			return conn
		},
		// Forwarding needs handlers that are not listed here.
		ChannelHandlers: map[string]ssh.ChannelHandler{
			"session": func(_ *ssh.Server, conn *gossh.ServerConn, newChan gossh.NewChannel, sctx ssh.Context) {
				channel := &sessionChannel{NewChannel: newChan, closed: make(chan struct{})}
				// A server for this channel alone, to hand its handler the
				// channel. It has no subsystems, so those are refused.
				ssh.DefaultSessionHandler(&ssh.Server{Handler: func(s ssh.Session) {
					if !running.enter() {
						return
					}
					defer running.leave()
					gone, cancel := context.WithCancel(s.Context())
					defer cancel()
					defer context.AfterFunc(ctx, cancel)()
					go func() {
						select {
						case <-channel.closed:
							cancel()
						case <-gone.Done():
						}
					}()
					runShell(gone, s, channel.raw)
				}}, conn, channel, sctx)
			},
		},
	}
	err = serve(ctx, ln, func(_ context.Context, conn net.Conn) { server.HandleConn(conn) })
	// No shell outlives the service.
	running.close()
	if err != nil {
		return fmt.Errorf("ssh: %w", err)
	}
	return nil
}

// group is a WaitGroup that stops taking members once it is being waited for.
type group struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	closed bool
}

func (g *group) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.wg.Add(1)
	return true
}

func (g *group) leave() { g.wg.Done() }

func (g *group) close() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	g.wg.Wait()
}

// sessionChannel keeps hold of an accepted channel, refuses agent forwarding,
// which the library would grant, and reports when the channel closes.
type sessionChannel struct {
	gossh.NewChannel
	raw    gossh.Channel // set by Accept
	closed chan struct{} // closed with the channel
}

func (c *sessionChannel) Accept() (gossh.Channel, <-chan *gossh.Request, error) {
	raw, requests, err := c.NewChannel.Accept()
	if err != nil {
		return nil, nil, err
	}
	c.raw = raw
	passed := make(chan *gossh.Request)
	go func() {
		defer close(passed)
		defer close(c.closed)
		for r := range requests {
			if r.Type == "auth-agent-req@openssh.com" {
				// It fails only if the connection is gone.
				_ = r.Reply(false, nil)
				continue
			}
			passed <- r
		}
	}()
	return raw, passed, nil
}

// shellEnv is the agent's environment without its secrets, set up to use the
// SOCKS proxy.
func shellEnv(environ []string) []string {
	var env []string
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		switch {
		case name == "TS_AUTHKEY", name == "TS_AUTH_KEY", name == "TS_CLIENT_SECRET",
			strings.HasPrefix(name, "SATCHEL_"), strings.EqualFold(name, "ALL_PROXY"):
		default:
			env = append(env, entry)
		}
	}
	return append(env, "ALL_PROXY=socks5h://"+socksAddr)
}

// runShell runs the session's command, or a login shell, and sends its exit
// status. gone ends when the session does, taking the processes with it.
// Output goes to raw, because the session's own Write rewrites newlines on a
// terminal.
func runShell(gone context.Context, s ssh.Session, raw gossh.Channel) {
	args := []string{"-l"}
	if command := s.RawCommand(); command != "" {
		args = []string{"-lc", command}
	}
	cmd := exec.Command(shellPath, args...)
	cmd.Env = shellEnv(os.Environ())
	if home := os.Getenv("HOME"); home != "" {
		if info, err := os.Stat(home); err == nil && info.IsDir() {
			cmd.Dir = home
		}
	}

	start := startPiped
	if _, _, ok := s.Pty(); ok {
		start = startTerminal
	}
	wait, closeOutput, err := start(cmd, s, raw)
	if err != nil {
		// The client may already be gone; the status says enough.
		_, _ = fmt.Fprintf(s.Stderr(), "satchel: cannot start a shell: %v\n", err)
		_ = s.Exit(255)
		return
	}
	defer closeOutput()

	exited := make(chan struct{})
	go func() {
		defer close(exited)
		wait()
	}()
	select {
	case <-exited:
		// Both fail only if the client has left.
		_ = raw.CloseWrite()
		_ = s.Exit(exitCode(cmd.ProcessState))
	case <-gone.Done():
		// Each shell leads its own process group.
		endGroup(cmd.Process.Pid, closeOutput)
		<-exited
	}
}

// startTerminal starts cmd on a new terminal. wait returns once the shell has
// exited and its output is sent; hangUp closes the terminal.
func startTerminal(cmd *exec.Cmd, s ssh.Session, raw gossh.Channel) (wait, hangUp func(), err error) {
	terminal, resizes, _ := s.Pty()
	cmd.Env = append(cmd.Env, "TERM="+terminal.Term)
	size := func(w ssh.Window) *pty.Winsize {
		return &pty.Winsize{Rows: uint16(w.Height), Cols: uint16(w.Width)}
	}
	ptmx, err := pty.StartWithSize(cmd, size(terminal.Window))
	if err != nil {
		// The library's sender must never be left waiting.
		go func() {
			for range resizes {
			}
		}()
		return nil, nil, fmt.Errorf("open terminal: %w", err)
	}
	go func() {
		for w := range resizes {
			// Fails once the terminal is closed, when the size no longer matters.
			_ = pty.Setsize(ptmx, size(w))
		}
	}()
	go func() { _, _ = io.Copy(ptmx, s) }()
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		// Ends with an error once no process holds the terminal.
		_, _ = io.Copy(raw, ptmx)
	}()
	var once sync.Once
	hangUp = func() { once.Do(func() { ptmx.Close() }) }
	wait = func() {
		// The exit status is read from cmd.ProcessState.
		_ = cmd.Wait()
		// A background job may hold the terminal for good.
		select {
		case <-sent:
		case <-time.After(drainGrace):
			hangUp()
			<-sent
		}
	}
	return wait, hangUp, nil
}

// startPiped starts cmd with separate pipes for its streams. wait returns once
// the command has exited and no process holds its output; abandon stops reading
// the output.
func startPiped(cmd *exec.Cmd, s ssh.Session, raw gossh.Channel) (wait, abandon func(), err error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	// Our own pipes, so that Wait does not depend on the output and reading can
	// be abandoned if a process escapes the group.
	var readers, writers []*os.File
	closeAll := func(files []*os.File) {
		for _, f := range files {
			f.Close()
		}
	}
	for range 2 {
		r, w, err := os.Pipe()
		if err != nil {
			closeAll(readers)
			closeAll(writers)
			return nil, nil, fmt.Errorf("open pipe: %w", err)
		}
		readers, writers = append(readers, r), append(writers, w)
	}
	cmd.Stdout, cmd.Stderr = writers[0], writers[1]
	// The child has its own copies once it has started.
	defer closeAll(writers)
	stdin, err := cmd.StdinPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		closeAll(readers)
		return nil, nil, err
	}
	go func() {
		// Ends at the client's end of input, or when the command stops reading.
		_, _ = io.Copy(stdin, s)
		_ = stdin.Close()
	}()
	var sent sync.WaitGroup
	sent.Go(func() { _, _ = io.Copy(raw, readers[0]) })
	sent.Go(func() { _, _ = io.Copy(s.Stderr(), readers[1]) })
	var once sync.Once
	abandon = func() { once.Do(func() { closeAll(readers) }) }
	wait = func() {
		// Reaped first, so that an exited shell does not count as a member of
		// its group. The exit status is read from cmd.ProcessState.
		_ = cmd.Wait()
		sent.Wait()
	}
	return wait, abandon, nil
}

// endGroup hangs up the process group of a disconnected session and kills what
// is left of it. Jobs that left the group, such as tmux or a nohup job of an
// interactive shell, keep running, as under sshd.
func endGroup(pid int, hangUp func()) {
	// Signalling fails only once the group is empty.
	_ = syscall.Kill(-pid, syscall.SIGHUP)
	hangUp()
	deadline := time.Now().Add(hangupGrace)
	for syscall.Kill(-pid, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

// exitCode reports a signal the way shells do, as 128 plus its number.
func exitCode(state *os.ProcessState) int {
	if state == nil {
		return 255
	}
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return state.ExitCode()
}
