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
	"golang.org/x/sys/unix"

	"satchel/internal/network"
)

const (
	socksAddr = "127.0.0.1:1055"
	shellPath = "/bin/bash"
	// hangupGrace is how long a shell has to leave after a hangup.
	hangupGrace = 2 * time.Second
	// drainGrace is how long a terminal's last output may take after its shell
	// has exited.
	drainGrace = time.Second
)

// peerKey is where a connection's context has the address of its other end.
type peerKey struct{}

// SSH serves the node's port 22 to the peers that allow accepts. The tailnet has
// already authenticated them, so there is no password or key login. It offers
// what editors need: shells and commands, file transfer over sftp, and
// connections to ports on localhost. It refuses to forward to anywhere else, or
// back to the client, or the client's agent or display.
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

	// Asked at each connection, and again before a forward or file transfer
	// begins: an editor can hold a connection for days.
	allowed := func(sctx ssh.Context) bool {
		remote, ok := sctx.Value(peerKey{}).(string)
		return ok && allow(remote)
	}
	var running group
	server := &ssh.Server{
		HostSigners: []ssh.Signer{hostKey},
		// Returning nil closes the connection before the handshake.
		ConnCallback: func(sctx ssh.Context, conn net.Conn) net.Conn {
			remote, ok := network.RemoteAddr(conn)
			if !ok || !allow(remote) {
				return nil
			}
			// A connection can lose its address later.
			sctx.SetValue(peerKey{}, remote)
			return conn
		},
		// Remote forwarding needs request handlers, and there are none.
		ChannelHandlers: map[string]ssh.ChannelHandler{
			"session": func(_ *ssh.Server, conn *gossh.ServerConn, newChan gossh.NewChannel, sctx ssh.Context) {
				channel := &sessionChannel{NewChannel: newChan, closed: make(chan struct{})}
				// during has use serve a session until its channel, its
				// connection or the service ends.
				during := func(use func(gone context.Context, s ssh.Session, raw gossh.Channel)) func(ssh.Session) {
					return func(s ssh.Session) {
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
						use(gone, s, channel.raw)
					}
				}
				// A server for this channel alone, to hand its handlers the
				// channel.
				ssh.DefaultSessionHandler(&ssh.Server{
					Handler: during(runShell),
					SessionRequestCallback: func(_ ssh.Session, kind string) bool {
						return kind != "subsystem" || allowed(sctx)
					},
					SubsystemHandlers: map[string]ssh.SubsystemHandler{"sftp": during(serveFiles)},
				}, conn, channel, sctx)
			},
			"direct-tcpip": func(_ *ssh.Server, _ *gossh.ServerConn, newChan gossh.NewChannel, sctx ssh.Context) {
				if !running.enter() {
					_ = newChan.Reject(gossh.ConnectionFailed, "the service is ending")
					return
				}
				defer running.leave()
				if !allowed(sctx) {
					_ = newChan.Reject(gossh.Prohibited, "not allowed")
					return
				}
				forwardLocal(sctx, newChan)
			},
		},
	}
	err = serve(ctx, ln, func(_ context.Context, conn net.Conn) { server.HandleConn(conn) })
	// Nothing it started outlives the service.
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
			// Set by disableTailscaleLogs, for this process only.
			name == "TS_NO_LOGS_NO_SUPPORT",
			strings.HasPrefix(name, "SATCHEL_"), strings.EqualFold(name, "ALL_PROXY"):
		default:
			env = append(env, entry)
		}
	}
	return append(env, "ALL_PROXY=socks5h://"+socksAddr)
}

// keepShell wraps a command so that bash stays its parent. Given as it is, bash
// replaces itself with the last program, and a lost connection would then kill
// that program, nohup job or not, as the shell that stayed. eval reads any
// command text, and the subshell after it passes the status on; unlike exit, it
// does not run the logout file.
func keepShell(command string) string {
	quoted := "'" + strings.ReplaceAll(command, "'", `'\''`) + "'"
	return "eval -- " + quoted + "\n(exit $?)"
}

// startFolder is where a session starts: the home folder, or, if there is none,
// "", the agent's own.
func startFolder() string {
	home := os.Getenv("HOME")
	if info, err := os.Stat(home); err != nil || !info.IsDir() {
		return ""
	}
	return home
}

// runShell runs the session's command, or a login shell, and sends its exit
// status. gone ends when the session does, which hangs up on the shell. Output
// goes to raw, because the session's own Write rewrites newlines on a terminal.
func runShell(gone context.Context, s ssh.Session, raw gossh.Channel) {
	args := []string{"-l"}
	if command := s.RawCommand(); command != "" {
		args = []string{"-lc", keepShell(command)}
	}
	cmd := exec.Command(shellPath, args...)
	cmd.Env = shellEnv(os.Environ())
	cmd.Dir = startFolder()

	start := startPiped
	if _, _, ok := s.Pty(); ok {
		start = startTerminal
	}
	out, err := start(cmd, s, raw)
	if err != nil {
		// The client may already be gone; the status says enough.
		_, _ = fmt.Fprintf(s.Stderr(), "satchel: cannot start a shell: %v\n", err)
		_ = s.Exit(255)
		return
	}
	defer out.close()

	// The shell is not reaped until the end. Until then its ID, which is also
	// its group's, cannot be given to another process, so signals are safe.
	pid := cmd.Process.Pid
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		awaitExit(pid)
	}()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		<-exited
		out.drain()
	}()

	select {
	case <-finished:
		// The exit status is read from cmd.ProcessState.
		_ = cmd.Wait()
		// Both fail only if the client has left.
		_ = raw.CloseWrite()
		_ = s.Exit(exitCode(cmd.ProcessState))
	case <-gone.Done():
		hangUp(pid, out, exited)
		<-finished
		_ = cmd.Wait()
	}
}

// awaitExit returns when the process has exited, leaving it to be reaped.
func awaitExit(pid int) {
	var info unix.Siginfo
	for {
		// Any other error means there is nothing to wait for; Wait reports it.
		if err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil); err != unix.EINTR {
			return
		}
	}
}

// hasExited reports whether the process has exited, leaving it to be reaped.
func hasExited(pid int) bool {
	var info unix.Siginfo
	err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG, nil)
	// Without a process that has exited, info stays empty.
	return err != nil || info.Signo != 0
}

// hangUp deals with a lost connection, to the same effect as under sshd. A
// running shell's group gets SIGHUP; an interactive shell passes it on to its
// jobs, which have groups of their own. What ignores it, such as tmux or a
// nohup job, lives on, and only the shell itself is killed if it stays. Once
// the shell has ended nothing is signalled: what it left behind lives on. The
// streams are closed either way, which hangs up a terminal.
func hangUp(pid int, out *shellOutput, exited <-chan struct{}) {
	defer out.close()
	// Asked here, as exited can be a moment late.
	if hasExited(pid) {
		return
	}
	_ = syscall.Kill(-pid, syscall.SIGHUP)
	// The terminal stays open until the shell has gone: a bash that finds it
	// hung up can leave without passing the signal to its background jobs.
	select {
	case <-exited:
	case <-time.After(hangupGrace):
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// shellOutput is the sending side of a running shell.
type shellOutput struct {
	sent  <-chan struct{} // closed once everything has been passed on
	grace time.Duration   // how long that may take after the shell; 0 is no limit
	close func()          // stops passing output on; safe to call twice
}

// drain waits for the output of an exited shell.
func (o *shellOutput) drain() {
	if o.grace > 0 {
		select {
		case <-o.sent:
		case <-time.After(o.grace):
			o.close()
		}
	}
	<-o.sent
}

// startTerminal starts cmd on a new terminal. Closing its output closes the
// terminal.
func startTerminal(cmd *exec.Cmd, s ssh.Session, raw gossh.Channel) (*shellOutput, error) {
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
		return nil, fmt.Errorf("open terminal: %w", err)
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
	// A background job may hold the terminal for good, hence the grace.
	return &shellOutput{sent: sent, grace: drainGrace, close: func() { once.Do(func() { ptmx.Close() }) }}, nil
}

// startPiped starts cmd with separate pipes for its streams. All is sent once no
// process holds them; closing the output stops reading them.
func startPiped(cmd *exec.Cmd, s ssh.Session, raw gossh.Channel) (*shellOutput, error) {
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
			return nil, fmt.Errorf("open pipe: %w", err)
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
		return nil, err
	}
	go func() {
		// Ends at the client's end of input, or when the command stops reading.
		_, _ = io.Copy(stdin, s)
		_ = stdin.Close()
	}()
	var copies sync.WaitGroup
	copies.Go(func() { _, _ = io.Copy(raw, readers[0]) })
	copies.Go(func() { _, _ = io.Copy(s.Stderr(), readers[1]) })
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		copies.Wait()
	}()
	var once sync.Once
	return &shellOutput{sent: sent, close: func() { once.Do(func() { closeAll(readers) }) }}, nil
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
