package mesh

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gossh "golang.org/x/crypto/ssh"
)

func signer(t *testing.T) gossh.Signer {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	s, err := gossh.NewSignerFromKey(key)
	require.NoError(t, err)
	return s
}

// startSSH serves SSH on a plain listener. HOME is emptied so that the login
// shell does not run the dotfiles of whoever runs the tests.
func startSSH(t *testing.T, key gossh.Signer, allow func(string) bool) (addr string, stop func()) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	ln := listen(t)
	stop = run(t, func(ctx context.Context) error { return SSH(ctx, plainNode(ln), key, allow) })
	return ln.Addr().String(), stop
}

func allowAll(string) bool { return true }

func connect(t *testing.T) (*gossh.Client, func()) {
	t.Helper()
	key := signer(t)
	addr, stop := startSSH(t, key, allowAll)
	return client(t, addr, key.PublicKey()), stop
}

func client(t *testing.T, addr string, host gossh.PublicKey) *gossh.Client {
	t.Helper()
	// No Auth: the server must ask for none.
	c, err := gossh.Dial("tcp", addr, &gossh.ClientConfig{
		User: "root", HostKeyCallback: gossh.FixedHostKey(host), Timeout: wait,
	})
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

func session(t *testing.T, c *gossh.Client) *gossh.Session {
	t.Helper()
	s, err := c.NewSession()
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })
	return s
}

func exitStatus(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		return 0
	}
	var exit *gossh.ExitError
	require.ErrorAs(t, err, &exit)
	return exit.ExitStatus()
}

func TestSSHRefusesDisallowedBeforeHandshake(t *testing.T) {
	var mu sync.Mutex
	var seen string
	addr, stop := startSSH(t, signer(t), func(remote string) bool {
		mu.Lock()
		defer mu.Unlock()
		seen = remote
		return false
	})
	c := dialTCP(t, addr)
	// Not even the version banner: the connection closes before SSH starts.
	data, _ := io.ReadAll(c)
	assert.Empty(t, data)
	stop()
	assert.Equal(t, c.LocalAddr().String(), seen)
}

func TestSSHOffersPassedHostKey(t *testing.T) {
	key := signer(t)
	addr, _ := startSSH(t, key, allowAll)
	client(t, addr, key.PublicKey())
	_, err := gossh.Dial("tcp", addr, &gossh.ClientConfig{
		User: "root", HostKeyCallback: gossh.FixedHostKey(signer(t).PublicKey()), Timeout: wait,
	})
	assert.ErrorContains(t, err, "host key mismatch")
}

func TestSSHNeedsHostKeyAndAccessRule(t *testing.T) {
	assert.Error(t, SSH(t.Context(), &Node{}, nil, allowAll))
	assert.Error(t, SSH(t.Context(), &Node{}, signer(t), nil))
}

func TestSSHRunsCommand(t *testing.T) {
	c, _ := connect(t)
	s := session(t, c)
	var out, errOut bytes.Buffer
	s.Stdout, s.Stderr = &out, &errOut
	s.Stdin = strings.NewReader("from stdin\n")
	err := s.Run(`cat; echo "two  spaces" >&2; exit 7`)
	assert.Equal(t, 7, exitStatus(t, err))
	assert.Equal(t, "from stdin\n", out.String())
	assert.Equal(t, "two  spaces\n", errOut.String())
}

func TestSSHCommandDoesNotWaitForOpenStdin(t *testing.T) {
	c, _ := connect(t)
	s := session(t, c)
	_, err := s.StdinPipe() // never closed
	require.NoError(t, err)
	out, err := s.Output("echo done")
	require.NoError(t, err)
	assert.Equal(t, "done\n", string(out))
}

func TestSSHReportsSignalAsStatus(t *testing.T) {
	c, _ := connect(t)
	assert.Equal(t, 128+15, exitStatus(t, session(t, c).Run("kill -TERM $$")))
}

func TestSSHShellWithoutPTYReadsStdin(t *testing.T) {
	c, _ := connect(t)
	s := session(t, c)
	var out bytes.Buffer
	s.Stdout = &out
	s.Stdin = strings.NewReader("echo $((6*7))\nexit 3\n")
	require.NoError(t, s.Shell())
	assert.Equal(t, 3, exitStatus(t, s.Wait()))
	assert.Equal(t, "42\n", out.String())
}

func TestSSHEnvironment(t *testing.T) {
	t.Setenv("TS_AUTHKEY", "tskey-secret")
	t.Setenv("TS_CLIENT_SECRET", "tskey-client-secret")
	t.Setenv("SATCHEL_TOKEN", "secret")
	t.Setenv("TS_NO_LOGS_NO_SUPPORT", "true")
	t.Setenv("ALL_PROXY", "http://old.example.com")
	t.Setenv("KEPT_VARIABLE", "kept")
	c, _ := connect(t)
	s := session(t, c)
	// What the client sends must not override the proxy or add secrets.
	require.NoError(t, s.Setenv("SATCHEL_FROM_CLIENT", "1"))
	out, err := s.Output("env")
	require.NoError(t, err)
	env := strings.Split(string(out), "\n")
	assert.Contains(t, env, "ALL_PROXY=socks5h://127.0.0.1:1055")
	assert.Contains(t, env, "KEPT_VARIABLE=kept")
	assert.NotContains(t, string(out), "TS_AUTHKEY")
	assert.NotContains(t, string(out), "TS_CLIENT_SECRET")
	assert.NotContains(t, string(out), "SATCHEL_")
	assert.NotContains(t, string(out), "TS_NO_LOGS_NO_SUPPORT")
}

// output collects a session's output while a test waits for parts of it.
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

func (o *output) waitFor(t *testing.T, want string) {
	t.Helper()
	require.Eventually(t, func() bool { return strings.Contains(o.String(), want) }, wait, 10*time.Millisecond,
		"no %q in output", want)
}

func TestSSHShellWithPTY(t *testing.T) {
	c, _ := connect(t)
	s := session(t, c)
	var out output
	s.Stdout = &out
	in, err := s.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, s.RequestPty("xterm-test", 24, 80, nil))
	require.NoError(t, s.Shell())
	type_ := func(line string) {
		_, err := io.WriteString(in, line+"\n")
		require.NoError(t, err)
	}
	type_(`echo "term=$TERM size=$(stty size)"`)
	out.waitFor(t, "term=xterm-test size=24 80")
	require.NoError(t, s.WindowChange(40, 120))
	// The resize arrives on its own; ask until the terminal has it.
	require.Eventually(t, func() bool {
		type_(`echo "now=$(stty size)"`)
		return strings.Contains(out.String(), "now=40 120")
	}, wait, 100*time.Millisecond)
	type_("exit 5")
	assert.Equal(t, 5, exitStatus(t, s.Wait()))
}

func TestSSHPTYOutputIsNotRewritten(t *testing.T) {
	c, _ := connect(t)
	s := session(t, c)
	require.NoError(t, s.RequestPty("xterm", 24, 80, nil))
	// Full-screen programs turn off newline translation and use a bare LF.
	out, err := s.Output(`stty -onlcr; printf 'a\nb'`)
	require.NoError(t, err)
	assert.Equal(t, "a\nb", string(out))
}

func TestSSHRefusesExtras(t *testing.T) {
	c, _ := connect(t)

	s := session(t, c)
	assert.Error(t, s.RequestSubsystem("netconf"))

	agent, err := session(t, c).SendRequest("auth-agent-req@openssh.com", true, nil)
	require.NoError(t, err)
	assert.False(t, agent, "agent forwarding")

	x11, err := session(t, c).SendRequest("x11-req", true, nil)
	require.NoError(t, err)
	assert.False(t, x11, "X11 forwarding")

	_, err = c.Listen("tcp", "127.0.0.1:0")
	assert.Error(t, err, "remote forwarding")
	_, err = c.ListenUnix(t.TempDir() + "/s")
	assert.Error(t, err, "remote forwarding of a socket")
	_, err = c.Dial("unix", "/run/satchel.sock")
	assert.Error(t, err, "local forwarding to a socket")
}

// alive reports whether pid is running; a zombie has ended.
func alive(pid int) bool {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	_, state, _ := strings.Cut(string(stat), ") ")
	return !strings.HasPrefix(state, "Z")
}

// startSleeper runs command, which must print "pid=N" for a long-lived process.
func startSleeper(t *testing.T, s *gossh.Session, command string) int {
	t.Helper()
	var out output
	s.Stdout = &out
	require.NoError(t, s.Start(command))
	var pid int
	require.Eventually(t, func() bool {
		_, rest, found := strings.Cut(out.String(), "pid=")
		line, _, whole := strings.Cut(rest, "\n")
		pid, _ = strconv.Atoi(strings.TrimSpace(line))
		return found && whole && pid > 0
	}, wait, 10*time.Millisecond)
	require.True(t, alive(pid))
	return pid
}

func TestSSHProcessesEndWithTheConnection(t *testing.T) {
	const plain = `sleep 300 & echo pid=$!; wait`
	for name, tc := range map[string]struct {
		command string
		pty     bool
		end     func(c *gossh.Client, s *gossh.Session, stop func())
	}{
		"client drops":   {command: plain, end: func(c *gossh.Client, _ *gossh.Session, _ func()) { c.Close() }},
		"session closes": {command: plain, end: func(_ *gossh.Client, s *gossh.Session, _ func()) { s.Close() }},
		"server stops":   {command: plain, end: func(_ *gossh.Client, _ *gossh.Session, stop func()) { stop() }},
		"terminal drops": {command: plain, pty: true, end: func(c *gossh.Client, _ *gossh.Session, _ func()) { c.Close() }},
	} {
		t.Run(name, func(t *testing.T) {
			c, stop := connect(t)
			s := session(t, c)
			if tc.pty {
				require.NoError(t, s.RequestPty("xterm", 24, 80, nil))
			}
			pid := startSleeper(t, s, tc.command)
			tc.end(c, s, stop)
			assertEnds(t, pid)
		})
	}
}

func assertEnds(t *testing.T, pid int) {
	t.Helper()
	assert.Eventually(t, func() bool { return !alive(pid) }, 2*wait, 20*time.Millisecond, "process %d lives on", pid)
}

// assertStays checks that pid lives on, long enough for a signal already sent
// to have taken effect.
func assertStays(t *testing.T, pid int) {
	t.Helper()
	assert.Never(t, func() bool { return !alive(pid) }, 300*time.Millisecond, 20*time.Millisecond, "process %d ended", pid)
}

// pidsIn waits until out holds "name=N" for each name and returns the numbers.
// The processes are killed when the test ends.
func pidsIn(t *testing.T, out *output, names ...string) map[string]int {
	t.Helper()
	pids := map[string]int{}
	require.Eventually(t, func() bool {
		for _, name := range names {
			// The line end shows that the number is whole. A terminal also
			// echoes the command, which holds no digits there.
			m := regexp.MustCompile(name + `=(\d+)\r?\n`).FindStringSubmatch(out.String())
			if m == nil {
				return false
			}
			pids[name], _ = strconv.Atoi(m[1])
		}
		return true
	}, wait, 10*time.Millisecond, "no %v in output", names)
	for _, pid := range pids {
		t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	}
	return pids
}

// waitForProgram waits until pid runs program, by which time a wrapper such as
// nohup has set it up.
func waitForProgram(t *testing.T, pid int, program string) {
	t.Helper()
	require.Eventually(t, func() bool {
		comm, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/comm")
		return err == nil && strings.TrimSpace(string(comm)) == program
	}, wait, 10*time.Millisecond)
}

// shell starts an interactive login shell on a terminal.
func shell(t *testing.T, c *gossh.Client) (s *gossh.Session, out *output, enter func(string)) {
	t.Helper()
	s = session(t, c)
	out = &output{}
	s.Stdout = out
	in, err := s.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, s.RequestPty("xterm", 24, 200, nil))
	require.NoError(t, s.Shell())
	return s, out, func(line string) {
		_, err := io.WriteString(in, line+"\n")
		require.NoError(t, err)
	}
}

func TestSSHLostConnectionHangsUpJobs(t *testing.T) {
	for name, end := range map[string]func(c *gossh.Client, stop func()){
		"client drops": func(c *gossh.Client, _ func()) { c.Close() },
		"server stops": func(_ *gossh.Client, stop func()) { stop() },
	} {
		t.Run(name, func(t *testing.T) {
			c, stop := connect(t)
			_, out, enter := shell(t, c)
			enter(`echo sh=$$; sleep 300 & echo bg=$!; sh -c 'echo fg=$$; exec sleep 300'`)
			pids := pidsIn(t, out, "sh", "bg", "fg")
			waitForProgram(t, pids["bg"], "sleep")
			waitForProgram(t, pids["fg"], "sleep")
			end(c, stop)
			for _, name := range []string{"sh", "bg", "fg"} {
				assertEnds(t, pids[name])
			}
		})
	}
}

func TestSSHLostConnectionLeavesNohupJobs(t *testing.T) {
	c, stop := connect(t)
	_, out, enter := shell(t, c)
	enter(`echo sh=$$; nohup sleep 300 >/dev/null 2>&1 & echo job=$!`)
	pids := pidsIn(t, out, "sh", "job")
	waitForProgram(t, pids["job"], "sleep")
	c.Close()
	stop() // returns once the session is dealt with
	assertEnds(t, pids["sh"])
	assertStays(t, pids["job"])
}

// The same for a command without a terminal, whose jobs share its group.
func TestSSHLostConnectionLeavesNohupJobOfCommand(t *testing.T) {
	c, stop := connect(t)
	s := session(t, c)
	out := &output{}
	s.Stdout = out
	require.NoError(t, s.Start(`echo sh=$$; nohup sleep 300 >/dev/null 2>&1 & echo job=$!; wait`))
	pids := pidsIn(t, out, "sh", "job")
	waitForProgram(t, pids["job"], "sleep")
	c.Close()
	stop()
	assertEnds(t, pids["sh"])
	assertStays(t, pids["job"])
}

// A shell that ignores the hangup is killed. What it started, which ignores it
// too, is left alone.
func TestSSHKillsOnlyTheShellIfItIgnoresHangup(t *testing.T) {
	for name, pty := range map[string]bool{"command": false, "terminal": true} {
		t.Run(name, func(t *testing.T) {
			c, stop := connect(t)
			s := session(t, c)
			out := &output{}
			s.Stdout = out
			if pty {
				require.NoError(t, s.RequestPty("xterm", 24, 80, nil))
			}
			require.NoError(t, s.Start(`trap '' HUP; echo sh=$$; sleep 300 & echo job=$!; wait`))
			pids := pidsIn(t, out, "sh", "job")
			waitForProgram(t, pids["job"], "sleep")
			c.Close()
			stop()
			assertEnds(t, pids["sh"])
			assertStays(t, pids["job"])
		})
	}
}

// As under sshd, leaving a shell does not end its background jobs, and one that
// holds the terminal does not keep the session open.
func TestSSHExitWithJobHoldingTerminal(t *testing.T) {
	c, _ := connect(t)
	s, out, enter := shell(t, c)
	enter(`sleep 300 & echo job=$!`)
	pids := pidsIn(t, out, "job")
	waitForProgram(t, pids["job"], "sleep")
	enter("exit 4")
	done := make(chan error, 1)
	go func() { done <- s.Wait() }()
	select {
	case err := <-done:
		assert.Equal(t, 4, exitStatus(t, err))
	case <-time.After(wait):
		t.Fatal("the session stayed open")
	}
	assertStays(t, pids["job"])
}

// Work the user detaches, such as a training run, outlives the session: a
// command that ends normally signals nothing, and nohup ignores the hangup if
// the connection is lost first.
func TestSSHLeavesDetachedWorkRunning(t *testing.T) {
	c, stop := connect(t)
	out, err := session(t, c).Output(`nohup sleep 30 >/dev/null 2>&1 & echo $!`)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	c.Close()
	stop()
	assertStays(t, pid)
}

func TestSSHRefusesMissingRemoteAddress(t *testing.T) {
	for name, none := range noAddrs {
		t.Run(name, func(t *testing.T) {
			ln := listen(t)
			var asked atomic.Bool
			stop := run(t, func(ctx context.Context) error {
				return SSH(ctx, plainNode(noAddrListener{ln, none}), signer(t), func(string) bool {
					asked.Store(true)
					return true
				})
			})
			data, _ := io.ReadAll(dialTCP(t, ln.Addr().String()))
			assert.Empty(t, data)
			stop()
			assert.False(t, asked.Load(), "allow was called")
		})
	}
}

func TestSSHCancelRefusesNewConnections(t *testing.T) {
	key := signer(t)
	addr, stop := startSSH(t, key, allowAll)
	c := client(t, addr, key.PublicKey())
	idle := dialTCP(t, addr) // still in the handshake
	stop()
	_, err := io.ReadAll(idle)
	var timeout net.Error
	assert.False(t, errors.As(err, &timeout) && timeout.Timeout(), "idle connection left open")
	_, err = c.NewSession()
	assert.Error(t, err)
	_, err = net.DialTimeout("tcp", addr, wait)
	assert.Error(t, err)
}

// findProcess returns the process whose arguments are args, once there is one,
// and kills it when the test ends.
func findProcess(t *testing.T, args ...string) int {
	t.Helper()
	want := strings.Join(args, "\x00") + "\x00"
	var pid int
	require.Eventually(t, func() bool {
		entries, err := os.ReadDir("/proc")
		if err != nil {
			return false
		}
		for _, entry := range entries {
			n, err := strconv.Atoi(entry.Name())
			if err != nil {
				continue
			}
			if line, err := os.ReadFile("/proc/" + entry.Name() + "/cmdline"); err == nil && string(line) == want {
				pid = n
				return true
			}
		}
		return false
	}, wait, 10*time.Millisecond, "no process %v", args)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

// bash would replace itself with a command's last program, which would then be
// the shell that is killed.
func TestSSHNohupAsTheWholeCommandSurvives(t *testing.T) {
	for i, tc := range []struct {
		name, prefix string
		pty          bool
	}{
		{name: "command"},
		{name: "terminal", pty: true},
		{name: "after cd", prefix: "cd / && "},
		{name: "after cd on a terminal", prefix: "cd / && ", pty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, stop := connect(t)
			s := session(t, c)
			if tc.pty {
				require.NoError(t, s.RequestPty("xterm", 24, 80, nil))
			}
			// A duration of its own, to find the process by.
			duration := fmt.Sprintf("300.%d%d", os.Getpid(), i)
			require.NoError(t, s.Start(tc.prefix+"nohup sleep "+duration))
			pid := findProcess(t, "sleep", duration)
			c.Close()
			time.Sleep(hangupGrace + time.Second)
			assert.True(t, alive(pid), "the job was killed")
			stop() // must not wait for the job
		})
	}
}

func TestSSHCommandTextAndStatus(t *testing.T) {
	c, _ := connect(t)
	for name, tc := range map[string]struct {
		command, out string
		status       int
	}{
		"success":           {command: "true"},
		"failure":           {command: "sh -c 'exit 7'", status: 7},
		"exit":              {command: "exit 7", status: 7},
		"program signalled": {command: "sh -c 'kill -TERM $$'", status: 128 + 15},
		"shell signalled":   {command: "kill -TERM $$", status: 128 + 15},
		"several lines":     {command: "echo one\necho two", out: "one\ntwo\n"},
		"trailing comment":  {command: "echo hi # it's a comment", out: "hi\n"},
		"here-document":     {command: "cat <<EOF\nbody\nEOF", out: "body\n"},
		"quotes":            {command: `echo "it's" 'a  b' \\`, out: "it's a  b \\\n"},
		"no arguments":      {command: `echo "$#:${0##*/}"`, out: "0:bash\n"},
		"leading dash":      {command: "-no-such-command 2>/dev/null", status: 127},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := session(t, c).Output(tc.command)
			assert.Equal(t, tc.status, exitStatus(t, err))
			assert.Equal(t, tc.out, string(out))
		})
	}
}

// holds reports whether this process has the file that link names open.
func holds(link string) bool {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if got, err := os.Readlink("/proc/self/fd/" + entry.Name()); err == nil && got == link {
			return true
		}
	}
	return false
}

// As under sshd, nothing is signalled once the shell has ended, also when a job
// still holds the output as the connection goes. The session lets go of it.
func TestSSHShellAlreadyGoneLeavesJob(t *testing.T) {
	for name, end := range map[string]func(c *gossh.Client, s *gossh.Session, stop func()){
		"client drops":   func(c *gossh.Client, _ *gossh.Session, _ func()) { c.Close() },
		"session closes": func(_ *gossh.Client, s *gossh.Session, _ func()) { s.Close() },
		"server stops":   func(_ *gossh.Client, _ *gossh.Session, stop func()) { stop() },
	} {
		t.Run(name, func(t *testing.T) {
			c, stop := connect(t)
			s := session(t, c)
			out := &output{}
			s.Stdout = out
			require.NoError(t, s.Start(`sleep 300 & echo sh=$$; echo job=$!`))
			pids := pidsIn(t, out, "sh", "job")
			assertEnds(t, pids["sh"])
			pipe, err := os.Readlink("/proc/" + strconv.Itoa(pids["job"]) + "/fd/1")
			require.NoError(t, err)
			require.True(t, holds(pipe))
			end(c, s, stop)
			assert.Eventually(t, func() bool { return !holds(pipe) && !goroutinesIn("mesh.runShell") },
				wait, 20*time.Millisecond, "the session was not released")
			assertStays(t, pids["job"])
		})
	}
}

// A busy machine can be late to tell that the shell has ended. What it left
// behind is not signalled then either.
func TestHangUpAsksWhetherTheShellHasEnded(t *testing.T) {
	cmd := exec.Command("sh", "-c", "sleep 300 >/dev/null 2>&1 & echo $!")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	text, err := io.ReadAll(out)
	require.NoError(t, err)
	job, err := strconv.Atoi(strings.TrimSpace(string(text)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Kill(job, syscall.SIGKILL) })
	awaitExit(cmd.Process.Pid)
	t.Cleanup(func() { _ = cmd.Wait() })

	hangUp(cmd.Process.Pid, &shellOutput{close: func() {}}, make(chan struct{}))
	assertStays(t, job)
}

func goroutinesIn(function string) bool {
	stacks := make([]byte, 1<<20)
	return strings.Contains(string(stacks[:runtime.Stack(stacks, true)]), function)
}

func TestSSHLostConnectionLeavesDisownedJobs(t *testing.T) {
	c, stop := connect(t)
	_, out, enter := shell(t, c)
	enter(`sleep 300 & echo job=$!; disown; echo sh=$$`)
	pids := pidsIn(t, out, "job", "sh")
	waitForProgram(t, pids["job"], "sleep")
	c.Close()
	stop()
	assertEnds(t, pids["sh"])
	assertStays(t, pids["job"])
}
