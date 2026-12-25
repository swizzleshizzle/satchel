package runtime

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"

	"satchel/internal/proof"
)

var ctx = context.Background()

const (
	testKey   = "tskey-auth-SECRET"
	testProof = "satchel-proof-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// recorder is a fake docker that keeps what it was asked and gives one answer.
type recorder struct {
	calls []Command
	out   string
	err   error
}

func (r *recorder) exec(_ context.Context, c Command) ([]byte, error) {
	r.calls = append(r.calls, c)
	return []byte(r.out), r.err
}

func spec() ContainerSpec {
	return ContainerSpec{
		Name: "satchel-demo", Hostname: "satchel-demo", Image: "img:1",
		Env:     map[string]string{"TS_AUTHKEY": testKey, "SATCHEL_SESSION": "demo", "SATCHEL_PROOF": testProof},
		BinPath: "/home/u/satchel",
		Mounts:  []Mount{{Source: "/home/u/replica", Target: "/opt/satchel/replica-0"}},
		GPUs:    true, MemoryGB: 8, ShmGB: 2, RunID: "r1",
	}
}

func TestRunArgs(t *testing.T) {
	r := &recorder{}
	require.NoError(t, NewDocker(r.exec).Run(ctx, spec()))
	require.Len(t, r.calls, 1)
	assert.Equal(t, []string{
		"run", "-d", "--init", "--name", "satchel-demo", "--label", "satchel.run=r1", "--gpus", "all",
		"--memory", "8g", "--shm-size", "2g", "--stop-timeout", "660", "--security-opt", "no-new-privileges",
		"-v", "/home/u/satchel:/opt/satchel/satchel:ro",
		"-v", "/home/u/replica:/opt/satchel/replica-0",
		"-e", "SATCHEL_HOSTNAME", "-e", "SATCHEL_PROOF", "-e", "SATCHEL_SESSION", "-e", "TS_AUTHKEY",
		"img:1", "/opt/satchel/satchel", "agent", "serve",
	}, r.calls[0].Args)
	assert.Equal(t, []string{"SATCHEL_HOSTNAME=satchel-demo", "SATCHEL_PROOF=" + testProof, "SATCHEL_SESSION=demo", "TS_AUTHKEY=" + testKey}, r.calls[0].Env)
}

func TestRunErrorsHoldNoSecret(t *testing.T) {
	r := &recorder{err: errors.New("exit status 125: bad value " + testKey + " " + testProof)}
	err := NewDocker(r.exec).Run(ctx, spec())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), testKey)
	assert.NotContains(t, err.Error(), testProof)
	assert.Contains(t, err.Error(), "bad value")
}

func TestProofSecretIsReadButNotShown(t *testing.T) {
	r := &recorder{out: `["TS_AUTHKEY=` + testKey + `","SATCHEL_PROOF=` + testProof + `","PATH=/bin"]` + "\n"}
	d := NewDocker(r.exec)
	got, err := d.ProofSecret(ctx, "satchel-demo")
	require.NoError(t, err)
	assert.Equal(t, testProof, string(got))
	assert.Equal(t, []string{"inspect", "--type", "container", "--format", "{{json .Config.Env}}", "satchel-demo"}, r.calls[0].Args)

	for out, unknown := range map[string]bool{
		`["TS_AUTHKEY=` + testKey + `"]`: true, `null`: true,
		`["SATCHEL_PROOF=` + testProof + `x"]`: false, `["TS_AUTHKEY=` + testKey: false,
	} {
		r.out = out
		_, err := d.ProofSecret(ctx, "satchel-demo")
		require.Error(t, err)
		assert.Equal(t, unknown, errors.Is(err, proof.ErrUnknown), out)
		assert.NotContains(t, err.Error(), testKey)
		assert.NotContains(t, err.Error(), testProof)
	}
	_, err = d.ProofSecret(ctx, "postgres")
	assert.ErrorIs(t, err, ErrNotOurs)
}

func TestRekeyPutsKeyOnStdin(t *testing.T) {
	r := &recorder{}
	require.NoError(t, NewDocker(r.exec).Rekey(ctx, "satchel-demo", testKey))
	assert.Equal(t, []string{"exec", "-i", "satchel-demo", "/opt/satchel/satchel", "agent", "rekey"}, r.calls[0].Args)
	assert.Equal(t, testKey, string(r.calls[0].Stdin))

	r.err = errors.New("exit status 1: rejected " + testKey)
	err := NewDocker(r.exec).Rekey(ctx, "satchel-demo", testKey)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), testKey)
}

func TestPauseUnpauseRemoveStart(t *testing.T) {
	r := &recorder{}
	d := NewDocker(r.exec)
	require.NoError(t, d.Pause(ctx, "satchel-demo"))
	require.NoError(t, d.Unpause(ctx, "satchel-demo"))
	require.NoError(t, d.Remove(ctx, "satchel-demo"))
	require.NoError(t, d.Start(ctx, "satchel-demo"))
	var got []string
	for _, c := range r.calls {
		got = append(got, strings.Join(c.Args, " "))
	}
	assert.Equal(t, []string{"pause satchel-demo", "unpause satchel-demo", "rm -f satchel-demo", "start satchel-demo"}, got)
}

func TestRefusesForeignContainers(t *testing.T) {
	r := &recorder{}
	d := NewDocker(r.exec)
	_, _, readErr := d.ReadFile(ctx, "postgres", "/etc/passwd")
	_, _, _, ownerErr := d.Owner(ctx, "postgres", "/etc/passwd")
	_, stateErr := d.State(ctx, "postgres")
	_, logsErr := d.Logs(ctx, "postgres")
	foreign := spec()
	foreign.Name = "postgres"
	for what, err := range map[string]error{
		"pause": d.Pause(ctx, "postgres"), "unpause": d.Unpause(ctx, "postgres"),
		"remove": d.Remove(ctx, "postgres"), "start": d.Start(ctx, "postgres"),
		"rekey": d.Rekey(ctx, "postgres", testKey), "run": d.Run(ctx, foreign),
		"read": readErr, "owner": ownerErr, "state": stateErr, "logs": logsErr,
	} {
		assert.ErrorIs(t, err, ErrNotOurs, what)
	}
	assert.Empty(t, r.calls)
}

func TestReadFile(t *testing.T) {
	r := &recorder{out: "a\x00b\n"}
	data, found, err := NewDocker(r.exec).ReadFile(ctx, "satchel-demo", "/root/x")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "a\x00b\n", string(data))
	assert.Equal(t, []string{"exec", "satchel-demo", "cat", "/root/x"}, r.calls[0].Args)
}

func TestReadFileMissing(t *testing.T) {
	r := &recorder{err: errors.New("exit status 1: cat: /root/x: No such file or directory")}
	data, found, err := NewDocker(r.exec).ReadFile(ctx, "satchel-demo", "/root/x")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, data)

	// Anything else is not a missing file: a secret would be silently left behind.
	r.err = errors.New("exit status 1: Error response from daemon: container abc is not running")
	_, _, err = NewDocker(r.exec).ReadFile(ctx, "satchel-demo", "/root/x")
	assert.Error(t, err)
}

func TestOwner(t *testing.T) {
	r := &recorder{out: "1000 1001\n"}
	uid, gid, found, err := NewDocker(r.exec).Owner(ctx, "satchel-demo", "/root/x")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, [2]int{1000, 1001}, [2]int{uid, gid})
	assert.Equal(t, []string{"exec", "satchel-demo", "stat", "-L", "-c", "%u %g", "/root/x"}, r.calls[0].Args)

	r.err = errors.New("exit status 1: stat: cannot statx '/root/x': No such file or directory")
	_, _, found, err = NewDocker(r.exec).Owner(ctx, "satchel-demo", "/root/x")
	require.NoError(t, err)
	assert.False(t, found)

	r.err = errors.New("exit status 1: Error response from daemon: container abc is not running")
	_, _, _, err = NewDocker(r.exec).Owner(ctx, "satchel-demo", "/root/x")
	assert.Error(t, err)

	for _, odd := range []string{"", "1000", "a b", "1 2 3"} {
		r := &recorder{out: odd}
		_, _, _, err := NewDocker(r.exec).Owner(ctx, "satchel-demo", "/root/x")
		assert.Error(t, err, odd)
	}
}

func TestState(t *testing.T) {
	r := &recorder{out: "exited|r1|img:2\n"}
	s, err := NewDocker(r.exec).State(ctx, "satchel-demo")
	require.NoError(t, err)
	assert.Equal(t, State{Status: "exited", Image: "img:2", RunID: "r1"}, s)
	assert.Equal(t, []string{"inspect", "--type", "container", "--format", `{{.State.Status}}|{{index .Config.Labels "satchel.run"}}|{{.Config.Image}}`, "satchel-demo"}, r.calls[0].Args)

	for _, msg := range []string{"Error: No such container: satchel-demo", "error: no such object: satchel-demo"} {
		r.err = errors.New("exit status 1: " + msg)
		s, err = NewDocker(r.exec).State(ctx, "satchel-demo")
		require.NoError(t, err)
		assert.Equal(t, State{}, s)
	}

	r.err = errors.New("exit status 1: Cannot connect to the Docker daemon")
	_, err = NewDocker(r.exec).State(ctx, "satchel-demo")
	assert.Error(t, err, "unknown is not absent")
}

func TestCheckMounts(t *testing.T) {
	r := &recorder{out: "mounted\n"}
	require.NoError(t, NewDocker(r.exec).CheckMounts(ctx, "/home/u/satchel", "img:1"))
	args := r.calls[0].Args
	assert.Equal(t, []string{"run", "--rm", "-v", "/home/u/satchel:/opt/satchel/satchel:ro", "img:1"}, args[:5])
	assert.Contains(t, args[len(args)-1], "/opt/satchel/satchel")
}

func TestCheckMountsReportsEmptyMount(t *testing.T) {
	r := &recorder{out: "missing\n"}
	err := NewDocker(r.exec).CheckMounts(ctx, "/home/u/satchel", "img:1")
	assert.ErrorIs(t, err, ErrMountsBroken)
	assert.Contains(t, err.Error(), "docker_bin")

	r = &recorder{err: errors.New("exit status 125: pull access denied")}
	err = NewDocker(r.exec).CheckMounts(ctx, "/home/u/satchel", "img:1")
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrMountsBroken)
}

// What Rekey looks for is what the client in the container really says.
func TestRekeyKnowsTheRealMessage(t *testing.T) {
	assert.Equal(t, agent.DefaultSocket, agentSocket)
	// A socket's path has to be short, which a test's temporary folder is not.
	dir, err := os.MkdirTemp("", "sa")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	// Left by an agent that ran before: nothing listens on it.
	stale := filepath.Join(dir, "stale")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: stale, Net: "unix"})
	require.NoError(t, err)
	ln.SetUnlinkOnClose(false)
	require.NoError(t, ln.Close())

	for _, socket := range []string{filepath.Join(dir, "missing"), stale} {
		real := agent.Rekey(ctx, socket, testKey)
		require.Error(t, real)
		said := strings.ReplaceAll(real.Error(), socket, agentSocket)
		r := &recorder{err: errors.New("exit status 1: satchel: " + said)}
		assert.ErrorIs(t, NewDocker(r.exec).Rekey(ctx, "satchel-demo", testKey), ErrNoSocket, said)
	}
}

// The real exec, against a script that stands in for docker.
func TestExec(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "docker")
	script := "#!/bin/sh\nif [ \"$1\" = fail ]; then echo boom >&2; exit 3; fi\n" +
		"if [ \"$1\" = bothfail ]; then echo why >&2; exit 4; fi\n" +
		"if [ \"$1\" = both ]; then echo out; echo err >&2; exit 0; fi\n" +
		"echo \"$*|$DOCKER_HOST|${DOCKER_CONTEXT-unset}|$TS_AUTHKEY|$(cat)\"\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	t.Setenv("DOCKER_HOST", "tcp://elsewhere")
	t.Setenv("DOCKER_CONTEXT", "elsewhere")
	run := Exec(bin, "unix:///x.sock")

	out, err := run(ctx, Command{Args: []string{"a", "b"}, Env: []string{"TS_AUTHKEY=k"}, Stdin: []byte("in")})
	require.NoError(t, err)
	assert.Equal(t, "a b|unix:///x.sock|unset|k|in\n", string(out))

	out, err = run(ctx, Command{Args: []string{"both"}, Combined: true})
	require.NoError(t, err)
	assert.Equal(t, "out\nerr\n", string(out))

	_, err = run(ctx, Command{Args: []string{"bothfail"}, Combined: true})
	assert.ErrorContains(t, err, "why")

	_, err = run(ctx, Command{Args: []string{"fail"}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exit status 3")
	assert.Contains(t, err.Error(), "boom")

	// Never whatever is first on PATH, nor whatever daemon is the default.
	_, err = Exec("docker", "unix:///x.sock")(ctx, Command{})
	assert.ErrorContains(t, err, "docker_bin")
	_, err = Exec(bin, "")(ctx, Command{})
	assert.ErrorContains(t, err, "docker_host")
}

func TestLogs(t *testing.T) {
	r := &recorder{out: "a\nb\n"}
	logs, err := NewDocker(r.exec).Logs(ctx, "satchel-demo")
	require.NoError(t, err)
	assert.Equal(t, "a\nb\n", logs)
	assert.Equal(t, []string{"logs", "--tail", "20", "satchel-demo"}, r.calls[0].Args)
	assert.True(t, r.calls[0].Combined, "a failed start is on standard error")
}

func TestRekeyTellsThatNobodyListensYet(t *testing.T) {
	for _, why := range []string{"no such file or directory", "connection refused"} {
		r := &recorder{err: errors.New(`exit status 1: satchel: rekey: Post "http://agent/rekey": dial unix /run/satchel.sock: connect: ` + why)}
		assert.ErrorIs(t, NewDocker(r.exec).Rekey(ctx, "satchel-demo", testKey), ErrNoSocket)
	}
	r := &recorder{err: errors.New("exit status 1: satchel: rekey: 500: join failed")}
	assert.NotErrorIs(t, NewDocker(r.exec).Rekey(ctx, "satchel-demo", testKey), ErrNoSocket)
}

func TestErrorsCannotSteerATerminal(t *testing.T) {
	r := &recorder{err: errors.New("exit status 1: \x1b[31mred\r\nnext\x07")}
	_, err := NewDocker(r.exec).Logs(ctx, "satchel-demo")
	require.Error(t, err)
	assert.ErrorContains(t, err, "red")
	assert.NotRegexp(t, "[\x00-\x09\x0b-\x1f\x7f]", err.Error())
}

// The reason a command failed is usually on its last lines, and whoever shows
// the error shortens it line by line.
func TestErrorsKeepTheirLines(t *testing.T) {
	long := strings.Repeat(strings.Repeat("x", 80)+"\n", 6) + "the reason"
	r := &recorder{err: errors.New("exit status 1: " + long)}
	_, err := NewDocker(r.exec).Logs(ctx, "satchel-demo")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "x\nx")
	assert.True(t, strings.HasSuffix(err.Error(), "\nthe reason"), err.Error())
}

func TestBinds(t *testing.T) {
	r := &recorder{out: `["/usr/bin/satchel:/usr/local/bin/satchel:ro","/data/replica:/opt/satchel/replica-0"]` + "\n"}
	mounts, err := NewDocker(r.exec).Binds(ctx, "satchel-demo")
	require.NoError(t, err)
	assert.Equal(t, []Mount{{Source: "/usr/bin/satchel", Target: "/usr/local/bin/satchel"},
		{Source: "/data/replica", Target: "/opt/satchel/replica-0"}}, mounts)
	assert.Equal(t, []string{"inspect", "--type", "container", "--format", "{{json .HostConfig.Binds}}", "satchel-demo"},
		r.calls[0].Args)

	_, err = NewDocker(r.exec).Binds(ctx, "other")
	assert.Error(t, err)
}
