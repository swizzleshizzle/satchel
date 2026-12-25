package job

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every script gives up on its own, so a test binary that dies before cleanup
// leaves nothing running for long. A trap only runs between foreground
// commands, so the scripts wait in short sleeps.
const (
	idle = `i=0; while [ $i -lt 600 ]; do sleep 0.05; i=$((i+1)); done`

	saveOnTerm = `trap 'sleep 0.3; echo done > saved; exit 0' TERM
echo > ready
` + idle

	ignoreTerm = `trap '' TERM
echo > ready
` + idle
)

func sh(dir, script string) Spec {
	return Spec{Command: []string{"sh", "-c", script}, Dir: dir, StopTimeout: 5 * time.Second}
}

// cleanup kills the current job's whole group. Only tests may SIGKILL.
func cleanup(t *testing.T, m *Manager) {
	t.Helper()
	m.mu.Lock()
	r := m.cur
	m.mu.Unlock()
	require.NotNil(t, r)
	t.Cleanup(func() {
		_ = syscall.Kill(-r.cmd.Process.Pid, syscall.SIGKILL) // already gone is fine
		select {
		case <-r.done:
		case <-time.After(5 * time.Second):
			t.Error("job survived SIGKILL")
		}
	})
}

func start(t *testing.T, m *Manager, s Spec) {
	t.Helper()
	require.NoError(t, m.Start(s))
	cleanup(t, m)
}

func waitFile(t *testing.T, path string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	}, 5*time.Second, 5*time.Millisecond, "waiting for %s", filepath.Base(path))
}

func waitExited(t *testing.T, m *Manager) {
	t.Helper()
	require.Eventually(t, func() bool { return m.Status().State == "exited" },
		5*time.Second, 5*time.Millisecond)
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(b)
}

type stopResult struct {
	wasRunning bool
	st         Status
	err        error
}

func stopAsync(m *Manager, ctx context.Context) <-chan stopResult {
	c := make(chan stopResult, 1)
	go func() {
		var r stopResult
		r.wasRunning, r.st, r.err = m.Stop(ctx)
		c <- r
	}()
	return c
}

func TestStopWaitsForSave(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	start(t, m, sh(work, saveOnTerm))
	waitFile(t, filepath.Join(work, "ready"))
	assert.Equal(t, Status{State: "running"}, m.Status())

	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, wasRunning)
	assert.Equal(t, Status{State: "exited"}, st)
	assert.Equal(t, st, m.Status())
	assert.FileExists(t, filepath.Join(work, "saved"))
}

func TestStopTimeoutLeavesJobRunning(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	s := sh(work, ignoreTerm)
	s.StopTimeout = 200 * time.Millisecond
	start(t, m, s)
	waitFile(t, filepath.Join(work, "ready"))

	wasRunning, st, err := m.Stop(context.Background())
	require.ErrorIs(t, err, ErrStopTimeout)
	assert.True(t, wasRunning)
	assert.Equal(t, "running", st.State)
	assert.Equal(t, "running", m.Status().State)
	assert.NoError(t, m.cur.cmd.Process.Signal(syscall.Signal(0)))
}

// The script exits only on its second SIGTERM, so the second Stop succeeds
// only if it really signals again.
const exitOnSecondTerm = `n=0; trap 'n=$((n+1)); echo x >> terms; [ $n -ge 2 ] && exit 7' TERM
echo > ready
` + idle

func TestStopAgainAfterTimeoutSignalsAgain(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	s := sh(work, exitOnSecondTerm)
	s.StopTimeout = 500 * time.Millisecond
	start(t, m, s)
	waitFile(t, filepath.Join(work, "ready"))

	_, _, err := m.Stop(context.Background())
	require.ErrorIs(t, err, ErrStopTimeout)

	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, wasRunning)
	assert.Equal(t, Status{State: "exited", ExitCode: 7}, st)
}

func TestStopCancelled(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	start(t, m, sh(work, exitOnSecondTerm))
	waitFile(t, filepath.Join(work, "ready"))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	wasRunning, _, err := m.Stop(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, wasRunning)
	assert.NoFileExists(t, filepath.Join(work, "terms"), "an already cancelled Stop must not signal")

	// Cancelled while waiting: the job stays, and a later Stop signals again.
	ctx, cancel = context.WithCancel(context.Background())
	first := stopAsync(m, ctx)
	waitFile(t, filepath.Join(work, "terms"))
	cancel()
	require.ErrorIs(t, (<-first).err, context.Canceled)
	assert.Equal(t, "running", m.Status().State)

	_, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 7, st.ExitCode)
}

func TestConcurrentStopStatusAndStart(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	// Saves only once the test creates "go", which holds both Stops open.
	start(t, m, sh(work, `trap 'echo x >> terms; i=0; while [ ! -e go ] && [ $i -lt 200 ]; do sleep 0.02; i=$((i+1)); done; exit 3' TERM
echo > ready
`+idle))
	waitFile(t, filepath.Join(work, "ready"))

	first := stopAsync(m, context.Background())
	waitFile(t, filepath.Join(work, "terms"))
	second := stopAsync(m, context.Background())
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.cur.waiters == 2
	}, 5*time.Second, 5*time.Millisecond)

	assert.Equal(t, "running", m.Status().State)
	assert.ErrorIs(t, m.Start(sh(work, "true")), ErrRunning)
	require.NoError(t, os.WriteFile(filepath.Join(work, "go"), nil, 0o600))

	want := stopResult{wasRunning: true, st: Status{State: "exited", ExitCode: 3}}
	assert.Equal(t, want, <-first)
	assert.Equal(t, want, <-second)
	assert.Equal(t, "x\n", read(t, filepath.Join(work, "terms")), "one SIGTERM for both")
}

func TestStopReportsUnhandledTerm(t *testing.T) {
	m := New(t.TempDir())
	start(t, m, Spec{Command: []string{"sleep", "60"}, Dir: t.TempDir(), StopTimeout: 5 * time.Second})

	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, wasRunning)
	assert.True(t, st.Signaled)
	assert.Equal(t, -1, st.ExitCode)
	assert.Contains(t, read(t, filepath.Join(m.dir, "job.log")), "signal: terminated")
}

func TestStopFinishedJob(t *testing.T) {
	m := New(t.TempDir())
	start(t, m, sh(t.TempDir(), "exit 4"))
	waitExited(t, m)

	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.False(t, wasRunning)
	assert.Equal(t, Status{State: "exited", ExitCode: 4}, st)
}

func TestNoJob(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "satchel")
	m := New(dir)
	assert.Equal(t, Status{State: "none"}, m.Status())
	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.False(t, wasRunning)
	assert.Equal(t, Status{State: "none"}, st)
	assert.ErrorIs(t, m.Resume(), ErrNoJob)
	assert.NoDirExists(t, dir)
}

func TestResumeFromSavedSpec(t *testing.T) {
	work, dir := t.TempDir(), filepath.Join(t.TempDir(), "satchel")
	m := New(dir)
	// No trailing newline: the end line must still start on its own line.
	start(t, m, sh(work, `echo x >> runs; printf 'run %s' "$(wc -l < runs)"; echo ' oops' >&2; printf tail`))
	waitExited(t, m)

	next := New(dir)
	assert.Equal(t, Status{State: "none"}, next.Status())
	require.NoError(t, next.Resume())
	cleanup(t, next)
	waitExited(t, next)

	assert.Equal(t, "x\nx\n", read(t, filepath.Join(work, "runs")))
	log := read(t, filepath.Join(dir, "job.log"))
	assert.Contains(t, log, "run 1 oops\ntail\n")
	assert.Contains(t, log, "run 2 oops\ntail\n")
	assert.Equal(t, 2, strings.Count(log, "job started"))
	assert.Equal(t, 2, strings.Count(log, "job ended: exit status 0"))
}

func TestSavedSpec(t *testing.T) {
	dir := t.TempDir()
	m := New(dir)
	work := t.TempDir()
	start(t, m, Spec{Command: []string{"true"}, Dir: work})
	waitExited(t, m)

	var saved map[string]any
	require.NoError(t, json.Unmarshal([]byte(read(t, filepath.Join(dir, "job.json"))), &saved))
	assert.Equal(t, map[string]any{
		"command": []any{"true"}, "dir": work, "stop_timeout": "10m0s",
	}, saved)

	var s Spec
	require.NoError(t, json.Unmarshal([]byte(read(t, filepath.Join(dir, "job.json"))), &s))
	assert.Equal(t, Spec{Command: []string{"true"}, Dir: work, StopTimeout: 10 * time.Minute}, s)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 2, "only job.json and job.log")
}

func TestDefaults(t *testing.T) {
	assert.Equal(t, "/work/.satchel", New("").dir)
	s, err := Spec{Command: []string{"true"}}.withDefaults()
	require.NoError(t, err)
	assert.Equal(t, "/work", s.Dir)
	assert.Equal(t, 10*time.Minute, s.StopTimeout)
}

func TestInvalidSpec(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "satchel")
	m := New(dir)
	assert.Error(t, m.Start(Spec{Dir: t.TempDir()}))
	assert.Error(t, m.Start(Spec{Command: []string{"true"}, Dir: t.TempDir(), StopTimeout: -time.Second}))
	assert.NoDirExists(t, dir)
}

func TestResumeCorruptJob(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "job.json"), []byte("{"), 0o600))
	err := New(dir).Resume()
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrNoJob))
}

func TestStartWhileRunning(t *testing.T) {
	m := New(t.TempDir())
	work := t.TempDir()
	start(t, m, sh(work, idle))

	assert.ErrorIs(t, m.Start(sh(work, "true")), ErrRunning)
	assert.ErrorIs(t, m.Resume(), ErrRunning)
}

func TestStopSignalsMainProcessOnly(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	// The child stands in for a DataLoader worker. It ticks until told to quit,
	// so the test can see it lived past the Stop.
	start(t, m, sh(work, `sh -c 'trap "echo > child-term" TERM
echo > child-ready
i=0; while [ ! -e quit ] && [ $i -lt 600 ]; do echo >> ticks; sleep 0.02; i=$((i+1)); done' &
trap 'exit 0' TERM
i=0; while [ ! -e child-ready ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done
echo > ready
`+idle))
	waitFile(t, filepath.Join(work, "ready"))

	_, _, err := m.Stop(context.Background())
	require.NoError(t, err)
	before := len(read(t, filepath.Join(work, "ticks")))
	require.Eventually(t, func() bool { return len(read(t, filepath.Join(work, "ticks"))) > before+2 },
		5*time.Second, 10*time.Millisecond, "the child is gone")
	assert.NoFileExists(t, filepath.Join(work, "child-term"))
	require.NoError(t, os.WriteFile(filepath.Join(work, "quit"), nil, 0o600))
}

func TestJobDoesNotSeeAgentSecrets(t *testing.T) {
	const secret = "s3cret-value"
	t.Setenv("TS_AUTHKEY", secret)
	t.Setenv("SATCHEL_PASSPHRASE", secret)
	t.Setenv("SATCHEL_", secret)
	t.Setenv("JOB_ORDINARY", "kept-value")
	t.Setenv("PYTHONUNBUFFERED", "0")

	work, dir := t.TempDir(), t.TempDir()
	m := New(dir)
	start(t, m, Spec{Command: []string{"env"}, Dir: work})
	waitExited(t, m)

	log := read(t, filepath.Join(dir, "job.log"))
	lines := strings.Split(log, "\n")
	assert.Contains(t, lines, "JOB_ORDINARY=kept-value")
	assert.Contains(t, lines, "PYTHONUNBUFFERED=1")
	assert.Contains(t, lines, "PWD="+work)
	assert.NotContains(t, log, secret)
	saved := read(t, filepath.Join(dir, "job.json"))
	assert.NotContains(t, saved, secret)
	assert.NotContains(t, saved, "kept-value")
}

func TestRunsInOwnProcessGroup(t *testing.T) {
	m := New(t.TempDir())
	start(t, m, sh(t.TempDir(), idle))
	pid := m.cur.cmd.Process.Pid
	pgid, err := syscall.Getpgid(pid)
	require.NoError(t, err)
	assert.Equal(t, strconv.Itoa(pid), strconv.Itoa(pgid))
}

func TestFailedStartKeepsSavedJob(t *testing.T) {
	dir, work := t.TempDir(), t.TempDir()
	m := New(dir)
	start(t, m, sh(work, "exit 2"))
	waitExited(t, m)
	saved := read(t, filepath.Join(dir, "job.json"))

	missing := filepath.Join(work, "missing")
	err := m.Start(sh(missing, "true"))
	require.ErrorIs(t, err, os.ErrNotExist)
	assert.Contains(t, err.Error(), missing)
	require.Error(t, m.Start(Spec{Command: []string{"no-such-command-here"}, Dir: work}))
	require.Error(t, m.Start(Spec{Command: []string{"./no-such-script"}, Dir: work}))

	assert.Equal(t, saved, read(t, filepath.Join(dir, "job.json")))
	assert.Equal(t, Status{State: "exited", ExitCode: 2}, m.Status())
	assert.Equal(t, 2, strings.Count(read(t, filepath.Join(dir, "job.log")), "job did not start"))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 2, "no temporary file left behind")
}

func TestUnsavedJobIsStillTracked(t *testing.T) {
	dir := t.TempDir()
	// A folder where job.json belongs makes the final rename fail.
	require.NoError(t, os.Mkdir(filepath.Join(dir, "job.json"), 0o700))
	m := New(dir)
	err := m.Start(sh(t.TempDir(), idle))
	require.ErrorContains(t, err, "started but not saved")
	cleanup(t, m)
	assert.Equal(t, "running", m.Status().State)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 2, "no temporary file left behind")
}
