package job

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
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

// cleanup kills whatever job m has when the test ends. It is registered before
// the job starts, so that a failing Start assertion cannot leak a process. Only
// tests may SIGKILL.
func cleanup(t *testing.T, m *Manager) {
	t.Helper()
	t.Cleanup(func() {
		m.mu.Lock()
		r := m.cur
		m.mu.Unlock()
		if r == nil {
			return
		}
		select {
		case <-r.done:
			return
		default:
		}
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
	cleanup(t, m)
	require.NoError(t, m.Start(s))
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
	start(t, m, sh(work, `trap 'echo x >> terms' TERM
echo > ready
i=0; while [ ! -e go ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done
exit 7`))
	waitFile(t, filepath.Join(work, "ready"))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	wasRunning, _, err := m.Stop(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, wasRunning)
	// Long enough for the trap to run, so a TERM sent in error is counted
	// rather than merged with the next one.
	time.Sleep(200 * time.Millisecond)
	assert.NoFileExists(t, filepath.Join(work, "terms"), "an already cancelled Stop must not signal")

	// Cancelled while waiting: the job stays, and a later Stop signals again.
	ctx, cancel = context.WithCancel(context.Background())
	first := stopAsync(m, ctx)
	waitFile(t, filepath.Join(work, "terms"))
	cancel()
	require.ErrorIs(t, (<-first).err, context.Canceled)
	assert.Equal(t, "running", m.Status().State)

	second := stopAsync(m, context.Background())
	require.Eventually(t, func() bool { return read(t, filepath.Join(work, "terms")) == "x\nx\n" },
		5*time.Second, 5*time.Millisecond)
	require.NoError(t, os.WriteFile(filepath.Join(work, "go"), nil, 0o600))
	assert.Equal(t, 7, (<-second).st.ExitCode)
	assert.Equal(t, "x\nx\n", read(t, filepath.Join(work, "terms")))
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
	cleanup(t, next)
	require.NoError(t, next.Resume())
	waitExited(t, next)

	assert.Equal(t, "x\nx\n", read(t, filepath.Join(work, "runs")))
	log := read(t, filepath.Join(dir, "job.log"))
	assert.Contains(t, log, "run 1 oops\ntail\n")
	assert.Contains(t, log, "run 2 oops\ntail\n")
	assert.Equal(t, 2, strings.Count(log, "job starting"))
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

	stopped := stopAsync(m, context.Background())
	// The main process has gone and the child is still at work.
	waitLog(t, m, "still running")
	before := len(read(t, filepath.Join(work, "ticks")))
	require.Eventually(t, func() bool { return len(read(t, filepath.Join(work, "ticks"))) > before+2 },
		5*time.Second, 10*time.Millisecond, "the child is gone")
	assert.NoFileExists(t, filepath.Join(work, "child-term"))
	require.NoError(t, os.WriteFile(filepath.Join(work, "quit"), nil, 0o600))
	require.NoError(t, (<-stopped).err)
}

func TestJobDoesNotSeeAgentSecrets(t *testing.T) {
	const secret = "s3cret-value"
	t.Setenv("TS_AUTHKEY", secret)
	t.Setenv("SATCHEL_PASSPHRASE", secret)
	t.Setenv("SATCHEL_", secret)
	// tsnet reads the first two, and sets the last in this process itself.
	t.Setenv("TS_AUTH_KEY", secret)
	t.Setenv("TS_CLIENT_SECRET", secret)
	t.Setenv("TS_NO_LOGS_NO_SUPPORT", secret)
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
	cleanup(t, m)
	err := m.Start(sh(t.TempDir(), idle))
	require.ErrorIs(t, err, ErrNotSaved)
	assert.Equal(t, "running", m.Status().State)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 2, "no temporary file left behind")
}

func TestStartAgainAfterStop(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	start(t, m, sh(work, saveOnTerm))
	waitFile(t, filepath.Join(work, "ready"))
	_, _, err := m.Stop(context.Background())
	require.NoError(t, err)

	require.NoError(t, os.Remove(filepath.Join(work, "ready")))
	require.NoError(t, m.Start(sh(work, saveOnTerm)))
	waitFile(t, filepath.Join(work, "ready"))
	assert.Equal(t, Status{State: "running"}, m.Status())
	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, wasRunning)
	assert.Equal(t, Status{State: "exited"}, st)
}

// A slow disk during Start must not hold up Status, nor a Stop that gives up.
func TestSlowStartBlocksNeitherStatusNorCancel(t *testing.T) {
	m := New(t.TempDir())
	syncing, release := make(chan struct{}), make(chan struct{})
	m.sync = func(f *os.File) error {
		close(syncing)
		<-release
		return f.Sync()
	}
	cleanup(t, m)
	started := make(chan error, 1)
	work := t.TempDir()
	go func() { started <- m.Start(sh(work, saveOnTerm)) }()
	<-syncing

	status := make(chan Status, 1)
	go func() { status <- m.Status() }()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cancelled := stopAsync(m, ctx)
	select {
	case st := <-status:
		assert.Equal(t, Status{State: "none"}, st)
	case <-time.After(2 * time.Second):
		t.Error("Status waited for the disk")
	}
	select {
	case r := <-cancelled:
		assert.ErrorIs(t, r.err, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		t.Error("a cancelled Stop waited for the disk")
	}

	// A Stop that does wait must stop the job being started, not miss it.
	waiting := stopAsync(m, context.Background())
	select {
	case <-waiting:
		t.Error("Stop returned while the job was still being started")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-started)
	r := <-waiting
	require.NoError(t, r.err)
	assert.True(t, r.wasRunning)
}

// exists reports the file without failing the test.
func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func writeScripts(t *testing.T, dir string, scripts map[string]string) {
	t.Helper()
	for name, script := range scripts {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(script), 0o600))
	}
}

// The second command in each wrapper keeps sh from handing its process over to
// the script it runs.
func wrap(script string) string { return "sh " + script + "\necho after" }

func TestStopReachesTrainerBehindWrapper(t *testing.T) {
	work := t.TempDir()
	// The worker stands in for a DataLoader worker: signalling it would crash
	// a real trainer before it saved.
	writeScripts(t, work, map[string]string{
		"train.sh": `trap 'sleep 0.3; echo done > saved; exit 0' TERM
sh worker.sh &
i=0; while [ ! -e worker-ready ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done
echo > ready
` + idle,
		"worker.sh": `trap 'echo > worker-term' TERM
echo > worker-ready
i=0; while [ ! -e saved ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done`,
	})
	m := New(t.TempDir())
	start(t, m, sh(work, wrap("train.sh")))
	waitFile(t, filepath.Join(work, "ready"))

	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, wasRunning)
	assert.Equal(t, Status{State: "exited", ExitCode: -1, Signaled: true}, st)
	assert.True(t, exists(filepath.Join(work, "saved")), "Stop returned before the save")
	assert.NoFileExists(t, filepath.Join(work, "worker-term"))
}

// sh, then a launcher that does not handle SIGTERM, then the trainer.
func TestLaterOrphanGetsTerm(t *testing.T) {
	work := t.TempDir()
	writeScripts(t, work, map[string]string{
		"launch.sh": wrap("train.sh"),
		"train.sh": `trap 'echo x >> terms; sleep 0.3; echo done > saved; exit 0' TERM
echo > ready
` + idle,
	})
	m := New(t.TempDir())
	m.grace = 400 * time.Millisecond
	start(t, m, sh(work, wrap("launch.sh")))
	waitFile(t, filepath.Join(work, "ready"))

	began := time.Now()
	stopped := stopAsync(m, context.Background())
	// Timed to the signal's arrival: the save that follows would hide an early one.
	waitFile(t, filepath.Join(work, "terms"))
	assert.GreaterOrEqual(t, time.Since(began), m.grace, "the trainer was not given the grace")
	require.NoError(t, (<-stopped).err)
	assert.True(t, exists(filepath.Join(work, "saved")), "Stop returned before the save")
	assert.Equal(t, "x\n", read(t, filepath.Join(work, "terms")), "one SIGTERM per Stop")
}

// leftover ends its main process with status 0 while a child lives on until the
// file "quit" appears or it gets SIGTERM.
const leftover = `sh -c 'trap "echo > child-term; exit 0" TERM
echo > child-ready
i=0; while [ ! -e quit ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done' &
i=0; while [ ! -e child-ready ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done`

func waitLog(t *testing.T, m *Manager, text string) {
	t.Helper()
	require.Eventually(t, func() bool {
		b, err := os.ReadFile(filepath.Join(m.dir, "job.log"))
		return err == nil && strings.Contains(string(b), text)
	}, 5*time.Second, 5*time.Millisecond, "waiting for %q in the log", text)
}

func TestLeftoverKeepsJobRunning(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	start(t, m, sh(work, leftover))
	waitLog(t, m, "job ended: exit status 0; other processes are still running")

	assert.Equal(t, Status{State: "running"}, m.Status())
	assert.ErrorIs(t, m.Start(sh(work, "true")), ErrRunning)
	assert.NotContains(t, read(t, filepath.Join(m.dir, "job.log")), "last process")

	require.NoError(t, os.WriteFile(filepath.Join(work, "quit"), nil, 0o600))
	waitExited(t, m)
	assert.Contains(t, read(t, filepath.Join(m.dir, "job.log")), "the last process is gone")
	require.NoError(t, m.Start(sh(work, "true")), "the job is over once the child is gone")
	waitExited(t, m)
	assert.NoFileExists(t, filepath.Join(work, "child-term"))
}

func TestStopEndsLeftoverAtOnce(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	// The default grace is far longer than StopTimeout: only an immediate
	// SIGTERM can succeed.
	start(t, m, sh(work, leftover+"\nexit 5"))
	waitLog(t, m, "still running")

	wasRunning, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, wasRunning)
	assert.Equal(t, Status{State: "exited", ExitCode: 5}, st)
	assert.FileExists(t, filepath.Join(work, "child-term"))
}

// busyChild traps TERM in the main process, which exits 0 and leaves a child
// working until the file "quit" appears or it gets SIGTERM.
const busyChild = `trap 'echo > main-got-term; exit 0' TERM
sh -c 'trap "echo > child-term; exit 0" TERM
echo > child-ready
i=0; while [ ! -e quit ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done' &
i=0; while [ ! -e child-ready ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done
echo > ready
` + idle

func TestBackgroundSaveGetsGrace(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	start(t, m, sh(work, `trap 'echo > main-got-term; exit 0' TERM
sh -c 'trap "echo > child-term" TERM
echo > child-ready
i=0; while [ ! -e main-got-term ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done
sleep 0.3; echo > saved' &
i=0; while [ ! -e child-ready ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done
echo > ready
`+idle))
	waitFile(t, filepath.Join(work, "ready"))

	_, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.Equal(t, Status{State: "exited"}, st)
	assert.True(t, exists(filepath.Join(work, "saved")), "Stop returned before the save")
	assert.NoFileExists(t, filepath.Join(work, "child-term"))
}

func TestGraceRunsOut(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	m.grace = 300 * time.Millisecond
	start(t, m, sh(work, busyChild))
	waitFile(t, filepath.Join(work, "ready"))

	began := time.Now()
	_, st, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.Equal(t, Status{State: "exited"}, st)
	assert.GreaterOrEqual(t, time.Since(began), m.grace)
	assert.FileExists(t, filepath.Join(work, "child-term"))
}

func TestCancelDuringGraceSignalsNothing(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	m.grace = 200 * time.Millisecond
	start(t, m, sh(work, busyChild))
	waitFile(t, filepath.Join(work, "ready"))

	ctx, cancel := context.WithCancel(context.Background())
	first := stopAsync(m, ctx)
	waitLog(t, m, "still running")
	cancel()
	require.ErrorIs(t, (<-first).err, context.Canceled)
	time.Sleep(2 * m.grace)
	assert.NoFileExists(t, filepath.Join(work, "child-term"))
	assert.Equal(t, "running", m.Status().State)
}

func TestStopTimeoutWithStubbornLeftover(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	s := sh(work, `sh -c 'trap "echo x >> child-terms" TERM
echo > child-ready
i=0; while [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done' &
i=0; while [ ! -e child-ready ] && [ $i -lt 600 ]; do sleep 0.02; i=$((i+1)); done`)
	s.StopTimeout = 300 * time.Millisecond
	start(t, m, s)
	waitLog(t, m, "still running")

	for _, terms := range []string{"x\n", "x\nx\n"} {
		wasRunning, st, err := m.Stop(context.Background())
		require.ErrorIs(t, err, ErrStopTimeout)
		assert.True(t, wasRunning)
		assert.Equal(t, "running", st.State)
		assert.Equal(t, terms, read(t, filepath.Join(work, "child-terms")), "one SIGTERM per Stop")
	}
}

// On a rented host nothing may reap orphans, and a zombie still answers signal 0.
func TestZombieDoesNotKeepJobRunning(t *testing.T) {
	work := t.TempDir()
	m := New(t.TempDir())
	// The holder leaves the group without ever reaping its child, which stays
	// behind in the group as a zombie.
	t.Cleanup(func() {
		if b, err := os.ReadFile(filepath.Join(work, "holder")); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	start(t, m, sh(work, `sh -c 'sleep 0.05 & echo $$ > holder; exec setsid sleep 20' &
sleep 0.3`))
	waitExited(t, m)

	pgid := m.cur.cmd.Process.Pid
	assert.NoError(t, syscall.Kill(-pgid, 0), "no zombie left, so this test proves nothing")
}

func TestParseStat(t *testing.T) {
	p, err := parseStat([]byte("12 (a) Z 9 (b c)) S 7 34 34 0 -1 4 5 0 0 0 1 2 3 4 20 0 1 0 98765 100 2"))
	require.NoError(t, err)
	assert.Equal(t, proc{ppid: 7, pgrp: 34, start: 98765, state: 'S'}, p)
	for _, bad := range []string{"garbage", "1 (x) S 1 2"} {
		_, err = parseStat([]byte(bad))
		assert.Error(t, err, bad)
	}
}

// member is a process that a fake scan reports; its PID is out of range.
func member(pgrp int) []proc {
	return []proc{{pid: 1 << 30, ppid: 1, pgrp: pgrp, state: 'S'}}
}

// fakeScan makes m's scans of /proc return what pass says, numbering them from
// 1. Passes that wait on the returned channel are released when the test ends.
func fakeScan(t *testing.T, m *Manager, pass func(n int32, pgrp int, release <-chan struct{}) []proc) {
	var passes atomic.Int32
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	m.scan = func(pgrp int) ([]proc, error) { return pass(passes.Add(1), pgrp, release), nil }
}

// A process forked during a pass over /proc can be missed by it.
func TestOneEmptyScanIsNotEnough(t *testing.T) {
	m := New(t.TempDir())
	cleanup(t, m)
	fakeScan(t, m, func(n int32, pgrp int, _ <-chan struct{}) []proc {
		if n == 2 {
			return member(pgrp)
		}
		return nil
	})
	require.NoError(t, m.Start(sh(t.TempDir(), "true")))
	waitLog(t, m, "other processes are still running")
	waitExited(t, m)
}

// startLeftover starts a job whose main process exits at once and whose first
// scan finds a process left over. It returns when the second scan has begun.
func startLeftover(t *testing.T, m *Manager, stall int32) {
	t.Helper()
	cleanup(t, m)
	second := make(chan struct{})
	fakeScan(t, m, func(n int32, pgrp int, release <-chan struct{}) []proc {
		if n == 1 {
			return member(pgrp)
		}
		if n == 2 {
			close(second)
		}
		if n <= stall {
			<-release
		}
		return nil
	})
	s := sh(t.TempDir(), "true")
	s.StopTimeout = 200 * time.Millisecond
	require.NoError(t, m.Start(s))
	<-second
}

func TestStopGivesUpWhenScansDisagree(t *testing.T) {
	m := New(t.TempDir())
	// Only the second pass stalls; any later one finds nothing.
	startLeftover(t, m, 2)
	select {
	case r := <-stopAsync(m, context.Background()):
		assert.ErrorIs(t, r.err, ErrStopTimeout)
		assert.True(t, r.wasRunning)
	case <-time.After(2 * time.Second):
		t.Error("Stop outlived its timeout")
	}
}

func TestStatusDoesNotWaitForAScan(t *testing.T) {
	m := New(t.TempDir())
	startLeftover(t, m, 1000)
	stopped := stopAsync(m, context.Background())
	time.Sleep(20 * time.Millisecond) // for Stop to reach whatever it does
	status := make(chan Status, 1)
	go func() { status <- m.Status() }()
	select {
	case st := <-status:
		assert.Equal(t, "running", st.State)
	case <-time.After(2 * time.Second):
		t.Error("Status waited for a scan")
	}
	select {
	case r := <-stopped:
		assert.ErrorIs(t, r.err, ErrStopTimeout)
	case <-time.After(2 * time.Second):
		t.Error("Stop outlived its timeout")
	}
}

// A PID can be reused between a scan and the signal that follows it.
func TestSignalChecksWhoItIs(t *testing.T) {
	cmd := exec.Command("sleep", "20")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() }) // already reaped is fine

	found, err := scanProc(cmd.Process.Pid)
	require.NoError(t, err)
	require.Len(t, found, 1)

	reused, moved := found[0], found[0]
	reused.start++
	moved.pgrp++
	require.NoError(t, signalProc(reused))
	require.NoError(t, signalProc(moved))
	select {
	case <-exited:
		t.Fatal("signalled a process that was not the one scanned")
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, signalProc(found[0]))
	select {
	case err := <-exited:
		assert.ErrorContains(t, err, "signal: terminated")
	case <-time.After(5 * time.Second):
		t.Error("not signalled")
	}
}

// A scan is not atomic, so it can take a worker for an orphan.
func TestSignalSparesAProcessWithItsParent(t *testing.T) {
	cmd := exec.Command("sh", "-c", "sleep 5 & wait")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) // already gone is fine
		_ = cmd.Wait()                                      // reports that kill
	})
	var child []proc
	require.Eventually(t, func() bool {
		found, err := scanProc(cmd.Process.Pid)
		child = slices.DeleteFunc(found, func(p proc) bool { return p.pid == cmd.Process.Pid })
		return err == nil && len(child) == 1
	}, 5*time.Second, 5*time.Millisecond)

	require.NoError(t, signalProc(child[0]))
	time.Sleep(100 * time.Millisecond)
	found, err := scanProc(cmd.Process.Pid)
	require.NoError(t, err)
	assert.Len(t, found, 2, "a process was signalled although its parent is alive")
}

// A reader that died with the trainer still writing to it would fail the
// trainer's next write, before the save.
func TestStopReachesTrainerInPipeline(t *testing.T) {
	work := t.TempDir()
	writeScripts(t, work, map[string]string{"train.sh": `trap 'sleep 0.3; echo saving; echo done > saved; exit 0' TERM
echo > ready
` + idle})
	m := New(t.TempDir())
	// The trainer can be ready before its reader has even started.
	start(t, m, sh(work, "sh train.sh | { echo > reading; exec cat; }"))
	waitFile(t, filepath.Join(work, "ready"))
	waitFile(t, filepath.Join(work, "reading"))

	_, _, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.True(t, exists(filepath.Join(work, "saved")), "Stop returned before the save")
	assert.Contains(t, read(t, filepath.Join(m.dir, "job.log")), "\nsaving\n")
}

// pipeReader never reads its input, so only a SIGTERM ends it.
const pipeReader = `trap 'echo > reader-term; exit 0' TERM
sleep 0.1
echo > ready
` + idle

func TestStopSignalsReaderWhoseWriterIsGone(t *testing.T) {
	work := t.TempDir()
	// cat returns only once no one holds the write end, so "ready" also says the
	// writer has gone.
	writeScripts(t, work, map[string]string{"reader.sh": "cat > /dev/null\n" + pipeReader})
	m := New(t.TempDir())
	start(t, m, sh(work, "true | sh reader.sh"))
	waitFile(t, filepath.Join(work, "ready"))

	_, _, err := m.Stop(context.Background())
	require.NoError(t, err)
	assert.FileExists(t, filepath.Join(work, "reader-term"))
}

func TestSparedReaderGetsGraceOnceItsWriterGoes(t *testing.T) {
	const save = 200 * time.Millisecond
	work := t.TempDir()
	writeScripts(t, work, map[string]string{
		"writer.sh": `trap 'sleep 0.2; exit 0' TERM
echo > writer-ready
` + idle,
		"reader.sh": pipeReader,
	})
	m := New(t.TempDir())
	m.grace = 200 * time.Millisecond
	start(t, m, sh(work, "sh writer.sh | sh reader.sh"))
	waitFile(t, filepath.Join(work, "writer-ready"))
	waitFile(t, filepath.Join(work, "ready"))

	began := time.Now()
	stopped := stopAsync(m, context.Background())
	waitFile(t, filepath.Join(work, "reader-term"))
	assert.GreaterOrEqual(t, time.Since(began), save+m.grace)
	require.NoError(t, (<-stopped).err)
}

// Holding the read end of a pipe, as a sibling reader does, is not writing.
func TestOnlyAWriterSparesAReader(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()
	hold := func(stdin, extra *os.File) proc {
		t.Helper()
		cmd := exec.Command("sleep", "20")
		cmd.Stdin, cmd.ExtraFiles = stdin, []*os.File{extra}
		require.NoError(t, cmd.Start())
		t.Cleanup(func() {
			_ = cmd.Process.Kill() // already gone is fine
			_ = cmd.Wait()         // reports that kill
		})
		return proc{pid: cmd.Process.Pid}
	}
	reader, sibling, writer := hold(r, r), hold(nil, r), hold(nil, w)

	assert.False(t, fedByGroup(reader, []proc{reader, sibling}))
	assert.True(t, fedByGroup(reader, []proc{reader, sibling, writer}))
	assert.False(t, fedByGroup(sibling, []proc{reader, sibling, writer}), "its stdin is no pipe")
}
