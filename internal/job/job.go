// Package job runs the user's training script and stops it at a checkpoint, so
// that a session can be moved and the same command started again elsewhere.
package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// defaultDir is inside the captured tree, so the job moves with the session.
	defaultDir         = "/work/.satchel"
	defaultWorkDir     = "/work"
	defaultStopTimeout = 10 * time.Minute

	// defaultGrace is how long Stop waits before it signals an orphan that may
	// still be saving: one left by a main process that exited on its own terms,
	// or one orphaned later.
	defaultGrace = 30 * time.Second
	// pollInterval is how often leftover processes are looked for.
	pollInterval = 50 * time.Millisecond
	// rescanDelay separates the two empty scans it takes to call a group gone:
	// one pass over /proc can miss a process forked while it runs.
	rescanDelay = 5 * time.Millisecond

	specName = "job.json"
	logName  = "job.log"
)

var (
	// ErrRunning means a job is already running.
	ErrRunning = errors.New("a job is already running")
	// ErrNoJob means there is no saved job to resume.
	ErrNoJob = errors.New("no saved job")
	// ErrStopTimeout means the job was asked to stop and is still running.
	ErrStopTimeout = errors.New("job did not stop in time")
	// ErrNotSaved means the job was started and is running, but it could not be
	// saved for Resume.
	ErrNotSaved = errors.New("job is running but not saved")
)

// Spec says how to run a job. Zero values mean the defaults. It is saved in the
// user's session, so it deliberately has no place for environment variables.
type Spec struct {
	Command     []string
	Dir         string
	StopTimeout time.Duration
}

// specJSON is the saved form of a Spec, with a timeout a person can read.
type specJSON struct {
	Command     []string `json:"command"`
	Dir         string   `json:"dir"`
	StopTimeout string   `json:"stop_timeout"`
}

// MarshalJSON writes the timeout as a duration such as "10m0s".
func (s Spec) MarshalJSON() ([]byte, error) {
	return json.Marshal(specJSON{s.Command, s.Dir, s.StopTimeout.String()})
}

// UnmarshalJSON reads what MarshalJSON writes.
func (s *Spec) UnmarshalJSON(data []byte) error {
	var j specJSON
	if err := json.Unmarshal(data, &j); err != nil {
		return err
	}
	var timeout time.Duration
	if j.StopTimeout != "" {
		var err error
		if timeout, err = time.ParseDuration(j.StopTimeout); err != nil {
			return fmt.Errorf("stop_timeout: %w", err)
		}
	}
	*s = Spec{Command: j.Command, Dir: j.Dir, StopTimeout: timeout}
	return nil
}

func (s Spec) withDefaults() (Spec, error) {
	if len(s.Command) == 0 {
		return s, errors.New("empty command")
	}
	if s.StopTimeout < 0 {
		return s, fmt.Errorf("negative stop timeout %v", s.StopTimeout)
	}
	if s.Dir == "" {
		s.Dir = defaultWorkDir
	}
	if s.StopTimeout == 0 {
		s.StopTimeout = defaultStopTimeout
	}
	return s, nil
}

// Status describes the job this Manager started last. The job is "running" as
// long as any process in its group is alive; ExitCode and Signaled are those of
// its main process, once that has ended.
type Status struct {
	State    string // "none", "running" or "exited"
	ExitCode int    // -1 if a signal ended the main process
	Signaled bool
}

// Manager runs one job at a time. It is safe for concurrent use.
type Manager struct {
	dir   string
	grace time.Duration
	sync  func(*os.File) error           // replaced by tests to stand in for a slow disk
	scan  func(pgrp int) ([]proc, error) // replaced by tests

	// startMu serialises Starts, which do disk I/O. mu is never held across
	// that, so Status does not wait for the disk and a Stop can give up.
	startMu sync.Mutex

	mu       sync.Mutex
	starting chan struct{} // non-nil during a Start; closed when it is over
	cur      *run          // nil until a job has started
	runs     int
}

// run is one start of a job.
type run struct {
	cmd         *exec.Cmd
	stopTimeout time.Duration

	ended   chan struct{} // closed once the main process has been reaped
	exit    Status        // the main process's end; set before ended is closed
	endedAt time.Time     // set before ended is closed
	left    bool          // it left processes behind; set before ended is closed
	done    chan struct{} // closed once no process in the group is left

	// Guarded by Manager.mu. Stop calls that overlap share one attempt, so a
	// script is not signalled again while it is saving.
	orphans map[procID]orphan // as the latest scan found them
	waiters int
	attempt *attempt
}

// procID tells a process from a later one that reuses its PID.
type procID struct {
	pid   int
	start uint64
}

// orphan is a live process in the job's group whose parent is not one.
type orphan struct {
	proc
	since    time.Time
	fromMain bool // left behind by the main process itself
	spared   bool // reads a pipe that the group still writes to
}

// attempt is one round of asking a job to stop.
type attempt struct {
	deadline time.Time
	atOnce   bool            // the main process had ended before this round began
	sent     map[procID]bool // guarded by Manager.mu
}

func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (r *run) status() Status {
	if closed(r.done) {
		return Status{State: "exited", ExitCode: r.exit.ExitCode, Signaled: r.exit.Signaled}
	}
	if closed(r.ended) {
		return Status{State: "running", ExitCode: r.exit.ExitCode, Signaled: r.exit.Signaled}
	}
	return Status{State: "running"}
}

// The job is its own process group, so the group's ID is the main PID.
func (r *run) group() int { return r.cmd.Process.Pid }

// New returns a Manager that keeps job.json and job.log in dir, or in
// /work/.satchel if dir is empty.
func New(dir string) *Manager {
	if dir == "" {
		dir = defaultDir
	}
	return &Manager{dir: dir, grace: defaultGrace, sync: (*os.File).Sync, scan: scanProc}
}

// Runs counts the jobs this Manager has started, which tells a job that has
// ended from one that never began.
func (m *Manager) Runs() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.runs
}

// Status reports on the job without waiting for it.
func (m *Manager) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.statusLocked()
}

func (m *Manager) statusLocked() Status {
	if m.cur == nil {
		return Status{State: "none"}
	}
	return m.cur.status()
}

// Start runs s and saves it for Resume. ErrNotSaved means the job is running
// all the same; after any other error nothing was started and the saved job is
// unchanged.
func (m *Manager) Start(s Spec) error {
	s, err := s.withDefaults()
	if err != nil {
		return fmt.Errorf("start job: %w", err)
	}

	m.startMu.Lock()
	defer m.startMu.Unlock()
	m.mu.Lock()
	if m.statusLocked().State == "running" {
		m.mu.Unlock()
		return ErrRunning
	}
	starting := make(chan struct{})
	m.starting = starting
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.starting = nil
		m.mu.Unlock()
		close(starting)
	}()

	// exec blames a missing folder on the command, so check it first.
	if info, err := os.Stat(s.Dir); err != nil {
		return fmt.Errorf("start job: working folder: %w", err)
	} else if !info.IsDir() {
		return fmt.Errorf("start job: working folder %s is not a folder", s.Dir)
	}
	if err := os.MkdirAll(m.dir, 0o700); err != nil {
		return fmt.Errorf("start job: create job folder: %w", err)
	}

	// Written before the start, so that a full disk fails the Start rather
	// than leaving a job running that cannot be resumed.
	tmp, err := m.writeTemp(s)
	if err != nil {
		return fmt.Errorf("start job: %w", err)
	}
	r, logFile, err := m.launch(s)
	if err != nil {
		return fmt.Errorf("start job: %w", errors.Join(err, os.Remove(tmp)))
	}
	m.mu.Lock()
	m.cur = r
	m.runs++
	m.mu.Unlock()
	go m.monitor(r, logFile)

	if err := os.Rename(tmp, filepath.Join(m.dir, specName)); err != nil {
		// The job stays tracked, so the caller can still Stop it.
		return fmt.Errorf("%w: %w", ErrNotSaved, errors.Join(err, os.Remove(tmp)))
	}
	return nil
}

// writeTemp writes s beside job.json and returns the new file's name.
func (m *Manager) writeTemp(s Spec) (string, error) {
	data, err := json.Marshal(s)
	if err != nil {
		return "", fmt.Errorf("encode job: %w", err)
	}
	f, err := os.CreateTemp(m.dir, specName+".tmp-*")
	if err != nil {
		return "", fmt.Errorf("save job: %w", err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = m.sync(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", fmt.Errorf("save job: %w", errors.Join(err, os.Remove(f.Name())))
	}
	return f.Name(), nil
}

// launch starts the process, with its output going to the returned log file.
func (m *Manager) launch(s Spec) (*run, *os.File, error) {
	// The child gets the file itself, not a pipe, so a worker that outlives the
	// main process cannot block the wait.
	f, err := os.OpenFile(filepath.Join(m.dir, logName), os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("open job log: %w", err)
	}

	cmd := exec.Command(s.Command[0], s.Command[1:]...)
	cmd.Dir = s.Dir
	// Environ sets PWD to match Dir, so take it before replacing Env.
	cmd.Env = append(slices.DeleteFunc(cmd.Environ(), isAgentSecret), "PYTHONUNBUFFERED=1")
	cmd.Stdout, cmd.Stderr = f, f
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	// Logged before the start, so it cannot land in the middle of the output.
	if err := logLine(f, "job starting"); err != nil {
		return nil, nil, errors.Join(err, f.Close())
	}
	if err := cmd.Start(); err != nil {
		// Appended rather than truncating the line above away: a worker left
		// over from the last run may still be writing to the log.
		return nil, nil, errors.Join(err, logLine(f, "job did not start: "+err.Error()), f.Close())
	}
	return &run{
		cmd:         cmd,
		stopTimeout: s.StopTimeout,
		ended:       make(chan struct{}),
		done:        make(chan struct{}),
	}, f, nil
}

func isAgentSecret(entry string) bool {
	name, _, _ := strings.Cut(entry, "=")
	switch name {
	case "TS_AUTHKEY", "TS_AUTH_KEY", "TS_CLIENT_SECRET", "TS_NO_LOGS_NO_SUPPORT":
		return true
	}
	return strings.HasPrefix(name, "SATCHEL_")
}

// monitor reaps the main process, follows what is left of its group until that
// has gone, and then closes the log.
func (m *Manager) monitor(r *run, logFile *os.File) {
	err := r.cmd.Wait()
	r.endedAt = time.Now()
	r.exit = Status{ExitCode: -1}
	end := fmt.Sprintf("job lost: %v", err)
	if ps := r.cmd.ProcessState; ps != nil {
		r.exit.ExitCode = ps.ExitCode()
		ws, ok := ps.Sys().(syscall.WaitStatus)
		r.exit.Signaled = ok && ws.Signaled()
		end = "job ended: " + ps.String()
	}

	// What cannot be checked is taken to be alive: calling a job stopped while
	// it still writes would lose its last checkpoint.
	warned := false
	look := func(fromMain bool) (left bool) {
		found, err := m.members(r.group())
		if err != nil {
			if !warned {
				warned = true
				log.Printf("job: %v", err)
			}
			return true
		}
		m.track(r, found, fromMain)
		return len(found) > 0
	}
	// The job ends whether or not the log can be written, and nobody may be
	// waiting to be told, so failures go to the agent's own log.
	note := func(event string) {
		if err := logLine(logFile, event); err != nil {
			log.Printf("job: %v", err)
		}
	}

	r.left = look(true)
	if r.left {
		end += "; other processes are still running"
	}
	note(end)
	close(r.ended)
	if r.left {
		for {
			time.Sleep(pollInterval)
			if !look(false) {
				break
			}
		}
		note("job: the last process is gone")
	}
	if err := logFile.Close(); err != nil {
		log.Printf("job: close job log: %v", err)
	}
	close(r.done)
}

// members lists the live processes of a group, and finds it empty only when two
// scans in a row do.
func (m *Manager) members(pgrp int) ([]proc, error) {
	found, err := m.scan(pgrp)
	if err != nil || len(found) > 0 {
		return found, err
	}
	time.Sleep(rescanDelay)
	return m.scan(pgrp)
}

// track records which of the group's processes are orphans, and since when.
func (m *Manager) track(r *run, found []proc, fromMain bool) {
	live := make(map[int]bool, len(found))
	for _, p := range found {
		live[p.pid] = true
	}
	since := time.Now()
	if fromMain {
		since = r.endedAt
	}
	// Like the scan itself, looking through file descriptors is kept outside
	// the lock.
	spared := make(map[int]bool)
	for _, p := range found {
		if !live[p.ppid] {
			spared[p.pid] = fedByGroup(p, found)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	orphans := make(map[procID]orphan)
	for _, p := range found {
		if live[p.ppid] {
			continue
		}
		id := procID{p.pid, p.start}
		o, known := r.orphans[id]
		switch {
		case !known:
			o = orphan{proc: p, since: since, fromMain: fromMain}
		case o.spared && !spared[p.pid]:
			// Its writer has gone, so it is probably about to finish: it gets
			// the grace period from now.
			o.since, o.fromMain = since, false
		}
		o.spared = spared[p.pid]
		orphans[id] = o
	}
	r.orphans = orphans
}

// logLine marks an event in the job's log, on a line of its own, so a reader
// can see where one run ended and the next began.
func logLine(f *os.File, event string) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("write job log: %w", err)
	}
	line := fmt.Sprintf("satchel: %s %s\n", time.Now().UTC().Format(time.RFC3339), event)
	if info.Size() > 0 {
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, info.Size()-1); err != nil {
			return fmt.Errorf("read job log: %w", err)
		}
		if last[0] != '\n' {
			line = "\n" + line
		}
	}
	if _, err := f.WriteString(line); err != nil {
		return fmt.Errorf("write job log: %w", err)
	}
	return nil
}

// Stop sends SIGTERM to the job's main process and waits for its whole group to
// exit. Children are not signalled along with it: stopping data-loader workers
// would break the checkpoint save, and so would signalling the group.
//
// Once the main process has ended, each orphan, a process in the group whose
// parent is not in it, gets SIGTERM of its own. Those the main process left get
// it at once if a signal ended it or it had ended before this call, otherwise
// after a grace period for background saves. Those orphaned later get the grace
// period from then. An orphan reading a pipe that the group still writes to is
// left alone, since its death would fail the writer's next write; once the
// writer is gone it gets the grace period.
//
// Nothing is ever killed; after ErrStopTimeout or a cancelled context the job is
// still running and Stop can be called again. wasRunning is false, with a nil
// error, if there was nothing to stop.
func (m *Manager) Stop(ctx context.Context) (wasRunning bool, st Status, err error) {
	m.mu.Lock()
	// A job that is being started has to be stopped, not missed.
	for m.starting != nil {
		starting := m.starting
		m.mu.Unlock()
		select {
		case <-starting:
		case <-ctx.Done():
			st = m.Status()
			return st.State == "running", st, ctx.Err()
		}
		m.mu.Lock()
	}
	r := m.cur
	if r == nil || closed(r.done) {
		defer m.mu.Unlock()
		return false, m.statusLocked(), nil
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return true, r.status(), err
	}
	if r.waiters == 0 || !time.Now().Before(r.attempt.deadline) {
		a, err := r.ask()
		if err != nil {
			m.mu.Unlock()
			return true, r.status(), fmt.Errorf("stop job: %w", err)
		}
		r.attempt = a
	}
	r.waiters++
	a := r.attempt
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		r.waiters--
		m.mu.Unlock()
	}()
	err = m.await(ctx, r, a)
	// An exit that arrived along with the timeout or cancel still counts.
	if closed(r.done) {
		err = nil
		// The job may have finished by itself just before the call.
		wasRunning = !a.atOnce || r.left
	} else {
		wasRunning = true
	}
	return wasRunning, r.status(), err
}

// ask begins an attempt by signalling the main process, if it is still there.
// Manager.mu must be held.
func (r *run) ask() (*attempt, error) {
	a := &attempt{deadline: time.Now().Add(r.stopTimeout), sent: make(map[procID]bool)}
	if !closed(r.ended) {
		err := r.cmd.Process.Signal(syscall.SIGTERM)
		if err == nil {
			return a, nil
		}
		if !errors.Is(err, os.ErrProcessDone) {
			return nil, err
		}
	}
	a.atOnce = true
	return a, nil
}

// await waits for the group to exit, signalling orphans as they fall due. It
// does so only while a Stop is waiting, so that a cancelled one signals nothing.
func (m *Manager) await(ctx context.Context, r *run, a *attempt) error {
	deadline := time.NewTimer(time.Until(a.deadline))
	defer deadline.Stop()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-r.done:
			return nil
		case <-deadline.C:
			return ErrStopTimeout
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			// A tick can be chosen over a deadline or cancel that is also due.
			if ctx.Err() != nil || !time.Now().Before(a.deadline) {
				continue
			}
			if err := m.signalDue(r, a); err != nil {
				return fmt.Errorf("stop job: %w", err)
			}
		}
	}
}

// signalDue sends SIGTERM to each orphan that has reached its time and has not
// had it in this attempt.
func (m *Manager) signalDue(r *run, a *attempt) error {
	if !closed(r.ended) {
		return nil
	}
	var due []proc
	m.mu.Lock()
	for id, o := range r.orphans {
		at := o.since.Add(m.grace)
		if o.fromMain && (a.atOnce || r.exit.Signaled) {
			at = o.since
		}
		if !o.spared && !a.sent[id] && !time.Now().Before(at) {
			a.sent[id] = true
			due = append(due, o.proc)
		}
	}
	m.mu.Unlock()

	var errs []error
	for _, p := range due {
		errs = append(errs, signalProc(p))
	}
	return errors.Join(errs...)
}

// Resume starts the saved job again.
func (m *Manager) Resume() error {
	path := filepath.Join(m.dir, specName)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrNoJob
	}
	if err != nil {
		return fmt.Errorf("resume job: %w", err)
	}
	var s Spec
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("resume job: read %s: %w", path, err)
	}
	return m.Start(s)
}
