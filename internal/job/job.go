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

// Status describes the job this Manager started last.
type Status struct {
	State    string // "none", "running" or "exited"
	ExitCode int    // -1 if a signal ended the job
	Signaled bool
}

// Manager runs one job at a time. It is safe for concurrent use.
type Manager struct {
	dir string

	mu  sync.Mutex
	cur *run // nil until a job has started
}

// run is one start of a job.
type run struct {
	cmd         *exec.Cmd
	stopTimeout time.Duration
	done        chan struct{} // closed once the job has exited
	exit        Status        // set before done is closed

	// Guarded by Manager.mu. Stop calls that overlap share one SIGTERM and one
	// deadline, so a script is not signalled again while it is saving.
	waiters  int
	deadline time.Time
}

func (r *run) status() Status {
	select {
	case <-r.done:
		return r.exit
	default:
		return Status{State: "running"}
	}
}

// New returns a Manager that keeps job.json and job.log in dir, or in
// /work/.satchel if dir is empty.
func New(dir string) *Manager {
	if dir == "" {
		dir = defaultDir
	}
	return &Manager{dir: dir}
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

// Start runs s and saves it for Resume. If it returns an error other than a
// failure to save, nothing was started and the saved job is unchanged.
func (m *Manager) Start(s Spec) error {
	s, err := s.withDefaults()
	if err != nil {
		return fmt.Errorf("start job: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.statusLocked().State == "running" {
		return ErrRunning
	}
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
	m.cur = r
	go r.wait(logFile)

	if err := os.Rename(tmp, filepath.Join(m.dir, specName)); err != nil {
		// The job stays tracked, so the caller can still Stop it.
		return fmt.Errorf("job started but not saved: %w", errors.Join(err, os.Remove(tmp)))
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
		err = f.Sync()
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
	if err := logLine(f, "job started"); err != nil {
		return nil, nil, errors.Join(err, f.Close())
	}
	if err := cmd.Start(); err != nil {
		// Appended rather than truncating the line above away: a worker left
		// over from the last run may still be writing to the log.
		return nil, nil, errors.Join(err, logLine(f, "job did not start: "+err.Error()), f.Close())
	}
	return &run{cmd: cmd, stopTimeout: s.StopTimeout, done: make(chan struct{})}, f, nil
}

func isAgentSecret(entry string) bool {
	name, _, _ := strings.Cut(entry, "=")
	return name == "TS_AUTHKEY" || strings.HasPrefix(name, "SATCHEL_")
}

// wait reaps the job, records how it ended and closes its log.
func (r *run) wait(logFile *os.File) {
	err := r.cmd.Wait()
	st := Status{State: "exited", ExitCode: -1}
	end := fmt.Sprintf("job lost: %v", err)
	if ps := r.cmd.ProcessState; ps != nil {
		st.ExitCode = ps.ExitCode()
		ws, ok := ps.Sys().(syscall.WaitStatus)
		st.Signaled = ok && ws.Signaled()
		end = "job ended: " + ps.String()
	}
	// The job has ended whether or not this can be written, and nobody may be
	// waiting to be told, so it goes to the agent's own log.
	if err := errors.Join(logLine(logFile, end), logFile.Close()); err != nil {
		log.Printf("job: %v", err)
	}
	r.exit = st
	close(r.done)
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

// Stop sends SIGTERM to the job's main process and waits for it to exit. Its
// children are not signalled: stopping data-loader workers would break the
// checkpoint save. The job is never killed; after ErrStopTimeout or a cancelled
// context it is still running and Stop can be called again.
//
// wasRunning is false, with a nil error, if there was nothing to stop.
func (m *Manager) Stop(ctx context.Context) (wasRunning bool, st Status, err error) {
	m.mu.Lock()
	r := m.cur
	if r == nil || r.status().State != "running" {
		defer m.mu.Unlock()
		return false, m.statusLocked(), nil
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return true, r.status(), err
	}
	if r.waiters == 0 || !time.Now().Before(r.deadline) {
		if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			m.mu.Unlock()
			if errors.Is(err, os.ErrProcessDone) {
				<-r.done // it exited by itself just now
				return false, r.exit, nil
			}
			return true, r.status(), fmt.Errorf("stop job: %w", err)
		}
		r.deadline = time.Now().Add(r.stopTimeout)
	}
	r.waiters++
	timer := time.NewTimer(time.Until(r.deadline))
	m.mu.Unlock()

	defer func() {
		timer.Stop()
		m.mu.Lock()
		r.waiters--
		m.mu.Unlock()
	}()
	select {
	case <-r.done:
	case <-timer.C:
		err = ErrStopTimeout
	case <-ctx.Done():
		err = ctx.Err()
	}
	// An exit that arrived along with the timeout or cancel still counts.
	if st = r.status(); st.State == "exited" {
		err = nil
	}
	return true, st, err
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
