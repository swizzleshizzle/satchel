package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/restic/chunker"
	gossh "golang.org/x/crypto/ssh"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/envdiff"
	"satchel/internal/job"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// configuration is the settings in use, with what was made from them.
type configuration struct {
	Settings
	store   *store.Store
	hostKey gossh.Signer
}

var (
	errNotConfigured = errors.New("the agent is not configured yet")
	errBusy          = errors.New("another operation is running")
	// errOtherSession refuses settings that are not for what the agent holds.
	errOtherSession = errors.New("the agent belongs to another session")
)

func (s *Server) configured() *configuration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conf
}

func (s *Server) status() Status {
	jobStatus := s.jobs.Status()
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Status{
		State: s.state, Snapshot: s.snapshot, Error: s.lastError, Job: jobStatus, Stop: s.stopped,
		Session: s.session, Hostname: s.hostname,
	}
	// A stop has no result to show until it is over.
	if s.state == stateStopping {
		st.Stop = nil
	}
	return st
}

// configure takes new settings. The session and its keys cannot change.
func (s *Server) configure(set Settings) error {
	if set.Session != s.session {
		return fmt.Errorf("%w: it holds %q, not %q", errOtherSession, s.session, set.Session)
	}
	for _, r := range set.Replicas {
		s.keepOut(r.AccessKey, r.SecretKey)
	}
	// A store over no replicas would report every write as done.
	if len(set.Replicas) == 0 {
		return errors.New("no replicas")
	}
	if set.ChunkerPol == 0 {
		return errors.New("no chunker polynomial")
	}
	if set.ForwardPorts == nil {
		set.ForwardPorts = config.Default().ForwardPorts
	}
	set.ForwardPorts = slices.Compact(slices.Sorted(slices.Values(set.ForwardPorts)))
	for _, port := range set.ForwardPorts {
		if port < 1 || port > 65535 || port == 22 || fmt.Sprint(port) == controlPort {
			return fmt.Errorf("port %d cannot be forwarded", port)
		}
	}
	replicas, err := backend.Open(set.Replicas)
	if err != nil {
		return fmt.Errorf("open replicas: %w", err)
	}
	key, err := hostKey(set.Domain)
	if err != nil {
		return err
	}
	c := &configuration{
		Settings: set,
		store:    store.New(replicas, store.LimitsFor(set.Replicas), chunker.Pol(set.ChunkerPol)),
		hostKey:  key,
	}

	s.mu.Lock()
	if s.conf != nil && s.conf.Domain != set.Domain {
		s.mu.Unlock()
		return fmt.Errorf("%w: its keys differ", errOtherSession)
	}
	s.conf = c
	s.mu.Unlock()

	// Only for a new session: before a restore it would make a folder that the
	// restore may have to replace by a link.
	if set.NewSession {
		s.keepClaudeHistory()
	}
	s.applyAccess()
	return nil
}

// keepClaudeHistory is a convenience, so its failure fails nothing else.
func (s *Server) keepClaudeHistory() {
	if err := EnsureClaudeRetention(s.Root); err != nil {
		log.Print(s.redact(err.Error()))
	}
}

// begin runs fn as the one operation, in the state given until it ends. The
// state has changed when begin returns, so a caller that asks sees it. fn
// returns the state to end in.
func (s *Server) begin(state string, fn func(ctx context.Context, c *configuration) (string, error)) error {
	s.opGate.Lock()
	defer s.opGate.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.conf == nil:
		return errNotConfigured
	case s.busy():
		return errBusy
	// A restore would write under the job's feet. opGate keeps one from
	// starting between this look and the change of state.
	case state == stateRestoring && s.jobs.Status().State == "running":
		return job.ErrRunning
	}
	c := s.conf
	s.state, s.lastError = state, nil
	if state == stateStopping {
		s.stopped = nil
	}
	s.ops.Go(func() {
		end, err := fn(s.ctx, c)
		failure := s.failure(err)
		if failure != nil {
			log.Printf("%s: %s", state, failure.Message)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if state == stateStopping {
			s.stopped.Error = failure
		}
		if end == stateError {
			s.lastError = failure
		}
		s.state = end
	})
	return nil
}

// busy is called with mu held.
func (s *Server) busy() bool {
	return s.state == stateRestoring || s.state == stateSnapshotting || s.state == stateStopping
}

func ended(err error) (string, error) {
	if err != nil {
		return stateError, err
	}
	return stateReady, nil
}

func (s *Server) restore() error {
	return s.begin(stateRestoring, func(ctx context.Context, c *configuration) (string, error) {
		return ended(s.applyLatest(ctx, c))
	})
}

func (s *Server) applyLatest(ctx context.Context, c *configuration) error {
	m, idx, err := snapshot.Latest(ctx, c.store, c.Domain, c.Session)
	if err != nil {
		return err
	}
	// The snapshot holds only what differs from its image.
	if m.BaseImage != c.BaseImage {
		return fmt.Errorf("snapshot %s was made from image %q, not from %q", m.ID, m.BaseImage, c.BaseImage)
	}
	if err := snapshot.Apply(ctx, c.store, c.Domain, s.Root, idx, envdiff.DefaultExcludes()); err != nil {
		return err
	}
	s.setSnapshot(m.ID)
	s.keepClaudeHistory()
	return nil
}

func (s *Server) snapshotNow() error {
	return s.begin(stateSnapshotting, func(ctx context.Context, c *configuration) (string, error) {
		return ended(s.save(ctx, c))
	})
}

func (s *Server) save(ctx context.Context, c *configuration) error {
	s.mu.Lock()
	parent, host := s.snapshot, s.hostname
	s.mu.Unlock()
	idx, err := snapshot.Capture(ctx, c.store, c.Domain, s.Root, s.base, envdiff.DefaultExcludes())
	if err != nil {
		return err
	}
	now := time.Now()
	m := snapshot.Manifest{
		ID: snapshot.NewID(now, parent), Session: c.Session, Parent: parent,
		Host: host, BaseImage: c.BaseImage, Created: now.UTC(),
	}
	if err := snapshot.Save(ctx, c.store, c.Domain, m, idx); err != nil {
		return err
	}
	s.setSnapshot(m.ID)
	return nil
}

func (s *Server) setSnapshot(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot = id
}

func (s *Server) stopJob() error {
	return s.begin(stateStopping, func(ctx context.Context, _ *configuration) (string, error) {
		// The job's own StopTimeout bounds this.
		wasRunning, _, err := s.jobs.Stop(ctx)
		s.mu.Lock()
		s.stopped = &Stopped{WasRunning: wasRunning}
		s.mu.Unlock()
		// The job is still there to be stopped again; nothing is broken.
		if errors.Is(err, job.ErrStopTimeout) {
			return stateReady, err
		}
		return ended(err)
	})
}

// startJob runs start unless an operation is changing or reading the session.
func (s *Server) startJob(start func() error) error {
	s.opGate.Lock()
	defer s.opGate.Unlock()
	s.mu.Lock()
	busy, conf := s.busy(), s.conf
	s.mu.Unlock()
	switch {
	case conf == nil:
		return errNotConfigured
	case busy:
		return errBusy
	}
	return start()
}

// rename gives the node, without restarting it, the name it will keep.
func (s *Server) rename(ctx context.Context, hostname string) error {
	s.mu.Lock()
	v := s.current
	s.mu.Unlock()
	if v == nil {
		return errors.New("there is no node to rename")
	}
	if err := v.node.Rename(ctx, hostname); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hostname = hostname
	return nil
}
