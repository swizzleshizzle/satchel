package agent

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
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
	ErrNotConfigured = errors.New("the agent is not configured yet")
	ErrBusy          = errors.New("another operation is running")
	// errOtherSession refuses settings that are not for what the agent holds.
	errOtherSession = errors.New("the agent belongs to another session")
	errClosing      = errors.New("the agent is shutting down")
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
		State: s.state, Snapshot: s.snapshot, Digest: s.digest, Error: s.lastError, Job: jobStatus, Stop: s.stopped,
		Session: s.session, Hostname: s.hostname, Holder: s.holder, JobRuns: s.jobs.Runs(), NotSaved: s.notSaved,
		ReadBack: s.readBack,
		// Before configure nothing is known but what a restore left undone.
		NeedsRestore: s.partial || s.conf != nil && s.mustRestore() != nil,
	}
	if s.conf != nil {
		st.LeftOut = s.conf.store.LeftOut()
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
	// Its snapshots hold only what differs from the image, so another name would
	// have them restored onto the wrong files.
	if c := s.configured(); c != nil && c.BaseImage != "" && set.BaseImage != c.BaseImage {
		return fmt.Errorf("the session was made from the image %q, not %q", c.BaseImage, set.BaseImage)
	}
	for _, r := range set.Replicas {
		s.keepOut(r.Secrets()...)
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
	// One that names nothing would leave the user's secret unprotected.
	for _, p := range set.SecretFiles {
		if err := checkSecretPath(s.ShmDir, p); err != nil {
			return err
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

	// Only for a new session: before a restore it would make a folder that the
	// restore may have to replace by a link. Before the settings are taken over,
	// so that a failure leaves nothing half done.
	if set.NewSession {
		if err := s.makeWorkDir(); err != nil {
			return err
		}
	}

	if err := s.adopt(c); err != nil {
		return err
	}
	// Kept: a copy that was never given its name has to be told from others
	// after a restart too.
	if set.Holder != "" {
		if err := s.recordHolder(set.Holder); err != nil {
			return err
		}
	}

	if set.NewSession {
		s.keepClaudeHistory()
	}
	s.applyAccess()
	return nil
}

// makeWorkDir makes the folder jobs run in by default, which the base image may
// lack. It is made after the base was recorded, so it is part of the session.
func (s *Server) makeWorkDir() error {
	dir := filepath.Join(s.Root, "work")
	err := os.Mkdir(dir, 0o755)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	// The mode asked for is cut by the umask.
	if err == nil {
		err = os.Chmod(dir, 0o755)
	}
	if err != nil {
		return fmt.Errorf("make the work folder: %w", err)
	}
	return nil
}

// adopt takes c into use, unless it is for other keys.
func (s *Server) adopt(c *configuration) error {
	// Or two first configures with different keys could both be accepted.
	s.confMu.Lock()
	defer s.confMu.Unlock()
	s.mu.Lock()
	other := s.conf != nil && s.conf.Domain != c.Domain
	own := s.own
	s.mu.Unlock()
	if other {
		return fmt.Errorf("%w: its keys differ", errOtherSession)
	}
	// Noted before anything can be saved: a first save that half succeeds must
	// not leave the session looking as if it had to be restored.
	if c.NewSession && !own {
		if err := s.recordOwn(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conf = c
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
// returns the state to end in. record, if not nil, keeps the outcome: it is
// called with mu held, as the state changes.
func (s *Server) begin(state string, fn func(ctx context.Context, c *configuration) (string, error), record func(*Failure)) error {
	s.opGate.Lock()
	defer s.opGate.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.conf == nil:
		return ErrNotConfigured
	// A job may still be stopped by hand while the agent does so itself.
	case s.closing && state != stateStopping:
		return errClosing
	case s.busy():
		return ErrBusy
	// A restore would write under the job's feet. opGate keeps one from
	// starting between this look and the change of state.
	case state == stateRestoring && s.jobs.Status().State == "running":
		return job.ErrRunning
	}
	c := s.conf
	if state == stateSnapshotting {
		if err := s.mustRestore(); err != nil {
			return err
		}
	}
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
		if record != nil {
			record(failure)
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

func (s *Server) restore(ref snapshot.Ref) error {
	return s.begin(stateRestoring, func(ctx context.Context, c *configuration) (string, error) {
		return ended(s.apply(ctx, c, ref))
	}, nil)
}

func (s *Server) apply(ctx context.Context, c *configuration, ref snapshot.Ref) error {
	m, idx, err := snapshot.Read(ctx, c.store, c.Domain, c.Session, ref)
	if err != nil {
		return err
	}
	// The snapshot holds only what differs from its image.
	if m.BaseImage != c.BaseImage {
		return fmt.Errorf("snapshot %s was made from image %q, not from %q", m.ID, m.BaseImage, c.BaseImage)
	}
	// Written before anything changes, so that no failure or restart can leave
	// a half restored system looking whole.
	s.mu.Lock()
	before := s.snapshot
	s.mu.Unlock()
	if err := s.record(before, true); err != nil {
		return err
	}
	if err := snapshot.Apply(ctx, c.store, c.Domain, s.Root, idx, envdiff.DefaultExcludes(), c.SecretFiles); err != nil {
		return err
	}
	// Before the session counts as restored: an agent that is killed in between
	// has to restore again.
	if err := s.rebase(idx); err != nil {
		return err
	}
	if err := s.record(m.ID, false); err != nil {
		return err
	}
	s.setSnapshot(ref, nil)
	s.keepClaudeHistory()
	return nil
}

func (s *Server) snapshotNow(readBack bool) error {
	return s.begin(stateSnapshotting, func(ctx context.Context, c *configuration) (string, error) {
		var reading *store.Reading
		if readBack {
			ctx, reading = store.ReadBack(ctx)
		}
		err := s.save(ctx, c)
		// After a failure too: what it has found is still worth knowing.
		var found *ReadBack
		if reading != nil {
			failed, why := reading.Failed()
			found = &ReadBack{Repaired: reading.Repaired(), Failed: failed, Why: s.failure(why)}
		}
		s.mu.Lock()
		s.readBack = found
		s.mu.Unlock()
		return ended(err)
	}, nil)
}

func (s *Server) save(ctx context.Context, c *configuration) error {
	s.mu.Lock()
	parent, host, base := s.snapshot, s.hostname, s.base
	s.mu.Unlock()
	// The new ID has to sort after what is already there.
	if parent == "" {
		id, _, err := snapshot.LatestTime(ctx, c.store, c.Session)
		if err != nil && !errors.Is(err, snapshot.ErrNoSnapshot) {
			return err
		}
		parent = id
	}
	notSaved, err := s.variableFiles()
	if err != nil {
		return err
	}
	ex := envdiff.DefaultExcludes()
	for _, p := range notSaved {
		ex = append(ex, envdiff.OnlyFiles+envdiff.Literal(p))
	}
	idx, err := snapshot.Capture(ctx, c.store, c.Domain, s.Root, base, ex, c.SecretFiles)
	if err != nil {
		return err
	}
	now := time.Now()
	m := snapshot.Manifest{
		ID: snapshot.NewID(now, parent), Session: c.Session, Parent: parent,
		Host: host, BaseImage: c.BaseImage, Created: now.UTC(),
	}
	ref, err := snapshot.Save(ctx, c.store, c.Domain, m, idx)
	if err != nil {
		return err
	}
	// It is saved, and is the next one's parent even if that cannot be noted.
	s.setSnapshot(ref, notSaved)
	return s.record(m.ID, false)
}

func (s *Server) setSnapshot(ref snapshot.Ref, notSaved []string) {
	// A record being written must not put the previous ID back.
	s.recordMu.Lock()
	defer s.recordMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot, s.digest, s.notSaved = ref.ID, ref.Digest, notSaved
}

// stopJob begins stopping the job, or, given the ID of a stop it already knows,
// reports on that one: done is its result once it is over. A caller that lost
// the answer can so ask again without stopping anything twice.
func (s *Server) stopJob(id string) (done *Stopped, err error) {
	s.stopGate.Lock()
	defer s.stopGate.Unlock()
	s.mu.Lock()
	result, known := s.stops[id]
	s.mu.Unlock()
	if known {
		return result, nil // nil while it runs
	}

	var wasRunning bool
	err = s.begin(stateStopping, func(ctx context.Context, _ *configuration) (string, error) {
		// The job's own StopTimeout bounds this.
		var err error
		wasRunning, _, err = s.jobs.Stop(ctx)
		// The job is still there to be stopped again; nothing is broken.
		if errors.Is(err, job.ErrStopTimeout) {
			return stateReady, err
		}
		return ended(err)
	}, func(failure *Failure) {
		s.stopped = &Stopped{ID: id, WasRunning: wasRunning, Error: failure}
		if id != "" {
			s.stops[id] = s.stopped
		}
	})
	if err == nil && id != "" {
		s.mu.Lock()
		s.remember(id)
		s.mu.Unlock()
	}
	return nil, err
}

// remember notes a stop that has begun, forgetting the oldest ones. It is called
// with mu held.
func (s *Server) remember(id string) {
	// It may be over already, and its result must stay.
	if _, over := s.stops[id]; !over {
		s.stops[id] = nil
	}
	s.stopIDs = append(s.stopIDs, id)
	if len(s.stopIDs) > keptStops {
		delete(s.stops, s.stopIDs[0])
		s.stopIDs = s.stopIDs[1:]
	}
}

// stopForExit stops the job before the agent leaves: the container ends with the
// agent, and the kernel would kill what is still running in it.
func (s *Server) stopForExit() {
	// Under opGate, so that no start is under way and none follows.
	s.opGate.Lock()
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.opGate.Unlock()

	if wasRunning, _, err := s.jobs.Stop(context.Background()); err != nil {
		log.Printf("leaving the job running: %s", s.redact(err.Error()))
	} else if wasRunning {
		log.Print("stopped the job")
	}
}

// startJob runs start unless an operation is changing or reading the session.
func (s *Server) startJob(start func() error) error {
	s.opGate.Lock()
	defer s.opGate.Unlock()
	if err := s.mayStart(); err != nil {
		return err
	}
	return start()
}

func (s *Server) mayStart() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closing:
		return errClosing
	case s.conf == nil:
		return ErrNotConfigured
	case s.busy():
		return ErrBusy
	}
	return s.mustRestore()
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
	s.hostname = hostname
	s.mu.Unlock()
	return s.recordHostname(hostname)
}
