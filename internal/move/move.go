// Package move takes a running session from the home machine to a rented one and
// back. A move that fails leaves the session where it was, its job running if it
// was, and no rented machine behind.
package move

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compat"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/job"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

const (
	agentKeyLifetime = 30 * time.Minute
	// snapshotWait is long: the first save of a large session uploads all of it.
	snapshotWait = 6 * time.Hour
	// idleWait is long: a new agent records its whole image before it joins.
	idleWait    = 15 * time.Minute
	restoreWait = 2 * time.Hour
	// callTries is how often a request that may safely be repeated is made.
	callTries = 4
	callPause = 5 * time.Second

	incoming = "-incoming"
)

// AgentAPI is the agent of a session, as a move uses it.
type AgentAPI interface {
	Status(ctx context.Context) (agent.Status, error)
	Facts(ctx context.Context) (compat.Facts, error)
	Configure(ctx context.Context, s agent.Settings) error
	Restore(ctx context.Context, ref snapshot.Ref) error
	Snapshot(ctx context.Context) error
	SnapshotReadBack(ctx context.Context) error
	WaitState(ctx context.Context, want string, timeout time.Duration) (agent.Status, error)
	StopJob(ctx context.Context) (wasRunning bool, err error)
	ResumeJob(ctx context.Context) error
	PushSecrets(ctx context.Context, files []agent.SecretFile) error
	FetchSecrets(ctx context.Context) ([]agent.SecretFile, error)
	Promote(ctx context.Context, hostname string) error
}

// Mesh is what a move does with the network of the sessions.
type Mesh interface {
	// SessionKey returns a key that one agent can join with.
	SessionKey(ctx context.Context, ttl time.Duration) (string, error)
	DeleteDeviceByHostname(ctx context.Context, hostname string) error
	// DeleteDevice removes the device with this ID, if there still is one.
	DeleteDevice(ctx context.Context, id string) error
	// DeleteUnproven removes the session devices called hostname whose IDs are not
	// known. It leaves any other device of that name alone, without an error.
	DeleteUnproven(ctx context.Context, hostname string, known func(id string) bool) error
}

// Leases says which machine has each session.
type Leases interface {
	Get(ctx context.Context, name string) (session.Lease, error)
	Set(ctx context.Context, l session.Lease, expectHolder string) error
}

// Saved is what a move needs to know of a session's snapshot.
type Saved struct {
	Image string // what it was made from
	Size  int64  // of the files it holds, or -1 if unknown
}

// Data is what a move needs of the stored sessions.
type Data interface {
	// Keys returns the session's keys, having checked its name.
	Keys(name string) (crypt.Domain, error)
	// Room is the least space left on a capped replica.
	Room(ctx context.Context) (int64, error)
	// Disks are those of the replicas on this machine, as this user finds them.
	Disks(ctx context.Context) ([]store.Disk, error)
	// Confirmed is the snapshot that counts, which need not be the newest there.
	Confirmed(ctx context.Context, name string) (Saved, error)
	// Confirm makes the one that an agent has just saved count. It refuses one
	// that was not made from image, or that is not stored as the agent says.
	Confirm(ctx context.Context, name string, ref snapshot.Ref, image string) error
	// WarnStorage warns of replicas that are nearly full.
	WarnStorage(ctx context.Context)
}

// Home is what `new` and `up` already do with containers of this machine.
type Home interface {
	// Replicas returns the replicas as a container here is to have them, and
	// the folders to mount for that.
	Replicas() ([]config.ReplicaConfig, []runtime.Mount, error)
	// CheckImage downloads the image and makes sure that it can be used.
	CheckImage(ctx context.Context, image string) error
	// Create runs the session's container with the hostname given, has setUp
	// make it ready, and removes it and its device again if either fails.
	Create(ctx context.Context, name, hostname, image string, mounts []runtime.Mount, setUp func() error) error
	// Wait is WaitState, given up as soon as the container has stopped.
	Wait(ctx context.Context, container string, a AgentAPI, want string, timeout time.Duration) (agent.Status, error)
}

// Mover moves sessions. It is used for one move, and the caller sees to it that
// no other move of the session runs meanwhile.
type Mover struct {
	Runtime  runtime.Runtime
	Provider compute.Provider
	Mesh     Mesh
	// Agents returns a client that talks to the session's agent on holder and to
	// no other, whatever answers to the hostname.
	Agents  func(hostname, holder string) AgentAPI
	Starts  *starts.Store // the agents that satchel has started
	Leases  Leases
	Cfg     config.Config
	Program func(ctx context.Context) (Program, error)
	HomeCPU func() (compat.Facts, error) // CPUFlags only
	Log     io.Writer

	Data Data
	Home Home
	// SecretsDir is where the session's secret files are kept while it is away.
	SecretsDir string
	// UndoneDir is where a rollback to this machine notes what it may not get
	// done. "" keeps no notes.
	UndoneDir string
	// Image is one that may be run here besides the configured one.
	Image string
	// Sleep waits between tries; nil means to really wait.
	Sleep func(ctx context.Context, d time.Duration) error
	// Now tells the time; nil means time.Now.
	Now func() time.Time

	mu     sync.Mutex // guards Log and hidden
	hidden []string   // made during the move, and never to be shown
}

func containerName(name string) string { return "satchel-" + name }

// docker is how the user is told to run it: the first one on PATH may be another.
func (m *Mover) docker() string { return "DOCKER_HOST=" + m.Cfg.DockerHost + " " + m.Cfg.DockerBin }

func (m *Mover) sleep(ctx context.Context, d time.Duration) error {
	if m.Sleep != nil {
		return m.Sleep(ctx, d)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// retry makes a request that may safely be repeated a few times.
func (m *Mover) retry(ctx context.Context, call func() error) error {
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil || attempt == callTries {
			return err
		}
		if waitErr := m.sleep(ctx, callPause); waitErr != nil {
			return errors.Join(err, waitErr)
		}
	}
}

func (m *Mover) facts(ctx context.Context, a AgentAPI) (f compat.Facts, err error) {
	err = m.retry(ctx, func() error {
		f, err = a.Facts(ctx)
		return err
	})
	return f, err
}

// stopJob stops the job, and says whether it has to be resumed: after a stop
// that failed in some other way than by the job not exiting, the job may well
// have stopped, so what it did before decides.
func (m *Mover) stopJob(ctx context.Context, name string, a AgentAPI) (wasRunning bool, err error) {
	before, statusErr := a.Status(ctx)
	m.say("Stopping the job; it has its stop timeout to save...")
	wasRunning, err = a.StopJob(ctx)
	switch {
	case err == nil:
		return wasRunning, nil
	case errors.Is(err, job.ErrStopTimeout):
		return false, fmt.Errorf("the job was asked to stop but didn't exit in time; nothing was killed. It has had "+
			"its SIGTERM and will probably still exit: once it has, start it again with `satchel run %s`: %w", name, err)
	case statusErr != nil:
		m.say("It is not known whether a job was running. If one was, start it again with `satchel run %s`.", name)
		return false, err
	}
	return before.Job.State == "running", err
}

// save has the agent take a snapshot, and confirms it.
func (m *Mover) save(ctx context.Context, a AgentAPI, name, image string) (snapshot.Ref, error) {
	m.say("Saving the session...")
	st, err := m.saveWith(ctx, a.Snapshot, a, name, image)
	return st.Saved(), err
}

// repair is save, but that damaged data in the storage is stored again from the
// session's files. The status says how much was.
func (m *Mover) repair(ctx context.Context, a AgentAPI, name, image string) (agent.Status, error) {
	m.say("Data in the storage is damaged. Checking it and storing it again from the session's files. This can take as long " +
		"as downloading the session...")
	return m.saveWith(ctx, a.SnapshotReadBack, a, name, image)
}

func (m *Mover) saveWith(ctx context.Context, begin func(context.Context) error, a AgentAPI, name, image string) (agent.Status, error) {
	if err := begin(ctx); err != nil {
		return agent.Status{}, err
	}
	st, err := a.WaitState(ctx, "ready", snapshotWait)
	var confirmErr error
	if err == nil {
		// At once: if this ends in between, `satchel up` has to ask about it.
		confirmErr = m.Data.Confirm(ctx, name, st.Saved(), image)
	}
	// After a failure too: a full replica is a likely cause.
	m.Data.WarnStorage(ctx)
	for _, note := range st.ReadBack.Notes() {
		m.say("%s", note)
	}
	if warning := st.NotSavedWarning(); err == nil && warning != "" {
		m.say("%s", warning)
	}
	if err != nil {
		return agent.Status{}, err
	}
	return st, confirmErr
}

// sameSnapshot makes sure that the new copy is the one just saved.
func sameSnapshot(saved snapshot.Ref, restored string) error {
	if saved.ID != restored {
		return fmt.Errorf("the new copy holds snapshot %q, not %q, which was just saved", restored, saved.ID)
	}
	return nil
}

// settings is what an agent is told, with the replicas it is to have.
func (m *Mover) settings(name string, d crypt.Domain, image, holder string, replicas []config.ReplicaConfig) agent.Settings {
	return agent.Settings{
		Session: name, Domain: d, ChunkerPol: m.Cfg.ChunkerPol, Replicas: backend.Lend(replicas, name),
		BaseImage: image, AllowedLogins: m.Cfg.AllowedLogins, ForwardPorts: m.Cfg.ForwardPorts, Holder: holder,
		SecretFiles: m.Cfg.SecretFiles,
	}
}

// setLease writes the new lease.
func (m *Mover) setLease(ctx context.Context, name, from, to string) error {
	return m.Leases.Set(ctx, session.Lease{Session: name, Holder: to, Since: time.Now().UTC()}, from)
}

// putBack writes the old lease again after a write of the new one failed, which
// may have reached some replicas. It has succeeded only if a write has: what a
// read says may change with the replica that answers. refused is as for persist.
func (m *Mover) putBack(ctx context.Context, p *patience, refused func(error) bool, name, from, to string) error {
	return m.persist(ctx, p, "put the lease back", refused, func(ctx context.Context) error {
		l, err := m.Leases.Get(ctx, name)
		if err != nil {
			return err
		}
		if l.Holder != from && l.Holder != to {
			return fmt.Errorf("%w: held by %q", session.ErrLeased, l.Holder)
		}
		return m.setLease(ctx, name, l.Holder, from)
	})
}

// reads is the lease as it can be read now, for an error.
func (m *Mover) reads(ctx context.Context, name string) string {
	l, err := m.Leases.Get(ctx, name)
	if err != nil {
		return "unreadable"
	}
	return l.Holder
}

func (m *Mover) warnCPU(host compat.Facts) {
	home, err := m.HomeCPU()
	if err != nil {
		m.say("WARNING: could not compare this machine's CPU with the host's: %v", err)
		return
	}
	if missing := compat.MissingCPU(host, home); len(missing) > 0 {
		m.say("WARNING: This host's CPU has %s, which your home machine lacks. "+
			"Packages compiled here may crash after you move back.", strings.Join(missing, ", "))
	}
}
