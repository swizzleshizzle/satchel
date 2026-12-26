package move

import (
	"context"
	"errors"
	"syscall"
	"time"

	"satchel/internal/agent"
	"satchel/internal/compute"
	"satchel/internal/job"
	"satchel/internal/network"
	"satchel/internal/proof"
	"satchel/internal/session"
	"satchel/internal/starts"
	"satchel/internal/store"
)

// What undoes a move, or finishes one whose lease has moved, is tried for as long
// as an outage of the home network may last.

const (
	persistFor  = 30 * time.Minute
	persistWait = 5 * time.Second
	persistMost = time.Minute
)

// patience is what one branch of a rollback or hand-over has spent trying. Its
// steps share it, so that a network that stays away is not waited for anew by
// each; every step is still tried once.
type patience struct{ spent time.Duration }

func (m *Mover) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

// persist makes call until it succeeds, is refused for good, or patience runs
// out.
func (m *Mover) persist(ctx context.Context, p *patience, what string, refused func(error) bool,
	call func(ctx context.Context) error) error {
	wait := persistWait
	for {
		started := m.now()
		err := call(ctx)
		if err == nil || refused(err) {
			return err
		}
		p.spent += m.now().Sub(started)
		if p.spent >= persistFor || ctx.Err() != nil {
			return err
		}
		m.say("Could not %s, trying again in %s: %v", what, wait, err)
		if m.sleep(ctx, wait) != nil {
			return err
		}
		p.spent += wait
		wait = min(2*wait, persistMost)
	}
}

func meshRefused(err error) bool  { return errors.Is(err, network.ErrRefused) }
func vastRefused(err error) bool  { return errors.Is(err, compute.ErrAuth) }
func leaseRefused(err error) bool { return errors.Is(err, session.ErrLeased) }

// noRoom reports that a disk here is full, whether satchel saw it coming or not.
func noRoom(err error) bool {
	return errors.Is(err, store.ErrNoSpace) || errors.Is(err, syscall.ENOSPC)
}

// leaseRefusedOrNoRoom is for as long as the container here holds the room that
// the lease needs.
func leaseRefusedOrNoRoom(err error) bool { return leaseRefused(err) || noRoom(err) }

// agentRefused reports that an agent has said no, and will say it again. Busy is
// not that, nor is its not knowing who asks.
func agentRefused(err error) bool {
	if errors.Is(err, agent.ErrBusy) {
		return false
	}
	if errors.Is(err, proof.ErrUnknown) || errors.Is(err, job.ErrNoJob) || errors.Is(err, agent.ErrNotConfigured) {
		return true
	}
	code := agent.Answer(err)
	return code >= 400 && code < 500 && code != 408 && code != 429
}

// forget deletes the tailnet device called hostname.
func (m *Mover) forget(ctx context.Context, p *patience, hostname string) error {
	return m.persist(ctx, p, "delete the tailnet device "+hostname, meshRefused, func(ctx context.Context) error {
		return m.Mesh.DeleteDeviceByHostname(ctx, hostname)
	})
}

// unplug deletes the devices that the agents of the starts picked have proved
// themselves from. A host can give its device another name, but not another ID.
func (m *Mover) unplug(ctx context.Context, p *patience, name string, which func(starts.Start) bool) error {
	return m.persist(ctx, p, "delete the agent's tailnet device", meshRefused, func(ctx context.Context) error {
		return m.Starts.Unplug(ctx, name, m.Mesh.DeleteDevice, which)
	})
}

// resume starts the saved job again. An agent that is still saving or stopping,
// as after a Ctrl-C, is waited for.
func (m *Mover) resume(ctx context.Context, p *patience, a AgentAPI) error {
	m.say("Starting the job again...")
	var busy time.Duration
	// Any answer but these two says that it will not start: the network is fine.
	refused := func(err error) bool {
		return errors.Is(err, job.ErrRunning) || errors.Is(err, agent.ErrBusy) || agentRefused(err) ||
			agent.Answer(err) == 500
	}
	// A start whose answer was lost may have run and ended already, which only
	// the count of runs tells.
	before, asked := 0, false
	start := func(ctx context.Context) error {
		st, err := a.Status(ctx)
		switch {
		case err != nil:
			return err
		case !asked:
			before, asked = st.JobRuns, true
		case st.Job.State == "running" || st.JobRuns > before:
			return nil
		}
		return a.ResumeJob(ctx)
	}
	for {
		err := m.persist(ctx, p, "start the job again", refused, start)
		switch {
		// Running means that an earlier try got through.
		case err == nil || errors.Is(err, job.ErrRunning):
			return nil
		case !errors.Is(err, agent.ErrBusy) || busy >= busyFor:
			return err
		}
		if busy == 0 {
			m.say("The agent is still busy; the job starts once it is done...")
		}
		busy += callPause
		if waitErr := m.sleep(ctx, callPause); waitErr != nil {
			return errors.Join(err, waitErr)
		}
	}
}
