package move

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"satchel/internal/agent"
	"satchel/internal/job"
)

// Undoing a move that failed.

const (
	// cleanupWait bounds one request made while cleaning up.
	cleanupWait = 2 * time.Minute
	// destroyFor is long: the failure may be the home network itself.
	destroyFor  = 30 * time.Minute
	destroyWait = 5 * time.Second
	// unclearFor is how long a machine that may have been rented is looked for.
	unclearFor   = 2 * time.Minute
	unclearEvery = 10 * time.Second
	// answerFor is how long the agent here has after the pause.
	answerFor   = time.Minute
	answerEvery = 2 * time.Second
	// busyFor is how long a save that is still running is waited for, so that
	// the job can start again.
	busyFor = snapshotWait
)

// rollBack puts the session back as it was. Each step is tried whatever became
// of the others, and it goes on after a Ctrl-C.
func (v *toVast) rollBack(ctx context.Context, cause error) error {
	m := v.m
	ctx = context.WithoutCancel(ctx)
	m.say("The move failed (%s): %v\nRolling back; this can take a while.", v.step, cause)

	var destroyed, home error
	var both sync.WaitGroup
	// Neither waits for the other: the machine costs money, and the session has
	// work to do.
	both.Go(func() { destroyed = v.destroyRented(ctx) })
	both.Go(func() { home = v.restoreHome(ctx) })
	both.Wait()

	err := fmt.Errorf("move %q to vast: %s: %w", v.name, v.step, cause)
	if undone := errors.Join(destroyed, home); undone != nil {
		return fmt.Errorf("%w\nThe rollback is not complete: %w", err, undone)
	}
	m.say("Rolled back: the session is on this machine as before, and no rented machine is left.")
	return err
}

func (v *toVast) destroyRented(ctx context.Context) error {
	switch {
	case v.instance != 0:
		return v.m.destroy(ctx, v.instance)
	case v.unclear:
		return v.m.destroyLabelled(ctx, v.label)
	}
	return nil
}

// destroy ends a rented machine, trying again for a long while.
func (m *Mover) destroy(ctx context.Context, id int64) error {
	m.say("Destroying instance %d...", id)
	wait, spent := destroyWait, time.Duration(0)
	for {
		started := time.Now()
		call, cancel := context.WithTimeout(ctx, cleanupWait)
		err := m.Provider.Destroy(call, id)
		cancel()
		if err == nil {
			m.say("Instance %d is destroyed.", id)
			return nil
		}
		spent += time.Since(started)
		if spent >= destroyFor || ctx.Err() != nil {
			return fmt.Errorf("instance %d could not be destroyed and may still be billing: end it in Vast, "+
				"or with `satchel destroy %d`: %w", id, id, err)
		}
		m.say("Could not destroy instance %d, trying again in %s: %v", id, wait, err)
		if m.sleep(ctx, wait) != nil {
			continue // the next round says that it was given up
		}
		spent += wait
		wait = min(2*wait, time.Minute)
	}
}

// destroyLabelled looks for the machine that a create with an unknown outcome
// may have rented.
func (m *Mover) destroyLabelled(ctx context.Context, label string) error {
	m.say("A machine may have been rented; looking for %s for %.0f minutes...", label, unclearFor.Minutes())
	var listErr error
	for spent := time.Duration(0); spent <= unclearFor; spent += unclearEvery {
		call, cancel := context.WithTimeout(ctx, cleanupWait)
		all, err := m.Provider.List(call)
		cancel()
		listErr = err
		found := false
		var failed []error
		for _, in := range all {
			if in.Label == label {
				found = true
				failed = append(failed, m.destroy(ctx, in.ID))
			}
		}
		if found {
			return errors.Join(failed...)
		}
		if err := m.sleep(ctx, unclearEvery); err != nil {
			return fmt.Errorf("look for %s: %w", label, err)
		}
	}
	if listErr != nil {
		return fmt.Errorf("could not look for a machine labelled %s, which may be billing: see in Vast: %w", label, listErr)
	}
	m.say("No machine labelled %s appeared. Have a look in Vast to be sure.", label)
	return nil
}

func (v *toVast) restoreHome(ctx context.Context) error {
	m, name := v.m, containerName(v.name)
	var failed []error
	if v.minted {
		if err := m.Mesh.DeleteDeviceByHostname(ctx, name+incoming); err != nil {
			failed = append(failed, fmt.Errorf("delete the rented machine's tailnet device: %w", err))
		}
	}
	a := m.Agents(name)
	paused := false // and could not be undone
	if v.pauseTried {
		// A pause that failed may not have paused anything.
		if state, err := m.Runtime.State(ctx, name); err != nil || state.Status == "paused" {
			if err := m.Runtime.Unpause(ctx, name); err != nil {
				paused = true
				failed = append(failed, fmt.Errorf("unpause the container (`%s unpause %s`): %w", m.docker(), name, err))
			}
		}
		// A container that is still paused cannot answer, nor take a key.
		if !paused {
			if err := m.reconnect(ctx, name, a); err != nil {
				failed = append(failed, err)
			}
		}
	}
	if v.wasRunning {
		if err := m.resume(ctx, a); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", v.name, err))
		}
	}
	return errors.Join(failed...)
}

// reconnect gives the agent here a new key if the pause has cost it its place in
// the tailnet.
func (m *Mover) reconnect(ctx context.Context, name string, a AgentAPI) error {
	var err error
	for spent := time.Duration(0); spent < answerFor; spent += answerEvery {
		started := time.Now()
		if _, err = a.Status(ctx); err == nil {
			return nil
		}
		spent += time.Since(started)
		if m.sleep(ctx, answerEvery) != nil {
			break
		}
	}
	m.say("The agent here does not answer (%v); giving it a new key...", err)
	// The old device would keep the name.
	if err := m.Mesh.DeleteDeviceByHostname(ctx, name); err != nil {
		return fmt.Errorf("reconnect the agent: %w", err)
	}
	key, err := m.Mesh.MintKey(ctx, []string{"tag:satchel"}, agentKeyLifetime)
	if err != nil {
		return fmt.Errorf("reconnect the agent: %w", err)
	}
	m.hide(key)
	if err := m.Runtime.Rekey(ctx, name, key); err != nil {
		return fmt.Errorf("reconnect the agent: %w", err)
	}
	return nil
}

// resume starts the saved job again. An agent that is still saving or stopping,
// as after a Ctrl-C, is waited for.
func (m *Mover) resume(ctx context.Context, a AgentAPI) error {
	m.say("Starting the job again...")
	tries, busy := 0, time.Duration(0)
	for {
		err := a.ResumeJob(ctx)
		// Running means that an earlier try got through.
		if err == nil || errors.Is(err, job.ErrRunning) {
			return nil
		}
		if errors.Is(err, agent.ErrBusy) && busy < busyFor {
			if busy == 0 {
				m.say("The agent is still busy; the job starts once it is done...")
			}
			busy += callPause
		} else if tries++; tries == callTries {
			return err
		}
		if waitErr := m.sleep(ctx, callPause); waitErr != nil {
			return errors.Join(err, waitErr)
		}
	}
}
