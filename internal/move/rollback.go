package move

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"satchel/internal/compute"
	"satchel/internal/starts"
	"satchel/internal/store"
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
	stopped := errors.Is(ctx.Err(), context.Canceled)
	ctx = context.WithoutCancel(ctx)
	if stopped {
		m.say("Interrupted. Rolling back; this can take a while.")
	} else {
		m.say("The move failed (%s): %v\nRolling back; this can take a while.", v.step, cause)
	}
	// Before anything, so that a rollback that is killed is finished later.
	if v.instance != "" || v.unclear {
		m.note(v.name, Undone{Instance: v.instance, Label: v.label})
	}

	var destroyed, home, lease error
	var all sync.WaitGroup
	// None waits for another: the machine costs money, the session has work to
	// do, and the lease has to say where it is.
	all.Go(func() { destroyed = v.destroyRented(ctx) })
	all.Go(func() { home = v.restoreHome(ctx) })
	all.Go(func() { lease = v.restoreLease(ctx) })
	all.Wait()

	err := fmt.Errorf("move %q to vast: %s: %w", v.name, v.step, cause)
	if stopped {
		err = fmt.Errorf("interrupted: move %q to vast was stopped while it tried to %s: %w", v.name, v.step, cause)
	}
	if errors.Is(cause, store.ErrCorrupt) {
		err = fmt.Errorf("%w\nData of the session is damaged in the storage. `satchel snapshot %s` stores it again from the "+
			"files here; then move again", err, v.name)
	}
	if lease == nil {
		if destroyed == nil {
			m.unnote(v.name)
		}
		destroyed = m.clearByHand(v.name, destroyed)
	}
	// The machine last, so that what may be billing ends the message.
	if undone := errors.Join(lease, home, destroyed); undone != nil {
		return fmt.Errorf("%w\nThe rollback is not complete: %w", err, undone)
	}
	m.say("Rolled back: the session is on this machine as before, and no rented machine is left.")
	return err
}

func (v *toVast) restoreLease(ctx context.Context) error {
	if !v.leaseTried {
		return nil
	}
	m := v.m
	if err := m.putBack(ctx, &patience{}, leaseRefused, v.name, "local", v.holder()); err != nil {
		return fmt.Errorf("the session is on this machine, but its lease could not be written back and reads %s, "+
			"where the rented machine would be %s: once the storage works again, the next `satchel run`, `stop` or "+
			"`snapshot` writes it, as does `satchel up %s --take-over`: %w",
			m.reads(ctx, v.name), v.holder(), v.name, err)
	}
	return nil
}

func (v *toVast) destroyRented(ctx context.Context) error {
	switch {
	case v.instance != "":
		return v.m.destroy(ctx, v.instance, v.label)
	case v.unclear:
		return v.m.destroyLabelled(ctx, v.label)
	}
	// Nothing was rented.
	return v.m.Starts.Retire(ctx, v.name, v.m.Mesh.DeleteDevice, starts.Rented("", v.label))
}

// destroy ends a rented machine, trying again for a long while. label is its
// label, or "" if that is not known.
func (m *Mover) destroy(ctx context.Context, id string, label string) error {
	return m.destroyBy(ctx, id, label, func(ctx context.Context) error { return m.Provider.Destroy(ctx, id) })
}

// destroyBy is destroy with the call that ends the machine.
func (m *Mover) destroyBy(ctx context.Context, id string, label string, call func(ctx context.Context) error) error {
	m.say("Destroying instance %s...", id)
	refused := func(err error) bool { return vastRefused(err) || errors.Is(err, errNotOurs) }
	err := m.persist(ctx, &patience{}, fmt.Sprintf("destroy instance %s", id), refused,
		func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, cleanupWait)
			defer cancel()
			return call(ctx)
		})
	if errors.Is(err, errNotOurs) {
		return err // which says what to do
	}
	if err != nil {
		return stillBilling(id, err)
	}
	m.say("Instance %s is destroyed.", id)
	m.ended(ctx, id, label)
	return nil
}

// errNotOurs refuses to end a machine that was not rented for the session.
var errNotOurs = errors.New("it was not rented for this session")

// errNoLabel is an answer of Vast's about a machine that does not say whose it is.
var errNoLabel = errors.New("Vast gives no label")

// destroyLeased makes one try to end the machine that the session's lease names.
// A rented host can write a lease, and could name any machine on the account, so
// only one that was rented for the session is ended: home noted so when it rented
// it, or its label says so. Not hearing the label is an error like any other, and
// can be tried again, as is an answer without one.
func (m *Mover) destroyLeased(ctx context.Context, id string, session string) error {
	in, err := m.Provider.Get(ctx, id)
	if errors.Is(err, compute.ErrNoInstance) {
		return nil
	}
	if err != nil {
		return err
	}
	all, err := m.Starts.Of(session)
	if err != nil {
		m.say("WARNING: %v", err) // the label may do
	}
	name, ok := LabelSession(in.Label)
	switch {
	case slices.ContainsFunc(all, starts.Rented(id, "")) || ok && name == session:
	case in.Label == "":
		return fmt.Errorf("%w for instance %s, so it is not known whether it was rented for %q", errNoLabel, id, session)
	default:
		return fmt.Errorf("instance %s, which the session's lease names, was not destroyed: %w, as its label in Vast is %q "+
			"and not %s%s-<8 hex digits>.\nThe machine that the session was on may still be billing: look for it in the "+
			"Vast console and end it there. `satchel ls` also lists the rented machines of satchel's that no session holds",
			id, errNotOurs, in.Label, labelPrefix, session)
	}
	return m.Provider.Destroy(ctx, id)
}

// ended forgets the agent of a rented machine that is gone, and deletes its
// device, which a host can keep alive elsewhere. The number is no other machine's,
// so any session's may be looked at. What fails is tried again by Sweep.
func (m *Mover) ended(ctx context.Context, id string, label string) {
	ctx, cancel := context.WithTimeout(ctx, cleanupWait)
	defer cancel()
	all, err := m.Starts.All()
	var failed []error
	for name := range all {
		failed = append(failed, m.retire(ctx, name, starts.Rented(id, label)))
	}
	if err := errors.Join(append(failed, err)...); err != nil {
		m.say("WARNING: could not clear up after the agent of instance %s, which the next move or `satchel up` "+
			"tries again: %v", id, err)
	}
}

// Sweep does what ended does for machines of the session that are gone without
// it, as after a kill. The one that the lease names is left alone, and so is any that
// is still there, even if it looks dead: replicas can disagree about the lease, and
// an offline host that comes back without its device could never be reached.
func (m *Mover) Sweep(ctx context.Context, name string) {
	if err := m.sweep(ctx, name); err != nil {
		m.say("WARNING: could not clear up after earlier rented machines of %q: %v", name, err)
	}
}

func (m *Mover) sweep(ctx context.Context, name string) error {
	all, err := m.Starts.Of(name)
	rented := slices.DeleteFunc(all, starts.Here)
	if err != nil || m.Provider == nil || len(rented) == 0 {
		return err
	}
	l, err := m.Leases.Get(ctx, name)
	if err != nil {
		return err
	}
	earlier := func(st starts.Start) bool { return !starts.Here(st) && st.Holder != l.Holder }
	if !slices.ContainsFunc(rented, earlier) {
		return nil
	}
	there, err := m.Provider.List(ctx)
	if err != nil {
		return err
	}
	return m.retire(ctx, name, func(st starts.Start) bool {
		return earlier(st) &&
			!slices.ContainsFunc(there, func(in compute.Instance) bool { return starts.Rented(in.ID, in.Label)(st) })
	})
}

// retire forgets the agents of rented machines of the session that are gone, and
// deletes their devices. No ID is known for one that never proved itself, as after a
// kill while it started, though it may have joined: then the device is looked for by
// the name that such a machine is given. If that fails, the agent stays on record
// for another try. The session's lock must be held.
func (m *Mover) retire(ctx context.Context, name string, gone func(starts.Start) bool) error {
	all, err := m.Starts.Of(name)
	if err != nil {
		return err
	}
	unproven := func(st starts.Start) bool { return len(st.Devices) == 0 }
	forget := gone
	if slices.ContainsFunc(all, func(st starts.Start) bool { return gone(st) && unproven(st) }) {
		if err = m.deleteUnproven(ctx, name, all, gone); err != nil {
			forget = func(st starts.Start) bool { return gone(st) && !unproven(st) }
		}
	}
	return errors.Join(err, m.Starts.Retire(ctx, name, m.Mesh.DeleteDevice, forget))
}

// deleteUnproven deletes the device called satchel-<name>-incoming, unless an agent
// has proved itself from it. That name is also the one of a container here that a
// move home has not finished with, and of any other machine that is starting. While
// there is one of those that has not proved itself, the device may be its.
func (m *Mover) deleteUnproven(ctx context.Context, name string, all []starts.Start, gone func(starts.Start) bool) error {
	device := containerName(name) + incoming
	state, err := m.Runtime.State(ctx, containerName(name))
	if err != nil {
		return err
	}
	inDoubt := slices.ContainsFunc(all, func(st starts.Start) bool { return !gone(st) && len(st.Devices) == 0 }) ||
		state.Status != "" && !slices.ContainsFunc(all, starts.Here)
	if inDoubt {
		return fmt.Errorf("the tailnet device %s, if there is one, was left alone: it may be that of another copy of "+
			"the session, which has not proved itself yet", device)
	}
	return m.Mesh.DeleteUnproven(ctx, device, func(id string) bool {
		return slices.ContainsFunc(all, func(st starts.Start) bool { return slices.Contains(st.Devices, id) })
	})
}

// destroyLabelled looks for the machine that a create with an unknown outcome
// may have rented. The time it may take to show counts from the first answer of
// Vast: an outage says nothing about it.
func (m *Mover) destroyLabelled(ctx context.Context, label string) error {
	m.say("A machine may have been rented; looking for %s for %.0f minutes...", label, unclearFor.Minutes())
	var looked, unanswered time.Duration
	for looked <= unclearFor {
		started := m.now()
		call, cancel := context.WithTimeout(ctx, cleanupWait)
		all, err := m.Provider.List(call)
		cancel()
		var failed []error
		found := false
		for _, in := range all {
			if in.Label == label {
				found = true
				failed = append(failed, m.destroy(ctx, in.ID, label))
			}
		}
		switch {
		case found:
			return errors.Join(failed...)
		case err == nil:
			looked += unclearEvery
		default:
			unanswered += m.now().Sub(started) + unclearEvery
			if vastRefused(err) || unanswered >= persistFor {
				return fmt.Errorf("could not look for a machine labelled %s, which may be billing: see in Vast: %w", label, err)
			}
		}
		if err := m.sleep(ctx, unclearEvery); err != nil {
			return fmt.Errorf("look for %s, which may be billing: %w", label, err)
		}
	}
	return fmt.Errorf("no machine labelled %s has shown up, but one may still, and would bill: "+
		"see in Vast or with `satchel ls`", label)
}

func (v *toVast) restoreHome(ctx context.Context) error {
	m, name := v.m, containerName(v.name)
	p := &patience{}
	var failed []error
	a := m.Agents(name, "local")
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
			if err := m.reconnect(ctx, p, v.name, a); err != nil {
				failed = append(failed, err)
			}
		}
	}
	switch {
	case v.wasRunning && paused:
		// Nothing in a paused container answers, so it is not waited for.
		failed = append(failed, fmt.Errorf("the job was not started again: once the container is unpaused, "+
			"`satchel run %s` does it", v.name))
	case v.wasRunning:
		if err := m.resume(ctx, p, a); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", v.name, err))
		}
	}
	// Last: nothing waits for it.
	if v.minted {
		if err := m.forget(ctx, p, name+incoming); err != nil {
			failed = append(failed, fmt.Errorf("delete the rented machine's tailnet device: %w", err))
		}
		if err := m.unplug(ctx, p, v.name, starts.Rented(v.instance, v.label)); err != nil {
			failed = append(failed, fmt.Errorf("delete the rented machine's tailnet device: %w", err))
		}
	}
	return errors.Join(failed...)
}

// reconnect gives the agent here a new key if the pause has cost it its place in
// the tailnet. It is given a while to answer before each try, so that a network
// that has just come back does not cost it its device.
func (m *Mover) reconnect(ctx context.Context, p *patience, session string, a AgentAPI) error {
	name := containerName(session)
	// Without its secret the agent cannot be heard, however well it is, so it
	// would lose its device for nothing.
	if _, err := m.Starts.Known(session, "local").Secrets(); err != nil {
		return fmt.Errorf("reconnect the agent: %w", err)
	}
	err := m.persist(ctx, p, "reconnect the agent here", meshRefused, func(ctx context.Context) error {
		var err error
		for spent := time.Duration(0); spent < answerFor; spent += answerEvery {
			started := m.now()
			if _, err = a.Status(ctx); err == nil {
				return nil
			}
			spent += m.now().Sub(started)
			if m.sleep(ctx, answerEvery) != nil {
				break
			}
		}
		m.say("The agent here does not answer (%v); giving it a new key...", err)
		// The old device would keep the name.
		if err := m.Mesh.DeleteDeviceByHostname(ctx, name); err != nil {
			return err
		}
		if err := m.Starts.Unplug(ctx, session, m.Mesh.DeleteDevice, starts.Here); err != nil {
			return err
		}
		key, err := m.Mesh.SessionKey(ctx, agentKeyLifetime)
		if err != nil {
			return err
		}
		m.hide(key)
		return m.Runtime.Rekey(ctx, name, key)
	})
	if err != nil {
		return fmt.Errorf("reconnect the agent: %w", err)
	}
	return nil
}
