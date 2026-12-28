package move

import (
	"context"
	"errors"
	"fmt"
	"math"

	"satchel/internal/agent"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

// toLocal is one move from a rented machine to this one.
type toLocal struct {
	m                *Mover
	name, step       string
	keys             crypt.Domain
	holder, image    string
	instance         string
	replicas         []config.ReplicaConfig
	mounts           []runtime.Mount
	secrets          secretFiles
	wasRunning       bool
	remote, arriving AgentAPI
	saved            snapshot.Ref // the snapshot to restore here
	// damaged is that a restore here failed on damaged data, savedAgain that the rented
	// machine has then saved again, and readBack what it found, or nil if it is
	// too old to look.
	damaged, savedAgain bool
	readBack            *agent.ReadBack
	// stuck is why the lease could not be put back though it reads local, so
	// that the move was finished instead; stranded that it reads otherwise.
	stuck    error
	stranded bool
	// owed is that the lease is still to be put back, once the container here is
	// gone and the room that it holds is free.
	owed bool
}

// ToLocal moves the session from its rented machine to this one. Until the lease
// has moved, the rented machine stays as it is.
func (m *Mover) ToLocal(ctx context.Context, name string) error {
	l := &toLocal{m: m, name: name}
	if err := m.finishEarlier(ctx, name); err != nil {
		return err
	}
	if err := l.prepare(ctx); err != nil {
		return m.clean(fmt.Errorf("nothing was changed: %w", err))
	}
	m.say(movedNote, "the rented host")
	if err := l.upToLease(ctx); err != nil {
		return m.clean(l.rollBack(ctx, err))
	}
	return m.clean(l.handOver(context.WithoutCancel(ctx)))
}

// prepare finds out, before the remote job is stopped, what would make the move
// fail here.
func (l *toLocal) prepare(ctx context.Context) error {
	m, container := l.m, containerName(l.name)
	var err error
	if l.keys, err = m.Data.Keys(l.name); err != nil {
		return err
	}
	lease, err := m.Leases.Get(ctx, l.name)
	if err != nil {
		return err
	}
	id, rented, err := compute.InstanceOf(lease.Holder)
	if !rented {
		return fmt.Errorf("session %q is not on a rented machine: its lease says %s", l.name, lease.Holder)
	}
	l.holder = lease.Holder
	if err != nil {
		return fmt.Errorf("the lease of %q: %w", l.name, err)
	}
	l.instance = id
	// It may hold work that is nowhere else.
	switch state, err := m.Runtime.State(ctx, container); {
	case err != nil:
		return err
	case state != (runtime.State{}):
		if state.Status == "paused" {
			return fmt.Errorf("the container %s is paused: it is what was left of the session here when it moved to %s, "+
				"by a move that was cut off before removing it. The session lives on the rented machine, whose copy is "+
				"the newer one: remove this one with `%s rm -f %s`, then move again", container, l.holder, m.docker(), container)
		}
		return fmt.Errorf("the container %s already exists here (%s) and may hold work that the rented machine does "+
			"not, so a move leaves it alone: set it aside with `%s stop %s` and `%s rename %s %s-old`, then move again",
			container, state.Status, m.docker(), container, m.docker(), container, container)
	}
	if l.replicas, l.mounts, err = m.Home.Replicas(); err != nil {
		return err
	}
	if l.image, err = l.trustedImage(ctx); err != nil {
		return err
	}
	if err := m.Home.CheckImage(ctx, l.image); err != nil {
		return err
	}
	m.say("Asking the rented machine about itself...")
	if l.remote, err = m.locate(ctx, l.name, l.holder); err != nil {
		return fmt.Errorf("%w. %s", err, WayOut(m.Starts, l.holder, l.name))
	}
	host, err := m.facts(ctx, l.remote)
	if err != nil {
		return err
	}
	m.warnCPU(host)
	// The host keeps the storage limits it was last given, and a full replica is
	// what would keep the work from coming home.
	settings := m.settings(l.name, l.keys, l.image, l.holder, HostReplicas(l.replicas))
	if err := m.retry(ctx, func() error { return l.remote.Configure(ctx, settings) }); err != nil {
		return err
	}
	// They end with the machine, so if they cannot be had it is not touched.
	_, err = m.fetchSecrets(ctx, l.name, l.remote, false)
	return err
}

// trustedImage is the image of the confirmed snapshot, which a rented host may
// have written, so it has to be one the user named.
func (l *toLocal) trustedImage(ctx context.Context) (string, error) {
	saved, err := l.m.Data.Confirmed(ctx, l.name)
	if errors.Is(err, store.ErrCorrupt) {
		// The work is on the rented machine, whatever became of the last snapshot.
		if l.m.Image != "" {
			return l.m.Image, nil
		}
		return "", fmt.Errorf("%w\nThe session on the rented machine is untouched. Name the image that it was made from to go "+
			"on without that snapshot: `satchel move %s --to local --image <image>`", err, l.name)
	}
	if err != nil {
		return "", err
	}
	if err := runtime.TrustImage(saved.Image, l.m.Cfg.BaseImage, l.m.Image); err != nil {
		return "", err
	}
	return saved.Image, nil
}

func (l *toLocal) upToLease(ctx context.Context) error {
	m, container := l.m, containerName(l.name)
	var err error
	l.step = "stop the job"
	if l.wasRunning, err = m.stopJob(ctx, l.name, l.remote); err != nil {
		return err
	}
	// Again: the job may have changed them until now.
	l.step = "fetch the secret files"
	if l.secrets, err = m.fetchSecrets(ctx, l.name, l.remote, true); err != nil {
		return err
	}
	l.step = "save the session"
	if l.saved, err = m.save(ctx, l.remote, l.name, l.image); err != nil {
		return err
	}
	l.step = "start the session here"
	l.arriving = m.Agents(container+incoming, "local")
	// The lease moves within setUp, so that the container is removed if it does not.
	return m.Home.Create(ctx, l.name, container+incoming, l.image, l.mounts, func() error {
		return l.setUp(ctx)
	})
}

// LeftOut says what a restore here did not do for lack of room.
func LeftOut(name string, bytes int64) string {
	gb := math.Ceil(float64(bytes)/1e8) / 10 // so that a little is not shown as none
	return fmt.Sprintf("WARNING: the session's files are all here, and safe in the replica they came from, but %.1f GB of them "+
		"were not copied to the replica on this machine as well: its disk has no room for both. Until it has, "+
		"`satchel snapshot %s` and a move away can be refused, and new work is then not saved. This needs %.1f GB free beside "+
		"the 1 GB or so that satchel leaves for other programs; `satchel check %s` then makes the copies",
		gb, name, gb, name)
}

func (l *toLocal) setUp(ctx context.Context) error {
	m, container, a := l.m, containerName(l.name), l.arriving
	l.step = "wait for the agent here"
	m.say("Waiting for the agent here...")
	if _, err := m.Home.Wait(ctx, container, a, "idle", idleWait); err != nil {
		return err
	}
	l.step = "configure the session here"
	settings := m.settings(l.name, l.keys, l.image, "local", l.replicas)
	if err := m.retry(ctx, func() error { return a.Configure(ctx, settings) }); err != nil {
		return err
	}
	l.step = "restore here"
	m.say("Restoring here...")
	st, err := l.restore(ctx)
	// The rented machine still has the files. Whoever is logged in there can have
	// changed some since: one deleted in between may come back here.
	if errors.Is(err, store.ErrCorrupt) {
		l.damaged = true
		l.step = "store the damaged data again"
		again, repairErr := m.repair(ctx, l.remote, l.name, l.image)
		if repairErr != nil {
			return errors.Join(err, repairErr)
		}
		l.savedAgain, l.readBack = true, again.ReadBack
		l.saved, l.step = again.Saved(), "restore here"
		m.say("Restoring here again...")
		st, err = l.restore(ctx)
	}
	if err != nil {
		return err
	}
	if err := sameSnapshot(l.saved, st.Snapshot); err != nil {
		return err
	}
	if st.LeftOut > 0 {
		m.say("%s", LeftOut(l.name, st.LeftOut))
	}
	l.step = "hand over the secret files"
	if err := m.pushSecrets(ctx, a, l.secrets); err != nil {
		return err
	}
	l.step = "make sure of room for the lease here"
	if err := l.checkLeaseRoom(ctx); err != nil {
		return err
	}
	l.step = "move the lease"
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.moveLease(ctx)
}

func (l *toLocal) restore(ctx context.Context) (agent.Status, error) {
	if err := l.arriving.Restore(ctx, l.saved); err != nil {
		return agent.Status{}, err
	}
	return l.m.Home.Wait(ctx, containerName(l.name), l.arriving, "ready", restoreWait)
}

// leaseRoom is what has to be free on the disk of each replica here before the
// lease is touched. It is far more than a lease takes, as others write too.
const leaseRoom = 16 << 20

// checkLeaseRoom refuses to touch the lease if a disk here is as good as full. The
// restore can have done that: it writes as root, which may use the last of a disk
// that this user cannot.
func (l *toLocal) checkLeaseRoom(ctx context.Context) error {
	disks, err := l.m.Data.Disks(ctx)
	if err != nil {
		return err
	}
	for _, d := range disks {
		if d.Free < leaseRoom {
			return fmt.Errorf("%w for the lease in replica %q: %d bytes are free on its disk, and %d are needed",
				store.ErrNoSpace, d.Replicas[0], d.Free, leaseRoom)
		}
	}
	return nil
}

// moveLease writes that the session is here. A write that fails and cannot be
// taken back must not leave a lease that says local beside a session that lives
// on the host: `up` would start a second copy and `destroy` end the only good
// one. So if it reads local the move is finished, and if not the job is left
// stopped, with both copies alike. If it is only room that is missing, rollBack
// tries again without the container here.
func (l *toLocal) moveLease(ctx context.Context) error {
	m := l.m
	err := m.setLease(ctx, l.name, l.holder, "local")
	if err == nil || errors.Is(err, session.ErrLeased) {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	back := m.putBack(ctx, &patience{}, leaseRefusedOrNoRoom, l.name, l.holder, "local")
	if back == nil {
		return err
	}
	reads := m.reads(ctx, l.name)
	if reads == "local" {
		l.stuck = fmt.Errorf("the lease could not be put back to %s and reads local, so the move was completed instead. "+
			"A replica that missed the write may still name %s; `satchel up %s --take-over` then sets it right: %w",
			l.holder, l.holder, l.name, errors.Join(err, back))
		return nil
	}
	if noRoom(back) {
		l.owed = true
		return errors.Join(err, back)
	}
	return errors.Join(err, l.strand(reads, back))
}

// settle puts the lease back that moveLease could not for lack of room.
func (l *toLocal) settle(ctx context.Context, p *patience) error {
	m, refused := l.m, leaseRefused
	// If the container could not be removed, waiting frees nothing.
	if state, err := m.Runtime.State(ctx, containerName(l.name)); err != nil || state != (runtime.State{}) {
		refused = leaseRefusedOrNoRoom
	}
	if back := m.putBack(ctx, p, refused, l.name, l.holder, "local"); back != nil {
		return l.strand(m.reads(ctx, l.name), back)
	}
	return nil
}

// strand gives up on the lease, which reads as given.
func (l *toLocal) strand(reads string, back error) error {
	l.stranded = true
	return fmt.Errorf("the lease could not be written back and reads %s; replicas may disagree. "+
		"The session stays on %s with its job stopped, so that neither copy runs ahead of the other. Once the storage "+
		"works, run `satchel move %s --to local` again, which writes the lease to every replica. If that says the "+
		"lease is local already, `satchel up %s --take-over` starts the session here from the snapshot just saved, and `satchel "+
		"destroy %s` ends the rented machine: %w",
		reads, l.holder, l.name, l.name, l.instance, back)
}

// rollBack leaves the session on the rented machine. The container made here
// has been removed by Create.
func (l *toLocal) rollBack(ctx context.Context, cause error) error {
	m := l.m
	stopped := errors.Is(ctx.Err(), context.Canceled)
	ctx = context.WithoutCancel(ctx)
	p := &patience{}
	if stopped {
		m.say("Interrupted. Rolling back...")
	} else {
		m.say("The move failed (%s): %v\nRolling back...", l.step, cause)
	}
	if l.owed {
		if err := l.settle(ctx, p); err != nil {
			cause = errors.Join(cause, err)
		}
	}
	var failed []error
	if l.wasRunning && !l.stranded {
		if err := m.resume(ctx, p, l.remote); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", l.name, err))
		}
	}
	if l.arriving != nil {
		if err := m.forget(ctx, p, containerName(l.name)+incoming); err != nil {
			failed = append(failed, fmt.Errorf("delete the new tailnet device: %w", err))
		}
	}
	err := fmt.Errorf("move %q to this machine: %s: %w", l.name, l.step, cause)
	if stopped {
		err = fmt.Errorf("interrupted: move %q to this machine was stopped while it tried to %s: %w", l.name, l.step, cause)
	}
	if errors.Is(cause, store.ErrStorageLimit) {
		err = fmt.Errorf("%w\nThe work is safe on the rented machine, but could not be saved because a replica is "+
			"at its LimitGB. Raise limit_gb for that replica in the config (storage beyond your provider's free "+
			"allowance may cost money), then move again", err)
	}
	if l.damaged && errors.Is(cause, store.ErrCorrupt) {
		err = fmt.Errorf("%w\nData of the session is damaged in the storage. The files are still on the rented machine. %s", err,
			l.damageAdvice())
	}
	// The rented machine has no replica on its own disk, so it is one here.
	if noRoom(cause) {
		err = fmt.Errorf("%w\nFree some space on this machine, then move again", err)
	}
	m.say("The session is still on instance %s, which is still billing.", l.instance)
	if undone := errors.Join(failed...); undone != nil {
		return fmt.Errorf("%w\nThe rollback is not complete: %w", err, undone)
	}
	return err
}

// damageAdvice says what to do about damaged data that kept the session from
// being restored here.
func (l *toLocal) damageAdvice() string {
	const byHand = "copy the work home with scp before you end the machine"
	switch {
	case !l.savedAgain:
		return "It could not be stored again, for the reason above: move again once that is solved"
	case l.readBack == nil:
		return "The agent there cannot store it again, as it was started by an older satchel: " + byHand
	case l.readBack.Failed > 0:
		return "Not all of it could be stored again, as said above: once that is solved, move again, or " + byHand
	}
	return "It was stored again, but is damaged or gone once more. Someone who still has a key to the storage may be doing that: " +
		"replace the key, then move again, or " + byHand
}

// handOver ends the rented machine and makes the container here the session.
// Every step is tried: the lease has moved.
func (l *toLocal) handOver(ctx context.Context) error {
	m, name := l.m, containerName(l.name)
	p := &patience{}
	failed := []error{l.stuck}
	// First: the machine costs money for as long as it lasts, and nothing on it
	// is needed any more. One try now; more of them go on beside the rest, which
	// should not wait for them.
	destroyed := make(chan error, 1)
	first, cancel := context.WithTimeout(ctx, cleanupWait)
	destroy := func(ctx context.Context) error { return m.destroyLeased(ctx, l.instance, l.name) }
	err := destroy(first)
	cancel()
	switch {
	case err == nil:
		m.say("Instance %s is destroyed.", l.instance)
		m.ended(ctx, l.instance, "")
		destroyed <- nil
	case errors.Is(err, errNotOurs):
		m.say("WARNING: %v", err)
		destroyed <- err
	default:
		m.say("Could not destroy instance %s, trying again: %v", l.instance, err)
		go func() { destroyed <- m.destroyBy(ctx, l.instance, "", destroy) }()
	}
	// Through the name that only the container here has: the host may still have
	// the session's own.
	if l.wasRunning {
		if err := m.resume(ctx, p, l.arriving); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", l.name, err))
		}
	}
	deleted := errors.Join(m.forget(ctx, p, name), m.unplug(ctx, p, l.name, starts.Rented(l.instance, "")))

	// A rename to a name that the old device holds makes a third one, which
	// nothing looks for.
	if deleted != nil {
		failed = append(failed, keptName(name, deleted))
	} else if err := m.promote(ctx, p, l.name, "local"); err != nil {
		failed = append(failed, fmt.Errorf("give the session its name; it %s: %w", m.whereIs(ctx, l.name, "local"), err))
	}
	failed = append(failed, <-destroyed)
	if err := errors.Join(failed...); err != nil {
		return fmt.Errorf("the session has moved to this machine, but not everything was done: %w", err)
	}
	m.say("Session %q now runs on this machine.\nReach it with: ssh root@%s", l.name, name)
	return nil
}
