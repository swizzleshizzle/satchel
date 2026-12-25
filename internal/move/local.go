package move

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/runtime"
	"satchel/internal/store"
)

// toLocal is one move from a rented machine to this one.
type toLocal struct {
	m                *Mover
	name, step       string
	keys             crypt.Domain
	holder, image    string
	instance         int64
	replicas         []config.ReplicaConfig
	mounts           []runtime.Mount
	secrets          secretFiles
	wasRunning       bool
	remote, arriving AgentAPI
}

// ToLocal moves the session from its rented machine to this one. Until the lease
// has moved, the rented machine stays as it is.
func (m *Mover) ToLocal(ctx context.Context, name string) error {
	l := &toLocal{m: m, name: name}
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
	number, rented := strings.CutPrefix(lease.Holder, "vast:")
	if !rented {
		return fmt.Errorf("session %q is not on a rented machine: its lease says %s", l.name, lease.Holder)
	}
	l.holder = lease.Holder
	if l.instance, err = strconv.ParseInt(number, 10, 64); err != nil {
		return fmt.Errorf("the lease of %q: %w", l.name, err)
	}
	// It may hold work that is nowhere else.
	switch state, err := m.Runtime.State(ctx, container); {
	case err != nil:
		return err
	case state != (runtime.State{}):
		return fmt.Errorf("the container %s already exists here (%s), and a move never removes one it did not make: "+
			"see what it holds, then remove it with `%s rm -f %s`", container, state.Status, m.docker(), container)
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
	if l.secrets, err = m.cachedSecrets(l.name); err != nil {
		return err
	}
	l.remote = m.Agents(container)
	m.say("Asking the rented machine about itself...")
	host, err := m.facts(ctx, l.remote)
	if err != nil {
		return err
	}
	m.warnCPU(host)
	return nil
}

// trustedImage is the image of the latest snapshot, which a rented host may have
// written, so it has to be one the user named.
func (l *toLocal) trustedImage(ctx context.Context) (string, error) {
	saved, err := l.m.Data.Latest(ctx, l.name)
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
	if l.wasRunning, err = m.stopJob(ctx, l.remote); err != nil {
		return err
	}
	l.step = "save the session"
	if err := m.save(ctx, l.remote); err != nil {
		return err
	}
	switch image, err := l.trustedImage(ctx); {
	case err != nil:
		return err
	case image != l.image:
		return fmt.Errorf("the new snapshot names another image than the one before: %q", image)
	}
	l.step = "start the session here"
	l.arriving = m.Agents(container + incoming)
	// The lease moves within setUp, so that the container is removed if it does not.
	return m.Home.Create(ctx, l.name, container+incoming, l.image, l.mounts, func() error {
		return l.setUp(ctx)
	})
}

func (l *toLocal) setUp(ctx context.Context) error {
	m, container, a := l.m, containerName(l.name), l.arriving
	l.step = "wait for the agent here"
	m.say("Waiting for the agent here...")
	if _, err := m.Home.Wait(ctx, container, a, "idle", idleWait); err != nil {
		return err
	}
	l.step = "configure the session here"
	settings := m.settings(l.name, l.keys, l.image, l.replicas)
	if err := m.retry(ctx, func() error { return a.Configure(ctx, settings) }); err != nil {
		return err
	}
	l.step = "restore here"
	m.say("Restoring here...")
	if err := a.Restore(ctx); err != nil {
		return err
	}
	if _, err := m.Home.Wait(ctx, container, a, "ready", restoreWait); err != nil {
		return err
	}
	l.step = "hand over the secret files"
	if err := m.pushSecrets(ctx, a, l.secrets); err != nil {
		return err
	}
	l.step = "move the lease"
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.setLease(ctx, l.name, l.holder, "local")
}

// rollBack leaves the session on the rented machine. The container made here
// has been removed by Create.
func (l *toLocal) rollBack(ctx context.Context, cause error) error {
	m := l.m
	ctx = context.WithoutCancel(ctx)
	m.say("The move failed (%s): %v\nRolling back...", l.step, cause)
	var failed []error
	if l.arriving != nil {
		if err := m.Mesh.DeleteDeviceByHostname(ctx, containerName(l.name)+incoming); err != nil {
			failed = append(failed, fmt.Errorf("delete the new tailnet device: %w", err))
		}
	}
	if l.wasRunning {
		if err := m.resume(ctx, l.remote); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", l.name, err))
		}
	}
	err := fmt.Errorf("move %q to this machine: %s: %w", l.name, l.step, cause)
	if errors.Is(cause, store.ErrStorageLimit) {
		err = fmt.Errorf("%w\nThe work is safe on the rented machine, but could not be saved because a replica is "+
			"at its LimitGB. Raise limit_gb for that replica in the config (storage beyond your provider's free "+
			"allowance may cost money), then move again", err)
	}
	m.say("The session is still on instance %d, which is still billing.", l.instance)
	if undone := errors.Join(failed...); undone != nil {
		return fmt.Errorf("%w\nThe rollback is not complete: %w", err, undone)
	}
	return err
}

// handOver ends the rented machine and makes the container here the session.
// Every step is tried: the lease has moved.
func (l *toLocal) handOver(ctx context.Context) error {
	m, name := l.m, containerName(l.name)
	var failed []error
	deleted := m.Mesh.DeleteDeviceByHostname(ctx, name)

	// One try now. More of them go on beside the rest, which the job should not
	// wait for.
	destroyed := make(chan error, 1)
	first, cancel := context.WithTimeout(ctx, cleanupWait)
	err := m.Provider.Destroy(first, l.instance)
	cancel()
	if err != nil {
		m.say("Could not destroy instance %d, trying again: %v", l.instance, err)
		go func() { destroyed <- m.destroy(ctx, l.instance) }()
	} else {
		m.say("Instance %d is destroyed.", l.instance)
		destroyed <- nil
	}

	if deleted != nil {
		if err := m.Mesh.DeleteDeviceByHostname(ctx, name); err != nil {
			failed = append(failed, fmt.Errorf("delete the rented machine's tailnet device: %w", err))
		}
	}
	m.say("Giving the session its name on the tailnet...")
	hostname := name
	if err := l.arriving.Promote(ctx, name); err != nil {
		hostname = name + incoming
		failed = append(failed, fmt.Errorf("give the session its name: %w", err))
	}
	if l.wasRunning {
		if err := m.resume(ctx, l.arriving); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", l.name, err))
		}
	}
	failed = append(failed, <-destroyed)
	if err := errors.Join(failed...); err != nil {
		return fmt.Errorf("the session has moved to this machine and answers as %s, but not everything was done: %w",
			hostname, err)
	}
	m.say("Session %q now runs on this machine.\nReach it with: ssh root@%s", l.name, name)
	return nil
}
