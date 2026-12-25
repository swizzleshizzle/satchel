package move

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"satchel/internal/compat"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/provider/vast"
)

const (
	// roomToReturn is what has to be left on every capped replica, for saving
	// the work again on the way back.
	roomToReturn = 1_000_000_000
	// watchEvery is how often a starting machine is asked after.
	watchEvery = 10 * time.Second

	movedNote = "Changes made on %s after this point will not move. " +
		"Only the job started with 'satchel run' restarts after the move."
)

// toVast is one move to a rented machine, with what has to be undone if it
// fails.
type toVast struct {
	m            *Mover
	name, step   string
	keys         crypt.Domain
	image, label string
	replicas     []config.ReplicaConfig // as the home agent has them
	facts        compat.Facts
	offers       []vast.Offer
	offer        vast.Offer // the one rented
	disk         int

	wasRunning, pauseTried, minted, unclear bool
	instance                                int64 // 0 if none is known to exist
	host                                    AgentAPI
}

// ToVast moves the session from this machine to a rented one.
func (m *Mover) ToVast(ctx context.Context, name string, q vast.Query) error {
	v := &toVast{m: m, name: name}
	if q.DiskGB == 0 {
		q.DiskGB = m.Cfg.DiskGB
	}
	v.disk = q.DiskGB
	// Nothing is touched until it is as sure as can be that the move can work.
	if err := v.prepare(ctx, q); err != nil {
		return m.clean(fmt.Errorf("nothing was changed: %w", err))
	}
	m.say(movedNote, "this machine")
	if err := v.upToLease(ctx); err != nil {
		return m.clean(v.rollBack(ctx, err))
	}
	// The host has the live copy now, so a Ctrl-C must not leave this half done.
	return m.clean(v.handOver(context.WithoutCancel(ctx)))
}

func (v *toVast) prepare(ctx context.Context, q vast.Query) error {
	m := v.m
	var err error
	if v.keys, err = m.Data.Keys(v.name); err != nil {
		return err
	}
	l, err := m.Leases.Get(ctx, v.name)
	if err != nil {
		return err
	}
	if l.Holder != "local" {
		return fmt.Errorf("session %q is running on %s, not on this machine", v.name, l.Holder)
	}
	container := containerName(v.name)
	state, err := m.Runtime.State(ctx, container)
	if err != nil {
		return err
	}
	if state.Status != "running" {
		return fmt.Errorf("the container %s is not running: `satchel up %s` starts a session", container, v.name)
	}
	v.image = state.Image
	if v.replicas, _, err = m.Home.Replicas(); err != nil {
		return err
	}
	if len(hostReplicas(v.replicas)) == 0 {
		return errors.New("a rented machine cannot reach a local replica: add an s3 replica to the config")
	}
	m.say("Asking the session about its GPU...")
	if v.facts, err = m.facts(ctx, m.Agents(container)); err != nil {
		return err
	}
	if v.offers, err = m.offers(ctx, q, v.facts); err != nil {
		return err
	}
	room, err := m.Data.Room(ctx)
	if err != nil {
		return err
	}
	if room < roomToReturn {
		return fmt.Errorf("a replica has only %.1f GB left, and saving the work again on the way back needs "+
			"at least %.0f GB: raise limit_gb in the config", float64(room)/1e9, float64(roomToReturn)/1e9)
	}
	v.label, err = newLabel(v.name)
	return err
}

// hostReplicas is what a rented machine is told of: never a local replica.
func hostReplicas(all []config.ReplicaConfig) []config.ReplicaConfig {
	return slices.DeleteFunc(slices.Clone(all), func(r config.ReplicaConfig) bool { return r.Kind != "s3" })
}

func (v *toVast) upToLease(ctx context.Context) error {
	m, container := v.m, containerName(v.name)
	home := m.Agents(container)
	var err error

	v.step = "stop the job"
	if v.wasRunning, err = m.stopJob(ctx, home); err != nil {
		return err
	}
	v.step = "save the session"
	if err := m.save(ctx, home); err != nil {
		return err
	}
	v.step = "read the secret files"
	secrets, err := m.keepSecrets(ctx, v.name)
	if err != nil {
		return err
	}
	v.step = "pause the container here"
	v.pauseTried = true
	if err := m.Runtime.Pause(ctx, container); err != nil {
		return err
	}

	v.step = "rent a machine"
	if err := v.rent(ctx); err != nil {
		return err
	}

	v.step = "start the rented machine"
	v.host = m.Agents(container + incoming)
	if err := v.waitForHost(ctx); err != nil {
		return err
	}
	v.step = "configure the rented machine"
	settings := m.settings(v.name, v.keys, v.image, hostReplicas(v.replicas))
	if err := m.retry(ctx, func() error { return v.host.Configure(ctx, settings) }); err != nil {
		return err
	}
	v.step = "restore on the rented machine"
	m.say("Restoring on the rented machine...")
	if err := v.host.Restore(ctx); err != nil {
		return err
	}
	if _, err := v.host.WaitState(ctx, "ready", restoreWait); err != nil {
		return err
	}
	// After the restore, which cannot replace a folder that has become a link by
	// a secret being put in it.
	v.step = "hand over the secret files"
	if err := m.pushSecrets(ctx, v.host, secrets); err != nil {
		return err
	}
	v.step = "move the lease"
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.setLease(ctx, v.name, "local", fmt.Sprintf("vast:%d", v.instance))
}

// rent makes what the machine is started with, and rents one.
func (v *toVast) rent(ctx context.Context) error {
	m := v.m
	// A node left by an earlier move would push this one to another name.
	if err := m.Mesh.DeleteDeviceByHostname(ctx, containerName(v.name)+incoming); err != nil {
		return err
	}
	key, err := m.Mesh.MintKey(ctx, []string{"tag:satchel"}, agentKeyLifetime)
	if err != nil {
		return err
	}
	m.hide(key)
	v.minted = true
	m.say("Making satchel available to the rented machine...")
	url, err := m.BinURL(ctx)
	if err != nil {
		return err
	}
	m.hide(url)
	size := int64(-1)
	// Only for the estimate of what the traffic will cost.
	if saved, err := m.Data.Latest(ctx, v.name); err == nil {
		size = saved.Size
	}
	// Nothing long-lived: what the host needs besides goes over the tailnet.
	return m.rentFirst(ctx, v, v.offers, vast.CreateRequest{
		Image: v.image, DiskGB: v.disk, Label: v.label, Onstart: vast.Onstart(),
		Env: map[string]string{
			"SATCHEL_BIN_URL": url, "TS_AUTHKEY": key,
			"SATCHEL_SESSION": v.name, "SATCHEL_HOSTNAME": containerName(v.name) + incoming,
		},
	}, size)
}

// waitForHost waits for the new agent, and gives up as soon as Vast says that
// the machine will not start.
func (v *toVast) waitForHost(ctx context.Context) error {
	m := v.m
	m.say("Waiting for the rented machine to start and join the tailnet (up to %.0f minutes)...", idleWait.Minutes())
	ctx, cancel := context.WithCancelCause(ctx)
	var dead error
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for m.sleep(ctx, watchEvery) == nil && ctx.Err() == nil {
			// Any other failure says nothing: the wait has its own limit.
			switch in, err := m.Provider.Get(ctx, v.instance); {
			case errors.Is(err, vast.ErrNoInstance):
				dead = err
			case err == nil && in.Dead():
				dead = fmt.Errorf("instance %d is %s, so it will not start", v.instance, in.Status)
			default:
				continue
			}
			cancel(dead)
			return
		}
	}()
	_, err := v.host.WaitState(ctx, "idle", idleWait)
	cancel(nil)
	<-watched
	if err != nil && dead != nil {
		return dead
	}
	return err
}

// handOver makes the host the session. Every step is tried: none can undo the
// move any more.
func (v *toVast) handOver(ctx context.Context) error {
	m, name := v.m, containerName(v.name)
	host, hostErr := m.facts(ctx, v.host)

	deleted := m.Mesh.DeleteDeviceByHostname(ctx, name)
	var failed []error
	if err := m.Runtime.Remove(ctx, name); err != nil {
		failed = append(failed, fmt.Errorf("remove the old, paused container (do it yourself with `%s rm -f %s`): %w",
			m.docker(), name, err))
	}
	if deleted != nil {
		if err := m.Mesh.DeleteDeviceByHostname(ctx, name); err != nil {
			failed = append(failed, fmt.Errorf("delete the old tailnet device: %w", err))
		}
	}
	m.say("Giving the session its name on the tailnet...")
	hostname := name
	if err := v.host.Promote(ctx, name); err != nil {
		hostname = name + incoming
		failed = append(failed, fmt.Errorf("give the host its name: %w", err))
	}
	if v.wasRunning {
		if err := m.resume(ctx, v.host); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", v.name, err))
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("the session has moved to instance %d, which is billing and answers as %s, "+
			"but not everything was done: %w", v.instance, hostname, errors.Join(failed...))
	}
	if hostErr != nil {
		m.say("WARNING: could not compare the host's CPU with this machine's: %v", hostErr)
	} else {
		m.warnCPU(host)
	}
	m.say("Session %q now runs on instance %d (%s, $%.3f/hr), billing until you move it back with "+
		"`satchel move %s --to local`.\nReach it with: ssh root@%s", v.name, v.instance, v.offer.GPUName, v.offer.DPH, v.name, name)
	return nil
}
