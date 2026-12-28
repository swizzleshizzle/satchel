package move

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"satchel/internal/backend"
	"satchel/internal/compat"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/proof"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

const (
	// roomToReturn is what has to be left on every capped replica, for saving
	// the work again on the way back.
	roomToReturn = 1_000_000_000
	// watchEvery is how often the rented machine is asked after.
	watchEvery = 10 * time.Second
	// offersGoStale is how long a search for machines holds.
	offersGoStale = 10 * time.Minute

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
	offers       []compute.Offer
	offer        compute.Offer // the one rented
	disk         int

	wasRunning, pauseTried, minted, unclear bool
	damaged                                 bool // the restore on the host failed on damaged data
	// leaseTried is that the lease write failed, maybe part way.
	leaseTried bool
	query      compute.Need
	saved      snapshot.Ref // the snapshot the host has to restore
	size       int64        // of its files, or -1 if that is not known
	instance   string       // "" if none is known to exist
	host       AgentAPI
}

// ToVast moves the session from this machine to a rented one.
func (m *Mover) ToVast(ctx context.Context, name string, q compute.Need) error {
	v := &toVast{m: m, name: name}
	if q.DiskGB == 0 {
		q.DiskGB = m.Cfg.DiskGB
	}
	v.disk = q.DiskGB
	if err := m.finishEarlier(ctx, name); err != nil {
		return err
	}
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

func (v *toVast) prepare(ctx context.Context, q compute.Need) error {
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
	if state.Status == "paused" {
		return fmt.Errorf("the container %s is paused, as a move that was cut off leaves it: `satchel up %s` "+
			"sets it going again", container, v.name)
	}
	if state.Status != "running" {
		return fmt.Errorf("the container %s is not running: `satchel up %s` starts a session", container, v.name)
	}
	v.image = state.Image
	if v.replicas, _, err = m.Home.Replicas(); err != nil {
		return err
	}
	if len(HostReplicas(v.replicas)) == 0 {
		return errors.New("a rented machine cannot reach a local replica: add an s3 or azure-blob replica to the config")
	}
	for _, r := range HostReplicas(v.replicas) {
		if backend.LendsKey(r) {
			m.say("WARNING: the rented machine gets your own key for the replica %q, as satchel knows of no temporary keys "+
				"there. Its owner could keep the key: replace it after the rental", r.Name)
		}
	}
	m.say("Asking the session about its GPU...")
	home, err := m.locate(ctx, v.name, "local")
	if err != nil {
		return err
	}
	if v.facts, err = m.facts(ctx, home); err != nil {
		return err
	}
	// Only to see that they can be moved; they are read again once the job has
	// stopped.
	if _, err := m.readSecrets(ctx, v.name); err != nil {
		return err
	}
	v.query = q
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

// HostReplicas is what a rented machine is told of: never a local replica.
func HostReplicas(all []config.ReplicaConfig) []config.ReplicaConfig {
	return slices.DeleteFunc(slices.Clone(all), func(r config.ReplicaConfig) bool { return !r.Remote() })
}

func (v *toVast) upToLease(ctx context.Context) error {
	m, container := v.m, containerName(v.name)
	home := m.Agents(container, "local")
	var err error

	// The agent keeps the storage limits it was last given.
	v.step = "tell the session here today's settings"
	mounts, err := m.Runtime.Binds(ctx, container)
	if err != nil {
		return err
	}
	replicas, changed := ContainerReplicas(m.Cfg.Replicas, mounts)
	if changed {
		m.say(ReplicasChanged)
	}
	settings := m.settings(v.name, v.keys, v.image, "local", replicas)
	if err := m.retry(ctx, func() error { return home.Configure(ctx, settings) }); err != nil {
		return err
	}
	v.step = "stop the job"
	if v.wasRunning, err = m.stopJob(ctx, v.name, home); err != nil {
		return err
	}
	v.step = "save the session"
	saving := m.now()
	if v.saved, err = m.save(ctx, home, v.name, v.image); err != nil {
		return err
	}
	// Offers come and go, and their prices with them.
	if m.now().Sub(saving) > offersGoStale {
		v.step = "search for a machine again"
		if v.offers, err = m.offers(ctx, v.query, v.facts); err != nil {
			return err
		}
	}
	v.step = "check that the session fits on the disk to rent"
	v.size = -1
	// Whatever is wrong with the snapshot, the restore will tell.
	if saved, err := m.Data.Confirmed(ctx, v.name); err == nil {
		v.size = saved.Size
	}
	// Only what is sure to fail: how much the image takes beside it is not known,
	// nor whether Vast counts a GB as 1000 MB or 1024.
	if least := (v.size + 1<<30 - 1) >> 30; least > int64(v.disk) {
		return fmt.Errorf("the session's files take %.1f GB, and the machine would have a disk of %d GB: set disk_gb in the "+
			"config, or --disk, to more than %d, as the image needs room too", float64(v.size)/1e9, v.disk, least)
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
	if err := v.watched(ctx, func(ctx context.Context) error { return v.setUpHost(ctx, secrets) }); err != nil {
		return err
	}
	v.step = "move the lease"
	if err := ctx.Err(); err != nil {
		return err
	}
	err = m.setLease(ctx, v.name, "local", v.holder())
	// A refusal wrote nothing.
	v.leaseTried = err != nil && !errors.Is(err, session.ErrLeased)
	return err
}

// holder is the rented machine as the lease names it.
func (v *toVast) holder() string { return compute.Holder(v.instance) }

// setUpHost brings the session onto the rented machine.
func (v *toVast) setUpHost(ctx context.Context, secrets secretFiles) error {
	m := v.m
	v.step = "start the rented machine"
	v.host = m.Agents(containerName(v.name)+incoming, v.holder())
	m.say("Waiting for the rented machine to start and join the tailnet (up to %.0f minutes)...", idleWait.Minutes())
	if _, err := v.host.WaitState(ctx, "idle", idleWait); err != nil {
		return err
	}
	v.step = "configure the rented machine"
	settings := m.settings(v.name, v.keys, v.image, v.holder(), HostReplicas(v.replicas))
	if err := m.retry(ctx, func() error { return v.host.Configure(ctx, settings) }); err != nil {
		return err
	}
	v.step = "restore on the rented machine"
	m.say("Restoring on the rented machine...")
	if err := v.host.Restore(ctx, v.saved); err != nil {
		return err
	}
	st, err := v.host.WaitState(ctx, "ready", restoreWait)
	v.damaged = errors.Is(err, store.ErrCorrupt)
	if err != nil {
		return err
	}
	if err := sameSnapshot(v.saved, st.Snapshot); err != nil {
		return err
	}
	// After the restore, which cannot replace a folder that has become a link by
	// a secret being put in it.
	v.step = "hand over the secret files"
	return m.pushSecrets(ctx, v.host, secrets)
}

// rent makes what the machine is started with, and rents one.
func (v *toVast) rent(ctx context.Context) error {
	m := v.m
	// A node left by an earlier move would push this one to another name.
	if err := m.Mesh.DeleteDeviceByHostname(ctx, containerName(v.name)+incoming); err != nil {
		return err
	}
	key, err := m.Mesh.SessionKey(ctx, agentKeyLifetime)
	if err != nil {
		return err
	}
	m.hide(key)
	v.minted = true
	m.say("Making satchel available to the rented machine...")
	program, err := m.Program(ctx)
	if err != nil {
		return err
	}
	m.hide(program.URL)
	// Noted before there is a machine: what it runs on is added once it is known.
	secret := proof.New()
	m.hide(string(secret))
	if err := m.Starts.Add(v.name, starts.Start{ID: v.label, Secret: secret}); err != nil {
		return err
	}
	// Nothing long-lived: what the host needs besides goes over the tailnet.
	return m.rentFirst(ctx, v, v.offers, compute.Machine{
		Image: v.image, DiskGB: v.disk, Label: v.label, Script: compute.StartScript(program.Sum),
		Env: map[string]string{
			compute.EnvBinURL: program.URL, compute.EnvAuthKey: key,
			compute.EnvSession: v.name, compute.EnvHostname: containerName(v.name) + incoming, proof.Env: string(secret),
		},
	}, v.size)
}

// watched runs what needs the rented machine, and ends it as soon as Vast says
// that the machine is gone or will not run.
func (v *toVast) watched(ctx context.Context, use func(ctx context.Context) error) error {
	m := v.m
	ctx, cancel := context.WithCancelCause(ctx)
	var dead error
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for m.sleep(ctx, watchEvery) == nil && ctx.Err() == nil {
			// Any other failure says nothing: the waits have their own limits.
			switch in, err := m.Provider.Get(ctx, v.instance); {
			case errors.Is(err, compute.ErrNoInstance):
				dead = err
			case err == nil && in.Dead:
				dead = fmt.Errorf("instance %s is %s, so it cannot be used", v.instance, in.Status)
			default:
				continue
			}
			cancel(dead)
			return
		}
	}()
	err := use(ctx)
	cancel(nil)
	<-watched
	if dead != nil {
		return dead
	}
	return err
}

// handOver makes the host the session. Every step is tried: none can undo the
// move any more.
func (v *toVast) handOver(ctx context.Context) error {
	m, name := v.m, containerName(v.name)
	p := &patience{}
	var failed []error
	// First, and before the rename, while no other machine can have the name
	// asked for.
	if v.wasRunning {
		if err := m.resume(ctx, p, v.host); err != nil {
			failed = append(failed, fmt.Errorf("start the job again (`satchel run %s` does it): %w", v.name, err))
		}
	}
	// Only for a warning, so it is not waited for.
	host, hostErr := m.facts(ctx, v.host)
	deleted := errors.Join(m.forget(ctx, p, name), m.unplug(ctx, p, v.name, starts.Here))
	if err := m.Runtime.Remove(ctx, name); err != nil {
		failed = append(failed, fmt.Errorf("remove the old, paused container (do it yourself with `%s rm -f %s`): %w",
			m.docker(), name, err))
	} else if err := m.Starts.Retire(ctx, v.name, m.Mesh.DeleteDevice, starts.Here); err != nil {
		failed = append(failed, err)
	}
	// A rename to a name that the old device holds makes a third one, which
	// nothing looks for.
	if deleted != nil {
		failed = append(failed, keptName(name, deleted))
	} else if err := m.promote(ctx, p, v.name, v.holder()); err != nil {
		failed = append(failed, fmt.Errorf("give the host its name; it %s: %w", m.whereIs(ctx, v.name, v.holder()), err))
	}
	if hostErr != nil {
		m.say("WARNING: could not compare the host's CPU with this machine's: %v", hostErr)
	} else {
		m.warnCPU(host)
	}
	if len(failed) > 0 {
		return fmt.Errorf("the session has moved to instance %s, which is billing, but not everything was done: %w",
			v.instance, errors.Join(failed...))
	}
	m.say("Session %q now runs on instance %s (%s, $%.3f/hr), billing until you move it back with "+
		"`satchel move %s --to local`.\nReach it with: ssh root@%s", v.name, v.instance, v.offer.GPUName, v.offer.DPH, v.name, name)
	return nil
}
