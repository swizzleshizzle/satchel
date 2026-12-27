package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"satchel/internal/agent"
	"satchel/internal/config"
	"satchel/internal/move"
	"satchel/internal/snapshot"
)

// find waits, for at most within, for the agent of the copy that holder has,
// under either name a session's agent may have. See move.Find.
func (h home) find(ctx context.Context, agents func(hostname, holder string) sessionAgent, name, holder string,
	within time.Duration) (sessionAgent, string, agent.Status, error) {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	for {
		a, hostname, st, err := move.Find(ctx, agents, name, holder)
		if err == nil {
			return a, hostname, st, nil
		}
		select {
		case <-ctx.Done():
			return nil, "", agent.Status{}, err
		case <-time.After(h.retryEvery):
		}
	}
}

// adopt makes up for the promote that a move could not do. The session's lock
// must be held: the other name is also the one a running move's new agent has.
func (h home) adopt(ctx context.Context, agents func(hostname, holder string) sessionAgent, name, holder string) error {
	fmt.Fprintln(h.errOut, "The session was never given its name on the tailnet; doing that now...")
	if err := move.Adopt(ctx, agents, name, holder, h.forget); err != nil {
		return fmt.Errorf("give the session its name (the agent answers as %s-incoming until then): %w",
			containerName(name), err)
	}
	return nil
}

// refresh tells an agent today's settings before it is asked to save: it keeps
// the storage limits it was last given.
func (h home) refresh(ctx context.Context, a sessionAgent, name, holder string) (image string, err error) {
	d, err := h.domain(name)
	if err != nil {
		return "", err
	}
	var replicas []config.ReplicaConfig
	if holder == "local" {
		state, err := h.containers.State(ctx, containerName(name))
		if err != nil {
			return "", err
		}
		image = state.Image
		if state.Status == "" {
			return "", nil
		}
		if replicas, err = h.asMade(ctx, name); err != nil {
			return "", err
		}
	} else {
		replicas = move.HostReplicas(h.config.Replicas)
	}
	if image == "" {
		look, err := h.book.Look(ctx, name)
		// Never saved, so there is nothing to say which image it was made from.
		if errors.Is(err, snapshot.ErrNoSnapshot) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		if image = look.Image; image == "" {
			m, _, err := snapshot.ReadManifest(ctx, h.store, d, name, look.Snapshot)
			if err != nil {
				return "", err
			}
			image = m.BaseImage
		}
	}
	settings := h.settings(name, d, image, false, replicas)
	settings.Holder = holder
	return image, a.Configure(ctx, settings)
}

// asMade is the replicas for the agent of a container that is here already.
func (h home) asMade(ctx context.Context, name string) ([]config.ReplicaConfig, error) {
	mounts, err := h.containers.Binds(ctx, containerName(name))
	if err != nil {
		return nil, err
	}
	for _, m := range mounts {
		// docker would make an empty folder of one that is not there, which may
		// be a disk that is not attached.
		if !strings.HasPrefix(m.Target, move.ReplicaTarget) {
			continue
		}
		if _, err := os.Stat(m.Source); err != nil {
			return nil, fmt.Errorf("the replica folder %s, which the container was made with, is not available: %w",
				m.Source, err)
		}
	}
	replicas, changed := move.ContainerReplicas(h.config.Replicas, mounts)
	if changed {
		fmt.Fprintln(h.errOut, move.ReplicasChanged)
	}
	return replicas, nil
}

// undoneDir is where moves note what a rollback could not get done.
func (h home) undoneDir() string { return filepath.Join(h.dir, "undone") }

// unfinished reports a rollback that is still to be finished, with the container
// here as the session. A note without a container is dropped: later it could end
// a machine that the user went on working on. The session's lock must be held.
func (h home) unfinished(ctx context.Context, name string) (bool, error) {
	_, noted, err := move.ReadUndone(h.undoneDir(), name)
	if err != nil || !noted {
		return false, err
	}
	state, err := h.containers.State(ctx, containerName(name))
	if err == nil && state.Status == "" {
		h.finish(ctx, name)
	}
	return err == nil && state.Status != "", err
}

// finish does what a rollback still owes; the session's lock must be held. The
// command that called goes on whether or not it succeeds.
func (h home) finish(ctx context.Context, name string) {
	if err := h.mover().Finish(ctx, name); err != nil {
		fmt.Fprintln(h.errOut, "WARNING:", err)
	}
}

// sweep clears up after rented machines of the session that are gone. It is beside
// what the command is for, so it takes a few seconds at most. The session's lock
// must be held.
func (h home) sweep(ctx context.Context, name string) {
	if ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, straysWait)
	defer cancel()
	h.mover().Sweep(ctx, name)
}

// mover is a Mover that can clear up, but not move.
func (h home) mover() *move.Mover {
	return &move.Mover{
		Runtime: h.containers, Provider: h.rentals, Leases: move.Stored{Store: h.store, Domain: h.domain}, Mesh: h.tailnet,
		Starts: h.starts, Cfg: h.config, Log: h.errOut, UndoneDir: h.undoneDir(),
	}
}
