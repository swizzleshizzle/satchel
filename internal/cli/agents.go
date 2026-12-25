package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"satchel/internal/agent"
	"satchel/internal/move"
	"satchel/internal/snapshot"
)

// find waits, for at most within, for the agent of the copy that holder has,
// under either name a session's agent may have. See move.Find.
func (h home) find(ctx context.Context, agents func(hostname string) sessionAgent, name, holder string,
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
func (h home) adopt(ctx context.Context, agents func(hostname string) sessionAgent, name, holder string) error {
	fmt.Fprintln(h.errOut, "The session was never given its name on the tailnet; doing that now...")
	if err := move.Adopt(ctx, agents, name, holder, h.forget); err != nil {
		return fmt.Errorf("give the session its name (the agent answers as %s-incoming until then): %w",
			containerName(name), err)
	}
	return nil
}

// refresh tells an agent today's settings before it is asked to save: it keeps
// the storage limits it was last given.
func (h home) refresh(ctx context.Context, a sessionAgent, name, holder string) error {
	d, err := h.domain(name)
	if err != nil {
		return err
	}
	replicas, _, err := h.replicas()
	if err != nil {
		return err
	}
	var image string
	if holder == "local" {
		state, err := h.containers.State(ctx, containerName(name))
		if err != nil {
			return err
		}
		image = state.Image
	} else {
		replicas = move.HostReplicas(h.config.Replicas)
	}
	if image == "" {
		m, err := snapshot.LatestManifest(ctx, h.store, d, name)
		// Never saved, so there is nothing to say which image it was made from.
		if errors.Is(err, snapshot.ErrNoSnapshot) {
			return nil
		}
		if err != nil {
			return err
		}
		image = m.BaseImage
	}
	settings := h.settings(name, d, image, false, replicas)
	settings.Holder = holder
	return a.Configure(ctx, settings)
}
