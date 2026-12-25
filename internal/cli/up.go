package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
)

func newUpCmd() *cobra.Command {
	var takeOver bool
	var image string
	cmd := &cobra.Command{
		Use:   "up <name>",
		Short: "Start a session here again, from its stopped container or its latest snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: onHome("up", func(cmd *cobra.Command, h home, args []string) error {
			return runUp(cmd.Context(), h, args[0], takeOver, image)
		}),
	}
	cmd.Flags().BoolVar(&takeOver, "take-over", false,
		"write a new lease for a session that has none; only if no other machine runs it")
	cmd.Flags().StringVar(&image, "image", "",
		"the image the session was made from, if it is not the configured base_image")
	return cmd
}

// runUp never replaces or removes a container that it did not make.
func runUp(ctx context.Context, h home, name string, takeOver bool, image string) error {
	if image != "" {
		if err := runtime.CheckImage(image); err != nil {
			return err
		}
	}
	d, err := h.domain(name) // checks the name
	if err != nil {
		return err
	}
	unlock, err := h.lock(name)
	if err != nil {
		return err
	}
	defer unlock()
	leased := true
	switch l, err := session.GetLease(ctx, h.store, d, name); {
	case errors.Is(err, backend.ErrNotFound):
		leased = false
		if !takeOver {
			return fmt.Errorf("session %q has no lease, so where it runs is unknown. If no other machine runs it, "+
				"use `satchel up %s --take-over`", name, name)
		}
	case err != nil:
		return err
	case l.Holder != "local":
		return fmt.Errorf("session %q is running on %s", name, l.Holder)
	}
	takeLease := func() error {
		if leased {
			return nil
		}
		return session.SetLease(ctx, h.store, d, session.Lease{Session: name, Holder: "local"}, "")
	}

	state, err := h.containers.State(ctx, containerName(name))
	if err != nil {
		return err
	}
	switch state.Status {
	case "":
		return h.upFresh(ctx, name, image, d, takeLease)
	case "exited", "created":
		return h.upStopped(ctx, name, d, state, takeLease)
	case "running":
		return fmt.Errorf("session %q is already running here. If it never became ready, as after a start by hand or "+
			"an `up` that was interrupted, stop it with `%s stop %s`, then run `satchel up %s` again",
			name, h.docker(), containerName(name), name)
	case "paused":
		// A move pauses it while another copy starts, so resuming it is not
		// advised.
		return fmt.Errorf("the container %s is paused, which a move does while it runs, so it is left alone", containerName(name))
	default:
		return fmt.Errorf("the container %s is %s, so it is left alone", containerName(name), state.Status)
	}
}

// upFresh restores the latest snapshot into a new container.
func (h home) upFresh(ctx context.Context, name, image string, d crypt.Domain, takeLease func() error) error {
	m, err := snapshot.LatestManifest(ctx, h.store, d, name)
	if errors.Is(err, snapshot.ErrNoSnapshot) {
		return fmt.Errorf("%w, and there is no container here: start it with `satchel new %s`", err, name)
	}
	if err != nil {
		return err
	}
	if err := runtime.TrustImage(m.BaseImage, h.config.BaseImage, image); err != nil {
		return err
	}
	replicas, mounts, err := h.replicas()
	if err != nil {
		return err
	}
	if err := h.checkBinary(); err != nil {
		return err
	}
	// The snapshot holds only what differs from the image it was made from.
	if err := h.checkImage(ctx, m.BaseImage); err != nil {
		return err
	}
	agents, done, err := h.connect(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err := takeLease(); err != nil {
		return err
	}
	err = h.create(ctx, name, containerName(name), m.BaseImage, mounts, func() error {
		a := agents(containerName(name))
		fmt.Fprintln(h.out, "Waiting for the agent...")
		if _, err := h.waitAgent(ctx, containerName(name), a, "idle", idleWait); err != nil {
			return err
		}
		if err := a.Configure(ctx, h.settings(name, d, m.BaseImage, false, replicas)); err != nil {
			return err
		}
		fmt.Fprintf(h.out, "Restoring snapshot %s...\n", m.ID)
		if err := a.Restore(ctx); err != nil {
			return err
		}
		_, err := h.waitAgent(ctx, containerName(name), a, "ready", restoreWait)
		return err
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(h.out, "Restored snapshot %s into a new container.\nReady: ssh root@%s\n", m.ID, containerName(name))
	return nil
}

// upStopped starts a stopped container again. What is in it is newer than any
// snapshot, so nothing is restored.
func (h home) upStopped(ctx context.Context, name string, d crypt.Domain, state runtime.State, takeLease func() error) (err error) {
	container := containerName(name)
	replicas, _, err := h.replicas()
	if err != nil {
		return err
	}
	agents, done, err := h.connect(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err := takeLease(); err != nil {
		return err
	}
	// Looked at again: another `up` may have started it while this one joined.
	switch now, err := h.containers.State(ctx, container); {
	case err != nil:
		return err
	case now.Status != state.Status:
		return fmt.Errorf("the container %s is %q now and was %q a moment ago, so it is left alone", container, now.Status, state.Status)
	}
	// Before the start: the agent joins by itself if its old key still works.
	if err := h.forget(ctx, container); err != nil {
		return err
	}
	fmt.Fprintln(h.out, "Starting the container...")
	if err := h.containers.Start(ctx, container); err != nil {
		return err
	}
	defer func() {
		var unfinished unfinishedRestore
		if err != nil && !errors.As(err, &unfinished) {
			err = fmt.Errorf("%w\nThe container was started but is not set up. It holds your work, so do not remove it: "+
				"run `%s stop %s`, then `satchel up %s` again", err, h.docker(), container, name)
		}
	}()
	fmt.Fprintln(h.out, "Waiting for the agent...")
	if err := h.rekey(ctx, container); err != nil {
		return err
	}
	a := agents(container)
	if _, err := h.waitAgent(ctx, container, a, "idle", idleWait); err != nil {
		return err
	}

	// The agent remembers for good that a session is new, so only a listing that
	// worked and found nothing may say so.
	_, _, listErr := snapshot.LatestTime(ctx, h.store, name)
	newSession := errors.Is(listErr, snapshot.ErrNoSnapshot)
	if newSession || listErr == nil {
		listErr = nil
	} else {
		fmt.Fprintf(h.errOut, "WARNING: could not list the snapshots: %v\n", listErr)
	}
	if err := a.Configure(ctx, h.settings(name, d, state.Image, newSession, replicas)); err != nil {
		return err
	}
	// Only a configured agent knows whether what it holds may be used.
	st, err := h.waitAgent(ctx, container, a, "idle", checkWait)
	if err != nil {
		return err
	}
	if st.NeedsRestore {
		if listErr != nil {
			// The agent may only be missing the word that the session is new.
			return fmt.Errorf("the agent wants a restore, but the snapshots could not be listed, so this may be "+
				"a session that was never saved: do not remove the container before trying again: %w", listErr)
		}
		fmt.Fprintf(h.out, "Started the stopped container %s again; nothing was restored.\n", container)
		return unfinishedRestore{h, name}
	}
	fmt.Fprintf(h.out, "Started the stopped container again; nothing was restored.\nReady: ssh root@%s\n", container)
	return nil
}

// unfinishedRestore is a container that only a restore from the start can put
// right. Removing it is left to the user.
type unfinishedRestore struct {
	h    home
	name string
}

func (e unfinishedRestore) Error() string {
	container := containerName(e.name)
	return fmt.Sprintf("a restore had been left unfinished in %s, so it cannot be used. Remove it with "+
		"`%s rm -f %s`, then run `satchel up %s` again for the last snapshot",
		container, e.h.docker(), container, e.name)
}

// rekey gives a started agent a key, as the one it was made with is used up. An
// agent listens for it only once it has read what it keeps, which for one that
// was stopped during its first start means recording the whole base image.
func (h home) rekey(ctx context.Context, container string) error {
	start := time.Now()
	var refused time.Time // when the agent first turned a key down
	var key string
	for {
		// A key that may have been delivered cannot be used again.
		if key == "" {
			var err error
			if key, err = h.mint(ctx); err != nil {
				return err
			}
		}
		err := h.containers.Rekey(ctx, container, key)
		if err == nil {
			return nil
		}
		since, wait := start, h.scanFor
		if !errors.Is(err, runtime.ErrNoSocket) {
			key = ""
			if refused.IsZero() {
				refused = time.Now()
			}
			since, wait = refused, h.retryFor
		}
		if state, stateErr := h.containers.State(ctx, container); stateErr == nil && gone(state.Status) {
			return errors.Join(err, h.exitedError(ctx, container))
		}
		if time.Since(since) > wait {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(h.retryEvery):
		}
	}
}
