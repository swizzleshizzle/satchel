package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"satchel/internal/backend"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
)

func newNewCmd() *cobra.Command {
	var image string
	cmd := &cobra.Command{
		Use:   "new <name>",
		Short: "Start a new session in a container on this machine",
		Args:  cobra.ExactArgs(1),
		RunE: onHome("new", func(cmd *cobra.Command, h home, args []string) error {
			return runNew(cmd.Context(), h, args[0], image)
		}),
	}
	cmd.Flags().StringVar(&image, "image", "", "base image (default: base_image of the config)")
	return cmd
}

func runNew(ctx context.Context, h home, name, image string) error {
	d, err := h.domain(name) // checks the name
	if err != nil {
		return err
	}
	unlock, err := h.lock(name)
	if err != nil {
		return err
	}
	defer unlock()
	if image == "" {
		image = h.config.BaseImage
	}
	if err := runtime.CheckImage(image); err != nil {
		return err
	}
	replicas, mounts, err := h.replicas()
	if err != nil {
		return err
	}
	if err := h.checkBinary(); err != nil {
		return err
	}
	if err := h.checkImage(ctx, image); err != nil {
		return err
	}

	switch _, _, err := snapshot.LatestTime(ctx, h.store, name); {
	case err == nil:
		return fmt.Errorf("session %q has been saved before: use `satchel up %s`, or another name", name, name)
	case !errors.Is(err, snapshot.ErrNoSnapshot):
		return err
	}
	// A lease held here with nothing saved is what a failed `new` leaves.
	var expect string
	switch l, err := session.GetLease(ctx, h.store, d, name); {
	case errors.Is(err, backend.ErrNotFound):
	case err != nil:
		return err
	case l.Holder != "local":
		return fmt.Errorf("session %q is running on %s", name, l.Holder)
	default:
		expect = l.Holder
	}
	// It may hold work that is nowhere else, so nothing is done to it.
	switch state, err := h.containers.State(ctx, containerName(name)); {
	case err != nil:
		return err
	case state.Status == "running":
		return fmt.Errorf("session %q is already running here", name)
	case state != (runtime.State{}):
		return fmt.Errorf("the container %s already exists (%s): `satchel up %s` starts a stopped one",
			containerName(name), state.Status, name)
	}

	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if err := session.SetLease(ctx, h.store, d, session.Lease{Session: name, Holder: "local"}, expect); err != nil {
		return err
	}
	err = h.create(ctx, name, containerName(name), image, mounts, func() error {
		a := agents(containerName(name), "local")
		fmt.Fprintln(h.out, "Waiting for the agent...")
		if _, err := h.waitAgent(ctx, containerName(name), a, "idle", idleWait); err != nil {
			return err
		}
		return a.Configure(ctx, h.settings(name, d, image, true, replicas))
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(h.out, "Ready: ssh root@%s\n", containerName(name))
	return nil
}
