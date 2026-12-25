package cli

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/spf13/cobra"
)

// snapshotWait is long: the first save of a large session uploads all of it.
const snapshotWait = 6 * time.Hour

func newSnapshotCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "snapshot <name>",
		Short: "Save a session's files now",
		Args:  cobra.ExactArgs(1),
		RunE: onHome("snapshot", func(cmd *cobra.Command, h home, args []string) error {
			return runSnapshot(cmd.Context(), h, args[0])
		}),
	}
}

func runSnapshot(ctx context.Context, h home, name string) error {
	a, before, holder, done, err := h.reach(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if holder != "" {
		if err := h.refresh(ctx, a, name, holder); err != nil {
			// It could save a file that has been made a secret since.
			return fmt.Errorf("nothing was saved, as the agent did not take today's settings, "+
				"which say what must stay out of a snapshot: %w", err)
		}
	}
	if err := a.Snapshot(ctx); err != nil {
		return err
	}
	st, err := a.WaitState(ctx, "ready", snapshotWait)
	// After a failure too: a full replica is a likely cause.
	usages, usageErr := h.store.Usage(ctx)
	if usageErr != nil {
		fmt.Fprintln(h.errOut, "satchel:", usageErr)
	}
	printStorage(io.Discard, h.errOut, usages)
	if err != nil {
		return err
	}
	fmt.Fprintln(h.out, st.Snapshot)
	if before.Job.State == "running" || st.Job.State == "running" {
		fmt.Fprintln(h.errOut, "WARNING: a job was running, so the newest checkpoint in this snapshot may be incomplete.")
	}
	return nil
}
