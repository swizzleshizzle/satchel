package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/crypt"
	"satchel/internal/move"
)

// snapshotWait is long: the first save of a large session uploads all of it.
const snapshotWait = 6 * time.Hour

func newSnapshotCmd() *cobra.Command {
	var quick bool
	cmd := &cobra.Command{
		Use:   "snapshot <name>",
		Short: "Save a session's files now",
		Long: "Save a session's files now. The job goes on meanwhile. What is stored already is read and checked, and stored " +
			"again if it is damaged, so this takes at least as long as downloading the session. --quick leaves that out.",
		Args: cobra.ExactArgs(1),
		RunE: onHome("snapshot", func(cmd *cobra.Command, h home, args []string) error {
			return runSnapshot(cmd.Context(), h, args[0], quick)
		}),
	}
	cmd.Flags().BoolVar(&quick, "quick", false, "only save what is new, without checking what is stored already")
	return cmd
}

func runSnapshot(ctx context.Context, h home, name string, quick bool) error {
	release, err := h.claim(ctx, name)
	if err != nil {
		return err
	}
	defer release()
	a, before, holder, done, err := h.reach(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	// Without them it could save a file that has been made a secret since, and
	// which settings an agent is to have depends on which copy it is.
	if holder == "" {
		return errors.New("nothing was saved: the session's lease could not be read, so the agent cannot be told " +
			"today's settings, which say what must stay out of a snapshot. Try again once the storage works")
	}
	image, err := h.refresh(ctx, a, name, holder)
	if err != nil {
		return fmt.Errorf("nothing was saved, as the agent did not take today's settings, "+
			"which say what must stay out of a snapshot: %w", err)
	}
	begin := a.SnapshotReadBack
	if quick {
		begin = a.Snapshot
	} else {
		fmt.Fprintln(h.errOut, "Saving, and checking what is stored already (--quick leaves that out)...")
	}
	if err := begin(ctx); err != nil {
		return err
	}
	st, err := a.WaitState(ctx, "ready", snapshotWait)
	var confirmErr error
	if err == nil {
		// At once: until it is confirmed, `up` would ask about it.
		var d crypt.Domain
		if d, confirmErr = h.domain(name); confirmErr == nil {
			confirmErr = move.ConfirmSaved(ctx, h.book, d, name, st.Saved(), image)
		}
	}
	// After a failure too: a full replica is a likely cause.
	usages, usageErr := h.store.Usage(ctx)
	if usageErr != nil {
		fmt.Fprintln(h.errOut, "satchel:", usageErr)
	}
	printStorage(io.Discard, h.errOut, usages)
	for _, note := range st.ReadBack.Notes() {
		fmt.Fprintln(h.errOut, note)
	}
	if err != nil {
		return err
	}
	if confirmErr != nil {
		return fmt.Errorf("snapshot %s was saved, but satchel could not note that it counts: %w", st.Snapshot, confirmErr)
	}
	fmt.Fprintln(h.out, st.Snapshot)
	if !quick && st.ReadBack == nil {
		fmt.Fprintf(h.errOut, "WARNING: what is stored already was not checked or repaired, as the session was started by an older "+
			"satchel. If it runs here, stop its job, restart it with `%s restart %s` and `satchel up %s`, then take the snapshot again.\n",
			"DOCKER_HOST="+h.config.DockerHost+" "+h.config.DockerBin, containerName(name), name)
	}
	if warning := st.NotSavedWarning(); warning != "" {
		fmt.Fprintln(h.errOut, warning)
	}
	if before.Job.State == "running" || st.Job.State == "running" {
		fmt.Fprintln(h.errOut, "WARNING: a job was running, so the newest checkpoint in this snapshot may be incomplete.")
	}
	return nil
}
