package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/crypt"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// maxNamed is how many damaged files check names.
const maxNamed = 10

func newCheckCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "check <name>",
		Short: "Verify every copy of a session's latest snapshot and repair what can be",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			e, err := loadEnv()
			var d crypt.Domain
			if err == nil {
				d, err = e.domain(args[0])
			}
			if err == nil {
				err = runCheck(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), e.store, d, args[0], e.configPath)
			}
			if err != nil {
				return fmt.Errorf("check: %w", err)
			}
			return nil
		},
	}
}

// runCheck verifies the latest snapshot of a session, saves what it found and
// prints it. It fails if data is lost or the result could not be saved.
func runCheck(ctx context.Context, out, errOut io.Writer, st *store.Store, d crypt.Domain, name, configPath string) error {
	m, idx, err := snapshot.Latest(ctx, st, d, name)
	indexErr := err
	if errors.Is(err, store.ErrCorrupt) {
		// The index itself may be what is damaged: its chunks are still checked,
		// so that the damage is counted and recorded.
		m, err = snapshot.LatestManifest(ctx, st, d, name)
	}
	if err != nil {
		return err
	}
	ids := slices.Clone(m.Index)
	for _, e := range idx.Entries {
		ids = append(ids, e.Chunks...)
	}
	health, found, err := st.CheckDetail(ctx, d, ids)
	if err != nil {
		return err
	}
	// Without the index the file chunks were not checked, so a result that shows
	// no damage would be a false one.
	if indexErr != nil && health.Lost == 0 {
		return indexErr
	}

	record := session.HealthRecord{Health: health, Checked: time.Now()}
	saveErr := session.SetHealth(ctx, st, d, name, record)
	if saveErr != nil {
		saveErr = fmt.Errorf("could not save the result, so `satchel ls` does not show it: %w", saveErr)
	}
	fmt.Fprintf(out, "%s: %s\n", name, record)

	for _, replica := range slices.Sorted(maps.Keys(found.Short)) {
		if slices.Contains(found.Full, replica) {
			fmt.Fprintf(errOut, "WARNING: replica %q is full, so %d chunk(s) could not be copied back to it. "+
				"To make room, raise limit_gb for %q in %s (storage beyond your provider's free allowance may cost money), "+
				"then run `satchel check %s` again.\n", replica, found.Short[replica], replica, configPath, name)
		} else {
			fmt.Fprintf(errOut, "WARNING: replica %q still lacks %d chunk(s).\n", replica, found.Short[replica])
		}
	}
	if health.Lost == 0 {
		return saveErr
	}
	if indexErr != nil {
		fmt.Fprintln(errOut, "The snapshot's list of files is damaged, so it cannot be restored and the affected files cannot be named.")
	} else {
		printLostFiles(errOut, idx, found.Lost)
	}
	return errors.Join(fmt.Errorf("%d of %d chunks are lost: the latest snapshot of %q cannot be fully restored",
		health.Lost, health.Chunks, name), saveErr)
}

func printLostFiles(w io.Writer, idx snapshot.Index, lost []crypt.ID) {
	gone := make(map[crypt.ID]bool, len(lost))
	for _, id := range lost {
		gone[id] = true
	}
	var files []string
	for _, e := range idx.Entries {
		if slices.ContainsFunc(e.Chunks, func(id crypt.ID) bool { return gone[id] }) {
			files = append(files, e.Path)
		}
	}
	// Lost chunks may all be the index's, read before they went.
	if len(files) == 0 {
		return
	}
	fmt.Fprintln(w, "Files that cannot be fully restored:")
	for _, p := range files[:min(len(files), maxNamed)] {
		fmt.Fprintf(w, "  %s\n", printablePath(p))
	}
	if more := len(files) - maxNamed; more > 0 {
		fmt.Fprintf(w, "  and %d more\n", more)
	}
}
