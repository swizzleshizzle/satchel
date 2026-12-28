package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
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
		Short: "Verify every copy of a session's last confirmed snapshot and repair what can be",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			e, err := loadEnv(cmd.ErrOrStderr())
			var d crypt.Domain
			if err == nil {
				d, err = e.domain(args[0])
			}
			if err == nil {
				err = runCheck(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), e.book, d, args[0], e.configPath)
			}
			if err != nil {
				return fmt.Errorf("check: %w", err)
			}
			return nil
		},
	}
}

// runCheck verifies the snapshot of a session that counts, saves what it found and
// prints it. It fails if data is lost or the result could not be saved.
func runCheck(ctx context.Context, out, errOut io.Writer, b session.Book, d crypt.Domain, name, configPath string) error {
	st := b.Store
	if err := session.ValidName(name); err != nil {
		return err
	}
	// Last, below the result, and from before the first read, which repairs too.
	before := st.Repaired()
	defer func() { printRepaired(out, st.Repaired()-before) }()
	look, err := b.Look(ctx, name)
	if err != nil {
		return err
	}
	for _, line := range look.Warnings(name) {
		fmt.Fprintln(errOut, line)
	}
	id := look.Snapshot.ID
	if look.Missing() {
		printRepairHint(errOut, name)
		return errors.Join(fmt.Errorf("the confirmed snapshot %s of %q is not in the storage any more", id, name),
			saveRecord(ctx, out, st, d, name, session.HealthRecord{Snapshot: id, Unreadable: true}))
	}
	m, idx, err := snapshot.Read(ctx, st, d, name, look.Snapshot)
	indexErr := err
	if errors.Is(err, store.ErrCorrupt) {
		// The index itself may be what is damaged: its chunks are still checked,
		// so that the damage is counted and recorded.
		m, _, err = snapshot.ReadManifest(ctx, st, d, name, look.Snapshot)
		// Every replica answered and none has a manifest that can be read. One
		// that did not answer gives another error, which is not damage.
		if errors.Is(err, store.ErrCorrupt) {
			printRepairHint(errOut, name)
			return errors.Join(err, saveRecord(ctx, out, st, d, name, session.HealthRecord{Snapshot: id, Unreadable: true}))
		}
	}
	if err != nil {
		return err
	}
	// Repaired by itself first, as it may use what the files have to leave free.
	index, _, err := st.CheckDetail(store.Dip(ctx, store.ForIndex), d, m.Index)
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
	health.Repaired += index.Repaired
	// Without the index the file chunks were not checked, so a result that shows
	// no damage would be a false one.
	if indexErr != nil && health.Lost == 0 {
		return indexErr
	}
	// A replica that lacks the manifest can restore nothing, whatever chunks it
	// has, so its copies count too.
	manifest, manifestErr := st.CheckSealed(ctx, d, "snapshots/"+name+"/"+m.ID, look.Snapshot.Digest)
	switch {
	case manifestErr != nil:
		// Half a check cannot call the work safe, but it can say that it is
		// damaged, and that must not be lost with the error.
		if health.Lost == 0 {
			return fmt.Errorf("%w; `satchel ls` may still show an older result", manifestErr)
		}
	case manifest.Valid == 0:
		printRepairHint(errOut, name)
		return errors.Join(fmt.Errorf("read snapshot %s of %q: %w", m.ID, name, store.ErrCorrupt),
			saveRecord(ctx, out, st, d, name, session.HealthRecord{Snapshot: m.ID, Unreadable: true}))
	default:
		health.MinCopies = min(health.MinCopies, manifest.Valid)
	}

	saveErr := saveRecord(ctx, out, st, d, name, session.HealthRecord{Health: health, Snapshot: m.ID})
	printFull(errOut, found, manifest, configPath, name)
	if health.Lost == 0 {
		return saveErr
	}
	if indexErr != nil {
		fmt.Fprintln(errOut, "The snapshot's list of files is damaged, so it cannot be restored and the affected files cannot be named.")
	} else {
		printLostFiles(errOut, idx, found.Lost)
	}
	printRepairHint(errOut, name)
	return errors.Join(fmt.Errorf("%d of %d chunks are lost: snapshot %s of %q cannot be fully restored",
		health.Lost, health.Chunks, id, name), manifestErr, saveErr)
}

// printRepairHint says what helps against any damage, while there is a session.
func printRepairHint(w io.Writer, name string) {
	fmt.Fprintf(w, "If the session still exists, `satchel snapshot %s` saves it again and repairs this.\n", name)
}

// saveRecord dates a result, keeps it and prints it. It is printed even if it
// cannot be kept.
func saveRecord(ctx context.Context, out io.Writer, st *store.Store, d crypt.Domain, name string, record session.HealthRecord) error {
	record.Checked = time.Now()
	err := session.SetHealth(ctx, st, d, name, record)
	fmt.Fprintf(out, "%s: %s\n", name, record)
	if err != nil {
		return fmt.Errorf("could not save the result, so `satchel ls` may still show an older result: %w", err)
	}
	return nil
}

// printRepaired says that copies had to be repaired: what a replica has lost once
// it may lose again.
func printRepaired(w io.Writer, n int64) {
	switch {
	case n == 1:
		fmt.Fprintln(w, "Repaired 1 copy that was missing or damaged.")
	case n > 1:
		fmt.Fprintf(w, "Repaired %d copies that were missing or damaged.\n", n)
	}
}

// printFull says what each full replica still lacks, and how to make room.
func printFull(w io.Writer, found store.Findings, manifest store.SealedCopies, configPath, name string) {
	replicas := slices.Concat(slices.Collect(maps.Keys(found.Full)), manifest.Full)
	slices.Sort(replicas)
	for _, replica := range slices.Compact(replicas) {
		var lacks []string
		if n := found.Full[replica]; n > 0 {
			lacks = append(lacks, fmt.Sprintf("%d chunk(s)", n))
		}
		if slices.Contains(manifest.Full, replica) {
			lacks = append(lacks, "the snapshot's manifest")
		}
		if err := cmp.Or(found.NoSpace[replica], manifest.NoSpace[replica]); err != nil {
			fmt.Fprintf(w, "WARNING: replica %q still lacks %s: %v. Free some space there, then run `satchel check %s` again; "+
				"until then `satchel snapshot %s` and a move may fail.\n", replica, strings.Join(lacks, " and "), err, name, name)
			continue
		}
		fmt.Fprintf(w, "WARNING: replica %q is full, so it still lacks %s. "+
			"To make room, raise limit_gb for %q in %s (storage beyond your provider's free allowance may cost money), "+
			"then run `satchel check %s` again.\n", replica, strings.Join(lacks, " and "), replica, configPath, name)
	}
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
