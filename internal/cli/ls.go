package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/move"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

const unreadable = "unreadable"

func newListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "ls [name]",
		Short: "List the sessions, where they run and how safe they are, or the snapshots of one",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			e, err := loadEnv(cmd.ErrOrStderr())
			if err == nil && len(args) == 1 {
				err = runSnapshots(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), e.book, args[0])
			} else if err == nil {
				err = runList(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), e.book, e.domain, time.Now())
				warnSharedAccount(cmd.ErrOrStderr(), e.config.Replicas)
				h := home{dir: config.Dir(), starts: starts.New(filepath.Join(config.Dir(), startsFolder))}
				rentals := rentalsFor(e.config)
				// Without one nothing can have been rented.
				if rentals != nil {
					h.warnStrays(cmd.Context(), cmd.ErrOrStderr(), "", move.Stored{Store: e.store, Domain: e.domain}, rentals)
				}
				if hasNetwork(e.config) {
					h.warnUnknown(cmd.Context(), cmd.ErrOrStderr(),
						networkFor(cmd.Context(), e.config, nil).SessionDevices, rentals)
				}
			}
			if err != nil {
				return fmt.Errorf("ls: %w", err)
			}
			return nil
		},
	}
}

// runSnapshots prints the ID of every snapshot of a session, the newest first, for
// a user who has to pick one.
func runSnapshots(ctx context.Context, out, errOut io.Writer, b session.Book, name string) error {
	if err := session.ValidName(name); err != nil {
		return err
	}
	look, err := b.Look(ctx, name)
	if errors.Is(err, store.ErrCorrupt) {
		// Then most of all the user has to see what there is.
		fmt.Fprintln(errOut, "WARNING:", err)
		look.All, err = snapshot.IDs(ctx, b.Store, name)
	} else if err == nil {
		for _, line := range look.Warnings(name) {
			fmt.Fprintln(errOut, line)
		}
	}
	if err != nil {
		return err
	}
	table := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "SNAPSHOT\tTIME\tSTATE")
	for _, id := range slices.Backward(look.All) {
		fmt.Fprintf(table, "%s\t%s\t%s\n", id, taken(id), look.State(id))
	}
	if err := table.Flush(); err != nil {
		return fmt.Errorf("print the snapshots: %w", err)
	}
	if look.Confirmed && look.Missing() {
		return fmt.Errorf("the confirmed snapshot %s of %q is not in the storage any more", look.Snapshot.ID, name)
	}
	return nil
}

// runList prints the table of sessions and how full the capped replicas are. It
// prints all that it can read, and fails if that was not everything.
func runList(ctx context.Context, out, errOut io.Writer, b session.Book,
	domain func(string) (crypt.Domain, error), now time.Time) error {
	st := b.Store
	names, err := session.Sessions(ctx, st)
	if err != nil {
		return err
	}
	failed := false
	problem := func(err error) string {
		failed = true
		fmt.Fprintln(errOut, "satchel:", err)
		return unreadable
	}

	table := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "NAME\tHOLDER\tLAST SNAPSHOT\tHEALTH")
	for _, name := range names {
		d, err := domain(name)
		if err != nil {
			return err
		}

		var holder string
		switch l, err := session.GetLease(ctx, st, d, name); {
		case errors.Is(err, backend.ErrNotFound):
			holder = "unknown"
		case err != nil:
			holder = problem(err)
		default:
			holder = l.Holder
		}

		var counts, last string
		switch look, err := b.Look(ctx, name); {
		case errors.Is(err, snapshot.ErrNoSnapshot):
			last = "none"
		case err != nil:
			last = problem(err)
		case look.Missing():
			last = problem(fmt.Errorf("the confirmed snapshot %s of %q is not in the storage any more", look.Snapshot.ID, name))
		default:
			counts, last = look.Snapshot.ID, session.Ago(now, snapshot.Time(look.Snapshot.ID))
			for _, line := range look.Warnings(name) {
				fmt.Fprintln(errOut, line)
			}
		}

		var health string
		switch h, err := session.GetHealth(ctx, st, d, name); {
		case errors.Is(err, backend.ErrNotFound):
			health = "never checked"
		case err != nil:
			health = problem(err)
		default:
			health = h.Beside(counts)
		}

		fmt.Fprintf(table, "%s\t%s\t%s\t%s\n", name, holder, last, health)
	}
	if err := table.Flush(); err != nil {
		return fmt.Errorf("print the sessions: %w", err)
	}

	usages, err := st.Usage(ctx)
	if err != nil {
		problem(err)
	}
	printStorage(out, errOut, usages)
	if failed {
		return errors.New("some information could not be read, see above")
	}
	return nil
}

// freeGB is the default cap of one bucket. It is what R2 has free for an account,
// less a margin; for other services it only keeps a bill small.
const freeGB = 9

// warnSharedAccount warns of several buckets at one endpoint, which are most
// likely one account's, or in one account of Azure's, if together they may grow past the default cap: a cap is
// for one bucket, and what a service has free is for the account.
func warnSharedAccount(w io.Writer, replicas []config.ReplicaConfig) {
	type account struct {
		names []string
		limit float64
	}
	accounts := map[string]account{}
	var endpoints []string
	for _, r := range replicas {
		if !r.Remote() {
			continue
		}
		at := strings.ToLower(strings.TrimSuffix(r.Endpoint, "/"))
		at = strings.TrimPrefix(strings.TrimPrefix(at, "https://"), "http://")
		if r.Account != "" {
			at = r.Account // of Azure's; the endpoint may be left out
		}
		a, known := accounts[at]
		if !known {
			endpoints = append(endpoints, at)
		}
		a.names = append(a.names, r.Name)
		if r.LimitGB == 0 {
			a.limit += freeGB
		} else {
			a.limit += r.LimitGB
		}
		accounts[at] = a
	}
	for _, at := range endpoints {
		if a := accounts[at]; len(a.names) > 1 && a.limit > freeGB {
			free := "What a provider has free, if anything, is for the whole account"
			if strings.HasSuffix(at, ".r2.cloudflarestorage.com") {
				free = "The 10 GB that R2 has free are for the whole account"
			}
			fmt.Fprintf(w, "WARNING: the replicas %s are in one account, and their limits add up to %.1f GB. "+
				"%s: lower limit_gb to stay within it\n",
				strings.Join(a.names, " and "), a.limit, free)
		}
	}
}

// printStorage prints a line for each capped replica: to out, or from 80% of its
// cap to errOut as a warning. Commands that only warn pass io.Discard as out.
func printStorage(out, errOut io.Writer, usages []store.ReplicaUsage) {
	for _, u := range usages {
		if u.Limit == 0 {
			continue
		}
		w, prefix := out, ""
		// Divided first so that a huge cap cannot overflow.
		if u.Used >= u.Limit-u.Limit/5 {
			w, prefix = errOut, "WARNING: "
		}
		fmt.Fprintf(w, "%s%s: %.1f of %.1f GB used\n", prefix, u.Name, float64(u.Used)/1e9, float64(u.Limit)/1e9)
	}
}
