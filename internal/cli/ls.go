package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/backend"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/mesh"
	"satchel/internal/move"
	"satchel/internal/provider/vast"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

const unreadable = "unreadable"

func newListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "ls",
		Short: "List the sessions, where they run and how safe they are",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			e, err := loadEnv(cmd.ErrOrStderr())
			if err == nil {
				err = runList(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), e.store, e.domain, time.Now())
				warnSharedAccount(cmd.ErrOrStderr(), e.config.Replicas)
				h := home{dir: config.Dir(), starts: starts.New(filepath.Join(config.Dir(), startsFolder))}
				var rentals compute.Provider
				// Without a key nothing can have been rented.
				if e.config.Vast.APIKey != "" {
					rentals = vast.New(e.config.Vast, nil)
					h.warnStrays(cmd.Context(), cmd.ErrOrStderr(), "", move.Stored{Store: e.store, Domain: e.domain}, rentals)
				}
				if e.config.Tailscale.OAuthClientID != "" {
					h.warnUnknown(cmd.Context(), cmd.ErrOrStderr(),
						mesh.NewAPI(cmd.Context(), e.config.Tailscale).SessionDevices, rentals)
				}
			}
			if err != nil {
				return fmt.Errorf("ls: %w", err)
			}
			return nil
		},
	}
}

// runList prints the table of sessions and how full the capped replicas are. It
// prints all that it can read, and fails if that was not everything.
func runList(ctx context.Context, out, errOut io.Writer, st *store.Store,
	domain func(string) (crypt.Domain, error), now time.Time) error {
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

		var newest, last string
		switch id, at, err := snapshot.LatestTime(ctx, st, name); {
		case errors.Is(err, snapshot.ErrNoSnapshot):
			last = "none"
		case err != nil:
			last = problem(err)
		default:
			newest, last = id, session.Ago(now, at)
		}

		var health string
		switch h, err := session.GetHealth(ctx, st, d, name); {
		case errors.Is(err, backend.ErrNotFound):
			health = "never checked"
		case err != nil:
			health = problem(err)
		default:
			health = h.Beside(newest)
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

// freeGB is what the free allowance of an R2 account is taken to be, less a
// margin; it is also the default cap of one bucket.
const freeGB = 9

// warnSharedAccount warns of several buckets at one endpoint, which are most
// likely one account's, if together they may grow past what is free: a cap is for
// one bucket, and the allowance for the account.
func warnSharedAccount(w io.Writer, replicas []config.ReplicaConfig) {
	type account struct {
		names []string
		limit float64
	}
	accounts := map[string]account{}
	var endpoints []string
	for _, r := range replicas {
		if r.Kind != "s3" {
			continue
		}
		at := strings.ToLower(strings.TrimSuffix(r.Endpoint, "/"))
		at = strings.TrimPrefix(strings.TrimPrefix(at, "https://"), "http://")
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
			fmt.Fprintf(w, "WARNING: the replicas %s share an endpoint, and their limits add up to %.1f GB. A provider's "+
				"free storage (10 GB on R2) is for the whole account: lower limit_gb to stay within it\n",
				strings.Join(a.names, " and "), a.limit)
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
