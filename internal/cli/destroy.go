package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/mesh"
	"satchel/internal/move"
	"satchel/internal/provider/vast"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/starts"
)

func newDestroyCmd() *cobra.Command {
	var force bool
	cmd := &cobra.Command{
		Use:   "destroy <instance-id>",
		Short: "End a rented machine that no session holds, or with --force one that does",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			err := func() error {
				id, err := instanceID(args[0])
				if err != nil {
					return err
				}
				e, err := loadEnv(cmd.ErrOrStderr())
				if err != nil {
					return err
				}
				if e.config.Vast.APIKey == "" {
					return errors.New("there is no api_key under [vast] in the config")
				}
				return runDestroy(cmd.Context(), cmd.OutOrStdout(), e.config, config.Dir(),
					move.Stored{Store: e.store, Domain: e.domain}, vast.New(e.config.Vast, nil),
					runtime.NewDocker(runtime.Exec(e.config.DockerBin, e.config.DockerHost)),
					mesh.NewAPI(cmd.Context(), e.config.Tailscale), id, force)
			}()
			if err != nil {
				return fmt.Errorf("destroy: %w", err)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&force, "force", false,
		"end it even if a session is on it, which loses the work since that session's last snapshot")
	return cmd
}

// instanceID is the ID that the user gave of an instance, in its usual form.
func instanceID(arg string) (string, error) {
	id, err := compute.Number(arg)
	if err != nil || id == "0" || strings.HasPrefix(id, "-") {
		return "", fmt.Errorf("%q is not an instance ID", arg)
	}
	return id, nil
}

// held is which sessions' leases name each instance.
func held(ctx context.Context, stored move.Stored) (map[string][]string, error) {
	names, err := session.Sessions(ctx, stored.Store)
	if err != nil {
		return nil, err
	}
	return move.Held(ctx, names, stored)
}

// warnStrays points out rented machines that no session holds. It is beside what
// the command is for, so a failure is only said. The machine of a move that is
// running is left out: no lease names it yet. own is the session whose lock the
// caller holds itself, if any.
func (h home) warnStrays(ctx context.Context, w io.Writer, own string, stored move.Stored, provider compute.Provider) {
	all, err := provider.List(ctx)
	// Before the leases are read: a move to Vast that is over by now has written its own.
	all = slices.DeleteFunc(slices.Clone(all), func(in compute.Instance) bool {
		name, ok := move.LabelSession(in.Label)
		return ok && name != own && h.locked(name)
	})
	var holders map[string][]string
	if err == nil && len(all) > 0 {
		holders, err = held(ctx, stored)
	}
	if err != nil {
		fmt.Fprintln(w, "satchel: could not look for rented machines that no session holds:", err)
		return
	}
	all = slices.DeleteFunc(all, func(in compute.Instance) bool {
		_, isHeld := holders[in.ID]
		return isHeld
	})
	if len(all) == 0 {
		return
	}
	// A move home, or one that was undone, may have ended its machine since the
	// list was made. If this fails, a machine too many is better than none.
	if now, err := provider.List(ctx); err == nil {
		all = slices.DeleteFunc(all, func(in compute.Instance) bool {
			return !slices.ContainsFunc(now, func(still compute.Instance) bool { return still.ID == in.ID })
		})
	}
	move.WarnStrays(w, all, holders)
}

// straysWait bounds the look for strays beside another command.
const straysWait = 5 * time.Second

// strays is warnStrays for a command that has other things to do: it takes a few
// seconds at most. The session's lock must have been given back.
func (h home) strays(ctx context.Context) {
	if h.rentals == nil || ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, straysWait)
	defer cancel()
	h.warnStrays(ctx, h.errOut, "", move.Stored{Store: h.store, Domain: h.domain}, h.rentals)
}

// runDestroy takes the lock of the session that the machine was rented for, so
// that the machine of a move still running is left alone: no lease names it yet.
// dir is satchel's folder.
func runDestroy(ctx context.Context, out io.Writer, c config.Config, dir string, stored move.Stored,
	provider compute.Provider, here runtime.Runtime, tailnet move.Mesh, id string, force bool) error {
	all, err := provider.List(ctx)
	if err != nil {
		return fmt.Errorf("nothing was destroyed: %w", err)
	}
	h := home{dir: dir}
	var label, name string
	for _, in := range all {
		if in.ID == id {
			label = in.Label
			name, _ = move.LabelSession(label)
		}
	}
	// What is noted here counts more than the label, which can be changed in Vast.
	started := starts.New(filepath.Join(dir, startsFolder))
	recorded, _ := started.All() // a damaged one is reported when the machine is gone
	for of, all := range recorded {
		if slices.ContainsFunc(all, starts.Rented(id, label)) {
			name = of
		}
	}
	noted, isNoted := move.NotedFor(h.undoneDir(), id, label)
	if isNoted {
		name = noted
	}
	if name != "" {
		unlock, err := h.lock(name)
		if err != nil {
			return fmt.Errorf("instance %s was rented for a move of %q, so it is left alone: %w", id, name, err)
		}
		defer unlock()
	}
	m := &move.Mover{
		Runtime: here, Provider: provider, Mesh: tailnet, Starts: started, Leases: stored,
		Cfg: c, Log: out, UndoneDir: h.undoneDir(),
	}
	// A rollback left this machine: the lease may name it, though the session is
	// the container here.
	if isNoted {
		state, err := here.State(ctx, containerName(noted))
		if err != nil {
			return err
		}
		// Without a container this only drops the note.
		if err := m.Finish(ctx, noted); err != nil || state.Status != "" {
			return err
		}
	}
	// A lease that cannot be read may be the one that holds this machine.
	holders, err := held(ctx, stored)
	if err != nil && !force {
		return fmt.Errorf("nothing was destroyed, as it is not known which machines sessions hold "+
			"(`satchel destroy %s --force` ends it all the same): %w", id, err)
	}
	if err != nil {
		fmt.Fprintf(out, "The leases could not be read (%v): if a session is on instance %s, its work since its last "+
			"snapshot is lost.\n", err, id)
	}
	for _, holder := range holders[id] {
		if holder == name {
			continue
		}
		unlock, err := h.lock(holder)
		if err != nil {
			return fmt.Errorf("session %q is on instance %s, so it is left alone: %w", holder, id, err)
		}
		defer unlock()
	}
	return m.DestroyStray(ctx, id, holders, force)
}
