package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/spf13/cobra"

	"satchel/internal/config"
	"satchel/internal/move"
	"satchel/internal/provider/vast"
	"satchel/internal/runtime"
	"satchel/internal/session"
)

func newDestroyCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "destroy <instance-id>",
		Short: "End a rented machine that no session holds",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			err := func() error {
				id, err := strconv.ParseInt(args[0], 10, 64)
				if err != nil || id <= 0 {
					return fmt.Errorf("%q is not an instance ID", args[0])
				}
				e, err := loadEnv()
				if err != nil {
					return err
				}
				if e.config.Vast.APIKey == "" {
					return errors.New("there is no api_key under [vast] in the config")
				}
				return runDestroy(cmd.Context(), cmd.OutOrStdout(), e.config, config.Dir(),
					move.Stored{Store: e.store, Domain: e.domain}, vast.New(e.config.Vast, nil),
					runtime.NewDocker(runtime.Exec(e.config.DockerBin, e.config.DockerHost)), id)
			}()
			if err != nil {
				return fmt.Errorf("destroy: %w", err)
			}
			return nil
		},
	}
}

// held is which instance each rented session is on.
func held(ctx context.Context, stored move.Stored) (map[int64]string, error) {
	names, err := session.Sessions(ctx, stored.Store)
	if err != nil {
		return nil, err
	}
	return move.Held(ctx, names, stored)
}

// warnStrays points out rented machines that no session holds. It is beside what
// the command is for, so a failure is only said.
func warnStrays(ctx context.Context, w io.Writer, stored move.Stored, provider move.Provider) {
	all, err := provider.List(ctx)
	var holders map[int64]string
	if err == nil && len(all) > 0 {
		holders, err = held(ctx, stored)
	}
	if err != nil {
		fmt.Fprintln(w, "satchel: could not look for rented machines that no session holds:", err)
		return
	}
	move.WarnStrays(w, all, holders)
}

// runDestroy takes the lock of the session that the machine was rented for, so
// that the machine of a move still running is left alone: no lease names it yet.
// dir is satchel's folder.
func runDestroy(ctx context.Context, out io.Writer, c config.Config, dir string, stored move.Stored,
	provider move.Provider, here runtime.Runtime, id int64) error {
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
	noted, isNoted := move.NotedFor(h.undoneDir(), id, label)
	if isNoted {
		name = noted
	}
	if name != "" {
		unlock, err := h.lock(name)
		if err != nil {
			return fmt.Errorf("instance %d was rented for a move of %q, so it is left alone: %w", id, name, err)
		}
		defer unlock()
	}
	m := &move.Mover{
		Runtime: here, Provider: provider, Leases: stored, Cfg: c, Log: out, UndoneDir: h.undoneDir(),
	}
	// A rollback left this machine: the lease may name it, though the session is
	// the container here.
	if isNoted {
		state, err := here.State(ctx, containerName(noted))
		if err != nil {
			return err
		}
		if state.Status != "" {
			return m.Finish(ctx, noted)
		}
	}
	// A lease that cannot be read may be the one that holds this machine.
	holders, err := held(ctx, stored)
	if err != nil {
		return fmt.Errorf("nothing was destroyed, as it is not known which machines sessions hold: %w", err)
	}
	return m.DestroyStray(ctx, id, holders)
}
