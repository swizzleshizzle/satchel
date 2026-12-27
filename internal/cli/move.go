package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/agent"
	"satchel/internal/compat"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/move"
	"satchel/internal/runtime"
)

// moveOptions is what `move` was asked for.
type moveOptions struct {
	to    string
	query compute.Need
	image string
}

func (o moveOptions) check(changed func(flag string) bool) error {
	var other []string
	switch o.to {
	case "vast":
		other = []string{"image"}
	case "local":
		other = []string{"gpu", "gpus", "max-price", "min-cuda", "disk"}
	default:
		return errors.New("say where to: --to vast or --to local")
	}
	for _, flag := range other {
		if changed(flag) {
			return fmt.Errorf("--%s does not go with --to %s", flag, o.to)
		}
	}
	switch {
	// 0 would mean no limit.
	case !(o.query.MaxDPH > 0):
		return errors.New("--max-price must be above 0")
	case o.query.NumGPUs < 1:
		return errors.New("--gpus must be at least 1")
	case changed("disk") && o.query.DiskGB < 1:
		return errors.New("--disk must be at least 1")
	}
	if o.image != "" {
		return runtime.CheckImage(o.image)
	}
	return nil
}

func newMoveCmd() *cobra.Command {
	var o moveOptions
	cmd := &cobra.Command{
		Use:   "move <name> --to vast|local",
		Short: "Move a running session to a rented machine, or back",
		Args:  cobra.ExactArgs(1),
	}
	f := cmd.Flags()
	f.StringVar(&o.to, "to", "", "vast or local")
	f.StringVar(&o.query.GPUName, "gpu", "", "GPU to rent, such as RTX_4090 (default: any that fits)")
	f.IntVar(&o.query.NumGPUs, "gpus", 1, "how many GPUs")
	f.Float64Var(&o.query.MaxDPH, "max-price", 1.0, "most to pay in dollars per hour; traffic is billed on top")
	f.Float64Var(&o.query.MinCUDA, "min-cuda", 0, "oldest CUDA the host's driver may have (default: the image's)")
	f.IntVar(&o.query.DiskGB, "disk", 0, "disk to rent in GB (default: disk_gb of the config)")
	f.StringVar(&o.image, "image", "", "with --to local: the image the session was made from, if it is not base_image")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		err := o.check(f.Changed)
		if err == nil {
			// A move is usually started over ssh and has to outlive it. Ignored,
			// SIGPIPE also leaves a write to a lost terminal an error.
			signal.Ignore(syscall.SIGHUP, syscall.SIGPIPE)
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			cmd.SetContext(ctx)
			var h home
			if h, err = loadHome(cmd); err == nil {
				err = runMove(ctx, h, args[0], o)
			}
		}
		if err != nil {
			return fmt.Errorf("move: %w", err)
		}
		return nil
	}
	return cmd
}

// runMove holds the session's lock for the whole move, rollback included, and
// keeps a log of it.
func runMove(ctx context.Context, h home, name string, o moveOptions) (err error) {
	if _, err := h.domain(name); err != nil { // checks the name
		return err
	}
	if h.rentals == nil {
		return errNoRentals
	}
	unlock, err := h.lock(name)
	if err != nil {
		return err
	}
	defer unlock()

	file, err := h.moveLog(name, time.Now())
	if err != nil {
		return err
	}
	log := move.NewLog(file, h.out)
	defer func() {
		// The terminal that would be told may be gone.
		if err != nil {
			fmt.Fprintln(file, "move:", err)
		}
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close the log: %w", closeErr))
		}
	}()
	h.out, h.errOut = log, log
	h.book.Warn = func(line string) { fmt.Fprintln(log, line) }
	fmt.Fprintf(h.out, "This move is logged in %s\nJoining the tailnet...\n", file.Name())

	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	stored := move.Stored{Store: h.store, Domain: h.domain, Book: h.book,
		Warn: func(line string) { fmt.Fprintln(h.errOut, line) }}
	h.warnStrays(ctx, log, name, stored, h.rentals)

	m := &move.Mover{
		Runtime: h.containers, Provider: h.rentals, Mesh: h.tailnet,
		Agents: func(hostname, holder string) move.AgentAPI { return agents(hostname, holder) },
		Starts: h.starts, Leases: stored, Cfg: h.config, Program: h.program(), HomeCPU: homeCPU, Log: log,
		Data: moveData{stored, h}, Home: moveHome{h},
		SecretsDir: filepath.Join(h.dir, "secrets"), UndoneDir: h.undoneDir(), Image: o.image,
	}
	if o.to == "local" {
		return m.ToLocal(ctx, name)
	}
	return m.ToVast(ctx, name, o.query)
}

// moveLog creates the log file of a move that starts now.
func (h home) moveLog(name string, now time.Time) (*os.File, error) {
	dir := filepath.Join(h.dir, "logs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("make the log: %w", err)
	}
	path := filepath.Join(dir, "move-"+name+"-"+now.UTC().Format("20060102T150405Z")+".log")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("make the log: %w", err)
	}
	return f, nil
}

// program gives a rented machine the satchel binary, from a replica that it can reach.
func (h home) program() func(ctx context.Context) (move.Program, error) {
	return func(ctx context.Context) (move.Program, error) {
		for _, b := range h.backends {
			if r, ok := b.(move.Replica); ok {
				return move.BinLink(h.store, r, h.bin)(ctx)
			}
		}
		return move.Program{}, errors.New("no replica can hand out a link to the satchel binary: add an s3 or azure-blob replica")
	}
}

func homeCPU() (compat.Facts, error) {
	f, err := os.Open("/proc/cpuinfo")
	if err != nil {
		return compat.Facts{}, fmt.Errorf("read CPU flags: %w", err)
	}
	defer f.Close()
	return compat.CPUFacts(f)
}

// moveData is what a move needs of the replicas.
type moveData struct {
	move.Stored
	h home
}

func (d moveData) WarnStorage(ctx context.Context) {
	usages, err := d.h.store.Usage(ctx)
	if err != nil {
		fmt.Fprintln(d.h.errOut, "satchel:", err)
	}
	printStorage(io.Discard, d.h.errOut, usages)
}

// moveHome is this machine's containers as `new` and `up` handle them.
type moveHome struct{ h home }

var _ move.Home = moveHome{}

func (m moveHome) Replicas() ([]config.ReplicaConfig, []runtime.Mount, error) { return m.h.replicas() }

func (m moveHome) CheckImage(ctx context.Context, image string) error {
	if err := m.h.checkBinary(); err != nil {
		return err
	}
	return m.h.checkImage(ctx, image)
}

func (m moveHome) Create(ctx context.Context, name, hostname, image string, mounts []runtime.Mount,
	setUp func() error) error {
	return m.h.create(ctx, name, hostname, image, mounts, setUp)
}

func (m moveHome) Wait(ctx context.Context, container string, a move.AgentAPI, want string,
	timeout time.Duration) (agent.Status, error) {
	return m.h.waitAgent(ctx, container, a, want, timeout)
}
