package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/job"
	"satchel/internal/runtime"
	"satchel/internal/session"
)

func newRunCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "run <name> [-- <command>...]",
		Short: "Start a job in a session; without a command, the saved one again",
	}
	cmd.Flags().String("dir", "/work", "folder the job runs in")
	cmd.Flags().Duration("stop-timeout", 10*time.Minute, "how long the job has to save and exit when stopped")
	cmd.RunE = onHome("run", func(cmd *cobra.Command, h home, args []string) error {
		spec, err := jobSpec(cmd, args)
		if err != nil {
			return err
		}
		return runJob(cmd.Context(), h, args[0], spec)
	})
	return cmd
}

// jobSpec reads the arguments of run. The zero Spec stands for the saved job.
func jobSpec(cmd *cobra.Command, args []string) (job.Spec, error) {
	dash := cmd.ArgsLenAtDash()
	switch {
	case len(args) == 0 || dash == 0:
		return job.Spec{}, errors.New("which session? use: run <name> [-- <command>...]")
	// The command's own flags must not be taken for satchel's.
	case len(args) > 1 && dash != 1:
		return job.Spec{}, errors.New("put -- between the session's name and the command")
	case len(args) == 1:
		if cmd.Flags().Changed("dir") || cmd.Flags().Changed("stop-timeout") {
			return job.Spec{}, errors.New("--dir and --stop-timeout go with a command; the saved job keeps its own")
		}
		return job.Spec{}, nil
	}
	dir, err := cmd.Flags().GetString("dir")
	if err != nil {
		return job.Spec{}, err
	}
	timeout, err := cmd.Flags().GetDuration("stop-timeout")
	if err != nil {
		return job.Spec{}, err
	}
	return job.Spec{Command: args[1:], Dir: dir, StopTimeout: timeout}, nil
}

func newStopCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stop <name>",
		Short: "Ask a session's job to save and exit, and wait for it",
		Args:  cobra.ExactArgs(1),
		RunE: onHome("stop", func(cmd *cobra.Command, h home, args []string) error {
			return runStop(cmd.Context(), h, args[0])
		}),
	}
}

// reach connects to the agent of a session, wherever it runs, and hears from it
// before anything is asked of it: on a session that is gone, the commands
// themselves would wait for minutes.
func (h home) reach(ctx context.Context, name string) (sessionAgent, agent.Status, func(), error) {
	var none agent.Status
	d, err := h.domain(name) // checks the name
	if err != nil {
		return nil, none, nil, err
	}
	// Only a lease that is surely missing ends it here: the agent may well be
	// reachable while the storage is not.
	lease, leaseErr := session.GetLease(ctx, h.store, d, name)
	if errors.Is(leaseErr, backend.ErrNotFound) {
		// A failed look leaves the plain answer.
		if state, err := h.containers.State(ctx, containerName(name)); err == nil && state != (runtime.State{}) {
			return nil, none, nil, fmt.Errorf("session %q has a container here but no lease: stop it with `%s stop %s`, "+
				"then, if no other machine runs it, `satchel up %s --take-over`", name, h.docker(), containerName(name), name)
		}
		return nil, none, nil, fmt.Errorf("there is no session %q: it has no lease. `satchel ls` lists the sessions", name)
	}
	agents, done, err := h.connect(ctx)
	if err != nil {
		return nil, none, nil, err
	}
	a := agents(containerName(name))
	st, err := h.hear(ctx, a)
	if err == nil {
		return a, st, done, nil
	}
	done()
	var where string
	switch {
	case leaseErr != nil:
		where = fmt.Sprintf("its lease could not be read (%v)", leaseErr)
	case lease.Holder == "local":
		where = fmt.Sprintf("its lease is local, so it should run here: `satchel up %s` starts it", name)
	default:
		where = fmt.Sprintf("its lease is held by %s, a rented machine: see in Vast whether that still runs", lease.Holder)
	}
	return nil, none, nil, fmt.Errorf("session %q doesn't answer; %s: %w", name, where, err)
}

// hear asks for the agent's status until it gets one, for a short while.
func (h home) hear(ctx context.Context, a sessionAgent) (agent.Status, error) {
	ctx, cancel := context.WithTimeout(ctx, h.answerFor)
	defer cancel()
	for {
		st, err := a.Status(ctx)
		if err == nil {
			return st, nil
		}
		select {
		case <-ctx.Done():
			return agent.Status{}, err
		case <-time.After(h.retryEvery):
		}
	}
}

func runJob(ctx context.Context, h home, name string, spec job.Spec) error {
	a, _, done, err := h.reach(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if len(spec.Command) == 0 {
		err = a.ResumeJob(ctx)
	} else {
		err = a.StartJob(ctx, spec)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(h.out, "Follow it with: ssh root@%s tail -f /work/.satchel/job.log\n", containerName(name))
	return nil
}

func runStop(ctx context.Context, h home, name string) error {
	a, _, done, err := h.reach(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	wasRunning, err := a.StopJob(ctx)
	switch {
	case errors.Is(err, job.ErrStopTimeout):
		return fmt.Errorf("the job was asked to stop and is still running after its stop timeout; "+
			"nothing was killed, and `satchel stop %s` asks again: %w", name, err)
	case err != nil:
		return err
	case wasRunning:
		fmt.Fprintln(h.out, "Stopped the job.")
	default:
		fmt.Fprintln(h.out, "No job was running.")
	}
	return nil
}
