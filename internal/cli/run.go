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
	"satchel/internal/move"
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

const maxStopTimeout = 12 * time.Hour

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
	// A move sends the agent keys for a day, then stops the job and saves.
	if timeout > maxStopTimeout {
		return job.Spec{}, fmt.Errorf("--stop-timeout can be %d hours at most", maxStopTimeout/time.Hour)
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
// themselves would wait for minutes. The session's lock must be held. holder is who the lease names, or "" if it
// could not be read.
func (h home) reach(ctx context.Context, name string) (a sessionAgent, st agent.Status, holder string,
	done func(), err error) {
	var none agent.Status
	d, err := h.domain(name) // checks the name
	if err != nil {
		return nil, none, "", nil, err
	}
	// Only a lease that is surely missing ends it here: the agent may well be
	// reachable while the storage is not.
	lease, leaseErr := session.GetLease(ctx, h.store, d, name)
	if errors.Is(leaseErr, backend.ErrNotFound) {
		// A failed look leaves the plain answer.
		if state, err := h.containers.State(ctx, containerName(name)); err == nil && state != (runtime.State{}) {
			return nil, none, "", nil, fmt.Errorf("session %q has a container here but no lease: stop it with `%s stop %s`, "+
				"then, if no other machine runs it, `satchel up %s --take-over`", name, h.docker(), containerName(name), name)
		}
		return nil, none, "", nil, fmt.Errorf("there is no session %q: it has no lease. `satchel ls` lists the sessions", name)
	}
	if leaseErr == nil {
		holder = lease.Holder
	}
	// After a rollback that is not cleared up, the lease and the other name may
	// point at the copy that was abandoned: only the container here is asked.
	noted, err := h.unfinished(ctx, name)
	if err != nil {
		return nil, none, "", nil, err
	}
	if noted {
		h.finish(ctx, name)
		holder = "local"
		lease.Holder, leaseErr = holder, nil
	}
	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return nil, none, "", nil, err
	}
	var hostname string
	if noted {
		hostname = containerName(name)
		a = agents(hostname, "local")
		st, err = h.hear(ctx, a)
	} else {
		a, hostname, st, err = h.find(ctx, agents, name, holder, h.answerFor)
	}
	if err == nil {
		if hostname != containerName(name) {
			a = h.named(ctx, agents, name, holder)
		}
		return a, st, holder, done, nil
	}
	done()
	var where string
	switch {
	case leaseErr != nil:
		where = fmt.Sprintf("its lease could not be read (%v)", leaseErr)
	case lease.Holder == "local":
		where = fmt.Sprintf("its lease is local, so it should run here: `satchel up %s` starts it", name)
	default:
		where = fmt.Sprintf("its lease is held by %s, a rented machine: see in Vast whether that still runs, and "+
			"if it is gone, `satchel up %s --take-over` starts the last snapshot here. %s", lease.Holder, name,
			move.WayOut(h.starts, lease.Holder, name))
	}
	return nil, none, "", nil, fmt.Errorf("session %q doesn't answer; %s: %w", name, where, err)
}

// hear asks one agent for its status until it gets one, for a short while.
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

// named returns a client for a session found under the other name, after giving
// it its own. The command works without.
func (h home) named(ctx context.Context, agents func(hostname, holder string) sessionAgent, name, holder string) sessionAgent {
	if err := h.adopt(ctx, agents, name, holder); err != nil {
		fmt.Fprintln(h.errOut, "WARNING:", err)
		// Made anew: a client that was told the new name would ask whoever has it.
		return agents(containerName(name)+"-incoming", holder)
	}
	return agents(containerName(name), holder)
}

// claim takes the lock of a session whose agent is about to be asked for
// something, and has release give it back. That also warns of machines that a
// move which was cut off left behind.
func (h home) claim(ctx context.Context, name string) (release func(), err error) {
	if _, err := h.domain(name); err != nil { // checks the name
		return nil, err
	}
	unlock, err := h.lock(name)
	if err != nil {
		return nil, err
	}
	return func() {
		unlock()
		h.strays(ctx)
	}, nil
}

func runJob(ctx context.Context, h home, name string, spec job.Spec) error {
	release, err := h.claim(ctx, name)
	if err != nil {
		return err
	}
	defer release()
	a, _, holder, done, err := h.reach(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	// So that the session does not go on with limits and secret files of long ago.
	if holder != "" {
		if _, err := h.refresh(ctx, a, name, holder); err != nil {
			fmt.Fprintln(h.errOut, "WARNING: the agent keeps the settings it had:", err)
		}
	}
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
	release, err := h.claim(ctx, name)
	if err != nil {
		return err
	}
	defer release()
	a, _, _, done, err := h.reach(ctx, name)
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
