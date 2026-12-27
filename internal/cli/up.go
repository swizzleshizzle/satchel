package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/move"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

func newUpCmd() *cobra.Command {
	var takeOver bool
	var image, accept string
	cmd := &cobra.Command{
		Use:   "up <name>",
		Short: "Start a session here again, from its stopped container or its last confirmed snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: onHome("up", func(cmd *cobra.Command, h home, args []string) error {
			return runUp(cmd.Context(), h, args[0], takeOver, image, accept)
		}),
	}
	cmd.Flags().BoolVar(&takeOver, "take-over", false,
		"take a session that has no lease, or whose rented machine is gone; only if no other machine runs it")
	cmd.Flags().StringVar(&image, "image", "",
		"the image the session was made from, if it is not the configured base_image")
	cmd.Flags().StringVar(&accept, "accept", "",
		"the ID of the snapshot to start, when satchel asks about one that it did not confirm")
	return cmd
}

// runUp never replaces or removes a container that it did not make.
func runUp(ctx context.Context, h home, name string, takeOver bool, image, accept string) error {
	if accept != "" && !snapshot.ValidID(accept) {
		return fmt.Errorf("--accept: %q is not the ID of a snapshot", accept)
	}
	if image != "" {
		if err := runtime.CheckImage(image); err != nil {
			return err
		}
	}
	d, err := h.domain(name) // checks the name
	if err != nil {
		return err
	}
	// again is this command with what it was given, for the user to repeat.
	again := func(takeOver bool, accept string) string {
		line := "satchel up " + name
		if takeOver {
			line += " --take-over"
		}
		if image != "" {
			line += " --image " + image
		}
		if accept != "" {
			line += " --accept " + accept
		}
		return line
	}
	unlock, err := h.lock(name)
	if err != nil {
		return err
	}
	// A move that a reboot cut off may have left one, whatever becomes of this.
	defer h.strays(ctx)
	defer unlock()
	defer h.sweep(ctx, name)
	// What a rolled back move still owes is done first.
	noted, err := h.unfinished(ctx, name)
	if err != nil {
		return err
	}
	if noted {
		h.finish(ctx, name)
	}
	leased := true
	lost := "" // the rented holder whose machine is gone
	switch l, err := session.GetLease(ctx, h.store, d, name); {
	case errors.Is(err, backend.ErrNotFound):
		leased = false
		if !takeOver {
			return fmt.Errorf("session %q has no lease, so where it runs is unknown. If no other machine runs it, "+
				"use `%s`", name, again(true, accept))
		}
	case err != nil:
		return err
	case l.Holder != "local" && noted:
		if !takeOver {
			return fmt.Errorf("session %q is in the container here, left by a move that was rolled back, but its lease "+
				"still says %s: `satchel up %s --take-over` writes it back", name, l.Holder, name)
		}
		lost = l.Holder
	case l.Holder != "local":
		if !takeOver {
			return fmt.Errorf("session %q is running on %s: `satchel move %s --to local` brings it back. If that "+
				"machine is gone, `%s` starts its snapshot here. %s", name, l.Holder, name,
				again(true, accept), move.WayOut(h.starts, l.Holder, name))
		}
		if err := h.checkGone(ctx, name, l.Holder); err != nil {
			return err
		}
		lost = l.Holder
	}
	takeLease := func() error {
		// With --take-over it is written even if it reads local, as another
		// replica may not.
		if leased && lost == "" && !takeOver {
			return nil
		}
		expect := lost
		if leased && lost == "" {
			expect = "local"
		}
		// What follows needs the records. If they cannot be read, nothing would run
		// here, and the lease must not say that it does.
		if _, err := h.starts.Of(name); err != nil {
			return err
		}
		if err := session.SetLease(ctx, h.store, d,
			session.Lease{Session: name, Holder: "local", Since: time.Now().UTC()}, expect); err != nil {
			return err
		}
		if lost == "" {
			return nil
		}
		// Only now is the machine given up: a rented agent that has lost its device
		// can never be reached again. A host can keep the device alive elsewhere.
		if err := h.starts.Unplug(ctx, name, h.tailnet.DeleteDevice,
			func(st starts.Start) bool { return st.Holder == lost }); err != nil {
			fmt.Fprintf(h.errOut, "WARNING: could not delete the tailnet device of %s. A move or `satchel up` tries "+
				"again once that machine is gone: %v\n", lost, err)
		}
		return nil
	}

	state, err := h.containers.State(ctx, containerName(name))
	if err != nil {
		return err
	}
	if accept != "" && state.Status != "" {
		return fmt.Errorf("the container %s is here (%s) and holds the session, so no snapshot is needed: run this again "+
			"without --accept. To start the snapshot instead, set the container aside with `%s stop %s` and `%s rename %s %s-old`",
			containerName(name), state.Status, h.docker(), containerName(name), h.docker(), containerName(name), containerName(name))
	}
	if state.Status == "running" && (takeOver || noted) || lost != "" && state.Status != "" && !noted {
		return h.takeBack(ctx, name, d, state, noted, leased && lost == "", takeLease)
	}
	switch state.Status {
	case "":
		return h.upFresh(ctx, name, image, accept, d, func(accept string) string { return again(takeOver, accept) }, takeLease)
	case "exited", "created":
		return h.upStopped(ctx, name, d, state, takeLease)
	case "running":
		return h.upRunning(ctx, name, d, state.Image)
	case "paused":
		return h.upPaused(ctx, name, takeLease)
	default:
		return fmt.Errorf("the container %s is %s, so it is left alone", containerName(name), state.Status)
	}
}

// maxListed is how many unconfirmed snapshots a question lists.
const maxListed = 10

// choose returns the snapshot to start: the confirmed one, or the one the user
// accepts. If somebody has added newer ones, or no save was ever confirmed, only
// the user can say which it is. again is the command that accepts one.
func (h home) choose(ctx context.Context, name, accept string, d crypt.Domain, again func(accept string) string) (snapshot.Manifest, snapshot.Ref, error) {
	fail := func(err error) (snapshot.Manifest, snapshot.Ref, error) {
		return snapshot.Manifest{}, snapshot.Ref{}, err
	}
	// The list of files is read too, so that damage to it shows before anything is changed.
	read := func(look session.Look, ref snapshot.Ref) (snapshot.Manifest, snapshot.Ref, error) {
		m, _, err := snapshot.Read(ctx, h.store, d, name, ref)
		if errors.Is(err, store.ErrCorrupt) {
			err = others(look, ref.ID, name, again, err)
		}
		return m, ref, err
	}
	if accept != "" {
		look, err := h.book.Look(ctx, name)
		// A damaged note is one reason to accept a snapshot.
		if errors.Is(err, store.ErrCorrupt) {
			look.All, err = snapshot.IDs(ctx, h.store, name)
		}
		if err != nil {
			return fail(err)
		}
		if !slices.Contains(look.All, accept) {
			return fail(fmt.Errorf("session %q has no snapshot %s: `satchel ls %s` lists them", name, accept, name))
		}
		// What is known of the confirmed one still holds.
		if look.Confirmed && look.Snapshot.ID == accept {
			return read(look, look.Snapshot)
		}
		ref, err := snapshot.Pin(ctx, h.store, d, name, accept)
		if err != nil {
			return fail(others(look, accept, name, again, err))
		}
		return read(look, ref)
	}
	look, err := h.book.Settle(ctx, name)
	if errors.Is(err, store.ErrCorrupt) {
		return fail(fmt.Errorf("%w\n`satchel ls %s` lists the snapshots. If you know which one to start, `%s` does it",
			err, name, again("<id>")))
	}
	if err != nil {
		return fail(err)
	}
	if !look.Confirmed {
		return fail(fmt.Errorf("nothing was started: no snapshot of %q is confirmed yet. It was last saved by an older version of "+
			"satchel, or its first save was cut off. The newest one is %s (%s).\n"+
			"If only you could write to your storage since then, start it: `%s`\n"+
			"Otherwise someone else may have added it, such as the owner of a machine you rented. `satchel ls %s` lists them all",
			name, look.Snapshot.ID, taken(look.Snapshot.ID), again(look.Snapshot.ID), name))
	}
	if look.Missing() {
		return fail(others(look, look.Snapshot.ID, name, again,
			fmt.Errorf("the confirmed snapshot %s of %q is not in the storage any more", look.Snapshot.ID, name)))
	}
	if len(look.Newer) > 0 {
		return fail(ask(look, name, again))
	}
	for _, line := range look.Warnings(name) {
		fmt.Fprintln(h.errOut, line)
	}
	return read(look, look.Snapshot)
}

// ask is the question which snapshot to start, as there are newer ones that home
// did not confirm. It proposes none of several: a forger picks the times.
func ask(look session.Look, name string, again func(accept string) string) error {
	var text strings.Builder
	fmt.Fprintf(&text, "nothing was started: %q has snapshots that are newer than the confirmed one and were never confirmed:\n", name)
	shown := look.Newer[max(0, len(look.Newer)-maxListed):]
	for _, id := range slices.Backward(shown) {
		fmt.Fprintf(&text, "  %s  (%s)\n", id, taken(id))
	}
	if more := len(look.Newer) - len(shown); more > 0 {
		fmt.Fprintf(&text, "  and %d older ones: `satchel ls %s` lists them all\n", more, name)
	}
	pick := "<id>"
	if len(look.Newer) == 1 {
		pick = look.Newer[0]
	}
	fmt.Fprintf(&text, "Either a save was cut off before satchel could confirm it, or someone with access to the storage added them, "+
		"such as the owner of a machine you rented earlier. That person can also choose the time.\n"+
		"If a `satchel snapshot` or a move was cut off at such a time, and you trust the owners of the machines you rented, "+
		"start what it saved: `%s`\n"+
		"Otherwise start the confirmed one (%s): `%s`", again(pick), taken(look.Snapshot.ID), again(look.Snapshot.ID))
	return errors.New(text.String())
}

// others adds to err, about the snapshot id that cannot be started, which ones the
// user could start instead.
func others(look session.Look, id, name string, again func(accept string) string, err error) error {
	var older, newer []string
	for _, other := range look.All {
		switch {
		case other == id:
		case look.Confirmed && other > look.Snapshot.ID:
			newer = append(newer, other)
		default:
			older = append(older, other)
		}
	}
	if len(older) > 0 {
		err = fmt.Errorf("%w\nsatchel does not take another one by itself. There are %s: `%s` starts one, without the work "+
			"done after it", err, session.Newest(older), again("<id>"))
	}
	if len(newer) > 0 {
		err = fmt.Errorf("%w\nThere are also newer ones that are not confirmed (%s). Someone with access to the storage "+
			"may have added them: accept one only if you know that a save was cut off then", err, session.Newest(newer))
	}
	if len(older)+len(newer) == 0 {
		return fmt.Errorf("%w\nThe storage has no other snapshot of it. If you have a backup of a replica, put its files back", err)
	}
	return fmt.Errorf("%w\n`satchel ls %s` lists them all", err, name)
}

// taken is when a snapshot was made, for a message.
func taken(id string) string { return snapshot.Time(id).Local().Format("2 Jan 2006 15:04 MST") }

// upFresh restores the snapshot that counts into a new container.
func (h home) upFresh(ctx context.Context, name, image, accept string, d crypt.Domain, again func(accept string) string,
	takeLease func() error) error {
	m, ref, err := h.choose(ctx, name, accept, d, again)
	if errors.Is(err, snapshot.ErrNoSnapshot) {
		return fmt.Errorf("%w, and there is no container here: start it with `satchel new %s`", err, name)
	}
	if err != nil {
		return err
	}
	if err := runtime.TrustImage(m.BaseImage, h.config.BaseImage, image); err != nil {
		return err
	}
	replicas, mounts, err := h.replicas()
	if err != nil {
		return err
	}
	if err := h.checkBinary(); err != nil {
		return err
	}
	// The snapshot holds only what differs from the image it was made from.
	if err := h.checkImage(ctx, m.BaseImage); err != nil {
		return err
	}
	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if accept != "" {
		passed, err := h.book.Accept(ctx, name, ref, m.BaseImage)
		if err != nil {
			return err
		}
		fmt.Fprintf(h.out, "Snapshot %s is confirmed now.\n", ref.ID)
		if len(passed) > 0 {
			fmt.Fprintf(h.out, "Newer ones are passed over from now on: %s\n", session.Newest(passed))
		}
	}
	if err := takeLease(); err != nil {
		return err
	}
	restoring := false
	err = h.create(ctx, name, containerName(name), m.BaseImage, mounts, func() error {
		a := agents(containerName(name), "local")
		fmt.Fprintln(h.out, "Waiting for the agent...")
		if _, err := h.waitAgent(ctx, containerName(name), a, "idle", idleWait); err != nil {
			return err
		}
		if err := a.Configure(ctx, h.settings(name, d, m.BaseImage, false, replicas)); err != nil {
			return err
		}
		fmt.Fprintf(h.out, "Restoring snapshot %s...\n", m.ID)
		restoring = true
		if err := a.Restore(ctx, ref); err != nil {
			return err
		}
		st, err := h.waitAgent(ctx, containerName(name), a, "ready", restoreWait)
		if err == nil && st.LeftOut > 0 {
			fmt.Fprintln(h.out, move.LeftOut(name, st.LeftOut))
		}
		return err
	})
	if err != nil && restoring && ctx.Err() == nil {
		return fmt.Errorf("%w\nIf data of the snapshot is damaged, trying again won't help. `satchel ls %s` then lists the others, "+
			"and `%s` starts one", err, name, again("<id>"))
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(h.out, "Restored snapshot %s into a new container.\nReady: ssh root@%s\n", m.ID, containerName(name))
	return nil
}

// upStopped starts a stopped container again. What is in it is newer than any
// snapshot, so nothing is restored.
func (h home) upStopped(ctx context.Context, name string, d crypt.Domain, state runtime.State, takeLease func() error) (err error) {
	container := containerName(name)
	replicas, err := h.asMade(ctx, name)
	if err != nil {
		return err
	}
	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if err := takeLease(); err != nil {
		return err
	}
	// Looked at again: another `up` may have started it while this one joined.
	switch now, err := h.containers.State(ctx, container); {
	case err != nil:
		return err
	case now.Status != state.Status:
		return fmt.Errorf("the container %s is %q now and was %q a moment ago, so it is left alone", container, now.Status, state.Status)
	}
	// Before the start: the agent joins by itself if its old key still works.
	if err := h.unplugHere(ctx, name); err != nil {
		return err
	}
	fmt.Fprintln(h.out, "Starting the container...")
	if err := h.containers.Start(ctx, container); err != nil {
		return err
	}
	defer func() {
		var unfinished unfinishedRestore
		if err != nil && !errors.As(err, &unfinished) {
			err = fmt.Errorf("%w\nThe container was started but is not set up. It holds your work, so do not remove it: "+
				"run `%s stop %s`, then `satchel up %s` again", err, h.docker(), container, name)
		}
	}()
	fmt.Fprintln(h.out, "Waiting for the agent...")
	if err := h.rekey(ctx, container); err != nil {
		return err
	}
	a, err := h.started(ctx, agents, name)
	if err != nil {
		return err
	}
	if _, err := h.waitAgent(ctx, container, a, "idle", idleWait); err != nil {
		return err
	}

	err = h.setUp(ctx, a, name, d, state.Image, replicas, func() (agent.Status, error) {
		return h.waitAgent(ctx, container, a, "idle", checkWait)
	})
	if errors.As(err, new(unfinishedRestore)) {
		fmt.Fprintf(h.out, "Started the stopped container %s again; nothing was restored.\n", container)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(h.out, "Started the stopped container again; nothing was restored.\nReady: ssh root@%s\n", container)
	return nil
}

// setUp gives an agent that was started again its settings, which it keeps in
// memory only, and makes sure that what it holds may be used.
func (h home) setUp(ctx context.Context, a sessionAgent, name string, d crypt.Domain, image string,
	replicas []config.ReplicaConfig, status func() (agent.Status, error)) error {
	// The agent remembers for good that a session is new, so only a listing that
	// worked and found nothing may say so.
	_, _, listErr := snapshot.LatestTime(ctx, h.store, name)
	newSession := errors.Is(listErr, snapshot.ErrNoSnapshot)
	if newSession || listErr == nil {
		listErr = nil
	} else {
		fmt.Fprintf(h.errOut, "WARNING: could not list the snapshots: %v\n", listErr)
	}
	if err := a.Configure(ctx, h.settings(name, d, image, newSession, replicas)); err != nil {
		return err
	}
	// Only a configured agent knows whether what it holds may be used.
	st, err := status()
	if err != nil {
		return err
	}
	if st.NeedsRestore {
		if listErr != nil {
			// The agent may only be missing the word that the session is new.
			return fmt.Errorf("the agent wants a restore, but the snapshots could not be listed, so this may be "+
				"a session that was never saved: do not remove the container before trying again: %w", listErr)
		}
		return unfinishedRestore{h, name}
	}
	return nil
}

// started waits for the agent of a container that was just started, which may be
// one that was never given its name.
func (h home) started(ctx context.Context, agents func(hostname, holder string) sessionAgent, name string) (sessionAgent, error) {
	container := containerName(name)
	either := &eitherName{h: h, agents: agents, name: name}
	if _, err := h.waitAgent(ctx, container, either, "", idleWait); err != nil {
		return nil, err
	}
	if either.hostname != container {
		if err := h.adopt(ctx, agents, name, "local"); err != nil {
			return nil, err
		}
	}
	return agents(container, "local"), nil
}

// eitherName waits, as waitAgent does, for an answer under either name.
type eitherName struct {
	h        home
	agents   func(hostname, holder string) sessionAgent
	name     string
	hostname string // the one that answered
}

func (e *eitherName) WaitState(ctx context.Context, _ string, timeout time.Duration) (agent.Status, error) {
	_, hostname, st, err := e.h.find(ctx, e.agents, e.name, "local", timeout)
	e.hostname = hostname
	return st, err
}

// upRunning is `up` for a container that runs. There is something to do only if
// its agent was never given its name by a move, or has lost its place in the
// tailnet, as a bare `docker restart` makes it.
func (h home) upRunning(ctx context.Context, name string, d crypt.Domain, image string) error {
	container := containerName(name)
	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	_, hostname, st, err := h.find(ctx, agents, name, "local", h.answerFor)
	switch {
	case err != nil:
		if err := h.reconnect(ctx, agents, name, d, image); err != nil {
			return h.notReconnected(name, err)
		}
		fmt.Fprintf(h.out, "Reconnected the running container; nothing was restored.\nReady: ssh root@%s\n"+
			"If a job was running before, `satchel run %s` starts it again.\n", container, name)
		return nil
	case hostname != container && !st.NeedsRestore:
		if err := h.adopt(ctx, agents, name, "local"); err != nil {
			return err
		}
		fmt.Fprintf(h.out, "Ready: ssh root@%s\n", container)
		return nil
	}
	return fmt.Errorf("session %q is already running here. If it never became ready, as after a start by hand or "+
		"an `up` that was interrupted, stop it with `%s stop %s`, then run `satchel up %s` again",
		name, h.docker(), container, name)
}

// reconnect gives a new key, and today's settings, to the agent of a running
// container that does not answer and that is known to be the session.
func (h home) reconnect(ctx context.Context, agents func(hostname, holder string) sessionAgent, name string, d crypt.Domain,
	image string) error {
	container := containerName(name)
	replicas, err := h.asMade(ctx, name)
	if err != nil {
		return err
	}
	fmt.Fprintln(h.out, "The container runs, but its agent does not answer; giving it a new key...")
	hostname, _, err := h.rejoin(ctx, agents, name)
	if err != nil {
		return err
	}
	if hostname != container {
		if err := h.adopt(ctx, agents, name, "local"); err != nil {
			return err
		}
	}
	a := agents(container, "local")
	return h.setUp(ctx, a, name, d, image, replicas, func() (agent.Status, error) { return h.hear(ctx, a) })
}

// notReconnected says what is left to do after reconnect failed.
func (h home) notReconnected(name string, err error) error {
	var unfinished unfinishedRestore
	if errors.As(err, &unfinished) {
		return err
	}
	container := containerName(name)
	return fmt.Errorf("the container %s runs, but its agent could not be reconnected: %w\nIt holds your work, so do not "+
		"remove it: run `%s stop %s`, then `satchel up %s`", container, err, h.docker(), container, name)
}

// upPaused sets going again what a move that was killed left paused. No move of
// this machine's can be running: the lock is held.
func (h home) upPaused(ctx context.Context, name string, takeLease func() error) error {
	container := containerName(name)
	agents, done, err := h.connect(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if err := takeLease(); err != nil {
		return err
	}
	if err := h.containers.Unpause(ctx, container); err != nil {
		return err
	}
	fmt.Fprintln(h.out, "Unpaused the container, which a move that was cut off had left paused.")
	_, hostname, _, err := h.find(ctx, agents, name, "local", h.answerFor)
	if err != nil {
		if hostname, _, err = h.rejoin(ctx, agents, name); err != nil {
			return fmt.Errorf("the container is running again, but its agent does not answer: %w", err)
		}
	}
	if hostname != container {
		if err := h.adopt(ctx, agents, name, "local"); err != nil {
			return err
		}
	}
	fmt.Fprintf(h.out, "Ready: ssh root@%s\nThe move stopped the job: `satchel run %s` starts it again. It may also "+
		"have left a rented machine behind, which `satchel ls` shows.\n", container, name)
	return nil
}

// rejoin gives a new key to an agent that a pause has cost its place in the
// tailnet, and waits for it.
func (h home) rejoin(ctx context.Context, agents func(hostname, holder string) sessionAgent, name string) (string,
	agent.Status, error) {
	container := containerName(name)
	// The old device would keep the name.
	if err := h.unplugHere(ctx, name); err != nil {
		return "", agent.Status{}, err
	}
	if err := h.rekey(ctx, container); err != nil {
		return "", agent.Status{}, err
	}
	_, hostname, st, err := h.find(ctx, agents, name, "local", 3*h.answerFor)
	return hostname, st, err
}

// unplugHere deletes the tailnet devices of the container here, which is about to
// get a new one. Without its secret nothing is deleted: then no agent can be heard,
// and the one here may be well.
func (h home) unplugHere(ctx context.Context, name string) error {
	if _, err := h.starts.Known(name, "local").Secrets(); err != nil {
		return err
	}
	for _, gone := range []string{containerName(name), containerName(name) + "-incoming"} {
		if err := h.forget(ctx, gone); err != nil {
			return err
		}
	}
	return h.starts.Unplug(ctx, name, h.tailnet.DeleteDevice, starts.Here)
}

// checkGone lets a lease be taken from a rented machine only when Vast says that
// there is nothing left of it to run the session.
func (h home) checkGone(ctx context.Context, name, holder string) error {
	refuse := fmt.Sprintf("session %q is running on %s, so it is not taken over", name, holder)
	id, rented, err := compute.InstanceOf(holder)
	if !rented || err != nil {
		return fmt.Errorf("%s: the holder is no rented machine of Vast's", refuse)
	}
	if h.rentals == nil {
		return fmt.Errorf("%s: there is no api_key under [vast] in the config, so it cannot be asked about", refuse)
	}
	known, err := h.checkOthersGone(ctx, name, holder, refuse)
	if err != nil {
		return err
	}
	in, err := h.rentals.Get(ctx, id)
	// Whatever another's machine does, it does not run this session.
	if err == nil && !known && move.Anothers(in.Label, name) {
		fmt.Fprintf(h.out, "The lease names instance %s, which is not this session's: its label is %q. No machine of the "+
			"session's is running.\n", id, in.Label)
		return nil
	}
	switch {
	case errors.Is(err, compute.ErrNoInstance):
		fmt.Fprintf(h.out, "Instance %s is gone. Work done on it since its last snapshot is lost.\n", id)
	case err != nil:
		return fmt.Errorf("%s: could not ask Vast about it: %w", refuse, err)
	case in.Dead:
		fmt.Fprintf(h.out, "Instance %s is %s. Work done on it since its last snapshot is lost; `satchel destroy %s` "+
			"ends it once the session is here.\n", id, in.Status, id)
	case in.Label == "" && !known:
		return fmt.Errorf("%s: Vast says it is %q, its label is \"\", and satchel has no record of starting it for the session, so it "+
			"is not known whose it is. If it is not the session's, give it any other label in the Vast console; if it is, "+
			"end it there, which loses the work since the last snapshot. `satchel up %s --take-over` then starts that "+
			"snapshot here", refuse, in.Status, name)
	default:
		return fmt.Errorf("%s: Vast says it is %q. `satchel move %s --to local` brings it back. %s", refuse, in.Status,
			name, move.WayOut(h.starts, holder, name))
	}
	return nil
}

// checkOthersGone refuses if a machine of the session is still there, but for the
// one that the lease names: a rented host can have written another's number into
// it. The session's are those that home started and, if the one named is not
// among them, those labelled for it. known is whether home started the one named.
func (h home) checkOthersGone(ctx context.Context, name, holder, refuse string) (known bool, err error) {
	all, err := h.starts.Of(name)
	if err != nil {
		return false, fmt.Errorf("%s: %w", refuse, err)
	}
	named := func(st starts.Start) bool { return st.Holder == holder }
	known = slices.ContainsFunc(all, named)
	others := slices.DeleteFunc(all, func(st starts.Start) bool { return named(st) || starts.Here(st) })
	if known && len(others) == 0 {
		return known, nil
	}
	there, err := h.rentals.List(ctx)
	if err != nil {
		return false, fmt.Errorf("%s: could not ask Vast about the machines rented for it: %w", refuse, err)
	}
	for _, in := range there {
		owner, ok := move.LabelSession(in.Label)
		ours := slices.ContainsFunc(others, starts.Rented(in.ID, in.Label)) || !known && ok && owner == name
		switch {
		case !ours || compute.Holder(in.ID) == holder:
		case in.Dead:
			fmt.Fprintf(h.out, "WARNING: instance %s, which was also rented for the session, is %s and may still be billing: "+
				"`satchel destroy %s` ends it\n", in.ID, in.Status, in.ID)
		default:
			return false, fmt.Errorf("%s: instance %s was also rented for it, is still there, and may be the one that has the "+
				"session. If nothing on it is needed, `satchel destroy %s` ends it; then run this again", refuse, in.ID, in.ID)
		}
	}
	return known, nil
}

// takeBack makes sure of the lease for a container that is here, as after a move
// that could not write it back. Only a running one that answers and is whole is
// surely the session.
// here is that the lease names this machine already.
func (h home) takeBack(ctx context.Context, name string, d crypt.Domain, state runtime.State, noted, here bool,
	takeLease func() error) error {
	container := containerName(name)
	if state.Status == "running" {
		agents, done, err := h.connect(ctx, name)
		if err != nil {
			return err
		}
		defer done()
		_, hostname, st, err := h.find(ctx, agents, name, "local", h.answerFor)
		// A rollback that was killed may not have got as far as reconnecting it.
		if err != nil && (noted || here) {
			if err = h.reconnect(ctx, agents, name, d, state.Image); err == nil {
				hostname = container
				st, err = h.hear(ctx, agents(container, "local"))
			}
			if err != nil && !noted {
				return h.notReconnected(name, err)
			}
		}
		if noted && (err != nil || st.NeedsRestore) {
			return fmt.Errorf("the container %s is the session, left by a move that was rolled back, but it does not "+
				"answer as a whole one yet, so the lease is left as it is: run this again in a while: %w",
				container, cmp.Or(err, errors.New("it wants a restore")))
		}
		if err == nil && !st.NeedsRestore {
			if err := takeLease(); err != nil {
				return err
			}
			if hostname != container {
				if err := h.adopt(ctx, agents, name, "local"); err != nil {
					return err
				}
			}
			fmt.Fprintf(h.out, "The container here is the session.\nReady: ssh root@%s\n", container)
			if st.Job.State != "running" {
				fmt.Fprintf(h.out, "No job is running: if a move stopped it, `satchel run %s` starts it again.\n", name)
			}
			return nil
		}
	}
	return fmt.Errorf("the container %s here (%s) does not answer as a whole session, so it is not taken for it, and "+
		"the lease is left as it is. It may hold work that is nowhere else: to start the last snapshot instead, set it "+
		"aside with `%s stop %s` and `%s rename %s %s-old`, then run `satchel up %s --take-over` again",
		container, state.Status, h.docker(), container, h.docker(), container, container, name)
}

// unfinishedRestore is a container that only a restore from the start can put
// right. Removing it is left to the user.
type unfinishedRestore struct {
	h    home
	name string
}

func (e unfinishedRestore) Error() string {
	container := containerName(e.name)
	return fmt.Sprintf("a restore had been left unfinished in %s, so it cannot be used. Remove it with "+
		"`%s rm -f %s`, then run `satchel up %s` again for the last snapshot",
		container, e.h.docker(), container, e.name)
}

// rekey gives a started agent a key, as the one it was made with is used up. An
// agent listens for it only once it has read what it keeps, which for one that
// was stopped during its first start means recording the whole base image.
func (h home) rekey(ctx context.Context, container string) error {
	start := time.Now()
	var refused time.Time // when the agent first turned a key down
	var key string
	for {
		// A key that may have been delivered cannot be used again.
		if key == "" {
			var err error
			if key, err = h.mint(ctx); err != nil {
				return err
			}
		}
		err := h.containers.Rekey(ctx, container, key)
		if err == nil {
			return nil
		}
		since, wait := start, h.scanFor
		if !errors.Is(err, runtime.ErrNoSocket) {
			key = ""
			if refused.IsZero() {
				refused = time.Now()
			}
			since, wait = refused, h.retryFor
		}
		if state, stateErr := h.containers.State(ctx, container); stateErr == nil && gone(state.Status) {
			return errors.Join(err, h.exitedError(ctx, container))
		}
		if time.Since(since) > wait {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(h.retryEvery):
		}
	}
}
