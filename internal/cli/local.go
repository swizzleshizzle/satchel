package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compat"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/job"
	"satchel/internal/move"
	"satchel/internal/proof"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

// What the commands for sessions on this machine share.

const (
	// replicaTarget is where the container has this machine's local replicas. It
	// is below a folder that snapshots leave out.
	replicaTarget = move.ReplicaTarget

	agentKeyLifetime = 30 * time.Minute
	// idleWait is long: at its first start an agent records the whole base image
	// before it joins the tailnet.
	idleWait    = 15 * time.Minute
	restoreWait = 2 * time.Hour
	// checkWait is for an agent that has just answered.
	checkWait   = time.Minute
	cleanupWait = 2 * time.Minute
	answerWait  = 20 * time.Second
)

type containers interface {
	runtime.Runtime
	ProofSecret(ctx context.Context, name string) (proof.Secret, error)
	CheckMounts(ctx context.Context, binPath, image string) error
}

type sessionAgent interface {
	Configure(ctx context.Context, s agent.Settings) error
	Restore(ctx context.Context, ref snapshot.Ref) error
	Snapshot(ctx context.Context) error
	SnapshotReadBack(ctx context.Context) error
	WaitState(ctx context.Context, want string, timeout time.Duration) (agent.Status, error)
	StartJob(ctx context.Context, spec job.Spec) error
	ResumeJob(ctx context.Context) error
	Status(ctx context.Context) (agent.Status, error)
	StopJob(ctx context.Context) (wasRunning bool, err error)
	Facts(ctx context.Context) (compat.Facts, error)
	PushSecrets(ctx context.Context, files []agent.SecretFile) error
	FetchSecrets(ctx context.Context) ([]agent.SecretFile, error)
	Promote(ctx context.Context, hostname string) error
}

// home is this machine as the commands use it.
type home struct {
	config     config.Config
	dir        string // satchel's own folder: locks, logs and kept secrets
	backends   []backend.Backend
	tailnet    move.Mesh
	store      *store.Store
	domain     func(name string) (crypt.Domain, error)
	book       session.Book
	containers containers
	bin        string        // the satchel binary the containers run
	starts     *starts.Store // the agents that satchel has started, and may talk to
	// join puts the CLI in the tailnet until leave is called.
	join func(ctx context.Context) (agents func(hostname string, known proof.Known) sessionAgent, leave func() error, err error)
	mint func(ctx context.Context) (string, error) // a key for a session's agent
	// forget removes the tailnet device of a node that is gone, which would
	// otherwise keep the name.
	forget func(ctx context.Context, hostname string) error
	// rentals says what became of a rented machine; nil if none is set up.
	rentals compute.Provider

	// retryEvery is how often a started container is tried again and looked at.
	retryEvery  time.Duration
	retryFor    time.Duration // how long an agent that refuses a key is tried
	scanFor     time.Duration // how long one that does not listen for it yet is
	answerFor   time.Duration // how long a command waits to hear from an agent
	out, errOut io.Writer
}

func loadHome(cmd *cobra.Command) (home, error) {
	e, err := loadEnv(cmd.ErrOrStderr())
	if err != nil {
		return home{}, err
	}
	bin, err := os.Executable()
	if err != nil {
		return home{}, fmt.Errorf("find the satchel binary: %w", err)
	}
	started := starts.New(filepath.Join(config.Dir(), startsFolder))
	net := networkFor(cmd.Context(), e.config, started.HasDevice)
	// A move.Mesh has no HomeKey, so no session can get one by mistake.
	var sessions move.Mesh = net
	return home{
		rentals:    rentalsFor(e.config),
		config:     e.config,
		dir:        config.Dir(),
		backends:   e.replicas,
		tailnet:    sessions,
		store:      e.store,
		domain:     e.domain,
		book:       e.book,
		containers: runtime.NewDocker(runtime.Exec(e.config.DockerBin, e.config.DockerHost)),
		bin:        bin,
		starts:     started,
		join: func(ctx context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
			n, err := startCLINode(ctx, net.HomeKey, joinAsHome)
			if err != nil {
				return nil, nil, err
			}
			return func(hostname string, known proof.Known) sessionAgent { return n.Agent(hostname, known) }, n.Close, nil
		},
		mint: func(ctx context.Context) (string, error) {
			return sessions.SessionKey(ctx, agentKeyLifetime)
		},
		forget:     net.DeleteDeviceByHostname,
		retryEvery: 2 * time.Second,
		retryFor:   time.Minute,
		scanFor:    idleWait,
		answerFor:  answerWait,
		out:        cmd.OutOrStdout(),
		errOut:     cmd.ErrOrStderr(),
	}, nil
}

// onHome makes a command's RunE. Ctrl-C and a lost terminal end the context
// rather than the process, so that what was started is cleared away.
func onHome(what string, run func(cmd *cobra.Command, h home, args []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
		defer stop()
		cmd.SetContext(ctx)
		h, err := loadHome(cmd)
		if err == nil {
			err = run(cmd, h, args)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		return nil
	}
}

// startsFolder is where satchel's own folder has the starts.
const startsFolder = "agents"

// connect joins the tailnet; done leaves it. agents makes clients that talk to
// the session's agent on holder and to no other, whatever answers to the
// hostname. The session's lock must be held.
func (h home) connect(ctx context.Context, name string) (
	agents func(hostname, holder string) sessionAgent, done func(), err error) {
	if err := h.recall(ctx, name); err != nil {
		// It is only needed if the session is here, and then there is an error.
		fmt.Fprintln(h.errOut, "WARNING: satchel cannot tell the agent of the container here from another:", err)
	}
	join, leave, err := h.join(ctx)
	if err != nil {
		return nil, nil, err
	}
	agents = func(hostname, holder string) sessionAgent { return join(hostname, h.starts.Known(name, holder)) }
	return agents, func() {
		if err := leave(); err != nil {
			fmt.Fprintln(h.errOut, "satchel:", err)
		}
	}, nil
}

var validRunID = regexp.MustCompile(`^[0-9a-f]{16}$`)

// recall reads the secret of the container here out of it if satchel has no
// record of that very one, as after its folder was lost, or the user has put
// another container in place.
func (h home) recall(ctx context.Context, name string) error {
	state, err := h.containers.State(ctx, containerName(name))
	if err != nil || state.Status == "" {
		return nil // whoever needs the container will hear why
	}
	all, err := h.starts.Of(name)
	if err != nil {
		return err
	}
	id := state.RunID
	if !validRunID.MatchString(id) {
		id = "unlabelled"
	} else if slices.ContainsFunc(all, func(st starts.Start) bool { return starts.Here(st) && st.ID == id }) {
		return nil
	}
	secret, err := h.containers.ProofSecret(ctx, containerName(name))
	if err != nil {
		return err
	}
	if err := h.starts.Add(name, starts.Start{ID: id, Holder: starts.Local, Secret: secret}); err != nil {
		return err
	}
	if err := h.starts.Retire(ctx, name, h.tailnet.DeleteDevice,
		func(st starts.Start) bool { return starts.Here(st) && st.ID != id }); err != nil {
		fmt.Fprintln(h.errOut, "WARNING: could not clear up after an earlier container of the session:", err)
	}
	return nil
}

// docker is how the user is told to run it: the first one on PATH may be another.
func (h home) docker() string {
	return "DOCKER_HOST=" + h.config.DockerHost + " " + h.config.DockerBin
}

func containerName(session string) string { return "satchel-" + session }

// replicas returns the replicas as an agent in a container here is to have
// them, and the folders that have to be mounted for that.
func (h home) replicas() ([]config.ReplicaConfig, []runtime.Mount, error) {
	var sent []config.ReplicaConfig
	var mounts []runtime.Mount
	for _, r := range h.config.Replicas {
		if r.Kind == "local" {
			// docker would make an empty folder of one that is not there, which
			// may be a disk that is not attached, and would take a relative path
			// for the name of a volume.
			info, err := os.Stat(r.Path)
			switch {
			case err != nil:
				return nil, nil, fmt.Errorf("replica %q: folder is not available: %w", r.Name, err)
			case !info.IsDir() || !filepath.IsAbs(r.Path) || strings.Contains(r.Path, ":"):
				return nil, nil, fmt.Errorf("replica %q: %q must be a folder, with an absolute path without a colon", r.Name, r.Path)
			}
			target := fmt.Sprintf("%s%d", replicaTarget, len(mounts))
			mounts = append(mounts, runtime.Mount{Source: r.Path, Target: target})
			r.Path = target
		}
		sent = append(sent, r)
	}
	return sent, mounts, nil
}

// checkImage runs the mount check, which is also what downloads an image.
func (h home) checkImage(ctx context.Context, image string) error {
	fmt.Fprintf(h.out, "Checking the image %s (it may be downloaded first)...\n", image)
	return h.containers.CheckMounts(ctx, h.bin, image)
}

// checkBinary makes sure that there is a file to mount.
func (h home) checkBinary() error {
	info, err := os.Stat(h.bin)
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("not a file")
	}
	if err != nil {
		return fmt.Errorf("the satchel binary %s: %w", h.bin, err)
	}
	return nil
}

func (h home) settings(name string, d crypt.Domain, image string, newSession bool, replicas []config.ReplicaConfig) agent.Settings {
	return agent.Settings{
		Session: name, Domain: d, ChunkerPol: h.config.ChunkerPol, Replicas: backend.Lend(replicas, name),
		BaseImage: image, AllowedLogins: h.config.AllowedLogins, NewSession: newSession,
		ForwardPorts: h.config.ForwardPorts, SecretFiles: h.config.SecretFiles,
		// The commands that make or start a container do so for this machine.
		Holder: "local",
	}
}

// create runs a container for a session that has none, has setUp make it ready,
// and removes it again if either fails. The device called hostname is deleted,
// so the session must be known to be leased to this machine, unless hostname is
// one that only a move uses.
func (h home) create(ctx context.Context, name, hostname, image string, mounts []runtime.Mount, setUp func() error) error {
	container := containerName(name)
	// The last look was before the image check and joining the tailnet. Another
	// command may have started one since, whose node must not be deleted.
	switch state, err := h.containers.State(ctx, container); {
	case err != nil:
		return err
	case state != (runtime.State{}):
		return fmt.Errorf("the container %s has appeared meanwhile (%s), so nothing is done to it", container, state.Status)
	}
	if err := h.forget(ctx, hostname); err != nil {
		return err
	}
	key, err := h.mint(ctx)
	if err != nil {
		return err
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return fmt.Errorf("label the container: %w", err)
	}
	run := hex.EncodeToString(id[:])
	// There is no container, so what is noted is about ones that are gone.
	if err := h.starts.Retire(ctx, name, h.tailnet.DeleteDevice, starts.Here); err != nil {
		return err
	}
	secret := proof.New()
	if err := h.starts.Add(name, starts.Start{ID: run, Holder: starts.Local, Secret: secret}); err != nil {
		return err
	}
	fmt.Fprintln(h.out, "Starting the container...")
	err = h.containers.Run(ctx, runtime.ContainerSpec{
		Name: container, Hostname: hostname, Image: image,
		Env:     map[string]string{"SATCHEL_SESSION": name, "TS_AUTHKEY": key, proof.Env: string(secret)},
		BinPath: h.bin, Mounts: mounts, GPUs: true,
		MemoryGB: h.config.MemoryGB, ShmGB: h.config.ShmGB, RunID: run,
	})
	if err == nil {
		err = setUp()
	}
	if err != nil {
		return h.removeCreated(ctx, name, hostname, run, err)
	}
	return nil
}

// removeCreated removes the container that the run labelled run made, if it made
// one, and says how that went. One of the same name that it did not make stays.
func (h home) removeCreated(ctx context.Context, name, hostname, run string, cause error) error {
	container := containerName(name)
	// cause may be that ctx has ended.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupWait)
	defer cancel()
	byHand := "remove it yourself with `" + h.docker() + " rm -f " + container + "`"
	state, err := h.containers.State(ctx, container)
	if err != nil {
		return errors.Join(cause, fmt.Errorf("could not look for the container %s; if this command left one, %s: %w",
			container, byHand, err))
	}
	made := func(st starts.Start) bool { return st.ID == run }
	if state.RunID != run {
		return errors.Join(cause, h.starts.Retire(ctx, name, h.tailnet.DeleteDevice, made))
	}
	if err := h.containers.Remove(ctx, container); err != nil {
		return errors.Join(cause, fmt.Errorf("the container %s that was started could not be removed, so %s: %w",
			container, byHand, err))
	}
	cause = fmt.Errorf("%w (the container %s that was started has been removed)", cause, container)
	if err := h.starts.Retire(ctx, name, h.tailnet.DeleteDevice, made); err != nil {
		cause = errors.Join(cause, err)
	}
	if err := h.forget(ctx, hostname); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}
