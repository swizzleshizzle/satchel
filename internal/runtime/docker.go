// Package runtime runs a session's container on the home machine with the
// docker command.
//
// The home machine is shared, so nothing here touches a container that is not
// named as a session's.
package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"satchel/internal/proof"
)

const (
	// prefix starts the name of every container satchel may touch.
	prefix = "satchel-"
	// binTarget is where the satchel binary is in a session's container.
	binTarget = "/opt/satchel/satchel"
	// stopSeconds is longer than the job's default stop timeout: on SIGTERM the
	// agent first lets the job save.
	stopSeconds = 660
	// runLabel tells which run made a container.
	runLabel = "satchel.run"
	// agentSocket is agent.DefaultSocket, where a running agent takes a key.
	agentSocket = "/run/satchel.sock"
	logLines    = "20"
)

var (
	// ErrNotOurs refuses a container that is not a session's.
	ErrNotOurs = errors.New("not a satchel container")
	// ErrNoSocket reports that Rekey delivered nothing, as the agent does not
	// listen yet, or no longer.
	ErrNoSocket = errors.New("the agent is not listening for a key")
	// ErrMountsBroken reports that docker mounts paths of this machine as empty.
	ErrMountsBroken = errors.New("docker mounts files of this machine as empty")
)

// Runtime controls the containers of sessions.
type Runtime interface {
	Run(ctx context.Context, spec ContainerSpec) error
	Start(ctx context.Context, name string) error
	Binds(ctx context.Context, name string) ([]Mount, error)
	State(ctx context.Context, name string) (State, error)
	Pause(ctx context.Context, name string) error
	Unpause(ctx context.Context, name string) error
	Remove(ctx context.Context, name string) error
	// ReadFile returns the file at path in the container, or false if there is
	// none.
	ReadFile(ctx context.Context, name, path string) ([]byte, bool, error)
	// Owner returns who the file at path in the container belongs to, or false if
	// there is none.
	Owner(ctx context.Context, name, path string) (uid, gid int, found bool, err error)
	// Rekey gives the agent in the container a new tailnet key.
	Rekey(ctx context.Context, name, authKey string) error
	// Logs returns the last lines the container has written.
	Logs(ctx context.Context, name string) (string, error)
}

// ContainerSpec is a session's container.
type ContainerSpec struct {
	Name, Hostname, Image string
	Env                   map[string]string
	BinPath               string // the satchel binary here, mounted read only
	Mounts                []Mount
	GPUs                  bool
	MemoryGB, ShmGB       int
	RunID                 string // random, so that a later look can tell this container from another
}

// Mount is a folder of this machine that the container can write to.
type Mount struct{ Source, Target string }

// State is what docker says of a container. The zero State is no container.
type State struct {
	Status string // such as "running", "paused" or "exited"
	Image  string // what it was made from
	RunID  string // the ContainerSpec's
}

// Command is one run of the docker client.
type Command struct {
	Args  []string
	Env   []string // added to the client's environment, for values that may not be in Args
	Stdin []byte
	// Combined adds standard error to what is returned.
	Combined bool
}

// ExecFunc runs the docker client and returns its standard output. Its error
// says what docker wrote to standard error.
type ExecFunc func(ctx context.Context, c Command) ([]byte, error)

// Docker is the Runtime of the docker command.
type Docker struct{ exec ExecFunc }

var _ Runtime = (*Docker)(nil)

// NewDocker returns a Docker that runs the client with exec.
func NewDocker(exec ExecFunc) *Docker { return &Docker{exec: exec} }

// Exec runs the client at bin against the daemon at host. It takes neither from
// the environment: on some machines the first docker on PATH mounts Linux paths
// as empty folders.
func Exec(bin, host string) ExecFunc {
	return func(ctx context.Context, c Command) ([]byte, error) {
		switch {
		case !filepath.IsAbs(bin):
			return nil, fmt.Errorf("docker_bin %q is not an absolute path", bin)
		case host == "":
			return nil, errors.New("docker_host is empty")
		}
		cmd := exec.CommandContext(ctx, bin, c.Args...)
		env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
			name, _, _ := strings.Cut(entry, "=")
			// A context would be used instead of the host.
			return name == "DOCKER_HOST" || name == "DOCKER_CONTEXT"
		})
		cmd.Env = append(append(env, "DOCKER_HOST="+host), c.Env...)
		if c.Stdin != nil {
			cmd.Stdin = bytes.NewReader(c.Stdin)
		}
		cmd.WaitDelay = time.Second
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		var out bytes.Buffer
		cmd.Stdout = &out
		if c.Combined {
			// One writer for both keeps their order.
			cmd.Stderr = &out
		}
		if err := cmd.Run(); err != nil {
			said := &stderr
			if c.Combined {
				said = &out
			}
			return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(said.String()))
		}
		return out.Bytes(), nil
	}
}

func ours(name string) error {
	if !strings.HasPrefix(name, prefix) {
		return fmt.Errorf("%q: %w", name, ErrNotOurs)
	}
	return nil
}

// failed describes err without any of the secrets that went to docker.
func failed(ctx context.Context, what string, err error, secrets ...string) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("docker %s: %w", what, ctxErr)
	}
	text := err.Error()
	for _, secret := range secrets {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	// What docker or a container wrote must not steer a terminal. Lines are kept,
	// so that whoever shortens them does not lose the last, where the reason is.
	text = strings.Map(func(r rune) rune {
		if r == '\n' || unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, text)
	// Not wrapped: the original would still hold them.
	return fmt.Errorf("docker %s: %s", what, text)
}

// Run starts the agent in a new container.
func (d *Docker) Run(ctx context.Context, spec ContainerSpec) error {
	if err := ours(spec.Name); err != nil {
		return err
	}
	args := []string{"run", "-d", "--init", "--name", spec.Name}
	if spec.RunID != "" {
		args = append(args, "--label", runLabel+"="+spec.RunID)
	}
	if spec.GPUs {
		args = append(args, "--gpus", "all")
	}
	args = append(args,
		"--memory", strconv.Itoa(spec.MemoryGB)+"g", "--shm-size", strconv.Itoa(spec.ShmGB)+"g",
		"--stop-timeout", strconv.Itoa(stopSeconds),
		// What comes home from a rented machine may hold a setuid program. Nothing
		// the agent starts needs one: it is root already.
		"--security-opt", "no-new-privileges",
		"-v", spec.BinPath+":"+binTarget+":ro")
	for _, m := range spec.Mounts {
		args = append(args, "-v", m.Source+":"+m.Target)
	}
	env := maps.Clone(spec.Env)
	if env == nil {
		env = map[string]string{}
	}
	env["SATCHEL_HOSTNAME"] = spec.Hostname
	// By name only: arguments show in the process list, and the machine is
	// shared.
	var values, secrets []string
	for _, name := range slices.Sorted(maps.Keys(env)) {
		args = append(args, "-e", name)
		values = append(values, name+"="+env[name])
		if name == "TS_AUTHKEY" || name == proof.Env {
			secrets = append(secrets, env[name])
		}
	}
	args = append(args, spec.Image, binTarget, "agent", "serve")
	if _, err := d.exec(ctx, Command{Args: args, Env: values}); err != nil {
		return failed(ctx, "run "+spec.Name, err, secrets...)
	}
	return nil
}

// onContainer runs a docker command whose last argument is a session's
// container.
func (d *Docker) onContainer(ctx context.Context, name string, args ...string) error {
	if err := ours(name); err != nil {
		return err
	}
	if _, err := d.exec(ctx, Command{Args: append(args, name)}); err != nil {
		return failed(ctx, args[0]+" "+name, err)
	}
	return nil
}

// Start starts a stopped container again.
func (d *Docker) Start(ctx context.Context, name string) error {
	return d.onContainer(ctx, name, "start")
}

// Pause freezes every process in the container.
func (d *Docker) Pause(ctx context.Context, name string) error {
	return d.onContainer(ctx, name, "pause")
}

// Unpause undoes Pause.
func (d *Docker) Unpause(ctx context.Context, name string) error {
	return d.onContainer(ctx, name, "unpause")
}

// Remove destroys the container and what is in it, even if it is running.
func (d *Docker) Remove(ctx context.Context, name string) error {
	return d.onContainer(ctx, name, "rm", "-f")
}

// State returns the zero State if there is no such container. Any other failure
// is an error: a container that cannot be asked about may well exist.
func (d *Docker) State(ctx context.Context, name string) (State, error) {
	if err := ours(name); err != nil {
		return State{}, err
	}
	out, err := d.exec(ctx, Command{Args: []string{
		"inspect", "--type", "container", "--format",
		`{{.State.Status}}|{{index .Config.Labels "` + runLabel + `"}}|{{.Config.Image}}`, name}})
	if err != nil {
		text := strings.ToLower(err.Error())
		if strings.Contains(text, "no such container") || strings.Contains(text, "no such object") {
			return State{}, nil
		}
		return State{}, failed(ctx, "inspect "+name, err)
	}
	fields := strings.SplitN(strings.TrimSpace(string(out)), "|", 3)
	if len(fields) != 3 || fields[0] == "" || fields[2] == "" {
		return State{}, fmt.Errorf("docker inspect %s: unexpected answer %q", name, out)
	}
	return State{Status: fields[0], RunID: fields[1], Image: fields[2]}, nil
}

// Binds returns the folders the container was made with, as they were given.
func (d *Docker) Binds(ctx context.Context, name string) ([]Mount, error) {
	if err := ours(name); err != nil {
		return nil, err
	}
	out, err := d.exec(ctx, Command{Args: []string{
		"inspect", "--type", "container", "--format", "{{json .HostConfig.Binds}}", name}})
	if err != nil {
		return nil, failed(ctx, "inspect "+name, err)
	}
	var binds []string
	if err := json.Unmarshal(out, &binds); err != nil {
		return nil, fmt.Errorf("docker inspect %s: unexpected answer: %w", name, err)
	}
	var mounts []Mount
	for _, bind := range binds {
		parts := strings.Split(bind, ":")
		if len(parts) < 2 {
			return nil, fmt.Errorf("docker inspect %s: unexpected mount %q", name, bind)
		}
		mounts = append(mounts, Mount{Source: parts[0], Target: parts[1]})
	}
	return mounts, nil
}

// ProofSecret returns the secret that the container's agent was started with, or
// proof.ErrUnknown if it was given none. What docker says is never shown: it holds
// the container's whole environment.
func (d *Docker) ProofSecret(ctx context.Context, name string) (proof.Secret, error) {
	if err := ours(name); err != nil {
		return "", err
	}
	out, err := d.exec(ctx, Command{Args: []string{
		"inspect", "--type", "container", "--format", "{{json .Config.Env}}", name}})
	if err != nil {
		return "", failed(ctx, "inspect "+name, err)
	}
	var env []string
	if json.Unmarshal(out, &env) != nil {
		return "", fmt.Errorf("docker inspect %s: unexpected answer", name)
	}
	for _, entry := range env {
		if value, ok := strings.CutPrefix(entry, proof.Env+"="); ok {
			secret, err := proof.Parse(value)
			if err != nil {
				return "", fmt.Errorf("the environment of %s: %w", name, err)
			}
			return secret, nil
		}
	}
	return "", fmt.Errorf("%w: the container %s was made without a secret for it, as by an older satchel", proof.ErrUnknown, name)
}

// ReadFile reads a file out of a running container.
func (d *Docker) ReadFile(ctx context.Context, name, path string) ([]byte, bool, error) {
	if err := ours(name); err != nil {
		return nil, false, err
	}
	out, err := d.exec(ctx, Command{Args: []string{"exec", name, "cat", path}})
	if err != nil {
		if strings.Contains(err.Error(), "cat: "+path+": No such file or directory") {
			return nil, false, nil
		}
		return nil, false, failed(ctx, "exec "+name+" cat "+path, err)
	}
	return out, true, nil
}

// Owner reads whose a file in a running container is.
func (d *Docker) Owner(ctx context.Context, name, path string) (uid, gid int, found bool, err error) {
	if err := ours(name); err != nil {
		return 0, 0, false, err
	}
	// Following links, as cat does.
	out, err := d.exec(ctx, Command{Args: []string{"exec", name, "stat", "-L", "-c", "%u %g", path}})
	if err != nil {
		if strings.Contains(err.Error(), "stat: cannot stat") && strings.Contains(err.Error(), "No such file or directory") {
			return 0, 0, false, nil
		}
		return 0, 0, false, failed(ctx, "exec "+name+" stat "+path, err)
	}
	fields := strings.Fields(string(out))
	if len(fields) == 2 {
		uid, err = strconv.Atoi(fields[0])
		if err == nil {
			gid, err = strconv.Atoi(fields[1])
		}
	}
	if len(fields) != 2 || err != nil {
		return 0, 0, false, fmt.Errorf("docker exec %s stat %s: unexpected answer %q", name, path, out)
	}
	return uid, gid, true, nil
}

// Rekey gives the running agent a new tailnet key, on standard input.
func (d *Docker) Rekey(ctx context.Context, name, authKey string) error {
	if err := ours(name); err != nil {
		return err
	}
	c := Command{Args: []string{"exec", "-i", name, binTarget, "agent", "rekey"}, Stdin: []byte(authKey)}
	if _, err := d.exec(ctx, c); err != nil {
		if strings.Contains(err.Error(), "dial unix "+agentSocket+": connect: ") {
			return fmt.Errorf("docker rekey %s: %w", name, ErrNoSocket)
		}
		return failed(ctx, "rekey "+name, err, authKey)
	}
	return nil
}

// Logs returns the last lines the container has written, on either output.
func (d *Docker) Logs(ctx context.Context, name string) (string, error) {
	if err := ours(name); err != nil {
		return "", err
	}
	out, err := d.exec(ctx, Command{Args: []string{"logs", "--tail", logLines, name}, Combined: true})
	if err != nil {
		return "", failed(ctx, "logs "+name, err)
	}
	return string(out), nil
}

// CheckMounts runs a throwaway container that looks for the binary where a
// session's container would have it.
func (d *Docker) CheckMounts(ctx context.Context, binPath, image string) error {
	test := "if [ -f " + binTarget + " ]; then echo mounted; else echo missing; fi"
	out, err := d.exec(ctx, Command{Args: []string{
		"run", "--rm", "-v", binPath + ":" + binTarget + ":ro", image, "sh", "-c", test}})
	if err != nil {
		return failed(ctx, "run the mount check with "+image, err)
	}
	switch answer := strings.TrimSpace(string(out)); answer {
	case "mounted":
		return nil
	case "missing":
		return fmt.Errorf("%w: %s is not in the container. A docker that is a wrapper around another system's docker "+
			"does this; set docker_bin and docker_host in the config to the real Linux ones", ErrMountsBroken, binPath)
	default:
		return fmt.Errorf("docker run the mount check with %s: unexpected answer %q", image, answer)
	}
}
