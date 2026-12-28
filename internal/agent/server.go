// Package agent is the main process of a session's container. Over the user's
// tailnet the home machine tells it to restore or save the session and to start
// or stop its training job; it also serves the user's SSH and forwards.
//
// The keys it is given are kept in memory only.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	"satchel/internal/backend"
	"satchel/internal/envdiff"
	"satchel/internal/job"
	"satchel/internal/proof"
	"satchel/internal/session"
)

const (
	// DefaultSocket is where a running agent takes a new tailnet key.
	DefaultSocket = "/run/satchel.sock"

	// shutdownWait is how long an operation has to notice that the agent is
	// stopping.
	shutdownWait = 20 * time.Second

	// keptStops is how many stops can still be asked about.
	keptStops = 16
)

var validHostname = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Options is what a session's container is started with.
type Options struct {
	Session, Hostname string
	AuthKey           string // a tailnet key; may be empty if the node has joined before
	Proof             proof.Secret
}

// FromEnv reads the options from the environment, and takes the secrets out of it
// so that nothing started later can inherit them.
func FromEnv() (Options, error) {
	o := Options{
		Session:  os.Getenv("SATCHEL_SESSION"),
		Hostname: os.Getenv("SATCHEL_HOSTNAME"),
		AuthKey:  os.Getenv("TS_AUTHKEY"),
	}
	secret, badSecret := proof.Parse(os.Getenv(proof.Env))
	o.Proof = secret
	for _, name := range []string{"TS_AUTHKEY", proof.Env} {
		if err := os.Unsetenv(name); err != nil {
			return Options{}, fmt.Errorf("unset %s: %w", name, err)
		}
	}
	if err := session.ValidName(o.Session); err != nil {
		return Options{}, fmt.Errorf("SATCHEL_SESSION: %w", err)
	}
	if !validHostname.MatchString(o.Hostname) {
		return Options{}, fmt.Errorf("SATCHEL_HOSTNAME: %q is not a hostname", o.Hostname)
	}
	if badSecret != nil {
		return Options{}, fmt.Errorf("%s: %w. Without it home would refuse this agent; a container of an older satchel has none",
			proof.Env, badSecret)
	}
	return o, nil
}

// Server is the agent.
type Server struct {
	Root   string // the file system that is saved and restored
	ShmDir string // where a rented machine keeps secrets, in memory

	// Replaced by tests.
	basePath, statePath, stateDir, socket, logPath, cpuinfo string
	keyReadTimeout                                          time.Duration
	applying                                                func(*configuration)
	jobs                                                    *job.Manager
	start                                                   Join
	run                                                     func(ctx context.Context, args ...string) ([]byte, error)
	joinTimeout, retryMin, retryMax                         time.Duration

	session string
	proof   proof.Secret
	// startedWith is the secrets in the environment that it was started with.
	startedWith []string

	// ctx is what operations run under; cancel ends them.
	ctx    context.Context
	cancel context.CancelFunc
	ops    sync.WaitGroup
	rekeys chan rekey

	// opGate makes starting a job and beginning an operation one at a time, so
	// that neither slips in beside the other. It is taken before mu.
	opGate sync.Mutex
	// stopGate makes looking a stop up and beginning it one step.
	stopGate sync.Mutex
	// accessMu makes reading the settings and applying them one step.
	accessMu sync.Mutex
	// recordMu makes changing the session's record one step.
	recordMu sync.Mutex
	// confMu makes checking new settings and taking them into use one step.
	confMu sync.Mutex

	mu        sync.Mutex
	base      envdiff.BaseIndex // replaced, never changed
	hostname  string
	authKey   string
	conf      *configuration // nil until configure; replaced, never changed
	secrets   []string       // everything that must not appear in a message
	state     string
	snapshot  string
	digest    string              // of snapshot, or "" if it is from before this start
	notSaved  []string            // the files that snapshot lacks; replaced, never changed
	readBack  *ReadBack           // what the last save has read; replaced, never changed
	partial   bool                // a restore has not finished
	own       bool                // the tree here is the session's own
	renamed   string              // the hostname a rename gave, if any
	holder    string              // the Holder last configured
	closing   bool                // no more jobs are started
	stops     map[string]*Stopped // by request ID; nil while under way
	stopIDs   []string            // oldest first
	lastError *Failure
	stopped   *Stopped
	current   *services // nil while there is no node
}

// New returns an agent with the paths it has in a container. It joins its network
// with join.
func New(o Options, join Join) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		Root:        "/",
		ShmDir:      "/dev/shm/satchel",
		basePath:    "/var/lib/satchel/base.json",
		statePath:   "/var/lib/satchel/session.json",
		stateDir:    "/var/lib/satchel/tsnet",
		socket:      DefaultSocket,
		logPath:     "/var/log/satchel.log",
		cpuinfo:     "/proc/cpuinfo",
		jobs:        job.New(""),
		start:       join,
		run:         runCommand,
		joinTimeout: 2 * time.Minute,

		keyReadTimeout: time.Minute,
		retryMin:       5 * time.Second,
		retryMax:       5 * time.Minute,

		session:  o.Session,
		proof:    o.Proof,
		hostname: o.Hostname,
		authKey:  o.AuthKey,
		state:    stateIdle,
		ctx:      ctx,
		cancel:   cancel,
		rekeys:   make(chan rekey),
		stops:    map[string]*Stopped{},
	}
	for _, secret := range []string{o.AuthKey, string(o.Proof)} {
		if secret != "" {
			s.startedWith = append(s.startedWith, secret)
		}
	}
	s.keepOut(s.startedWith...)
	return s
}

// Run serves until ctx ends, then stops the job, still answering meanwhile, and
// leaves the tailnet. It does not give up if it cannot join: nobody could reach
// the machine to see why.
func (s *Server) Run(ctx context.Context) error {
	// Before the network and before anything else is written.
	if err := s.load(); err != nil {
		return err
	}
	defer s.logToFile()()
	closeSocket, err := s.serveSocket()
	if err != nil {
		return err
	}
	serving, leave := context.WithCancel(context.Background())
	defer leave()
	go func() {
		<-ctx.Done()
		s.stopForExit()
		leave()
	}()
	s.serveNode(serving)

	closeSocket()
	s.cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ops.Wait()
	}()
	select {
	case <-done:
	case <-time.After(shutdownWait):
		log.Print("leaving an operation that did not stop")
	}
	return nil
}

// logToFile adds the log file to the log, and returns how to undo that.
func (s *Server) logToFile() (undo func()) {
	undo = func() {}
	if s.logPath == "" {
		return undo
	}
	f, err := os.OpenFile(s.logPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		log.Printf("logging to stdout only: %v", err)
		return undo
	}
	var out io.Writer = os.Stdout
	// On a rented host stdout is already sent to the file.
	if !sameFile(f, os.Stdout) {
		out = io.MultiWriter(os.Stdout, f)
	}
	before := log.Writer()
	log.SetOutput(out)
	return func() {
		log.SetOutput(before)
		if err := f.Close(); err != nil {
			log.Printf("close the log: %v", err)
		}
	}
}

func sameFile(a, b *os.File) bool {
	x, errA := a.Stat()
	y, errB := b.Stat()
	return errA == nil && errB == nil && os.SameFile(x, y)
}

// keepOut records text that must not appear in any message.
func (s *Server) keepOut(secrets ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, secret := range secrets {
		// Replacing something very short would only garble the message.
		if len(secret) >= 4 {
			s.secrets = append(s.secrets, secret)
		}
	}
}

func (s *Server) redact(text string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, secret := range s.secrets {
		text = strings.ReplaceAll(text, secret, "[redacted]")
	}
	return backend.RedactLent(text)
}

// failure describes err as it may be shown.
func (s *Server) failure(err error) *Failure {
	if err == nil {
		return nil
	}
	return &Failure{Message: s.redact(err.Error()), Kind: kindOf(err)}
}

// childEnv is the environment without the agent's secrets.
func childEnv(environ []string) []string {
	var env []string
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		switch {
		case name == "TS_AUTHKEY", name == "TS_AUTH_KEY", name == "TS_CLIENT_SECRET",
			strings.HasPrefix(name, "SATCHEL_"):
		default:
			env = append(env, entry)
		}
	}
	return env
}

// runCommand returns the standard output of a program.
func runCommand(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = childEnv(os.Environ())
	// A child that holds the output open must not hold up the answer.
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	var failed *exec.ExitError
	if errors.As(err, &failed) {
		return nil, fmt.Errorf("%s: %w: %s", args[0], err, clean(string(failed.Stderr)))
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", args[0], err)
	}
	return out, nil
}

// writeReply sends v as JSON.
func writeReply(w http.ResponseWriter, code int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("encode a reply: %v", err)
		code, data = http.StatusInternalServerError, []byte(`{"error":"could not encode the reply"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// Fails only if the caller has left.
	_, _ = w.Write(data)
}
