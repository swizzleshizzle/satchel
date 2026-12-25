package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"satchel/internal/compat"
	"satchel/internal/job"
	"satchel/internal/snapshot"
)

const (
	requestTimeout = 30 * time.Second
	maxReply       = 1 << 20
	pollEvery      = 2 * time.Second
	// statusTimeout is short: a status is small, and the next poll may get
	// through where this one does not.
	statusTimeout = 5 * time.Second
	// silenceLimit is how long a stop is waited for without any answer. While
	// the agent says it is stopping, the job's own timeout decides.
	silenceLimit = 5 * time.Minute
	// renameWait is how long the new name has to start answering.
	renameWait = 2 * time.Minute
)

// Client controls one agent over the tailnet. Its errors match, with errors.Is,
// the ones the agent met.
type Client struct {
	http *http.Client
	poll time.Duration // replaced by tests

	statusTimeout time.Duration

	mu       sync.Mutex
	hostname string
}

// NewClient returns a client of the agent called hostname, reached with dial.
func NewClient(dial func(ctx context.Context, network, addr string) (net.Conn, error), hostname string) *Client {
	return &Client{
		hostname: hostname,
		poll:     pollEvery,

		statusTimeout: statusTimeout,
		http: &http.Client{
			Timeout: requestTimeout,
			// No proxy: the agent is reached through dial only.
			// No connection is kept: one to a node that has since rejoined is
			// dead, and says nothing until the request times out.
			Transport: &http.Transport{DialContext: dial, DisableKeepAlives: true},
			// What is sent holds keys, and goes nowhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Configure tells the agent about its session.
func (c *Client) Configure(ctx context.Context, s Settings) error {
	return c.call(ctx, "configure", http.MethodPost, "/v1/configure", s.wire(), nil)
}

// PushSecrets puts files into the session that no snapshot holds.
func (c *Client) PushSecrets(ctx context.Context, files []SecretFile) error {
	return c.call(ctx, "push secrets", http.MethodPost, "/v1/secrets", secretsRequest{files}, nil)
}

// FetchSecrets returns the files that the settings list as secrets and that exist
// in the session. It fails if one of them cannot be handed over, and names it.
// Which paths are answered with is for the caller to check.
func (c *Client) FetchSecrets(ctx context.Context) ([]SecretFile, error) {
	var reply secretsRequest
	err := c.callFor(ctx, "fetch secret files", http.MethodGet, "/v1/secrets", nil, &reply, maxSecretsBody)
	if err != nil {
		return nil, err
	}
	if len(reply.Files) > maxSecretFiles {
		return nil, fmt.Errorf("fetch secret files: the agent sent %d secret files", len(reply.Files))
	}
	for _, f := range reply.Files {
		if len(f.Data) > maxSecretSize || !validOwner(f) && (f.UID != NoOwner || f.GID != NoOwner) {
			return nil, fmt.Errorf("fetch secret files: the agent sent secret file %q with an impossible size or owner", clean(f.Path))
		}
	}
	return reply.Files, nil
}

// Restore begins restoring the latest snapshot; WaitState tells how it ends.
func (c *Client) Restore(ctx context.Context) error {
	return c.call(ctx, "restore", http.MethodPost, "/v1/restore", nil, nil)
}

// Snapshot begins saving the session; WaitState tells how it ends.
func (c *Client) Snapshot(ctx context.Context) error {
	return c.call(ctx, "snapshot", http.MethodPost, "/v1/snapshot", nil, nil)
}

// Facts asks what machine the agent runs on.
func (c *Client) Facts(ctx context.Context) (compat.Facts, error) {
	var f compat.Facts
	if err := c.call(ctx, "facts", http.MethodGet, "/v1/facts", nil, &f); err != nil {
		return compat.Facts{}, err
	}
	f.GPUName = clean(f.GPUName)
	for _, list := range [][]string{f.TorchArchs, f.CPUFlags} {
		for i := range list {
			list[i] = clean(list[i])
		}
	}
	return f, nil
}

// StartJob starts a job in the session.
func (c *Client) StartJob(ctx context.Context, spec job.Spec) error {
	return c.call(ctx, "start job", http.MethodPost, "/v1/job/start", spec, nil)
}

// ResumeJob starts the job that was saved with the session.
func (c *Client) ResumeJob(ctx context.Context) error {
	return c.call(ctx, "resume job", http.MethodPost, "/v1/job/resume", nil, nil)
}

// StopJob asks the job to stop and waits for the outcome. It returns
// job.ErrStopTimeout if the job is still running after its own stop timeout.
func (c *Client) StopJob(ctx context.Context) (wasRunning bool, err error) {
	// The stop has a name, so that asking again after a lost answer cannot
	// start a second one or lose the outcome of the first.
	id := rand.Text()
	taken := false
	answered := time.Now()
	for {
		var failed error
		if !taken {
			var reply stopReply
			failed = c.call(ctx, "stop job", http.MethodPost, "/v1/job/stop", stopRequest{id}, &reply)
			var refused *statusError
			switch {
			// 503 is the agent not knowing who asked: it did nothing, and
			// that is worth asking again.
			case errors.As(failed, &refused) && refused.code != http.StatusServiceUnavailable:
				return false, failed
			case failed != nil:
			case reply.Done != nil:
				return reply.Done.WasRunning, reply.Done.Error.Err()
			default:
				taken, answered = true, time.Now()
			}
		} else {
			var st Status
			if st, failed = c.status(ctx); failed == nil {
				answered = time.Now()
				switch {
				case st.State == stateStopping:
				case st.Stop == nil:
					return false, errors.New("stop job: the agent restarted, and the outcome is lost")
				case st.Stop.ID == id:
					return st.Stop.WasRunning, st.Stop.Error.Err()
				default:
					taken = false // a later stop is shown; ask for this one
				}
			}
		}
		if failed != nil && time.Since(answered) > silenceLimit {
			return false, fmt.Errorf("stop job: the agent has stopped answering: %w", failed)
		}
		if err := c.pause(ctx); err != nil {
			return false, fmt.Errorf("stop job: %w", err)
		}
	}
}

// Promote gives the agent the name it will keep, and returns once it answers
// under it. The client uses that name from then on.
func (c *Client) Promote(ctx context.Context, hostname string) error {
	if err := c.call(ctx, "promote", http.MethodPost, "/v1/promote", promoteRequest{hostname}, nil); err != nil {
		return err
	}
	c.setHostname(hostname)
	ctx, cancel := context.WithTimeout(ctx, renameWait)
	defer cancel()
	var last error
	for {
		st, err := c.status(ctx)
		if err == nil && st.Hostname == hostname {
			return nil
		}
		if err != nil && ctx.Err() == nil {
			last = err
		}
		if err := c.pause(ctx); err != nil {
			return fmt.Errorf("promote: no answer as %s: %w", hostname, errors.Join(err, last))
		}
	}
}

// WaitState polls until the agent is in state want, for at most timeout. It
// gives up early if the agent reports an error, refuses this machine, or has
// restarted. Polls that get no usable answer are tried again. The status returned is the last one heard.
func (c *Client) WaitState(ctx context.Context, want string, timeout time.Duration) (Status, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var last Status
	var failed error // why the latest poll got nothing
	for {
		st, err := c.status(ctx)
		switch {
		case err == nil:
			last, failed = st, nil
			if st.State == want {
				return st, nil
			}
			if st.State == stateError {
				if st.Error == nil {
					return st, errors.New("the agent reports an error but not which")
				}
				return st, st.Error.Err()
			}
			// An agent is only idle before its first operation, and the one
			// waited for had begun.
			if st.State == stateIdle {
				return st, fmt.Errorf("wait for the agent to be %s: it has restarted, and what it was doing is lost", want)
			}
		case forbidden(err):
			return last, fmt.Errorf("wait for the agent to be %s: %w", want, err)
		case ctx.Err() == nil:
			failed = err
		}
		if err := c.pause(ctx); err != nil {
			// Called off: how the polls went says nothing about that.
			if errors.Is(err, context.Canceled) {
				return last, fmt.Errorf("interrupted while waiting for the agent to be %s: %w", want, err)
			}
			seen := "it never answered"
			if last.State != "" {
				seen = "it was " + last.State
			}
			if failed != nil {
				seen += ", last failure: " + failed.Error()
			}
			return last, fmt.Errorf("wait for the agent to be %s: %s: %w", want, seen, err)
		}
	}
}

// statusError is an agent's refusal, as opposed to no answer at all.
type statusError struct {
	code int
	err  error
}

func (e *statusError) Error() string { return fmt.Sprintf("%d: %v", e.code, e.err) }
func (e *statusError) Unwrap() error { return e.err }

func forbidden(err error) bool {
	var refused *statusError
	return errors.As(err, &refused) && refused.code == http.StatusForbidden
}

// Answer returns the HTTP status with which an agent turned a request down, or 0
// if err is not an agent's answer.
func Answer(err error) int {
	var refused *statusError
	if errors.As(err, &refused) {
		return refused.code
	}
	return 0
}

// pause waits until the next poll is due.
func (c *Client) pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.poll):
		return nil
	}
}

// Status asks once what the agent is doing.
func (c *Client) Status(ctx context.Context) (Status, error) { return c.status(ctx) }

// status asks what the agent is doing, and refuses an answer it cannot be.
func (c *Client) status(ctx context.Context) (Status, error) {
	ctx, cancel := context.WithTimeout(ctx, c.statusTimeout)
	defer cancel()
	var st Status
	if err := c.call(ctx, "status", http.MethodGet, "/v1/status", nil, &st); err != nil {
		return Status{}, err
	}
	switch st.State {
	case stateIdle, stateRestoring, stateSnapshotting, stateStopping, stateReady, stateError:
	default:
		return Status{}, fmt.Errorf("status: unknown state %q", clean(st.State))
	}
	if st.Snapshot != "" && !snapshot.ValidID(st.Snapshot) {
		return Status{}, errors.New("status: not a snapshot ID")
	}
	st.Session, st.Hostname, st.Job.State = clean(st.Session), clean(st.Hostname), clean(st.Job.State)
	st.Holder = clean(st.Holder)
	if st.Error != nil {
		st.Error.Message = clean(st.Error.Message)
	}
	if st.Stop != nil {
		st.Stop.ID = clean(st.Stop.ID)
		if st.Stop.Error != nil {
			st.Stop.Error.Message = clean(st.Stop.Error.Message)
		}
	}
	return st, nil
}

func (c *Client) setHostname(hostname string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hostname = hostname
}

// call sends in as JSON, if not nil, and decodes the reply into out, if not nil.
func (c *Client) call(ctx context.Context, what, method, path string, in, out any) error {
	return c.callFor(ctx, what, method, path, in, out, maxReply)
}

// callFor is call for a reply of at most limit bytes.
func (c *Client) callFor(ctx context.Context, what, method, path string, in, out any, limit int64) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		body = bytes.NewReader(data)
	}
	c.mu.Lock()
	host := net.JoinHostPort(c.hostname, controlPort)
	c.mu.Unlock()
	if err := exchange(ctx, c.http, method, "http://"+host+path, body, out, limit); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// exchange is one request to an agent. Whatever text the other end puts into an
// error is cut short and made safe to print.
func exchange(ctx context.Context, hc *http.Client, method, url string, body io.Reader, out any, limit int64) error {
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return safe(err)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return safe(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return safe(fmt.Errorf("read the reply: %w", err))
	}
	if int64(len(data)) > limit {
		return fmt.Errorf("the reply is larger than %d bytes", limit)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var f Failure
		// A body that is not a Failure has nothing worth showing.
		if json.Unmarshal(data, &f) != nil || f.Message == "" {
			f = Failure{Message: http.StatusText(resp.StatusCode)}
		}
		return &statusError{resp.StatusCode, f.Err()}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return safe(fmt.Errorf("decode the reply: %w", err))
	}
	return nil
}

// safe keeps what err matches and cleans what it says.
func safe(err error) error { return &remoteError{message: clean(err.Error()), kind: err} }
