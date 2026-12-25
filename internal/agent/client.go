package agent

import (
	"bytes"
	"context"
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

	mu       sync.Mutex
	hostname string
}

// NewClient returns a client of the agent called hostname, reached with dial.
func NewClient(dial func(ctx context.Context, network, addr string) (net.Conn, error), hostname string) *Client {
	return &Client{
		hostname: hostname,
		poll:     pollEvery,
		http: &http.Client{
			Timeout: requestTimeout,
			// No proxy: the agent is reached through dial only.
			Transport: &http.Transport{DialContext: dial, IdleConnTimeout: time.Minute},
			// What is sent holds keys, and goes nowhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Configure tells the agent about its session.
func (c *Client) Configure(ctx context.Context, s Settings) error {
	return c.call(ctx, "configure", http.MethodPost, "/v1/configure", s.wire(), nil)
}

// PushSecrets puts files into the session that are kept in memory only.
func (c *Client) PushSecrets(ctx context.Context, files []SecretFile) error {
	return c.call(ctx, "push secrets", http.MethodPost, "/v1/secrets", secretsRequest{files}, nil)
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
	if err := c.call(ctx, "stop job", http.MethodPost, "/v1/job/stop", nil, nil); err != nil {
		return false, err
	}
	answered := time.Now()
	for {
		st, err := c.status(ctx)
		switch {
		case err != nil:
			if time.Since(answered) > silenceLimit {
				return false, fmt.Errorf("stop job: the agent has stopped answering: %w", err)
			}
		case st.State != stateStopping:
			if st.Stop == nil {
				return false, errors.New("stop job: the agent restarted, and the outcome is lost")
			}
			return st.Stop.WasRunning, st.Stop.Error.Err()
		default:
			answered = time.Now()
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
// gives up early if the agent reports an error. Polls that get no usable answer
// are tried again. The status returned is the last one heard.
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
		case ctx.Err() == nil:
			failed = err
		}
		if err := c.pause(ctx); err != nil {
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

// pause waits until the next poll is due.
func (c *Client) pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.poll):
		return nil
	}
}

// status asks what the agent is doing, and refuses an answer it cannot be.
func (c *Client) status(ctx context.Context) (Status, error) {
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
	if st.Error != nil {
		st.Error.Message = clean(st.Error.Message)
	}
	if st.Stop != nil && st.Stop.Error != nil {
		st.Stop.Error.Message = clean(st.Stop.Error.Message)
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
	if err := exchange(ctx, c.http, method, "http://"+host+path, body, out); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// exchange is one request to an agent. Whatever text the other end puts into an
// error is cut short and made safe to print.
func exchange(ctx context.Context, hc *http.Client, method, url string, body io.Reader, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return safe(err)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return safe(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if err != nil {
		return safe(fmt.Errorf("read the reply: %w", err))
	}
	if len(data) > maxReply {
		return fmt.Errorf("the reply is larger than %d bytes", maxReply)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var f Failure
		// A body that is not a Failure has nothing worth showing.
		if json.Unmarshal(data, &f) != nil || f.Message == "" {
			f = Failure{Message: http.StatusText(resp.StatusCode)}
		}
		return fmt.Errorf("%d: %w", resp.StatusCode, f.Err())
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
