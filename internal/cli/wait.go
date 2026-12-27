package cli

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/proof"
)

// Waiting for the agent in a container of this machine.

const maxLogLine = 300

var tailnetKey = regexp.MustCompile(`tskey-[A-Za-z0-9_-]+`)

// gone reports whether a container in this state will not get any further.
func gone(status string) bool {
	switch status {
	case "running", "restarting", "paused":
		return false
	}
	return true
}

// waitAgent is WaitState for an agent here: it gives up as soon as the container
// has stopped.
func (h home) waitAgent(ctx context.Context, container string, a interface {
	WaitState(ctx context.Context, want string, timeout time.Duration) (agent.Status, error)
}, want string, timeout time.Duration) (agent.Status, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	exited := errors.New("exited")
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(h.retryEvery):
			}
			// A failed look says nothing: the wait has its own limit.
			if state, err := h.containers.State(ctx, container); err == nil && gone(state.Status) {
				cancel(exited)
				return
			}
		}
	}()
	st, err := a.WaitState(ctx, want, timeout)
	stopped := context.Cause(ctx) == exited
	cancel(nil)
	<-watched
	if err != nil && stopped {
		return st, h.exitedError(ctx, container)
	}
	return st, err
}

// exitedError says that the container stopped, with the last it wrote.
func (h home) exitedError(ctx context.Context, container string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), checkWait)
	defer cancel()
	logs, err := h.containers.Logs(ctx, container)
	if err != nil {
		// The error holds what docker read of the log before it failed.
		return fmt.Errorf("the container %s has exited, and its log could not be read:\n%s", container, h.printable(err.Error()))
	}
	return fmt.Errorf("the container %s has exited. Its last lines:\n%s", container, h.printable(logs))
}

// printable makes text from a container fit to show: without keys, and unable to
// steer a terminal.
func (h home) printable(text string) string {
	secrets := []string{h.config.Tailscale.OAuthClientSecret, h.config.Vast.APIKey}
	for _, r := range h.config.Replicas {
		secrets = append(secrets, r.Secrets()...)
	}
	for _, secret := range secrets {
		if len(secret) >= 4 {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	text = backend.RedactLent(text)
	text = proof.Redact(tailnetKey.ReplaceAllString(text, "[redacted]"))
	lines := strings.Split(strings.TrimSpace(text), "\n")
	for i, line := range lines {
		if len(line) > maxLogLine {
			line = line[:maxLogLine] + "..."
		}
		lines[i] = "  " + strings.Map(func(r rune) rune {
			if unicode.IsPrint(r) {
				return r
			}
			return ' '
		}, line)
	}
	return strings.Join(lines, "\n")
}
