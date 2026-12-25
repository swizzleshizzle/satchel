package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

// A running agent takes a new tailnet key over a socket that only root can
// reach, for when its node has been lost and the control API with it.

const (
	rekeyPath = "/rekey"
	// rekeyTimeout covers a join that was under way and the one with the key.
	rekeyTimeout = 5 * time.Minute
)

type rekey struct {
	key  string
	done chan<- error // buffered
}

func (s *Server) serveSocket() (closeSocket func(), err error) {
	// Left over by an agent that was killed.
	if err := os.Remove(s.socket); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("remove the old socket: %w", err)
	}
	ln, err := net.Listen("unix", s.socket)
	if err != nil {
		return nil, fmt.Errorf("listen for new keys: %w", err)
	}
	if err := os.Chmod(s.socket, 0o600); err != nil {
		return nil, errors.Join(fmt.Errorf("listen for new keys: %w", err), ln.Close())
	}
	server := &http.Server{
		Handler:           http.HandlerFunc(s.takeKey),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       time.Minute,
		IdleTimeout:       time.Minute,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			log.Printf("listen for new keys: %v", err)
		}
	}()
	return func() {
		// Also removes the socket.
		if err := server.Close(); err != nil {
			log.Printf("close the key socket: %v", err)
		}
		<-done
	}, nil
}

func (s *Server) takeKey(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != rekeyPath {
		http.NotFound(w, r)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAuthKey))
	key := strings.TrimSpace(string(data))
	if err != nil || key == "" {
		writeReply(w, http.StatusBadRequest, Failure{Message: "no usable key"})
		return
	}
	done := make(chan error, 1)
	select {
	case s.rekeys <- rekey{key: key, done: done}:
	case <-r.Context().Done():
		return
	case <-s.ctx.Done():
		writeReply(w, http.StatusServiceUnavailable, Failure{Message: "the agent is stopping"})
		return
	}
	select {
	case err := <-done:
		if err != nil {
			writeReply(w, http.StatusInternalServerError, s.failure(err))
			return
		}
		writeReply(w, http.StatusOK, struct{}{})
	case <-r.Context().Done():
	}
}

// Rekey gives the agent listening on socket a new tailnet key and waits until it
// has joined with it.
func Rekey(ctx context.Context, socket, key string) error {
	client := &http.Client{
		Timeout: rekeyTimeout,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", socket)
			},
		},
	}
	if err := exchange(ctx, client, http.MethodPost, "http://agent"+rekeyPath, strings.NewReader(key), nil); err != nil {
		return fmt.Errorf("rekey: %w", err)
	}
	return nil
}
