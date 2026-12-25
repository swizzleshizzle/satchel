package mesh

import (
	"context"
	"fmt"
	"time"

	"github.com/gliderlabs/ssh"
	"github.com/pkg/sftp"
	gossh "golang.org/x/crypto/ssh"
)

// serveFiles is the sftp subsystem, which newer versions of scp use too. It acts
// as the agent's own user, which is root in a session, and starts in the folder
// a shell does. It ends with the channel. Packets go through raw, because the
// session's own Write rewrites newlines on a terminal.
func serveFiles(gone context.Context, s ssh.Session, raw gossh.Channel) {
	var options []sftp.ServerOption
	if dir := startFolder(); dir != "" {
		options = append(options, sftp.WithServerWorkingDirectory(dir))
	}
	server, err := sftp.NewServer(raw, options...)
	if err == nil {
		served := make(chan error, 1)
		go func() { served <- server.Serve() }()
		select {
		case err = <-served:
		case <-gone.Done():
			_ = raw.Close()
			// It can be stuck for good, opening a pipe that nobody writes to,
			// and nothing can interrupt that. The agent must be able to stop.
			select {
			case <-served:
			case <-time.After(hangupGrace):
			}
			return
		}
	}
	// Both fail only if the client has left.
	if err != nil {
		_, _ = fmt.Fprintf(s.Stderr(), "satchel: sftp: %v\n", err)
		_ = s.Exit(1)
		return
	}
	_ = s.Exit(0)
}
