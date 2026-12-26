package cli

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"satchel/internal/agent"
)

// maxKeyInput is more than any tailnet key.
const maxKeyInput = 1 << 10

func newAgentCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "agent",
		Short: "The main process of a session's container",
	}
	cmd.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the agent; the session's container starts this",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			log.SetOutput(os.Stdout)
			o, err := agent.FromEnv()
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			return agent.New(o, joinAsAgent).Run(ctx)
		},
	}, &cobra.Command{
		Use:   "rekey",
		Short: "Give the running agent a new Tailscale auth key, read from stdin",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			key, err := readKey(cmd.InOrStdin())
			if err != nil {
				return err
			}
			return agent.Rekey(cmd.Context(), agent.DefaultSocket, key)
		},
	})
	return cmd
}

// readKey reads a key, which is never echoed.
func readKey(r io.Reader) (string, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxKeyInput+1))
	if err != nil {
		return "", fmt.Errorf("read the key: %w", err)
	}
	if len(data) > maxKeyInput {
		return "", fmt.Errorf("read the key: more than %d bytes", maxKeyInput)
	}
	key := strings.TrimSpace(string(data))
	if key == "" {
		return "", errors.New("read the key: nothing on stdin")
	}
	return key, nil
}
