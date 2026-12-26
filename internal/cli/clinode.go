package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"time"

	"satchel/internal/agent"
	"satchel/internal/proof"
)

// cliKeyLifetime only has to last until the node has joined.
const cliKeyLifetime = 5 * time.Minute

// networkNode is a place in the network that agents can be reached from.
type networkNode interface {
	agent.Network
	Close() error
}

// cliNode is the CLI's own place in the tailnet, for as long as one command
// runs. Agents take orders only from such a one.
type cliNode struct {
	node networkNode
	dir  string // the node's identity, which is not kept
}

func startCLINode(ctx context.Context,
	mint func(ctx context.Context, ttl time.Duration) (string, error),
	start func(ctx context.Context, hostname, authKey, stateDir string) (networkNode, error),
) (*cliNode, error) {
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return nil, fmt.Errorf("name the CLI's node: %w", err)
	}
	key, err := mint(ctx, cliKeyLifetime)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "satchel-cli-*")
	if err != nil {
		return nil, fmt.Errorf("make the node's state folder: %w", err)
	}
	node, err := start(ctx, "satchel-cli-"+hex.EncodeToString(suffix[:]), key, dir)
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	return &cliNode{node: node, dir: dir}, nil
}

// Agent returns a client of the agent called hostname, if that is one of known.
func (n *cliNode) Agent(hostname string, known proof.Known) *agent.Client {
	return agent.NewClient(n.node, known, hostname)
}

// Close leaves the tailnet and forgets the node.
func (n *cliNode) Close() error {
	return errors.Join(n.node.Close(), os.RemoveAll(n.dir))
}
