package cli

import (
	"context"
	"errors"
	"time"

	"satchel/internal/agent"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/mesh"
	"satchel/internal/move"
	"satchel/internal/network"
	"satchel/internal/provider/vast"
)

// Which services satchel uses is decided here: outside tests nothing else imports the packages
// of Vast.ai and Tailscale. For storage backend.Open decides, by the kind of a
// replica, and for containers NewDocker is the only one.

// errNoRentals says that rentalsFor has nothing to go by.
var errNoRentals = errors.New("there is no api_key under [vast] in the config")

// rentalsFor returns the service that rents machines out, or nil if none is set up.
func rentalsFor(c config.Config) compute.Provider {
	if c.Vast.APIKey == "" {
		return nil
	}
	return vast.New(c.Vast, nil)
}

// networkAdmin lets nodes into the network of the sessions, and removes them.
type networkAdmin interface {
	move.Mesh
	// HomeKey returns a key that one CLI can join with.
	HomeKey(ctx context.Context, ttl time.Duration) (string, error)
	// SessionDevices returns every device that joined as a session.
	SessionDevices(ctx context.Context) ([]network.Device, error)
}

// hasNetwork reports whether a network is set up. networkFor needs more than this
// looks at, and says what is missing when it is used.
func hasNetwork(c config.Config) bool { return c.Tailscale.OAuthClientID != "" }

// networkFor contacts nobody yet. onRecord is as for mesh.API, and may be nil.
func networkFor(ctx context.Context, c config.Config, onRecord func(id string) (bool, error)) networkAdmin {
	api := mesh.NewAPI(ctx, c.Tailscale)
	api.OnRecord = onRecord
	return api
}

func joinAsHome(ctx context.Context, hostname, authKey, stateDir string) (networkNode, error) {
	n, err := mesh.Start(ctx, hostname, authKey, stateDir)
	if err != nil {
		return nil, err // n would make a networkNode that is not nil
	}
	return n, nil
}

func joinAsAgent(ctx context.Context, hostname, authKey, stateDir string) (agent.Node, error) {
	n, err := mesh.StartAgent(ctx, hostname, authKey, stateDir)
	if err != nil {
		return nil, err
	}
	return n, nil
}
