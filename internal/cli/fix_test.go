package cli

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/move"
	"satchel/internal/runtime"
)

// 1: the agent keeps the limit it was given until it is told otherwise.
func TestSnapshotTellsTheAgentTodaysLimit(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.h.config.Replicas[1].LimitGB = 20
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	require.Len(t, r.settings, 1)
	assert.Equal(t, 20.0, r.settings[0].Replicas[1].LimitGB)
	assert.Equal(t, "img:1", r.settings[0].BaseImage)
	assert.Less(t, indexOf(r.events, "configure"), indexOf(r.events, "snapshot"))
}

func TestSnapshotLendsAnAzureTokenAndNotTheKey(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	key := base64.StdEncoding.EncodeToString([]byte("of the account"))
	r.h.config.Replicas[1] = config.ReplicaConfig{Name: "work", Kind: "azure-blob", Account: "testaccount", Container: "satchel", AccountKey: key}
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	sent := r.settings[0].Replicas[1]
	assert.Empty(t, sent.AccountKey)
	assert.Contains(t, sent.Token, "sp=rcwl")
	assert.NotContains(t, r.h.printable("the key "+key), key)
}

func TestSnapshotLendsR2KeysOfItsOwnSession(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.h.config.Replicas[1].Endpoint = "https://account1.r2.cloudflarestorage.com"
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	sent := r.settings[0].Replicas[1]
	assert.Empty(t, sent.SecretKey)
	claims, err := base64.RawURLEncoding.DecodeString(strings.Split(sent.Token, ".")[1])
	require.NoError(t, err)
	assert.Contains(t, string(claims), `"chunks/","snapshots/demo/"`)
	assert.Equal(t, "  key [redacted]", r.h.printable("key "+strings.Fields(sent.Token)[0]))
}

func TestAStopTimeoutCannotOutlastTheKeys(t *testing.T) {
	cmd := newRunCmd()
	require.NoError(t, cmd.ParseFlags([]string{"--stop-timeout", "13h", "demo", "--", "true"}))
	_, err := jobSpec(cmd, cmd.Flags().Args())
	assert.ErrorContains(t, err, "12 hours at most")
}

// The agent might not know of a file that has become a secret since.
func TestSnapshotNeedsTheAgentToTakeTheSettings(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.fail["configure"] = errors.New("boom")
	err := runSnapshot(context.Background(), r.h, "demo", false)
	assert.ErrorContains(t, err, "boom")
	assert.ErrorContains(t, err, "nothing was saved")
	assert.NotContains(t, r.events, "snapshot")
}

func indexOf(events []string, name string) int {
	for i, e := range events {
		if e == name {
			return i
		}
	}
	return -1
}

// unpromoted is a rig whose agent is still under the name a move gave it.
func unpromoted(t *testing.T, holder string) *rig {
	r := newRig(t)
	r.lease(holder)
	r.answers = map[string]agent.Status{"satchel-demo-incoming": {
		State: "ready", Hostname: "satchel-demo-incoming", Holder: holder,
	}}
	return r
}

// 6: a failed promote must not put the session out of reach.
func TestCommandsReachAnUnpromotedSession(t *testing.T) {
	for _, holder := range []string{"local", "vast:7"} {
		t.Run(holder, func(t *testing.T) {
			r := unpromoted(t, holder)
			require.NoError(t, runStop(context.Background(), r.h, "demo"))
			assert.Equal(t, []string{"satchel-demo-incoming to satchel-demo"}, r.promoted)
		})
	}
	t.Run("up", func(t *testing.T) {
		r := unpromoted(t, "local")
		r.state = runtime.State{Status: "running", Image: "img:1"}
		require.NoError(t, r.up(false))
		assert.Equal(t, []string{"satchel-demo-incoming to satchel-demo"}, r.promoted)
		assert.Contains(t, r.out.String(), "ssh root@satchel-demo\n")
	})
}

func TestAnotherCopysAgentIsNotTakenForTheSession(t *testing.T) {
	r := unpromoted(t, "local")
	st := r.answers["satchel-demo-incoming"]
	st.Holder = "vast:7" // the one a move is making
	r.answers["satchel-demo-incoming"] = st
	require.Error(t, runStop(context.Background(), r.h, "demo"))
	assert.Empty(t, r.promoted)
}

// 7: a killed move leaves the container paused.
func TestUpUnpausesWhatAKilledMoveLeft(t *testing.T) {
	for name, answers := range map[string]bool{"the agent answers": true, "it needs a new key": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.lease("local")
			r.state = runtime.State{Status: "paused", Image: "img:1"}
			r.answers = map[string]agent.Status{}
			if answers {
				r.answers["satchel-demo"] = agent.Status{State: "ready", Hostname: "satchel-demo", Holder: "local"}
			}
			err := r.up(false)
			assert.Contains(t, r.events, "unpause")
			if answers {
				require.NoError(t, err)
				assert.NotContains(t, r.events, "rekey")
				assert.Contains(t, r.out.String(), "satchel run demo")
				assert.Contains(t, r.out.String(), "satchel ls")
			} else {
				assert.Contains(t, r.events, "rekey")
			}
		})
	}
}

// rented answers what Vast would about one instance.
type rented struct {
	compute.Provider
	in   compute.Instance
	err  error
	list []compute.Instance
}

func (r rented) Get(context.Context, string) (compute.Instance, error) { return r.in, r.err }
func (r rented) List(context.Context) ([]compute.Instance, error)      { return r.list, nil }

// 10c: a rented machine that is gone does not keep its session.
func TestUpTakesOverFromAMachineThatIsGone(t *testing.T) {
	for name, c := range map[string]struct {
		vast rented
		gone bool
	}{
		"gone":    {rented{err: compute.ErrNoInstance}, true},
		"offline": {rented{in: compute.Instance{Status: "offline", Dead: true}}, true},
		"running": {rented{in: compute.Instance{Status: "running"}}, false},
		"unknown": {rented{err: errors.New("no answer")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.lease("vast:7")
			r.h.rentals = c.vast
			r.state = runtime.State{Status: "running", Image: "img:1"}
			r.now = agent.Status{State: "ready", Holder: "local"}
			err := r.up(true)
			if c.gone {
				require.NoError(t, err)
				assert.Equal(t, "local", r.holder())
				assert.Contains(t, r.out.String(), "since its last snapshot is lost")
			} else {
				require.ErrorContains(t, err, "not taken over")
				assert.Equal(t, "vast:7", r.holder())
			}
		})
	}
}

// What is here may be older than what the machine saved.
func TestUpDoesNotTakeAStoppedLeftoverForTheSession(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	r.h.rentals = rented{err: compute.ErrNoInstance}
	r.state = runtime.State{Status: "exited", Image: "img:1"}
	err := r.up(true)
	require.ErrorContains(t, err, "rename satchel-demo")
	assert.Equal(t, "vast:7", r.holder())
}

// 10b: the machine of a running move belongs to no lease yet.
func TestDestroyLeavesTheMachineOfARunningMove(t *testing.T) {
	r := newRig(t)
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)
	defer unlock()
	p := rented{list: []compute.Instance{{ID: "7", Label: "satchel-demo-0011aabb"}}}
	err = runDestroy(context.Background(), &r.out, r.h.config, r.h.dir,
		move.Stored{Store: r.h.store, Domain: r.h.domain}, p, r, r.h.tailnet, "7", false)
	require.ErrorContains(t, err, "left alone")
}

// A stopped container may be one that was never given its name.
func TestUpStartsAStoppedContainerThatWasNeverNamed(t *testing.T) {
	r := unpromoted(t, "local")
	r.state = runtime.State{Status: "exited", Image: "img:1"}
	require.NoError(t, r.up(false))
	assert.Equal(t, []string{"satchel-demo-incoming to satchel-demo"}, r.promoted)
	assert.Contains(t, r.out.String(), "Ready: ssh root@satchel-demo\n")
}

// Under the other name there may be a running move's new agent.
func TestACommandBesideARunningMoveRenamesNothing(t *testing.T) {
	r := unpromoted(t, "local")
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)
	defer unlock()
	require.ErrorContains(t, runStop(context.Background(), r.h, "demo"), "a move is running")
	assert.Empty(t, r.promoted)
}
