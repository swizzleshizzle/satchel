package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/job"
	"satchel/internal/move"
	"satchel/internal/runtime"
	"satchel/internal/session"
)

// commands are those that ask something of a session's agent.
func commands(ctx context.Context) map[string]func(*rig) error {
	return map[string]func(*rig) error{
		"run":      func(r *rig) error { return runJob(ctx, r.h, "demo", job.Spec{}) },
		"stop":     func(r *rig) error { return runStop(ctx, r.h, "demo") },
		"snapshot": func(r *rig) error { return runSnapshot(ctx, r.h, "demo", false) },
	}
}

// A reboot in the middle of a move leaves a machine that no lease names.
func TestEveryCommandWarnsOfAStray(t *testing.T) {
	stray := []compute.Instance{{ID: "9", Label: "satchel-demo-0011aabb"}}
	all := commands(context.Background())
	all["up, stopped"] = func(r *rig) error { r.state.Status = "exited"; return r.up(false) }
	all["up, paused"] = func(r *rig) error { r.state.Status = "paused"; return r.up(false) }
	all["up, fresh"] = func(r *rig) error {
		r.state = runtime.State{}
		r.save(r.h.config.BaseImage)
		return r.up(false)
	}
	for name, run := range all {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.lease("local")
			r.state = runtime.State{Status: "running", Image: "img:1"}
			p := &rentals{all: stray}
			r.h.rentals = p
			require.NoError(t, run(r))
			assert.Contains(t, r.errOut.String(), "rented machine 9 ")
			assert.Contains(t, r.errOut.String(), "`satchel destroy 9`")
			assert.Empty(t, p.destroyed)
		})
	}
	t.Run("up, running", func(t *testing.T) {
		r := newRig(t)
		r.lease("local")
		r.state = runtime.State{Status: "running", Image: "img:1"}
		r.h.rentals = &rentals{all: stray}
		require.Error(t, r.up(false))
		assert.Contains(t, r.errOut.String(), "rented machine 9 ")
	})
	t.Run("vast is down", func(t *testing.T) {
		r := newRig(t)
		r.lease("local")
		r.h.rentals = &rentals{err: errors.New("vast is down")}
		require.NoError(t, runStop(context.Background(), r.h, "demo"))
		assert.Contains(t, r.errOut.String(), "could not look")
	})
}

// slowRentals does not answer before it has to.
type slowRentals struct {
	compute.Provider
	t *testing.T
}

func (s slowRentals) List(ctx context.Context) ([]compute.Instance, error) {
	_, bounded := ctx.Deadline()
	assert.True(s.t, bounded, "a look for strays must not hold a command up")
	return nil, context.DeadlineExceeded
}

func TestLookingForStraysIsBounded(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.h.rentals = slowRentals{t: t}
	require.NoError(t, runStop(context.Background(), r.h, "demo"))
}

// Without a container here the rented copy is the session, and the note could
// later end it.
func TestANoteWithoutAContainerIsDropped(t *testing.T) {
	all := commands(context.Background())
	all["up"] = func(r *rig) error { _ = r.up(false); return nil } // refuses: it runs elsewhere
	for name, run := range all {
		t.Run(name, func(t *testing.T) {
			r, destroyed := leftover(t)
			r.state = runtime.State{}
			r.save("img:1")
			delete(r.answers, "satchel-demo")
			require.NoError(t, run(r))
			assert.NoFileExists(t, noted(r))
			assert.Empty(t, *destroyed)
			assert.Equal(t, "vast:7", r.holder())
		})
	}
	t.Run("destroy", func(t *testing.T) {
		r, destroyed := leftover(t)
		r.state = runtime.State{}
		require.ErrorContains(t, r.destroy("7", false), "satchel move demo --to local")
		assert.NoFileExists(t, noted(r))
		assert.Empty(t, *destroyed)
	})
}

func (r *rig) destroy(id string, force bool) error {
	return runDestroy(context.Background(), &r.out, r.h.config, r.h.dir,
		move.Stored{Store: r.h.store, Domain: r.h.domain}, r.h.rentals, r, r.h.tailnet, id, force)
}

// A machine that bills can always be ended.
func TestDestroyForceEndsAMachineThatHoldsTheSession(t *testing.T) {
	for name, label := range map[string]string{"its label": "satchel-demo-0011aabb", "another label": "satchel-x"} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.lease("vast:7")
			p := &rentals{all: []compute.Instance{{ID: "7", Label: label}}}
			r.h.rentals = p

			err := r.destroy("7", false)
			require.ErrorContains(t, err, "satchel destroy 7 --force")
			require.ErrorContains(t, err, "satchel up demo --take-over")
			unlock, err := r.h.lock("demo")
			require.NoError(t, err)
			require.ErrorContains(t, r.destroy("7", true), "left alone", "a move is running")
			unlock()
			require.Empty(t, p.destroyed)

			require.NoError(t, r.destroy("7", true))
			assert.Equal(t, []string{"7"}, p.destroyed)
			assert.Contains(t, r.out.String(), "since its last snapshot is lost")
			assert.Contains(t, r.out.String(), "satchel up demo --take-over")
		})
	}
}

// A rented host can write its session's lease, and could name the machine of
// another session in it.
func TestDestroyForceSparesAnotherSessionsMachine(t *testing.T) {
	for name, otherHolds := range map[string]bool{"held by its own session too": true, "held by no other": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.lease("vast:9") // forged: demo was never on it
			if otherHolds {
				d, err := r.h.domain("other")
				require.NoError(t, err)
				require.NoError(t, session.SetLease(context.Background(), r.h.store, d,
					session.Lease{Session: "other", Holder: "vast:9"}, ""))
			}
			p := &rentals{all: []compute.Instance{{ID: "9", Label: "satchel-other-0011aabb"}}}
			r.h.rentals = p
			for _, force := range []bool{false, true} {
				err := r.destroy("9", force)
				assert.ErrorContains(t, err, `rented for session "other"`)
				assert.ErrorContains(t, err, `the lease of session "demo"`)
				assert.ErrorContains(t, err, "Vast console")
				assert.NotContains(t, err.Error(), "--force")
			}
			assert.Empty(t, p.destroyed)
		})
	}
}

func TestTheWayOutIsNamed(t *testing.T) {
	const way = "satchel destroy 7 --force"
	// Without a record of the start the lease may name any machine.
	for _, known := range []bool{true, false} {
		check := func(r *rig, name string, run func(*rig) error) {
			if known {
				r.started("satchel-demo-0badcafe", "vast:7")
			} else {
				r.started("satchel-demo-0badcafe", "vast:5")
			}
			err := run(r)
			if known {
				assert.ErrorContains(t, err, way, name)
				return
			}
			require.Error(t, err, name)
			for _, want := range []string{"no record of starting", "satchel-demo-", "loses the work since the last snapshot",
				"`satchel up demo --take-over` then starts", "If instance 7 has such a label, `satchel destroy 7 --force` ends it too"} {
				assert.ErrorContains(t, err, want, name)
			}
			assert.ErrorContains(t, err, "Vast console", name)
		}
		for name, run := range commands(context.Background()) {
			r := newRig(t)
			r.lease("vast:7")
			r.fail["status"] = errors.New("no answer")
			check(r, name, run)
		}
		for _, takeOver := range []bool{false, true} {
			r := newRig(t)
			r.lease("vast:7")
			r.h.rentals = rented{in: compute.Instance{ID: "7", Label: "satchel-demo-0badcafe", Status: "running"}}
			check(r, "up", func(r *rig) error { return r.up(takeOver) })
		}
	}
}

// Which settings an agent is to have depends on the lease.
func TestSnapshotNeedsTheLease(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	lease := filepath.Join(r.h.config.Replicas[0].Path, "sessions/demo/lease")
	require.NoError(t, os.WriteFile(lease, []byte("damaged"), 0o600))
	require.ErrorContains(t, runSnapshot(context.Background(), r.h, "demo", false), "nothing was saved")
	assert.NotContains(t, r.events, "snapshot")
	// Only what it saves depends on it.
	require.NoError(t, runStop(context.Background(), r.h, "demo"))
}

// restartedByHand is a container after a bare `docker restart`: its agent has no
// place in the tailnet until it gets a key.
type restartedByHand struct{ *rig }

func (c restartedByHand) Rekey(ctx context.Context, name, key string) error {
	err := c.rig.Rekey(ctx, name, key)
	if err == nil {
		c.answers["satchel-demo"] = agent.Status{State: "idle", Hostname: "satchel-demo", Holder: "local"}
	}
	return err
}

func byHand(t *testing.T) *rig {
	r := newRig(t)
	r.lease("local")
	r.save("img:1")
	r.state = runtime.State{Status: "running", Image: "img:1"}
	r.answers = map[string]agent.Status{}
	r.h.containers = restartedByHand{r}
	return r
}

func TestUpReconnectsAContainerRestartedByHand(t *testing.T) {
	for _, takeOver := range []bool{false, true} {
		r := byHand(t)
		require.NoError(t, r.up(takeOver))
		assert.Contains(t, r.events, "rekey")
		assert.Less(t, indexOf(r.events, "rekey"), indexOf(r.events, "configure"), "it keeps no settings")
		assert.NotContains(t, r.events, "restore")
		require.Len(t, r.settings, 1)
		assert.False(t, r.settings[0].NewSession)
		assert.Equal(t, "img:1", r.settings[0].BaseImage)
		assert.Contains(t, r.out.String(), "Ready: ssh root@satchel-demo")
		assert.Contains(t, r.out.String(), "satchel run demo")

		r = byHand(t)
		r.fail["rekey"] = errors.New("refused")
		r.h.retryFor = 0
		err := r.up(takeOver)
		require.ErrorContains(t, err, r.h.docker()+" stop satchel-demo")
		assert.NotContains(t, err.Error(), "last snapshot", "the container holds newer work")
		assert.NotContains(t, err.Error(), "rm -f")
	}
}

// A second copy of a session that runs elsewhere must not get back on the tailnet.
func TestUpNeverReconnectsAContainerOfASessionThatIsElsewhere(t *testing.T) {
	for name, machine := range map[string]rented{
		"running": {in: compute.Instance{ID: "7", Status: "running"}},
		// Then only one that answers may be taken for the session.
		"gone": {err: compute.ErrNoInstance},
	} {
		for _, takeOver := range []bool{false, true} {
			r := newRig(t)
			r.lease("vast:7")
			r.save("img:1")
			r.state = runtime.State{Status: "running", Image: "img:1"}
			r.answers = map[string]agent.Status{}
			r.h.containers = restartedByHand{r}
			r.h.rentals = machine
			require.Error(t, r.up(takeOver), name)
			assert.NotContains(t, r.events, "mint", name)
			assert.NotContains(t, r.events, "rekey", name)
			assert.Empty(t, r.forgot, name)
			assert.Equal(t, "vast:7", r.holder(), name)
		}
	}
}

func TestUpAfterAKilledRollbackSaysThatTheJobIsStopped(t *testing.T) {
	r, _ := leftover(t)
	require.NoError(t, r.up(true))
	assert.Contains(t, r.out.String(), "satchel run demo")
}

// The free allowance is the account's, and a cap is for one bucket.
func TestCapsOfOneAccountAreAddedUp(t *testing.T) {
	s3 := func(name, endpoint string, limit float64) config.ReplicaConfig {
		return config.ReplicaConfig{Name: name, Kind: "s3", Endpoint: endpoint, LimitGB: limit}
	}
	for name, c := range map[string]struct {
		replicas []config.ReplicaConfig
		warns    bool
	}{
		"one":            {[]config.ReplicaConfig{s3("a", "x.example.com", 20)}, false},
		"two defaults":   {[]config.ReplicaConfig{s3("a", "x.example.com", 0), s3("b", "https://X.example.com/", 0)}, true},
		"two that fit":   {[]config.ReplicaConfig{s3("a", "x.example.com", 4), s3("b", "x.example.com", 5)}, false},
		"other accounts": {[]config.ReplicaConfig{s3("a", "x.example.com", 0), s3("b", "y.example.com", 0)}, false},
		"one Azure account": {[]config.ReplicaConfig{
			{Name: "a", Kind: "azure-blob", Account: "x"}, {Name: "b", Kind: "azure-blob", Account: "x"},
		}, true},
		"two Azure accounts": {[]config.ReplicaConfig{
			{Name: "a", Kind: "azure-blob", Account: "x"}, {Name: "b", Kind: "azure-blob", Account: "y"},
		}, false},
		"a local one as well": {[]config.ReplicaConfig{s3("a", "", 9), {Name: "b", Kind: "local", LimitGB: 50}}, false},
	} {
		var out bytes.Buffer
		warnSharedAccount(&out, c.replicas)
		assert.Equal(t, c.warns, out.Len() > 0, "%s: %s", name, out.String())
		if c.warns {
			assert.Contains(t, out.String(), "a and b")
			assert.Contains(t, out.String(), "18.0 GB")
			assert.NotContains(t, out.String(), "R2")
		}
	}
}

func TestFreeStorageIsNamedForR2Only(t *testing.T) {
	at := config.ReplicaConfig{Kind: "s3", Endpoint: "https://account.r2.cloudflarestorage.com"}
	var out bytes.Buffer
	warnSharedAccount(&out, []config.ReplicaConfig{at, at})
	assert.Contains(t, out.String(), "The 10 GB that R2 has free are for the whole account")
}

// fleet is the machines on a Vast account.
type fleet struct {
	compute.Provider
	all []compute.Instance
}

func (f fleet) List(context.Context) ([]compute.Instance, error) { return f.all, nil }
func (f fleet) Get(_ context.Context, id string) (compute.Instance, error) {
	for _, in := range f.all {
		if in.ID == id {
			return in, nil
		}
	}
	return compute.Instance{}, compute.ErrNoInstance
}

// The host can have written the number of a machine that is gone into the lease,
// or of another session's, while the one that it is runs on.
func TestTakeOverLooksForTheMachineOfTheSession(t *testing.T) {
	ours := compute.Instance{ID: "7", Label: "satchel-demo-0badcafe", Status: "running"}
	dead := compute.Instance{ID: "7", Label: "satchel-demo-0badcafe", Status: "exited", Dead: true}
	others := compute.Instance{ID: "9", Label: "satchel-other-0011aabb", Status: "running"}
	for name, c := range map[string]struct {
		lease   string
		there   []compute.Instance
		unknown bool // home has no record of a start
		refusal string
		says    string // if it is taken over
	}{
		"ours runs on":                  {"vast:999", []compute.Instance{ours}, false, "instance 7", ""},
		"beside another's":              {"vast:9", []compute.Instance{ours, others}, false, "instance 7", ""},
		"ours is gone":                  {"vast:999", nil, false, "", ""},
		"only another's is there":       {"vast:9", []compute.Instance{others}, false, "", `"satchel-other-0011aabb"`},
		"as it should be":               {"vast:7", nil, false, "", ""},
		"destroyed on satchel's advice": {"vast:7", nil, true, "", ""},
		"no record, ours runs on":       {"vast:999", []compute.Instance{ours, others}, true, "`satchel destroy 7`", ""},
		"no record, ours is dead":       {"vast:999", []compute.Instance{dead}, true, "", "WARNING: instance 7"},
		"no record, the lease's is":     {"vast:7", []compute.Instance{ours}, true, "running", ""},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.lease(c.lease)
			r.save(r.h.config.BaseImage)
			r.h.rentals = fleet{all: c.there}
			if !c.unknown {
				r.started("satchel-demo-0badcafe", "vast:7")
			}
			err := r.up(true)
			if c.refusal != "" {
				assert.ErrorContains(t, err, c.refusal)
				assert.ErrorContains(t, err, "not taken over")
				assert.Equal(t, c.lease, r.holder())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "local", r.holder())
			assert.Contains(t, r.out.String(), c.says)
			if !strings.HasPrefix(c.says, "WARNING") {
				assert.NotContains(t, r.out.String(), "WARNING")
			}
		})
	}
}

func TestAStatusFromVastCannotSteerTheTerminal(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	r.h.rentals = rented{in: compute.Instance{ID: "7", Status: "run\x1b[2Jning\nReady"}}
	err := r.up(true)
	assert.ErrorContains(t, err, `run\x1b[2Jning\nReady`)
	assert.NotContains(t, err.Error(), "\x1b")
}

// The number can also be that of a machine which satchel has nothing to do with,
// and will not end.
func TestTakeOverIsNotHeldUpByAMachineThatSatchelDidNotRent(t *testing.T) {
	for label, refusals := range map[string][]string{
		"my own server":         nil,
		"satchel-x":             {"running"}, // may be the session's
		"satchel-demo-0badcafe": {"running"},
		"": {`its label is ""`, "give it any other label", "Vast console", "`satchel up demo --take-over`",
			"loses the work since the last snapshot"},
	} {
		t.Run(label, func(t *testing.T) {
			r := newRig(t)
			r.lease("vast:77")
			r.save(r.h.config.BaseImage)
			r.h.rentals = fleet{all: []compute.Instance{{ID: "77", Label: label, Status: "running"}}}
			err := r.up(true)
			if refusals == nil {
				require.NoError(t, err)
				assert.Equal(t, "local", r.holder())
				assert.Contains(t, r.out.String(), `its label is "my own server"`)
				return
			}
			for _, want := range append(refusals, "not taken over") {
				assert.ErrorContains(t, err, want)
			}
			assert.Equal(t, "vast:77", r.holder())
		})
	}
	// Home knows better than a label.
	r := newRig(t)
	r.lease("vast:77")
	r.started("satchel-demo-0badcafe", "vast:77")
	r.h.rentals = fleet{all: []compute.Instance{{ID: "77", Label: "my own server", Status: "running"}}}
	assert.ErrorContains(t, r.up(true), "not taken over")
}
