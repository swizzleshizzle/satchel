package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compute"
	"satchel/internal/job"
	"satchel/internal/proof"
	"satchel/internal/runtime"
	"satchel/internal/starts"
	"satchel/internal/store"
)

// accepted is whom the client for hostname takes for the agent.
func (r *rig) accepted(hostname string) map[string]proof.Secret {
	r.t.Helper()
	require.Contains(r.t, r.asked, hostname)
	secrets, err := r.asked[hostname].Secrets()
	require.NoError(r.t, err)
	return secrets
}

func TestUpKeepsTheSecretOfTheContainer(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	secret := r.secret
	// `up` after a stop: the container is started with the same environment.
	r.state.Status, r.events = "exited", nil
	require.NoError(t, r.up(false))
	assert.Equal(t, map[string]proof.Secret{r.state.RunID: secret}, r.accepted("satchel-demo"))
	assert.Zero(t, r.inspects)
}

func TestALostSecretIsReadFromTheContainer(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	r.h.starts = starts.New(t.TempDir())
	require.NoError(t, runJob(context.Background(), r.h, "demo", job.Spec{Command: []string{"a"}}))
	assert.Equal(t, map[string]proof.Secret{r.state.RunID: r.secret}, r.accepted("satchel-demo"))
	assert.Equal(t, 1, r.inspects)
	require.NoError(t, runJob(context.Background(), r.h, "demo", job.Spec{Command: []string{"a"}}))
	assert.Equal(t, 1, r.inspects, "once")
	r.noSecrets(nil)
}

// As when the user has set the container aside and put another in its place.
func TestTheSecretIsThatOfTheContainerHere(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	r.state.RunID, r.secret = "00112233445566ff", proof.New()
	require.NoError(t, runJob(context.Background(), r.h, "demo", job.Spec{Command: []string{"a"}}))
	assert.Equal(t, map[string]proof.Secret{"00112233445566ff": r.secret}, r.accepted("satchel-demo"))
}

func TestAContainerWithoutASecretIsSaid(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	r.h.starts, r.fail["proofSecret"] = starts.New(t.TempDir()), proof.ErrUnknown
	_ = runJob(context.Background(), r.h, "demo", job.Spec{Command: []string{"a"}})
	assert.Contains(t, r.errOut.String(), "WARNING: satchel cannot tell the agent of the container here from another")
	_, err := r.asked["satchel-demo"].Secrets()
	assert.ErrorIs(t, err, proof.ErrUnknown)
}

func TestARentedSessionIsAskedAsTheRentedMachine(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	secret := proof.New()
	require.NoError(t, r.h.starts.Add("demo", starts.Start{ID: "satchel-demo-0badcafe", Holder: "vast:7", Secret: secret}))
	require.NoError(t, r.h.starts.Add("demo", starts.Start{ID: "satchel-demo-01dc0ffe", Holder: "vast:5", Secret: proof.New()}))
	r.now.Holder = "vast:7"
	require.NoError(t, runStop(context.Background(), r.h, "demo"))
	assert.Equal(t, map[string]proof.Secret{"satchel-demo-0badcafe": secret}, r.accepted("satchel-demo"))
}

func TestARemovedContainerIsForgottenByTheNextOne(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	r.save(r.h.config.BaseImage)
	r.state = runtime.State{} // removed by hand
	require.NoError(t, r.up(false))
	all, err := r.h.starts.Of("demo")
	require.NoError(t, err)
	require.Len(t, all, 1)
	assert.Equal(t, r.secret, all[0].Secret)
}

func TestPrintableHidesProofSecrets(t *testing.T) {
	secret := string(proof.New())
	assert.NotContains(t, newRig(t).h.printable("x "+secret+" y"), secret)
}

func TestTheDeviceOfAContainerIsDeletedByID(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	require.NoError(t, r.asked["satchel-demo"].Proven(r.state.RunID, "n1"))
	r.state.Status = "exited"
	require.NoError(t, r.up(false))
	assert.Equal(t, []string{"n1"}, r.unplugged, "it gets a new one")

	require.NoError(t, r.asked["satchel-demo"].Proven(r.state.RunID, "n2"))
	r.save(r.h.config.BaseImage)
	r.state = runtime.State{} // removed by hand
	require.NoError(t, r.up(false))
	assert.Equal(t, []string{"n1", "n2"}, r.unplugged)
}

func TestTakeOverDeletesTheDeviceOfTheRentedMachine(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	r.save(r.h.config.BaseImage)
	r.h.rentals = deadRental{}
	require.NoError(t, r.h.starts.Add("demo",
		starts.Start{ID: "satchel-demo-0badcafe", Holder: "vast:7", Secret: proof.New(), Devices: []string{"n7"}}))
	require.NoError(t, r.up(true))
	assert.Equal(t, []string{"n7"}, r.unplugged)
	all, err := r.h.starts.Of("demo")
	require.NoError(t, err)
	assert.Len(t, all, 2, "the machine is still there, if dead")

	r.h.rentals = noRentals{}
	require.NoError(t, r.asked["satchel-demo"].Proven(r.state.RunID, "n1"))
	require.NoError(t, r.up(true))
	all, err = r.h.starts.Of("demo")
	require.NoError(t, err)
	require.Len(t, all, 1, "now it is gone, so it is forgotten")
	assert.Equal(t, starts.Local, all[0].Holder)
	assert.Equal(t, []string{"satchel-demo-incoming"}, r.unproven, "no ID was noted any more")
}

// deadRental is Vast with one machine, which will not run again.
type deadRental struct{ compute.Provider }

func (deadRental) Get(context.Context, string) (compute.Instance, error) {
	return compute.Instance{ID: "7", Label: "satchel-demo-0badcafe", Status: "exited", Dead: true}, nil
}
func (d deadRental) List(ctx context.Context) ([]compute.Instance, error) {
	in, err := d.Get(ctx, "7")
	return []compute.Instance{in}, err
}

// noRentals is Vast with no machine left.
type noRentals struct{ compute.Provider }

func (noRentals) Get(context.Context, string) (compute.Instance, error) {
	return compute.Instance{}, compute.ErrNoInstance
}
func (noRentals) List(context.Context) ([]compute.Instance, error) { return nil, nil }

// watchedTailnet calls before ahead of each delete by ID.
type watchedTailnet struct {
	rigTailnet
	before func(id string)
}

// rentedAway is a session on a rented machine that is dead, or only looks so.
func rentedAway(t *testing.T) *rig {
	r := newRig(t)
	r.lease("vast:7")
	r.save(r.h.config.BaseImage)
	r.h.rentals = deadRental{}
	r.started("satchel-demo-0badcafe", "vast:7", "n7")
	return r
}

// A rented agent cannot be given a new key, so while the lease names its machine
// it must keep its device: an offline host can come back.
func TestTakeOverUnplugsOnlyOnceTheLeaseIsHere(t *testing.T) {
	r := rentedAway(t)
	r.h.tailnet = watchedTailnet{rigTailnet{r}, func(string) { assert.Equal(t, "local", r.holder()) }}
	require.NoError(t, r.up(true))
	assert.Contains(t, r.unplugged, "n7")
}

func TestTakeOverGoesOnIfTheDeviceCannotBeDeleted(t *testing.T) {
	r := rentedAway(t)
	r.fail["unplug"] = errors.New("tailscale is down")
	require.NoError(t, r.up(true))
	assert.Equal(t, "local", r.holder())
	assert.Contains(t, r.errOut.String(), "WARNING")
	assert.Contains(t, r.errOut.String(), "tailscale is down")

	// The next command that clears up tries again, once the machine is gone.
	r.fail["unplug"], r.unplugged = nil, nil
	r.h.sweep(context.Background(), "demo")
	assert.Empty(t, r.unplugged)
	r.h.rentals = noRentals{}
	r.h.sweep(context.Background(), "demo")
	assert.Equal(t, []string{"n7"}, r.unplugged)
}

func (w watchedTailnet) DeleteDevice(ctx context.Context, id string) error {
	w.before(id)
	return w.rigTailnet.DeleteDevice(ctx, id)
}

// Without the secret nobody can be heard, which says nothing about the agent.
func TestARecordThatCannotBeReadCostsNoDevice(t *testing.T) {
	for what, spoil := range map[string]func(r *rig, dir string){
		"damaged": func(r *rig, dir string) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, "demo", r.state.RunID), []byte("{}"), 0o600))
		},
		"lost, and docker does not say": func(r *rig, dir string) {
			require.NoError(t, os.RemoveAll(dir))
			r.fail["proofSecret"] = errors.New("docker is busy")
		},
	} {
		for _, status := range []string{"running", "paused", "exited"} {
			r, dir := newRig(t), t.TempDir()
			r.h.starts = starts.New(dir)
			require.NoError(t, r.newSession())
			spoil(r, dir)
			r.state.Status, r.fail["status"], r.forgot = status, errors.New("no answer"), nil
			r.keys = nil
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := runUp(ctx, r.h, "demo", false, "", "")
			cancel()
			assert.ErrorContains(t, err, dir, "%s, %s: it says where to look", what, status)
			assert.Empty(t, r.forgot, "%s, %s", what, status)
			assert.Empty(t, r.keys, "%s, %s", what, status)
		}
	}
}

func TestAFailedClearUpIsNotCalledALostSecret(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	require.NoError(t, r.asked["satchel-demo"].Proven(r.state.RunID, "n1"))
	r.state.RunID, r.secret = "00112233445566ff", proof.New()
	r.fail["unplug"] = errors.New("tailscale is down")
	require.NoError(t, runJob(context.Background(), r.h, "demo", job.Spec{Command: []string{"a"}}))
	assert.Contains(t, r.errOut.String(), "tailscale is down")
	assert.NotContains(t, r.errOut.String(), "cannot tell")
}

// sometimes is a replica that does not answer while away is set.
type sometimes struct {
	backend.Backend
	away *bool
}

func (s sometimes) Put(ctx context.Context, name string, data []byte) error {
	if *s.away {
		return errors.New("no route to the replica")
	}
	return s.Backend.Put(ctx, name, data)
}

func (s sometimes) Get(ctx context.Context, name string) ([]byte, error) {
	if *s.away {
		return nil, errors.New("no route to the replica")
	}
	return s.Backend.Get(ctx, name)
}

// asked calls then once Vast has been asked about a machine.
type asked struct {
	compute.Provider
	then func()
}

func (a asked) Get(ctx context.Context, id string) (compute.Instance, error) {
	defer a.then()
	return a.Provider.Get(ctx, id)
}

// halfTakenOver is a session whose take-over has failed, as the replica that is
// read first stopped answering: the other one says local, but vast:7 is in effect.
func halfTakenOver(t *testing.T, rentals compute.Provider) (r *rig, away *bool) {
	r, away = newRig(t), new(bool)
	r.h.store = store.New([]backend.Backend{sometimes{backend.NewLocal("a", t.TempDir()), away}, backend.NewLocal("b", t.TempDir())},
		nil, chunker.Pol(r.h.config.ChunkerPol))
	r.h.book.Store = r.h.store
	r.lease("vast:7")
	require.NoError(t, r.h.book.Confirm(context.Background(), "demo", r.saveAs(r.h.config.BaseImage, "")))
	r.h.rentals = asked{rentals, func() { *away = true }}
	r.started("satchel-demo-0badcafe", "vast:7", "n7")
	require.Error(t, r.up(true))
	require.Equal(t, "local", r.holder(), "what the other replica says")
	return r, away
}

// An offline host can come back, and is then still the session.
func TestAFailedTakeOverLeavesTheMachineItsDevice(t *testing.T) {
	r, away := halfTakenOver(t, deadRental{})
	assert.NotContains(t, r.unplugged, "n7")
	r.h.sweep(context.Background(), "demo")
	assert.NotContains(t, r.unplugged, "n7", "nor by a later command")
	*away = false
	assert.Equal(t, "vast:7", r.holder())
}

// Of a machine that is gone nothing is left to lose, and it can still be taken over.
func TestAFailedTakeOverOfAMachineThatIsGoneCanBeRepeated(t *testing.T) {
	r, away := halfTakenOver(t, noRentals{})
	*away = false
	r.h.rentals = noRentals{}
	require.Equal(t, "vast:7", r.holder())
	require.NoError(t, r.up(true))
	assert.Equal(t, "local", r.holder())
}

func TestADamagedRecordStopsATakeOverBeforeTheLease(t *testing.T) {
	r, dir := newRig(t), t.TempDir()
	r.h.starts = starts.New(dir)
	r.lease("vast:7")
	r.save(r.h.config.BaseImage)
	r.h.rentals = deadRental{}
	r.started("satchel-demo-0badcafe", "vast:7", "n7")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "demo", "00112233445566ff"), []byte("{}"), 0o600))
	assert.ErrorContains(t, r.up(true), "damaged")
	assert.Equal(t, "vast:7", r.holder())
	assert.Empty(t, r.unplugged)
}

func TestSnapshotWarnsOfFilesNotSaved(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	r.status = agent.Status{State: "ready", NotSaved: []string{"/root/.bashrc"}}
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo"))
	assert.Contains(t, r.errOut.String(), "WARNING")
	assert.Contains(t, r.errOut.String(), "/root/.bashrc")
}
