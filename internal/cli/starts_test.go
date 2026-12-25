package cli

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/job"
	"satchel/internal/proof"
	"satchel/internal/runtime"
	"satchel/internal/starts"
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
