package cli

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compat"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/job"
	"satchel/internal/proof"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
	"satchel/internal/store"
)

const (
	mintedKey = "tskey-auth-MINTED"
	s3Secret  = "s3-SECRET"
)

// unlistable is a replica that can be told to fail at listing.
type unlistable struct {
	backend.Backend
	err *error
}

func (u unlistable) List(ctx context.Context, prefix string) ([]string, error) {
	if *u.err != nil && strings.HasPrefix(prefix, "snapshots/") {
		return nil, *u.err
	}
	return u.Backend.List(ctx, prefix)
}

// rig is a home machine with everything outside it faked.
type rig struct {
	found       agent.ReadBack // what a save finds in the storage
	old         bool           // the agent is too old to look there
	t           *testing.T
	h           home
	out, errOut bytes.Buffer
	events      []string
	listErr     error

	state     runtime.State
	specs     []runtime.ContainerSpec
	fail      map[string]error // by event
	rekeys    int              // how many Rekeys fail first
	rekeyErr  error            // how they fail
	rekeyErrs []error          // or how each does, in turn
	keys      []string
	settings  []agent.Settings
	status    agent.Status // what a wait ends with
	now       agent.Status // what the agent says when just asked
	jobs      []job.Spec
	restored  []snapshot.Ref // what an agent was told to restore
	forgot    []string
	// answers, if not nil, says who answers to which name.
	answers   map[string]agent.Status
	promoted  []string
	unplugged []string // devices deleted by ID
	unproven  []string // hostnames whose unproven devices were deleted
	binds     []runtime.Mount
	secret    proof.Secret // of the container here
	inspects  int          // how often that was read from docker
	// asked is what home would accept as each agent that was asked for, by hostname.
	asked map[string]proof.Known
}

// named is the agent asked for under one hostname.
type named struct {
	*rig
	hostname string
}

func (a named) Status(context.Context) (agent.Status, error) {
	if a.answers == nil {
		return a.now, a.fail["status"]
	}
	st, ok := a.answers[a.hostname]
	if !ok {
		return agent.Status{}, errors.New("no answer")
	}
	return st, nil
}

// Promote moves the answer to the new name.
func (a named) Promote(_ context.Context, hostname string) error {
	a.promoted = append(a.promoted, a.hostname+" to "+hostname)
	if a.answers != nil {
		st := a.answers[a.hostname]
		st.Hostname = hostname
		delete(a.answers, a.hostname)
		a.answers[hostname] = st
	}
	return a.event("promote")
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, fail: map[string]error{}, secret: proof.New(), asked: map[string]proof.Known{}}
	replica, bin := t.TempDir(), t.TempDir()+"/satchel"
	require.NoError(t, os.WriteFile(bin, []byte("x"), 0o700))
	c := config.Default()
	c.Replicas = []config.ReplicaConfig{
		{Name: "local", Kind: "local", Path: replica},
		{Name: "r2", Kind: "s3", Bucket: "b", SecretKey: s3Secret, LimitGB: 9},
	}
	c.AllowedLogins, c.ChunkerPol = []string{"you@example.com"}, 0x3DA3358B4DC173
	st := store.New([]backend.Backend{unlistable{backend.NewLocal("local", replica), &r.listErr}},
		nil, chunker.Pol(c.ChunkerPol))
	r.binds = []runtime.Mount{{Source: replica, Target: replicaTarget + "0"}}
	r.h = home{
		config: c, store: st, containers: r, bin: bin, dir: t.TempDir(), starts: starts.New(t.TempDir()),
		domain: func(name string) (crypt.Domain, error) {
			return crypt.SessionDomain(crypt.Key{1}, name), session.ValidName(name)
		},
		book: session.Book{Store: st, Dir: t.TempDir(), Keys: homeKeys},
		join: func(context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
			if err := r.event("join"); err != nil {
				return nil, nil, err
			}
			return func(hostname string, known proof.Known) sessionAgent {
				r.asked[hostname] = known
				assert.Contains(t, []string{"satchel-demo", "satchel-demo-incoming"}, hostname)
				return named{r, hostname}
			}, func() error { return r.event("leave") }, nil
		},
		mint: func(context.Context) (string, error) { return mintedKey, r.event("mint") },
		forget: func(_ context.Context, hostname string) error {
			r.forgot = append(r.forgot, hostname)
			return r.event("forget")
		},
		tailnet:    rigTailnet{r},
		retryEvery: time.Millisecond, retryFor: time.Second, scanFor: 2 * time.Second, answerFor: 20 * time.Millisecond,
		out: &r.out, errOut: &r.errOut,
	}
	return r
}

// rigTailnet is what a move that is not made here would use.
type rigTailnet struct{ r *rig }

func (n rigTailnet) SessionKey(ctx context.Context, _ time.Duration) (string, error) {
	return n.r.h.mint(ctx)
}
func (n rigTailnet) DeleteDeviceByHostname(ctx context.Context, hostname string) error {
	return n.r.h.forget(ctx, hostname)
}
func (n rigTailnet) DeleteDevice(_ context.Context, id string) error {
	n.r.unplugged = append(n.r.unplugged, id)
	return n.r.fail["unplug"]
}

func (n rigTailnet) DeleteUnproven(_ context.Context, hostname string, _ func(string) bool) error {
	n.r.unproven = append(n.r.unproven, hostname)
	return n.r.fail["unproven"]
}

func homeKeys(name string) (crypt.Domain, error) {
	return crypt.HomeDomain(crypt.Key{1}, name), session.ValidName(name)
}

func (r *rig) event(name string) error {
	r.events = append(r.events, name)
	return r.fail[name]
}

func (r *rig) Run(_ context.Context, s runtime.ContainerSpec) error {
	r.specs = append(r.specs, s)
	// Or a kill now would leave a container that home does not know.
	secrets, knownErr := r.h.starts.Known("demo", "local").Secrets()
	assert.NoError(r.t, knownErr)
	assert.Equal(r.t, map[string]proof.Secret{s.RunID: proof.Secret(s.Env[proof.Env])}, secrets)
	err := r.event("run")
	if err == nil {
		r.state = runtime.State{Status: "running", Image: s.Image, RunID: s.RunID}
		r.secret = proof.Secret(s.Env[proof.Env])
	}
	return err
}
func (r *rig) ProofSecret(context.Context, string) (proof.Secret, error) {
	r.inspects++
	return r.secret, r.fail["proofSecret"]
}
func (r *rig) Start(context.Context, string) error {
	err := r.event("start")
	if err == nil {
		r.state.Status = "running"
	}
	return err
}
func (r *rig) State(context.Context, string) (runtime.State, error) { return r.state, r.fail["state"] }
func (r *rig) Binds(context.Context, string) ([]runtime.Mount, error) {
	return r.binds, r.fail["binds"]
}
func (r *rig) Pause(context.Context, string) error   { return r.event("pause") }
func (r *rig) Unpause(context.Context, string) error { return r.event("unpause") }
func (r *rig) Remove(ctx context.Context, _ string) error {
	assert.NoError(r.t, ctx.Err(), "clean-up must run after a Ctrl-C too")
	r.state = runtime.State{}
	return r.event("remove")
}
func (r *rig) Owner(context.Context, string, string) (int, int, bool, error) {
	return 0, 0, false, nil
}
func (r *rig) ReadFile(context.Context, string, string) ([]byte, bool, error) { return nil, false, nil }
func (r *rig) Rekey(_ context.Context, _, key string) error {
	r.keys = append(r.keys, key)
	r.events = append(r.events, "rekey")
	if len(r.keys) <= len(r.rekeyErrs) {
		return r.rekeyErrs[len(r.keys)-1]
	}
	if len(r.keys) <= r.rekeys {
		return cmp.Or(r.rekeyErr, errors.New("not joined"))
	}
	return r.fail["rekey"]
}
func (r *rig) CheckMounts(context.Context, string, string) error { return r.event("checkMounts") }
func (r *rig) Logs(context.Context, string) (string, error) {
	return "starting\nbase scan failed " + mintedKey + " " + s3Secret + " tskey-auth-OTHER \x1b[31m\n", r.fail["logs"]
}
func (r *rig) Status(context.Context) (agent.Status, error) { return r.now, r.fail["status"] }

func (r *rig) Configure(_ context.Context, s agent.Settings) error {
	r.settings = append(r.settings, s)
	return r.event("configure")
}
func (r *rig) Restore(_ context.Context, ref snapshot.Ref) error {
	r.restored = append(r.restored, ref)
	return r.event("restore")
}
func (r *rig) Snapshot(context.Context) error {
	return r.agentSaves("snapshot quick", nil)
}
func (r *rig) SnapshotReadBack(context.Context) error {
	found := &r.found
	if r.old {
		found = nil
	}
	return r.agentSaves("snapshot", found)
}
func (r *rig) agentSaves(event string, found *agent.ReadBack) error {
	r.status.ReadBack = found
	if err := r.event(event); err != nil {
		return err
	}
	// As the real one, it notes the image it was told of.
	image := "img"
	if len(r.settings) > 0 {
		image = r.settings[len(r.settings)-1].BaseImage
	}
	ref := r.saveAs(image, r.status.Snapshot)
	r.status.Snapshot, r.status.Digest = ref.ID, ref.Digest
	return nil
}
func (r *rig) WaitState(_ context.Context, want string, _ time.Duration) (agent.Status, error) {
	return r.status, r.event("wait " + want)
}
func (r *rig) StartJob(_ context.Context, s job.Spec) error {
	r.jobs = append(r.jobs, s)
	return r.event("startJob")
}
func (r *rig) ResumeJob(context.Context) error { return r.event("resumeJob") }
func (r *rig) Facts(context.Context) (compat.Facts, error) {
	return compat.Facts{CPUFlags: []string{"avx"}}, r.event("facts")
}
func (r *rig) PushSecrets(context.Context, []agent.SecretFile) error { return r.event("pushSecrets") }
func (r *rig) FetchSecrets(context.Context) ([]agent.SecretFile, error) {
	return nil, r.event("fetchSecrets")
}
func (r *rig) Promote(context.Context, string) error { return r.event("promote") }
func (r *rig) StopJob(context.Context) (bool, error) {
	return r.status.Job.State == "running", r.event("stopJob")
}

func (r *rig) lease(holder string) {
	r.t.Helper()
	d, err := r.h.domain("demo")
	require.NoError(r.t, err)
	require.NoError(r.t, session.SetLease(context.Background(), r.h.store, d, session.Lease{Session: "demo", Holder: holder}, ""))
}

func (r *rig) holder() string {
	d, err := r.h.domain("demo")
	require.NoError(r.t, err)
	l, err := session.GetLease(context.Background(), r.h.store, d, "demo")
	if errors.Is(err, backend.ErrNotFound) {
		return ""
	}
	require.NoError(r.t, err)
	return l.Holder
}

// save saves a snapshot as an agent does on home's order.
func (r *rig) save(image string) string {
	r.t.Helper()
	ref := r.saveAs(image, "")
	require.NoError(r.t, r.h.book.Confirm(context.Background(), "demo", ref, image))
	return ref.ID
}

// saveAs saves a snapshot that sorts after parent.
func (r *rig) saveAs(image, parent string) snapshot.Ref {
	r.t.Helper()
	d, err := r.h.domain("demo")
	require.NoError(r.t, err)
	m := snapshot.Manifest{ID: snapshot.NewID(time.Now(), parent), Session: "demo", BaseImage: image}
	ref, err := snapshot.Save(context.Background(), r.h.book.Store, d, m, snapshot.Index{})
	require.NoError(r.t, err)
	return ref
}

func (r *rig) newSession() error { return runNew(context.Background(), r.h, "demo", "") }
func (r *rig) up(takeOver bool) error {
	return runUp(context.Background(), r.h, "demo", takeOver, "", "")
}

// noSecrets checks everything that was shown for the keys.
func (r *rig) noSecrets(err error) {
	text := r.out.String() + r.errOut.String() + fmt.Sprint(err)
	assert.NotContains(r.t, text, mintedKey)
	assert.NotContains(r.t, text, s3Secret)
	assert.NotContains(r.t, text, "satchel-proof-")
}

func TestNew(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	assert.Equal(t, []string{"checkMounts", "join", "forget", "mint", "run", "wait idle", "configure", "leave"}, r.events)
	assert.Equal(t, "local", r.holder())
	assert.Contains(t, r.out.String(), "Ready: ssh root@satchel-demo")

	spec, image := r.specs[0], r.h.config.BaseImage
	assert.Equal(t, "satchel-demo", spec.Name)
	assert.Equal(t, "satchel-demo", spec.Hostname)
	assert.Equal(t, image, spec.Image)
	secret := spec.Env["SATCHEL_PROOF"]
	assert.Regexp(t, "^satchel-proof-[0-9a-f]{64}$", secret)
	assert.Equal(t, map[string]string{"SATCHEL_SESSION": "demo", "TS_AUTHKEY": mintedKey, "SATCHEL_PROOF": secret}, spec.Env)
	assert.True(t, spec.GPUs)
	assert.Equal(t, [2]int{8, 2}, [2]int{spec.MemoryGB, spec.ShmGB})
	assert.Equal(t, r.h.bin, spec.BinPath)
	replica := r.h.config.Replicas[0].Path
	assert.Equal(t, []runtime.Mount{{Source: replica, Target: "/opt/satchel/replica-0"}}, spec.Mounts)

	s := r.settings[0]
	assert.True(t, s.NewSession)
	assert.Equal(t, "demo", s.Session)
	assert.Equal(t, image, s.BaseImage)
	assert.Equal(t, r.h.config.ForwardPorts, s.ForwardPorts)
	assert.Equal(t, r.h.config.AllowedLogins, s.AllowedLogins)
	assert.Equal(t, r.h.config.SecretFiles, s.SecretFiles)
	assert.NotEmpty(t, s.SecretFiles)
	d, err := r.h.domain("demo")
	require.NoError(t, err)
	assert.Equal(t, d, s.Domain)
	require.Len(t, s.Replicas, 2)
	assert.Equal(t, "/opt/satchel/replica-0", s.Replicas[0].Path)
	assert.Equal(t, s3Secret, s.Replicas[1].SecretKey)
	assert.Equal(t, replica, r.h.config.Replicas[0].Path, "the config itself is not rewritten")
	r.noSecrets(nil)
}

func TestNewRefuses(t *testing.T) {
	for what, c := range map[string]struct {
		prepare func(*rig)
		says    string
	}{
		"saved before":     {func(r *rig) { r.save("img") }, "satchel up demo"},
		"listing fails":    {func(r *rig) { r.listErr = errors.New("unreachable") }, "unreachable"},
		"leased elsewhere": {func(r *rig) { r.lease("vast:7") }, "vast:7"},
		"running":          {func(r *rig) { r.state.Status = "running" }, "already"},
		"stopped":          {func(r *rig) { r.state.Status = "exited" }, "satchel up demo"},
		"state unknown":    {func(r *rig) { r.fail["state"] = errors.New("daemon down") }, "daemon down"},
		"broken mounts":    {func(r *rig) { r.fail["checkMounts"] = runtime.ErrMountsBroken }, "empty"},
		"no replica folder": {func(r *rig) {
			r.h.config.Replicas[0].Path += "/missing"
		}, "local"},
		"no binary": {func(r *rig) { r.h.bin += ".missing" }, "satchel.missing"},
	} {
		t.Run(what, func(t *testing.T) {
			r := newRig(t)
			c.prepare(r)
			err := r.newSession()
			assert.ErrorContains(t, err, c.says)
			assert.NotContains(t, r.events, "run")
			assert.NotContains(t, r.events, "remove")
			assert.NotContains(t, r.events, "mint")
			assert.Empty(t, r.forgot, "a node that may be live elsewhere")
		})
	}
	assert.Error(t, runNew(context.Background(), newRig(t).h, "Bad Name", ""))
}

func TestNewCleansUpAndCanBeRunAgain(t *testing.T) {
	for _, step := range []string{"run", "wait idle", "configure"} {
		t.Run(step, func(t *testing.T) {
			r := newRig(t)
			r.fail[step] = errors.New("boom")
			// docker can leave a container behind when it cannot start it.
			if step == "run" {
				r.h.containers = createsAndFails{r}
			}
			err := r.newSession()
			assert.ErrorContains(t, err, "boom")
			assert.Contains(t, r.events, "remove")
			assert.Equal(t, []string{"satchel-demo", "satchel-demo"}, r.forgot)
			r.noSecrets(err)
			left, startsErr := r.h.starts.Of("demo")
			require.NoError(t, startsErr)
			assert.Empty(t, left, "of a container that has been removed")

			r.fail, r.events, r.h.containers = map[string]error{}, nil, r
			require.NoError(t, r.newSession())
		})
	}
}

type createsAndFails struct{ *rig }

func (c createsAndFails) Run(ctx context.Context, s runtime.ContainerSpec) error {
	err := c.rig.Run(ctx, s)
	c.rig.state = runtime.State{Status: "created", RunID: s.RunID}
	return err
}

func TestNewSaysWhenItCannotCleanUp(t *testing.T) {
	r := newRig(t)
	r.fail["configure"], r.fail["remove"] = errors.New("boom"), errors.New("stuck")
	err := r.newSession()
	assert.ErrorContains(t, err, "boom")
	assert.ErrorContains(t, err, "stuck")
	assert.ErrorContains(t, err, "satchel-demo")
}

// cancels stands in for Ctrl-C while the agent is waited for.
type cancels struct {
	*rig
	cancel context.CancelFunc
}

func (c cancels) WaitState(ctx context.Context, _ string, _ time.Duration) (agent.Status, error) {
	c.cancel()
	return agent.Status{}, ctx.Err()
}

func TestNewCleansUpAfterCtrlC(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	join := r.h.join
	r.h.join = func(ctx context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		_, leave, err := join(ctx)
		return func(string, proof.Known) sessionAgent { return cancels{r, cancel} }, leave, err
	}
	// The rig's Remove fails the test if it is given the cancelled context.
	assert.ErrorIs(t, runNew(ctx, r.h, "demo", ""), context.Canceled)
	assert.Equal(t, []string{"checkMounts", "join", "forget", "mint", "run", "remove", "forget", "leave"}, r.events)
}

func TestUpRestoresIntoAFreshContainer(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	id := r.save("img:made-with")
	require.NoError(t, runUp(context.Background(), r.h, "demo", false, "img:made-with", ""))
	assert.Equal(t, []string{"checkMounts", "join", "forget", "mint", "run", "wait idle", "configure", "restore", "wait ready", "leave"}, r.events)
	assert.Equal(t, "img:made-with", r.specs[0].Image)
	assert.Equal(t, "img:made-with", r.settings[0].BaseImage)
	assert.False(t, r.settings[0].NewSession)
	assert.Contains(t, r.out.String(), "Restored snapshot "+id)
}

func TestUpSaysThatCopiesWereLeftOut(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.save("img:made-with")
	r.status = agent.Status{State: "ready", LeftOut: 100e9}
	require.NoError(t, runUp(context.Background(), r.h, "demo", false, "img:made-with", ""))
	assert.Contains(t, r.out.String(), "needs 100.0 GB free beside")
	assert.Contains(t, r.out.String(), "`satchel check demo`")
}

func TestUpRemovesItsContainerIfTheRestoreFails(t *testing.T) {
	for _, step := range []string{"restore", "wait ready"} {
		r := newRig(t)
		r.lease("local")
		r.save(r.h.config.BaseImage)
		r.fail[step] = errors.New("boom")
		err := r.up(false)
		assert.ErrorContains(t, err, "boom")
		assert.ErrorContains(t, err, "removed")
		assert.Contains(t, r.events, "remove")
		assert.Equal(t, []string{"satchel-demo", "satchel-demo"}, r.forgot, "before the node, and after its removal")
		r.noSecrets(err)
	}
}

func TestUpLease(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	r.save(r.h.config.BaseImage)
	assert.ErrorContains(t, r.up(false), "vast:7")
	assert.ErrorContains(t, r.up(true), "vast:7", "--take-over takes no session from a machine that cannot be asked about")
	assert.Empty(t, r.events)

	r = newRig(t)
	r.save(r.h.config.BaseImage)
	assert.ErrorContains(t, r.up(false), "--take-over")
	assert.Empty(t, r.events)
	assert.Empty(t, r.holder())
	require.NoError(t, r.up(true))
	assert.Equal(t, "local", r.holder())
}

func TestUpWithNothingToUse(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	assert.ErrorContains(t, r.up(false), "satchel new demo")
	assert.Empty(t, r.events)
}

func TestUpRefusesALiveContainer(t *testing.T) {
	for status, says := range map[string]string{"running": "satchel up demo", "restarting": "restarting"} {
		r := newRig(t)
		r.lease("local")
		r.save(r.h.config.BaseImage)
		r.state = runtime.State{Status: status, Image: "img"}
		assert.ErrorContains(t, r.up(false), says)
		if status == "running" {
			assert.ErrorContains(t, r.up(false), r.h.docker()+" stop satchel-demo")
		}
		// The tailnet is joined to see whether it only lacks its name; that is all.
		for _, e := range r.events {
			assert.Contains(t, []string{"join", "leave"}, e)
		}
	}
}

func stopped(t *testing.T) *rig {
	r := newRig(t)
	r.lease("local")
	r.state = runtime.State{Status: "exited", Image: "img:container"}
	return r
}

func TestUpStartsAStoppedContainer(t *testing.T) {
	r := stopped(t)
	r.save("img:snapshot")
	r.rekeys = 2
	require.NoError(t, r.up(false))
	assert.Equal(t, []string{"join", "forget", "forget", "start", "mint", "rekey", "mint", "rekey", "mint", "rekey",
		"wait idle", "configure", "wait idle", "leave"}, r.events)
	assert.Equal(t, []string{mintedKey, mintedKey, mintedKey}, r.keys)
	// What the container was made from, whatever was saved or is configured.
	assert.Equal(t, "img:container", r.settings[0].BaseImage)
	assert.False(t, r.settings[0].NewSession)
	assert.Contains(t, r.out.String(), "Started")
	assert.Contains(t, r.out.String(), "nothing was restored")
}

func TestUpNewSessionOnlyWhenThereSurelyIsNoSnapshot(t *testing.T) {
	r := stopped(t)
	require.NoError(t, r.up(false))
	assert.True(t, r.settings[0].NewSession)

	r = stopped(t)
	r.listErr = errors.New("unreachable")
	require.NoError(t, r.up(false))
	assert.False(t, r.settings[0].NewSession)
	assert.Contains(t, r.errOut.String(), "unreachable")

	// Refused by the agent as never restored: the work must not be removed.
	r = stopped(t)
	r.listErr = errors.New("unreachable")
	r.status.NeedsRestore = true
	err := r.up(false)
	assert.ErrorContains(t, err, "do not remove")
	assert.NotContains(t, r.events, "remove")
}

func TestUpSaysThatARestoreWasUnfinished(t *testing.T) {
	r := stopped(t)
	r.save(r.h.config.BaseImage)
	r.status.NeedsRestore = true
	err := r.up(false)
	assert.ErrorContains(t, err, "unfinished")
	assert.ErrorContains(t, err, "rm -f satchel-demo")
	assert.ErrorContains(t, err, "satchel up demo")
	assert.NotContains(t, r.events, "remove")
	assert.NotContains(t, r.events, "restore")
}

func TestUpNeverRemovesAStoppedContainer(t *testing.T) {
	for _, step := range []string{"forget", "start", "rekey", "wait idle", "configure"} {
		r := stopped(t)
		r.h.retryFor = 5 * time.Millisecond
		r.fail[step] = errors.New("boom")
		err := r.up(false)
		assert.ErrorContains(t, err, "boom", step)
		assert.NotContains(t, r.events, "remove", step)
		r.noSecrets(err)
		// It is running now, which `up` would refuse.
		if step != "start" && step != "forget" {
			assert.ErrorContains(t, err, "DOCKER_HOST="+r.h.config.DockerHost+" "+r.h.config.DockerBin+" stop satchel-demo", step)
		}
	}
}

func TestSnapshot(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.status = agent.Status{Job: job.Status{State: "exited"}}
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	assert.Equal(t, []string{"join", "snapshot", "wait ready", "leave"}, r.events)
	assert.Equal(t, r.status.Snapshot+"\n", r.out.String())
	assert.Equal(t, "Saving, and checking what is stored already (--quick leaves that out)...\n", r.errOut.String())
}

func TestSnapshotQuick(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", true))
	assert.Contains(t, r.events, "snapshot quick")
	assert.NotContains(t, r.events, "snapshot")
	assert.Empty(t, r.errOut.String())
}

func TestSnapshotSaysWhatItFoundInTheStorage(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.found = agent.ReadBack{Repaired: 2, Failed: 1, Why: &agent.Failure{Message: "archived"}}
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	assert.Contains(t, r.errOut.String(), "Repaired 2 damaged copies")
	assert.Contains(t, r.errOut.String(), "1 copies in the storage could not be checked or repaired")
	assert.Contains(t, r.errOut.String(), "archived")

	r = newRig(t)
	r.lease("local")
	r.found = agent.ReadBack{Repaired: 2}
	r.fail["wait ready"] = errors.New("no")
	require.Error(t, runSnapshot(context.Background(), r.h, "demo", false))
	assert.Contains(t, r.errOut.String(), "Repaired 2 damaged copies", "the next save will not find them")
}

func TestSnapshotWithAnOlderAgentSaysThatNothingWasChecked(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.old = true
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	assert.Contains(t, r.errOut.String(), "was not checked or repaired")
	assert.Contains(t, r.errOut.String(), "restart satchel-demo")
}

func TestSnapshotWarnsWhileAJobRuns(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.status = agent.Status{Job: job.Status{State: "running"}}
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	assert.Contains(t, r.errOut.String(), "checkpoint")
	assert.Contains(t, r.errOut.String(), "incomplete")
}

func TestSnapshotWarnsOfFullStorage(t *testing.T) {
	for _, fail := range []error{nil, store.ErrStorageLimit} {
		r := newRig(t)
		r.lease("local")
		replica := r.h.config.Replicas[0].Path
		r.h.store = store.New([]backend.Backend{backend.NewLocal("local", replica)},
			map[string]int64{"local": 100}, chunker.Pol(r.h.config.ChunkerPol))
		require.NoError(t, os.WriteFile(replica+"/blob", make([]byte, 90), 0o600))
		r.fail["wait ready"] = fail
		err := runSnapshot(context.Background(), r.h, "demo", false)
		assert.ErrorIs(t, err, fail)
		assert.Contains(t, r.errOut.String(), "WARNING: local")
	}
}

func TestRunAndStop(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	r.lease("local")
	spec := job.Spec{Command: []string{"python", "train.py"}, Dir: "/work", StopTimeout: time.Minute}
	require.NoError(t, runJob(ctx, r.h, "demo", spec))
	require.NoError(t, runJob(ctx, r.h, "demo", job.Spec{}))
	assert.Equal(t, []string{"join", "startJob", "leave", "join", "resumeJob", "leave"}, r.events)
	assert.Equal(t, []job.Spec{spec}, r.jobs)
	assert.Equal(t, 2, strings.Count(r.out.String(), "Follow it with: ssh root@satchel-demo tail -f /work/.satchel/job.log\n"))

	r = newRig(t)
	r.lease("local")
	r.status.Job.State = "running"
	require.NoError(t, runStop(ctx, r.h, "demo"))
	assert.Contains(t, r.out.String(), "Stopped the job")
	r.status.Job.State = "exited"
	require.NoError(t, runStop(ctx, r.h, "demo"))
	assert.Contains(t, r.out.String(), "No job was running")

	r.fail["stopJob"] = job.ErrStopTimeout
	err := runStop(ctx, r.h, "demo")
	assert.ErrorIs(t, err, job.ErrStopTimeout)
	assert.ErrorContains(t, err, "nothing was killed")

	for _, run := range []func() error{
		func() error { return runJob(ctx, r.h, "Bad Name", spec) },
		func() error { return runStop(ctx, r.h, "Bad Name") },
		func() error { return runSnapshot(ctx, r.h, "Bad Name", false) },
	} {
		r.events = nil
		assert.ErrorContains(t, run(), "invalid session name")
		assert.Empty(t, r.events)
	}
}

func TestRunCommandLine(t *testing.T) {
	for _, c := range []struct {
		args []string
		ok   bool
		want []string
	}{
		{[]string{"demo"}, true, nil},
		{[]string{"demo", "--", "sleep", "--dir", "600"}, true, []string{"sleep", "--dir", "600"}},
		{[]string{"demo", "sleep", "600"}, false, nil},
		{[]string{"demo", "sleep", "--", "600"}, false, nil},
		{[]string{"--", "sleep"}, false, nil},
		{[]string{"demo", "--dir", "/x"}, false, nil},
		{[]string{}, false, nil},
	} {
		cmd := newRunCmd()
		require.NoError(t, cmd.ParseFlags(c.args))
		spec, err := jobSpec(cmd, cmd.Flags().Args())
		if !c.ok {
			assert.Error(t, err, c.args)
			continue
		}
		require.NoError(t, err, c.args)
		assert.True(t, slices.Equal(c.want, spec.Command), c.args)
		if c.want != nil {
			assert.Equal(t, "/work", spec.Dir)
			assert.Equal(t, 10*time.Minute, spec.StopTimeout)
		}
	}
}

func TestCommandsAreRegistered(t *testing.T) {
	var names []string
	for _, c := range NewRootCmd().Commands() {
		names = append(names, c.Name())
	}
	assert.Subset(t, names, []string{"new", "run", "stop", "snapshot", "up", "move", "destroy"})
}

// Run fails while a container that this run did not make has the name.
func TestNewRemovesOnlyItsOwnContainer(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		r := newRig(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r.h.containers = somebodyElses{r, func() {
			if cancelled {
				cancel()
			}
		}}
		assert.ErrorContains(t, runNew(ctx, r.h, "demo", ""), "daemon hiccup")
		assert.NotContains(t, r.events, "remove")
		assert.Equal(t, "running", r.state.Status)
		assert.Len(t, r.forgot, 1, "the other one's node is not touched")
	}
}

type somebodyElses struct {
	*rig
	then func()
}

func (c somebodyElses) Run(context.Context, runtime.ContainerSpec) error {
	c.rig.state = runtime.State{Status: "running", Image: "img", RunID: "theirs"}
	c.then()
	return errors.New("daemon hiccup")
}

func TestEveryRunIsLabelledAnew(t *testing.T) {
	a, b := newRig(t), newRig(t)
	require.NoError(t, a.newSession())
	require.NoError(t, b.newSession())
	assert.NotEmpty(t, a.specs[0].RunID)
	assert.NotEqual(t, a.specs[0].RunID, b.specs[0].RunID)
}

func TestNewSaysHowToRemoveByHand(t *testing.T) {
	r := newRig(t)
	r.fail["configure"], r.fail["remove"] = errors.New("boom"), errors.New("stuck")
	assert.ErrorContains(t, r.newSession(), r.h.docker()+" rm -f satchel-demo")
}

func TestImagesAreChecked(t *testing.T) {
	r := newRig(t)
	for _, image := range []string{"--privileged", "a b", "\x1b[2J"} {
		err := runNew(context.Background(), r.h, "demo", image)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "\x1b")
	}
	assert.Empty(t, r.events)

	r.lease("local")
	r.save("evil.example.com/img")
	err := r.up(false)
	assert.ErrorContains(t, err, "evil.example.com/img")
	assert.ErrorContains(t, err, r.h.config.BaseImage)
	assert.ErrorContains(t, err, "--image")
	assert.Error(t, runUp(context.Background(), r.h, "demo", false, "other", ""))
	assert.Empty(t, r.events)

	r = newRig(t)
	r.lease("local")
	r.save("--privileged")
	assert.Error(t, r.up(false))
	assert.Empty(t, r.events)
}

func TestUpWaitsForASocketThatIsNotThereYet(t *testing.T) {
	r := stopped(t)
	r.h.retryFor = time.Millisecond
	r.rekeys, r.rekeyErr = 20, runtime.ErrNoSocket
	require.NoError(t, r.up(false))
	assert.Len(t, r.keys, 21)
	assert.Equal(t, 1, strings.Count(strings.Join(r.events, ","), "mint"), "an undelivered key is still good")
}

// The time an agent may refuse keys does not include the time it did not listen.
func TestUpRetriesARefusalAfterALongScan(t *testing.T) {
	r := stopped(t)
	r.h.retryEvery, r.h.retryFor = 20*time.Millisecond, 200*time.Millisecond
	r.rekeyErrs = slices.Repeat([]error{runtime.ErrNoSocket}, 15) // longer than retryFor
	r.rekeyErrs = append(r.rekeyErrs, errors.New("join failed"))
	require.NoError(t, r.up(false))
	assert.Len(t, r.keys, 17)
}

// diesAtOnce is a rig whose container exits as soon as it is started.
type diesAtOnce struct{ *rig }

func (d diesAtOnce) Start(context.Context, string) error { return d.event("start") }

func TestUpStopsWaitingWhenTheContainerHasExited(t *testing.T) {
	r := stopped(t)
	r.rekeys, r.rekeyErr = 1000000, runtime.ErrNoSocket
	r.h.scanFor = time.Hour
	r.h.containers = diesAtOnce{r}
	err := r.up(false)
	assert.ErrorContains(t, err, "exited")
	assert.ErrorContains(t, err, "base scan failed")
	assert.Len(t, r.keys, 1)
}

// dies is an agent whose container exits instead of answering.
type dies struct{ *rig }

func (d dies) WaitState(ctx context.Context, _ string, _ time.Duration) (agent.Status, error) {
	<-ctx.Done()
	return agent.Status{}, ctx.Err()
}

func TestAnExitedContainerIsNotWaitedFor(t *testing.T) {
	r := newRig(t)
	join := r.h.join
	r.h.join = func(ctx context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		_, leave, err := join(ctx)
		return func(string, proof.Known) sessionAgent { return dies{r} }, leave, err
	}
	r.h.containers = exits{r}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := runNew(ctx, r.h, "demo", "")
	require.NoError(t, ctx.Err())
	assert.ErrorContains(t, err, "exited")
	assert.ErrorContains(t, err, "base scan failed")
	assert.NotContains(t, err.Error(), "tskey-auth-OTHER")
	assert.NotContains(t, err.Error(), "\x1b")
	r.noSecrets(err)
	assert.Contains(t, r.events, "remove")
}

type exits struct{ *rig }

func (e exits) Run(ctx context.Context, s runtime.ContainerSpec) error {
	err := e.rig.Run(ctx, s)
	e.rig.state.Status = "exited"
	return err
}

func TestLongStepsAreAnnounced(t *testing.T) {
	r := newRig(t)
	require.NoError(t, r.newSession())
	for _, says := range []string{"Checking the image", "downloaded", "Starting the container", "Waiting for the agent"} {
		assert.Contains(t, r.out.String(), says)
	}
	r = newRig(t)
	r.lease("local")
	r.save(r.h.config.BaseImage)
	require.NoError(t, r.up(false))
	assert.Contains(t, r.out.String(), "Restoring")
}

func TestSnapshotWarnsIfAJobRanBeforeIt(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	r.now.Job.State, r.status.Job.State = "running", "exited"
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
	assert.Contains(t, r.errOut.String(), "incomplete")
}

func TestCommandsFailSoonWhenNobodyAnswers(t *testing.T) {
	ctx := context.Background()
	commands := map[string]func(*rig) error{
		"run":      func(r *rig) error { return runJob(ctx, r.h, "demo", job.Spec{}) },
		"stop":     func(r *rig) error { return runStop(ctx, r.h, "demo") },
		"snapshot": func(r *rig) error { return runSnapshot(ctx, r.h, "demo", false) },
	}
	for what, run := range commands {
		r := newRig(t)
		assert.ErrorContains(t, run(r), "no lease", what)
		assert.Empty(t, r.events, what)

		for holder, says := range map[string]string{"local": "satchel up demo", "vast:7": "vast:7"} {
			r = newRig(t)
			r.lease(holder)
			r.fail["status"] = errors.New("context deadline exceeded")
			err := run(r)
			assert.ErrorContains(t, err, `session "demo" doesn't answer`, what)
			assert.ErrorContains(t, err, holder, what)
			assert.ErrorContains(t, err, says, what)
			assert.Equal(t, []string{"join", "leave"}, r.events, what)
		}
	}
}

func TestAFailedLogReadShowsNothingRaw(t *testing.T) {
	r := stopped(t)
	r.rekeys, r.rekeyErr = 1000000, runtime.ErrNoSocket
	r.h.containers = diesAtOnce{r}
	// docker puts what the container wrote into the error.
	r.fail["logs"] = errors.New("exit status 1: tskey-auth-X " + s3Secret + " \x1b[31m why")
	err := r.up(false)
	assert.ErrorContains(t, err, "could not be read")
	assert.ErrorContains(t, err, "why")
	assert.NotContains(t, err.Error(), "tskey-auth-X")
	assert.NotContains(t, err.Error(), "\x1b")
	r.noSecrets(err)
}

// appears is a rig where somebody else's container turns up during the check of
// the image.
type appears struct{ *rig }

func (a appears) CheckMounts(context.Context, string, string) error {
	a.rig.state = runtime.State{Status: "running", Image: "img", RunID: "theirs"}
	return nil
}

func TestNothingIsForgottenIfAContainerAppears(t *testing.T) {
	for _, fresh := range []func(*rig) error{
		(*rig).newSession,
		func(r *rig) error {
			r.lease("local")
			r.save(r.h.config.BaseImage)
			return r.up(false)
		},
	} {
		r := newRig(t)
		r.h.containers = appears{r}
		assert.ErrorContains(t, fresh(r), "demo")
		assert.Empty(t, r.forgot)
		assert.NotContains(t, r.events, "run")
		assert.NotContains(t, r.events, "remove")
	}
}

// `new` looks again after the image check, so here it turns up later still.
func TestNewForgetsNothingIfAContainerAppearsWhileJoining(t *testing.T) {
	r := newRig(t)
	join := r.h.join
	r.h.join = func(ctx context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		r.state = runtime.State{Status: "running", Image: "img", RunID: "theirs"}
		return join(ctx)
	}
	assert.ErrorContains(t, r.newSession(), "satchel-demo")
	assert.Empty(t, r.forgot)
	assert.NotContains(t, r.events, "run")
}

// Another `up` started the stopped container while this one joined the tailnet.
func TestNothingIsForgottenIfTheStoppedContainerWasStarted(t *testing.T) {
	r := stopped(t)
	join := r.h.join
	r.h.join = func(ctx context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		r.state.Status = "running"
		return join(ctx)
	}
	assert.ErrorContains(t, r.up(false), "running")
	assert.Empty(t, r.forgot)
	assert.NotContains(t, r.events, "start")
}

func TestAContainerWithoutALeaseIsNotCalledNoSession(t *testing.T) {
	r := newRig(t)
	r.state = runtime.State{Status: "running", Image: "img"}
	for _, err := range []error{
		runJob(context.Background(), r.h, "demo", job.Spec{}),
		runStop(context.Background(), r.h, "demo"),
		runSnapshot(context.Background(), r.h, "demo", false),
	} {
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "there is no session")
		assert.ErrorContains(t, err, r.h.docker()+" stop satchel-demo")
		assert.ErrorContains(t, err, "satchel up demo --take-over")
	}
	assert.Empty(t, r.events)
}
