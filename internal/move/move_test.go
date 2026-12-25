package move

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/backend"
	"satchel/internal/compat"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/job"
	"satchel/internal/provider/vast"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/store"
)

const (
	home     = "satchel-demo"
	arriving = "satchel-demo-incoming"

	mintedKey   = "tskey-auth-MINTED"
	binLink     = "https://bucket.example.com/bin/satchel?X-Amz-Signature=SIGNED"
	s3Secret    = "s3-SECRET"
	secretBytes = "credential-BYTES"
	image       = "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime"
)

// world is everything a move touches. What changes something is recorded, in
// order, under the name of who did it.
type world struct {
	t   *testing.T
	m   *Mover
	log bytes.Buffer

	mu     sync.Mutex
	events []string
	// on replaces what an event returns.
	on map[string]func(ctx context.Context) error

	holder     string
	running    bool // whether the job runs
	room       int64
	offers     []vast.Offer
	instances  []vast.Instance
	status     string // of the rented instance
	containers map[string]runtime.State
	facts      map[string]compat.Facts
	settings   map[string]agent.Settings
	requests   []vast.CreateRequest
	offerIDs   []int64
	pushed     map[string][]agent.SecretFile
	mute       bool // the agent here no longer answers
}

func newWorld(t *testing.T) *world {
	t.Helper()
	w := &world{
		t: t, on: map[string]func(context.Context) error{}, holder: "local", running: true, room: 5e9,
		offers:     []vast.Offer{offer(1, 890), offer(2, 890)},
		containers: map[string]runtime.State{home: {Status: "running", Image: image}},
		facts: map[string]compat.Facts{
			home:     {TorchArchs: []string{"sm_61", "sm_86"}, ImageCUDA: 12.4, CPUFlags: []string{"avx"}},
			arriving: {CPUFlags: []string{"avx"}},
		},
		settings: map[string]agent.Settings{}, pushed: map[string][]agent.SecretFile{},
	}
	c := config.Default()
	c.Replicas = []config.ReplicaConfig{
		{Name: "local", Kind: "local", Path: "/replica"},
		{Name: "r2", Kind: "s3", Bucket: "b", AccessKey: "access-KEY", SecretKey: s3Secret},
	}
	w.m = &Mover{
		Runtime: docker{w}, Provider: provider{w}, Mesh: tailnet{w}, Leases: leases{w}, Data: data{w}, Home: host{w},
		Agents: func(hostname string) AgentAPI { return &peer{w: w, name: hostname} },
		Cfg:    c,
		BinURL: func(context.Context) (string, error) { return binLink, w.event(context.Background(), "binURL") },
		HomeCPU: func() (compat.Facts, error) {
			return compat.Facts{CPUFlags: []string{"avx"}}, nil
		},
		Log:        &w.log,
		SecretsDir: t.TempDir(),
		Sleep: func(ctx context.Context, _ time.Duration) error {
			time.Sleep(50 * time.Microsecond)
			return ctx.Err()
		},
	}
	return w
}

func offer(id int64, computeCap int) vast.Offer {
	return vast.Offer{ID: id, GPUName: "RTX 4090", NumGPUs: 1, DPH: float64(id) / 2, CUDAMax: 12.6,
		ComputeCap: computeCap, DownPerGB: 0.01, UpPerGB: 0.02}
}

func (w *world) event(ctx context.Context, name string) error {
	w.mu.Lock()
	w.events = append(w.events, name)
	hook := w.on[name]
	w.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return nil
}

func (w *world) fail(name string, err error) {
	w.on[name] = func(context.Context) error { return err }
}

func (w *world) count(name string) (n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.events {
		if e == name {
			n++
		}
	}
	return n
}

func (w *world) has(names ...string) {
	w.t.Helper()
	for _, name := range names {
		assert.NotZero(w.t, w.count(name), "%s did not happen: %v", name, w.events)
	}
}

func (w *world) hasNot(names ...string) {
	w.t.Helper()
	for _, name := range names {
		assert.Zero(w.t, w.count(name), "%s happened: %v", name, w.events)
	}
}

// inOrder checks that the events happened in this order, others between them or not.
func (w *world) inOrder(names ...string) {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	rest := w.events
	for _, name := range names {
		i := slices.Index(rest, name)
		require.GreaterOrEqual(w.t, i, 0, "%s is missing or out of order in %v", name, w.events)
		rest = rest[i+1:]
	}
}

// noSecrets checks what a failed or successful move shows and keeps.
func (w *world) noSecrets(err error) {
	w.t.Helper()
	text := w.log.String()
	if err != nil {
		text += err.Error()
	}
	for _, secret := range []string{mintedKey, "SIGNED", s3Secret, "access-KEY", secretBytes} {
		assert.NotContains(w.t, text, secret)
	}
}

func (w *world) toVast() error {
	err := w.m.ToVast(context.Background(), "demo", vast.Query{})
	w.noSecrets(err)
	return err
}

// rented makes the world one whose session is on instance 7.
func (w *world) rented() *world {
	w.holder = "vast:7"
	w.containers = map[string]runtime.State{}
	w.instances = []vast.Instance{{ID: 7, Label: "satchel-demo-0badcafe", DPH: 0.5}}
	require.NoError(w.t, writeSecrets(w.m.secretsPath("demo"),
		secretFiles{{Path: "/root/.claude/.credentials.json", Mode: 0o600, Data: []byte(secretBytes)}}))
	return w
}

func (w *world) toLocal() error {
	err := w.m.ToLocal(context.Background(), "demo")
	w.noSecrets(err)
	return err
}

type docker struct{ w *world }

func (d docker) Run(ctx context.Context, s runtime.ContainerSpec) error {
	return d.w.event(ctx, "run "+s.Name)
}
func (d docker) Start(ctx context.Context, name string) error {
	return d.w.event(ctx, "start "+name)
}
func (d docker) State(_ context.Context, name string) (runtime.State, error) {
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	return d.w.containers[name], nil
}
func (d docker) set(name, status string) {
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	state := d.w.containers[name]
	state.Status = status
	d.w.containers[name] = state
}
func (d docker) Pause(ctx context.Context, name string) error {
	err := d.w.event(ctx, "pause "+name)
	if err == nil {
		d.set(name, "paused")
	}
	return err
}
func (d docker) Unpause(ctx context.Context, name string) error {
	d.set(name, "running")
	return d.w.event(ctx, "unpause "+name)
}
func (d docker) Remove(ctx context.Context, name string) error {
	return d.w.event(ctx, "remove "+name)
}
func (d docker) ReadFile(ctx context.Context, name, _ string) ([]byte, bool, error) {
	return []byte(secretBytes), true, d.w.event(ctx, "readFile "+name)
}
func (d docker) Rekey(ctx context.Context, name, _ string) error {
	return d.w.event(ctx, "rekey "+name)
}
func (d docker) Logs(context.Context, string) (string, error) { return "", nil }

type provider struct{ w *world }

func (p provider) Search(ctx context.Context, _ vast.Query) ([]vast.Offer, error) {
	return slices.Clone(p.w.offers), p.w.event(ctx, "search")
}
func (p provider) Create(ctx context.Context, offerID int64, r vast.CreateRequest) (int64, error) {
	p.w.requests, p.w.offerIDs = append(p.w.requests, r), append(p.w.offerIDs, offerID)
	if err := p.w.event(ctx, fmt.Sprintf("create %d", offerID)); err != nil {
		return 0, err
	}
	return 7, p.w.event(ctx, "create")
}
func (p provider) Get(context.Context, int64) (vast.Instance, error) {
	return vast.Instance{ID: 7, Status: p.w.status}, nil
}
func (p provider) List(ctx context.Context) ([]vast.Instance, error) {
	err := p.w.event(ctx, "list")
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	return slices.Clone(p.w.instances), err
}
func (p provider) Destroy(ctx context.Context, id int64) error {
	return p.w.event(ctx, fmt.Sprintf("destroy %d", id))
}

type tailnet struct{ w *world }

func (n tailnet) MintKey(ctx context.Context, _ []string, _ time.Duration) (string, error) {
	return mintedKey, n.w.event(ctx, "mint")
}
func (n tailnet) DeleteDeviceByHostname(ctx context.Context, hostname string) error {
	return n.w.event(ctx, "delete "+hostname)
}

type leases struct{ w *world }

func (l leases) Get(_ context.Context, name string) (session.Lease, error) {
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	return session.Lease{Session: name, Holder: l.w.holder}, nil
}
func (l leases) Set(ctx context.Context, lease session.Lease, expect string) error {
	if err := l.w.event(ctx, "lease "+lease.Holder); err != nil {
		return err
	}
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	if expect != l.w.holder {
		return session.ErrLeased
	}
	l.w.holder = lease.Holder
	return nil
}

type data struct{ w *world }

func (data) Keys(name string) (crypt.Domain, error) {
	return crypt.SessionDomain(crypt.Key{1}, name), session.ValidName(name)
}
func (d data) Room(ctx context.Context) (int64, error) { return d.w.room, d.w.event(ctx, "room") }
func (d data) Latest(context.Context, string) (Saved, error) {
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	return Saved{Image: image, Size: 3e9}, nil
}
func (d data) WarnStorage(context.Context) {}

// host does what the commands' helpers do, in the order they do it.
type host struct{ w *world }

func (h host) Replicas() ([]config.ReplicaConfig, []runtime.Mount, error) {
	all := slices.Clone(h.w.m.Cfg.Replicas)
	all[0].Path = "/opt/satchel/replica-0"
	return all, []runtime.Mount{{Source: "/replica", Target: "/opt/satchel/replica-0"}}, nil
}
func (h host) CheckImage(ctx context.Context, _ string) error { return h.w.event(ctx, "checkImage") }
func (h host) Create(ctx context.Context, name, hostname, _ string, _ []runtime.Mount, setUp func() error) error {
	if err := h.w.event(ctx, "create container satchel-"+name+" as "+hostname); err != nil {
		return err
	}
	err := setUp()
	if err != nil {
		// As the real one, which goes on after a Ctrl-C.
		return errors.Join(err, h.w.event(context.WithoutCancel(ctx), "remove satchel-"+name))
	}
	return nil
}
func (h host) Wait(ctx context.Context, _ string, a AgentAPI, want string, timeout time.Duration) (agent.Status, error) {
	return a.WaitState(ctx, want, timeout)
}

type peer struct {
	w    *world
	name string
}

func (p *peer) event(ctx context.Context, what string) error {
	return p.w.event(ctx, p.name+" "+what)
}
func (p *peer) Status(context.Context) (agent.Status, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if p.w.mute {
		return agent.Status{}, errors.New("no answer")
	}
	st := agent.Status{State: "ready"}
	if p.w.running {
		st.Job.State = "running"
	}
	return st, nil
}
func (p *peer) Facts(ctx context.Context) (compat.Facts, error) {
	return p.w.facts[p.name], p.event(ctx, "facts")
}
func (p *peer) Configure(ctx context.Context, s agent.Settings) error {
	p.w.settings[p.name] = s
	return p.event(ctx, "configure")
}
func (p *peer) Restore(ctx context.Context) error  { return p.event(ctx, "restore") }
func (p *peer) Snapshot(ctx context.Context) error { return p.event(ctx, "snapshot") }
func (p *peer) WaitState(ctx context.Context, want string, _ time.Duration) (agent.Status, error) {
	return agent.Status{State: want}, p.event(ctx, "wait "+want)
}
func (p *peer) StopJob(ctx context.Context) (bool, error) {
	if err := p.event(ctx, "stop"); err != nil {
		return false, err
	}
	return p.w.running, nil
}
func (p *peer) ResumeJob(ctx context.Context) error { return p.event(ctx, "resume") }
func (p *peer) PushSecrets(ctx context.Context, f []agent.SecretFile) error {
	p.w.pushed[p.name] = f
	return p.event(ctx, "secrets")
}
func (p *peer) Promote(ctx context.Context, hostname string) error {
	return p.event(ctx, "promote "+hostname)
}

func TestToVastHappyPathOrder(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{
		home + " facts", "search", "room",
		home + " stop", home + " snapshot", home + " wait ready",
		"readFile " + home, "pause " + home,
		"delete " + arriving, "mint", "binURL", "create 1", "create",
		arriving + " wait idle", arriving + " configure", arriving + " restore", arriving + " wait ready", arriving + " secrets",
		"lease vast:7",
		arriving + " facts", "delete " + home, "remove " + home, arriving + " promote " + home, arriving + " resume",
	}, w.events)
	assert.Equal(t, "vast:7", w.holder)

	r := w.requests[0]
	assert.Equal(t, image, r.Image)
	assert.Equal(t, 100, r.DiskGB)
	assert.Equal(t, vast.Onstart(), r.Onstart)
	assert.Regexp(t, `^satchel-demo-[0-9a-f]{8}$`, r.Label)
	assert.Equal(t, map[string]string{"SATCHEL_BIN_URL": binLink, "TS_AUTHKEY": mintedKey,
		"SATCHEL_SESSION": "demo", "SATCHEL_HOSTNAME": arriving}, r.Env)
	assert.False(t, w.settings[arriving].NewSession)
	assert.Equal(t, image, w.settings[arriving].BaseImage)

	out := w.log.String()
	for _, line := range []string{
		"Changes made on this machine after this point will not move. Only the job started with 'satchel run' restarts after the move.",
		"$0.500/hr including 100 GB of disk", "$0.010/GB (about $0.03 for this snapshot)", "3.0 GB",
		"ssh root@" + home,
	} {
		assert.Contains(t, out, line)
	}
}

func TestToVastJobWontStop(t *testing.T) {
	w := newWorld(t)
	w.fail(home+" stop", job.ErrStopTimeout)
	err := w.toVast()
	require.ErrorIs(t, err, job.ErrStopTimeout)
	assert.ErrorContains(t, err, "asked to stop but didn't exit in time")
	w.hasNot(home+" snapshot", "pause "+home, "create", "mint", home+" resume")
	assert.Equal(t, "local", w.holder)
}

// A stop that fails otherwise may have stopped the job all the same.
func TestAStopThatFailsOtherwiseResumesTheJob(t *testing.T) {
	for _, running := range []bool{true, false} {
		w := newWorld(t)
		w.running = running
		w.fail(home+" stop", context.Canceled)
		require.Error(t, w.toVast())
		assert.Equal(t, running, w.count(home+" resume") == 1)
		w.hasNot("pause "+home, "create")
	}
}

// rolledBack checks what any failure after the pause must leave.
func (w *world) rolledBack() {
	w.t.Helper()
	w.has("destroy 7", "delete "+arriving, "unpause "+home)
	w.inOrder("unpause "+home, home+" resume")
	w.hasNot("remove "+home, "lease vast:7")
	assert.Equal(w.t, "local", w.holder)
}

func TestToVastRestoreFailsRollsBack(t *testing.T) {
	w := newWorld(t)
	broken := errors.New("disk full on the host")
	w.fail(arriving+" wait ready", broken)
	err := w.toVast()
	require.ErrorIs(t, err, broken)
	assert.ErrorContains(t, err, "restore on the rented machine")
	w.rolledBack()
}

func TestEveryFailureAfterThePauseRollsBack(t *testing.T) {
	for _, step := range []string{arriving + " configure", arriving + " restore", arriving + " secrets"} {
		w := newWorld(t)
		w.fail(step, errors.New("no"))
		require.Error(t, w.toVast())
		w.rolledBack()
	}
}

func TestSafeRequestsAreTriedAgain(t *testing.T) {
	w := newWorld(t)
	for _, step := range []string{home + " facts", arriving + " configure", arriving + " secrets"} {
		failed := false
		w.on[step] = func(context.Context) error {
			if failed {
				return nil
			}
			failed = true
			return errors.New("connection lost")
		}
	}
	require.NoError(t, w.toVast())
}

func TestToVastInstanceNeverBoots(t *testing.T) {
	t.Run("the wait times out", func(t *testing.T) {
		w := newWorld(t)
		w.fail(arriving+" wait idle", context.DeadlineExceeded)
		require.ErrorIs(t, w.toVast(), context.DeadlineExceeded)
		w.rolledBack()
	})
	t.Run("the instance has exited", func(t *testing.T) {
		w := newWorld(t)
		w.status = "exited"
		w.on[arriving+" wait idle"] = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("still waiting")
			}
		}
		assert.ErrorContains(t, w.toVast(), "instance 7 is exited")
		w.rolledBack()
	})
}

func TestToVastNoOffers(t *testing.T) {
	w := newWorld(t)
	w.offers = nil
	err := w.toVast()
	assert.ErrorContains(t, err, "CUDA 12.4")
	assert.ErrorContains(t, err, "610 to 899")
	w.hasNot(home+" stop", "pause "+home, "create", "unpause "+home)
}

func TestToVastNeedsRoomForReturn(t *testing.T) {
	w := newWorld(t)
	w.room = 5e8
	assert.ErrorContains(t, w.toVast(), "0.5 GB")
	w.hasNot(home+" stop", "pause "+home, "create")
}

func TestToVastRefusals(t *testing.T) {
	for name, spoil := range map[string]func(w *world){
		"not leased here": func(w *world) { w.holder = "vast:9" },
		"not running":     func(w *world) { w.containers[home] = runtime.State{Status: "exited", Image: image} },
		"no s3 replica":   func(w *world) { w.m.Cfg.Replicas = w.m.Cfg.Replicas[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			spoil(w)
			require.Error(t, w.toVast())
			w.hasNot(home+" stop", "create")
		})
	}
}

func TestToVastSkipsUnsupportedGPU(t *testing.T) {
	w := newWorld(t)
	w.offers = []vast.Offer{offer(1, 1200), offer(2, 890)}
	require.NoError(t, w.toVast())
	assert.Equal(t, []int64{2}, w.offerIDs)
}

func TestToVastOfferGone(t *testing.T) {
	w := newWorld(t)
	w.fail("create 1", vast.ErrOfferGone)
	require.NoError(t, w.toVast())
	assert.Equal(t, []int64{1, 2}, w.offerIDs)
	assert.Equal(t, w.requests[0].Label, w.requests[1].Label)
}

func TestToVastGivesUpAfterFiveGoneOffers(t *testing.T) {
	w := newWorld(t)
	w.offers = nil
	for id := int64(1); id <= 7; id++ {
		w.offers = append(w.offers, offer(id, 890))
		w.fail(fmt.Sprintf("create %d", id), vast.ErrOfferGone)
	}
	require.ErrorIs(t, w.toVast(), vast.ErrOfferGone)
	assert.Len(t, w.offerIDs, 5)
	w.has("unpause "+home, home+" resume")
}

func TestJobResumedOnlyIfItWasRunning(t *testing.T) {
	for name, broken := range map[string]error{"success": nil, "rollback": errors.New("no")} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.running = false
			if broken != nil {
				w.fail(arriving+" restore", broken)
			}
			assert.ErrorIs(t, w.toVast(), broken)
			w.hasNot(home+" resume", arriving+" resume")
		})
	}
}

func TestToVastCancelRollsBack(t *testing.T) {
	w := newWorld(t)
	ctx, cancel := context.WithCancel(context.Background())
	w.on[arriving+" wait ready"] = func(context.Context) error {
		cancel()
		return ctx.Err()
	}
	for _, step := range []string{"destroy 7", "unpause " + home, home + " resume"} {
		w.on[step] = func(ctx context.Context) error { return ctx.Err() }
	}
	err := w.m.ToVast(ctx, "demo", vast.Query{})
	require.ErrorIs(t, err, context.Canceled)
	assert.NotContains(t, err.Error(), "not complete")
	w.rolledBack()
}

// A Ctrl-C while the machine is being rented must not leave its ID unknown.
func TestCancelDuringCreateDestroysWhatWasRented(t *testing.T) {
	w := newWorld(t)
	ctx, cancel := context.WithCancel(context.Background())
	w.on["create"] = func(creating context.Context) error {
		cancel()
		return creating.Err()
	}
	require.ErrorIs(t, w.m.ToVast(ctx, "demo", vast.Query{}), context.Canceled)
	w.has("destroy 7", "unpause "+home, home+" resume")
	w.hasNot(arriving + " wait idle")
}

func TestRollbackRetriesDestroy(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	unpaused := make(chan struct{})
	w.on["unpause "+home] = func(context.Context) error {
		close(unpaused)
		return nil
	}
	tries := 0
	w.on["destroy 7"] = func(context.Context) error {
		if tries++; tries < 3 {
			// Returns only once the container here is back, so the test hangs
			// and fails if that waited for this.
			select {
			case <-unpaused:
			case <-time.After(5 * time.Second):
				t.Error("the unpause waits for the destroy")
			}
			return errors.New("network down")
		}
		return nil
	}
	err := w.toVast()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not complete")
	assert.Equal(t, 3, w.count("destroy 7"))
}

func TestAMachineThatCannotBeDestroyedIsNamed(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	var waited time.Duration
	var mu sync.Mutex
	tries := 0
	w.on["destroy 7"] = func(context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		// What was waited for the machine to start does not count.
		if tries++; tries == 1 {
			waited = 0
		}
		return errors.New("network down")
	}
	w.m.Sleep = func(_ context.Context, d time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		waited += d
		return nil
	}
	err := w.toVast()
	assert.ErrorContains(t, err, "instance 7 could not be destroyed and may still be billing")
	mu.Lock()
	defer mu.Unlock()
	assert.GreaterOrEqual(t, waited, 30*time.Minute)
	assert.Less(t, waited, 33*time.Minute)
	w.has(home + " resume")
}

func TestToVastUnclearCreate(t *testing.T) {
	w := newWorld(t)
	w.fail("create 1", fmt.Errorf("%w: %w", vast.ErrCreateUnclear, vast.ErrAuth))
	lists := 0
	w.on["list"] = func(context.Context) error {
		if lists++; lists == 2 {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.instances = []vast.Instance{
				{ID: 3, Label: "satchel-demo-00000000"}, {ID: 7, Label: w.requests[0].Label}, {ID: 4, Label: "mine"},
			}
		}
		return nil
	}
	require.ErrorIs(t, w.toVast(), vast.ErrCreateUnclear)
	assert.Equal(t, 1, w.count("destroy 7"))
	w.hasNot("destroy 3", "destroy 4", "create 2")
	w.has("unpause "+home, home+" resume")
}

func TestAnUnclearCreateThatNeverShowsIsSaid(t *testing.T) {
	w := newWorld(t)
	w.fail("create 1", vast.ErrCreateUnclear)
	require.Error(t, w.toVast())
	assert.Equal(t, 13, w.count("list")) // every 10 s for 2 minutes
	assert.Contains(t, w.log.String(), "No machine labelled "+w.requests[0].Label)
}

func TestRollbackRekeysExpiredNode(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	w.on["unpause "+home] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.mute = true
		return nil
	}
	require.Error(t, w.toVast())
	w.inOrder("unpause "+home, "delete "+home, "mint", "rekey "+home, home+" resume")
}

func TestAContainerThatStaysPausedIsNotReconnected(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" restore", errors.New("no"))
	w.on["unpause "+home] = func(context.Context) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.mute = true
		return errors.New("daemon gone")
	}
	err := w.toVast()
	assert.ErrorContains(t, err, "DOCKER_HOST=unix:///var/run/docker.sock /usr/bin/docker unpause "+home)
	w.hasNot("delete "+home, "rekey "+home)
}

func TestABusyAgentIsWaitedForBeforeTheResume(t *testing.T) {
	w := newWorld(t)
	w.fail(home+" wait ready", errors.New("no"))
	tries := 0
	w.on[home+" resume"] = func(context.Context) error {
		if tries++; tries < 20 {
			return agent.ErrBusy
		}
		return job.ErrRunning
	}
	err := w.toVast()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not complete")
}

func TestToVastPromoteFails(t *testing.T) {
	w := newWorld(t)
	w.fail(arriving+" promote "+home, errors.New("no answer"))
	err := w.toVast()
	require.Error(t, err)
	assert.ErrorContains(t, err, arriving)
	assert.ErrorContains(t, err, "instance 7")
	w.hasNot("destroy 7", "unpause "+home, home+" resume")
	w.has(arriving + " resume")
	assert.Equal(t, "vast:7", w.holder)
}

func TestAFailedLeaseWriteIsUndone(t *testing.T) {
	w := newWorld(t)
	w.on["lease vast:7"] = func(context.Context) error {
		// One replica has it, another could not be written.
		w.mu.Lock()
		defer w.mu.Unlock()
		w.holder = "vast:7"
		return errors.New("replica unreachable")
	}
	require.Error(t, w.toVast())
	w.inOrder("lease vast:7", "lease local")
	w.has("destroy 7", "unpause "+home)
	assert.Equal(t, "local", w.holder)
}

func TestALeaseTakenByAnotherIsLeftAlone(t *testing.T) {
	w := newWorld(t)
	w.fail("lease vast:7", session.ErrLeased)
	require.ErrorIs(t, w.toVast(), session.ErrLeased)
	w.hasNot("lease local")
}

func TestCPUWarning(t *testing.T) {
	w := newWorld(t)
	w.facts[arriving] = compat.Facts{CPUFlags: []string{"avx", "avx2"}}
	require.NoError(t, w.toVast())
	assert.Contains(t, w.log.String(), "This host's CPU has avx2, which your home machine lacks. "+
		"Packages compiled here may crash after you move back.")

	w = newWorld(t).rented()
	w.facts[home] = compat.Facts{CPUFlags: []string{"avx", "avx2"}}
	require.NoError(t, w.toLocal())
	out := w.log.String()
	assert.Less(t, strings.Index(out, "has avx2"), strings.Index(out, "Stopping the job"))
}

// lost is a terminal that goes away after one write.
type lost struct{ writes int }

func (l *lost) Write(p []byte) (int, error) {
	if l.writes++; l.writes > 1 {
		return 0, syscall.EPIPE
	}
	return len(p), nil
}

func TestMoveSurvivesLostTerminal(t *testing.T) {
	w := newWorld(t)
	var file bytes.Buffer
	terminal := &lost{}
	w.m.Log = NewLog(&file, terminal)
	require.NoError(t, w.m.ToVast(context.Background(), "demo", vast.Query{}))
	assert.Greater(t, terminal.writes, 2)
	for _, line := range []string{"Searching", "Stopping the job", "Saving", "Renting", "Waiting for", "Restoring", "now runs on"} {
		assert.Contains(t, file.String(), line)
	}
}

func TestHostGetsOnlyS3Replicas(t *testing.T) {
	names := func(s agent.Settings) (all []string) {
		for _, r := range s.Replicas {
			all = append(all, r.Name)
		}
		return all
	}
	w := newWorld(t)
	require.NoError(t, w.toVast())
	assert.Equal(t, []string{"r2"}, names(w.settings[arriving]))

	w = newWorld(t).rented()
	require.NoError(t, w.toLocal())
	assert.Equal(t, []string{"local", "r2"}, names(w.settings[arriving]))
}

func TestSecretsNeverInCreateRequest(t *testing.T) {
	w := newWorld(t)
	require.NoError(t, w.toVast())
	sent := fmt.Sprintf("%+v", w.requests)
	for _, secret := range []string{secretBytes, s3Secret, "access-KEY"} {
		assert.NotContains(t, sent, secret)
	}
	assert.Equal(t, secretBytes, string(w.pushed[arriving][0].Data))
}

func TestToLocalHappyPath(t *testing.T) {
	w := newWorld(t).rented()
	require.NoError(t, w.toLocal())
	assert.Equal(t, []string{
		"checkImage", home + " facts",
		home + " stop", home + " snapshot", home + " wait ready",
		"create container " + home + " as " + arriving,
		arriving + " wait idle", arriving + " configure", arriving + " restore", arriving + " wait ready", arriving + " secrets",
		"lease local",
		"delete " + home, "destroy 7", arriving + " promote " + home, arriving + " resume",
	}, w.events)
	assert.Equal(t, "local", w.holder)
	assert.Equal(t, secretBytes, string(w.pushed[arriving][0].Data))
	assert.Contains(t, w.log.String(), "Changes made on the rented host after this point will not move.")
	assert.Contains(t, w.log.String(), "ssh root@"+home)
}

func TestToLocalStorageFull(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(home+" wait ready", &store.LimitError{Replica: "r2", Used: 9, Limit: 9, Size: 1})
	err := w.toLocal()
	require.ErrorIs(t, err, store.ErrStorageLimit)
	assert.ErrorContains(t, err, "LimitGB")
	assert.ErrorContains(t, err, "safe on the rented machine")
	assert.Contains(t, w.log.String(), "still billing")
	w.has(home + " resume")
	w.hasNot("destroy 7", "create container "+home+" as "+arriving)
}

func TestToLocalFailureKeepsRemote(t *testing.T) {
	for _, step := range []string{arriving + " wait ready", "lease local", arriving + " secrets"} {
		w := newWorld(t).rented()
		w.fail(step, errors.New("no"))
		require.Error(t, w.toLocal())
		w.has("remove "+home, "delete "+arriving, home+" resume")
		w.hasNot("destroy 7", "delete "+home)
		assert.Equal(t, "vast:7", w.holder)
	}
}

// What would make the move fail here is found before the remote job is stopped.
func TestToLocalRefuses(t *testing.T) {
	for name, spoil := range map[string]func(w *world){
		"leased here":        func(w *world) { w.holder = "local" },
		"a container exists": func(w *world) { w.containers[home] = runtime.State{Status: "exited"} },
		"an unknown image":   func(w *world) { w.m.Cfg.BaseImage = "other:1" },
		"the image fails":    func(w *world) { w.fail("checkImage", errors.New("no such image")) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t).rented()
			spoil(w)
			require.Error(t, w.toLocal())
			w.hasNot(home+" stop", "remove "+home, "destroy 7")
		})
	}
	w := newWorld(t).rented()
	w.m.Cfg.BaseImage, w.m.Image = "other:1", image
	require.NoError(t, w.toLocal(), "an image the user names is trusted")
}

func TestStrayRentals(t *testing.T) {
	w := newWorld(t)
	w.holder = "vast:1"
	w.instances = []vast.Instance{
		{ID: 1, Label: "satchel-demo-11111111", DPH: 1}, {ID: 2, Label: "satchel-demo-22222222", DPH: 0.25},
		{ID: 3, Label: "somebody-elses", DPH: 1},
	}
	held, err := Held(context.Background(), []string{"demo"}, w.m.Leases)
	require.NoError(t, err)
	var warned bytes.Buffer
	WarnStrays(&warned, w.instances, held)
	assert.Equal(t, "WARNING: rented machine 2 (satchel-demo-22222222, $0.250/hr) belongs to no session and is still billing\n",
		warned.String())

	assert.ErrorContains(t, w.m.DestroyStray(context.Background(), 1, held), `session "demo" runs on instance 1`)
	assert.ErrorContains(t, w.m.DestroyStray(context.Background(), 3, held), "not rented by satchel")
	assert.ErrorContains(t, w.m.DestroyStray(context.Background(), 9, held), "no instance 9")
	w.hasNot("destroy 1", "destroy 3", "destroy 9")
	require.NoError(t, w.m.DestroyStray(context.Background(), 2, held))
	w.has("destroy 2")
}

type unreadableLeases struct{ Leases }

func (unreadableLeases) Get(context.Context, string) (session.Lease, error) {
	return session.Lease{}, errors.New("replica unreachable")
}

func TestHeldFailsWhenALeaseCannotBeRead(t *testing.T) {
	_, err := Held(context.Background(), []string{"demo"}, unreadableLeases{})
	assert.Error(t, err)
}

func TestKeptSecretsOutliveAContainerWithoutThem(t *testing.T) {
	w := newWorld(t).rented()
	w.m.Runtime = empty{docker{w}}
	files, err := w.m.keepSecrets(context.Background(), "demo")
	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.Equal(t, secretBytes, string(files[0].Data))
}

type empty struct{ docker }

func (empty) ReadFile(context.Context, string, string) ([]byte, bool, error) { return nil, false, nil }

// linked is a local folder that can hand out links.
type linked struct{ *backend.Local }

func (linked) PresignGet(_ context.Context, name string, ttl time.Duration) (string, error) {
	return fmt.Sprintf("link to %s for %s", name, ttl), nil
}

// What other parts put into their errors is not passed on.
func TestKeysAndLinksAreScrubbedFromErrors(t *testing.T) {
	w := newWorld(t)
	broken := fmt.Errorf("refused: %s %s %s tskey-auth-OTHER", mintedKey, binLink, s3Secret)
	w.fail("create 1", broken)
	err := w.toVast() // checks the usual secrets
	require.ErrorIs(t, err, broken)
	assert.NotContains(t, err.Error()+w.log.String(), "tskey-auth-OTHER")
}

func TestToLocalGoesOnWhileTheDestroyIsRetried(t *testing.T) {
	w := newWorld(t).rented()
	resumed := make(chan struct{})
	w.on[arriving+" resume"] = func(context.Context) error {
		close(resumed)
		return nil
	}
	tries := 0
	w.on["destroy 7"] = func(context.Context) error {
		switch tries++; tries {
		case 1:
			return errors.New("network down")
		case 2:
			select {
			case <-resumed:
			case <-time.After(5 * time.Second):
				t.Error("the job waits for the destroy")
			}
		}
		return nil
	}
	require.NoError(t, w.toLocal())
	assert.Equal(t, 2, w.count("destroy 7"))
}

func TestToLocalPromoteFails(t *testing.T) {
	w := newWorld(t).rented()
	w.fail(arriving+" promote "+home, errors.New("no answer"))
	err := w.toLocal()
	assert.ErrorContains(t, err, "answers as "+arriving)
	w.has("destroy 7", arriving+" resume")
	w.hasNot("remove "+home, home+" resume")
	assert.Equal(t, "local", w.holder)
}
