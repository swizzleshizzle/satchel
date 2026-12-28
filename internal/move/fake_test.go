package move

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/compat"
	"satchel/internal/compute"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/proof"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/starts"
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
	rentedID    = "7"
)

var (
	errNoAnswer  = errors.New("no answer")
	errNotProven = errors.New("not the agent that satchel started")
)

// machine is one copy of the session: a container here or a rented instance,
// with its agent.
type machine struct {
	id       string // "home", "made" by a move home, or "rental"
	node     string // the name it answers to on the tailnet, "" for none
	hostname string // the name it believes it has
	holder   string // what it was told it is
	secret   proof.Secret
	job      bool
	snapshot string // the last it saved or restored
	gone     bool
	paused   bool
	promoted bool
	runs     int // jobs started
}

// world is everything a move touches, with enough of its state to tell where
// the session ends up. What changes something is recorded, in order, under the
// name of who did it.
type world struct {
	leftOut  int64           // what every agent says
	readBack *agent.ReadBack // what a save says it has found
	t        *testing.T
	m        *Mover
	log      bytes.Buffer

	notSaved []string // what the agents say that a snapshot lacks

	mu     sync.Mutex
	events []string
	// on replaces what an event returns; the event then changes nothing if it
	// returns an error.
	on map[string]func(ctx context.Context) error

	now    time.Time
	outage time.Time // until then nothing over the network answers

	// replicas is the lease as each replica has it, the preferred one first.
	replicas [2]string
	lost     [2]bool // replicas that can be neither read nor written

	containers map[string]*machine // here, by container name
	instances  map[string]*machine // rented
	labels     map[string]string
	devices    map[string]*machine // tailnet devices by name
	latest     string              // ID of the newest snapshot
	saves      int
	confirmed  snapshot.Ref

	ran        bool // whether the job ran before the move
	room       int64
	disks      []store.Disk // of the replicas here
	size       int64        // of the newest snapshot
	offers     []compute.Offer
	status     string // of the rented instance
	images     map[string]string
	facts      map[string]compat.Facts
	settings   map[string]agent.Settings
	requests   []compute.Machine
	offerIDs   []string
	pushed     map[string][]agent.SecretFile
	noSecret   bool // the container here has no secret file
	onHost     []agent.SecretFile
	secret     []byte // what the file here holds, if not secretBytes
	destroyed  bool
	gets       int    // how often an instance was asked about
	restoredAs string // the ID the restoring agent reports, if not the newest
}

func digestOf(id string) string { return "digest of " + id }

func newWorld(t *testing.T) *world {
	t.Helper()
	w := &world{
		t: t, on: map[string]func(context.Context) error{}, now: time.Unix(1_000_000, 0),
		replicas: [2]string{"local", "local"}, ran: true, room: 5e9, size: 3e9, latest: "s0",
		offers:     []compute.Offer{offer(1, 890), offer(2, 890)},
		containers: map[string]*machine{}, instances: map[string]*machine{}, labels: map[string]string{},
		devices: map[string]*machine{},
		facts: map[string]compat.Facts{
			home:     {TorchArchs: []string{"sm_61", "sm_86"}, ImageCUDA: 12.4, CPUFlags: []string{"avx"}},
			arriving: {CPUFlags: []string{"avx"}},
		},
		settings: map[string]agent.Settings{}, pushed: map[string][]agent.SecretFile{},
	}
	here := &machine{id: "home", node: home, hostname: home, holder: "local", job: true, snapshot: "s0", secret: proof.New()}
	w.containers[home], w.devices[home] = here, here
	c := config.Default()
	c.Replicas = []config.ReplicaConfig{
		{Name: "local", Kind: "local", Path: "/replica"},
		{Name: "r2", Kind: "s3", Bucket: "b", AccessKey: "access-KEY", SecretKey: s3Secret, LimitGB: 9},
	}
	w.m = &Mover{
		Runtime: docker{w}, Provider: provider{w}, Mesh: tailnet{w}, Leases: leases{w}, Data: data{w}, Home: host{w},
		Agents: func(hostname, holder string) AgentAPI { return &peer{w: w, name: hostname, holder: holder} },
		Starts: starts.New(t.TempDir()),
		Cfg:    c,
		Program: func(context.Context) (Program, error) {
			return Program{URL: binLink, Sum: "cafe"}, w.event(context.Background(), "binURL")
		},
		HomeCPU: func() (compat.Facts, error) {
			return compat.Facts{CPUFlags: []string{"avx"}}, nil
		},
		Log:        &w.log,
		SecretsDir: t.TempDir(),
		UndoneDir:  t.TempDir(),
		Sleep: func(ctx context.Context, d time.Duration) error {
			w.mu.Lock()
			w.now = w.now.Add(d)
			w.mu.Unlock()
			time.Sleep(20 * time.Microsecond)
			return ctx.Err()
		},
		Now: w.clock,
	}
	w.started(starts.Start{ID: "run-home", Holder: "local", Secret: here.secret})
	return w
}

// started notes a start of the session's agent, as home does.
func (w *world) started(st starts.Start) {
	w.t.Helper()
	require.NoError(w.t, w.m.Starts.Add("demo", st))
}

// known returns what home knows, by holder.
func (w *world) known() map[string]starts.Start {
	w.t.Helper()
	all, err := w.m.Starts.Of("demo")
	require.NoError(w.t, err)
	known := map[string]starts.Start{}
	for _, st := range all {
		known[st.Holder] = st
	}
	return known
}

func offer(id int, computeCap int) compute.Offer {
	return compute.Offer{ID: strconv.Itoa(id), GPUName: "RTX 4090", NumGPUs: 1, DPH: float64(id) / 2, CUDAMax: 12.6,
		ComputeCap: computeCap, DownPerGB: 0.01, UpPerGB: 0.02}
}

// rented makes the world one whose session is on instance 7, moved there by an
// earlier move.
func (w *world) rented() *world {
	w.replicas = [2]string{"vast:7", "vast:7"}
	there := &machine{id: "rental", node: home, hostname: home, holder: "vast:7", job: w.ran, snapshot: "s0",
		secret: proof.New()}
	require.NoError(w.t, w.m.Starts.Remove("demo", "run-home"))
	w.started(starts.Start{ID: "satchel-demo-0badcafe", Holder: "vast:7", Secret: there.secret})
	w.containers, w.devices = map[string]*machine{}, map[string]*machine{home: there}
	w.instances[rentedID], w.labels[rentedID] = there, "satchel-demo-0badcafe"
	w.onHost = []agent.SecretFile{{Path: "/root/.claude/.credentials.json", Mode: 0o600, Data: []byte(secretBytes),
		UID: agent.NoOwner, GID: agent.NoOwner}}
	require.NoError(w.t, writeSecrets(w.m.secretsPath("demo"),
		secretFiles{{Path: "/root/.claude/.credentials.json", Mode: 0o600, Data: []byte(secretBytes)}}))
	return w
}

// idle leaves no job running before the move.
func (w *world) idle() *world {
	w.ran = false
	for _, x := range w.machines() {
		x.job = false
	}
	return w
}

// unpromoted leaves the live copy as a failed promote does.
func (w *world) unpromoted() *world {
	for _, x := range w.machines() {
		delete(w.devices, x.node)
		x.node, x.hostname = arriving, arriving
		w.devices[arriving] = x
	}
	return w
}

func (w *world) machines() (all []*machine) {
	for _, x := range w.containers {
		all = append(all, x)
	}
	for _, x := range w.instances {
		all = append(all, x)
	}
	return all
}

func (w *world) clock() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.now
}

// cutOff takes the network away for d.
func (w *world) cutOff(d time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.outage = w.now.Add(d)
}

// offline reports the outage; it is called with mu held.
func (w *world) offline() bool { return w.now.Before(w.outage) }

func (w *world) reach() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.offline() {
		return errNoAnswer
	}
	return nil
}

func (w *world) holder() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.read()
}

// read is what a Get returns; it is called with mu held.
func (w *world) read() string {
	if w.lost[0] {
		return w.replicas[1]
	}
	return w.replicas[0]
}

func (w *world) setHolder(h string) { w.replicas = [2]string{h, h} }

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

// oneCopy checks that the session ended up in one piece: one copy that can be
// reached, the one the lease names, running its job if it ran before, and no
// other that runs or that bills without a word.
func (w *world) oneCopy(err error, want string) {
	w.t.Helper()
	// The log names every instance, so only the error tells of one left over.
	text := ""
	if err != nil {
		text = err.Error()
	}
	holder := w.holder()
	assert.Equal(w.t, want, holder, "the lease")
	w.mu.Lock()
	defer w.mu.Unlock()
	var live []*machine
	for _, x := range w.machines() {
		if !x.gone && !x.paused && x.holder == holder {
			live = append(live, x)
			continue
		}
		assert.False(w.t, x.job && !x.paused && !x.gone, "the job also runs on %s", x.id)
	}
	if assert.Len(w.t, live, 1, "copies that the lease names") {
		assert.Equal(w.t, w.ran, live[0].job, "whether the job runs on %s", live[0].id)
		assert.Contains(w.t, []string{home, arriving}, live[0].node, "%s cannot be reached", live[0].id)
	}
	for id, x := range w.instances {
		if holder == "local" && !x.gone {
			assert.Regexp(w.t, "(instance|destroy) "+id, text, "an instance is left without a word")
		}
	}
}

// noSecrets checks what a failed or successful move shows and keeps.
func (w *world) noSecrets(err error) {
	w.t.Helper()
	text := w.log.String()
	if err != nil {
		text += err.Error()
	}
	for _, secret := range []string{mintedKey, "satchel-proof-", "SIGNED", s3Secret, "access-KEY", secretBytes} {
		assert.NotContains(w.t, text, secret)
	}
}

func (w *world) toVast() error {
	err := w.m.ToVast(context.Background(), "demo", compute.Need{})
	w.noSecrets(err)
	return err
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
	x := d.w.containers[name]
	if x == nil {
		return runtime.State{}, nil
	}
	status := "running"
	switch {
	case d.w.images[name] != "":
		status = d.w.images[name] // a status the test asks for
	case x.paused:
		status = "paused"
	}
	return runtime.State{Status: status, Image: image}, nil
}

// change records an event and, if it succeeds, applies f to the container.
func (d docker) change(ctx context.Context, event, name string, f func(*machine)) error {
	if err := d.w.event(ctx, event+" "+name); err != nil {
		return err
	}
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	if x := d.w.containers[name]; x != nil {
		f(x)
	}
	return nil
}
func (d docker) Pause(ctx context.Context, name string) error {
	return d.change(ctx, "pause", name, func(x *machine) { x.paused = true })
}
func (d docker) Unpause(ctx context.Context, name string) error {
	return d.change(ctx, "unpause", name, func(x *machine) { x.paused = false })
}
func (d docker) Remove(ctx context.Context, name string) error {
	return d.change(ctx, "remove", name, func(x *machine) {
		x.gone = true
		delete(d.w.containers, name)
	})
}
func (d docker) Binds(context.Context, string) ([]runtime.Mount, error) {
	return []runtime.Mount{{Source: "/replica", Target: "/opt/satchel/replica-0"}}, nil
}
func (d docker) ReadFile(ctx context.Context, name, _ string) ([]byte, bool, error) {
	err := d.w.event(ctx, "readFile "+name)
	if d.w.noSecret {
		return nil, false, err
	}
	if d.w.secret != nil {
		return d.w.secret, true, err
	}
	return []byte(secretBytes), true, err
}
func (d docker) Owner(context.Context, string, string) (int, int, bool, error) {
	return 1000, 1001, !d.w.noSecret, nil
}
func (d docker) Rekey(ctx context.Context, name, _ string) error {
	if err := d.w.event(ctx, "rekey "+name); err != nil {
		return err
	}
	if err := d.w.reach(); err != nil {
		return err
	}
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	if x := d.w.containers[name]; x != nil {
		x.node = x.hostname
		d.w.devices[x.node] = x
	}
	return nil
}
func (d docker) Logs(context.Context, string) (string, error) { return "", nil }

type provider struct{ w *world }

func (p provider) Search(ctx context.Context, _ compute.Need) ([]compute.Offer, error) {
	return slices.Clone(p.w.offers), p.w.event(ctx, "search")
}
func (p provider) Create(ctx context.Context, offerID string, r compute.Machine) (string, error) {
	p.w.requests, p.w.offerIDs = append(p.w.requests, r), append(p.w.offerIDs, offerID)
	if err := p.w.event(ctx, "create "+offerID); err != nil {
		return "", err
	}
	p.w.boot(r)
	return rentedID, p.w.event(ctx, "create")
}

// boot starts the instance that r asks for.
func (w *world) boot(r compute.Machine) {
	w.mu.Lock()
	defer w.mu.Unlock()
	name := r.Env["SATCHEL_HOSTNAME"]
	x := &machine{id: "rental", node: name, hostname: name, secret: proof.Secret(r.Env["SATCHEL_PROOF"])}
	if w.devices[name] != nil {
		x.node = name + "-1"
	}
	w.instances[rentedID], w.labels[rentedID], w.devices[x.node] = x, r.Label, x
}

func (p provider) Get(ctx context.Context, id string) (compute.Instance, error) {
	p.w.mu.Lock()
	p.w.gets++
	hook := p.w.on["get "+id] // no event, as it changes nothing
	p.w.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return compute.Instance{}, err
		}
	}
	if err := p.w.reach(); err != nil {
		return compute.Instance{}, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if x := p.w.instances[id]; x == nil || x.gone {
		return compute.Instance{}, compute.ErrNoInstance
	}
	return compute.Instance{ID: id, Status: p.w.status, Dead: p.w.status == "exited" || p.w.status == "offline" || p.w.status == "unknown", Label: p.w.labels[id]}, nil
}
func (p provider) List(ctx context.Context) ([]compute.Instance, error) {
	if err := p.w.event(ctx, "list"); err != nil {
		return nil, err
	}
	if err := p.w.reach(); err != nil {
		return nil, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	var all []compute.Instance
	for id, x := range p.w.instances {
		if !x.gone {
			all = append(all, compute.Instance{ID: id, Label: p.w.labels[id], DPH: 0.5})
		}
	}
	slices.SortFunc(all, func(a, b compute.Instance) int { return strings.Compare(a.ID, b.ID) })
	return all, nil
}
func (p provider) Destroy(ctx context.Context, id string) error {
	if err := p.w.event(ctx, "destroy "+id); err != nil {
		return err
	}
	if err := p.w.reach(); err != nil {
		return err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if x := p.w.instances[id]; x != nil {
		x.gone = true
	}
	return nil
}

type tailnet struct{ w *world }

func (n tailnet) SessionKey(ctx context.Context, _ time.Duration) (string, error) {
	if err := n.w.event(ctx, "mint"); err != nil {
		return "", err
	}
	return mintedKey, n.w.reach()
}
func (n tailnet) DeleteDeviceByHostname(ctx context.Context, hostname string) error {
	if err := n.w.event(ctx, "delete "+hostname); err != nil {
		return err
	}
	if err := n.w.reach(); err != nil {
		return err
	}
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if x := n.w.devices[hostname]; x != nil {
		x.node = ""
		delete(n.w.devices, hostname)
	}
	return nil
}

func (n tailnet) DeleteDevice(ctx context.Context, id string) error {
	if err := n.w.event(ctx, "delete ID "+id); err != nil {
		return err
	}
	if err := n.w.reach(); err != nil {
		return err
	}
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	for name, x := range n.w.devices {
		if deviceOf(x) == id {
			x.node = ""
			delete(n.w.devices, name)
		}
	}
	return nil
}

func (n tailnet) DeleteUnproven(ctx context.Context, hostname string, known func(id string) bool) error {
	if err := n.w.event(ctx, "delete unproven "+hostname); err != nil {
		return err
	}
	if err := n.w.reach(); err != nil {
		return err
	}
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if x := n.w.devices[hostname]; x != nil && !known(deviceOf(x)) {
		x.node = ""
		delete(n.w.devices, hostname)
	}
	return nil
}

// deviceOf is the ID of the device that a machine has.
func deviceOf(x *machine) string { return "n-" + x.id }

type leases struct{ w *world }

func (l leases) Get(ctx context.Context, name string) (session.Lease, error) {
	if err := l.w.reach(); err != nil {
		return session.Lease{}, err
	}
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	return session.Lease{Session: name, Holder: l.w.read()}, nil
}

// Set writes the replicas in reverse order and stops at the first that fails, as
// the store does.
func (l leases) Set(ctx context.Context, lease session.Lease, expect string) error {
	if err := l.w.event(ctx, "lease "+lease.Holder); err != nil {
		return err
	}
	if err := l.w.reach(); err != nil {
		return err
	}
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	if expect != l.w.read() {
		return session.ErrLeased
	}
	for i := len(l.w.replicas) - 1; i >= 0; i-- {
		if l.w.lost[i] {
			return errors.New("replica unreachable")
		}
		l.w.replicas[i] = lease.Holder
	}
	return nil
}

type data struct{ w *world }

func (data) Keys(name string) (crypt.Domain, error) {
	return crypt.SessionDomain(crypt.Key{1}, name), session.ValidName(name)
}
func (d data) Room(ctx context.Context) (int64, error)     { return d.w.room, d.w.event(ctx, "room") }
func (d data) Disks(context.Context) ([]store.Disk, error) { return d.w.disks, nil }
func (d data) Confirm(ctx context.Context, _ string, ref snapshot.Ref, from string) error {
	err := d.w.event(ctx, "confirm")
	if err == nil {
		assert.Equal(d.w.t, image, from)
		assert.Equal(d.w.t, digestOf(d.w.latest), ref.Digest)
		d.w.confirmed = ref
	}
	return err
}
func (d data) Confirmed(context.Context, string) (Saved, error) {
	return Saved{Image: image, Size: d.w.size}, nil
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
	container := "satchel-" + name
	if err := h.w.event(ctx, "create container "+container+" as "+hostname); err != nil {
		return err
	}
	// As the real one, which deletes the device under the hostname first.
	if err := (tailnet{h.w}).forget(hostname); err != nil {
		return err
	}
	h.w.mu.Lock()
	x := &machine{id: "made", node: hostname, hostname: hostname, secret: proof.New()}
	if err := h.w.m.Starts.Add(name, starts.Start{ID: "run-made", Holder: "local", Secret: x.secret}); err != nil {
		h.w.mu.Unlock()
		return err
	}
	h.w.containers[container], h.w.devices[hostname] = x, x
	h.w.mu.Unlock()
	err := setUp()
	if err != nil {
		// Which goes on after a Ctrl-C.
		ctx := context.WithoutCancel(ctx)
		removed := docker{h.w}.Remove(ctx, container)
		if removed == nil {
			removed = errors.Join((tailnet{h.w}).forget(hostname), h.w.m.Starts.Retire(ctx, name, tailnet{h.w}.DeleteDevice, starts.Here))
		}
		return errors.Join(err, removed)
	}
	return nil
}
func (n tailnet) forget(hostname string) error {
	if err := n.w.reach(); err != nil {
		return err
	}
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if x := n.w.devices[hostname]; x != nil {
		x.node = ""
		delete(n.w.devices, hostname)
	}
	return nil
}
func (h host) Wait(ctx context.Context, _ string, a AgentAPI, want string, timeout time.Duration) (agent.Status, error) {
	return a.WaitState(ctx, want, timeout)
}

// peer is a client of whoever answers to a name, if that is the holder's agent,
// as the real one is.
type peer struct {
	w            *world
	name, holder string
}

// ask records the request and returns who got it.
func (p *peer) ask(ctx context.Context, what string) (*machine, error) {
	if err := p.w.event(ctx, p.name+" "+what); err != nil {
		return nil, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	return p.who()
}

// who is called with mu held.
func (p *peer) who() (*machine, error) {
	x := p.w.devices[p.name]
	if x == nil || x.gone || x.paused || p.w.offline() || strings.HasPrefix(x.id, "mute") {
		return nil, errNoAnswer
	}
	known := p.w.m.Starts.Known("demo", p.holder)
	secrets, err := known.Secrets()
	if err != nil {
		return nil, err
	}
	for id, s := range secrets {
		if s == x.secret {
			return x, known.Proven(id, deviceOf(x))
		}
	}
	return nil, errNotProven
}

func (p *peer) Status(context.Context) (agent.Status, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	x, err := p.who()
	if err != nil {
		return agent.Status{}, err
	}
	st := agent.Status{State: "ready", Session: "demo", Hostname: x.hostname, Holder: x.holder, Snapshot: x.snapshot, JobRuns: x.runs}
	if x.job {
		st.Job.State = "running"
	}
	return st, nil
}
func (p *peer) Facts(ctx context.Context) (compat.Facts, error) {
	_, err := p.ask(ctx, "facts")
	return p.w.facts[p.name], err
}
func (p *peer) Configure(ctx context.Context, s agent.Settings) error {
	x, err := p.ask(ctx, "configure")
	if err != nil {
		return err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	p.w.settings[p.name], x.holder = s, s.Holder
	return nil
}
func (p *peer) Restore(ctx context.Context, ref snapshot.Ref) error {
	assert.Equal(p.w.t, p.w.confirmed, ref, "only what is confirmed is restored")
	x, err := p.ask(ctx, "restore")
	if err == nil {
		p.w.mu.Lock()
		defer p.w.mu.Unlock()
		x.snapshot = p.w.latest
		if p.w.restoredAs != "" {
			x.snapshot = p.w.restoredAs
		}
	}
	return err
}
func (p *peer) Snapshot(ctx context.Context) error { return p.save(ctx, "snapshot") }
func (p *peer) SnapshotReadBack(ctx context.Context) error {
	return p.save(ctx, "snapshot read back")
}
func (p *peer) save(ctx context.Context, how string) error {
	x, err := p.ask(ctx, how)
	if err == nil {
		p.w.mu.Lock()
		defer p.w.mu.Unlock()
		p.w.saves++
		p.w.latest = fmt.Sprintf("s%d", p.w.saves)
		x.snapshot = p.w.latest
	}
	return err
}
func (p *peer) WaitState(ctx context.Context, want string, _ time.Duration) (agent.Status, error) {
	x, err := p.ask(ctx, "wait "+want)
	if err != nil {
		return agent.Status{}, err
	}
	return agent.Status{State: want, Snapshot: x.snapshot, Digest: digestOf(x.snapshot), NotSaved: p.w.notSaved, ReadBack: p.w.readBack, LeftOut: p.w.leftOut}, nil
}
func (p *peer) StopJob(ctx context.Context) (bool, error) {
	x, err := p.ask(ctx, "stop")
	if err != nil {
		return false, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	was := x.job
	x.job = false
	return was, nil
}
func (p *peer) ResumeJob(ctx context.Context) error {
	x, err := p.ask(ctx, "resume")
	if err == nil {
		p.w.mu.Lock()
		defer p.w.mu.Unlock()
		x.job = true
		x.runs++
	}
	return err
}
func (p *peer) PushSecrets(ctx context.Context, f []agent.SecretFile) error {
	_, err := p.ask(ctx, "secrets")
	if err == nil {
		p.w.pushed[p.name] = f
	}
	return err
}

func (p *peer) FetchSecrets(ctx context.Context) ([]agent.SecretFile, error) {
	_, err := p.ask(ctx, "fetch")
	return slices.Clone(p.w.onHost), err
}

// Promote renames the node. If another still holds the name, this one gets a
// suffix, and the client, which now asks for the name, hears the other: the real
// one then takes that for success.
func (p *peer) Promote(ctx context.Context, hostname string) error {
	x, err := p.ask(ctx, "promote "+hostname)
	if err != nil {
		return err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	delete(p.w.devices, x.node)
	x.hostname, x.node = hostname, hostname
	if other := p.w.devices[hostname]; other != nil && other != x {
		x.node = hostname + "-1"
	}
	p.w.devices[x.node] = x
	p.name = hostname
	answering, err := p.who()
	if err != nil || answering.hostname != hostname {
		return errNoAnswer
	}
	x.promoted = true
	return nil
}
