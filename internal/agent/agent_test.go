package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gossh "golang.org/x/crypto/ssh"

	"satchel/internal/compat"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/envdiff"
	"satchel/internal/job"
	"satchel/internal/mesh"
	"satchel/internal/network"
	"satchel/internal/proof"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

const (
	testPol = chunker.Pol(0x3DA3358B4DC173)
	wait    = 10 * time.Second
	tick    = 5 * time.Millisecond
	// Placeholders for what must never show up in a log or an answer.
	testAccessKey = "access-key-placeholder"
	testSecretKey = "secret-key-placeholder"
)

var (
	cliPeer  = network.Peer{Home: true}
	userPeer = network.Peer{Login: "you@example.com"}
)

// testProof is the secret of every agent in these tests, and testPeer the address
// at which home reaches them.
var testProof = proof.New()

const testPeer = "127.0.0.1"

// knows is home's record of one agent.
type knows proof.Secret

func (k knows) Secrets() (map[string]proof.Secret, error) {
	return map[string]proof.Secret{"start": proof.Secret(k)}, nil
}
func (knows) Proven(string, string) error { return nil }

// network has one peer, whatever name is asked for.
type fakeNetwork struct {
	asked func(hostname string)
	dial  func(ctx context.Context) (net.Conn, error)
}

func (n fakeNetwork) LookupSession(_ context.Context, hostname string) ([]string, error) {
	if n.asked != nil {
		n.asked(hostname)
	}
	return []string{testPeer}, nil
}

func (n fakeNetwork) DialSession(ctx context.Context, _, _ string) (net.Conn, string, error) {
	conn, err := n.dial(ctx)
	return conn, "device", err
}

// at is a network whose peer is srv.
func at(srv *httptest.Server) fakeNetwork {
	return fakeNetwork{dial: func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
	}}
}

// startAPI serves h as an agent serves its API.
func startAPI(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ConnContext = arrivedAt(&fakeNode{})
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func newTestClient(n Network) *Client {
	c := NewClient(n, knows(testProof), "satchel-demo")
	c.poll = tick
	return c
}

func TestMain(m *testing.M) {
	// The agent logs what it does, which is noise here.
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// fakeNode is a tailnet node whose listener is on localhost.
type fakeNode struct {
	hostname, key string

	mu       sync.Mutex
	control  net.Addr
	peers    map[string]network.Peer // by remote address; "" is everyone else
	whoErr   error
	renames  []string
	closed   bool
	socks    int
	ssh      int
	hostKey  gossh.Signer
	sshAllow func(string) bool
	forwards map[int]func(string) bool // the ones being served now
}

func (n *fakeNode) Listen(string, string) (net.Listener, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err == nil {
		n.mu.Lock()
		n.control = ln.Addr()
		n.mu.Unlock()
	}
	return ln, err
}

func (n *fakeNode) Identify(ctx context.Context, remote string) (network.Peer, error) {
	if _, ok := ctx.Deadline(); !ok {
		return network.Peer{}, errors.New("Identify without a deadline")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.whoErr != nil {
		return network.Peer{}, n.whoErr
	}
	if p, ok := n.peers[remote]; ok {
		return p, nil
	}
	return n.peers[""], nil
}

// ProofPeer is as on a tailnet.
func (n *fakeNode) ProofPeer(conn net.Conn) (string, bool) { return mesh.LocalPeer(conn) }

func (n *fakeNode) Rename(_ context.Context, hostname string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.renames = append(n.renames, hostname)
	return nil
}

func (n *fakeNode) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.closed = true
	return nil
}

func (n *fakeNode) SSH(ctx context.Context, key gossh.Signer, allow func(string) bool) error {
	n.mu.Lock()
	n.ssh++
	n.hostKey, n.sshAllow = key, allow
	n.mu.Unlock()
	<-ctx.Done()
	n.mu.Lock()
	n.ssh--
	n.mu.Unlock()
	return nil
}

func (n *fakeNode) Forward(ctx context.Context, port int, allow func(string) bool) error {
	n.mu.Lock()
	n.forwards[port] = allow
	n.mu.Unlock()
	<-ctx.Done()
	n.mu.Lock()
	delete(n.forwards, port)
	n.mu.Unlock()
	return nil
}

func (n *fakeNode) SOCKS(ctx context.Context, _ string) error {
	n.mu.Lock()
	n.socks++
	n.mu.Unlock()
	<-ctx.Done()
	n.mu.Lock()
	n.socks--
	n.mu.Unlock()
	return nil
}

func (n *fakeNode) setPeer(p network.Peer, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.peers, n.whoErr = map[string]network.Peer{"": p}, err
}

// services reports what is being served: SOCKS, SSH and the forwarded ports.
func (n *fakeNode) services() (socks, ssh int, ports []int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for p := range n.forwards {
		ports = append(ports, p)
	}
	slices.Sort(ports)
	return n.socks, n.ssh, ports
}

func (n *fakeNode) isClosed() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.closed
}

// harness is an agent with its file system in temporary folders and its tailnet
// faked.
type harness struct {
	t    *testing.T
	s    *Server
	root string

	mu      sync.Mutex
	nodes   []*fakeNode
	fail    []error       // what the next joins answer
	leftIn  [][]string    // what the state folder held at each join
	delay   time.Duration // how long a join takes
	dialled []string
	stop    func()
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	tmp := t.TempDir()
	// A socket's path has to be short, which a test's temporary folder is not.
	short, err := os.MkdirTemp("", "sa")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(short) })

	h := &harness{t: t, root: filepath.Join(tmp, "root")}
	require.NoError(t, os.MkdirAll(h.root, 0o755))
	s := New(Options{Session: "demo", Hostname: "satchel-demo", AuthKey: "tskey-first", Proof: testProof}, nil)
	s.Root = h.root
	s.ShmDir = filepath.Join(tmp, "shm")
	s.basePath = filepath.Join(tmp, "lib", "base.json")
	s.statePath = filepath.Join(tmp, "lib", "session.json")
	s.stateDir = filepath.Join(tmp, "lib", "tsnet")
	s.socket = filepath.Join(short, "s.sock")
	s.logPath = ""
	s.jobs = job.New(filepath.Join(tmp, "job"))
	s.retryMin, s.retryMax = tick, 4*tick
	s.start = h.join
	h.s = s
	t.Cleanup(s.cancel)
	return h
}

func (h *harness) join(_ context.Context, hostname, key, stateDir string) (Node, error) {
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	h.mu.Lock()
	delay := h.delay
	h.mu.Unlock()
	time.Sleep(delay)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.leftIn = append(h.leftIn, names)
	n := &fakeNode{hostname: hostname, key: key, peers: map[string]network.Peer{"": cliPeer}, forwards: map[int]func(string) bool{}}
	h.nodes = append(h.nodes, n)
	if len(h.fail) > 0 {
		err, h.fail = h.fail[0], h.fail[1:]
		if err != nil {
			return nil, err
		}
	}
	// tsnet keeps the node's identity here.
	return n, os.WriteFile(filepath.Join(stateDir, "tailscaled.state"), []byte(key), 0o600)
}

func (h *harness) joins() []*fakeNode {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.nodes)
}

func (h *harness) node() *fakeNode {
	nodes := h.joins()
	require.NotEmpty(h.t, nodes)
	return nodes[len(nodes)-1]
}

// run starts the agent and waits until its control API is served.
func (h *harness) run() {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.s.Run(ctx) }()
	var once sync.Once
	h.stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				assert.NoError(h.t, err)
			case <-time.After(wait):
				h.t.Error("the agent did not stop")
			}
		})
	}
	h.t.Cleanup(h.stop)
	require.Eventually(h.t, func() bool { return h.serving() }, wait, tick)
}

func (h *harness) serving() bool {
	for _, n := range h.joins() {
		n.mu.Lock()
		up := n.control != nil && !n.closed
		n.mu.Unlock()
		if up {
			return true
		}
	}
	return false
}

// dial reaches the newest node, under whatever name.
func (h *harness) dial(ctx context.Context) (net.Conn, error) {
	h.mu.Lock()
	var control net.Addr
	for _, n := range h.nodes {
		n.mu.Lock()
		if n.control != nil && !n.closed {
			control = n.control
		}
		n.mu.Unlock()
	}
	h.mu.Unlock()
	if control == nil {
		return nil, errors.New("no node")
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", control.String())
}

func (h *harness) client() *Client {
	return newTestClient(fakeNetwork{dial: h.dial, asked: func(hostname string) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.dialled = append(h.dialled, hostname)
	}})
}

// serve serves the API without a tailnet, behind gate.
func (h *harness) serve(gate Gate) *Client {
	h.t.Helper()
	require.NoError(h.t, h.s.load())
	return newTestClient(at(startAPI(h.t, h.s.handler(gate))))
}

func allowAll(*http.Request) bool { return true }

func (h *harness) put(p, content string) {
	h.t.Helper()
	full := filepath.Join(h.root, p)
	require.NoError(h.t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(h.t, os.WriteFile(full, []byte(content), 0o644))
}

func (h *harness) read(p string) string {
	h.t.Helper()
	data, err := os.ReadFile(filepath.Join(h.root, p))
	require.NoError(h.t, err)
	return string(data)
}

// settings is what the home machine would send, with a local replica.
func settings(t *testing.T) Settings {
	t.Helper()
	return Settings{
		Session:       "demo",
		Domain:        crypt.SessionDomain(crypt.Key{1}, "demo"),
		ChunkerPol:    uint64(testPol),
		Replicas:      []config.ReplicaConfig{{Name: "local", Kind: "local", Path: t.TempDir()}},
		BaseImage:     "image:1",
		AllowedLogins: []string{"you@example.com"},
		ForwardPorts:  []int{8888},
		Holder:        "vast:7",
		SecretFiles:   []string{"/root/.claude/.credentials.json", "/root/.claude/token", "/root/.netrc"},
	}
}

func configure(t *testing.T, c *Client, s Settings) {
	t.Helper()
	require.NoError(t, c.Configure(t.Context(), s))
}

func waitState(t *testing.T, c *Client, want string) Status {
	t.Helper()
	st, err := c.WaitState(t.Context(), want, wait)
	require.NoError(t, err)
	return st
}

// status returns the status code of a bare request, as the CLI would not send.
func status(t *testing.T, c *Client, method, path, body string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "http://satchel-demo:7777"+path, strings.NewReader(body))
	require.NoError(t, err)
	conn, _, err := c.net.DialSession(t.Context(), testPeer, controlPort)
	require.NoError(t, err)
	resp, err := over(conn, wait).Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode
}

var endpoints = []struct{ method, path string }{
	{"POST", provePath}, {"GET", "/v1/status"}, {"GET", "/v1/facts"}, {"POST", "/v1/configure"}, {"POST", "/v1/secrets"}, {"GET", "/v1/secrets"},
	{"POST", "/v1/restore"}, {"POST", "/v1/snapshot"}, {"POST", "/v1/promote"},
	{"POST", "/v1/job/start"}, {"POST", "/v1/job/resume"}, {"POST", "/v1/job/stop"},
}

func TestRejectsWhenGateFalse(t *testing.T) {
	c := newHarness(t).serve(func(*http.Request) bool { return false })
	for _, e := range endpoints {
		assert.Equal(t, http.StatusForbidden, status(t, c, e.method, e.path, "{}"), e.path)
	}
}

func TestGateAsksTheTailnet(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	get := func() int { return status(t, c, "GET", "/v1/status", "") }

	assert.Equal(t, http.StatusOK, get())
	// The user's own machines may use SSH, not the control API.
	h.node().setPeer(userPeer, nil)
	assert.Equal(t, http.StatusForbidden, get())
	// Not knowing who asks is not a refusal, and nothing is done.
	h.node().setPeer(cliPeer, errors.New("who knows"))
	assert.Equal(t, http.StatusServiceUnavailable, get())
	err := c.Configure(t.Context(), settings(t))
	assert.ErrorContains(t, err, "503")
	assert.Nil(t, h.s.configured(), "the handler never ran")
}

type addressless struct{ net.Conn }

func (addressless) RemoteAddr() net.Addr { return nil }
func (addressless) Close() error         { return nil }

type oneByOne struct {
	net.Listener
	conns []net.Conn
}

func (l *oneByOne) Accept() (net.Conn, error) {
	if len(l.conns) == 0 {
		return nil, net.ErrClosed
	}
	c := l.conns[0]
	l.conns = l.conns[1:]
	return c, nil
}

func TestControlRefusesConnectionWithoutAddress(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	ln := peerListener{&oneByOne{conns: []net.Conn{addressless{a}, b}}}
	conn, err := ln.Accept()
	require.NoError(t, err)
	assert.Equal(t, "pipe", conn.RemoteAddr().String())
}

func TestNothingWorksBeforeConfigure(t *testing.T) {
	c := newHarness(t).serve(allowAll)
	for _, e := range endpoints {
		if e.path == "/v1/status" || e.path == "/v1/facts" || e.path == "/v1/configure" || e.path == provePath {
			continue
		}
		assert.Equal(t, http.StatusConflict, status(t, c, e.method, e.path, "{}"), e.path)
	}
	assert.ErrorContains(t, c.Restore(t.Context(), someRef), "not configured")
	st := waitState(t, c, "idle")
	assert.Equal(t, "demo", st.Session)
	assert.Equal(t, "satchel-demo", st.Hostname)
	assert.Equal(t, "none", st.Job.State)
}

func TestConfigureRefusesOtherSessionAndDomain(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	other := settings(t)
	other.Session = "other"
	require.ErrorContains(t, c.Configure(t.Context(), other), "409")
	assert.Equal(t, http.StatusConflict, status(t, c, "POST", "/v1/restore", ""), "still not configured")

	first := settings(t)
	configure(t, c, first)
	require.ErrorContains(t, c.Configure(t.Context(), other), "409")
	other = first
	other.Domain = crypt.SessionDomain(crypt.Key{2}, "demo")
	require.ErrorContains(t, c.Configure(t.Context(), other), "409")

	again := first
	again.ForwardPorts = []int{1234}
	configure(t, c, again)
	assert.Equal(t, []int{1234}, h.s.configured().ForwardPorts)

	// What was saved so far differs from the first image, not from another.
	again.BaseImage = "image:2"
	require.ErrorContains(t, c.Configure(t.Context(), again), "was made from the image")
	assert.Equal(t, first.BaseImage, h.s.configured().BaseImage)
}

func TestConfigureRefusesUnusableSettings(t *testing.T) {
	c := newHarness(t).serve(allowAll)
	for name, spoil := range map[string]func(*Settings){
		"no replicas":     func(s *Settings) { s.Replicas = nil },
		"no polynomial":   func(s *Settings) { s.ChunkerPol = 0 },
		"SSH port":        func(s *Settings) { s.ForwardPorts = []int{22} },
		"control port":    func(s *Settings) { s.ForwardPorts = []int{7777} },
		"port too large":  func(s *Settings) { s.ForwardPorts = []int{70000} },
		"unknown backend": func(s *Settings) { s.Replicas = []config.ReplicaConfig{{Name: "x", Kind: "ftp"}} },
	} {
		s := settings(t)
		spoil(&s)
		assert.ErrorContains(t, c.Configure(t.Context(), s), "400", name)
	}
	assert.Equal(t, http.StatusBadRequest, status(t, c, "POST", "/v1/configure",
		`{"session":"demo","domain":{"enc":"AAAA","id":"AAAA"},"chunkerPol":1}`), "short keys")
	assert.Equal(t, http.StatusBadRequest, status(t, c, "POST", "/v1/configure", "junk"))
	assert.Equal(t, http.StatusRequestEntityTooLarge, status(t, c, "POST", "/v1/configure",
		`{"session":"`+strings.Repeat("a", 1<<20)+`"}`))
}

func TestSettingsAreNotPrinted(t *testing.T) {
	s := settings(t)
	s.Replicas[0].SecretKey = testSecretKey
	var out bytes.Buffer
	l := log.New(&out, "", 0)
	l.Print(s)
	l.Printf("%+v %#v", s, &s)
	assert.NotContains(t, out.String(), testSecretKey)
}

func TestErrorsNeverShowKeys(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	s := settings(t)
	s.Replicas[0].AccessKey, s.Replicas[0].SecretKey = testAccessKey, testSecretKey
	// A replica whose path repeats the keys makes every error hold them.
	blocked := filepath.Join(t.TempDir(), testSecretKey+testAccessKey)
	require.NoError(t, os.WriteFile(blocked, nil, 0o600))
	s.Replicas[0].Path = blocked
	configure(t, c, s)
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	st, err := c.WaitState(t.Context(), "ready", wait)
	require.Error(t, err)
	require.NotNil(t, st.Error)
	for _, secret := range []string{testAccessKey, testSecretKey} {
		assert.NotContains(t, st.Error.Message, secret)
		assert.NotContains(t, err.Error(), secret)
	}
}

func secretFile(path, content string) SecretFile {
	return SecretFile{Path: path, Mode: 0o600, Data: []byte(content)}
}

func TestSecretsWrittenToTmpfsAndSymlinked(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, settings(t))
	h.put("root/.netrc", "old")

	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{
		secretFile("/root/.claude/.credentials.json", "token"),
		secretFile("/root/.netrc", "machine"),
	}))
	for path, content := range map[string]string{"root/.claude/.credentials.json": "token", "root/.netrc": "machine"} {
		full := filepath.Join(h.root, path)
		target, err := os.Readlink(full)
		require.NoError(t, err, "a symlink")
		assert.Equal(t, h.s.ShmDir, filepath.Dir(target))
		info, err := os.Stat(full)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		assert.Equal(t, content, h.read(path))
	}
	info, err := os.Stat(h.s.ShmDir)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), info.Mode().Perm())
	info, err = os.Stat(filepath.Join(h.root, "root/.claude"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), info.Mode().Perm())

	// Pushed again, over the link.
	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{secretFile("/root/.netrc", "newer")}))
	assert.Equal(t, "newer", h.read("root/.netrc"))
	entries, err := os.ReadDir(h.s.ShmDir)
	require.NoError(t, err)
	assert.Len(t, entries, 2, "no temporary files are left")
}

func TestSecretThroughSymlinkedFolder(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, settings(t))
	h.put("work/claude/history", "x")
	require.NoError(t, os.MkdirAll(filepath.Join(h.root, "root"), 0o755))
	require.NoError(t, os.Symlink("../work/claude", filepath.Join(h.root, "root/.claude")))

	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{secretFile("/root/.claude/token", "t")}))
	assert.Equal(t, "t", h.read("work/claude/token"))
	info, err := os.Lstat(filepath.Join(h.root, "root/.claude"))
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&os.ModeSymlink, "the folder is still a link")
}

func TestBadSecretsWriteNothing(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	s := settings(t)
	s.SecretFiles = append(s.SecretFiles, "/root/good", "/root/folder", "/root/big")
	for i := range 17 {
		s.SecretFiles = append(s.SecretFiles, "/root/f"+strconv.Itoa(i))
	}
	configure(t, c, s)
	h.put("root/folder/x", "x")

	many := make([]SecretFile, 17)
	for i := range many {
		many[i] = secretFile("/root/f"+strconv.Itoa(i), "x")
	}
	good := secretFile("/root/good", "x")
	for name, files := range map[string][]SecretFile{
		"relative":      {good, secretFile("root/x", "x")},
		"not clean":     {good, secretFile("/root/../x", "x")},
		"the root":      {good, secretFile("/", "x")},
		"a NUL":         {good, secretFile("/root/x\x00", "x")},
		"a folder":      {good, secretFile("/root/folder", "x")},
		"too large":     {good, secretFile("/root/big", strings.Repeat("x", 1<<20+1))},
		"too many":      many,
		"not listed":    {good, secretFile("/root/other", "x")},
		"no such owner": {good, {Path: "/root/f1", UID: -1}},
		"nor group":     {good, {Path: "/root/f1", GID: 1<<32 - 1}},
		"in the shm":    {good, secretFile(h.s.ShmDir+"/x", "x")},
	} {
		assert.ErrorContains(t, c.PushSecrets(t.Context(), files), "400", name)
		assert.NoFileExists(t, filepath.Join(h.root, "root/good"), name)
	}

	// The most that is allowed gets through.
	full := make([]SecretFile, 16)
	for i := range full {
		full[i] = secretFile("/root/f"+strconv.Itoa(i), strings.Repeat("x", 1<<20))
	}
	require.NoError(t, c.PushSecrets(t.Context(), full))
}

func TestSnapshotThenRestoreViaAPI(t *testing.T) {
	h := newHarness(t)
	h.put("etc/os-release", "base")
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))

	h.put("work/train.py", "print(1)")
	require.NoError(t, c.Snapshot(t.Context()))
	first := waitState(t, c, "ready").Snapshot
	require.True(t, snapshot.ValidID(first), first)

	require.NoError(t, os.RemoveAll(filepath.Join(h.root, "work")))
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	st := waitState(t, c, "ready")
	assert.Equal(t, first, st.Snapshot)
	assert.Nil(t, st.Error)
	assert.Equal(t, "print(1)", h.read("work/train.py"))
	assert.Contains(t, h.read("root/.claude/settings.json"), "3650", "set after a restore")

	require.NoError(t, c.Snapshot(t.Context()))
	var second Status
	require.Eventually(t, func() bool {
		second = waitState(t, c, "ready")
		return second.Snapshot != first
	}, wait, tick)
	conf := h.s.configured()
	m, _, err := snapshot.Latest(t.Context(), conf.store, conf.Domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, second.Snapshot, m.ID)
	assert.Equal(t, first, m.Parent)
	assert.Equal(t, "image:1", m.BaseImage)
	assert.Equal(t, "satchel-demo", m.Host)
}

func TestStatusSaysThatARestoreLeftCopiesOut(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	set := newSettings(t)
	near := set.Replicas[0]
	near.Name, near.Path = "near", t.TempDir()
	configure(t, c, set)
	far := h.s.configured()
	id, err := far.store.PutChunk(t.Context(), far.Domain, []byte("x"))
	require.NoError(t, err)

	set.Replicas = slices.Insert(set.Replicas, 0, near)
	configure(t, c, set)
	conf := h.s.configured()
	st, err := c.Status(t.Context())
	require.NoError(t, err)
	assert.Zero(t, st.LeftOut)
	_, err = conf.store.GetChunk(store.LeaveOut(t.Context(), []string{"near"}), conf.Domain, id)
	require.NoError(t, err)
	st, err = c.Status(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 1+crypt.Overhead, st.LeftOut)
}

func TestRestoreOtherBaseImage(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	s := newSettings(t)
	configure(t, c, s)
	h.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")
	require.NoError(t, os.Remove(filepath.Join(h.root, "work/a")))

	conf := h.s.configured()
	m, idx, err := snapshot.Read(t.Context(), conf.store, conf.Domain, conf.Session, newest(t, h))
	require.NoError(t, err)
	m.ID, m.Parent, m.BaseImage = snapshot.NewID(time.Now(), m.ID), m.ID, "image:2"
	other, err := snapshot.Save(t.Context(), conf.store, conf.Domain, m, idx)
	require.NoError(t, err)
	require.NoError(t, c.Restore(t.Context(), other))
	_, err = c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, "image:1")
	assert.ErrorContains(t, err, "image:2")
	assert.NoFileExists(t, filepath.Join(h.root, "work/a"))
}

func TestBaseScanOnlyOnFirstStart(t *testing.T) {
	h := newHarness(t)
	h.put("etc/first", "x")
	require.NoError(t, h.s.loadBase())
	info, err := os.Stat(h.s.basePath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	assert.Contains(t, h.s.base, "/etc/first")

	h.put("etc/later", "y")
	require.NoError(t, h.s.loadBase())
	assert.NotContains(t, h.s.base, "/etc/later")
	entries, err := os.ReadDir(filepath.Dir(h.s.basePath))
	require.NoError(t, err)
	assert.Len(t, entries, 1, "no temporary files are left")
}

func TestUnreadableBaseIsAnError(t *testing.T) {
	for name, spoil := range map[string]func(path string) error{
		"not JSON":      func(p string) error { return os.WriteFile(p, []byte(`{"/etc":`), 0o600) },
		"empty":         func(p string) error { return os.WriteFile(p, []byte(`{}`), 0o600) },
		"a folder":      func(p string) error { return os.Mkdir(p, 0o700) },
		"no permission": func(p string) error { return os.WriteFile(p, []byte(`{}`), 0) },
		"a dead link":   func(p string) error { return os.Symlink("nowhere", p) },
	} {
		h := newHarness(t)
		require.NoError(t, os.MkdirAll(filepath.Dir(h.s.basePath), 0o700))
		require.NoError(t, spoil(h.s.basePath))
		before, err := os.Lstat(h.s.basePath)
		require.NoError(t, err)

		assert.Error(t, h.s.Run(t.Context()), name)
		assert.Empty(t, h.joins(), "%s: the network comes after the base", name)
		after, err := os.Lstat(h.s.basePath)
		require.NoError(t, err)
		assert.Equal(t, before.ModTime(), after.ModTime(), "%s: never scanned again", name)
	}
}

// answers serves fixed replies, after failing the first fail requests.
func answers(t *testing.T, fail int, reply func(w http.ResponseWriter, r *http.Request)) *Client {
	t.Helper()
	var mu sync.Mutex
	dials := 0
	srv := startAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == provePath {
			New(Options{Proof: testProof}, nil).handleProve(w, r)
			return
		}
		mu.Lock()
		fail--
		failing := fail >= 0
		mu.Unlock()
		if failing {
			// Hang up without an answer.
			panic(http.ErrAbortHandler)
		}
		reply(w, r)
	}))
	return newTestClient(fakeNetwork{dial: func(ctx context.Context) (net.Conn, error) {
		mu.Lock()
		dials++
		first := dials == 1
		mu.Unlock()
		if first {
			return nil, errors.New("no such host")
		}
		return at(srv).dial(ctx)
	}})
}

func reply(body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) }
}

func TestClientWaitStateReturnsOnError(t *testing.T) {
	c := answers(t, 0, reply(`{"state":"error","error":{"error":"disk\u001b[2J full","kind":"storage_limit"},"job":{"State":"none"}}`))
	start := time.Now()
	st, err := c.WaitState(t.Context(), "ready", time.Minute)
	require.ErrorIs(t, err, store.ErrStorageLimit)
	assert.NotContains(t, err.Error(), "\x1b", "nothing from the server steers the terminal")
	assert.Equal(t, "error", st.State)
	assert.Less(t, time.Since(start), wait)
}

func TestClientRetriesUnansweredPolls(t *testing.T) {
	c := answers(t, 3, reply(`{"state":"ready","job":{"State":"none"}}`))
	st, err := c.WaitState(t.Context(), "ready", wait)
	require.NoError(t, err)
	assert.Equal(t, "ready", st.State)

	_, err = c.WaitState(t.Context(), "idle", 10*tick)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "ready", "says what the agent was doing")
}

func TestClientDoesNotTrustTheServer(t *testing.T) {
	for name, body := range map[string]string{
		"junk":         "<html>",
		"no state":     `{}`,
		"odd state":    `{"state":"\u001b]0;x"}`,
		"odd snapshot": `{"state":"ready","snapshot":"../x","job":{"State":"none"}}`,
		"endless":      `{"state":"ready","hostname":"` + strings.Repeat("a", 2<<20) + `"}`,
	} {
		c := answers(t, 0, reply(body))
		_, err := c.WaitState(t.Context(), "ready", 20*tick)
		assert.Error(t, err, name)
		if err != nil {
			assert.Less(t, len(err.Error()), 2000, name)
		}
	}

	c := answers(t, 0, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, `{"error":"`+strings.Repeat("a", 5000)+`\u001b"}`)
	})
	_, _ = c.WaitState(t.Context(), "ready", 5*tick) // the first dial fails
	err := c.Restore(t.Context(), someRef)
	require.ErrorContains(t, err, "aaa")
	assert.Less(t, len(err.Error()), 2000)
	assert.NotContains(t, err.Error(), "\x1b")

	c = answers(t, 0, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://elsewhere.invalid/", http.StatusTemporaryRedirect)
	})
	_, _ = c.WaitState(t.Context(), "ready", 5*tick)
	assert.ErrorContains(t, c.Restore(t.Context(), someRef), "307")
}

func TestUserAccessClosedBeforeConfigure(t *testing.T) {
	h := newHarness(t)
	h.run()
	n, c := h.node(), h.client()
	n.mu.Lock()
	n.peers = map[string]network.Peer{"": cliPeer, "user": userPeer, "tagged": {},
		"stranger": {Login: "someone-else@example.com"}}
	n.mu.Unlock()

	assert.False(t, h.s.allowUser(n)("user"), "nobody before configure")
	require.Eventually(t, func() bool { socks, _, _ := n.services(); return socks == 1 }, wait, tick)
	_, ssh, ports := n.services()
	assert.Zero(t, ssh)
	assert.Empty(t, ports)

	s := settings(t)
	s.ForwardPorts = nil // the defaults
	configure(t, c, s)
	require.Eventually(t, func() bool {
		_, ssh, ports := n.services()
		return ssh == 1 && slices.Equal(ports, []int{6006, 8888})
	}, wait, tick)
	n.mu.Lock()
	allows := []func(string) bool{n.sshAllow, n.forwards[8888], n.forwards[6006]}
	n.mu.Unlock()
	for _, allow := range allows {
		assert.True(t, allow("user"))
		assert.False(t, allow("tagged"))
		assert.False(t, allow("stranger"))
		assert.False(t, allow("unknown"), "the CLI's node is not a user")
	}

	// A new list of logins and ports takes effect.
	s.AllowedLogins, s.ForwardPorts = nil, []int{9000}
	configure(t, c, s)
	require.Eventually(t, func() bool {
		_, ssh, ports := n.services()
		return ssh == 1 && slices.Equal(ports, []int{9000})
	}, wait, tick)
	for _, allow := range allows {
		assert.False(t, allow("user"))
	}
}

func TestSSHHostKeyIsTheSessions(t *testing.T) {
	a, b := crypt.SessionDomain(crypt.Key{1}, "demo"), crypt.SessionDomain(crypt.Key{1}, "other")
	public := func(d crypt.Domain) []byte {
		key, err := hostKey(d)
		require.NoError(t, err)
		assert.Equal(t, gossh.KeyAlgoED25519, key.PublicKey().Type())
		return key.PublicKey().Marshal()
	}
	assert.Equal(t, public(a), public(a))
	assert.NotEqual(t, public(a), public(b))
}

// startJob starts a shell script and waits until it has written "ready".
func startJob(t *testing.T, c *Client, script string, stopTimeout time.Duration) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, c.StartJob(t.Context(), job.Spec{
		Command: []string{"sh", "-c", script}, Dir: dir, StopTimeout: stopTimeout,
	}))
	// Whatever is left is told to leave.
	t.Cleanup(func() {
		assert.NoError(t, os.WriteFile(filepath.Join(dir, "quit"), nil, 0o600))
		assert.Eventually(t, func() bool {
			_, err := os.Stat(filepath.Join(dir, "gone"))
			return err == nil
		}, wait, tick)
	})
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "ready"))
		return err == nil
	}, wait, tick)
	return dir
}

const (
	// Each runs until a file called quit appears.
	savingJob   = `trap 'touch saved gone; exit 0' TERM; touch ready; while [ ! -e quit ]; do sleep 0.02 & wait $!; done; touch gone`
	stubbornJob = `trap '' TERM; touch ready; while [ ! -e quit ]; do sleep 0.02; done; touch gone`
)

func TestStopJobViaAPI(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))

	was, err := c.StopJob(t.Context())
	require.NoError(t, err)
	assert.False(t, was, "nothing to stop")

	dir := startJob(t, c, savingJob, 0)
	was, err = c.StopJob(t.Context())
	require.NoError(t, err)
	assert.True(t, was)
	assert.FileExists(t, filepath.Join(dir, "saved"))
	st := waitState(t, c, "ready")
	assert.Equal(t, "exited", st.Job.State)

	startJob(t, c, stubbornJob, 200*time.Millisecond)
	was, err = c.StopJob(t.Context())
	require.ErrorIs(t, err, job.ErrStopTimeout)
	assert.True(t, was)
	st = waitState(t, c, "ready")
	assert.Equal(t, "running", st.Job.State)
	require.NotNil(t, st.Stop)
	assert.ErrorIs(t, st.Stop.Error.Err(), job.ErrStopTimeout)
	assert.Nil(t, st.Error)
}

func TestSecondOperationRefused(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	dir := startJob(t, c, stubbornJob, time.Minute)

	// A snapshot while a job runs is allowed.
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")

	require.Equal(t, http.StatusAccepted, status(t, c, "POST", "/v1/job/stop", ""))
	st := waitState(t, c, "stopping")
	assert.Nil(t, st.Stop, "no result while it runs")
	for _, path := range []string{"/v1/restore", "/v1/snapshot", "/v1/job/stop", "/v1/job/resume"} {
		body := ""
		if path == "/v1/restore" {
			body = `{"id":"` + someRef.ID + `","digest":"` + someRef.Digest + `"}`
		}
		assert.Equal(t, http.StatusConflict, status(t, c, "POST", path, body), path)
	}
	assert.ErrorContains(t, c.StartJob(t.Context(), job.Spec{Command: []string{"true"}, Dir: dir}), "409")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "quit"), nil, 0o600))
	waitState(t, c, "ready")
}

func TestRestoreRefusedWhileAJobRuns(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	h.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")
	require.NoError(t, os.Remove(filepath.Join(h.root, "work/a")))
	dir := startJob(t, c, stubbornJob, time.Minute)

	err := c.Restore(t.Context(), newest(t, h))
	require.ErrorContains(t, err, "409")
	assert.ErrorContains(t, err, "job is already running")
	assert.Equal(t, "ready", waitState(t, c, "ready").State)
	assert.NoFileExists(t, filepath.Join(h.root, "work/a"))

	require.NoError(t, os.WriteFile(filepath.Join(dir, "quit"), nil, 0o600))
	require.Eventually(t, func() bool { return h.s.jobs.Status().State == "exited" }, wait, tick)
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	waitState(t, c, "ready")
	assert.Equal(t, "a", h.read("work/a"))
}

func TestErrorKindsSurviveTheAPI(t *testing.T) {
	for _, target := range []error{store.ErrStorageLimit, store.ErrNoSpace, job.ErrStopTimeout, job.ErrNotSaved, snapshot.ErrNoSnapshot, envdiff.ErrBusy, job.ErrRunning, job.ErrNoJob, ErrBusy, ErrNotConfigured} {
		data, err := json.Marshal((&Server{}).failure(errors.Join(errors.New("while testing"), target)))
		require.NoError(t, err)
		var f Failure
		require.NoError(t, json.Unmarshal(data, &f))
		assert.ErrorIs(t, f.Err(), target)
		assert.ErrorContains(t, f.Err(), "while testing")
	}

	h := newHarness(t)
	c := h.serve(allowAll)
	s := newSettings(t)
	configure(t, c, s)

	// In the status of an operation.
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, someRef.ID)

	s.Replicas[0].LimitGB = 1e-6
	configure(t, c, s)
	h.put("work/big", strings.Repeat("x", 1<<16))
	require.NoError(t, c.Snapshot(t.Context()))
	_, err = c.WaitState(t.Context(), "ready", wait)
	require.ErrorIs(t, err, store.ErrStorageLimit)

	// A new operation clears the last error.
	s.Replicas[0].LimitGB = 0
	configure(t, c, s)
	require.NoError(t, c.Snapshot(t.Context()))
	st := waitState(t, c, "ready")
	assert.Nil(t, st.Error)

	// In a refusal: the saved job cannot take the place of a folder.
	jobs := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(jobs, "job.json", "x"), 0o700))
	h.s.jobs = job.New(jobs)
	err = c.StartJob(t.Context(), job.Spec{Command: []string{"true"}, Dir: t.TempDir()})
	require.ErrorIs(t, err, job.ErrNotSaved)
	require.Eventually(t, func() bool { return h.s.jobs.Status().State == "exited" }, wait, tick)
}

func TestResumeJobViaAPI(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	require.ErrorContains(t, c.ResumeJob(t.Context()), "no saved job")

	dir := t.TempDir()
	require.NoError(t, c.StartJob(t.Context(), job.Spec{Command: []string{"sh", "-c", "echo >>runs"}, Dir: dir}))
	require.Eventually(t, func() bool { return h.s.jobs.Status().State == "exited" }, wait, tick)
	require.NoError(t, c.ResumeJob(t.Context()))
	require.Eventually(t, func() bool {
		data, _ := os.ReadFile(filepath.Join(dir, "runs"))
		return string(data) == "\n\n"
	}, wait, tick)
}

func TestClaudeRetention(t *testing.T) {
	const path = "root/.claude/settings.json"
	for name, test := range map[string]struct{ before, want string }{
		"no file":       {"", `{"cleanupPeriodDays":3650}`},
		"other keys":    {`{"model":"x","n":12345678901234567890}`, `{"cleanupPeriodDays":3650,"model":"x","n":12345678901234567890}`},
		"already set":   {`{"cleanupPeriodDays":7}`, ""},
		"not JSON":      {`{"model":`, ""},
		"not an object": {`null`, ""},
		"an array":      {`[1]`, ""},
	} {
		h := newHarness(t)
		if test.before != "" {
			h.put(path, test.before)
		}
		require.NoError(t, EnsureClaudeRetention(h.root), name)
		if test.want == "" {
			assert.Equal(t, test.before, h.read(path), "%s: bytes unchanged", name)
			continue
		}
		assert.JSONEq(t, test.want, h.read(path), name)
		assert.Contains(t, h.read(path), "3650", name)
	}

	// A linked file stays a link, and keeps its mode.
	h := newHarness(t)
	h.put("work/settings.json", `{}`)
	require.NoError(t, os.MkdirAll(filepath.Join(h.root, "root/.claude"), 0o700))
	require.NoError(t, os.Symlink("../../work/settings.json", filepath.Join(h.root, path)))
	require.NoError(t, EnsureClaudeRetention(h.root))
	_, err := os.Readlink(filepath.Join(h.root, path))
	require.NoError(t, err)
	assert.Contains(t, h.read("work/settings.json"), "3650")
	info, err := os.Stat(filepath.Join(h.root, "work/settings.json"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o644), info.Mode().Perm())
}

func TestClaudeRetentionOnConfigureOnlyForANewSession(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	s := settings(t)
	configure(t, c, s)
	assert.NoDirExists(t, filepath.Join(h.root, "root"), "a restore may have to make a link there")
	s.NewSession = true
	configure(t, c, s)
	assert.Contains(t, h.read("root/.claude/settings.json"), "3650")
}

func TestRekeyRestartsNode(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	configure(t, c, newSettings(t))
	dir := startJob(t, c, savingJob, 0)
	require.NoError(t, c.Promote(t.Context(), "satchel-moved"))
	first := h.node()

	info, err := os.Stat(h.s.socket)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	require.NoError(t, Rekey(t.Context(), h.s.socket, "tskey-second"))

	nodes := h.joins()
	require.Len(t, nodes, 2)
	second := nodes[1]
	assert.Equal(t, "tskey-second", second.key)
	assert.Equal(t, "satchel-moved", second.hostname)
	assert.True(t, first.isClosed())
	h.mu.Lock()
	assert.Empty(t, h.leftIn[1], "emptied before joining again")
	h.mu.Unlock()
	assert.FileExists(t, h.s.basePath, "the base is not node state")

	// The services of the old node have ended, and those of the new one run,
	// SSH and forwards because the agent was configured before.
	require.Eventually(t, func() bool {
		socks, ssh, ports := second.services()
		return socks == 1 && ssh == 1 && slices.Equal(ports, []int{8888})
	}, wait, tick)
	socks, ssh, ports := first.services()
	assert.Zero(t, socks+ssh+len(ports))

	assert.NoFileExists(t, filepath.Join(dir, "saved"), "the job was not disturbed")
	st := waitState(t, c, "idle")
	assert.Equal(t, "running", st.Job.State)
}

func TestFailedRekeyTakesAnotherKey(t *testing.T) {
	h := newHarness(t)
	h.run()
	h.mu.Lock()
	// Refused, and still refused when the agent tries again by itself.
	h.fail = []error{errors.New("join tailnet: key tskey-used refused"), errors.New("no")}
	h.mu.Unlock()

	err := Rekey(t.Context(), h.s.socket, "tskey-used")
	require.ErrorContains(t, err, "refused")
	assert.NotContains(t, err.Error(), "tskey-used")

	// The first join, the refused one and the agent's own retry.
	require.Eventually(t, func() bool { return len(h.joins()) >= 3 }, wait, tick)
	require.NoError(t, Rekey(t.Context(), h.s.socket, "tskey-good"))
	assert.True(t, h.serving())
	assert.Equal(t, "tskey-good", h.node().key)
}

func TestFirstJoinRetried(t *testing.T) {
	h := newHarness(t)
	h.fail = []error{errors.New("no network"), errors.New("no network")}
	h.run()
	assert.Len(t, h.joins(), 3)
	assert.Equal(t, "tskey-first", h.node().key)
}

func TestLeftoverSocketIsReplaced(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, os.WriteFile(h.s.socket, nil, 0o600))
	h.run()
	require.NoError(t, Rekey(t.Context(), h.s.socket, "tskey-second"))
}

func TestStopsCleanly(t *testing.T) {
	h := newHarness(t)
	h.run()
	configure(t, h.client(), settings(t))
	n := h.node()
	h.stop()
	assert.True(t, n.isClosed())
	socks, ssh, ports := n.services()
	assert.Zero(t, socks+ssh+len(ports))
}

func TestPromoteKeepsNode(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	configure(t, c, settings(t))
	n := h.node()

	for _, bad := range []string{"", "Upper", "a b", "a.b", "-a", strings.Repeat("a", 64)} {
		assert.ErrorContains(t, c.Promote(t.Context(), bad), "400", bad)
	}
	require.NoError(t, c.Promote(t.Context(), "satchel-final"))
	assert.Len(t, h.joins(), 1, "not started again")
	assert.False(t, n.isClosed())
	n.mu.Lock()
	assert.Equal(t, []string{"satchel-final"}, n.renames)
	n.mu.Unlock()
	assert.Equal(t, "satchel-final", waitState(t, c, "idle").Hostname)
	h.mu.Lock()
	defer h.mu.Unlock()
	assert.Equal(t, "satchel-final", h.dialled[len(h.dialled)-1])
}

func TestAuthKeyLeavesTheEnvironment(t *testing.T) {
	t.Setenv("SATCHEL_SESSION", "demo")
	t.Setenv("SATCHEL_HOSTNAME", "satchel-demo")
	t.Setenv("TS_AUTHKEY", "tskey-once")
	t.Setenv("SATCHEL_PROOF", string(testProof))
	opts, err := FromEnv()
	require.NoError(t, err)
	assert.Equal(t, Options{Session: "demo", Hostname: "satchel-demo", AuthKey: "tskey-once", Proof: testProof}, opts)
	for _, name := range []string{"TS_AUTHKEY", "SATCHEL_PROOF"} {
		_, there := os.LookupEnv(name)
		assert.False(t, there, name)
	}

	for name, value := range map[string]string{"SATCHEL_SESSION": "No/t", "SATCHEL_HOSTNAME": "", "SATCHEL_PROOF": "guess"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("SATCHEL_PROOF", string(testProof))
			t.Setenv(name, value)
			_, err := FromEnv()
			assert.ErrorContains(t, err, name)
		})
	}
}

func TestFactsViaAPI(t *testing.T) {
	h := newHarness(t)
	h.s.run = func(_ context.Context, args ...string) ([]byte, error) {
		switch {
		case args[0] == "python":
			return []byte("12.4\nsm_80 sm_90\n"), nil
		case len(args) > 1:
			return []byte("GPU X, 8.9\n"), nil
		}
		return []byte("CUDA Version: 12.6\n"), nil
	}
	h.s.cpuinfo = filepath.Join(t.TempDir(), "cpuinfo")
	require.NoError(t, os.WriteFile(h.s.cpuinfo, []byte("flags\t\t: avx avx2\n"), 0o600))
	c := h.serve(allowAll)

	facts, err := c.Facts(t.Context())
	require.NoError(t, err)
	assert.Equal(t, compat.Facts{GPUName: "GPU X", ComputeCap: 890, DriverCUDA: 12.6, ImageCUDA: 12.4,
		TorchArchs: []string{"sm_80", "sm_90"}, CPUFlags: []string{"avx", "avx2"}}, facts)
}

func TestCommandsDoNotSeeAgentSecrets(t *testing.T) {
	t.Setenv("SATCHEL_SESSION", "demo")
	t.Setenv("TS_AUTH_KEY", "tskey-x")
	t.Setenv("ORDINARY", "kept")
	out, err := runCommand(t.Context(), "env")
	require.NoError(t, err)
	assert.Contains(t, string(out), "ORDINARY=kept")
	assert.NotContains(t, string(out), "SATCHEL_SESSION")
	assert.NotContains(t, string(out), "tskey-x")
}

// Copies of a session are told apart by the holder each was configured for, also
// after a restart.
func TestStatusNamesTheHolderAcrossARestart(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	set := settings(t)
	set.Holder = "vast:7"
	configure(t, c, set)
	st, err := c.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "vast:7", st.Holder)

	again := New(Options{Session: "demo", Hostname: "satchel-demo"}, nil)
	again.statePath = h.s.statePath
	require.NoError(t, again.loadSession())
	assert.Equal(t, "vast:7", again.status().Holder)
}

func TestAnInterruptedWaitDoesNotBlameThePoll(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	c := answers(t, 1000, func(http.ResponseWriter, *http.Request) {})
	time.AfterFunc(100*time.Millisecond, cancel)
	_, err := c.WaitState(ctx, "idle", time.Minute)
	require.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "interrupted")
	assert.NotContains(t, err.Error(), "last failure")
}
