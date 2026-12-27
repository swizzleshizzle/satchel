package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/job"
	"satchel/internal/proof"
)

// peers is a network with several peers, each a function that dials it. Every
// name stands for all of them.
type peers struct {
	order   []string
	dials   map[string]func(ctx context.Context) (net.Conn, error)
	devices map[string]string // "" for the peer's own name
	lookErr error
}

func (p peers) LookupSession(context.Context, string) ([]string, error) { return p.order, p.lookErr }
func (p peers) DialSession(ctx context.Context, peer, _ string) (net.Conn, string, error) {
	conn, err := p.dials[peer](ctx)
	if p.devices[peer] != "" {
		peer = p.devices[peer]
	}
	return conn, peer, err
}

// impostor answers every request as an agent that is ready would, but for the
// proof, for which it asks answer. It notes the paths of what it was sent.
type impostor struct {
	answer func(nonce []byte) []byte

	mu   sync.Mutex
	sent []string
}

func (i *impostor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	i.mu.Lock()
	i.sent = append(i.sent, r.URL.Path)
	i.mu.Unlock()
	if r.URL.Path == provePath {
		var req proofRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		writeReply(w, http.StatusOK, proofReply{i.answer(req.Nonce)})
		return
	}
	io.WriteString(w, `{"state":"idle","holder":"local","job":{"State":"none"},"files":[]}`)
}

// everything makes each request that a client can make.
func everything(ctx context.Context, c *Client, s Settings) map[string]error {
	_, status := c.Status(ctx)
	_, waited := c.WaitState(ctx, "idle", 5*tick)
	_, fetched := c.FetchSecrets(ctx)
	_, facts := c.Facts(ctx)
	short, cancel := context.WithTimeout(ctx, 5*tick)
	defer cancel()
	_, stopped := c.StopJob(short)
	return map[string]error{
		"status": status, "wait": waited, "fetch": fetched, "facts": facts, "stop": stopped,
		"configure": c.Configure(ctx, s), "secrets": c.PushSecrets(ctx, []SecretFile{{Path: "/a", Data: []byte("b")}}),
		"restore": c.Restore(ctx, someRef), "snapshot": c.Snapshot(ctx), "resume": c.ResumeJob(ctx),
		"start":   c.StartJob(ctx, job.Spec{Command: []string{"a"}}),
		"promote": c.Promote(ctx, "satchel-demo"),
	}
}

func TestNothingIsSaidToAnUnprovenAgent(t *testing.T) {
	real := newHarness(t)
	genuine := real.serve(allowAll)
	for what, answer := range map[string]func(nonce []byte) []byte{
		"no proof":     func([]byte) []byte { return nil },
		"wrong secret": func(n []byte) []byte { a, _ := proof.New().Answer(n, "100.64.0.6"); return a },
		// The real agent, asked by the impostor, answers for its own address.
		"relayed": func(n []byte) []byte {
			conn, _, err := genuine.net.DialSession(context.Background(), testPeer, controlPort)
			if err != nil {
				return nil
			}
			var reply proofReply
			err = ask(context.Background(), conn, wait, http.MethodPost, provePath, asJSON(proofRequest{n}), &reply, maxProofReply)
			assert.NoError(t, err)
			assert.Len(t, reply.Proof, 32)
			return reply.Proof
		},
	} {
		t.Run(what, func(t *testing.T) {
			i := &impostor{answer: answer}
			srv := startAPI(t, i)
			c := newTestClient(peers{order: []string{"100.64.0.6"},
				dials: map[string]func(context.Context) (net.Conn, error){"100.64.0.6": at(srv).dial}})
			for call, err := range everything(t.Context(), c, settings(t)) {
				if call == "stop" || call == "wait" {
					// These ask until their time is up, which may be what they say.
					assert.Error(t, err)
					continue
				}
				assert.ErrorContains(t, err, "has not proved to be the agent", call)
				assert.Zero(t, Answer(err), "%s: it is no agent's answer", call)
				assert.NotContains(t, err.Error(), string(testProof))
			}
			i.mu.Lock()
			defer i.mu.Unlock()
			for _, path := range i.sent {
				assert.Equal(t, provePath, path)
			}
		})
	}
}

func TestTheProvenAgentIsFoundBesideAnImpostor(t *testing.T) {
	h := newHarness(t)
	h.serve(allowAll)
	i := &impostor{answer: func(n []byte) []byte { return n }}
	fake, real := at(startAPI(t, i)), at(startAPI(t, h.s.handler(allowAll)))
	c := newTestClient(peers{order: []string{"100.64.0.6", testPeer},
		dials: map[string]func(context.Context) (net.Conn, error){"100.64.0.6": fake.dial, testPeer: real.dial}})
	configure(t, c, settings(t))
	assert.NotNil(t, h.s.configured())
	assert.Equal(t, []string{provePath}, i.sent)
}

// The address can go to another device between the proof and the request.
func TestADeviceProvesItselfNotItsAddress(t *testing.T) {
	h := newHarness(t)
	h.serve(allowAll)
	real := at(startAPI(t, h.s.handler(allowAll)))
	devices := map[string]string{testPeer: "n1"}
	i := &impostor{answer: func([]byte) []byte { return nil }}
	fake := at(startAPI(t, i))
	dials := map[string]func(context.Context) (net.Conn, error){testPeer: real.dial}
	c := newTestClient(peers{order: []string{testPeer}, dials: dials, devices: devices})
	_, err := c.Status(t.Context())
	require.NoError(t, err)

	devices[testPeer], dials[testPeer] = "n2", fake.dial
	assert.ErrorContains(t, c.Configure(t.Context(), settings(t)), "has not proved")
	assert.Equal(t, []string{provePath}, i.sent)
}

func TestProvesOnceForEachClient(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, h.s.load())
	var asked []string
	api := h.s.handler(allowAll)
	c := newTestClient(at(startAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.Path)
		api.ServeHTTP(w, r)
	}))))
	for range 3 {
		_, err := c.Status(t.Context())
		require.NoError(t, err)
	}
	assert.Equal(t, []string{provePath, "/v1/status", "/v1/status", "/v1/status"}, asked)
}

func TestAnOlderAgentIsRefusedClearly(t *testing.T) {
	c := newTestClient(at(startAPI(t, http.NotFoundHandler())))
	_, err := c.Status(t.Context())
	assert.ErrorContains(t, err, "older satchel")
	assert.Zero(t, Answer(err))
}

func TestAnAddressOutsideTheTailnetIsNotDialled(t *testing.T) {
	c := newTestClient(peers{lookErr: errors.New("it has no address in the tailnet")})
	for call, err := range everything(t.Context(), c, settings(t)) {
		if call == "stop" || call == "wait" {
			continue
		}
		assert.ErrorContains(t, err, "no address in the tailnet", call)
	}
}

type unknown struct{}

func (unknown) Secrets() (map[string]proof.Secret, error) { return nil, proof.ErrUnknown }
func (unknown) Proven(string, string) error               { return nil }

func TestWaitDoesNotGoOnForAnAgentThatIsNotKnown(t *testing.T) {
	i := &impostor{}
	c := NewClient(at(startAPI(t, i)), unknown{}, "satchel-demo")
	_, err := c.WaitState(t.Context(), "idle", wait)
	assert.ErrorIs(t, err, proof.ErrUnknown)
	assert.NotErrorIs(t, err, context.DeadlineExceeded)
	assert.Empty(t, i.sent)
}

func TestProofNeedsAWholeQuestion(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	assert.Equal(t, http.StatusBadRequest, status(t, c, "POST", provePath, `{"nonce":"c2hvcnQ="}`))
	assert.Equal(t, http.StatusBadRequest, status(t, c, "POST", provePath, "junk"))

	// Without the address it arrived at there is nothing safe to answer.
	r, err := http.NewRequest(http.MethodPost, provePath, asJSON(proofRequest{make([]byte, 32)}))
	require.NoError(t, err)
	w := &recorder{}
	h.s.handler(allowAll).ServeHTTP(w, r)
	assert.Equal(t, http.StatusBadRequest, w.code)
	assert.NotContains(t, w.String(), `"proof"`)
}

type recorder struct {
	strings.Builder
	code int
}

func (r *recorder) Header() http.Header  { return http.Header{} }
func (r *recorder) WriteHeader(code int) { r.code = code }

// The container is started again with the same environment, and a new key gives
// its node a new address.
func TestProofSurvivesRestartAndRekey(t *testing.T) {
	h := newHarness(t)
	h.put("etc/os", "x")
	h.run()
	c := h.client()
	configure(t, c, settings(t))
	require.NoError(t, Rekey(t.Context(), h.s.socket, "tskey-second"))
	_, err := c.WaitState(t.Context(), "idle", wait)
	require.NoError(t, err)
	h.stop()

	again := newHarness(t)
	again.s.Root, again.s.statePath, again.s.basePath = h.root, h.s.statePath, h.s.basePath
	again.run()
	_, err = again.client().WaitState(t.Context(), "idle", wait)
	require.NoError(t, err)
}

func TestTheProofSecretStaysWithTheAgent(t *testing.T) {
	var logged strings.Builder
	log.SetOutput(&logged)
	defer log.SetOutput(io.Discard)
	t.Setenv(proof.Env, string(testProof))
	assert.NotContains(t, strings.Join(childEnv(os.Environ()), "\n"), string(testProof))

	h := newHarness(t)
	h.mu.Lock()
	h.fail = []error{errors.New("refused " + string(testProof))}
	h.mu.Unlock()
	h.run()
	c := h.client()
	configure(t, c, settings(t))
	h.stop()
	assert.Contains(t, logged.String(), "refused [redacted]")
	assert.NotContains(t, logged.String(), string(testProof))
	require.NoError(t, filepath.WalkDir(filepath.Dir(h.s.statePath), func(p string, e os.DirEntry, err error) error {
		if err == nil && !e.IsDir() {
			data, readErr := os.ReadFile(p)
			require.NoError(t, readErr)
			assert.NotContains(t, string(data), string(testProof), p)
		}
		return err
	}))
	assert.NotContains(t, h.s.failure(errors.New("x "+string(testProof))).Message, string(testProof))
}

// unnotable is home with a full disk.
type unnotable struct{ knows }

func (unnotable) Proven(string, string) error { return errors.New("no space left on device") }

func TestAProofThatCannotBeNotedIsNotCalledAWrongOne(t *testing.T) {
	h := newHarness(t)
	h.serve(allowAll)
	c := NewClient(at(startAPI(t, h.s.handler(allowAll))), unnotable{knows(testProof)}, "satchel-demo")
	err := c.Configure(t.Context(), settings(t))
	assert.ErrorContains(t, err, "proved itself, but that could not be noted")
	assert.ErrorContains(t, err, "no space left on device")
	assert.NotContains(t, err.Error(), "has not proved")
	assert.Nil(t, h.s.configured())
}

// A refusal that nothing will change must not be waited on while a machine bills.
func TestAWaitEndsWithARefusalThatStays(t *testing.T) {
	refusing := func(code int) func(context.Context) (net.Conn, error) {
		return at(startAPI(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeReply(w, code, Failure{Message: "no"})
		}))).dial
	}
	silent := func(context.Context) (net.Conn, error) { return nil, errors.New("no route") }
	no, older, busy := refusing(http.StatusForbidden), refusing(http.StatusNotFound), refusing(http.StatusServiceUnavailable)
	for what, c := range map[string]struct {
		first, second func(context.Context) (net.Conn, error)
		devices       map[string]string
		ends          bool
	}{
		"not allowed":              {first: no, ends: true},
		"an older agent":           {first: older, ends: true},
		"at both of its addresses": {first: no, second: no, devices: map[string]string{"a": "n1", "b": "n1"}, ends: true},
		"it could not tell":        {first: busy},
		// The other one may be the agent, which is still coming up.
		"beside another device":        {first: no, second: no, devices: map[string]string{"a": "n1", "b": "n2"}},
		"beside one that is not heard": {first: no, second: silent, devices: map[string]string{"a": "n1", "b": "n1"}},
	} {
		t.Run(what, func(t *testing.T) {
			p := peers{order: []string{"a"}, dials: map[string]func(context.Context) (net.Conn, error){"a": c.first}, devices: c.devices}
			if c.second != nil {
				p.order, p.dials["b"] = append(p.order, "b"), c.second
			}
			cl := newTestClient(p)
			cl.refusedFor = 10 * tick
			timeout := 60 * tick
			if c.ends {
				timeout = wait
			}
			_, err := cl.WaitState(t.Context(), "idle", timeout)
			require.Error(t, err)
			assert.Equal(t, c.ends, !errors.Is(err, context.DeadlineExceeded), "%v", err)
			// The last poll may have been cut short by the end of the wait.
			if c.ends {
				assert.ErrorContains(t, err, "has not proved")
			}
		})
	}
}

// Each time from another device, it is not the same refusal.
func TestARefusalFromAnotherDeviceIsANewOne(t *testing.T) {
	n := 0
	devices := map[string]string{}
	srv := at(startAPI(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeReply(w, http.StatusForbidden, Failure{Message: "no"})
	})))
	cl := newTestClient(peers{order: []string{"a"}, devices: devices, dials: map[string]func(context.Context) (net.Conn, error){
		"a": func(ctx context.Context) (net.Conn, error) {
			n++
			devices["a"] = fmt.Sprint("n", n)
			return srv.dial(ctx)
		}}})
	cl.refusedFor = 10 * tick
	_, err := cl.WaitState(t.Context(), "idle", 60*tick)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

// localAt is a listener whose connections say that they arrived at local, as those
// of a tailnet node say its address.
type localAt struct {
	net.Listener
	local net.Addr
}

type localConn struct {
	net.Conn
	local net.Addr
}

func (l localAt) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	return localConn{conn, l.local}, err
}

func (c localConn) LocalAddr() net.Addr { return c.local }

// Both ends have to call the address the same, or no agent could prove itself. The
// peers are as mesh.LookupSession returns them, which its own test shows.
func TestProofUnderTheAddressesOfATailnet(t *testing.T) {
	for peer, arrived := range map[string]string{
		"100.64.0.1": "100.64.0.1:7777", "fd7a:115c:a1e0::1": "[fd7a:115c:a1e0:0::1]:7777",
	} {
		h := newHarness(t)
		require.NoError(t, h.s.load())
		srv := httptest.NewUnstartedServer(h.s.handler(allowAll))
		srv.Config.ConnContext = arrivedAt(&fakeNode{})
		srv.Listener = localAt{srv.Listener, net.TCPAddrFromAddrPort(netip.MustParseAddrPort(arrived))}
		srv.Start()
		t.Cleanup(srv.Close)
		c := newTestClient(peers{order: []string{peer}, dials: map[string]func(context.Context) (net.Conn, error){peer: at(srv).dial}})
		_, err := c.Status(t.Context())
		assert.NoError(t, err, peer)
	}
}
