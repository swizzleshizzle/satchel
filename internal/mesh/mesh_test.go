package mesh

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/envknob"
	"tailscale.com/logtail"
	"tailscale.com/tailcfg"

	"satchel/internal/config"
	"satchel/internal/network"
)

const wait = 5 * time.Second

func testAPI(t *testing.T, h http.HandlerFunc) *API {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &API{BaseURL: srv.URL, Tailnet: "-", HTTP: srv.Client()}
}

func TestMintKeyRequestShape(t *testing.T) {
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/api/v2/tailnet/-/keys", r.URL.Path)
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.JSONEq(t, `{"capabilities":{"devices":{"create":{"reusable":false,"ephemeral":true,
			"preauthorized":true,"tags":["tag:satchel"]}}},"expirySeconds":1800}`, string(body))
		io.WriteString(w, `{"key":"tskey-x"}`)
	})
	key, err := a.MintKey(t.Context(), []string{"tag:satchel"}, 30*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, "tskey-x", key)
}

// With the other's tag, a rented machine could control every agent.
func TestKeysCarryTheTagOfWhoTheyAreFor(t *testing.T) {
	var body string
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		body = string(data)
		io.WriteString(w, `{"key":"tskey-x"}`)
	})
	for tag, mint := range map[string]func(context.Context, time.Duration) (string, error){
		"tag:satchel": a.SessionKey, "tag:satchel-cli": a.HomeKey,
	} {
		_, err := mint(t.Context(), 10*time.Minute)
		require.NoError(t, err)
		assert.Contains(t, body, `"tags":["`+tag+`"]`)
		assert.Contains(t, body, `"expirySeconds":600`)
	}
}

func TestMintKeyRejectsBadInput(t *testing.T) {
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) { t.Error("request sent") })
	// Tailscale reads an expiry of 0 as 90 days, and a key that lives long is
	// worth stealing.
	for _, ttl := range []time.Duration{-time.Minute, 0, 500 * time.Millisecond, 30*time.Minute + time.Second, 24 * time.Hour} {
		_, err := a.MintKey(t.Context(), []string{"tag:satchel"}, ttl)
		assert.Error(t, err, ttl)
	}
	_, err := a.MintKey(t.Context(), nil, time.Minute)
	assert.Error(t, err)
}

func TestDeleteDeviceRejectsEmptyHostname(t *testing.T) {
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) { t.Error("request sent") })
	assert.Error(t, a.DeleteDeviceByHostname(t.Context(), ""))
}

func TestAPIEscapesPathSegments(t *testing.T) {
	var paths []string
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.EscapedPath())
		if r.Method == http.MethodGet {
			io.WriteString(w, `{"devices":[{"nodeId":"a/b?c","hostname":"h","tags":["tag:satchel"]}]}`)
		}
	})
	a.Tailnet = "a/b"
	require.NoError(t, a.DeleteDeviceByHostname(t.Context(), "h"))
	assert.Equal(t, []string{"/api/v2/tailnet/a%2Fb/devices", "/api/v2/device/a%2Fb%3Fc"}, paths)
}

func TestAPIErrorsCarryMessageButNoSecrets(t *testing.T) {
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"message":"not allowed for tskey-auth-SECRET123-abc","detail":"RAWBODY"}`)
	})
	_, err := a.MintKey(t.Context(), []string{"tag:satchel"}, 30*time.Minute)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "403 Forbidden")
	assert.Contains(t, err.Error(), "not allowed for")
	assert.NotContains(t, err.Error(), "SECRET123")
	assert.NotContains(t, err.Error(), "RAWBODY")
}

func TestNewAPIUsesClientCredentials(t *testing.T) {
	var mu sync.Mutex
	tokens := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/oauth/token" {
			mu.Lock()
			tokens++
			mu.Unlock()
			assert.Equal(t, "my-id", r.FormValue("client_id"))
			assert.Equal(t, "my-secret", r.FormValue("client_secret"))
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"access_token":"tok","token_type":"Bearer","expires_in":3600}`)
			return
		}
		assert.Equal(t, "Bearer tok", r.Header.Get("Authorization"))
		io.WriteString(w, `{"key":"k"}`)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(t.Context())
	a := NewAPI(ctx, config.TailscaleConfig{OAuthClientID: "my-id", OAuthClientSecret: "my-secret"})
	// The token source must not depend on NewAPI's context staying alive.
	cancel()
	assert.Equal(t, "https://api.tailscale.com", a.BaseURL)
	assert.Equal(t, "-", a.Tailnet)
	a.BaseURL = srv.URL
	for range 2 {
		_, err := a.MintKey(t.Context(), []string{"tag:satchel"}, 30*time.Minute)
		require.NoError(t, err)
	}
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, tokens)
}

func TestOAuthErrorHasNoSecrets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		io.WriteString(w, `{"message":"bad secret my-secret","echo":"RAWBODY my-secret"}`)
	}))
	t.Cleanup(srv.Close)
	a := NewAPI(t.Context(), config.TailscaleConfig{OAuthClientID: "my-id", OAuthClientSecret: "my-secret"})
	a.BaseURL = srv.URL
	err := a.DeleteDeviceByHostname(t.Context(), "h")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401 Unauthorized")
	assert.Contains(t, err.Error(), "bad secret")
	assert.NotContains(t, err.Error(), "my-secret")
	assert.NotContains(t, err.Error(), "RAWBODY")
}

func TestDeleteDeviceByHostname(t *testing.T) {
	tagged := `{"id":"1","nodeId":"n1","hostname":"sess-a","name":"sess-a.example.ts.net","tags":["tag:satchel"]},
		{"id":"2","nodeId":"n2","hostname":"sess-b","name":"sess-b.example.ts.net","tags":["tag:satchel"]}`
	// A machine of the user's own, one of them carrying the CLI's tag.
	own := `,{"id":"3","nodeId":"n3","hostname":"laptop","name":"laptop.example.ts.net"},
		{"id":"4","nodeId":"n4","hostname":"cli","name":"cli.example.ts.net","tags":["tag:satchel-cli"]},
		{"id":"5","nodeId":"n5","hostname":"sess-a","name":"sess-a-1.example.ts.net"}`

	run := func(t *testing.T, devices, hostname string) ([]string, error) {
		var deleted []string
		a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				assert.Equal(t, "/api/v2/tailnet/-/devices", r.URL.Path)
				io.WriteString(w, `{"devices":[`+devices+`]}`)
				return
			}
			assert.Equal(t, http.MethodDelete, r.Method)
			deleted = append(deleted, r.URL.Path)
		})
		err := a.DeleteDeviceByHostname(t.Context(), hostname)
		return deleted, err
	}

	t.Run("deletes only the match", func(t *testing.T) {
		deleted, err := run(t, tagged, "sess-a")
		require.NoError(t, err)
		assert.Equal(t, []string{"/api/v2/device/n1"}, deleted)
	})
	t.Run("absent", func(t *testing.T) {
		deleted, err := run(t, tagged, "sess")
		require.NoError(t, err)
		assert.Empty(t, deleted)
	})
	for _, host := range []string{"laptop", "cli"} {
		t.Run("untagged "+host, func(t *testing.T) {
			deleted, err := run(t, tagged+own, host)
			require.ErrorContains(t, err, host+".example.ts.net")
			assert.Empty(t, deleted)
		})
	}
	t.Run("tagged and untagged share a hostname", func(t *testing.T) {
		deleted, err := run(t, tagged+own, "sess-a")
		require.ErrorContains(t, err, "sess-a-1.example.ts.net")
		assert.Equal(t, []string{"/api/v2/device/n1"}, deleted)
	})
}

func TestSessionDevicesAreThoseWithTheTag(t *testing.T) {
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/v2/tailnet/-/devices", r.URL.Path)
		io.WriteString(w, `{"devices":[
			{"id":"1","nodeId":"n1","hostname":"a","name":"a.example.ts.net","tags":["tag:x","tag:satchel"]},
			{"id":"2","nodeId":"n2","hostname":"b","tags":["tag:satchel-cli"]},{"id":"3","nodeId":"n3","hostname":"laptop"}]}`)
	})
	got, err := a.SessionDevices(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []network.Device{{ID: "n1", Name: "a.example.ts.net", Hostname: "a"}}, got)
}

func TestDeleteDeviceByID(t *testing.T) {
	for what, c := range map[string]struct {
		get, del int
		tags     string
		want     []string
		fails    bool
	}{
		"a session's":           {200, 200, `"tag:satchel"`, []string{"GET", "DELETE"}, false},
		"gone":                  {404, 0, ``, []string{"GET"}, false},
		"gone meanwhile":        {200, 404, `"tag:satchel"`, []string{"GET", "DELETE"}, false},
		"the CLI's":             {200, 200, `"tag:satchel-cli"`, []string{"GET"}, false},
		"the user's":            {200, 200, ``, []string{"GET"}, false},
		"not to be looked at":   {403, 0, ``, []string{"GET"}, true},
		"not to be deleted":     {200, 403, `"tag:satchel"`, []string{"GET", "DELETE"}, true},
		"tailscale has trouble": {500, 0, ``, []string{"GET"}, true},
	} {
		t.Run(what, func(t *testing.T) {
			var asked []string
			a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
				asked = append(asked, r.Method)
				assert.Equal(t, "/api/v2/device/n1", r.URL.Path)
				if r.Method == http.MethodDelete {
					w.WriteHeader(c.del)
					return
				}
				w.WriteHeader(c.get)
				io.WriteString(w, `{"nodeId":"n1","hostname":"renamed","tags":[`+c.tags+`]}`)
			})
			assert.Equal(t, c.fails, a.DeleteDevice(t.Context(), "n1") != nil)
			assert.Equal(t, c.want, asked)
		})
	}
	a := testAPI(t, func(http.ResponseWriter, *http.Request) { t.Error("request sent") })
	assert.Error(t, a.DeleteDevice(t.Context(), ""))
}

func TestDeleteDeviceAlreadyGone(t *testing.T) {
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			io.WriteString(w, `{"devices":[{"id":"1","hostname":"h","tags":["tag:satchel"]}]}`)
			return
		}
		assert.Equal(t, "/api/v2/device/1", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	})
	assert.NoError(t, a.DeleteDeviceByHostname(t.Context(), "h"))
}

func TestVouch(t *testing.T) {
	for name, tc := range map[string]struct {
		peer Peer
		want network.Peer
	}{
		"home":                    {Peer{Tags: []string{"tag:satchel-cli"}}, network.Peer{Home: true}},
		"home, with a login":      {Peer{Login: "you@example.com", Tags: []string{"tag:satchel-cli"}}, network.Peer{Home: true}},
		"a session":               {Peer{Tags: []string{"tag:satchel"}}, network.Peer{}},
		"a session, with a login": {Peer{Login: "you@example.com", Tags: []string{"tag:satchel"}}, network.Peer{}},
		"a user's device":         {Peer{Login: "you@example.com"}, network.Peer{Login: "you@example.com"}},
		"unknown":                 {Peer{}, network.Peer{}},
	} {
		assert.Equal(t, tc.want, vouch(tc.peer), name)
	}
}

func TestWhoIsFailsClosed(t *testing.T) {
	for name, tc := range map[string]struct {
		resp *apitype.WhoIsResponse
		err  error
		want Peer
		fail bool
	}{
		"error":      {err: errors.New("boom"), fail: true},
		"nothing":    {fail: true},
		"no node":    {resp: &apitype.WhoIsResponse{UserProfile: &tailcfg.UserProfile{LoginName: "you@example.com"}}, fail: true},
		"no profile": {resp: &apitype.WhoIsResponse{Node: &tailcfg.Node{}}, fail: true},
		"user": {
			resp: &apitype.WhoIsResponse{Node: &tailcfg.Node{}, UserProfile: &tailcfg.UserProfile{LoginName: "you@example.com"}},
			want: Peer{Login: "you@example.com"},
		},
		"tagged": {
			resp: &apitype.WhoIsResponse{Node: &tailcfg.Node{Tags: []string{"tag:x"}}, UserProfile: &tailcfg.UserProfile{LoginName: "tagged-devices"}},
			want: Peer{Tags: []string{"tag:x"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := &Node{whois: func(context.Context, string) (*apitype.WhoIsResponse, error) { return tc.resp, tc.err }}
			p, err := n.WhoIs(t.Context(), "100.64.0.1:5")
			assert.Equal(t, tc.fail, err != nil)
			assert.Equal(t, tc.want, p)
		})
	}
}

func TestDialSplitsTailnetAndDirect(t *testing.T) {
	var got []string
	record := func(kind string) dialFunc {
		return func(_ context.Context, _, addr string) (net.Conn, error) {
			got = append(got, kind+" "+addr)
			if addr == "[2001:db8::1]:80" {
				return nil, errors.New("unreachable")
			}
			return nil, nil
		}
	}
	lookup := func(_ context.Context, _, host string) ([]netip.Addr, error) {
		switch host {
		case "peer":
			return []netip.Addr{netip.MustParseAddr("100.64.1.2")}, nil
		case "site.example.com":
			return []netip.Addr{netip.MustParseAddr("2001:db8::1"), netip.MustParseAddr("192.0.2.7")}, nil
		}
		return nil, errors.New("no such host " + host)
	}
	dial := splitDial(lookup, record("tailnet"), record("direct"))
	for _, addr := range []string{
		"peer:22", "100.64.9.9:1", "[fd7a:115c:a1e0::5]:2", "192.0.2.1:443",
		"localhost:8888", "127.0.0.1:6006", "site.example.com:80",
	} {
		_, err := dial(t.Context(), "tcp", addr)
		require.NoError(t, err, addr)
	}
	assert.Equal(t, []string{
		"tailnet 100.64.1.2:22", "tailnet 100.64.9.9:1", "tailnet [fd7a:115c:a1e0::5]:2", "direct 192.0.2.1:443",
		"direct localhost:8888", "direct 127.0.0.1:6006", "direct [2001:db8::1]:80", "direct 192.0.2.7:80",
	}, got)
	_, err := dial(t.Context(), "tcp", "nowhere:1")
	assert.ErrorContains(t, err, "no such host")
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	return ln
}

// plainNode stands in for a tailnet node: it listens on localhost whatever
// address it is asked for.
func plainNode(ln net.Listener) *Node {
	return &Node{listen: func(string, string) (net.Listener, error) { return ln, nil }}
}

// run starts a blocking service and returns a function that cancels it and
// waits for it to return.
func run(t *testing.T, service func(context.Context) error) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- service(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				assert.NoError(t, err)
			case <-time.After(2 * wait):
				t.Error("service did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func dialTCP(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, wait)
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	require.NoError(t, c.SetDeadline(time.Now().Add(wait)))
	return c.(*net.TCPConn)
}

// replyAfterEOF serves a backend that answers only once the client has finished
// sending, which works only if half-closes are passed on.
func replyAfterEOF(t *testing.T) net.Listener {
	t.Helper()
	ln := listen(t)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				data, err := io.ReadAll(c)
				if err == nil {
					c.Write(append([]byte("got "), data...))
				}
			}()
		}
	}()
	return ln
}

func exchange(t *testing.T, c interface {
	io.ReadWriter
	CloseWrite() error
}) string {
	t.Helper()
	_, err := io.WriteString(c, "hello")
	require.NoError(t, err)
	require.NoError(t, c.CloseWrite())
	data, err := io.ReadAll(c)
	require.NoError(t, err)
	return string(data)
}

func portOf(ln net.Listener) int { return ln.Addr().(*net.TCPAddr).Port }

func TestForwardProxiesBytes(t *testing.T) {
	backend := replyAfterEOF(t)
	front := listen(t)
	var asked string
	n := &Node{listen: func(network, addr string) (net.Listener, error) {
		asked = network + " " + addr
		return front, nil
	}}
	stop := run(t, func(ctx context.Context) error {
		return Forward(ctx, n, portOf(backend), func(string) bool { return true })
	})
	assert.Equal(t, "got hello", exchange(t, dialTCP(t, front.Addr().String())))
	stop()
	assert.Equal(t, "tcp :"+strconv.Itoa(portOf(backend)), asked)
}

func TestForwardRefusesDisallowed(t *testing.T) {
	backend := listen(t)
	front := listen(t)
	var seen string
	stop := run(t, func(ctx context.Context) error {
		return Forward(ctx, plainNode(front), portOf(backend), func(remote string) bool {
			seen = remote
			return false
		})
	})
	c := dialTCP(t, front.Addr().String())
	_, err := c.Read(make([]byte, 1))
	require.Error(t, err)
	stop()
	assert.Equal(t, c.LocalAddr().String(), seen)
	require.NoError(t, backend.(*net.TCPListener).SetDeadline(time.Now().Add(100*time.Millisecond)))
	_, err = backend.Accept()
	var ne net.Error
	require.ErrorAs(t, err, &ne, "the backend got a connection")
	assert.True(t, ne.Timeout())
}

func TestForwardSurvivesFailedBackendDial(t *testing.T) {
	backend := listen(t)
	port := portOf(backend)
	require.NoError(t, backend.Close())
	front := listen(t)
	run(t, func(ctx context.Context) error {
		return Forward(ctx, plainNode(front), port, func(string) bool { return true })
	})
	for range 2 {
		_, err := dialTCP(t, front.Addr().String()).Read(make([]byte, 1))
		assert.ErrorIs(t, err, io.EOF)
	}
}

func TestForwardCancelClosesConnections(t *testing.T) {
	backend := replyAfterEOF(t)
	front := listen(t)
	stop := run(t, func(ctx context.Context) error {
		return Forward(ctx, plainNode(front), portOf(backend), func(string) bool { return true })
	})
	c := dialTCP(t, front.Addr().String())
	_, err := io.WriteString(c, "x")
	require.NoError(t, err)
	stop()
	_, err = c.Read(make([]byte, 1))
	assert.Error(t, err)
	_, err = net.DialTimeout("tcp", front.Addr().String(), wait)
	assert.Error(t, err)
}

// socksRequest performs a SOCKS5 handshake for a domain name and returns the
// reply code.
func socksRequest(t *testing.T, c net.Conn, command byte, host string, port int) byte {
	t.Helper()
	_, err := c.Write([]byte{5, 1, 0})
	require.NoError(t, err)
	method := make([]byte, 2)
	_, err = io.ReadFull(c, method)
	require.NoError(t, err)
	req := append([]byte{5, command, 0, 3, byte(len(host))}, host...)
	req = binary.BigEndian.AppendUint16(req, uint16(port))
	_, err = c.Write(req)
	require.NoError(t, err)
	reply := make([]byte, 10)
	_, err = io.ReadFull(c, reply)
	require.NoError(t, err)
	return reply[1]
}

func TestSOCKSPassesNamesToDialAndHalfCloses(t *testing.T) {
	backend := replyAfterEOF(t)
	front := listen(t)
	var asked string
	run(t, func(ctx context.Context) error {
		return serveSOCKS(ctx, front, func(ctx context.Context, network, addr string) (net.Conn, error) {
			asked = network + " " + addr
			return (&net.Dialer{}).DialContext(ctx, "tcp", backend.Addr().String())
		})
	})
	c := dialTCP(t, front.Addr().String())
	// A name that system DNS cannot resolve, as a MagicDNS name would not.
	require.Zero(t, socksRequest(t, c, 1, "peer.invalid", 80))
	assert.Equal(t, "got hello", exchange(t, c))
	assert.Equal(t, "tcp peer.invalid:80", asked)
}

func TestSOCKSPermitsOnlyConnect(t *testing.T) {
	front := listen(t)
	run(t, func(ctx context.Context) error {
		return serveSOCKS(ctx, front, func(context.Context, string, string) (net.Conn, error) {
			t.Error("dialed")
			return nil, errors.New("no")
		})
	})
	for _, command := range []byte{2, 3} { // BIND, UDP ASSOCIATE
		assert.NotZero(t, socksRequest(t, dialTCP(t, front.Addr().String()), command, "peer.invalid", 80))
	}
}

func TestSOCKSCancelWithHalfClosedConnection(t *testing.T) {
	backend := listen(t) // accepts nothing and never answers
	front := listen(t)
	stop := run(t, func(ctx context.Context) error {
		return serveSOCKS(ctx, front, (&net.Dialer{}).DialContext)
	})
	c := dialTCP(t, front.Addr().String())
	require.Zero(t, socksRequest(t, c, 1, "localhost", portOf(backend)))
	require.NoError(t, c.CloseWrite())
	stop()
	_, err := c.Read(make([]byte, 1))
	assert.Error(t, err)
}

func TestSOCKSListensOnLocalhostOnly(t *testing.T) {
	for _, addr := range []string{":0", "0.0.0.0:0", "[::]:0", "192.0.2.1:0", "example.com:0", "nonsense"} {
		assert.Error(t, SOCKS(t.Context(), &Node{}, addr), addr)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.NoError(t, SOCKS(ctx, &Node{}, "127.0.0.1:0"))
}

func TestStartErrorHidesAuthKey(t *testing.T) {
	err := startError(t.Context(), errors.New("backend: invalid key tskey-auth-abc123-def and plainkey"), "plainkey")
	assert.NotContains(t, err.Error(), "abc123")
	assert.NotContains(t, err.Error(), "plainkey")
	assert.Contains(t, err.Error(), "invalid key")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, startError(ctx, errors.New("x"), ""), context.Canceled)
}

// addrConn is a connection that reports addr as its peer.
type addrConn struct {
	net.Conn
	addr net.Addr
}

func (c addrConn) RemoteAddr() net.Addr { return c.addr }

// noAddrListener hands out connections like gVisor's after a reset.
type noAddrListener struct {
	net.Listener
	addr net.Addr
}

func (l noAddrListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return addrConn{Conn: c, addr: l.addr}, nil
}

// noAddrs are the two shapes of a missing address.
var noAddrs = map[string]net.Addr{"nil": nil, "nil pointer": (*net.TCPAddr)(nil)}

func TestPeerAddr(t *testing.T) {
	addr, ok := network.RemoteAddr(addrConn{addr: &net.TCPAddr{IP: net.IPv4(100, 64, 0, 1), Port: 5}})
	assert.True(t, ok)
	assert.Equal(t, "100.64.0.1:5", addr)
	for name, none := range noAddrs {
		addr, ok := network.RemoteAddr(addrConn{addr: none})
		assert.False(t, ok, name)
		assert.Empty(t, addr, name)
	}
}

func TestForwardRefusesMissingRemoteAddress(t *testing.T) {
	for name, none := range noAddrs {
		t.Run(name, func(t *testing.T) {
			front := listen(t)
			var asked atomic.Bool
			stop := run(t, func(ctx context.Context) error {
				return Forward(ctx, plainNode(noAddrListener{front, none}), 1, func(string) bool {
					asked.Store(true)
					return true
				})
			})
			_, err := dialTCP(t, front.Addr().String()).Read(make([]byte, 1))
			assert.ErrorIs(t, err, io.EOF)
			stop()
			assert.False(t, asked.Load(), "allow was called")
		})
	}
}

// failingListener returns errs before it starts accepting.
type failingListener struct {
	net.Listener
	errs []error
}

func (l *failingListener) Accept() (net.Conn, error) {
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", err)}
	}
	return l.Listener.Accept()
}

func TestServiceSurvivesTemporaryAcceptErrors(t *testing.T) {
	backend := replyAfterEOF(t)
	front := listen(t)
	flaky := &failingListener{front, []error{syscall.EMFILE, syscall.ENFILE, syscall.ECONNABORTED}}
	run(t, func(ctx context.Context) error {
		return Forward(ctx, plainNode(flaky), portOf(backend), func(string) bool { return true })
	})
	assert.Equal(t, "got hello", exchange(t, dialTCP(t, front.Addr().String())))
}

func TestServiceStopsWhileRetryingAccept(t *testing.T) {
	errs := make([]error, 1000)
	for i := range errs {
		errs[i] = syscall.EMFILE
	}
	stop := run(t, func(ctx context.Context) error {
		return serve(ctx, &failingListener{listen(t), errs}, func(context.Context, net.Conn) {})
	})
	time.Sleep(50 * time.Millisecond)
	stop()
}

func TestServiceEndsOnLastingAcceptError(t *testing.T) {
	closed := listen(t)
	require.NoError(t, closed.Close())
	assert.ErrorIs(t, serve(t.Context(), closed, func(context.Context, net.Conn) {}), net.ErrClosed)
}

// recordingBuffer stands for the files tsnet buffers its log in. It gives the
// uploader nothing to send.
type recordingBuffer struct{ writes atomic.Int32 }

func (b *recordingBuffer) Write(p []byte) (int, error) {
	b.writes.Add(1)
	return len(p), nil
}

func (b *recordingBuffer) TryReadLine() ([]byte, error) { return nil, nil }

type noNetwork struct{}

func (noNetwork) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("no network in tests")
}

func TestTailscaleLogsAreOff(t *testing.T) {
	disableTailscaleLogs()
	assert.True(t, envknob.NoLogsNoSupport(), "logs would be uploaded")

	buffer := &recordingBuffer{}
	lg := logtail.NewLogger(logtail.Config{
		Buffer: buffer, Stderr: io.Discard, HTTPC: &http.Client{Transport: noNetwork{}},
	}, t.Logf)
	_, err := lg.Write([]byte("a line"))
	require.NoError(t, err)
	assert.Zero(t, buffer.writes.Load(), "the line was buffered")
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	require.NoError(t, lg.Shutdown(ctx))
}

func TestRename(t *testing.T) {
	var names []string
	n := &Node{rename: func(_ context.Context, hostname string) error {
		names = append(names, hostname)
		return nil
	}}
	require.NoError(t, n.Rename(t.Context(), "satchel-demo"))
	assert.Equal(t, []string{"satchel-demo"}, names)
	// Tailscale would fall back to the machine's own name.
	assert.Error(t, n.Rename(t.Context(), ""))
	assert.Len(t, names, 1)

	n.rename = func(context.Context, string) error { return errors.New("refused") }
	assert.ErrorContains(t, n.Rename(t.Context(), "x"), "refused")
	assert.Error(t, (&Node{}).Rename(t.Context(), "x"))
}

// A caller that keeps trying has to know which refusals are for good.
func TestRefusalsThatAreForGood(t *testing.T) {
	for code, forGood := range map[int]bool{400: true, 401: true, 403: true, 408: false, 429: false, 500: false, 503: false} {
		api := testAPI(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) })
		err := api.DeleteDeviceByHostname(t.Context(), "satchel-demo")
		require.Error(t, err)
		assert.Equal(t, forGood, errors.Is(err, network.ErrRefused), "%d", code)
	}
}

// `ls` always needs a new token, and must not wait for it longer than it wants to.
func TestATokenIsNotWaitedForPastTheContext(t *testing.T) {
	over := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-over }))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(over) })
	a := NewAPI(t.Context(), config.TailscaleConfig{OAuthClientID: "my-id", OAuthClientSecret: "my-secret"})
	a.BaseURL = srv.URL
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := a.SessionDevices(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)
}

// Tailscale makes the name in the tailnet from a cleaned form of the hostname, so
// another spelling holds the same name.
func TestDeleteDeviceByHostnameFindsOtherSpellings(t *testing.T) {
	for what, c := range map[string]struct {
		device  string
		onFile  string
		unread  bool
		deleted bool
	}{
		"another spelling":   {`"hostname":"Satchel_Demo","name":"satchel-demo.example.ts.net","tags":["tag:satchel"]`, "", false, true},
		"on record":          {`"hostname":"Satchel_Demo","name":"satchel-demo.example.ts.net","tags":["tag:satchel"]`, "n1", false, false},
		"records unreadable": {`"hostname":"Satchel_Demo","name":"satchel-demo.example.ts.net","tags":["tag:satchel"]`, "", true, false},
		"the user's":         {`"hostname":"Satchel_Demo","name":"satchel-demo.example.ts.net"`, "", false, false},
		// As the second satchel-x is satchel-x-1, which is also the session x-1.
		"another hostname":  {`"hostname":"satchel-other","name":"satchel-demo.example.ts.net","tags":["tag:satchel"]`, "", false, false},
		"another name":      {`"hostname":"Satchel_Demo","name":"satchel-demo-1.example.ts.net","tags":["tag:satchel"]`, "", false, false},
		"the very hostname": {`"hostname":"satchel-demo","name":"satchel-demo-1.example.ts.net","tags":["tag:satchel"]`, "n1", true, true},
	} {
		t.Run(what, func(t *testing.T) {
			deleted := false
			a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					deleted = true
					return
				}
				io.WriteString(w, `{"devices":[{"nodeId":"n1",`+c.device+`}]}`)
			})
			a.OnRecord = func(id string) (bool, error) {
				if c.unread {
					return false, errors.New("damaged")
				}
				return id == c.onFile, nil
			}
			require.NoError(t, a.DeleteDeviceByHostname(t.Context(), "satchel-demo"))
			assert.Equal(t, c.deleted, deleted)
		})
	}
}

func TestDeleteUnproven(t *testing.T) {
	const tagged = `,"tags":["tag:satchel"]`
	for what, c := range map[string]struct {
		device  string
		deleted bool
	}{
		"by hostname":      {`"nodeId":"n2","hostname":"satchel-demo-incoming","name":"satchel-demo-incoming-1.example.ts.net"` + tagged, true},
		"another spelling": {`"nodeId":"n2","hostname":"Satchel_Demo-incoming","name":"satchel-demo-incoming.example.ts.net"` + tagged, true},
		"known":            {`"nodeId":"n1","hostname":"satchel-demo-incoming","name":"satchel-demo-incoming.example.ts.net"` + tagged, false},
		"the user's":       {`"nodeId":"n2","hostname":"satchel-demo-incoming","name":"satchel-demo-incoming.example.ts.net"`, false},
		"another name":     {`"nodeId":"n2","hostname":"satchel-demo","name":"satchel-demo.example.ts.net"` + tagged, false},
	} {
		t.Run(what, func(t *testing.T) {
			deleted := false
			a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					deleted = true
					return
				}
				io.WriteString(w, `{"devices":[{`+c.device+`}]}`)
			})
			require.NoError(t, a.DeleteUnproven(t.Context(), "satchel-demo-incoming", func(id string) bool { return id == "n1" }))
			assert.Equal(t, c.deleted, deleted)
		})
	}
	a := testAPI(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		io.WriteString(w, `{"devices":[{"id":"1","hostname":"satchel-demo-incoming"`+tagged+`}]}`)
	})
	assert.Error(t, a.DeleteUnproven(t.Context(), "satchel-demo-incoming", func(string) bool { return false }),
		"without its ID it cannot be told from a known one")
}
