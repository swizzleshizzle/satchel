package backend

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/config"
)

var testAccountKey = base64.StdEncoding.EncodeToString([]byte("test-account-key-value"))

func azureConfig(endpoint string) config.ReplicaConfig {
	return config.ReplicaConfig{
		Name: "cloud", Kind: AzureKind, Endpoint: endpoint,
		Account: "testaccount", Container: testBucket, AccountKey: testAccountKey,
	}
}

func withBucket(rc config.ReplicaConfig) config.ReplicaConfig { rc.Bucket = "b"; return rc }

func newTestAzure(t *testing.T, rc config.ReplicaConfig) *Azure {
	t.Helper()
	a, err := NewAzure(rc)
	require.NoError(t, err)
	a.pause = time.Millisecond
	return a
}

// fakeAzure is one container. Tokens are only looked at for their rights: that
// they are signed right is for the known answer and the emulator to show.
type fakeAzure struct {
	mu      sync.Mutex
	blobs   map[string][]byte
	extra   string           // more entries for a listing that includes everything
	parts   map[string]int64 // of unfinished uploads
	perPage int
	asked   []string // whose parts were asked for
}

func (f *fakeAzure) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	refuse := func(status int, code string) {
		w.Header().Set("x-ms-error-code", code)
		w.WriteHeader(status)
	}
	q := r.URL.Query()
	right := map[string]string{http.MethodPut: "w", http.MethodGet: "r", http.MethodHead: "r"}[r.Method]
	if q.Get("comp") == "list" {
		right = "l"
	}
	if q.Get("sig") == "" || !strings.Contains(q.Get("sp"), right) || r.Header.Get("x-ms-version") != azureVersion {
		refuse(http.StatusForbidden, "AuthenticationFailed")
		return
	}
	container, name, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/testaccount/"), "/")
	if container != testBucket {
		refuse(http.StatusNotFound, "ContainerNotFound")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	data, there := f.blobs[name]
	switch {
	case r.Method == http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Header.Get("x-ms-blob-type") != "BlockBlob" || r.Header.Get("Content-MD5") == "" {
			refuse(http.StatusBadRequest, "InvalidHeaderValue")
			return
		}
		f.blobs[name] = body
		w.WriteHeader(http.StatusCreated)
	case q.Get("comp") == "list":
		f.list(w, q)
	case q.Get("comp") == "blocklist":
		f.asked = append(f.asked, name)
		fmt.Fprint(w, "<BlockList><UncommittedBlocks>")
		if size, ok := f.parts[name]; ok {
			fmt.Fprintf(w, "<Block><Name>YQ==</Name><Size>%d</Size></Block><Block><Name>Yg==</Name><Size>1</Size></Block>", size)
		}
		fmt.Fprint(w, "</UncommittedBlocks></BlockList>")
	case !there:
		refuse(http.StatusNotFound, "BlobNotFound")
	default:
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodGet {
			w.Write(data)
		}
	}
}

func (f *fakeAzure) list(w http.ResponseWriter, q url.Values) {
	all := q.Get("include") != ""
	var names []string
	for n := range f.blobs {
		names = append(names, n)
	}
	if all {
		for n := range f.parts {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	names = slices.DeleteFunc(names, func(n string) bool { return !strings.HasPrefix(n, q.Get("prefix")) || n < q.Get("marker") })
	next := ""
	if n := cmp.Or(f.perPage, 5000); len(names) > n {
		names, next = names[:n], names[n]
	}
	fmt.Fprint(w, `<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs>`)
	for _, n := range names {
		fmt.Fprint(w, "<Blob><Name>")
		xml.EscapeText(w, []byte(n))
		fmt.Fprintf(w, "</Name><Properties><Content-Length>%d</Content-Length><BlobType>BlockBlob</BlobType></Properties></Blob>", len(f.blobs[n]))
	}
	if all {
		fmt.Fprint(w, f.extra)
	}
	fmt.Fprintf(w, "</Blobs><NextMarker>%s</NextMarker></EnumerationResults>", next)
}

// serveAzure returns the address of the account at h.
func serveAzure(t *testing.T, h http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL + "/testaccount"
}

func newFakeAzure() *fakeAzure {
	return &fakeAzure{blobs: map[string][]byte{}, parts: map[string]int64{}}
}

func TestAzureSuite(t *testing.T) {
	runSuite(t, func(t *testing.T) Backend {
		return newTestAzure(t, azureConfig(serveAzure(t, newFakeAzure())))
	}, "cloud")
}

// An agent has a token and no key.
func TestAzureSuiteWithALentToken(t *testing.T) {
	runSuite(t, func(t *testing.T) Backend {
		return lentOnly{newTestAzure(t, Lend([]config.ReplicaConfig{azureConfig(serveAzure(t, newFakeAzure()))}, "demo")[0])}
	}, "cloud")
}

// lentOnly hides PresignGet, which an agent never uses.
type lentOnly struct{ Backend }

// The expected signature was computed outside of Go, from Azure's description.
func TestAzureSignature(t *testing.T) {
	a := newTestAzure(t, azureConfig(""))
	q, err := url.ParseQuery(a.sign("r", "bin/satchel", time.Date(2026, 12, 26, 23, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)))
	require.NoError(t, err)
	assert.Equal(t, url.Values{
		"sv": {"2021-12-02"}, "sr": {"b"}, "sp": {"r"}, "st": {"2026-12-26T23:00:00Z"}, "se": {"2026-12-27T00:00:00Z"}, "spr": {"https"},
		"sig": {"9uOHI+Y/W2qEPYLBxTk8vpWC991FuMo4VDa19iDplKM="},
	}, q)
}

func TestLendKeepsTheAccountKeyHome(t *testing.T) {
	home := config.ReplicaConfig{Name: "home", Kind: "local", Path: "p"}
	bucket := s3Config("account.example.com")
	given := []config.ReplicaConfig{home, azureConfig(""), bucket}
	lent := Lend(given, "demo")
	assert.Equal(t, testAccountKey, given[1].AccountKey, "the config itself was changed")
	assert.Equal(t, home, lent[0])
	assert.Equal(t, bucket, lent[2])
	assert.NotContains(t, fmt.Sprintf("%+v", lent), testAccountKey)
	q, err := url.ParseQuery(lent[1].Token)
	require.NoError(t, err)
	assert.Equal(t, "c", q.Get("sr"))
	assert.Equal(t, "rcwl", q.Get("sp"), "no right to delete")
	until, err := time.Parse(time.RFC3339, q.Get("se"))
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(24*time.Hour), until, time.Minute)

	a := newTestAzure(t, lent[1])
	_, err = a.PresignGet(t.Context(), "a", time.Minute)
	assert.ErrorContains(t, err, "only the home machine")
	assert.Equal(t, lent[1], Lend(lent, "demo")[1], "a token is passed on as it is")

	bad := azureConfig("")
	bad.AccountKey = "not!base64"
	assert.Empty(t, Lend([]config.ReplicaConfig{bad}, "demo")[0].AccountKey)
}

func TestNewAzureRejectsBadConfig(t *testing.T) {
	for name, change := range map[string]func(*config.ReplicaConfig){
		"account":     func(rc *config.ReplicaConfig) { rc.Account = "My-Account" },
		"no account":  func(rc *config.ReplicaConfig) { rc.Account = "" },
		"container":   func(rc *config.ReplicaConfig) { rc.Container = "a--b" },
		"short":       func(rc *config.ReplicaConfig) { rc.Container = "ab" },
		"long":        func(rc *config.ReplicaConfig) { rc.Container = strings.Repeat("a-b", 22) },
		"no key":      func(rc *config.ReplicaConfig) { rc.AccountKey = "" },
		"cut off key": func(rc *config.ReplicaConfig) { rc.AccountKey = rc.AccountKey[:len(rc.AccountKey)-1] },
		"key in it":   func(rc *config.ReplicaConfig) { rc.Endpoint = "https://a.example.com/?sig=" + testSecret },
		"user in it":  func(rc *config.ReplicaConfig) { rc.Endpoint = "https://a:" + testSecret + "@a.example.com" },
		"two schemes": func(rc *config.ReplicaConfig) { rc.Endpoint = "https://https://a.example.com" },
		"plain http":  func(rc *config.ReplicaConfig) { rc.Endpoint = "http://a.example.com" },
	} {
		rc := azureConfig("")
		change(&rc)
		_, err := NewAzure(rc)
		if assert.Error(t, err, name) {
			assert.NotContains(t, err.Error(), testSecret, name)
			assert.NotContains(t, err.Error(), testAccountKey[:12], name)
		}
	}
	link, err := newTestAzure(t, azureConfig("")).PresignGet(t.Context(), "bin/a b", time.Minute)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(link, "https://testaccount.blob.core.windows.net/satchel-test/bin/a%20b?"), link)
}

// assertAzureFails also looks for the token, which is in every address.
func assertAzureFails(t *testing.T, b *Azure) {
	t.Helper()
	assertFails(t, time.Minute, b)
	_, err := b.Get(t.Context(), "a")
	require.Error(t, err)
	for _, secret := range []string{"sig=", "se=", testAccountKey} {
		assert.NotContains(t, err.Error(), secret)
	}
}

func TestAzureFailuresAreNotMissing(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	var followed atomic.Int32
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Add(1) }))
	t.Cleanup(elsewhere.Close)
	container := azureConfig(serveAzure(t, newFakeAzure()))
	container.Container = "mistyped"
	for name, rc := range map[string]config.ReplicaConfig{
		"no such container": container,
		"not Azure":         azureConfig(serveAzure(t, http.NotFoundHandler())),
		"unreachable":       azureConfig(gone.URL),
		"refused": azureConfig(serveAzure(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("x-ms-error-code", "KeyBasedAuthenticationNotPermitted")
			w.WriteHeader(http.StatusForbidden)
		}))),
		"sent elsewhere": azureConfig(serveAzure(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
		}))),
	} {
		t.Run(name, func(t *testing.T) {
			assertAzureFails(t, newTestAzure(t, rc))
			assertAzureFails(t, newTestAzure(t, Lend([]config.ReplicaConfig{rc}, "demo")[0]))
		})
	}
	assert.Zero(t, followed.Load(), "another server was sent the token")
}

func TestAzureRepeatsWhatMayPass(t *testing.T) {
	var asked atomic.Int32
	fake := newFakeAzure()
	b := newTestAzure(t, azureConfig(serveAzure(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if asked.Add(1)%3 != 0 {
			w.Header().Set("x-ms-error-code", "ServerBusy")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fake.ServeHTTP(w, r)
	}))))
	require.NoError(t, b.Put(t.Context(), "a", []byte("hello")))
	got, err := b.Get(t.Context(), "a")
	require.NoError(t, err)
	assert.Equal(t, "hello", string(got))
	assert.EqualValues(t, 6, asked.Load())
}

func TestAzureUsageCountsAllThatIsBilled(t *testing.T) {
	fake := newFakeAzure()
	fake.blobs = map[string][]byte{"a": []byte("12345"), "b": nil, "c": []byte("1"), "d": []byte("1")}
	fake.parts["unfinished"] = 1000
	entry := func(name, more, size, kind string) string {
		return "<Blob><Name>" + name + "</Name>" + more + "<Properties><Content-Length>" + size + "</Content-Length>" + kind + "</Properties></Blob>"
	}
	const block = "<BlobType>BlockBlob</BlobType>"
	fake.perPage = 0
	fake.extra = entry("deleted", "<Deleted>true</Deleted>", "20", block) + entry("deleted empty", "<Deleted>true</Deleted>", "0", block) +
		entry("snapshot", "<Snapshot>2026</Snapshot>", "0", block) + entry("old", "<VersionId>2026</VersionId>", "0", block) +
		entry("current", "<VersionId>2026</VersionId><IsCurrentVersion>true</IsCurrentVersion>", "0", block) +
		entry("log", "", "0", "<BlobType>AppendBlob</BlobType>") + entry("cold", "", "0", block+"<AccessTier>Archive</AccessTier>")
	b := newTestAzure(t, azureConfig(serveAzure(t, fake)))
	used, err := b.Usage(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 7+1001+20, used)
	assert.Equal(t, []string{"b", "unfinished", "current"}, fake.asked, "Azure refuses this for others")
	fake.perPage, fake.extra = 2, ""
	used, err = b.Usage(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 7+1001, used, "over three pages")
	names, err := b.List(t.Context(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c", "d"}, names)
}

func TestAzureUnreadableListingIsAnError(t *testing.T) {
	blob := func(size string) string {
		return "<Blobs><Blob><Name>a</Name><Properties>" + size + "</Properties></Blob></Blobs>"
	}
	for name, body := range map[string]string{
		"not xml":     "hello",
		"other xml":   "<html></html>",
		"cut off":     "<EnumerationResults>" + blob("<Content-Length>1</Content-Length>"),
		"no end":      "<EnumerationResults>" + blob("<Content-Length>1</Content-Length>") + "</EnumerationResults>",
		"no size":     "<EnumerationResults>" + blob("") + "<NextMarker/></EnumerationResults>",
		"not further": "<EnumerationResults>" + blob("<Content-Length>1</Content-Length>") + "<NextMarker>x</NextMarker></EnumerationResults>",
	} {
		b := newTestAzure(t, azureConfig(serveAzure(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, body)
		}))))
		_, err := b.Usage(t.Context())
		assert.Error(t, err, name)
		_, err = b.List(t.Context(), "")
		assert.Error(t, err, name)
	}
}

func TestAzureReadsNoMoreThanItHasTo(t *testing.T) {
	fake := newFakeAzure()
	fake.blobs["bin/satchel"] = []byte("12345")
	b := newTestAzure(t, azureConfig(serveAzure(t, fake)))
	got, err := b.GetSized(t.Context(), "bin/satchel", 5)
	require.NoError(t, err)
	assert.Equal(t, "12345", string(got))
	_, err = b.GetSized(t.Context(), "bin/satchel", 4)
	assert.ErrorIs(t, err, ErrOtherSize)
	_, err = b.GetSized(t.Context(), "none", 4)
	assert.ErrorIs(t, err, ErrNotFound)

	endless := newTestAzure(t, azureConfig(serveAzure(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for {
			if _, err := w.Write(make([]byte, 1<<20)); err != nil {
				return
			}
		}
	}))))
	_, err = endless.Get(t.Context(), "a")
	assert.ErrorIs(t, err, ErrTooLarge)
	_, err = endless.GetSized(t.Context(), "a", 4)
	assert.ErrorIs(t, err, ErrOtherSize)
}

// emulator is Azurite, Microsoft's emulator, on this machine. The tests make
// containers there and leave them, so it must be one that is thrown away:
//
//	docker run -d -p 127.0.0.1:10000:10000 \
//	  -e AZURITE_ACCOUNTS="testaccount:$(printf test-account-key-value | base64)" \
//	  mcr.microsoft.com/azure-storage/azurite azurite-blob --blobHost 0.0.0.0
//	SATCHEL_TEST_AZURE=http://127.0.0.1:10000 go test -run OnTheEmulator ./internal/backend
func emulator(t *testing.T) config.ReplicaConfig {
	t.Helper()
	at := os.Getenv("SATCHEL_TEST_AZURE")
	if at == "" {
		t.Skip("SATCHEL_TEST_AZURE names no emulator")
	}
	require.True(t, strings.HasPrefix(at, "http://127.0.0.1:"), "only an emulator on this machine is tested")
	rc := azureConfig(at + "/testaccount")
	rc.Container = fmt.Sprintf("satchel-%d", time.Now().UnixNano())
	// A token for one container cannot make it, so this takes one for the account.
	key, err := base64.StdEncoding.DecodeString(testAccountKey)
	require.NoError(t, err)
	expiry := time.Now().Add(time.Hour).UTC().Format("2006-01-02T15:04:05Z")
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s\nc\nb\nc\n\n%s\n\nhttps,http\n%s\n\n", rc.Account, expiry, azureVersion)
	q := url.Values{
		"sv": {azureVersion}, "ss": {"b"}, "srt": {"c"}, "sp": {"c"}, "se": {expiry}, "spr": {"https,http"},
		"sig": {base64.StdEncoding.EncodeToString(mac.Sum(nil))}, "restype": {"container"},
	}
	req, err := http.NewRequest(http.MethodPut, rc.Endpoint+"/"+rc.Container+"?"+q.Encode(), nil)
	require.NoError(t, err)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Equal(t, http.StatusCreated, res.StatusCode, res.Header.Get("x-ms-error-code"))
	return rc
}

func TestAzureSuiteOnTheEmulator(t *testing.T) {
	runSuite(t, func(t *testing.T) Backend { return newTestAzure(t, emulator(t)) }, "cloud")
}

func TestAzureLentSuiteOnTheEmulator(t *testing.T) {
	runSuite(t, func(t *testing.T) Backend {
		return lentOnly{newTestAzure(t, Lend([]config.ReplicaConfig{emulator(t)}, "demo")[0])}
	}, "cloud")
}

func TestAzureOnTheEmulator(t *testing.T) {
	ctx := context.Background()
	rc := emulator(t)
	b := newTestAzure(t, rc)
	require.NoError(t, b.Put(ctx, "bin/a b+c%", []byte("hello")))
	names, err := b.List(ctx, "bin/")
	require.NoError(t, err)
	assert.Equal(t, []string{"bin/a b+c%"}, names)

	// A link works for its object only, and until it expires.
	fetch := func(link string) (int, string) {
		res, err := http.Get(link)
		require.NoError(t, err)
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		return res.StatusCode, string(body)
	}
	link, err := b.PresignGet(ctx, "bin/a b+c%", time.Minute)
	require.NoError(t, err)
	status, body := fetch(link)
	assert.Equal(t, 200, status)
	assert.Equal(t, "hello", body)
	require.NoError(t, b.Put(ctx, "other", []byte("x")))
	status, _ = fetch(strings.Replace(link, b.address("bin/a b+c%"), b.address("other"), 1))
	assert.Equal(t, 403, status)
	link, err = b.PresignGet(ctx, "other", -time.Minute)
	require.NoError(t, err)
	status, _ = fetch(link)
	assert.Equal(t, 403, status)

	// What an agent is lent neither deletes nor reaches another container.
	lent := newTestAzure(t, Lend([]config.ReplicaConfig{rc}, "demo")[0])
	_, err = lent.do(ctx, http.MethodDelete, "other", nil, nil)
	assert.ErrorContains(t, err, "403")
	lent.container = emulator(t).Container
	_, err = lent.List(ctx, "")
	assert.ErrorContains(t, err, "403")

	// An unfinished upload counts.
	res, err := b.do(ctx, http.MethodPut, "unfinished", url.Values{"comp": {"block"}, "blockid": {"YQ=="}}, make([]byte, 5000))
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	used, err := b.Usage(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 5+1+5000, used)

	for name, change := range map[string]func(*config.ReplicaConfig){
		"wrong key":       func(rc *config.ReplicaConfig) { rc.AccountKey = base64.StdEncoding.EncodeToString([]byte("another")) },
		"wrong account":   func(rc *config.ReplicaConfig) { rc.Account = "someoneelse" },
		"wrong container": func(rc *config.ReplicaConfig) { rc.Container = "no-such-container" },
	} {
		wrong := rc
		change(&wrong)
		t.Run(name, func(t *testing.T) { assertAzureFails(t, newTestAzure(t, wrong)) })
	}
}
