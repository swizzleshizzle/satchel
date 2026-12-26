package vast

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/compute"
	"satchel/internal/config"
)

const (
	testKey     = "test-api-key-0000"
	testAuthKey = "tskey-auth-placeholder"
	testBinURL  = "https://storage.example.com/satchel?X-Amz-Date=20260101T000000Z&X-Amz-Signature=ab%2Fcd"
	testLabel   = "satchel-work-0a1b2c3d"
)

type recorded struct {
	method, path, query, auth string
	body                      []byte
}

type fake struct {
	mu   sync.Mutex
	reqs []recorded
}

func (f *fake) requests() []recorded {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recorded(nil), f.reqs...)
}

// serve starts a server that records each request before answering it. n counts
// the requests from 1.
func serve(t *testing.T, answer func(w http.ResponseWriter, r *http.Request, n int)) (*Client, *fake) {
	t.Helper()
	f := &fake{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		f.mu.Lock()
		f.reqs = append(f.reqs, recorded{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization"), body})
		n := len(f.reqs)
		f.mu.Unlock()
		answer(w, r, n)
	}))
	t.Cleanup(srv.Close)
	c := New(config.VastConfig{APIKey: testKey, BaseURL: srv.URL}, nil)
	c.retryWait = time.Millisecond
	return c, f
}

// reply answers every request with the same status and body.
func reply(t *testing.T, status int, body string) (*Client, *fake) {
	t.Helper()
	return serve(t, func(w http.ResponseWriter, _ *http.Request, _ int) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	})
}

func jsonBody(t *testing.T, r recorded) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(r.body, &m))
	return m
}

const testProof = "satchel-proof-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func createRequest() compute.Machine {
	return compute.Machine{
		Image:  "example/image:1",
		DiskGB: 30,
		Label:  testLabel,
		Script: compute.StartScript("cafe"),
		Env: map[string]string{
			"SATCHEL_BIN_URL":  testBinURL,
			"TS_AUTHKEY":       testAuthKey,
			"SATCHEL_SESSION":  "work",
			"SATCHEL_HOSTNAME": "satchel-work",
			"SATCHEL_PROOF":    testProof,
		},
	}
}

// offer is an answer entry that passes every filter of fullQuery.
func offer() map[string]any {
	return map[string]any{
		"id": 1, "gpu_name": "RTX 4090", "num_gpus": 1, "dph_total": 0.5,
		"hosting_type": 1, "verification": "verified", "cuda_max_good": 12.6,
		"compute_cap": 890, "rentable": true, "inet_down": 900.0, "disk_space": 100.0,
		"inet_down_cost": 0.01, "inet_up_cost": 0.02,
	}
}

func fullQuery() compute.Need {
	return compute.Need{GPUName: "RTX_4090", NumGPUs: 1, MaxDPH: 0.6, MinCUDA: 12.4, DiskGB: 30, MinComputeCap: 500, MaxComputeCap: 999}
}

func offersJSON(t *testing.T, offers ...map[string]any) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"offers": append([]map[string]any{}, offers...)})
	require.NoError(t, err)
	return string(b)
}

func ids(offers []compute.Offer) []string {
	var out []string
	for _, o := range offers {
		out = append(out, o.ID)
	}
	return out
}

func TestSearchAlwaysVerifiedDatacenter(t *testing.T) {
	community := offer()
	community["id"], community["hosting_type"] = 2, 0
	deverified := offer()
	deverified["id"], deverified["verification"] = 3, "deverified"
	c, f := reply(t, 200, offersJSON(t, community, offer(), deverified))

	got, err := c.Search(context.Background(), compute.Need{DiskGB: 30})
	require.NoError(t, err)
	assert.Equal(t, []string{"1"}, ids(got))

	reqs := f.requests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "POST", reqs[0].method)
	assert.Equal(t, "/api/v0/bundles/", reqs[0].path)
	body := jsonBody(t, reqs[0])
	yes := map[string]any{"eq": true}
	assert.Equal(t, yes, body["datacenter"])
	assert.Equal(t, yes, body["verified"])
	assert.Equal(t, yes, body["rentable"])
	assert.Equal(t, "ondemand", body["type"])
	assert.Equal(t, map[string]any{"gte": 200.0}, body["inet_down"])
	assert.Equal(t, map[string]any{"eq": 1.0}, body["num_gpus"])
	assert.Equal(t, 30.0, body["allocated_storage"])
	assert.Equal(t, []any{[]any{"dph_total", "asc"}}, body["order"])
	for _, k := range []string{"gpu_name", "dph_total", "cuda_max_good", "compute_cap"} {
		assert.NotContains(t, body, k)
	}
}

func TestSearchAppliesEveryFilterItself(t *testing.T) {
	change := map[string]any{
		"id": 0, "gpu_name": "RTX 3090", "num_gpus": 2, "dph_total": 0.61,
		"hosting_type": 0, "verification": "unverified", "cuda_max_good": 12.1,
		"compute_cap": 1000, "rentable": false, "inet_down": 199.9, "disk_space": 29.9,
	}
	bad := []map[string]any{}
	for field, value := range change {
		wrong := offer()
		wrong[field] = value
		missing := offer()
		delete(missing, field)
		bad = append(bad, wrong, missing)
	}
	low := offer()
	low["compute_cap"] = 499
	free, negative := offer(), offer()
	free["dph_total"], negative["dph_total"] = 0, -1
	good := offer()
	good["id"] = 7
	c, _ := reply(t, 200, offersJSON(t, append(bad, low, free, negative, good)...))

	got, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	assert.Equal(t, []compute.Offer{{ID: "7", GPUName: "RTX 4090", NumGPUs: 1, DPH: 0.5, Datacenter: true, CUDAMax: 12.6, ComputeCap: 890, DownPerGB: 0.01, UpPerGB: 0.02}}, got)
}

func TestSearchSortsByPrice(t *testing.T) {
	a, b := offer(), offer()
	a["id"], a["dph_total"] = 1, 0.5
	b["id"], b["dph_total"] = 2, 0.3
	c, _ := reply(t, 200, offersJSON(t, a, b))

	got, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	assert.Equal(t, []string{"2", "1"}, ids(got))
}

// The transfer prices are not filtered on, so an offer without them stays.
func TestSearchUnknownTransferPrices(t *testing.T) {
	o := offer()
	delete(o, "inet_down_cost")
	o["inet_up_cost"] = nil
	c, _ := reply(t, 200, offersJSON(t, o))

	got, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, -1.0, got[0].DownPerGB)
	assert.Equal(t, -1.0, got[0].UpPerGB)
}

func TestSearchGPUNameUsesSpaces(t *testing.T) {
	c, f := reply(t, 200, offersJSON(t, offer()))

	got, err := c.Search(context.Background(), compute.Need{GPUName: "RTX_4090", DiskGB: 30})
	require.NoError(t, err)
	assert.Len(t, got, 1)
	assert.Equal(t, map[string]any{"eq": "RTX 4090"}, jsonBody(t, f.requests()[0])["gpu_name"])
}

func TestSearchSendsComputeCapRange(t *testing.T) {
	c, f := reply(t, 200, offersJSON(t))

	_, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	_, err = c.Search(context.Background(), compute.Need{DiskGB: 30, MaxComputeCap: 999})
	require.NoError(t, err)

	body := jsonBody(t, f.requests()[0])
	assert.Equal(t, map[string]any{"gte": 500.0, "lte": 999.0}, body["compute_cap"])
	assert.Equal(t, map[string]any{"lte": 0.6}, body["dph_total"])
	assert.Equal(t, map[string]any{"gte": 12.4}, body["cuda_max_good"])
	assert.Equal(t, map[string]any{"lte": 999.0}, jsonBody(t, f.requests()[1])["compute_cap"])
}

func TestSearchNeedsDisk(t *testing.T) {
	c, f := reply(t, 200, offersJSON(t))

	_, err := c.Search(context.Background(), compute.Need{})
	assert.Error(t, err)
	assert.Empty(t, f.requests())
}

func TestSearchParsesRecordedResponse(t *testing.T) {
	recording, err := os.ReadFile("testdata/search.json")
	require.NoError(t, err)
	c, _ := reply(t, 200, string(recording))

	got, err := c.Search(context.Background(), compute.Need{GPUName: "RTX_3090", DiskGB: 30})
	require.NoError(t, err)
	require.Equal(t, []string{"1004", "1005", "1006"}, ids(got))
	assert.Equal(t, compute.Offer{ID: "1004", GPUName: "RTX 3090", NumGPUs: 1, DPH: 0.28122222222222226, Datacenter: true, CUDAMax: 13.3, ComputeCap: 860, DownPerGB: 0.01171875, UpPerGB: 0.01171875}, got[0])
}

func TestSearchRejectsAnswerWithoutOffers(t *testing.T) {
	c, _ := reply(t, 200, `{"success": false, "msg": "bad filter"}`)

	_, err := c.Search(context.Background(), compute.Need{DiskGB: 30})
	assert.ErrorContains(t, err, "bad filter")
}

func TestOversizedAnswer(t *testing.T) {
	c, _ := reply(t, 200, `{"offers": []}`+strings.Repeat(" ", maxBody))

	_, err := c.Search(context.Background(), compute.Need{DiskGB: 30})
	assert.ErrorContains(t, err, "too large")
}

func TestRetriesReadsOnce(t *testing.T) {
	calls := map[string]struct {
		ok  string
		run func(*Client) error
	}{
		"search": {`{"offers": []}`, func(c *Client) error { _, err := c.Search(context.Background(), compute.Need{DiskGB: 1}); return err }},
		"get":    {`{"instances": {"id": 5}}`, func(c *Client) error { _, err := c.Get(context.Background(), "5"); return err }},
		"list":   {`{"instances": [], "next_token": null}`, func(c *Client) error { _, err := c.List(context.Background()); return err }},
	}
	for name, call := range calls {
		for _, status := range []int{429, 502} {
			c, f := serve(t, func(w http.ResponseWriter, _ *http.Request, n int) {
				if n == 1 {
					w.WriteHeader(status)
					return
				}
				_, _ = io.WriteString(w, call.ok)
			})
			require.NoError(t, call.run(c), "%s after %d", name, status)
			assert.Len(t, f.requests(), 2, "%s after %d", name, status)
		}
		c, f := reply(t, 503, "")
		assert.Error(t, call.run(c), name)
		assert.Len(t, f.requests(), 2, name)
	}
}

func TestRetryWaitIsCancellable(t *testing.T) {
	c, f := reply(t, 503, "")
	c.retryWait = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err := c.List(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Len(t, f.requests(), 1)
}

func TestBearerAuth(t *testing.T) {
	c, f := serve(t, func(w http.ResponseWriter, _ *http.Request, n int) {
		// The fourth request is the delete; the one after it confirms it.
		if n == 5 {
			_, _ = io.WriteString(w, `{"instances": null}`)
			return
		}
		_, _ = io.WriteString(w, `{"success": true, "new_contract": 5, "offers": [], "instances": {"id": 5}}`)
	})
	ctx := context.Background()

	_, err := c.Search(ctx, compute.Need{DiskGB: 1})
	require.NoError(t, err)
	_, err = c.Create(ctx, "1", createRequest())
	require.NoError(t, err)
	_, err = c.Get(ctx, "5")
	require.NoError(t, err)
	require.NoError(t, c.Destroy(ctx, "5"))
	_, err = c.List(ctx) // the shared answer is no list; only the header matters
	require.Error(t, err)

	reqs := f.requests()
	require.Len(t, reqs, 6)
	for _, r := range reqs {
		assert.Equal(t, "Bearer "+testKey, r.auth, r.path)
	}
}

func TestCreate(t *testing.T) {
	c, f := reply(t, 200, `{"success": true, "new_contract": 42}`)

	id, err := c.Create(context.Background(), "1004", createRequest())
	require.NoError(t, err)
	assert.Equal(t, "42", id)

	reqs := f.requests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "PUT", reqs[0].method)
	assert.Equal(t, "/api/v0/asks/1004/", reqs[0].path)
	assert.Equal(t, map[string]any{
		"image":          "example/image:1",
		"disk":           30.0,
		"label":          testLabel,
		"onstart":        compute.StartScript("cafe"),
		"cancel_unavail": true,
		"env": "-e SATCHEL_BIN_URL='" + testBinURL + "' -e SATCHEL_HOSTNAME='satchel-work' -e SATCHEL_PROOF='" + testProof + "'" +
			" -e SATCHEL_SESSION='work' -e TS_AUTHKEY='" + testAuthKey + "'",
	}, jsonBody(t, reqs[0]))
}

// refused asserts that Create fails without sending anything.
func refused(t *testing.T, change func(*compute.Machine)) {
	t.Helper()
	c, f := reply(t, 200, `{"success": true, "new_contract": 42}`)
	req := createRequest()
	change(&req)

	_, err := c.Create(context.Background(), "1", req)
	require.Error(t, err)
	assert.NotErrorIs(t, err, compute.ErrCreateUnclear)
	assert.NotContains(t, err.Error(), testAuthKey)
	assert.Empty(t, f.requests())
}

func TestCreateSendsOnlyAllowedEnv(t *testing.T) {
	refused(t, func(r *compute.Machine) { r.Env["AWS_SECRET_ACCESS_KEY"] = "x" })
	refused(t, func(r *compute.Machine) { r.Env["TS_AUTHKEY"] = testAuthKey + "'" })
	refused(t, func(r *compute.Machine) { r.Env["SATCHEL_PROOF"] = "" })
	refused(t, func(r *compute.Machine) { r.Env["SATCHEL_PROOF"] = testProof + "0" })
}

func TestCreateErrorsHoldNoProofSecret(t *testing.T) {
	for _, status := range []int{400, 500} {
		// Shortened, it is not found as a whole.
		for _, said := range []string{testProof, testProof[:40], strings.ToUpper(testProof)} {
			c, _ := reply(t, status, `{"success": false, "msg": "bad env `+said+`"}`)
			_, err := c.Create(context.Background(), "1", createRequest())
			require.Error(t, err)
			assert.NotContains(t, strings.ToLower(err.Error()), testProof[14:40])
		}
	}
}

func TestCreateRefusesBadRequest(t *testing.T) {
	refused(t, func(r *compute.Machine) { r.Label = "" })
	refused(t, func(r *compute.Machine) { r.Label = "work-0a1b2c3d" })
	refused(t, func(r *compute.Machine) { r.DiskGB = 0 })
	refused(t, func(r *compute.Machine) { r.Script = strings.Repeat("x", 4049) })
}

func TestCreateUnclear(t *testing.T) {
	cases := []struct {
		status        int
		body          string
		gone, unclear bool
		auth          bool
	}{
		{status: 410, gone: true},
		{status: 404, body: `{"success": false, "msg": "error 404: no_such_ask"}`, gone: true},
		// A taken offer. Status and message seen live on 2026-12-25; the rest of
		// the body is assumed to be shaped like Vast's other errors.
		{status: 400, body: `{"success": false, "error": "invalid_args", "msg": "error 404/3603: no_such_ask  Instance type by id 1 is not available."}`, gone: true},
		{status: 400, body: `{"success": false, "error": "auth_error", "msg": "no_such_ask"}`, auth: true},
		{status: 404, body: revoked, auth: true},
		{status: 404, body: `{"success": false, "error": "auth_error", "msg": "no_such_ask"}`, auth: true},
		{status: 403, body: noLogin, auth: true},
		{status: 404},
		{status: 404, body: `{"success": false, "msg": "not found"}`},
		{status: 400, body: `{"success": false, "msg": "no credit"}`},
		{status: 401},
		{status: 429},
		{status: 302, unclear: true},
		{status: 307, unclear: true},
		{status: 408, unclear: true},
		{status: 500, unclear: true},
		{status: 502, unclear: true},
		{status: 200, body: `{"success": true}`, unclear: true},
		{status: 200, body: `{"success": false}`, unclear: true},
		{status: 200, body: `{"success": false, "new_contract": 42}`, unclear: true},
		{status: 200, body: `<html>`, unclear: true},
	}
	for _, tc := range cases {
		c, f := serve(t, func(w http.ResponseWriter, _ *http.Request, _ int) {
			// A followed redirect would show up as a second request.
			w.Header().Set("Location", "/elsewhere/")
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		})
		id, err := c.Create(context.Background(), "1", createRequest())
		require.Error(t, err, "%d %s", tc.status, tc.body)
		assert.Zero(t, id)
		assert.Equal(t, tc.auth, errors.Is(err, compute.ErrAuth), "auth: %d %s: %v", tc.status, tc.body, err)
		assert.Equal(t, tc.gone, errors.Is(err, compute.ErrOfferGone), "gone: %d %s: %v", tc.status, tc.body, err)
		assert.Equal(t, tc.unclear, errors.Is(err, compute.ErrCreateUnclear), "unclear: %d %s: %v", tc.status, tc.body, err)
		assert.Len(t, f.requests(), 1, "%d %s", tc.status, tc.body)
	}

	// A dropped connection.
	c, f := serve(t, func(http.ResponseWriter, *http.Request, int) { panic(http.ErrAbortHandler) })
	_, err := c.Create(context.Background(), "1", createRequest())
	assert.ErrorIs(t, err, compute.ErrCreateUnclear)
	assert.Len(t, f.requests(), 1)
}

func TestCreateShowsVastMessage(t *testing.T) {
	c, _ := reply(t, 400, `{"success": false, "msg": "insufficient credit `+strings.Repeat("x", 1000)+`"}`)

	_, err := c.Create(context.Background(), "1", createRequest())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "insufficient credit")
	assert.Less(t, len(err.Error()), 400)
}

func TestErrorsHideSecrets(t *testing.T) {
	for _, secret := range []string{testKey, testAuthKey, testBinURL} {
		// The padding puts the secret across the point where messages are cut.
		for _, pad := range []int{0, maxMessage - 8} {
			body, err := json.Marshal(map[string]any{"success": false, "msg": strings.Repeat("x", pad) + secret})
			require.NoError(t, err)
			for _, status := range []int{200, 401, 500} {
				c, _ := reply(t, status, string(body))
				_, err := c.Create(context.Background(), "1", createRequest())
				require.Error(t, err)
				assert.NotContains(t, err.Error(), secret[:8], "create %d", status)
			}
		}
	}
	c, _ := reply(t, 401, `{"error": "bad key `+testKey+`"}`)
	_, err := c.Get(context.Background(), "1")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), testKey)
}

// Encoded or cut short, a secret no longer matches as a whole.
func TestErrorsHidePartsOfSecrets(t *testing.T) {
	for _, msg := range []string{
		"bad env: https://storage.example.com/satchel?X-Amz-Date=2026",
		"bad env: x-amz-signature%3Dab",
		"bad key tskey-auth-place",
	} {
		c, _ := reply(t, 400, `{"success": false, "msg": "`+msg+`"}`)
		_, err := c.Create(context.Background(), "1", createRequest())
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "bad ", msg)
	}
}

func TestCreateContextEnds(t *testing.T) {
	for _, want := range []error{context.DeadlineExceeded, context.Canceled} {
		release := make(chan struct{})
		timeout := time.Minute
		if want == context.DeadlineExceeded {
			timeout = 200 * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		c, _ := serve(t, func(http.ResponseWriter, *http.Request, int) {
			if want == context.Canceled {
				cancel()
			}
			<-release
		})

		_, err := c.Create(ctx, "1", createRequest())
		assert.ErrorIs(t, err, compute.ErrCreateUnclear)
		assert.ErrorIs(t, err, want)
		cancel()
		close(release)
	}
}

func TestEnvString(t *testing.T) {
	got, err := envString(map[string]string{"B": testBinURL, "A": "1 $HOME"})
	require.NoError(t, err)
	assert.Equal(t, "-e A='1 $HOME' -e B='"+testBinURL+"'", got)

	for _, bad := range []map[string]string{
		{"A": "se'cret"},
		{"A": "se\ncret"},
		{"A": "se\rcret"},
		{"A B": "secret"},
		{"-v /:/host -e A": "secret"},
		{"1A": "secret"},
		{"": "secret"},
	} {
		_, err := envString(bad)
		require.Error(t, err, "%q", bad)
		assert.NotContains(t, err.Error(), "cret")
	}
}

func TestDead(t *testing.T) {
	for _, s := range []string{"exited", "unknown", "offline"} {
		assert.True(t, wireInstance{Status: s}.instance().Dead, s)
	}
	for _, s := range []string{"", "created", "loading", "running"} {
		assert.False(t, wireInstance{Status: s}.instance().Dead, s)
	}
}

func TestGet(t *testing.T) {
	c, f := reply(t, 200, `{"instances": {"id": 5, "label": "satchel-work-0a1b2c3d", "actual_status": "running", "dph_total": 0.3}}`)

	got, err := c.Get(context.Background(), "5")
	require.NoError(t, err)
	assert.Equal(t, compute.Instance{ID: "5", Label: testLabel, Status: "running", DPH: 0.3}, got)
	assert.Equal(t, "GET", f.requests()[0].method)
	assert.Equal(t, "/api/v0/instances/5/", f.requests()[0].path)

	c, _ = reply(t, 200, `{"instances": {"id": 5, "label": null, "actual_status": null}}`)
	got, err = c.Get(context.Background(), "5")
	require.NoError(t, err)
	assert.Equal(t, compute.Instance{ID: "5"}, got)
}

func TestErrorsSayWhoseTheyAre(t *testing.T) {
	for err, text := range map[error]string{
		errOfferGone:     "vast: the offer is gone",
		errCreateUnclear: "vast: a machine may or may not have been rented",
		errNoInstance:    "vast: no such instance",
		errAuth:          "vast: the API key was not accepted",
	} {
		assert.EqualError(t, err, text)
	}
}

// An ID becomes part of a path.
func TestIDsAreNumbers(t *testing.T) {
	c, f := reply(t, 200, `{}`)
	for _, id := range []string{"", "x", "5/../6", "5?a=b"} {
		_, err := c.Get(context.Background(), id)
		assert.ErrorContains(t, err, "get instance "+id+":")
		assert.ErrorContains(t, c.Destroy(context.Background(), id), "destroy instance "+id+":")
		_, err = c.Create(context.Background(), id, createRequest())
		assert.Error(t, err, id)
		assert.NotErrorIs(t, err, compute.ErrCreateUnclear)
	}
	assert.Empty(t, f.requests())
}

func TestGetGone(t *testing.T) {
	c, _ := reply(t, 200, `{"instances": null}`)
	_, err := c.Get(context.Background(), "5")
	assert.ErrorIs(t, err, compute.ErrNoInstance)
}

// Anything unreadable must not look like "gone": the machine may still bill.
func TestGetUnreadableIsNotGone(t *testing.T) {
	for _, status := range []int{404, 410} {
		c, _ := reply(t, status, ``)
		_, err := c.Get(context.Background(), "5")
		require.Error(t, err, "%d", status)
		assert.NotErrorIs(t, err, compute.ErrNoInstance, "%d", status)
	}
	for _, body := range []string{``, `{}`, `{"success": false}`, `{"instances": {}}`, `{"instances": {"id": 6}}`, `{"instances": []}`, `{"error": "auth_error", "instances": null}`} {
		c, _ := reply(t, 200, body)
		_, err := c.Get(context.Background(), "5")
		require.Error(t, err, body)
		assert.NotErrorIs(t, err, compute.ErrNoInstance, body)
	}
}

// destroyer answers a delete with status and body, and the Get that follows with
// getStatus and getBody.
func destroyer(t *testing.T, status int, body string, getStatus int, getBody string) (*Client, *fake) {
	t.Helper()
	return serve(t, func(w http.ResponseWriter, r *http.Request, _ int) {
		if r.Method == "GET" {
			w.WriteHeader(getStatus)
			_, _ = io.WriteString(w, getBody)
			return
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	})
}

func methods(f *fake) []string {
	var out []string
	for _, r := range f.requests() {
		out = append(out, r.method+" "+r.path)
	}
	return out
}

const (
	deleted  = `{"success": true}`
	gone     = `{"instances": null}`
	existing = `{"instances": {"id": 5}}`
	// What the live API answers for a revoked key and for none.
	revoked = `{"success": false, "error": "auth_error", "msg": "Invalid user key"}`
	noLogin = `{"success": false, "error": "auth_error", "msg": "This action requires login."}`
)

func TestDestroy(t *testing.T) {
	c, f := destroyer(t, 200, deleted, 200, gone)

	require.NoError(t, c.Destroy(context.Background(), "5"))
	assert.Equal(t, []string{"DELETE /api/v0/instances/5/", "GET /api/v0/instances/5/"}, methods(f))
}

func TestDestroyConfirms(t *testing.T) {
	c, _ := destroyer(t, 200, deleted, 200, existing)
	assert.ErrorContains(t, c.Destroy(context.Background(), "5"), "still exists")

	for status, body := range map[int]string{404: ``, 500: ``, 200: `{}`} {
		c, _ = destroyer(t, 200, deleted, status, body)
		assert.Error(t, c.Destroy(context.Background(), "5"), "%d", status)
	}
	c, _ = destroyer(t, 200, deleted, 404, revoked)
	assert.ErrorIs(t, c.Destroy(context.Background(), "5"), compute.ErrAuth)
}

func TestDestroyFailureIsReported(t *testing.T) {
	for status, body := range map[int]string{200: `{"success": false}`, 404: ``, 429: ``, 500: ``} {
		for getStatus, getBody := range map[int]string{200: existing, 500: ``} {
			c, f := destroyer(t, status, body, getStatus, getBody)
			assert.Error(t, c.Destroy(context.Background(), "5"), "%d, get %d", status, getStatus)
			deletes := 0
			for _, r := range f.requests() {
				if r.method == "DELETE" {
					deletes++
				}
			}
			assert.Equal(t, 1, deletes, "retries belong to the caller: %d", status)
		}
	}
}

// A key that may not see the machine would get null from Get too.
func TestDestroyRefusedDoesNotAsk(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		auth   bool
	}{
		{status: 401},
		{status: 403},
		{status: 403, body: noLogin, auth: true},
		{status: 404, body: revoked, auth: true},
		{status: 200, body: revoked, auth: true},
	} {
		c, f := destroyer(t, tc.status, tc.body, 200, gone)
		err := c.Destroy(context.Background(), "5")
		require.Error(t, err, "%d %s", tc.status, tc.body)
		assert.Equal(t, tc.auth, errors.Is(err, compute.ErrAuth), "%d %s: %v", tc.status, tc.body, err)
		assert.Len(t, f.requests(), 1, "%d %s", tc.status, tc.body)
	}
}

func TestDestroyGoneIsFine(t *testing.T) {
	// However Vast words the refusal, an instance it no longer has is destroyed.
	for _, status := range []int{200, 400, 404, 500} {
		c, _ := destroyer(t, status, `{"success": false, "msg": "no such instance"}`, 200, gone)
		assert.NoError(t, c.Destroy(context.Background(), "5"), "%d", status)
	}
}

func TestRevokedKeyIsNotGone(t *testing.T) {
	c, _ := reply(t, 404, revoked)
	ctx := context.Background()

	_, err := c.Get(ctx, "5")
	assert.ErrorIs(t, err, compute.ErrAuth)
	assert.NotErrorIs(t, err, compute.ErrNoInstance)
	assert.ErrorIs(t, c.Destroy(ctx, "5"), compute.ErrAuth)
	_, err = c.Search(ctx, compute.Need{DiskGB: 1})
	assert.ErrorIs(t, err, compute.ErrAuth)
	_, err = c.List(ctx)
	assert.ErrorIs(t, err, compute.ErrAuth)

	c, _ = reply(t, 200, revoked)
	_, err = c.Search(ctx, compute.Need{DiskGB: 1})
	assert.ErrorIs(t, err, compute.ErrAuth)
	_, err = c.List(ctx)
	assert.ErrorIs(t, err, compute.ErrAuth)
}

func TestListStopsAfterTooManyPages(t *testing.T) {
	// A new token every time, so only the page count can end it.
	list := func(last int) (*Client, *fake) {
		return serve(t, func(w http.ResponseWriter, _ *http.Request, n int) {
			next := fmt.Sprintf(`"t%d"`, n)
			if n >= last {
				next = "null"
			}
			fmt.Fprintf(w, `{"instances": [{"id": %d}], "next_token": %s}`, n, next)
		})
	}
	c, _ := list(maxPages)
	got, err := c.List(context.Background())
	require.NoError(t, err)
	assert.Len(t, got, maxPages)

	c, f := list(maxPages + 1)
	got, err = c.List(context.Background())
	assert.ErrorContains(t, err, "pages")
	assert.Nil(t, got)
	assert.Len(t, f.requests(), maxPages)
}

func TestListAllPages(t *testing.T) {
	const token = "a+b/c=&d"
	c, f := serve(t, func(w http.ResponseWriter, r *http.Request, _ int) {
		if r.URL.Query().Get("after_token") == "" {
			_, _ = io.WriteString(w, `{"instances": [{"id": 1, "label": "satchel-a"}], "next_token": "`+strings.ReplaceAll(token, "&", `\u0026`)+`"}`)
			return
		}
		assert.Equal(t, token, r.URL.Query().Get("after_token"))
		_, _ = io.WriteString(w, `{"instances": [{"id": 2, "label": null, "actual_status": "exited"}], "next_token": null}`)
	})

	got, err := c.List(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []compute.Instance{{ID: "1", Label: "satchel-a"}, {ID: "2", Status: "exited", Dead: true}}, got)
	reqs := f.requests()
	require.Len(t, reqs, 2)
	assert.Equal(t, "/api/v1/instances/", reqs[0].path)
	assert.Empty(t, reqs[0].query)
}

func TestListNeverPartial(t *testing.T) {
	first := `{"instances": [{"id": 1}], "next_token": "a"}`
	for name, second := range map[string]string{
		"unreadable":   `<html>`,
		"no instances": `{"next_token": null}`,
		"no token":     `{"instances": []}`,
		"same token":   `{"instances": [], "next_token": "a"}`,
	} {
		c, f := serve(t, func(w http.ResponseWriter, _ *http.Request, n int) {
			if n == 1 {
				_, _ = io.WriteString(w, first)
				return
			}
			_, _ = io.WriteString(w, second)
		})
		got, err := c.List(context.Background())
		assert.Error(t, err, name)
		assert.Nil(t, got, name)
		assert.Len(t, f.requests(), 2, name)
	}
}

func TestNewHTTPClient(t *testing.T) {
	assert.Equal(t, 30*time.Second, New(config.VastConfig{}, nil).hc.Timeout)

	// A supplied client must not follow redirects for us, nor be changed.
	def, f := reply(t, 307, "")
	hc := &http.Client{}
	c := New(config.VastConfig{APIKey: testKey, BaseURL: def.base}, hc)
	_, err := c.Create(context.Background(), "1", createRequest())
	assert.ErrorIs(t, err, compute.ErrCreateUnclear)
	assert.Len(t, f.requests(), 1)
	assert.Nil(t, hc.CheckRedirect)
}
