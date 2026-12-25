package vast

import (
	"context"
	"encoding/json"
	"errors"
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

func createRequest() CreateRequest {
	return CreateRequest{
		Image:   "example/image:1",
		DiskGB:  30,
		Label:   testLabel,
		Onstart: Onstart(),
		Env: map[string]string{
			"SATCHEL_BIN_URL":  testBinURL,
			"TS_AUTHKEY":       testAuthKey,
			"SATCHEL_SESSION":  "work",
			"SATCHEL_HOSTNAME": "satchel-work",
		},
	}
}

// offer is an answer entry that passes every filter of fullQuery.
func offer() map[string]any {
	return map[string]any{
		"id": 1, "gpu_name": "RTX 4090", "num_gpus": 1, "dph_total": 0.5,
		"hosting_type": 1, "verification": "verified", "cuda_max_good": 12.6,
		"compute_cap": 890, "rentable": true,
	}
}

func fullQuery() Query {
	return Query{GPUName: "RTX_4090", NumGPUs: 1, MaxDPH: 0.6, MinCUDA: 12.4, DiskGB: 30, MinComputeCap: 500, MaxComputeCap: 999}
}

func offersJSON(t *testing.T, offers ...map[string]any) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"offers": append([]map[string]any{}, offers...)})
	require.NoError(t, err)
	return string(b)
}

func ids(offers []Offer) []int64 {
	var out []int64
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

	got, err := c.Search(context.Background(), Query{DiskGB: 30})
	require.NoError(t, err)
	assert.Equal(t, []int64{1}, ids(got))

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
		"compute_cap": 1000, "rentable": false,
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
	good := offer()
	good["id"] = 7
	c, _ := reply(t, 200, offersJSON(t, append(bad, low, good)...))

	got, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	assert.Equal(t, []Offer{{ID: 7, GPUName: "RTX 4090", NumGPUs: 1, DPH: 0.5, Datacenter: true, CUDAMax: 12.6, ComputeCap: 890}}, got)
}

func TestSearchSortsByPrice(t *testing.T) {
	a, b := offer(), offer()
	a["id"], a["dph_total"] = 1, 0.5
	b["id"], b["dph_total"] = 2, 0.3
	c, _ := reply(t, 200, offersJSON(t, a, b))

	got, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	assert.Equal(t, []int64{2, 1}, ids(got))
}

func TestSearchGPUNameUsesSpaces(t *testing.T) {
	c, f := reply(t, 200, offersJSON(t, offer()))

	got, err := c.Search(context.Background(), Query{GPUName: "RTX_4090", DiskGB: 30})
	require.NoError(t, err)
	assert.Len(t, got, 1)
	assert.Equal(t, map[string]any{"eq": "RTX 4090"}, jsonBody(t, f.requests()[0])["gpu_name"])
}

func TestSearchSendsComputeCapRange(t *testing.T) {
	c, f := reply(t, 200, offersJSON(t))

	_, err := c.Search(context.Background(), fullQuery())
	require.NoError(t, err)
	_, err = c.Search(context.Background(), Query{DiskGB: 30, MaxComputeCap: 999})
	require.NoError(t, err)

	body := jsonBody(t, f.requests()[0])
	assert.Equal(t, map[string]any{"gte": 500.0, "lte": 999.0}, body["compute_cap"])
	assert.Equal(t, map[string]any{"lte": 0.6}, body["dph_total"])
	assert.Equal(t, map[string]any{"gte": 12.4}, body["cuda_max_good"])
	assert.Equal(t, map[string]any{"lte": 999.0}, jsonBody(t, f.requests()[1])["compute_cap"])
}

func TestSearchNeedsDisk(t *testing.T) {
	c, f := reply(t, 200, offersJSON(t))

	_, err := c.Search(context.Background(), Query{})
	assert.Error(t, err)
	assert.Empty(t, f.requests())
}

func TestSearchParsesRecordedResponse(t *testing.T) {
	recording, err := os.ReadFile("testdata/search.json")
	require.NoError(t, err)
	c, _ := reply(t, 200, string(recording))

	got, err := c.Search(context.Background(), Query{GPUName: "RTX_3090", DiskGB: 30})
	require.NoError(t, err)
	require.Equal(t, []int64{1004, 1005, 1006}, ids(got))
	assert.Equal(t, Offer{ID: 1004, GPUName: "RTX 3090", NumGPUs: 1, DPH: 0.2710370370370371, Datacenter: true, CUDAMax: 13.3, ComputeCap: 860}, got[0])
}

func TestSearchRejectsAnswerWithoutOffers(t *testing.T) {
	c, _ := reply(t, 200, `{"success": false, "msg": "bad filter"}`)

	_, err := c.Search(context.Background(), Query{DiskGB: 30})
	assert.ErrorContains(t, err, "bad filter")
}

func TestOversizedAnswer(t *testing.T) {
	c, _ := reply(t, 200, `{"offers": []}`+strings.Repeat(" ", maxBody))

	_, err := c.Search(context.Background(), Query{DiskGB: 30})
	assert.ErrorContains(t, err, "too large")
}

func TestRetriesReadsOnce(t *testing.T) {
	calls := map[string]struct {
		ok  string
		run func(*Client) error
	}{
		"search": {`{"offers": []}`, func(c *Client) error { _, err := c.Search(context.Background(), Query{DiskGB: 1}); return err }},
		"get":    {`{"instances": {"id": 5}}`, func(c *Client) error { _, err := c.Get(context.Background(), 5); return err }},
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
	c, f := reply(t, 200, `{"success": true, "new_contract": 5, "offers": [], "instances": {"id": 5}}`)
	ctx := context.Background()

	_, err := c.Search(ctx, Query{DiskGB: 1})
	require.NoError(t, err)
	_, err = c.Create(ctx, 1, createRequest())
	require.NoError(t, err)
	_, err = c.Get(ctx, 5)
	require.NoError(t, err)
	require.NoError(t, c.Destroy(ctx, 5))
	_, err = c.List(ctx) // the shared answer is no list; only the header matters
	require.Error(t, err)

	reqs := f.requests()
	require.Len(t, reqs, 5)
	for _, r := range reqs {
		assert.Equal(t, "Bearer "+testKey, r.auth, r.path)
	}
}

func TestCreate(t *testing.T) {
	c, f := reply(t, 200, `{"success": true, "new_contract": 42}`)

	id, err := c.Create(context.Background(), 1004, createRequest())
	require.NoError(t, err)
	assert.Equal(t, int64(42), id)

	reqs := f.requests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "PUT", reqs[0].method)
	assert.Equal(t, "/api/v0/asks/1004/", reqs[0].path)
	assert.Equal(t, map[string]any{
		"image":          "example/image:1",
		"disk":           30.0,
		"label":          testLabel,
		"onstart":        Onstart(),
		"cancel_unavail": true,
		"env": "-e SATCHEL_BIN_URL='" + testBinURL + "' -e SATCHEL_HOSTNAME='satchel-work'" +
			" -e SATCHEL_SESSION='work' -e TS_AUTHKEY='" + testAuthKey + "'",
	}, jsonBody(t, reqs[0]))
}

// refused asserts that Create fails without sending anything.
func refused(t *testing.T, change func(*CreateRequest)) {
	t.Helper()
	c, f := reply(t, 200, `{"success": true, "new_contract": 42}`)
	req := createRequest()
	change(&req)

	_, err := c.Create(context.Background(), 1, req)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrCreateUnclear)
	assert.NotContains(t, err.Error(), testAuthKey)
	assert.Empty(t, f.requests())
}

func TestCreateSendsOnlyAllowedEnv(t *testing.T) {
	refused(t, func(r *CreateRequest) { r.Env["AWS_SECRET_ACCESS_KEY"] = "x" })
	refused(t, func(r *CreateRequest) { r.Env["TS_AUTHKEY"] = testAuthKey + "'" })
}

func TestCreateRefusesBadRequest(t *testing.T) {
	refused(t, func(r *CreateRequest) { r.Label = "" })
	refused(t, func(r *CreateRequest) { r.Label = "work-0a1b2c3d" })
	refused(t, func(r *CreateRequest) { r.DiskGB = 0 })
	refused(t, func(r *CreateRequest) { r.Onstart = strings.Repeat("x", 4049) })
}

func TestCreateUnclear(t *testing.T) {
	cases := []struct {
		status        int
		body          string
		gone, unclear bool
	}{
		{status: 404, gone: true},
		{status: 410, gone: true},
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
		id, err := c.Create(context.Background(), 1, createRequest())
		require.Error(t, err, "%d %s", tc.status, tc.body)
		assert.Zero(t, id)
		assert.Equal(t, tc.gone, errors.Is(err, ErrOfferGone), "gone: %d %s: %v", tc.status, tc.body, err)
		assert.Equal(t, tc.unclear, errors.Is(err, ErrCreateUnclear), "unclear: %d %s: %v", tc.status, tc.body, err)
		assert.Len(t, f.requests(), 1, "%d %s", tc.status, tc.body)
	}

	// A dropped connection.
	c, f := serve(t, func(http.ResponseWriter, *http.Request, int) { panic(http.ErrAbortHandler) })
	_, err := c.Create(context.Background(), 1, createRequest())
	assert.ErrorIs(t, err, ErrCreateUnclear)
	assert.Len(t, f.requests(), 1)
}

func TestCreateShowsVastMessage(t *testing.T) {
	c, _ := reply(t, 400, `{"success": false, "msg": "insufficient credit `+strings.Repeat("x", 1000)+`"}`)

	_, err := c.Create(context.Background(), 1, createRequest())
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
				_, err := c.Create(context.Background(), 1, createRequest())
				require.Error(t, err)
				assert.NotContains(t, err.Error(), secret[:8], "create %d", status)
			}
		}
	}
	c, _ := reply(t, 401, `{"error": "bad key `+testKey+`"}`)
	_, err := c.Get(context.Background(), 1)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), testKey)
}

func TestCreateContextEnds(t *testing.T) {
	for _, want := range []error{context.DeadlineExceeded, context.Canceled} {
		release := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		if want == context.DeadlineExceeded {
			ctx, cancel = context.WithTimeout(context.Background(), 200*time.Millisecond)
		}
		c, _ := serve(t, func(http.ResponseWriter, *http.Request, int) {
			if want == context.Canceled {
				cancel()
			}
			<-release
		})

		_, err := c.Create(ctx, 1, createRequest())
		assert.ErrorIs(t, err, ErrCreateUnclear)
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

func TestOnstart(t *testing.T) {
	assert.Equal(t, `mkdir -p /opt/satchel && curl -fsSL "$SATCHEL_BIN_URL" -o /opt/satchel/satchel && chmod +x /opt/satchel/satchel && nohup /opt/satchel/satchel agent serve >/var/log/satchel.log 2>&1 &`, Onstart())
}

func TestDead(t *testing.T) {
	for _, s := range []string{"exited", "unknown", "offline"} {
		assert.True(t, Instance{Status: s}.Dead(), s)
	}
	for _, s := range []string{"", "created", "loading", "running"} {
		assert.False(t, Instance{Status: s}.Dead(), s)
	}
}

func TestGet(t *testing.T) {
	c, f := reply(t, 200, `{"instances": {"id": 5, "label": "satchel-work-0a1b2c3d", "actual_status": "running", "dph_total": 0.3}}`)

	got, err := c.Get(context.Background(), 5)
	require.NoError(t, err)
	assert.Equal(t, Instance{ID: 5, Label: testLabel, Status: "running", DPH: 0.3}, got)
	assert.Equal(t, "GET", f.requests()[0].method)
	assert.Equal(t, "/api/v0/instances/5/", f.requests()[0].path)

	c, _ = reply(t, 200, `{"instances": {"id": 5, "label": null, "actual_status": null}}`)
	got, err = c.Get(context.Background(), 5)
	require.NoError(t, err)
	assert.Equal(t, Instance{ID: 5}, got)
}

func TestGetGone(t *testing.T) {
	for status, body := range map[int]string{200: `{"instances": null}`, 404: ``} {
		c, _ := reply(t, status, body)
		_, err := c.Get(context.Background(), 5)
		assert.ErrorIs(t, err, ErrNoInstance, "%d", status)
	}
}

// Anything unreadable must not look like "gone": the machine may still bill.
func TestGetUnreadableIsNotGone(t *testing.T) {
	for _, body := range []string{``, `{}`, `{"success": false}`, `{"instances": {}}`, `{"instances": {"id": 6}}`, `{"instances": []}`} {
		c, _ := reply(t, 200, body)
		_, err := c.Get(context.Background(), 5)
		require.Error(t, err, body)
		assert.NotErrorIs(t, err, ErrNoInstance, body)
	}
}

func TestDestroy(t *testing.T) {
	c, f := reply(t, 200, `{"success": true}`)

	require.NoError(t, c.Destroy(context.Background(), 5))
	reqs := f.requests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "DELETE", reqs[0].method)
	assert.Equal(t, "/api/v0/instances/5/", reqs[0].path)
}

func TestDestroyFailureIsReported(t *testing.T) {
	for status, body := range map[int]string{200: `{"success": false}`, 401: ``, 429: ``, 500: ``} {
		c, f := serve(t, func(w http.ResponseWriter, r *http.Request, _ int) {
			if r.Method == "GET" {
				_, _ = io.WriteString(w, `{"instances": {"id": 5}}`)
				return
			}
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		})
		assert.Error(t, c.Destroy(context.Background(), 5), "%d", status)
		deletes := 0
		for _, r := range f.requests() {
			if r.method == "DELETE" {
				deletes++
			}
		}
		assert.Equal(t, 1, deletes, "retries belong to the caller: %d", status)
	}
}

func TestDestroyGoneIsFine(t *testing.T) {
	c, _ := reply(t, 404, ``)
	assert.NoError(t, c.Destroy(context.Background(), 5))

	// However Vast words the refusal, an instance it no longer has is destroyed.
	for _, status := range []int{200, 400} {
		c, _ = serve(t, func(w http.ResponseWriter, r *http.Request, _ int) {
			if r.Method == "GET" {
				_, _ = io.WriteString(w, `{"instances": null}`)
				return
			}
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"success": false, "msg": "no such instance"}`)
		})
		assert.NoError(t, c.Destroy(context.Background(), 5), "%d", status)
	}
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
	assert.Equal(t, []Instance{{ID: 1, Label: "satchel-a"}, {ID: 2, Status: "exited"}}, got)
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
	_, err := c.Create(context.Background(), 1, createRequest())
	assert.ErrorIs(t, err, ErrCreateUnclear)
	assert.Len(t, f.requests(), 1)
	assert.Nil(t, hc.CheckRedirect)
}
