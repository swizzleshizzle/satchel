// Package vast searches, rents, watches and ends GPU machines on Vast.ai. It
// spends the user's money, so it only ever rents verified datacenter machines,
// and it never reports a machine as gone or not rented unless Vast said so.
package vast

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"satchel/internal/config"
	"satchel/internal/proof"
)

var (
	// ErrOfferGone means nothing was rented and another offer may work.
	ErrOfferGone = errors.New("vast: the offer is gone")
	// ErrCreateUnclear means a machine may be running and billing: the caller
	// must look for the label.
	ErrCreateUnclear = errors.New("vast: a machine may or may not have been rented")
	// ErrNoInstance means the instance no longer exists.
	ErrNoInstance = errors.New("vast: no such instance")
	// ErrAuth means Vast did not accept the API key.
	ErrAuth = errors.New("vast: the API key was not accepted")
)

const (
	// hostingDatacenter is Vast's hosting_type for datacenter machines.
	hostingDatacenter = 1
	verified          = "verified"
	// A slower host bills for a long time while it downloads the session.
	minInetDownMbps = 200
	searchLimit     = 64
	maxOnstart      = 4048
	labelPrefix     = "satchel-"
	maxBody         = 8 << 20
	maxMessage      = 200
	// At 25 instances a page, far more than an account here would hold.
	maxPages = 100

	envBinURL  = "SATCHEL_BIN_URL"
	envAuthKey = "TS_AUTHKEY"
)

var (
	allowedEnv = []string{envBinURL, envAuthKey, "SATCHEL_SESSION", "SATCHEL_HOSTNAME", proof.Env}
	envName    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// Query says which offers are wanted. A zero field means no such filter, except
// NumGPUs, where 0 means 1, and DiskGB, which must be positive.
type Query struct {
	GPUName                              string
	NumGPUs                              int
	MaxDPH                               float64
	MinCUDA                              float64
	DiskGB, MinComputeCap, MaxComputeCap int
}

// Offer is a machine that can be rented. DPH is dollars per hour.
type Offer struct {
	ID         int64
	GPUName    string
	NumGPUs    int
	DPH        float64
	Datacenter bool
	CUDAMax    float64
	ComputeCap int
	// DownPerGB and UpPerGB are dollars per GB moved, -1 if unknown. They are not
	// part of DPH.
	DownPerGB, UpPerGB float64
}

// CreateRequest describes the instance to rent.
type CreateRequest struct {
	Image          string
	DiskGB         int
	Label, Onstart string
	Env            map[string]string
}

// Instance is a rented machine.
type Instance struct {
	ID     int64   `json:"id"`
	Label  string  `json:"label"`
	Status string  `json:"actual_status"`
	DPH    float64 `json:"dph_total"`
}

// Dead reports a status that the Vast docs say never reaches running.
func (i Instance) Dead() bool {
	switch i.Status {
	case "exited", "unknown", "offline":
		return true
	}
	return false
}

// Onstart is the script a rented machine runs to start the satchel agent. sum is
// the SHA-256, in hex, of the only binary that it may run.
func Onstart(sum string) string {
	return strings.Replace(onstart, "SUM", sum, 1)
}

// The base image may have none of the tools but python. What they print is
// thrown away, as it can hold the link, which is a credential. The binary is
// checked before it is run: every machine rented before had the key to the
// bucket it comes from.
const onstart = `bin=/opt/satchel/satchel
mkdir -p /opt/satchel
py=python3
command -v $py >/dev/null 2>&1 || py=python
get() {
  if command -v curl; then curl -fsSL "$SATCHEL_BIN_URL" -o "$1"
  elif command -v wget; then wget -q -O "$1" "$SATCHEL_BIN_URL"
  else
    $py -c 'import os, sys
try:
    from urllib.request import urlopen
except ImportError:
    from urllib2 import urlopen
open(sys.argv[1], "wb").write(urlopen(os.environ["SATCHEL_BIN_URL"]).read())' "$1"
  fi
} >/dev/null 2>&1
right() {
  if command -v sha256sum; then sum=$(sha256sum <"$1")
  else sum=$($py -c 'import hashlib, sys
print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$1")
  fi
  [ "${sum%% *}" = "SUM" ]
} >/dev/null 2>&1
# A restarted machine has the binary, and its link may have expired.
if ! right $bin; then
  n=0
  until get $bin.part && right $bin.part; do
    n=$((n+1))
    [ $n -ge 5 ] && break
    sleep 5
  done
  [ $n -lt 5 ] && mv $bin.part $bin
fi
if ! right $bin; then
  echo "satchel: could not download the home machine's satchel binary (its checksum has to match), so the agent was not started" >>/var/log/satchel.log
elif chmod +x $bin && $bin --help >/dev/null 2>&1; then
  nohup $bin agent serve >/var/log/satchel.log 2>&1 &
else
  echo "satchel: the satchel binary does not run here, so the agent was not started" >>/var/log/satchel.log
fi
`

// envString renders env as Vast wants it: one string of Docker flags.
func envString(env map[string]string) (string, error) {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	flags := make([]string, len(keys))
	for i, k := range keys {
		if !envName.MatchString(k) {
			return "", fmt.Errorf("env key %q is not a variable name", k)
		}
		// The value is not shown: it may be a key.
		if strings.ContainsAny(env[k], "'\r\n") {
			return "", fmt.Errorf("value of env %s contains a quote or a newline", k)
		}
		flags[i] = "-e " + k + "='" + env[k] + "'"
	}
	return strings.Join(flags, " "), nil
}

// Client talks to the Vast.ai API.
type Client struct {
	base, key string
	hc        http.Client
	retryWait time.Duration
}

// New returns a client. A nil hc gets a 30 second timeout.
func New(cfg config.VastConfig, hc *http.Client) *Client {
	c := &Client{base: strings.TrimRight(cfg.BaseURL, "/"), key: cfg.APIKey, retryWait: time.Second}
	if hc == nil {
		c.hc.Timeout = 30 * time.Second
	} else {
		c.hc = *hc // a copy, so the caller's client keeps its redirect policy
	}
	// Following a redirect of a create could rent twice.
	c.hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return c
}

func (c *Client) request(ctx context.Context, method, path string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// send makes one attempt. The status is set whenever Vast answered, even if the
// rest of the answer could not be read.
func (c *Client) send(req *http.Request) (int, []byte, error) {
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read the answer: %w", err)
	}
	if len(data) > maxBody {
		return resp.StatusCode, nil, errors.New("the answer is too large")
	}
	return resp.StatusCode, data, nil
}

// read is for requests that are safe to repeat: it tries once more after a 429
// or a 5xx. Create and Destroy must not use it.
func (c *Client) read(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	for attempt := 1; ; attempt++ {
		req, err := c.request(ctx, method, path, body)
		if err != nil {
			return 0, nil, err
		}
		status, data, err := c.send(req)
		if attempt == 2 || (status != http.StatusTooManyRequests && status < 500) {
			return status, data, err
		}
		select {
		case <-ctx.Done():
			return 0, nil, fmt.Errorf("status %d, gave up waiting to retry: %w", status, ctx.Err())
		case <-time.After(c.retryWait):
		}
	}
}

// refusal is what Vast says about a request it did not carry out.
type refusal struct {
	Msg   string `json:"msg"`
	Error string `json:"error"`
}

func parseRefusal(data []byte) refusal {
	var r refusal
	// An answer that is not this JSON simply has no message to show.
	_ = json.Unmarshal(data, &r)
	return r
}

// authRefused reports that Vast did not accept the key. The status does not say:
// a revoked key gets a 404 everywhere.
func authRefused(data []byte) bool { return parseRefusal(data).Error == "auth_error" }

// statusError describes a refused request, with Vast's own message unless that
// repeats the API key or one of the other secrets. It matches ErrAuth if the key
// was not accepted.
func (c *Client) statusError(status int, data []byte, secrets ...string) error {
	answer := parseRefusal(data)
	msg := cmp.Or(answer.Msg, answer.Error)
	// A shortened or re-encoded secret would not match as a whole.
	if lower := strings.ToLower(msg); strings.Contains(lower, "x-amz-") || strings.Contains(lower, "tskey-") ||
		proof.Redact(lower) != lower {
		msg = ""
	}
	// Checked before shortening, which could leave half a secret behind.
	for _, s := range append(secrets, c.key) {
		if s != "" && (strings.Contains(msg, s) || bytes.Contains(data, []byte(s))) {
			msg = ""
		}
	}
	if r := []rune(msg); len(r) > maxMessage {
		msg = string(r[:maxMessage]) + "..."
	}
	err := fmt.Errorf("status %d", status)
	if msg != "" {
		err = fmt.Errorf("status %d: %q", status, msg)
	}
	if authRefused(data) {
		err = fmt.Errorf("%w: %w", ErrAuth, err)
	}
	return err
}

type filter map[string]any

// Search returns the offers matching q, cheapest first.
func (c *Client) Search(ctx context.Context, q Query) ([]Offer, error) {
	if q.DiskGB <= 0 {
		return nil, fmt.Errorf("search offers: disk size must be positive, not %d GB", q.DiskGB)
	}
	q.NumGPUs = cmp.Or(q.NumGPUs, 1)
	q.GPUName = strings.ReplaceAll(q.GPUName, "_", " ")

	// type is the one filter match cannot check again: no field of an offer
	// reflects it.
	query := map[string]any{
		"datacenter":        filter{"eq": true},
		"verified":          filter{"eq": true},
		"rentable":          filter{"eq": true},
		"type":              "ondemand",
		"num_gpus":          filter{"eq": q.NumGPUs},
		"inet_down":         filter{"gte": minInetDownMbps},
		"allocated_storage": q.DiskGB,
		"order":             [][]string{{"dph_total", "asc"}},
		"limit":             searchLimit,
	}
	if q.GPUName != "" {
		query["gpu_name"] = filter{"eq": q.GPUName}
	}
	if q.MaxDPH != 0 {
		query["dph_total"] = filter{"lte": q.MaxDPH}
	}
	if q.MinCUDA != 0 {
		query["cuda_max_good"] = filter{"gte": q.MinCUDA}
	}
	capRange := filter{}
	if q.MinComputeCap != 0 {
		capRange["gte"] = q.MinComputeCap
	}
	if q.MaxComputeCap != 0 {
		capRange["lte"] = q.MaxComputeCap
	}
	if len(capRange) > 0 {
		query["compute_cap"] = capRange
	}

	body, err := json.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("search offers: %w", err)
	}
	status, data, err := c.read(ctx, http.MethodPost, "/api/v0/bundles/", body)
	if err != nil {
		return nil, fmt.Errorf("search offers: %w", err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("search offers: %w", c.statusError(status, data))
	}
	var answer struct {
		Offers []wireOffer `json:"offers"`
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return nil, fmt.Errorf("search offers: decode the answer: %w", err)
	}
	if answer.Offers == nil {
		return nil, fmt.Errorf("search offers: no offer list: %w", c.statusError(status, data))
	}
	var offers []Offer
	for _, w := range answer.Offers {
		if o, ok := w.match(q); ok {
			offers = append(offers, o)
		}
	}
	slices.SortStableFunc(offers, func(a, b Offer) int { return cmp.Compare(a.DPH, b.DPH) })
	return offers, nil
}

// wireOffer uses pointers to tell a missing field from a zero one.
type wireOffer struct {
	ID           *int64   `json:"id"`
	GPUName      *string  `json:"gpu_name"`
	NumGPUs      *int     `json:"num_gpus"`
	DPH          *float64 `json:"dph_total"`
	HostingType  *int     `json:"hosting_type"`
	Verification *string  `json:"verification"`
	CUDAMax      *float64 `json:"cuda_max_good"`
	ComputeCap   *int     `json:"compute_cap"`
	Rentable     *bool    `json:"rentable"`
	InetDown     *float64 `json:"inet_down"` // Mbps
	DiskSpace    *float64 `json:"disk_space"`
	DownCost     *float64 `json:"inet_down_cost"`
	UpCost       *float64 `json:"inet_up_cost"`
}

// match applies every filter again, so that a filter Vast renames or ignores
// cannot rent a machine that is unsuitable or too expensive.
func (w wireOffer) match(q Query) (Offer, bool) {
	// Without a price an offer would look free.
	if w.ID == nil || *w.ID <= 0 || w.DPH == nil || *w.DPH <= 0 ||
		w.InetDown == nil || *w.InetDown < minInetDownMbps ||
		w.DiskSpace == nil || *w.DiskSpace < float64(q.DiskGB) ||
		w.HostingType == nil || *w.HostingType != hostingDatacenter ||
		w.Verification == nil || *w.Verification != verified ||
		w.Rentable == nil || !*w.Rentable ||
		w.NumGPUs == nil || *w.NumGPUs != q.NumGPUs {
		return Offer{}, false
	}
	o := Offer{ID: *w.ID, NumGPUs: *w.NumGPUs, DPH: *w.DPH, Datacenter: true, DownPerGB: -1, UpPerGB: -1}
	if w.DownCost != nil {
		o.DownPerGB = *w.DownCost
	}
	if w.UpCost != nil {
		o.UpPerGB = *w.UpCost
	}
	if w.GPUName != nil {
		o.GPUName = *w.GPUName
	}
	if w.CUDAMax != nil {
		o.CUDAMax = *w.CUDAMax
	}
	if w.ComputeCap != nil {
		o.ComputeCap = *w.ComputeCap
	}
	switch {
	case q.GPUName != "" && o.GPUName != q.GPUName,
		q.MaxDPH != 0 && o.DPH > q.MaxDPH,
		q.MinCUDA != 0 && (w.CUDAMax == nil || o.CUDAMax < q.MinCUDA),
		q.MinComputeCap != 0 && (w.ComputeCap == nil || o.ComputeCap < q.MinComputeCap),
		q.MaxComputeCap != 0 && (w.ComputeCap == nil || o.ComputeCap > q.MaxComputeCap):
		return Offer{}, false
	}
	return o, true
}

// Create rents offerID and returns the instance ID. It never tries twice.
func (c *Client) Create(ctx context.Context, offerID int64, r CreateRequest) (int64, error) {
	fail := func(err error) (int64, error) {
		return 0, fmt.Errorf("rent offer %d: %w", offerID, err)
	}
	// A rental without our label could not be found again.
	if !strings.HasPrefix(r.Label, labelPrefix) {
		return fail(fmt.Errorf("label %q does not start with %q", r.Label, labelPrefix))
	}
	if r.DiskGB <= 0 {
		return fail(fmt.Errorf("disk size must be positive, not %d GB", r.DiskGB))
	}
	if len(r.Onstart) > maxOnstart {
		return fail(fmt.Errorf("onstart script is longer than %d characters", maxOnstart))
	}
	for k := range r.Env {
		if !slices.Contains(allowedEnv, k) {
			return fail(fmt.Errorf("env key %q may not be sent to Vast", k))
		}
	}
	// Without one the machine could never prove itself, and would bill for nothing.
	if secret, given := r.Env[proof.Env]; given {
		if _, err := proof.Parse(secret); err != nil {
			return fail(fmt.Errorf("env %s: %w", proof.Env, err))
		}
	}
	env, err := envString(r.Env)
	if err != nil {
		return fail(err)
	}
	body, err := json.Marshal(struct {
		Image         string `json:"image"`
		Disk          int    `json:"disk"`
		Label         string `json:"label"`
		Onstart       string `json:"onstart"`
		Env           string `json:"env"`
		CancelUnavail bool   `json:"cancel_unavail"`
	}{r.Image, r.DiskGB, r.Label, r.Onstart, env, true})
	if err != nil {
		return fail(err)
	}
	req, err := c.request(ctx, http.MethodPut, fmt.Sprintf("/api/v0/asks/%d/", offerID), body)
	if err != nil {
		return fail(err)
	}
	// Without GetBody the transport cannot replay the request on its own.
	req.GetBody = nil

	status, data, err := c.send(req)
	// A taken offer is answered with a 400. The message decides, not the status:
	// a revoked key gets a 404, which says nothing about the offer.
	noSuchAsk := status >= 400 && status < 500 && !authRefused(data) &&
		strings.Contains(parseRefusal(data).Msg, "no_such_ask")
	switch {
	case status == http.StatusGone || noSuchAsk:
		return fail(ErrOfferGone)
	case status >= 400 && status < 500 && status != http.StatusRequestTimeout:
		return fail(c.statusError(status, data, r.Env[envAuthKey], r.Env[envBinURL], r.Env[proof.Env]))
	}
	if ctxErr := ctx.Err(); err != nil && ctxErr != nil {
		return fail(fmt.Errorf("%w: %w: %w", ErrCreateUnclear, ctxErr, err))
	}
	if err != nil {
		return fail(fmt.Errorf("%w: %w", ErrCreateUnclear, err))
	}
	var answer struct {
		Success     bool  `json:"success"`
		NewContract int64 `json:"new_contract"`
	}
	if status >= 200 && status < 300 {
		if err := json.Unmarshal(data, &answer); err == nil && answer.Success && answer.NewContract > 0 {
			return answer.NewContract, nil
		}
	}
	return fail(fmt.Errorf("%w: %w", ErrCreateUnclear,
		c.statusError(status, data, r.Env[envAuthKey], r.Env[envBinURL], r.Env[proof.Env])))
}

func instancePath(id int64) string {
	return "/api/v0/instances/" + strconv.FormatInt(id, 10) + "/"
}

// Get returns one instance, or ErrNoInstance once it no longer exists.
func (c *Client) Get(ctx context.Context, id int64) (Instance, error) {
	fail := func(err error) (Instance, error) {
		return Instance{}, fmt.Errorf("get instance %d: %w", id, err)
	}
	status, data, err := c.read(ctx, http.MethodGet, instancePath(id), nil)
	if err != nil {
		return fail(err)
	}
	if status != http.StatusOK || authRefused(data) {
		return fail(c.statusError(status, data))
	}
	// Raw, to tell an explicit null (gone) from an answer without the field.
	var answer struct {
		Instances json.RawMessage `json:"instances"`
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return fail(fmt.Errorf("decode the answer: %w", err))
	}
	if string(answer.Instances) == "null" {
		return fail(ErrNoInstance)
	}
	var in Instance
	if err := json.Unmarshal(answer.Instances, &in); err != nil {
		return fail(fmt.Errorf("decode the answer: %w", err))
	}
	if in.ID != id {
		return fail(fmt.Errorf("the answer is about instance %d", in.ID))
	}
	return in, nil
}

// List returns every instance on the account, or an error: a partial list could
// hide a machine that is billing.
func (c *Client) List(ctx context.Context) ([]Instance, error) {
	var all []Instance
	path := "/api/v1/instances/"
	seen := map[string]bool{}
	for pages := 1; ; pages++ {
		status, data, err := c.read(ctx, http.MethodGet, path, nil)
		if err != nil {
			return nil, fmt.Errorf("list instances: %w", err)
		}
		if status != http.StatusOK || authRefused(data) {
			return nil, fmt.Errorf("list instances: %w", c.statusError(status, data))
		}
		var page struct {
			Instances []Instance      `json:"instances"`
			NextToken json.RawMessage `json:"next_token"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			return nil, fmt.Errorf("list instances: decode the answer: %w", err)
		}
		// A missing field is not the last page: it is an answer we don't know.
		if page.Instances == nil || page.NextToken == nil {
			return nil, errors.New("list instances: the answer lacks instances or next_token")
		}
		all = append(all, page.Instances...)
		if string(page.NextToken) == "null" {
			return all, nil
		}
		var token string
		if err := json.Unmarshal(page.NextToken, &token); err != nil {
			return nil, fmt.Errorf("list instances: decode next_token: %w", err)
		}
		if seen[token] {
			return nil, errors.New("list instances: the same next_token came back twice")
		}
		if pages == maxPages {
			return nil, fmt.Errorf("list instances: more than %d pages", maxPages)
		}
		seen[token] = true
		path = "/api/v1/instances/?" + url.Values{"after_token": {token}}.Encode()
	}
}

// Destroy ends an instance and its billing. It returns nil only once Get has
// confirmed that the instance is gone, because until then it may still bill; one
// that was already gone is not an error. It deletes once; retrying is up to the
// caller.
func (c *Client) Destroy(ctx context.Context, id int64) error {
	fail := func(err error) error {
		return fmt.Errorf("destroy instance %d: %w", id, err)
	}
	req, err := c.request(ctx, http.MethodDelete, instancePath(id), nil)
	if err != nil {
		return fail(err)
	}
	status, data, err := c.send(req)
	if err == nil {
		var answer struct {
			Success bool `json:"success"`
		}
		if status != http.StatusOK || json.Unmarshal(data, &answer) != nil || !answer.Success || authRefused(data) {
			err = c.statusError(status, data)
		}
	}
	// A key that may not delete the instance may not see it either, and Get
	// would then call it gone.
	if status == http.StatusUnauthorized || status == http.StatusForbidden || authRefused(data) {
		return fail(err)
	}

	_, getErr := c.Get(ctx, id)
	switch {
	case errors.Is(getErr, ErrNoInstance):
		return nil
	case getErr == nil:
		getErr = errors.New("the instance still exists")
	default:
		getErr = fmt.Errorf("could not confirm that it is gone: %w", getErr)
	}
	if err != nil {
		return fail(fmt.Errorf("%w; %w", err, getErr))
	}
	return fail(getErr)
}
