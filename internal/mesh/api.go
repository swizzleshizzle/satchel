// Package mesh connects a session to the user's tailnet: it mints keys, runs
// the tsnet node and serves what the user reaches through it.
//
// The tailnet also holds the user's own machines, so nothing here may change or
// delete a device that is not a session.
package mesh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
	"tailscale.com/util/dnsname"

	"satchel/internal/config"
	"satchel/internal/network"
)

const (
	defaultBaseURL = "https://api.tailscale.com"
	apiTimeout     = 30 * time.Second
	maxReply       = 16 << 20
	// maxKeyLifetime is short because a leaked key lets anyone join.
	maxKeyLifetime = 30 * time.Minute
)

func definite(code int) bool {
	return code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests
}

// refusal is an error that matches network.ErrRefused without saying so again.
type refusal struct{ error }

func (refusal) Is(target error) bool { return target == network.ErrRefused }

// API calls the part of the Tailscale API that satchel needs. Its errors never
// hold a key, secret or token.
type API struct {
	BaseURL string
	Tailnet string
	HTTP    *http.Client
	// OnRecord reports whether the device with this ID has proved to be an agent
	// that home started. Without it DeleteDeviceByHostname finds a device only by
	// the very hostname.
	OnRecord func(id string) (bool, error)
}

// NewAPI returns an API authenticated as the OAuth client in tc. It contacts
// nobody: a token is fetched at the first request, from BaseURL as it is then,
// and refreshed when it expires.
func NewAPI(ctx context.Context, tc config.TailscaleConfig) *API {
	a := &API{BaseURL: defaultBaseURL, Tailnet: tc.Tailnet}
	if a.Tailnet == "" {
		a.Tailnet = "-"
	}
	// The source outlives this call, so it must not end with ctx. Its client's
	// timeout bounds each token request instead.
	ctx = context.WithValue(context.WithoutCancel(ctx), oauth2.HTTPClient, &http.Client{Timeout: apiTimeout})
	source := oauth2.ReuseTokenSource(nil, &tokenSource{ctx: ctx, api: a, id: tc.OAuthClientID, secret: tc.OAuthClientSecret})
	a.HTTP = &http.Client{Timeout: apiTimeout, Transport: &signedIn{&oauth2.Transport{Source: source}}}
	return a
}

// signedIn waits for a token no longer than for the request that needs it, which
// oauth2.Transport by itself does not.
type signedIn struct{ next *oauth2.Transport }

func (t *signedIn) RoundTrip(req *http.Request) (*http.Response, error) {
	// A token that comes too late is there for the next request.
	got := make(chan error, 1)
	go func() {
		_, err := t.next.Source.Token()
		got <- err
	}()
	var err error
	select {
	case err = <-got:
	case <-req.Context().Done():
		err = req.Context().Err()
	}
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	return t.next.RoundTrip(req)
}

// tokenSource fetches client-credentials tokens.
type tokenSource struct {
	ctx        context.Context
	api        *API
	id, secret string
}

// Token cleans up a refusal here, where the secret is known: the library's own
// error quotes the whole response body.
func (s *tokenSource) Token() (*oauth2.Token, error) {
	cc := clientcredentials.Config{
		ClientID:     s.id,
		ClientSecret: s.secret,
		TokenURL:     s.api.BaseURL + "/api/v2/oauth/token",
		AuthStyle:    oauth2.AuthStyleInParams,
	}
	token, err := cc.Token(s.ctx)
	var refused *oauth2.RetrieveError
	if errors.As(err, &refused) {
		msg := apiMessage(refused.Body)
		if msg == "" {
			msg = refused.ErrorDescription
		}
		err := fmt.Errorf("oauth token: %s: %s", refused.Response.Status, redact(msg, s.secret))
		if definite(refused.Response.StatusCode) {
			return nil, refusal{err}
		}
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("oauth token: %w", err)
	}
	return token, nil
}

var tailscaleKey = regexp.MustCompile(`tskey-[A-Za-z0-9_-]+`)

// redact removes Tailscale keys and the given secrets from text that came from
// outside.
func redact(text string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	return tailscaleKey.ReplaceAllString(text, "[redacted]")
}

// apiMessage is the message of a Tailscale error body. The rest of the body is
// never shown, because it may repeat what was sent.
func apiMessage(body []byte) string {
	var reply struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &reply) != nil {
		return ""
	}
	return reply.Message
}

// statusError is a reply other than 2xx.
type statusError struct {
	code    int
	status  string
	message string
}

func (e *statusError) Is(target error) bool { return target == network.ErrRefused && definite(e.code) }

func (e *statusError) Error() string {
	if e.message == "" {
		return e.status
	}
	return e.status + ": " + e.message
}

// call sends in as JSON, if not nil, and decodes the reply into out, if not
// nil. The segments of path are escaped here.
func (a *API) call(ctx context.Context, method string, path []string, in, out any) error {
	target := a.BaseURL + "/api/v2"
	for _, segment := range path {
		target += "/" + url.PathEscape(segment)
	}
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return fmt.Errorf("tailscale API: %w", err)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("tailscale API: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxReply))
	if err != nil {
		return fmt.Errorf("tailscale API: read reply: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &statusError{code: resp.StatusCode, status: resp.Status, message: redact(apiMessage(data))}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("tailscale API: decode reply: %w", err)
	}
	return nil
}

type createDevice struct {
	Reusable      bool     `json:"reusable"`
	Ephemeral     bool     `json:"ephemeral"`
	Preauthorized bool     `json:"preauthorized"`
	Tags          []string `json:"tags"`
}

type createKeyRequest struct {
	Capabilities struct {
		Devices struct {
			Create createDevice `json:"create"`
		} `json:"devices"`
	} `json:"capabilities"`
	ExpirySeconds int64 `json:"expirySeconds"`
}

// SessionKey returns a key that one agent of a session can join with.
func (a *API) SessionKey(ctx context.Context, ttl time.Duration) (string, error) {
	return a.MintKey(ctx, []string{tagSession}, ttl)
}

// HomeKey returns a key that satchel on the home machine can join with.
func (a *API) HomeKey(ctx context.Context, ttl time.Duration) (string, error) {
	return a.MintKey(ctx, []string{tagCLI}, ttl)
}

// MintKey creates a single-use auth key for an ephemeral, preauthorized node
// with the given tags. The key lasts ttl, at most 30 minutes.
func (a *API) MintKey(ctx context.Context, tags []string, ttl time.Duration) (string, error) {
	// Tailscale reads an expiry of 0 as its default of 90 days.
	if ttl < time.Second || ttl > maxKeyLifetime {
		return "", fmt.Errorf("mint tailnet key: lifetime %s is not between 1s and %s", ttl, maxKeyLifetime)
	}
	if len(tags) == 0 {
		return "", errors.New("mint tailnet key: no tags")
	}
	req := createKeyRequest{ExpirySeconds: int64(ttl / time.Second)}
	req.Capabilities.Devices.Create = createDevice{Ephemeral: true, Preauthorized: true, Tags: tags}
	var reply struct {
		Key string `json:"key"`
	}
	if err := a.call(ctx, http.MethodPost, []string{"tailnet", a.Tailnet, "keys"}, req, &reply); err != nil {
		return "", fmt.Errorf("mint tailnet key: %w", err)
	}
	if reply.Key == "" {
		return "", errors.New("mint tailnet key: the reply holds no key")
	}
	return reply.Key, nil
}

type device struct {
	ID       string   `json:"id"`
	NodeID   string   `json:"nodeId"`
	Name     string   `json:"name"`
	Hostname string   `json:"hostname"`
	Tags     []string `json:"tags"`
}

func (a *API) devices(ctx context.Context) ([]device, error) {
	var reply struct {
		Devices []device `json:"devices"`
	}
	if err := a.call(ctx, http.MethodGet, []string{"tailnet", a.Tailnet, "devices"}, nil, &reply); err != nil {
		return nil, fmt.Errorf("list tailnet devices: %w", err)
	}
	return reply.Devices, nil
}

// SessionDevices returns every device with the session tag.
func (a *API) SessionDevices(ctx context.Context) ([]network.Device, error) {
	devices, err := a.devices(ctx)
	if err != nil {
		return nil, err
	}
	var all []network.Device
	for _, d := range devices {
		if slices.Contains(d.Tags, tagSession) {
			all = append(all, network.Device{ID: d.NodeID, Name: d.Name, Hostname: d.Hostname})
		}
	}
	return all, nil
}

// DeleteDeviceByHostname removes the session devices called hostname; it is not
// an error if there are none. A device of that name without the session tag is
// one of the user's own machines: it is left alone and reported as an error.
//
// Tailscale makes a device's name from a cleaned form of its hostname, so one that
// spells it differently keeps the name from an agent too. Such a session device is
// removed as well, unless it is on record: it may be another agent's, and is
// deleted by its ID when that is given up.
func (a *API) DeleteDeviceByHostname(ctx context.Context, hostname string) error {
	if hostname == "" {
		return errors.New("delete tailnet device: no hostname")
	}
	devices, err := a.devices(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, d := range devices {
		if d.Hostname != hostname && !a.squats(d, hostname) {
			continue
		}
		if !slices.Contains(d.Tags, tagSession) {
			errs = append(errs, refusal{fmt.Errorf("device %q has hostname %q but not %s: left alone", d.Name, hostname, tagSession)})
			continue
		}
		id := d.NodeID
		if id == "" {
			id = d.ID
		}
		if id == "" {
			errs = append(errs, fmt.Errorf("device %q has no ID", d.Name))
			continue
		}
		if err := a.deleteDevice(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("delete tailnet device %q: %w", d.Name, err))
		}
	}
	return errors.Join(errs...)
}

// squats reports whether d is a session device that nobody knows and that has the
// name of hostname in the tailnet by calling itself that in another spelling.
func (a *API) squats(d device, hostname string) bool {
	if a.OnRecord == nil || d.NodeID == "" || !respells(d, hostname) || !slices.Contains(d.Tags, tagSession) {
		return false
	}
	known, err := a.OnRecord(d.NodeID)
	// If that cannot be told, the device may be an agent's.
	return err == nil && !known
}

// respells reports whether d has the name of hostname in the tailnet by calling
// itself that in another spelling. The name alone does not say so: Tailscale numbers
// the devices of one hostname, and satchel-demo-1 may be the second satchel-demo or
// the session demo-1.
func respells(d device, hostname string) bool {
	name, _, _ := strings.Cut(d.Name, ".")
	return strings.EqualFold(name, hostname) && dnsname.SanitizeHostname(d.Hostname) == hostname
}

// DeleteUnproven removes the session devices called hostname, in any spelling, whose
// IDs are not known, as no agent has proved itself from them. It is not an error if
// there are none, and a device without the session tag is left alone.
func (a *API) DeleteUnproven(ctx context.Context, hostname string, known func(id string) bool) error {
	devices, err := a.devices(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, d := range devices {
		if d.Hostname != hostname && !respells(d, hostname) || !slices.Contains(d.Tags, tagSession) {
			continue
		}
		if d.NodeID == "" {
			errs = append(errs, fmt.Errorf("device %q has no ID, so it may be one that is in use", d.Name))
			continue
		}
		if known(d.NodeID) {
			continue
		}
		if err := a.deleteDevice(ctx, d.NodeID); err != nil {
			errs = append(errs, fmt.Errorf("delete tailnet device %q: %w", d.Name, err))
		}
	}
	return errors.Join(errs...)
}

// deleteDevice removes the device with this ID, which must be a session's. One
// that is gone already, as Tailscale removes ephemeral nodes, is not an error.
func (a *API) deleteDevice(ctx context.Context, id string) error {
	err := a.call(ctx, http.MethodDelete, []string{"device", id}, nil, nil)
	if notFound(err) {
		return nil
	}
	return err
}

func notFound(err error) bool {
	var status *statusError
	return errors.As(err, &status) && status.code == http.StatusNotFound
}

// DeleteDevice removes the session device with this ID, the one that DialSession
// returned, whatever it calls itself by now. It is not an error if it is gone. One
// that does not have the session tag any more is left alone, without an error: only
// the user can have changed that, and it would come back at each command.
func (a *API) DeleteDevice(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("delete tailnet device: no ID")
	}
	var d device
	err := a.call(ctx, http.MethodGet, []string{"device", id}, nil, &d)
	switch {
	case notFound(err):
		return nil
	case err == nil && !slices.Contains(d.Tags, tagSession):
		return nil
	case err == nil:
		err = a.deleteDevice(ctx, id)
	}
	if err != nil {
		return fmt.Errorf("delete tailnet device %s: %w", id, err)
	}
	return nil
}
