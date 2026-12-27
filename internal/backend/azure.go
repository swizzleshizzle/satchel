package backend

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"satchel/internal/config"
)

// AzureKind is the kind of a replica in Azure Blob Storage.
const AzureKind = "azure-blob"

const (
	// azureVersion is the version of Azure's API that is spoken and signed for.
	azureVersion = "2021-12-02"
	// lentFor is how long an agent can use the token it is lent. Every order that
	// has it use storage brings a new one, so this only has to outlast the longest
	// save or restore.
	lentFor = 24 * time.Hour
	// ownFor is how long the token of a single request is valid, which is signed
	// for it.
	ownFor = time.Hour
	// earlier is how long before now a token starts, for a clock that is wrong.
	earlier = 15 * time.Minute
	// azureTries is how often a request is sent that fails in a way that may pass.
	azureTries = 5
	// maxListing is far above what a page of 5000 names can take.
	maxListing = 64 << 20
)

// Azure keeps objects in one container of an Azure storage account. Whoever has
// the account's key can sign tokens, each for one container and some rights. All
// requests are made with such a token: home signs its own, and an agent has only
// one that home has signed.
type Azure struct {
	name, account, container string
	base                     string // the address of the account
	key                      []byte // nil if there is only the token
	token                    string
	client                   *http.Client
	pause                    time.Duration // before the first repetition
}

var (
	azureAccount   = regexp.MustCompile(`^[a-z0-9]{3,24}$`)
	azureContainer = regexp.MustCompile(`^[a-z0-9](?:-?[a-z0-9]){2,62}$`)
)

// NewAzure returns a backend for the container described by rc. It makes no
// network calls. Its errors do not quote the config, where a key may be in the
// wrong place.
func NewAzure(rc config.ReplicaConfig) (*Azure, error) {
	fail := func(why string) (*Azure, error) { return nil, fmt.Errorf("replica %q: %s", rc.Name, why) }
	switch {
	case !azureAccount.MatchString(rc.Account):
		return fail("account is not the name of a storage account: 3 to 24 lowercase letters and digits")
	case !azureContainer.MatchString(rc.Container) || len(rc.Container) > 63:
		return fail("container is not a container's name: 3 to 63 lowercase letters, digits and single hyphens")
	case rc.AccountKey == "" && rc.Token == "":
		return fail("account_key is empty")
	}
	address, secure := rc.Address()
	scheme := "https://"
	if !secure {
		scheme = "http://"
	}
	base := scheme + cmp.Or(address, rc.Account+".blob.core.windows.net")
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || strings.Contains(address, "://") ||
		strings.ContainsAny(base, "?#") {
		return fail("endpoint is not an address such as https://ACCOUNT.blob.core.windows.net")
	}
	// The token goes with every request, and anyone who reads it can use it.
	if rc.Unprotected() {
		return fail("endpoint must start with https:// (http:// is allowed only to this machine itself)")
	}
	a := &Azure{
		name: rc.Name, account: rc.Account, container: rc.Container, base: base,
		token: rc.Token, pause: 500 * time.Millisecond,
	}
	if rc.AccountKey != "" {
		if a.key, err = base64.StdEncoding.DecodeString(rc.AccountKey); err != nil || len(a.key) == 0 {
			return fail("account_key is not a key as Azure shows it: some of it may be missing")
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 16
	transport.ResponseHeaderTimeout = time.Minute
	transport.DisableCompression = true // sizes are those of what is stored
	a.client = &http.Client{
		Transport: transport,
		// Another place would be sent the token.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return a, nil
}

// Lend is rcs as an agent is to have them: with a token for the one container
// instead of the key to a whole Azure account. The token can read, write and
// list, but not delete.
func Lend(rcs []config.ReplicaConfig) []config.ReplicaConfig {
	lent := slices.Clone(rcs)
	for i, rc := range lent {
		if rc.Kind != AzureKind {
			continue
		}
		lent[i].AccountKey = ""
		// The agent refuses a replica without a key or token. One that cannot be
		// opened here has already stopped the command.
		if a, err := NewAzure(rc); err == nil && a.key != nil {
			lent[i].Token = a.signFor("rcwl", "", lentFor)
		}
	}
	return lent
}

func (a *Azure) signFor(rights, name string, ttl time.Duration) string {
	now := time.Now()
	return a.sign(rights, name, now.Add(-earlier), now.Add(ttl))
}

// sign returns a token, Azure's "service SAS", with these rights from then until
// then: for the object with this name, or for the container if name is empty. An
// account can demand that tokens have a start.
func (a *Azure) sign(rights, name string, from, until time.Time) string {
	what, resource := "c", "/blob/"+a.account+"/"+a.container
	if name != "" {
		what, resource = "b", resource+"/"+name
	}
	protocol := "https"
	if strings.HasPrefix(a.base, "http://") {
		protocol = "https,http"
	}
	const layout = "2006-01-02T15:04:05Z"
	start, expiry := from.UTC().Format(layout), until.UTC().Format(layout)
	mac := hmac.New(sha256.New, a.key)
	io.WriteString(mac, strings.Join([]string{
		rights, start, expiry, resource, "", "", protocol, azureVersion, what,
		"", "", "", "", "", "", "", // a snapshot, a scope of encryption, and headers of the reply
	}, "\n"))
	return url.Values{
		"sv": {azureVersion}, "sr": {what}, "sp": {rights}, "st": {start}, "se": {expiry}, "spr": {protocol},
		"sig": {base64.StdEncoding.EncodeToString(mac.Sum(nil))},
	}.Encode()
}

// address is that of the object, or of the container if name is empty, without
// a token.
func (a *Azure) address(name string) string {
	at := a.base + "/" + a.container
	if name != "" {
		parts := strings.Split(name, "/")
		for i, p := range parts {
			parts[i] = url.PathEscape(p)
		}
		at += "/" + strings.Join(parts, "/")
	}
	return at
}

// azureError is a refusal by Azure. The code names the reason.
type azureError struct {
	status int
	code   string
}

func (e azureError) Error() string {
	if e.code == "" {
		return fmt.Sprintf("status %d without an error of Azure's: check the endpoint", e.status)
	}
	hint := ""
	switch e.code {
	case "AuthenticationFailed":
		hint = " (check account and account_key, and this machine's clock)"
	case "KeyBasedAuthenticationNotPermitted":
		hint = " (the storage account does not allow access with its key)"
	case "ContainerNotFound":
		hint = " (make the container first)"
	case "LeaseIdMissing":
		hint = " (someone holds a lease on it: break that in the Azure portal)"
	case "BlobArchived":
		hint = " (it was moved to the archive tier: move it back in the Azure portal)"
	}
	return fmt.Sprintf("Azure answered %d %.100s%s", e.status, e.code, hint)
}

func (e azureError) passing() bool {
	return e.status == http.StatusRequestTimeout || e.status == http.StatusTooManyRequests || e.status >= 500
}

// do sends a request, again if it fails in a way that may pass. All requests here
// may be repeated. The caller closes the body of the reply, whose status is one
// of success.
func (a *Azure) do(ctx context.Context, method, name string, query url.Values, body []byte) (*http.Response, error) {
	pause := a.pause
	for try := 1; ; try++ {
		res, err := a.once(ctx, method, name, query, body)
		var refused azureError
		if err == nil || ctx.Err() != nil || try == azureTries || errors.As(err, &refused) && !refused.passing() {
			return res, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pause):
		}
		pause *= 2
	}
}

func (a *Azure) once(ctx context.Context, method, name string, query url.Values, body []byte) (*http.Response, error) {
	token := a.token
	if a.key != nil {
		token = a.signFor("rcwl", "", ownFor)
	}
	at := a.address(name) + "?" + token
	if len(query) > 0 {
		at += "&" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, at, bytes.NewReader(body))
	if err != nil {
		return nil, withoutURL(err)
	}
	req.Header.Set("x-ms-version", azureVersion)
	if method == http.MethodPut {
		sum := md5.Sum(body) // Azure refuses content that does not fit it
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("x-ms-blob-type", "BlockBlob")
	}
	res, err := a.client.Do(req)
	if err != nil {
		return nil, withoutURL(err)
	}
	if res.StatusCode/100 == 2 {
		return res, nil
	}
	// The rest of the reply says no more than the code.
	_ = res.Body.Close()
	return nil, azureError{res.StatusCode, res.Header.Get("x-ms-error-code")}
}

// withoutURL is err without the address, which has the token in it.
func withoutURL(err error) error {
	var at *url.Error
	if errors.As(err, &at) {
		return at.Err
	}
	return err
}

// isNoSuchBlob tells a missing object from a missing container, and from a reply
// that is not Azure's.
func isNoSuchBlob(err error) bool {
	var refused azureError
	return errors.As(err, &refused) && refused.status == http.StatusNotFound && refused.code == "BlobNotFound"
}

// Name is the replica's configured name.
func (a *Azure) Name() string { return a.name }

// Put stores data in a single request, which leaves nothing behind if it is
// interrupted.
func (a *Azure) Put(ctx context.Context, name string, data []byte) error {
	res, err := a.do(ctx, http.MethodPut, name, nil, data)
	if err == nil {
		err = res.Body.Close()
	}
	if err != nil {
		return a.fail("put", name, err)
	}
	return nil
}

// Get returns the content of the object, or ErrNotFound or ErrTooLarge.
func (a *Azure) Get(ctx context.Context, name string) ([]byte, error) {
	res, err := a.do(ctx, http.MethodGet, name, nil, nil)
	if err != nil {
		return nil, a.fail("get", name, err)
	}
	defer func() { _ = res.Body.Close() }()
	data, err := readObject(res.Body, res.ContentLength)
	if err != nil {
		return nil, a.fail("get", name, err)
	}
	return data, nil
}

// GetSized is as for S3.
func (a *Azure) GetSized(ctx context.Context, name string, size int64) ([]byte, error) {
	res, err := a.do(ctx, http.MethodGet, name, nil, nil)
	if err != nil {
		return nil, a.fail("get", name, err)
	}
	defer func() { _ = res.Body.Close() }()
	data, err := readSized(res.Body, res.ContentLength, size)
	if err != nil {
		return nil, a.fail("get", name, err)
	}
	return data, nil
}

// Exists reports whether there is an object with this name.
func (a *Azure) Exists(ctx context.Context, name string) (bool, error) {
	res, err := a.do(ctx, http.MethodHead, name, nil, nil)
	if isNoSuchBlob(err) {
		return false, nil
	}
	if err == nil {
		err = res.Body.Close()
	}
	if err != nil {
		return false, a.fail("look up", name, err)
	}
	return true, nil
}

// List returns the names that start with prefix.
func (a *Azure) List(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	err := a.each(ctx, url.Values{"prefix": {prefix}}, func(b azureBlob) error {
		names = append(names, b.name)
		return nil
	})
	if err != nil {
		return nil, clean(fmt.Errorf("replica %q: list %q: %w", a.name, prefix, err))
	}
	slices.Sort(names)
	return names, nil
}

// Usage is the size of all that the listing of the container shows and Azure
// bills: objects, their snapshots, versions and deleted copies that the account
// keeps, and the parts of uploads that were never finished. It misses the parts
// of an unfinished upload over an object that exists, which Azure drops after a
// week and satchel never makes.
func (a *Azure) Usage(ctx context.Context) (int64, error) {
	var total int64
	all := url.Values{"include": {"snapshots,versions,deleted,uncommittedblobs"}}
	err := a.each(ctx, all, func(b azureBlob) error {
		total += b.size
		// An unfinished upload is listed as an empty object. Azure refuses to list
		// the parts of other kinds of object, and of archived ones.
		if b.size > 0 || b.kept || !b.uploadable {
			return nil
		}
		parts, err := a.unfinished(ctx, b.name)
		if err != nil {
			return fmt.Errorf("look at %q: %w", b.name, err)
		}
		total += parts
		return nil
	})
	if err != nil {
		return 0, clean(fmt.Errorf("replica %q: measure usage: %w", a.name, err))
	}
	return total, nil
}

// unfinished is the size of the parts of an upload that was not finished.
func (a *Azure) unfinished(ctx context.Context, name string) (int64, error) {
	var reply struct {
		XMLName xml.Name `xml:"BlockList"`
		Sizes   []int64  `xml:"UncommittedBlocks>Block>Size"`
	}
	err := a.read(ctx, name, url.Values{"comp": {"blocklist"}, "blocklisttype": {"uncommitted"}}, &reply)
	if isNoSuchBlob(err) { // finished or dropped meanwhile
		return 0, nil
	}
	var total int64
	for _, size := range reply.Sizes {
		total += size
	}
	return total, err
}

type azureBlob struct {
	name string
	size int64
	kept bool // a snapshot, an older version or a deleted copy
	// uploadable is set for what an unfinished upload can be.
	uploadable bool
}

// each calls fn for everything that the listing shows, across all its pages. An
// error means that fn may have seen only some of it.
func (a *Azure) each(ctx context.Context, query url.Values, fn func(azureBlob) error) error {
	query.Set("restype", "container")
	query.Set("comp", "list")
	for {
		var page struct {
			XMLName xml.Name `xml:"EnumerationResults"`
			Blobs   []struct {
				Name struct {
					Encoded bool   `xml:"Encoded,attr"`
					Text    string `xml:",chardata"`
				}
				Deleted  bool
				Snapshot string
				Version  string `xml:"VersionId"`
				Current  bool   `xml:"IsCurrentVersion"`
				Size     *int64 `xml:"Properties>Content-Length"`
				Type     string `xml:"Properties>BlobType"`
				Tier     string `xml:"Properties>AccessTier"`
			} `xml:"Blobs>Blob"`
			Next *string `xml:"NextMarker"`
		}
		if err := a.read(ctx, "", query, &page); err != nil {
			return err
		}
		// Without it, part of a listing could pass for the whole.
		if page.Next == nil {
			return errors.New("the listing does not say whether it is complete")
		}
		for _, b := range page.Blobs {
			name := b.Name.Text
			if b.Name.Encoded {
				var err error
				if name, err = url.PathUnescape(name); err != nil {
					return errors.New("the listing has a name that cannot be read")
				}
			}
			if b.Size == nil || *b.Size < 0 {
				return fmt.Errorf("the listing does not say how large %q is", name)
			}
			kept := b.Deleted || b.Snapshot != "" || b.Version != "" && !b.Current
			if err := fn(azureBlob{name, *b.Size, kept, b.Type == "BlockBlob" && b.Tier != "Archive"}); err != nil {
				return err
			}
		}
		if *page.Next == "" {
			return nil
		}
		if *page.Next == query.Get("marker") {
			return errors.New("the server did not move to the next page of the listing")
		}
		query.Set("marker", *page.Next)
	}
}

// read decodes the XML of a reply into v.
func (a *Azure) read(ctx context.Context, name string, query url.Values, v any) error {
	res, err := a.do(ctx, http.MethodGet, name, query, nil)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if err := xml.NewDecoder(io.LimitReader(res.Body, maxListing)).Decode(v); err != nil {
		return fmt.Errorf("the reply cannot be read: %w", err)
	}
	return nil
}

// PresignGet returns a URL that downloads the one object without credentials
// until ttl has passed. It needs the account's key.
func (a *Azure) PresignGet(ctx context.Context, name string, ttl time.Duration) (string, error) {
	// Signing is local, so nothing else would notice a cancelled context.
	if err := ctx.Err(); err != nil {
		return "", a.fail("presign", name, err)
	}
	if a.key == nil {
		return "", a.fail("presign", name, errors.New("only the home machine can do this"))
	}
	return a.address(name) + "?" + a.signFor("r", name, ttl), nil
}

func (a *Azure) fail(op, name string, err error) error {
	if isNoSuchBlob(err) {
		err = ErrNotFound
	}
	return clean(fmt.Errorf("replica %q: %s %q: %w", a.name, op, name, err))
}

// readSized reads an object that is to be size bytes long and says that it is
// declared bytes, or -1. It returns ErrOtherSize for one that is not, having read
// no more than that.
func readSized(r io.Reader, declared, size int64) ([]byte, error) {
	if declared >= 0 && declared != size {
		return nil, ErrOtherSize
	}
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err == nil && int64(len(data)) != size {
		err = ErrOtherSize
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

var _ interface {
	Backend
	Presigner
} = (*Azure)(nil)
