package backend

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/s3utils"

	"satchel/internal/config"
)

// S3 keeps objects in one bucket of an S3-compatible service such as
// Cloudflare R2.
type S3 struct {
	name, bucket string
	client       *minio.Client // reads, and does all if there is one key for all
	uploads      *minio.Client
	lists        *minio.Client
	lent         bool // with temporary keys instead of the user's
}

// NewS3 returns a backend for the bucket described by rc. It makes no network
// calls, so a wrong key or bucket shows up on first use.
func NewS3(rc config.ReplicaConfig) (*S3, error) {
	for _, field := range []struct{ key, value string }{
		{"endpoint", rc.Endpoint},
		{"bucket", rc.Bucket},
		{"access_key", rc.AccessKey},
		{"secret_key", cmp.Or(rc.SecretKey, rc.Token)},
	} {
		if field.value == "" {
			return nil, fmt.Errorf("replica %q: %s is empty", rc.Name, field.key)
		}
	}
	address, secure := rc.Address()
	if strings.Contains(address, "://") {
		return nil, fmt.Errorf("replica %q: endpoint is not a host, optionally after a single http:// or https://", rc.Name)
	}
	address = strings.ToLower(address) // the library knows Amazon only like that
	region, amazon, err := s3Region(rc, address)
	if err != nil {
		return nil, fmt.Errorf("replica %q: %w", rc.Name, err)
	}
	transport, err := minio.DefaultTransport(secure)
	if err != nil {
		return nil, fmt.Errorf("replica %q: %w", rc.Name, err)
	}
	keys := []*credentials.Credentials{credentials.NewStaticV4(rc.AccessKey, rc.SecretKey, "")}
	if rc.Token != "" {
		keys = nil
		for _, token := range strings.Fields(rc.Token) {
			keys = append(keys, r2Credentials(rc.AccessKey, token))
		}
		if len(keys) != 3 {
			return nil, fmt.Errorf("replica %q: the temporary keys are not complete", rc.Name)
		}
	}
	clients := make([]*minio.Client, len(keys))
	for i, key := range keys {
		clients[i], err = minio.New(address, &minio.Options{
			Creds:  key,
			Secure: secure,
			// With the region given, the client never has to ask for it.
			Region:       region,
			BucketLookup: minio.BucketLookupPath,
			Transport:    strictNotFound{transport},
		})
		if err != nil {
			break
		}
	}
	if err != nil {
		// The library's message quotes the endpoint, where a key may have been
		// pasted by mistake, so it is deliberately not wrapped.
		return nil, fmt.Errorf("replica %q: invalid endpoint: want host or host:port, optionally after http:// or https://", rc.Name)
	}
	client := clients[0]
	s := &S3{name: rc.Name, bucket: rc.Bucket, client: client, uploads: client, lists: client}
	if rc.Token != "" {
		s.uploads, s.lists, s.lent = clients[1], clients[2], true
	}
	if amazon {
		// The library picks Amazon's address by the region, and for one that it
		// does not know it silently takes us-east-1. Signing a link sends nothing.
		u, err := client.PresignedGetObject(context.Background(), rc.Bucket, "a", time.Minute, nil)
		if err != nil {
			return nil, fmt.Errorf("replica %q: bucket is not a name that Amazon allows", rc.Name)
		}
		if !strings.Contains(u.Hostname(), region) {
			return nil, fmt.Errorf("replica %q: %w", rc.Name, errUnknownRegion)
		}
	}
	return s, nil
}

// amazonHost is an address of Amazon S3: what stands before it, which would be a
// bucket, and the region. Without a region it stands for us-east-1.
var amazonHost = regexp.MustCompile(`^(?:(.+)\.)?s3(?:-fips)?(?:[.-]dualstack)?(?:[.-](` + amazonRegion + `))?\.amazonaws\.com(?:\.cn)?$`)

const amazonRegion = `[a-z]{2}(?:-[a-z]+)+-[0-9]+`

var wholeRegion = regexp.MustCompile(`^` + amazonRegion + `$`)

// s3Region is the region that requests are signed for, and whether address is
// Amazon's. Amazon refuses any region but the bucket's own; R2 calls its only one
// auto, and others mostly take whatever they get. Other machines at Amazon, whose
// names end alike, are none of its storage. The errors do not quote the config,
// where a key may be in the wrong place.
func s3Region(rc config.ReplicaConfig, address string) (region string, amazon bool, err error) {
	// What cannot be parsed the library refuses.
	u, err := url.Parse("https://" + address)
	if err != nil {
		return cmp.Or(rc.Region, "auto"), false, nil
	}
	m := amazonHost.FindStringSubmatch(u.Hostname())
	if m == nil && !s3utils.IsAmazonEndpoint(*u) {
		return cmp.Or(rc.Region, "auto"), false, nil
	}
	region = rc.Region
	if m != nil {
		switch {
		case m[1] != "":
			return "", true, errors.New("endpoint has a bucket's name in it: leave that out, as in s3.eu-west-1.amazonaws.com")
		case m[2] == "" && strings.HasSuffix(u.Hostname(), ".cn"):
			return "", true, errors.New("endpoint has to name the region, as in s3.cn-north-1.amazonaws.com.cn")
		case m[2] != "" && region != "" && region != m[2]:
			return "", true, errors.New("region is not the one that endpoint names")
		}
		region = cmp.Or(region, m[2], "us-east-1")
	}
	switch {
	case region == "":
		return "", true, errors.New("region is empty: give the one that the bucket is in, such as eu-west-1")
	case !wholeRegion.MatchString(region):
		return "", true, errUnknownRegion
	case strings.HasSuffix(rc.Bucket, "--x-s3"):
		return "", true, errors.New("bucket is a directory bucket, which satchel can't use")
	}
	return region, true, nil
}

var errUnknownRegion = errors.New("region is not one that satchel knows Amazon to have")

// strictNotFound stops a 404 from something that is not the storage service,
// such as a mistyped endpoint, from reading as "no such object". The library
// calls any unreadable 404 a missing key.
type strictNotFound struct{ next http.RoundTripper }

func (s strictNotFound) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := s.next.RoundTrip(req)
	// A HEAD reply never has a body, so Exists confirms those with a GET.
	if err != nil || req.Method != http.MethodGet || res.StatusCode != http.StatusNotFound {
		return res, err
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if err := errors.Join(err, res.Body.Close()); err != nil {
		return nil, fmt.Errorf("read error reply: %w", err)
	}
	res.Body = io.NopCloser(bytes.NewReader(body))
	if !bytes.Contains(body, []byte("<Code>")) {
		// The library takes the error code from this header if present.
		res.Header.Set("X-Minio-Error-Code", "NotAnS3Reply")
		res.Header.Set("X-Minio-Error-Desc", "404 without an S3 error: check the endpoint")
	}
	return res, nil
}

// Name is the replica's configured name.
func (s *S3) Name() string { return s.name }

// Put stores data in a single request. A multipart upload that is interrupted
// leaves parts which are billed but which no listing shows.
func (s *S3) Put(ctx context.Context, name string, data []byte) error {
	_, err := s.uploads.PutObject(ctx, s.bucket, name, bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: "application/octet-stream", DisableMultipart: true})
	if err != nil {
		return s.fail("put", name, err)
	}
	return nil
}

// Get returns the content of the object, or ErrNotFound or ErrTooLarge.
func (s *S3) Get(ctx context.Context, name string) (data []byte, err error) {
	body, size, err := s.open(ctx, name)
	if err != nil {
		return nil, s.fail("get", name, err)
	}
	defer func() {
		if closeErr := body.Close(); closeErr != nil && err == nil {
			data, err = nil, s.fail("get", name, closeErr)
		}
	}()
	// A size of -1 means the server did not give one.
	if data, err = readObject(body, size); err != nil {
		return nil, s.fail("get", name, err)
	}
	return data, nil
}

// GetSized is Get for an object that is to be size bytes long, which whoever
// wrote it may not have kept to. It returns ErrOtherSize for one that is not,
// having read no more than that.
func (s *S3) GetSized(ctx context.Context, name string, size int64) ([]byte, error) {
	body, declared, err := s.open(ctx, name)
	if err != nil {
		return nil, s.fail("get", name, err)
	}
	// All that is wanted of it has been read by then.
	defer func() { _ = body.Close() }()
	data, err := readSized(body, declared, size)
	if err != nil {
		return nil, s.fail("get", name, err)
	}
	return data, nil
}

// Exists reports whether there is an object with this name.
func (s *S3) Exists(ctx context.Context, name string) (bool, error) {
	_, err := s.client.StatObject(ctx, s.bucket, name, minio.StatObjectOptions{})
	if err == nil {
		return true, nil
	}
	if !isNoSuchKey(err) {
		return false, s.fail("look up", name, err)
	}
	// The reply to that request has no body, so a missing bucket looks the same
	// as a missing object. A GET says which it was.
	body, _, err := s.open(ctx, name)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err == nil {
		err = body.Close()
	}
	if err != nil {
		return false, s.fail("look up", name, err)
	}
	return true, nil
}

// open starts downloading an object and returns its size as the server reports
// it. Unlike Client.GetObject it sends the request at once, so a missing object
// is reported here.
func (s *S3) open(ctx context.Context, name string) (io.ReadCloser, int64, error) {
	body, info, _, err := minio.Core{Client: s.client}.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if isNoSuchKey(err) {
		return nil, 0, ErrNotFound
	}
	return body, info.Size, err
}

func isNoSuchKey(err error) bool {
	return err != nil && minio.ToErrorResponse(err).Code == minio.NoSuchKey
}

// List returns the names that start with prefix.
func (s *S3) List(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	err := s.each(ctx, prefix, func(o minio.ObjectInfo) { names = append(names, o.Key) })
	if err != nil {
		return nil, clean(fmt.Errorf("replica %q: list %q: %w", s.name, prefix, err))
	}
	slices.Sort(names)
	return names, nil
}

// Usage is the total size of every object in the bucket, plus the parts of
// unfinished multipart uploads, which are billed but not listed as objects.
func (s *S3) Usage(ctx context.Context) (int64, error) {
	// Uploads are measured first, so that one completed meanwhile is counted
	// twice rather than not at all.
	total, err := s.unfinished(ctx)
	if err == nil {
		err = s.each(ctx, "", func(o minio.ObjectInfo) { total += o.Size })
	}
	if err != nil {
		return 0, clean(fmt.Errorf("replica %q: measure usage: %w", s.name, err))
	}
	return total, nil
}

// unfinished is the total size of the parts of all unfinished uploads. The
// library's ListIncompleteUploads leaves their sizes at zero, so each upload's
// parts are listed.
func (s *S3) unfinished(ctx context.Context) (int64, error) {
	core := minio.Core{Client: s.lists}
	var total int64
	var key, id string
	for {
		page, err := core.ListMultipartUploads(ctx, s.bucket, "", key, id, "", 1000)
		if err != nil {
			return 0, fmt.Errorf("list unfinished uploads: %w", err)
		}
		for _, upload := range page.Uploads {
			size, err := s.partsSize(ctx, upload.Key, upload.UploadID)
			if err != nil {
				return 0, fmt.Errorf("list parts of the unfinished upload of %q: %w", upload.Key, err)
			}
			total += size
		}
		if !page.IsTruncated {
			return total, nil
		}
		if page.NextKeyMarker == key && page.NextUploadIDMarker == id {
			return 0, errors.New("list unfinished uploads: the server did not move to the next page")
		}
		key, id = page.NextKeyMarker, page.NextUploadIDMarker
	}
}

func (s *S3) partsSize(ctx context.Context, key, uploadID string) (int64, error) {
	core := minio.Core{Client: s.lists}
	var total int64
	marker := 0
	for {
		page, err := core.ListObjectParts(ctx, s.bucket, key, uploadID, marker, 1000)
		if err != nil {
			return 0, err
		}
		for _, part := range page.ObjectParts {
			total += part.Size
		}
		if !page.IsTruncated {
			return total, nil
		}
		if page.NextPartNumberMarker <= marker {
			return 0, errors.New("the server did not move to the next page")
		}
		marker = page.NextPartNumberMarker
	}
}

// each calls fn for every object under prefix, across all pages of the listing.
// An error means fn may have seen only some of them.
func (s *S3) each(ctx context.Context, prefix string, fn func(minio.ObjectInfo)) error {
	// Cancelling on return stops the library's goroutine if we leave early.
	listCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for o := range s.lists.ListObjects(listCtx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if o.Err != nil {
			return o.Err
		}
		fn(o)
	}
	// The library can end a cancelled listing early without saying so, which
	// would pass off a partial total as the whole.
	return ctx.Err()
}

// PresignGet returns a URL that downloads the object without credentials until
// ttl has passed. It needs the user's key.
func (s *S3) PresignGet(ctx context.Context, name string, ttl time.Duration) (string, error) {
	// Signing is local, so nothing else would notice a cancelled context.
	if err := ctx.Err(); err != nil {
		return "", s.fail("presign", name, err)
	}
	if s.lent {
		return "", s.fail("presign", name, errors.New("only the home machine can do this"))
	}
	u, err := s.client.PresignedGetObject(ctx, s.bucket, name, ttl, nil)
	if err != nil {
		return "", s.fail("presign", name, err)
	}
	return u.String(), nil
}

func (s *S3) fail(op, name string, err error) error {
	return clean(fmt.Errorf("replica %q: %s %q: %w", s.name, op, name, err))
}
