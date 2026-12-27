package backend

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/minio/minio-go/v7/pkg/credentials"

	"satchel/internal/config"
)

const (
	// lentFor is how long an agent can use what it is lent. Every order that has it
	// use storage brings anew. At the end of a move, though, the job is stopped in
	// between, so this has to outlast its stop timeout and the save. R2 documents at most 7 days.
	lentFor = 24 * time.Hour
	// earlier is how long before now that starts, for a clock that is wrong.
	earlier = 15 * time.Minute
)

// Lend is rcs as the agent of a session is to have them. Where the service allows
// it, that is without the user's key, and with something in its place that lasts
// for lentFor and can delete nothing:
//
//   - for Azure a token for the one container;
//   - for R2 keys that can read and write only the session's snapshots and the
//     chunks of all sessions, and list the bucket.
//
// See LendsKey for the others.
func Lend(rcs []config.ReplicaConfig, session string) []config.ReplicaConfig {
	lent := slices.Clone(rcs)
	for i, rc := range lent {
		switch {
		case rc.Kind == AzureKind:
			lent[i].AccountKey = ""
			// The agent refuses a replica without a key or token. One that cannot be
			// opened here has already stopped the command.
			if a, err := NewAzure(rc); err == nil && a.key != nil {
				lent[i].Token = a.signFor("rcwl", "", lentFor)
			}
		case rc.Kind == "s3" && !LendsKey(rc) && rc.SecretKey != "":
			lent[i].SecretKey = ""
			lent[i].Token = r2Tokens(rc, session, time.Now())
		}
	}
	return lent
}

// LendsKey reports a replica whose service, as far as satchel knows, has nothing
// to give an agent but the user's own key.
func LendsKey(rc config.ReplicaConfig) bool {
	return rc.Kind == "s3" && r2Account(rc) == ""
}

// r2Host is where R2 speaks S3. Buckets that are bound to a jurisdiction have
// another host, where nobody has tried temporary keys yet.
var r2Host = regexp.MustCompile(`^([a-z0-9]+)\.r2\.cloudflarestorage\.com$`)

// r2Account is the ID of the Cloudflare account that a replica is in, or "" if it
// is not at R2.
func r2Account(rc config.ReplicaConfig) string {
	address, secure := rc.Address()
	u, err := url.Parse("https://" + strings.ToLower(address))
	if err != nil || !secure {
		return ""
	}
	if m := r2Host.FindStringSubmatch(u.Hostname()); m != nil {
		return m[1]
	}
	return ""
}

// r2Tokens returns R2's temporary keys for a session: to read, to write and to
// list, in this order, with spaces between. A key has the same rights everywhere it
// reaches, so this takes several. The one that lists reaches the whole bucket,
// because the cap is for all that is in it; it shows names and sizes, no content.
func r2Tokens(rc config.ReplicaConfig, session string, now time.Time) string {
	own := []string{"chunks/", "snapshots/" + session + "/"}
	return strings.Join([]string{
		r2Token(rc, now, []string{"GetObject", "HeadObject"}, own),
		r2Token(rc, now, []string{"PutObject"}, own),
		r2Token(rc, now, []string{"ListObjectsV2", "ListMultipartUploads", "ListParts"}, nil),
	}, " ")
}

var r2Header = base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))

// r2Sent finds keys of r2Token, and the form in which requests carry them.
var r2Sent = regexp.MustCompile(r2Header + `[A-Za-z0-9._-]*|` +
	base64.RawStdEncoding.EncodeToString([]byte("jwt/ey")) + `[A-Za-z0-9+/=]*`)

// RedactLent takes temporary keys out of a text to be shown. Home doesn't keep
// those that it has sent, so it can only know them by their form.
func RedactLent(text string) string { return r2Sent.ReplaceAllString(text, "[redacted]") }

// r2Token signs a temporary key, which is a JSON web token. Nothing is sent. The
// recipe is on https://developers.cloudflare.com/r2/api/s3/temporary-credentials/
func r2Token(rc config.ReplicaConfig, now time.Time, actions, prefixes []string) string {
	type paths struct {
		Prefixes []string `json:"prefixPaths"`
		Objects  []string `json:"objectPaths"`
	}
	claims := struct {
		Bucket   string   `json:"bucket"`
		Actions  []string `json:"actions"`
		Paths    *paths   `json:"paths,omitempty"`
		Account  string   `json:"sub"`
		Parent   string   `json:"iss"`
		Audience string   `json:"aud"`
		Issued   int64    `json:"iat"`
		Expires  int64    `json:"exp"`
	}{
		Bucket: rc.Bucket, Actions: actions, Account: r2Account(rc), Parent: rc.AccessKey,
		Audience: r2Account(rc) + ".r2.cloudflarestorage.com",
		Issued:   now.Add(-earlier).Unix(), Expires: now.Add(lentFor).Unix(),
	}
	if prefixes != nil {
		claims.Paths = &paths{prefixes, []string{}}
	}
	body, err := json.Marshal(claims)
	if err != nil {
		return "" // cannot be, with text and numbers only
	}
	b64 := base64.RawURLEncoding
	text := r2Header + "." + b64.EncodeToString(body)
	mac := hmac.New(sha256.New, []byte(rc.SecretKey))
	io.WriteString(mac, text)
	return text + "." + b64.EncodeToString(mac.Sum(nil))
}

// r2Credentials is what requests are signed with if there is a temporary key.
func r2Credentials(accessKey, token string) *credentials.Credentials {
	sum := sha256.Sum256([]byte(token))
	return credentials.NewStaticV4(accessKey, hex.EncodeToString(sum[:]),
		base64.StdEncoding.EncodeToString([]byte("jwt/"+token)))
}
