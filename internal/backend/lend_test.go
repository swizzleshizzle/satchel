package backend

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/config"
)

func r2Config() config.ReplicaConfig { return s3Config("https://account1.r2.cloudflarestorage.com") }

func TestLendGivesR2KeysForOneSession(t *testing.T) {
	given := []config.ReplicaConfig{r2Config()}
	lent := Lend(given, "demo")
	assert.Equal(t, testSecret, given[0].SecretKey, "the config itself was changed")
	assert.NotContains(t, fmt.Sprintf("%+v", lent), testSecret)
	assert.Equal(t, lent, Lend(lent, "demo"), "what was lent is passed on as it is")
	_, err := Open(lent)
	require.NoError(t, err)

	var got []map[string]any
	for _, token := range strings.Fields(lent[0].Token) {
		body, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
		require.NoError(t, err)
		var claims map[string]any
		require.NoError(t, json.Unmarshal(body, &claims))
		until := time.Unix(int64(claims["exp"].(float64)), 0)
		assert.WithinDuration(t, time.Now().Add(24*time.Hour), until, time.Minute)
		assert.Equal(t, testBucket, claims["bucket"])
		got = append(got, map[string]any{"actions": claims["actions"], "paths": claims["paths"]})
	}
	own := map[string]any{"prefixPaths": []any{"chunks/", "snapshots/demo/"}, "objectPaths": []any{}}
	assert.Equal(t, []map[string]any{
		{"actions": []any{"GetObject", "HeadObject"}, "paths": own},
		{"actions": []any{"PutObject"}, "paths": own},
		{"actions": []any{"ListObjectsV2", "ListMultipartUploads", "ListParts"}, "paths": nil},
	}, got)
}

// The digest was computed with another program, from Cloudflare's recipe.
func TestR2TokenSignature(t *testing.T) {
	rc := r2Config()
	rc.Bucket = "satchel-test"
	token := r2Token(rc, time.Unix(1798329600, 0), []string{"PutObject"}, []string{"chunks/", "snapshots/demo/"})
	sum := sha256.Sum256([]byte(token))
	assert.Equal(t, "f9182d907a8a02d7d6fd8e4f2bac3c61ca3e00b0efaf25ad92fd0a41e97b0a38", hex.EncodeToString(sum[:]))
}

func TestLentKeysAreRedacted(t *testing.T) {
	lent := Lend([]config.ReplicaConfig{r2Config()}, "demo")[0]
	for _, token := range strings.Fields(lent.Token) {
		assert.Contains(t, lent.Secrets(), token)
		assert.Equal(t, "a [redacted] b", RedactLent("a "+token+" b"))
		sent, err := r2Credentials("id", token).GetWithContext(nil)
		require.NoError(t, err)
		assert.Equal(t, "a [redacted], b", RedactLent("a "+sent.SessionToken+", b"))
	}
	assert.Equal(t, "nothing here", RedactLent("nothing here"))
}

func TestOnlyR2HasKeysToLend(t *testing.T) {
	for endpoint, own := range map[string]bool{
		"account1.r2.cloudflarestorage.com":             false,
		"https://ACCOUNT1.r2.cloudflarestorage.com/":    false,
		"account1.r2.cloudflarestorage.com:443":         false,
		"account1.eu.r2.cloudflarestorage.com":          true,
		"http://account1.r2.cloudflarestorage.com":      true,
		"r2.cloudflarestorage.com.example.com":          true,
		"account1.r2.cloudflarestorage.com.example.com": true,
		"s3.eu-west-1.amazonaws.com":                    true,
	} {
		rc := s3Config(endpoint)
		assert.Equal(t, own, LendsKey(rc), endpoint)
		if own {
			assert.Equal(t, rc, Lend([]config.ReplicaConfig{rc}, "demo")[0], endpoint)
		}
	}
	assert.False(t, LendsKey(azureConfig("")))
	assert.False(t, LendsKey(config.ReplicaConfig{Kind: "local"}))
}

func TestEachR2KeyIsUsedForItsOwnRequests(t *testing.T) {
	var used []string
	rc := s3Config(newFake(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, err := base64.StdEncoding.DecodeString(r.Header.Get("X-Amz-Security-Token"))
			assert.NoError(t, err)
			used = append(used, string(token))
			next.ServeHTTP(w, r)
		})
	}))
	rc.SecretKey, rc.Token = "", "read write list"
	b, err := NewS3(rc)
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, b.Put(ctx, "chunks/a", []byte("x")))
	_, err = b.Get(ctx, "chunks/a")
	require.NoError(t, err)
	_, err = b.Exists(ctx, "chunks/a")
	require.NoError(t, err)
	assert.Equal(t, []string{"jwt/write", "jwt/read", "jwt/read"}, used)
	used = nil
	_, err = b.List(ctx, "chunks/")
	require.NoError(t, err)
	_, err = b.Usage(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, used)
	for _, token := range used {
		assert.Equal(t, "jwt/list", token)
	}
	_, err = b.PresignGet(ctx, "chunks/a", time.Minute)
	assert.ErrorContains(t, err, "only the home machine")

	rc.Token = "read write"
	_, err = NewS3(rc)
	assert.ErrorContains(t, err, "not complete")
}

// It runs against R2 itself, with some small objects that it deletes. It needs an
// empty place in the bucket for its names, and no other program that deletes them.
func TestLentKeysOnR2(t *testing.T) {
	if os.Getenv("SATCHEL_TEST_R2_ENDPOINT") == "" {
		t.Skip("SATCHEL_TEST_R2_ENDPOINT names no bucket")
	}
	rc := config.ReplicaConfig{Name: "r2", Kind: "s3", Endpoint: os.Getenv("SATCHEL_TEST_R2_ENDPOINT"), Bucket: os.Getenv("SATCHEL_TEST_R2_BUCKET"),
		AccessKey: os.Getenv("SATCHEL_TEST_R2_ACCESS_KEY"), SecretKey: os.Getenv("SATCHEL_TEST_R2_SECRET_KEY")}
	full, err := NewS3(rc)
	require.NoError(t, err)
	id := fmt.Sprintf("keytest-%d", time.Now().UnixNano())
	opened, err := Open(Lend([]config.ReplicaConfig{rc}, id))
	require.NoError(t, err)
	lent := opened[0].(*S3)
	ctx := t.Context()
	core := minio.Core{Client: full.client}
	chunk, mine, others := "chunks/"+id+"/a", "snapshots/"+id+"/1", "snapshots/"+id+"-other/1"
	t.Cleanup(func() {
		ctx := context.Background() // that of the test has ended
		for _, name := range []string{chunk, chunk + "empty", mine, others, "sessions/" + id + "/lease", "bin/" + id} {
			assert.NoError(t, full.client.RemoveObject(ctx, rc.Bucket, name, minio.RemoveObjectOptions{}))
		}
		for _, prefix := range []string{"chunks/" + id, "snapshots/" + id, "sessions/" + id, "bin/" + id} {
			left, err := full.List(ctx, prefix)
			assert.NoError(t, err)
			assert.Empty(t, left)
		}
	})
	before, err := lent.Usage(ctx)
	require.NoError(t, err)
	data := make([]byte, 6<<20)
	_, _ = rand.Read(data)
	require.NoError(t, full.Put(ctx, others, []byte("other")))
	require.NoError(t, lent.Put(ctx, chunk, data))
	require.NoError(t, lent.Put(ctx, chunk+"empty", nil))
	require.NoError(t, lent.Put(ctx, mine, []byte("mine")))
	got, err := lent.Get(ctx, chunk)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(data, got))
	there, err := lent.Exists(ctx, chunk+"none")
	require.NoError(t, err)
	assert.False(t, there)
	names, err := lent.List(ctx, "snapshots/"+id+"/")
	require.NoError(t, err)
	assert.Equal(t, []string{mine}, names)

	upload, err := core.NewMultipartUpload(ctx, rc.Bucket, chunk+"upload", minio.PutObjectOptions{})
	require.NoError(t, err)
	_, err = core.PutObjectPart(ctx, rc.Bucket, chunk+"upload", upload, 1, bytes.NewReader(data[:5<<20]), 5<<20, minio.PutObjectPartOptions{})
	assert.NoError(t, err)
	used, err := lent.Usage(ctx)
	assert.NoError(t, err)
	assert.EqualValues(t, len(data)+5+4+(5<<20), used-before, "the parts of an unfinished upload count")
	assert.NoError(t, core.AbortMultipartUpload(ctx, rc.Bucket, chunk+"upload", upload))

	for what, err := range map[string]error{
		"read another session's":  func() error { _, err := lent.Get(ctx, others); return err }(),
		"write another session's": lent.Put(ctx, others, []byte("x")),
		"read a lease":            func() error { _, err := lent.Get(ctx, "sessions/"+id+"/lease"); return err }(),
		"write a lease":           lent.Put(ctx, "sessions/"+id+"/lease", []byte("x")),
		"write the program":       lent.Put(ctx, "bin/"+id, []byte("x")),
		"delete":                  lent.uploads.RemoveObject(ctx, rc.Bucket, chunk, minio.RemoveObjectOptions{}),
	} {
		assert.ErrorContains(t, err, "Access Denied", what)
	}
}
