package backend

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/config"
)

// serverConfig is a real S3 server on this machine, which unlike the fake checks
// keys, signatures and regions. The tests that use it make buckets there and leave
// them, so it must be one that is thrown away afterwards. It needs testAccess and
// testSecret as its keys and one region of its own:
//
//	docker run -d -p 127.0.0.1:7070:7070 -e ROOT_ACCESS_KEY=test-access-key-value \
//	  -e ROOT_SECRET_KEY=test-secret-key-value --entrypoint sh versity/versitygw \
//	  -c 'mkdir /tmp/data && exec versitygw --region eu-west-1 posix /tmp/data'
//	SATCHEL_TEST_S3=http://127.0.0.1:7070 SATCHEL_TEST_S3_REGION=eu-west-1 \
//	  go test -run OnAServer ./internal/backend
func serverConfig(t *testing.T) config.ReplicaConfig {
	t.Helper()
	at := os.Getenv("SATCHEL_TEST_S3")
	if at == "" {
		t.Skip("SATCHEL_TEST_S3 names no server")
	}
	require.True(t, strings.HasPrefix(at, "http://127.0.0.1:"), "only a server on this machine is tested")
	return config.ReplicaConfig{Name: "cloud", Kind: "s3", Endpoint: at, Region: os.Getenv("SATCHEL_TEST_S3_REGION"),
		AccessKey: testAccess, SecretKey: testSecret, Bucket: fmt.Sprintf("satchel-%d", time.Now().UnixNano())}
}

func newOnServer(t *testing.T) (*S3, config.ReplicaConfig) {
	t.Helper()
	rc := serverConfig(t)
	b, err := NewS3(rc)
	require.NoError(t, err)
	require.NoError(t, b.client.MakeBucket(t.Context(), rc.Bucket, minio.MakeBucketOptions{Region: rc.Region}))
	return b, rc
}

func TestS3SuiteOnAServer(t *testing.T) {
	serverConfig(t)
	runSuite(t, func(t *testing.T) Backend { b, _ := newOnServer(t); return b }, "cloud")
}

func TestS3OnAServer(t *testing.T) {
	ctx := context.Background()
	b, rc := newOnServer(t)
	require.NoError(t, b.Put(ctx, "a", []byte("hello")))
	startUpload(t, b, "unfinished", 5<<20)
	used, err := b.Usage(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 5+5<<20, used)

	for name, change := range map[string]func(*config.ReplicaConfig){
		"wrong secret": func(rc *config.ReplicaConfig) { rc.SecretKey = "wrong-secret-key-value" },
		"wrong key":    func(rc *config.ReplicaConfig) { rc.AccessKey = "wrong-access-key-value" },
		"wrong region": func(rc *config.ReplicaConfig) { rc.Region = "elsewhere-1" },
		"wrong bucket": func(rc *config.ReplicaConfig) { rc.Bucket = "satchel-no-such-bucket" },
	} {
		wrong := rc
		change(&wrong)
		o, err := NewS3(wrong)
		require.NoError(t, err, name)
		_, err = o.Get(ctx, "missing")
		assert.Error(t, err, name)
		assert.NotErrorIs(t, err, ErrNotFound, name)
		_, err = o.Exists(ctx, "missing")
		assert.Error(t, err, name)
		assert.Error(t, o.Put(ctx, "b", nil), name)
	}
}
