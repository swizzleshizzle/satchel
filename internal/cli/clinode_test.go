package cli

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/mesh"
)

func TestCLINode(t *testing.T) {
	ctx := context.Background()
	mint := func(_ context.Context, tags []string, ttl time.Duration) (string, error) {
		assert.Equal(t, []string{"tag:satchel-cli"}, tags)
		assert.LessOrEqual(t, ttl, 10*time.Minute)
		return "key", nil
	}
	var dir string
	_, err := startCLINode(ctx, mint, func(_ context.Context, hostname, key, stateDir string) (*mesh.Node, error) {
		assert.Regexp(t, `^satchel-cli-[0-9a-f]{8}$`, hostname)
		assert.Equal(t, "key", key)
		dir = stateDir
		fi, err := os.Stat(dir)
		require.NoError(t, err)
		assert.True(t, fi.IsDir())
		return nil, errors.New("no tailnet")
	})
	assert.ErrorContains(t, err, "no tailnet")
	require.NotEmpty(t, dir)
	assert.NoDirExists(t, dir)
}
