package cli_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/cli"
	"satchel/internal/config"
)

// Every command that reads the config says it, once, and not where a script
// would take it for the result.
func TestCommandsWarnOfAPlainEndpoint(t *testing.T) {
	home := t.TempDir()
	_, err := run(t, home, "init", "--login", "you@example.com")
	require.NoError(t, err)
	c, err := config.Load(home)
	require.NoError(t, err)
	local := c.Replicas[0]
	// None of the commands gets as far as the network.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	run := func(endpoint string, args ...string) (out, errOut string) {
		c.Replicas = []config.ReplicaConfig{local, {
			Name: "cloud", Kind: "s3", Endpoint: endpoint, Bucket: "b", AccessKey: "access-KEY", SecretKey: "secret-KEY",
		}}
		require.NoError(t, config.Save(home, c))
		var stdout, stderr bytes.Buffer
		cmd := cli.NewRootCmd()
		cmd.SetOut(&stdout)
		cmd.SetErr(&stderr)
		cmd.SetArgs(args)
		_ = cmd.ExecuteContext(ctx)
		return stdout.String(), stderr.String()
	}
	const warning = "WARNING: replica \"cloud\" is reached over plain http://"
	for _, args := range [][]string{
		{"ls"}, {"check", "demo"}, {"debug", "index", "demo"}, {"destroy", "5"},
		{"new", "Bad"}, {"run", "Bad", "--", "x"}, {"stop", "Bad"}, {"snapshot", "Bad"}, {"up", "Bad"},
		{"move", "Bad", "--to", "vast"}, {"move", "Bad", "--to", "local"},
	} {
		out, errOut := run("http://storage.example.com", args...)
		assert.Equal(t, 1, strings.Count(errOut, warning), "%q: %s", args, errOut)
		assert.NotContains(t, out, warning)
		assert.NotContains(t, errOut, "KEY")
		_, errOut = run("https://storage.example.com", args...)
		assert.NotContains(t, errOut, warning, "%q", args)
	}
	_, errOut := run("http://127.0.0.1:9000", "ls")
	assert.NotContains(t, errOut, warning)
}
