package cli

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRekeyReadsKey(t *testing.T) {
	key, err := readKey(strings.NewReader("  tskey-x\n"))
	require.NoError(t, err)
	assert.Equal(t, "tskey-x", key)

	for _, input := range []string{"", " \n", strings.Repeat("k", 1<<10+1)} {
		_, err := readKey(strings.NewReader(input))
		require.Error(t, err)
		assert.Less(t, len(err.Error()), 100, "the input is not echoed")
	}
}

func TestAgentCommands(t *testing.T) {
	for _, name := range []string{"serve", "rekey"} {
		cmd, _, err := NewRootCmd().Find([]string{"agent", name})
		require.NoError(t, err)
		assert.Equal(t, name, cmd.Name())
	}
}
