package compute

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInstanceOf(t *testing.T) {
	id, rented, err := InstanceOf(Holder("7"))
	require.NoError(t, err)
	assert.True(t, rented)
	assert.Equal(t, "7", id)

	id, _, err = InstanceOf("vast:007")
	require.NoError(t, err)
	assert.Equal(t, "7", id, "or one machine would have two names")

	_, rented, err = InstanceOf("local")
	require.NoError(t, err)
	assert.False(t, rented)

	for _, holder := range []string{"vast:", "vast:x", "vast:99999999999999999999"} {
		_, rented, err = InstanceOf(holder)
		assert.True(t, rented, holder)
		assert.Error(t, err, holder)
	}
}
