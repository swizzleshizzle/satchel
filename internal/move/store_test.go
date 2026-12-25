package move

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/store"
)

func TestBinLinkUploadsOnlyAChangedProgram(t *testing.T) {
	ctx := context.Background()
	r := linked{backend.NewLocal("r2", t.TempDir())}
	st := store.New([]backend.Backend{r}, nil, 0x3DA3358B4DC173)
	path := t.TempDir() + "/satchel"
	require.NoError(t, os.WriteFile(path, []byte("one"), 0o700))
	link := BinLink(st, r, path)
	stored := func() string {
		data, err := r.Get(ctx, "bin/satchel")
		require.NoError(t, err)
		return string(data)
	}

	url, err := link(ctx)
	require.NoError(t, err)
	assert.Equal(t, "link to bin/satchel for 30m0s", url)
	assert.Equal(t, "one", stored())

	// Unchanged: what is there is not written again.
	require.NoError(t, r.Put(ctx, "bin/satchel", []byte("left as it is")))
	_, err = link(ctx)
	require.NoError(t, err)
	assert.Equal(t, "left as it is", stored())

	require.NoError(t, os.WriteFile(path, []byte("two"), 0o700))
	_, err = link(ctx)
	require.NoError(t, err)
	assert.Equal(t, "two", stored())
}
