package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/mesh"
	"satchel/internal/move"
	"satchel/internal/proof"
	"satchel/internal/provider/vast"
	"satchel/internal/starts"
)

// tagged lists these devices, by ID and hostname, at every look.
func tagged(devices ...string) func(context.Context) ([]mesh.SessionDevice, error) {
	return func(context.Context) (all []mesh.SessionDevice, err error) {
		for _, d := range devices {
			id, hostname, _ := strings.Cut(d, " ")
			all = append(all, mesh.SessionDevice{ID: id, Hostname: hostname, Name: hostname + ".example.ts.net"})
		}
		return all, nil
	}
}

func (r *rig) unknown(list func(context.Context) ([]mesh.SessionDevice, error), rentals move.Provider) string {
	var out bytes.Buffer
	r.h.warnUnknown(context.Background(), &out, list, rentals)
	return out.String()
}

func (r *rig) started(id, holder string, devices ...string) {
	r.t.Helper()
	require.NoError(r.t, r.h.starts.Add("demo", starts.Start{ID: id, Holder: holder, Secret: proof.New(), Devices: devices}))
}

func TestUnknownDevicesAreWarnedOf(t *testing.T) {
	r := newRig(t)
	r.started("a", "local", "n1")
	r.started("satchel-demo-0badcafe", "vast:7", "n7")
	r.started("satchel-demo-01dc0ffe", "vast:5", "n5")
	p := &rentals{all: []vast.Instance{{ID: 7, Label: "satchel-demo-0badcafe"}}}
	list := tagged("n1 satchel-demo", "n7 satchel-demo-incoming", "n5 satchel-demo", "n9 satchel-demo")

	out := r.unknown(list, p)
	assert.NotContains(t, out, "(n1)")
	assert.NotContains(t, out, "(n7)")
	assert.Contains(t, out, "(n5)", "its machine is gone, so it should be too")
	assert.Contains(t, out, "WARNING: the tailnet device satchel-demo.example.ts.net (n9)")
	assert.Contains(t, out, "Tailscale admin console")

	assert.NotContains(t, r.unknown(list, nil), "(n5)", "without a key Vast cannot be asked")
	assert.Empty(t, r.unknown(tagged("n1 satchel-demo"), p))
	assert.Empty(t, r.unknown(tagged(), p))
}

// The agent of a move, or of `new` or `up`, joins before it can prove itself.
func TestTheDeviceOfARunningCommandIsNotWarnedOf(t *testing.T) {
	r := newRig(t)
	unlock, err := r.h.lock("demo")
	require.NoError(t, err)
	list := tagged("n1 satchel-demo", "n2 satchel-demo-incoming", "n3 satchel-other", "n4 ../demo", "n5 ")
	out := r.unknown(list, nil)
	assert.NotContains(t, out, "(n1)")
	assert.NotContains(t, out, "(n2)")
	for _, id := range []string{"(n3)", "(n4)", "(n5)"} {
		assert.Contains(t, out, id)
	}
	unlock()
	assert.Contains(t, r.unknown(list, nil), "(n1)")
}

func TestADeviceThatIsGoneByNowIsNotWarnedOf(t *testing.T) {
	looks := 0
	out := newRig(t).unknown(func(ctx context.Context) ([]mesh.SessionDevice, error) {
		if looks++; looks == 1 {
			return tagged("n1 a", "n2 b")(ctx)
		}
		return tagged("n2 renamed")(ctx)
	}, nil)
	assert.NotContains(t, out, "(n1)")
	assert.Contains(t, out, "(n2)")
}

func TestUnknownDeviceNamesCannotSteerTheTerminal(t *testing.T) {
	out := newRig(t).unknown(func(context.Context) ([]mesh.SessionDevice, error) {
		return []mesh.SessionDevice{{ID: "n1", Name: "a\x1b[2J\nWARNING: b" + strings.Repeat("c", 5000)}}, nil
	}, nil)
	assert.NotContains(t, out, "\x1b")
	assert.Equal(t, 1, strings.Count(out, "\n"))
	assert.Less(t, len(out), 600)
}

func TestTheLookForUnknownDevicesFailsQuietly(t *testing.T) {
	r := newRig(t)
	assert.Contains(t, r.unknown(func(context.Context) ([]mesh.SessionDevice, error) {
		return nil, errors.New("tailscale is down")
	}, nil), "could not look for tailnet devices that satchel does not know: tailscale is down")
	var left time.Duration
	r.unknown(func(ctx context.Context) ([]mesh.SessionDevice, error) {
		end, ok := ctx.Deadline()
		require.True(t, ok)
		left = time.Until(end)
		return nil, nil
	}, nil)
	assert.LessOrEqual(t, left, straysWait)
}

func TestADamagedRecordDoesNotEndTheLookForUnknownDevices(t *testing.T) {
	r, dir := newRig(t), t.TempDir()
	r.h.starts = starts.New(dir)
	r.started("a", "local", "n1")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "other"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "other", "b"), []byte("{}"), 0o600))
	out := r.unknown(tagged("n1 satchel-demo", "n9 satchel-x"), nil)
	assert.Contains(t, out, "damaged")
	assert.Contains(t, out, "(n9)")
	assert.NotContains(t, out, "(n1)")
}
