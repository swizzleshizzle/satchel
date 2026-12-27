package session

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/crypt"
	"satchel/internal/store"
)

var (
	ctx    = context.Background()
	domain = crypt.SessionDomain(crypt.Key{1}, "demo")
)

func newStore(t *testing.T) (*store.Store, []backend.Backend) {
	t.Helper()
	replicas := []backend.Backend{backend.NewLocal("home", t.TempDir()), backend.NewLocal("cloud", t.TempDir())}
	return store.New(replicas, nil, chunker.Pol(0x3DA3358B4DC173)), replicas
}

func TestValidName(t *testing.T) {
	for _, name := range []string{"llm-finetune", "a", "7b", strings.Repeat("a", 31)} {
		assert.NoError(t, ValidName(name), "%q", name)
	}
	for _, name := range []string{"", "Bad_Name", "-x", "a/b", "..", "a b", "a\n", "é", strings.Repeat("a", 32), "demo-incoming", "cli-1a2b"} {
		assert.Error(t, ValidName(name), "%q", name)
	}
}

func TestLeaseCompare(t *testing.T) {
	st, _ := newStore(t)
	_, err := GetLease(ctx, st, domain, "demo")
	require.ErrorIs(t, err, backend.ErrNotFound)

	since := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	home := Lease{Session: "demo", Holder: "local", Since: since}
	require.ErrorIs(t, SetLease(ctx, st, domain, home, "vast:1"), ErrLeased)
	_, err = GetLease(ctx, st, domain, "demo")
	require.ErrorIs(t, err, backend.ErrNotFound, "a refused lease was written")

	require.NoError(t, SetLease(ctx, st, domain, home, ""))
	got, err := GetLease(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, home, got)

	rented := Lease{Session: "demo", Holder: "vast:42", Since: since}
	require.ErrorIs(t, SetLease(ctx, st, domain, rented, ""), ErrLeased)
	require.ErrorIs(t, SetLease(ctx, st, domain, rented, "vast:42"), ErrLeased)
	require.NoError(t, SetLease(ctx, st, domain, rented, "local"))
	got, err = GetLease(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, "vast:42", got.Holder)
}

func TestLeaseRefusesBadValues(t *testing.T) {
	st, _ := newStore(t)
	for _, holder := range []string{"", "vast:", "vast:x", "Local", "vast:1\n", "cloud"} {
		assert.Error(t, SetLease(ctx, st, domain, Lease{Session: "demo", Holder: holder}, ""), "%q", holder)
	}
	assert.Error(t, SetLease(ctx, st, domain, Lease{Session: "Bad_Name", Holder: "local"}, ""))
	_, err := GetLease(ctx, st, domain, "../x")
	assert.Error(t, err)
	names, err := st.List(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, names)
}

// A rented host holds the session's key, so what it seals is not to be trusted
// with the user's terminal.
func TestLeaseRejectsStoredNonsense(t *testing.T) {
	st, _ := newStore(t)
	require.NoError(t, st.PutSealed(ctx, domain, "sessions/demo/lease", Lease{Session: "demo", Holder: "\x1b[2J"}))
	_, err := GetLease(ctx, st, domain, "demo")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "\x1b")
	// Nor may it be overwritten as if there were none.
	assert.Error(t, SetLease(ctx, st, domain, Lease{Session: "demo", Holder: "local"}, ""))
}

func TestSetLeaseKeepsAnUnreadableLease(t *testing.T) {
	st, replicas := newStore(t)
	for _, r := range replicas {
		require.NoError(t, r.Put(ctx, "sessions/demo/lease", []byte("junk")))
	}
	err := SetLease(ctx, st, domain, Lease{Session: "demo", Holder: "local"}, "")
	require.ErrorIs(t, err, store.ErrCorrupt)
	got, err := replicas[0].Get(ctx, "sessions/demo/lease")
	require.NoError(t, err)
	assert.Equal(t, "junk", string(got))
}

func TestHealthString(t *testing.T) {
	checked := time.Now().Add(-2 * time.Hour)
	record := func(h store.Health) string { return HealthRecord{Health: h, Checked: checked}.String() }
	assert.Equal(t, "2 copies · survives loss of any 1 backend(s) · verified 2h ago",
		record(store.Health{Replicas: 2, Chunks: 10, FullyReplicated: 10, MinCopies: 2}))
	assert.Equal(t, "1 copies · survives loss of any 0 backend(s) · verified 2h ago",
		record(store.Health{Replicas: 2, Chunks: 10, FullyReplicated: 9, Missing: 1, MinCopies: 1}))
	assert.Equal(t, "DAMAGED: 3 of 10 chunks have no valid copy · verified 2h ago",
		record(store.Health{Replicas: 2, Chunks: 10, FullyReplicated: 7, Missing: 6, Lost: 3}))
}

func TestAgo(t *testing.T) {
	now := time.Date(2026, 1, 10, 12, 0, 0, 0, time.UTC)
	for before, want := range map[time.Duration]string{
		-time.Hour:                   "just now", // a wrong clock
		0:                            "just now",
		59 * time.Second:             "just now",
		time.Minute:                  "1m ago",
		59*time.Minute + time.Second: "59m ago",
		time.Hour:                    "1h ago",
		24*time.Hour - time.Second:   "23h ago",
		24 * time.Hour:               "1d ago",
		75 * time.Hour:               "3d ago",
	} {
		assert.Equal(t, want, Ago(now, now.Add(-before)), "%v", before)
	}
}

func TestHealthRoundTrip(t *testing.T) {
	st, _ := newStore(t)
	_, err := GetHealth(ctx, st, domain, "demo")
	require.ErrorIs(t, err, backend.ErrNotFound)
	want := HealthRecord{Health: store.Health{Replicas: 2, Chunks: 3, MinCopies: 2}, Checked: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	require.NoError(t, SetHealth(ctx, st, domain, "demo", want))
	got, err := GetHealth(ctx, st, domain, "demo")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Error(t, SetHealth(ctx, st, domain, "Bad_Name", want))
}

func TestUnreadableSnapshotString(t *testing.T) {
	h := HealthRecord{Unreadable: true, Checked: time.Now().Add(-2 * time.Hour)}
	assert.Equal(t, "DAMAGED: the confirmed snapshot can't be read · verified 2h ago", h.String())
}

// A rented host can write a record, so one that no check would have made is not
// believed: a zero record would read "0 copies".
func TestGetHealthRejectsNonsense(t *testing.T) {
	st, _ := newStore(t)
	const id = "20260101T000000Z-00000000"
	ok := store.Health{Replicas: 2, Chunks: 3, MinCopies: 2}
	good := []HealthRecord{
		{Health: ok},
		{Health: ok, Snapshot: id},
		{Health: store.Health{Replicas: 2, Chunks: 3, Lost: 1}, Snapshot: id},
		{Unreadable: true, Snapshot: id},
	}
	for _, h := range good {
		require.NoError(t, SetHealth(ctx, st, domain, "demo", h))
		got, err := GetHealth(ctx, st, domain, "demo")
		require.NoError(t, err, "%+v", h)
		assert.Equal(t, h, got)
	}
	for name, h := range map[string]HealthRecord{
		"zero":             {},
		"no chunks":        {Health: store.Health{Replicas: 2, MinCopies: 2}},
		"no copies":        {Health: store.Health{Replicas: 2, Chunks: 3}},
		"negative copies":  {Health: store.Health{Replicas: 2, Chunks: 3, Lost: 1, MinCopies: -1}},
		"negative lost":    {Health: store.Health{Replicas: 2, Chunks: 3, Lost: -1, MinCopies: 2}},
		"more copies":      {Health: store.Health{Replicas: 2, Chunks: 3, MinCopies: 3}},
		"more lost":        {Health: store.Health{Replicas: 2, Chunks: 3, Lost: 4}},
		"negative, unread": {Health: store.Health{MinCopies: -1}, Unreadable: true},
		"odd snapshot":     {Health: ok, Snapshot: "\x1b[2J"},
	} {
		require.NoError(t, st.PutSealed(ctx, domain, "sessions/demo/health", h))
		_, err := GetHealth(ctx, st, domain, "demo")
		assert.Error(t, err, name)
	}
}

// Without this a session could not come home once a replica is full.
func TestLeaseIsWrittenWhenAReplicaIsFull(t *testing.T) {
	_, replicas := newStore(t)
	st := store.New(replicas, map[string]int64{"cloud": 0}, chunker.Pol(0x3DA3358B4DC173))
	require.NoError(t, SetLease(ctx, st, domain, Lease{Session: "demo", Holder: "local"}, ""))
	got, err := replicas[1].Get(ctx, "sessions/demo/lease")
	require.NoError(t, err)
	assert.NotEmpty(t, got)
}

func TestSessionsListed(t *testing.T) {
	st, replicas := newStore(t)
	got, err := Sessions(ctx, st)
	require.NoError(t, err)
	assert.Empty(t, got)

	put := func(replica int, name string) {
		require.NoError(t, replicas[replica].Put(ctx, name, []byte("x")))
	}
	put(0, "snapshots/zeta/20260101T000000Z-00000000")
	put(1, "snapshots/zeta/20260101T000000Z-00000000")
	put(1, "sessions/zeta/lease")
	put(1, "sessions/new-one/lease") // no snapshot yet
	put(0, "snapshots/alpha/20260101T000000Z-00000000")
	// None of these is a session.
	put(0, "snapshots/Bad_Name/x")
	put(0, "sessions/esc\x1b[2J/lease")
	put(0, "sessions/stray")
	put(0, "chunks/ab/abcd")

	got, err = Sessions(ctx, st)
	require.NoError(t, err)
	assert.Equal(t, []string{"alpha", "new-one", "zeta"}, got)
}

func TestValidNameSaysWhyAHostnameIsTaken(t *testing.T) {
	assert.ErrorContains(t, ValidName("demo-incoming"), "during a move")
	assert.ErrorContains(t, ValidName("cli-x"), "satchel's own commands")
	for _, name := range []string{"incoming", "demo-incoming-2", "client", "my-cli-x"} {
		assert.NoError(t, ValidName(name), name)
	}
}

// Without the list of snapshots, the checked one must not be called an older one.
func TestHealthWhenTheNewestIsNotKnown(t *testing.T) {
	h := HealthRecord{Snapshot: "a", Unreadable: true, Checked: time.Now()}
	assert.Equal(t, "DAMAGED: the snapshot that was checked can't be read · verified just now · whether it is the confirmed one is not known", h.Beside(""))
	assert.Contains(t, h.Beside("b"), "an older snapshot can't be read")
	assert.Contains(t, h.Beside("a"), "the confirmed snapshot can't be read")
}
