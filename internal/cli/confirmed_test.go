package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/proof"
	"satchel/internal/runtime"
	"satchel/internal/session"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

func (r *rig) accept(id string) error {
	r.events, r.restored = nil, nil
	return runUp(context.Background(), r.h, "demo", false, "img", id)
}

// savedRig is a rig whose session was saved by `satchel snapshot`, and has no
// container any more.
func savedRig(t *testing.T) (*rig, snapshot.Ref) {
	t.Helper()
	r := newRig(t)
	r.lease("local")
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo"))
	return r, r.status.Saved()
}

// oldAgent does not say what is in a snapshot.
type oldAgent struct{ named }

func (a oldAgent) WaitState(ctx context.Context, want string, within time.Duration) (agent.Status, error) {
	st, err := a.named.WaitState(ctx, want, within)
	st.Digest = ""
	return st, err
}

func (r *rig) counts() session.Look {
	r.t.Helper()
	l, err := r.h.book.Look(context.Background(), "demo")
	require.NoError(r.t, err)
	return l
}

func TestUpAsksAboutAnUnconfirmedSnapshot(t *testing.T) {
	r, mine := savedRig(t)
	require.NoError(t, r.accept(""))
	assert.Equal(t, []snapshot.Ref{mine}, r.restored)

	added := r.saveAs("img", mine.ID)
	r.state = runtime.State{}
	err := r.accept("")
	require.ErrorContains(t, err, "satchel up demo --accept "+added.ID)
	assert.ErrorContains(t, err, "satchel up demo --accept "+mine.ID)
	assert.Empty(t, r.events, "nothing was touched")
	assert.Equal(t, mine, r.counts().Snapshot)

	// Not taken: it is not asked about again.
	require.NoError(t, r.accept(mine.ID))
	assert.Equal(t, []snapshot.Ref{mine}, r.restored)
	assert.Contains(t, r.out.String(), "passed over from now on: "+added.ID)
	r.state = runtime.State{}
	require.NoError(t, r.accept(""))
	assert.Equal(t, []snapshot.Ref{mine}, r.restored)

	// Or taken after all.
	r.state = runtime.State{}
	require.NoError(t, r.accept(added.ID))
	assert.Equal(t, []snapshot.Ref{added}, r.restored)
	assert.Equal(t, added, r.counts().Snapshot)
}

func TestAcceptRefuses(t *testing.T) {
	r, mine := savedRig(t)
	assert.ErrorContains(t, r.accept("newest"), "not the ID")
	assert.ErrorContains(t, r.accept("20200102T030405Z-01020304"), "no snapshot")
	r.state = runtime.State{Status: "exited", Image: "img"}
	assert.ErrorContains(t, r.accept(mine.ID), "without --accept")
	assert.Empty(t, r.events)

	// An image that the user did not name is not run, and nothing is noted.
	r.state = runtime.State{}
	other := r.saveAs("other", mine.ID)
	assert.Error(t, r.accept(other.ID))
	assert.Equal(t, mine, r.counts().Snapshot)
}

// The manifest under the confirmed ID is replaced by one that is as well sealed.
func TestUpDoesNotStartASwappedSnapshot(t *testing.T) {
	r, mine := savedRig(t)
	d, err := r.h.domain("demo")
	require.NoError(t, err)
	require.NoError(t, r.h.store.PutSealed(context.Background(), d, "snapshots/demo/"+mine.ID,
		snapshot.Manifest{ID: mine.ID, Session: "demo", BaseImage: "img", Host: "forged"}))
	err = r.accept("")
	require.Error(t, err)
	assert.Empty(t, r.restored)
	err = r.accept(mine.ID)
	assert.ErrorIs(t, err, store.ErrCorrupt, "not by its ID either")
	assert.Empty(t, r.restored)
}

func TestUpSaysThatTheConfirmedSnapshotIsGone(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	older := r.saveAs("img", "")
	mine := r.saveAs("img", older.ID)
	require.NoError(t, r.h.book.Confirm(context.Background(), "demo", mine))
	require.NoError(t, os.Remove(filepath.Join(r.h.config.Replicas[0].Path, "snapshots", "demo", mine.ID)))
	err := r.accept("")
	require.ErrorContains(t, err, mine.ID)
	assert.ErrorContains(t, err, "not in the storage any more")
	assert.ErrorContains(t, err, "older one by itself. There are "+older.ID)
	assert.NotContains(t, err.Error(), "newer ones")
	assert.Empty(t, r.events)
	added := r.saveAs("img", mine.ID)
	assert.ErrorContains(t, r.accept(""), "never confirmed ("+added.ID+")")
	require.NoError(t, r.accept(older.ID))
	assert.Equal(t, []snapshot.Ref{older}, r.restored)
}

// As when the command is killed after the save, or its terminal is lost.
func TestASaveThatWasCutOffIsAskedAbout(t *testing.T) {
	r, mine := savedRig(t)
	r.fail["wait ready"] = context.Canceled
	require.Error(t, runSnapshot(context.Background(), r.h, "demo"))
	r.fail = map[string]error{}
	cut := r.status.Saved()
	if cut == mine {
		t.Fatal("nothing was saved")
	}
	look := r.counts()
	assert.Equal(t, mine, look.Snapshot)
	if cut.ID > mine.ID { // within one second the random part decides
		assert.Equal(t, []string{cut.ID}, look.Newer)
	}
	// The next save needs no question.
	next := r.saveAs("img", max(cut.ID, mine.ID))
	require.NoError(t, r.h.book.Confirm(context.Background(), "demo", next))
	require.NoError(t, r.accept(""))
	assert.Equal(t, []snapshot.Ref{next}, r.restored)
}

func TestSnapshotOfAnOldAgentIsNotConfirmed(t *testing.T) {
	r, mine := savedRig(t)
	r.h.join = func(context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		return func(hostname string, _ proof.Known) sessionAgent { return oldAgent{named{r, hostname}} },
			func() error { return nil }, nil
	}
	err := runSnapshot(context.Background(), r.h, "demo")
	require.ErrorContains(t, err, "older version")
	assert.ErrorContains(t, err, r.status.Snapshot)
	assert.Equal(t, mine, r.counts().Snapshot)
}

func TestListAndIndexWarnOfAnUnconfirmedSnapshot(t *testing.T) {
	r, mine := savedRig(t)
	added := r.saveAs("img", mine.ID)
	ctx := context.Background()
	d, err := r.h.domain("demo")
	require.NoError(t, err)
	for what, run := range map[string]func(out, errOut *bytes.Buffer) error{
		"check": func(out, errOut *bytes.Buffer) error {
			return runCheck(ctx, out, errOut, r.h.book, d, "demo", "config.toml")
		},
		"ls": func(out, errOut *bytes.Buffer) error {
			return runList(ctx, out, errOut, r.h.book, r.h.domain, snapshot.Time(added.ID))
		},
		"debug index": func(out, errOut *bytes.Buffer) error {
			return runDebugIndex(ctx, out, errOut, r.h.book, d, "demo")
		},
	} {
		var out, errOut bytes.Buffer
		require.NoError(t, run(&out, &errOut), what)
		assert.Contains(t, errOut.String(), added.ID, what)
	}
	h, err := session.GetHealth(ctx, r.h.store, d, "demo")
	require.NoError(t, err)
	assert.Equal(t, mine.ID, h.Snapshot)

	// Gone altogether.
	require.NoError(t, os.Remove(filepath.Join(r.h.config.Replicas[0].Path, "snapshots", "demo", mine.ID)))
	var out, errOut bytes.Buffer
	assert.Error(t, runList(ctx, &out, &errOut, r.h.book, r.h.domain, snapshot.Time(added.ID)))
	assert.Contains(t, errOut.String(), "not in the storage any more")
	assert.Error(t, runCheck(ctx, &out, &errOut, r.h.book, d, "demo", "config.toml"))
	assert.Contains(t, out.String(), "DAMAGED")
}
