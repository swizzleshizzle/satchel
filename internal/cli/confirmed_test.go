package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/agent"
	"satchel/internal/backend"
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
	require.NoError(t, runSnapshot(context.Background(), r.h, "demo", false))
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
	require.ErrorContains(t, err, "satchel up demo --image img --accept "+added.ID)
	assert.ErrorContains(t, err, "satchel up demo --image img --accept "+mine.ID)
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
	require.NoError(t, r.h.book.Confirm(context.Background(), "demo", mine, "img"))
	require.NoError(t, os.Remove(filepath.Join(r.h.config.Replicas[0].Path, "snapshots", "demo", mine.ID)))
	err := r.accept("")
	require.ErrorContains(t, err, mine.ID)
	assert.ErrorContains(t, err, "not in the storage any more")
	assert.ErrorContains(t, err, "another one by itself. There are "+older.ID)
	assert.NotContains(t, err.Error(), "not confirmed")
	assert.Empty(t, r.events)
	added := r.saveAs("img", mine.ID)
	assert.ErrorContains(t, r.accept(""), "others that are not confirmed ("+added.ID+")")
	require.NoError(t, r.accept(older.ID))
	assert.Equal(t, []snapshot.Ref{older}, r.restored)
}

// As when the command is killed after the save, or its terminal is lost.
func TestASaveThatWasCutOffIsAskedAbout(t *testing.T) {
	r, mine := savedRig(t)
	r.fail["wait ready"] = context.Canceled
	require.Error(t, runSnapshot(context.Background(), r.h, "demo", false))
	r.fail = map[string]error{}
	cut := r.status.Saved()
	require.NotEqual(t, mine, cut)
	look := r.counts()
	assert.Equal(t, mine, look.Snapshot)
	assert.Equal(t, []string{cut.ID}, look.Newer)
	// The next save needs no question.
	next := r.saveAs("img", max(cut.ID, mine.ID))
	require.NoError(t, r.h.book.Confirm(context.Background(), "demo", next, "img"))
	require.NoError(t, r.accept(""))
	assert.Equal(t, []snapshot.Ref{next}, r.restored)
}

func TestSnapshotOfAnOldAgentIsNotConfirmed(t *testing.T) {
	r, mine := savedRig(t)
	r.h.join = func(context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		return func(hostname string, _ proof.Known) sessionAgent { return oldAgent{named{r, hostname}} },
			func() error { return nil }, nil
	}
	err := runSnapshot(context.Background(), r.h, "demo", false)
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

// The machine is gone and its last save was cut off: what is proposed has to work.
func TestAcceptAfterALostRental(t *testing.T) {
	r := newRig(t)
	r.lease("vast:7")
	mine := r.save("img")
	cut := r.saveAs("img", mine)
	r.h.rentals = noRentals{}
	up := func(accept string) error {
		return runUp(context.Background(), r.h, "demo", true, "img", accept)
	}
	command := "satchel up demo --take-over --image img --accept " + cut.ID
	require.ErrorContains(t, up(""), "`"+command+"`")
	assert.Equal(t, "vast:7", r.holder())
	// Without --take-over the hint keeps the choice.
	assert.ErrorContains(t, r.accept(cut.ID), "`"+command+"`")
	require.NoError(t, up(cut.ID))
	assert.Equal(t, []snapshot.Ref{cut}, r.restored)
	assert.Equal(t, "local", r.holder())
}

// The newest may be forged with a time that fits, so none is proposed.
func TestUpProposesNoneOfSeveralSnapshots(t *testing.T) {
	r, mine := savedRig(t)
	last, ids := mine.ID, []string{}
	for range maxListed + 1 {
		last = r.saveAs("img", last).ID
		ids = append(ids, last)
	}
	err := r.accept("")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "--accept "+last)
	assert.Contains(t, err.Error(), "--accept <id>")
	assert.Contains(t, err.Error(), "--accept "+mine.ID)
	for _, id := range ids[1:] {
		assert.Contains(t, err.Error(), id)
	}
	assert.Contains(t, err.Error(), "and 1 older ones: `satchel ls demo`")

	var out, errOut bytes.Buffer
	require.NoError(t, runSnapshots(context.Background(), &out, &errOut, r.h.book, "demo"))
	for _, id := range append(ids, mine.ID) {
		assert.Contains(t, out.String(), id)
	}
	assert.Regexp(t, mine.ID+` .* confirmed\n`, out.String())
}

func TestUpAsksIfNothingWasEverConfirmed(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	newest := r.saveAs("img", "")
	require.ErrorContains(t, r.accept(""), "satchel up demo --image img --accept "+newest.ID)
	require.ErrorContains(t, r.accept(""), "no snapshot of", "still")
	assert.Empty(t, r.events)
	require.NoError(t, r.accept(newest.ID))
	assert.Equal(t, []snapshot.Ref{newest}, r.restored)
}

// The list of files is damaged, not the manifest.
func TestUpNamesOthersIfTheListOfFilesIsDamaged(t *testing.T) {
	r := newRig(t)
	r.lease("local")
	older := r.saveAs("img", "")
	mine := r.saveAs("img", older.ID)
	require.NoError(t, r.h.book.Confirm(context.Background(), "demo", mine, "img"))
	chunks := filepath.Join(r.h.config.Replicas[0].Path, "chunks")
	require.NoError(t, filepath.WalkDir(chunks, func(path string, e os.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		return os.WriteFile(path, []byte("damaged"), 0o600)
	}))
	for _, accept := range []string{"", mine.ID} {
		err := r.accept(accept)
		require.ErrorIs(t, err, store.ErrCorrupt)
		assert.ErrorContains(t, err, older.ID)
		assert.ErrorContains(t, err, "--accept <id>")
		assert.Empty(t, r.events, "nothing was touched")
	}
}

// Damage to the files themselves shows only in the restore.
func TestAFailedRestoreSaysHowToStartAnother(t *testing.T) {
	r, _ := savedRig(t)
	r.fail["wait ready"] = store.ErrCorrupt
	err := r.accept("")
	require.ErrorIs(t, err, store.ErrCorrupt)
	assert.ErrorContains(t, err, "satchel ls demo")
	assert.ErrorContains(t, err, "--accept <id>")
}

// A past host has replaced a save that home never saw, in the replica it can write to.
func TestAcceptRefusesASnapshotThatDiffersBetweenReplicas(t *testing.T) {
	r, mine := savedRig(t)
	ctx, folder := context.Background(), t.TempDir()
	first := backend.NewLocal("local", r.h.config.Replicas[0].Path)
	second := backend.NewLocal("r2", folder)
	cut := r.saveAs("img", mine.ID)
	d, err := r.h.domain("demo")
	require.NoError(t, err)
	pol := chunker.Pol(r.h.config.ChunkerPol)
	require.NoError(t, store.New([]backend.Backend{second}, nil, pol).PutSealed(ctx, d, "snapshots/demo/"+cut.ID,
		snapshot.Manifest{ID: cut.ID, Session: "demo", BaseImage: "img", Host: "forged"}))
	r.h.store = store.New([]backend.Backend{first, second}, nil, pol)
	r.h.book.Store = r.h.store
	require.ErrorContains(t, r.accept(cut.ID), "not the same in every replica")
	assert.Empty(t, r.events)
	assert.Equal(t, mine, r.counts().Snapshot)
}

// The digest of the confirmed one is known, so an error must not make it forgotten.
func TestAcceptNeedsToKnowWhatIsConfirmed(t *testing.T) {
	r, mine := savedRig(t)
	r.listErr = errors.New("no answer")
	assert.ErrorIs(t, r.accept(mine.ID), r.listErr)
	assert.Empty(t, r.restored)
}

// lyingAgent names another image in what it saves.
type lyingAgent struct{ named }

func (a lyingAgent) SnapshotReadBack(context.Context) error {
	ref := a.saveAs("other", a.status.Snapshot)
	a.status.Snapshot, a.status.Digest = ref.ID, ref.Digest
	return nil
}

// A host that is still rented says it was made from an image that the user never named.
func TestSnapshotRefusesAnotherImage(t *testing.T) {
	r, mine := savedRig(t)
	r.h.join = func(context.Context) (func(string, proof.Known) sessionAgent, func() error, error) {
		return func(hostname string, _ proof.Known) sessionAgent { return lyingAgent{named{r, hostname}} },
			func() error { return nil }, nil
	}
	r.state = runtime.State{Status: "running", Image: "img"}
	require.ErrorContains(t, runSnapshot(context.Background(), r.h, "demo", false), "another image")
	assert.Equal(t, mine, r.counts().Snapshot)
}

func TestWithoutANoteEveryOtherSnapshotIsSuspect(t *testing.T) {
	look := session.Look{All: []string{"a", "b"}}
	err := others(look, "a", "demo", func(string) string { return "" }, store.ErrCorrupt)
	assert.ErrorContains(t, err, "others that are not confirmed (b)")
	assert.NotContains(t, err.Error(), "another one by itself")
}
