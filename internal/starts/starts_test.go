package starts

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/proof"
)

func TestStartsAreKeptPrivately(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "agents")
	s := New(dir)
	st := Start{ID: "satchel-demo-0badcafe", Secret: proof.New()}
	require.NoError(t, s.Add("demo", st))
	require.NoError(t, s.SetHolder("demo", st.ID, "vast:7"))
	require.NoError(t, s.Known("demo", "vast:7").Proven(st.ID, "n1"))
	require.NoError(t, s.Known("demo", "").Proven(st.ID, "n1"))
	require.NoError(t, s.Known("demo", "").Proven(st.ID, "n2"))
	st.Holder, st.Devices = "vast:7", []string{"n1", "n2"}

	// Read by another command.
	all, err := New(dir).All()
	require.NoError(t, err)
	assert.Equal(t, map[string][]Start{"demo": {st}}, all)
	require.NoError(t, filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		info, infoErr := e.Info()
		require.NoError(t, infoErr)
		assert.Zero(t, info.Mode().Perm()&0o077, p)
		return err
	}))

	require.NoError(t, s.Remove("demo", st.ID))
	require.NoError(t, s.Remove("demo", st.ID), "twice")
	require.NoError(t, s.SetHolder("demo", st.ID, "vast:8"), "a late change brings nothing back")
	left, err := s.Of("demo")
	require.NoError(t, err)
	assert.Empty(t, left)
}

func TestKnownIsForOneHolder(t *testing.T) {
	s := New(t.TempDir())
	here, there, unclear := proof.New(), proof.New(), proof.New()
	require.NoError(t, s.Add("demo", Start{ID: "a", Holder: Local, Secret: here}))
	require.NoError(t, s.Add("demo", Start{ID: "b", Holder: "vast:7", Secret: there}))
	require.NoError(t, s.Add("demo", Start{ID: "c", Secret: unclear}))
	require.NoError(t, s.Add("other", Start{ID: "d", Holder: Local, Secret: proof.New()}))
	for holder, want := range map[string]map[string]proof.Secret{
		Local: {"a": here}, "vast:7": {"b": there},
	} {
		got, err := s.Known("demo", holder).Secrets()
		require.NoError(t, err)
		assert.Equal(t, want, got, holder)
	}
	for _, k := range []proof.Known{s.Known("demo", "vast:8"), s.Known("nobody", ""), s.Known("other", "vast:7")} {
		_, err := k.Secrets()
		assert.ErrorIs(t, err, proof.ErrUnknown)
	}
}

// If the lease cannot be read, one of several may be an earlier host whose end was
// never confirmed.
func TestKnownWithoutAHolderIsTheOnlyStart(t *testing.T) {
	s := New(t.TempDir())
	secret := proof.New()
	require.NoError(t, s.Add("demo", Start{ID: "a", Holder: "vast:7", Secret: secret}))
	got, err := s.Known("demo", "").Secrets()
	require.NoError(t, err)
	assert.Equal(t, map[string]proof.Secret{"a": secret}, got)

	require.NoError(t, s.Add("demo", Start{ID: "b", Holder: "vast:5", Secret: proof.New()}))
	_, err = s.Known("demo", "").Secrets()
	assert.ErrorIs(t, err, proof.ErrUnknown)
	assert.ErrorContains(t, err, "more than one")
}

func TestRetireDeletesTheDevicesFirst(t *testing.T) {
	s := New(t.TempDir())
	var deleted []string
	var broken error
	del := func(_ context.Context, id string) error {
		if id == "n2" && broken != nil {
			return broken
		}
		deleted = append(deleted, id)
		return nil
	}
	require.NoError(t, s.Add("demo", Start{ID: "a", Holder: "vast:7", Secret: proof.New(), Devices: []string{"n1", "n2"}}))
	require.NoError(t, s.Add("demo", Start{ID: "b", Holder: Local, Secret: proof.New(), Devices: []string{"n3"}}))
	broken = errors.New("offline")
	require.ErrorIs(t, s.Retire(t.Context(), "demo", del, Rented("7", "")), broken)
	left, err := s.Of("demo")
	require.NoError(t, err)
	require.Len(t, left, 2, "kept for another try")
	assert.Equal(t, []string{"n2"}, left[0].Devices)

	broken = nil
	require.NoError(t, s.Unplug(t.Context(), "demo", del, Here))
	require.NoError(t, s.Retire(t.Context(), "demo", del, Rented("7", "")))
	left, err = s.Of("demo")
	require.NoError(t, err)
	require.Len(t, left, 1)
	assert.Equal(t, "b", left[0].ID)
	assert.Empty(t, left[0].Devices)
	assert.Equal(t, []string{"n1", "n3", "n2"}, deleted)
}

func TestRentedByNumberOrLabel(t *testing.T) {
	seven, unclear := Start{ID: "satchel-demo-0a", Holder: "vast:7"}, Start{ID: "satchel-demo-0b"}
	assert.True(t, Rented("7", "")(seven))
	assert.False(t, Rented("8", "")(seven))
	assert.False(t, Rented("", "")(unclear))
	assert.True(t, Rented("8", "satchel-demo-0b")(unclear))
	assert.False(t, Here(unclear))
}

func TestDamagedRecordIsNotShown(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	secret := proof.New()
	require.NoError(t, s.Add("demo", Start{ID: "a", Secret: secret}))
	for _, content := range []string{`{"secret":"` + string(secret), `{"secret":"` + string(secret) + `0"}`, `{}`} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "demo", "a"), []byte(content), 0o600))
		_, err := s.Known("demo", "").Secrets()
		require.ErrorContains(t, err, "damaged")
		assert.NotContains(t, err.Error(), string(secret))
	}
}

func TestNamesStayInTheFolder(t *testing.T) {
	s := New(t.TempDir())
	for _, id := range []string{"", ".", "..", "../x", "a/b", ".tmp-1"} {
		assert.Error(t, s.Add("demo", Start{ID: id, Secret: proof.New()}), id)
	}
	assert.Error(t, s.Add("../demo", Start{ID: "a", Secret: proof.New()}))
	_, err := s.Of("../demo")
	assert.Error(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(s.dir, "demo"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(s.dir, "demo", ".tmp-1"), []byte("half"), 0o600))
	left, err := s.Of("demo")
	require.NoError(t, err)
	assert.Empty(t, left)
}

func TestOneDamagedRecordDoesNotHideOtherSessions(t *testing.T) {
	s := New(t.TempDir())
	require.NoError(t, s.Add("demo", Start{ID: "a", Secret: proof.New()}))
	require.NoError(t, s.Add("other", Start{ID: "b", Secret: proof.New()}))
	require.NoError(t, os.WriteFile(filepath.Join(s.dir, "demo", "a"), []byte("{}"), 0o600))
	all, err := s.All()
	assert.ErrorContains(t, err, "damaged")
	assert.ErrorContains(t, err, "Delete the file", "the way out")
	assert.Len(t, all["other"], 1)
	assert.NotContains(t, all, "demo")
}

func TestFilesThatAreNoRecordsAreSkipped(t *testing.T) {
	s := New(t.TempDir())
	require.NoError(t, s.Add("demo", Start{ID: "a", Secret: proof.New()}))
	require.NoError(t, os.WriteFile(filepath.Join(s.dir, "demo", "a~"), []byte("{}"), 0o600))
	all, err := s.Of("demo")
	require.NoError(t, err)
	assert.Len(t, all, 1)
}

func TestTheLossOfARentedMachinesRecordSaysWhatStillWorks(t *testing.T) {
	s := New(t.TempDir())
	_, err := s.Known("demo", "vast:7").Secrets()
	assert.ErrorContains(t, err, "your own ssh into the session still works")
	_, err = s.Known("demo", Local).Secrets()
	assert.NotContains(t, err.Error(), "ssh")
}

// What a kill left half written holds a secret too.
func TestLeftoversOfAKillAreRemoved(t *testing.T) {
	s := New(t.TempDir())
	left := filepath.Join(s.dir, "demo", ".tmp-1")
	require.NoError(t, os.MkdirAll(filepath.Dir(left), 0o700))
	for what, f := range map[string]func() error{
		"add":    func() error { return s.Add("demo", Start{ID: "a", Secret: proof.New()}) },
		"remove": func() error { return s.Remove("demo", "a") },
	} {
		require.NoError(t, os.WriteFile(left, []byte("half"), 0o600))
		require.NoError(t, f())
		assert.NoFileExists(t, left, what)
	}
}

func TestDevicesOnRecord(t *testing.T) {
	s := New(t.TempDir())
	require.NoError(t, s.Add("demo", Start{ID: "a", Secret: proof.New(), Devices: []string{"n1", "n2"}}))
	require.NoError(t, s.Add("other", Start{ID: "b", Secret: proof.New(), Devices: []string{"n3"}}))
	for device, want := range map[string]bool{"n1": true, "n2": true, "n3": true, "n4": false} {
		got, err := s.HasDevice(device)
		require.NoError(t, err)
		assert.Equal(t, want, got, device)
	}
	require.NoError(t, os.WriteFile(filepath.Join(s.dir, "demo", "a"), []byte("{}"), 0o600))
	_, err := s.HasDevice("n1")
	assert.Error(t, err)
}
