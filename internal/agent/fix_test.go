package agent

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/envdiff"
	"satchel/internal/job"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// newSettings is for a session that has never been saved, which may be saved and
// run jobs without a restore first.
func newSettings(t *testing.T) Settings {
	t.Helper()
	s := settings(t)
	s.NewSession = true
	return s
}

// hookedReplica calls before ahead of every read.
type hookedReplica struct {
	backend.Backend
	before func() error
}

func (r hookedReplica) Get(ctx context.Context, name string) ([]byte, error) {
	if err := r.before(); err != nil {
		return nil, err
	}
	return r.Backend.Get(ctx, name)
}

// hookReads puts before ahead of every read the configured agent makes, until it
// is configured again.
func (h *harness) hookReads(before func() error) {
	h.t.Helper()
	c := h.s.configured()
	replicas, err := backend.Open(c.Replicas)
	require.NoError(h.t, err)
	for i := range replicas {
		replicas[i] = hookedReplica{replicas[i], before}
	}
	c.store = store.New(replicas, store.LimitsFor(c.Replicas), testPol)
}

// restarted is a new agent over the files of h.
func (h *harness) restarted() *harness {
	h.t.Helper()
	next := newHarness(h.t)
	next.root = h.root
	next.s.Root, next.s.ShmDir = h.s.Root, h.s.ShmDir
	next.s.basePath, next.s.statePath, next.s.stateDir = h.s.basePath, h.s.statePath, h.s.stateDir
	return next
}

func latest(t *testing.T, h *harness) snapshot.Manifest {
	t.Helper()
	c := h.s.configured()
	m, _, err := snapshot.Latest(t.Context(), c.store, c.Domain, c.Session)
	require.NoError(t, err)
	return m
}

// someRef is one that is stored nowhere.
var someRef = snapshot.Ref{ID: "20260102T030405Z-01020304", Digest: strings.Repeat("ab", 32)}

// newest pins the newest snapshot, as home does. It reads past hookReads.
func newest(t *testing.T, h *harness) snapshot.Ref {
	t.Helper()
	c := h.s.configured()
	if c == nil {
		return someRef
	}
	replicas, err := backend.Open(c.Replicas)
	require.NoError(t, err)
	st := store.New(replicas, nil, testPol)
	id, _, err := snapshot.LatestTime(t.Context(), st, c.Session)
	if err != nil {
		return someRef
	}
	_, ref, err := snapshot.ReadManifest(t.Context(), st, c.Domain, c.Session, snapshot.Ref{ID: id})
	require.NoError(t, err)
	return ref
}

// assertClosed checks that nothing may build on what is on disk.
func assertClosed(t *testing.T, c *Client) {
	t.Helper()
	for name, err := range map[string]error{
		"snapshot": c.Snapshot(t.Context()),
		"start":    c.StartJob(t.Context(), job.Spec{Command: []string{"true"}, Dir: t.TempDir()}),
		"resume":   c.ResumeJob(t.Context()),
	} {
		assert.ErrorContains(t, err, "409", name)
		assert.ErrorContains(t, err, "restore", name)
	}
}

func TestRekeyReportsAJoinThatOutlastsTheReadTimeout(t *testing.T) {
	h := newHarness(t)
	h.s.keyReadTimeout = 50 * time.Millisecond
	h.run()
	h.mu.Lock()
	h.delay = 500 * time.Millisecond
	h.fail = []error{errors.New("join tailnet: key refused")}
	h.mu.Unlock()
	require.ErrorContains(t, Rekey(t.Context(), h.s.socket, "tskey-slow"), "refused")
}

func TestRekeyNeedsAPositiveAnswer(t *testing.T) {
	short, err := os.MkdirTemp("", "sa")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(short) })
	socket := filepath.Join(short, "s.sock")
	ln, err := net.Listen("unix", socket)
	require.NoError(t, err)
	srv := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	assert.Error(t, Rekey(t.Context(), socket, "tskey-x"), "an empty 200 is not a join")
}

func TestClientDoesNotKeepConnections(t *testing.T) {
	// A connection to a node that has been rekeyed is dead without saying so.
	assert.True(t, over(nil, wait).Transport.(*http.Transport).DisableKeepAlives)
}

func TestStatusPollHasItsOwnTimeout(t *testing.T) {
	var mu sync.Mutex
	asked := 0
	c := answers(t, 0, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked++
		first := asked == 1
		mu.Unlock()
		if first {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * wait):
			}
			return
		}
		reply(`{"state":"ready","job":{"State":"none"}}`)(w, r)
	})
	c.statusTimeout = 100 * time.Millisecond
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.NoError(t, err)
}

// losingReplies serves h, hanging up on the first stop after it was taken.
func losingReplies(t *testing.T, h *harness) *Client {
	t.Helper()
	require.NoError(t, h.s.load())
	api := h.s.handler(allowAll)
	var mu sync.Mutex
	lost := false
	return newTestClient(at(startAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lose := !lost && r.URL.Path == "/v1/job/stop"
		lost = lost || lose
		mu.Unlock()
		if lose {
			api.ServeHTTP(httptest.NewRecorder(), r)
			panic(http.ErrAbortHandler)
		}
		api.ServeHTTP(w, r)
	}))))
}

func TestStopJobSurvivesALostReply(t *testing.T) {
	h := newHarness(t)
	c := losingReplies(t, h)
	configure(t, c, newSettings(t))
	dir := startJob(t, c, savingJob, 0)

	was, err := c.StopJob(t.Context())
	require.NoError(t, err)
	assert.True(t, was)
	assert.FileExists(t, filepath.Join(dir, "saved"))
}

func TestRepeatedStopIsTheSameStop(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	dir := startJob(t, c, stubbornJob, time.Minute)
	post := func(body string) int { return status(t, c, "POST", "/v1/job/stop", body) }

	require.Equal(t, http.StatusAccepted, post(`{"id":"first"}`))
	assert.Equal(t, http.StatusAccepted, post(`{"id":"first"}`), "joins it")
	assert.Equal(t, http.StatusConflict, post(`{"id":"second"}`), "another one")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "quit"), nil, 0o600))
	st := waitState(t, c, "ready")
	require.NotNil(t, st.Stop)
	assert.Equal(t, "first", st.Stop.ID)
	assert.True(t, st.Stop.WasRunning)

	assert.Equal(t, http.StatusOK, post(`{"id":"first"}`))
	st = waitState(t, c, "ready")
	require.NotNil(t, st.Stop, "the result is not cleared")
	assert.True(t, st.Stop.WasRunning)

	// A later stop does not lose the first one's result.
	require.Equal(t, http.StatusAccepted, post(`{"id":"second"}`))
	waitState(t, c, "ready")
	var again stopReply
	require.NoError(t, c.call(t.Context(), "stop", http.MethodPost, "/v1/job/stop", stopRequest{"first"}, &again))
	require.NotNil(t, again.Done)
	assert.True(t, again.Done.WasRunning)
	assert.Equal(t, http.StatusBadRequest, post(`{"id":"`+strings.Repeat("a", 100)+`"}`))
}

func TestHalfARestoreClosesTheSession(t *testing.T) {
	h := newHarness(t)
	h.put("etc/os-release", "base") // an image's index is never empty
	c := h.serve(allowAll)
	s := newSettings(t)
	configure(t, c, s)
	h.put("work/a", "first file")
	h.put("work/b", "second file")
	require.NoError(t, c.Snapshot(t.Context()))
	saved := waitState(t, c, "ready").Snapshot
	require.NoError(t, os.RemoveAll(filepath.Join(h.root, "work")))

	// The manifest, the index and one file's chunk can be read.
	var mu sync.Mutex
	reads := 0
	h.hookReads(func() error {
		mu.Lock()
		defer mu.Unlock()
		reads++
		if reads > 3 {
			return errors.New("the replica is gone")
		}
		return nil
	})
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, "gone")
	entries, err := os.ReadDir(filepath.Join(h.root, "work"))
	require.NoError(t, err, "it got as far as changing the files")
	require.Less(t, len(entries), 2)

	// Configuring again mends the replica, not the half restore.
	configure(t, c, s)
	assertClosed(t, c)
	assert.Equal(t, saved, latest(t, h).ID)

	next := h.restarted()
	c = next.serve(allowAll)
	configure(t, c, s)
	assert.Equal(t, saved, waitState(t, c, "idle").Snapshot, "read at start")
	assertClosed(t, c)
	assert.Equal(t, saved, latest(t, next).ID)

	require.NoError(t, c.Restore(t.Context(), newest(t, next)))
	waitState(t, c, "ready")
	assert.Equal(t, "second file", h.read("work/b"))
	require.NoError(t, c.StartJob(t.Context(), job.Spec{Command: []string{"true"}, Dir: t.TempDir()}))
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")
}

func TestSavedSessionMustBeRestoredFirst(t *testing.T) {
	old := newHarness(t)
	c := old.serve(allowAll)
	s := newSettings(t)
	configure(t, c, s)
	old.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	saved := waitState(t, c, "ready").Snapshot

	h := newHarness(t)
	c = h.serve(allowAll)
	s.NewSession = false
	configure(t, c, s)
	assertClosed(t, c)
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	waitState(t, c, "ready")
	require.NoError(t, c.Snapshot(t.Context()))
	require.Eventually(t, func() bool { return waitState(t, c, "ready").Snapshot != saved }, wait, tick)
}

func TestSnapshotWithoutAParentFollowsTheLatest(t *testing.T) {
	old := newHarness(t)
	c := old.serve(allowAll)
	s := newSettings(t)
	configure(t, c, s)
	old.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	first := waitState(t, c, "ready").Snapshot

	h := newHarness(t)
	c = h.serve(allowAll)
	configure(t, c, s)
	h.put("work/b", "b")
	require.NoError(t, c.Snapshot(t.Context()))
	second := waitState(t, c, "ready").Snapshot
	m := latest(t, h)
	assert.Equal(t, second, m.ID)
	assert.Equal(t, first, m.Parent)
}

func TestSessionFile(t *testing.T) {
	assert.True(t, envdiff.DefaultExcludes().Match(New(Options{}, nil).statePath), "never part of a snapshot")

	h := newHarness(t)
	c := h.serve(allowAll)
	s := newSettings(t)
	s.Replicas[0].SecretKey = testSecretKey
	configure(t, c, s)
	h.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	saved := waitState(t, c, "ready").Snapshot
	info, err := os.Stat(h.s.statePath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	data, err := os.ReadFile(h.s.statePath)
	require.NoError(t, err)
	assert.Contains(t, string(data), saved)
	assert.NotContains(t, string(data), testSecretKey)

	for name, content := range map[string]string{"not JSON": "{", "not an ID": `{"snapshot":"../x"}`, "null": "null"} {
		h := newHarness(t)
		require.NoError(t, os.MkdirAll(filepath.Dir(h.s.statePath), 0o700))
		require.NoError(t, os.WriteFile(h.s.statePath, []byte(content), 0o600))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		assert.Error(t, h.s.Run(ctx), name)
		cancel()
		assert.Empty(t, h.joins(), name)
	}
}

// slowJob saves only once a file called save appears.
const slowJob = `trap 'touch asked; while [ ! -e save ]; do sleep 0.02; done; touch saved gone; exit 0' TERM; touch ready; while [ ! -e quit ]; do sleep 0.02 & wait $!; done; touch gone`

func TestShutdownStopsTheJobFirst(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	configure(t, c, newSettings(t))
	dir := startJob(t, c, slowJob, 0)

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		h.stop()
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "asked"))
		return err == nil
	}, wait, tick)
	assert.Equal(t, "running", waitState(t, c, "idle").Job.State, "status is still answered")
	assert.ErrorContains(t, c.StartJob(t.Context(), job.Spec{Command: []string{"true"}, Dir: dir}), "shutting down")
	assert.ErrorContains(t, c.ResumeJob(t.Context()), "shutting down")
	assert.False(t, h.node().isClosed())

	require.NoError(t, os.WriteFile(filepath.Join(dir, "save"), nil, 0o600))
	<-stopped
	assert.FileExists(t, filepath.Join(dir, "saved"))
	assert.True(t, h.node().isClosed())
}

func TestShutdownGivesUpOnAStubbornJob(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	configure(t, c, newSettings(t))
	startJob(t, c, stubbornJob, 100*time.Millisecond)
	h.stop()
	assert.Equal(t, "running", h.s.jobs.Status().State, "never killed")
	assert.True(t, h.node().isClosed())
}

func TestRefusalsKeepTheirKind(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	assert.ErrorIs(t, c.Restore(t.Context(), someRef), ErrNotConfigured)
	configure(t, c, newSettings(t))
	assert.ErrorIs(t, c.ResumeJob(t.Context()), job.ErrNoJob)
	dir := startJob(t, c, stubbornJob, time.Minute)
	assert.ErrorIs(t, c.Restore(t.Context(), newest(t, h)), job.ErrRunning)
	assert.ErrorIs(t, c.ResumeJob(t.Context()), job.ErrRunning)
	require.Equal(t, http.StatusAccepted, status(t, c, "POST", "/v1/job/stop", ""))
	assert.ErrorIs(t, c.Snapshot(t.Context()), ErrBusy)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "quit"), nil, 0o600))
	waitState(t, c, "ready")
}

func TestWaitStateGivesUpWhenItCannotHappen(t *testing.T) {
	// Only what an agent says that has proved itself is a refusal.
	c := newHarness(t).serve(func(r *http.Request) bool { return r.URL.Path == provePath })
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, "403")
	assert.NotErrorIs(t, err, context.DeadlineExceeded)

	c = newHarness(t).serve(allowAll)
	st, err := c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, "restarted")
	assert.NotErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, "idle", st.State)
}

func TestOlderConfigureCannotWin(t *testing.T) {
	h := newHarness(t)
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	s := settings(t)
	s.ForwardPorts = []int{1000}
	h.s.applying = func(conf *configuration) {
		if slices.Equal(conf.ForwardPorts, []int{1000}) {
			once.Do(func() {
				close(held)
				<-release
			})
		}
	}
	h.run()
	c := h.client()
	older := make(chan error, 1)
	go func() { older <- c.Configure(context.Background(), s) }()
	<-held
	next := s
	next.ForwardPorts = []int{2000}
	newer := make(chan error, 1)
	go func() { newer <- h.client().Configure(context.Background(), next) }()
	// The newer one either waits for the older or is done by now.
	select {
	case err := <-newer:
		newer <- err
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-older)
	require.NoError(t, <-newer)
	require.Eventually(t, func() bool {
		_, _, ports := h.node().services()
		return slices.Equal(ports, []int{2000})
	}, wait, tick)
}

func TestSecretsRefusedWhileRestoring(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	h.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")

	release := make(chan struct{})
	h.hookReads(func() error {
		<-release
		return nil
	})
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	err := c.PushSecrets(t.Context(), []SecretFile{secretFile("/root/.netrc", "x")})
	assert.ErrorContains(t, err, "409")
	assert.ErrorIs(t, err, ErrBusy)
	assert.NoFileExists(t, filepath.Join(h.root, "root/.netrc"))
	close(release)
	waitState(t, c, "ready")
	require.NoError(t, c.PushSecrets(t.Context(), []SecretFile{secretFile("/root/.netrc", "x")}))
}

// A handler that returns without writing is read as success.
func TestRekeyThatGivesUpSaysSo(t *testing.T) {
	for name, taken := range map[string]bool{"before the key is taken": false, "during the join": true} {
		h := newHarness(t)
		ctx, cancel := context.WithCancel(t.Context())
		if taken {
			go func() {
				<-h.s.rekeys
				cancel()
			}()
		} else {
			cancel()
		}
		w := httptest.NewRecorder()
		h.s.takeKey(w, httptest.NewRequestWithContext(ctx, http.MethodPost, rekeyPath, strings.NewReader("tskey-x")))
		assert.Equal(t, http.StatusServiceUnavailable, w.Code, name)
		assert.Contains(t, w.Body.String(), `"error"`, name)
	}
}

func TestRefusedStopDoesNotCrowdOutResults(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	dir := startJob(t, c, stubbornJob, time.Minute)
	stop := func(id string) int { return status(t, c, "POST", "/v1/job/stop", `{"id":"`+id+`"}`) }

	require.Equal(t, http.StatusAccepted, stop("kept"))
	require.Equal(t, http.StatusConflict, stop("refused-once"))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "quit"), nil, 0o600))
	waitState(t, c, "ready")
	ids := []string{"refused-once"}
	for i := range keptStops - 2 {
		ids = append(ids, "later-"+strconv.Itoa(i))
	}
	for _, id := range ids {
		require.Equal(t, http.StatusAccepted, stop(id), id)
		waitState(t, c, "ready")
	}
	assert.Equal(t, http.StatusOK, stop("kept"), "one of the last %d is still known", keptStops)
}

// failLookups makes the tailnet unable to say who asks, for a while.
func failLookups(h *harness) (mended <-chan struct{}) {
	n := h.node()
	n.setPeer(cliPeer, errors.New("the lookup timed out"))
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(50 * tick)
		n.setPeer(cliPeer, nil)
	}()
	return done
}

func TestWaitStateOutlastsFailedLookups(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	mended := failLookups(h)
	_, err := c.WaitState(t.Context(), "idle", wait)
	require.NoError(t, err)
	<-mended
}

func TestStopJobOutlastsFailedLookups(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	configure(t, c, newSettings(t))
	startJob(t, c, savingJob, 0)
	mended := failLookups(h)
	was, err := c.StopJob(t.Context())
	require.NoError(t, err)
	assert.True(t, was)
	<-mended
}

// manifestFails is a replica that takes everything but a snapshot's manifest.
type manifestFails struct{ backend.Backend }

func (r manifestFails) Put(ctx context.Context, name string, data []byte) error {
	if strings.HasPrefix(name, "snapshots/") {
		return errors.New("the replica is gone")
	}
	return r.Backend.Put(ctx, name, data)
}

// lockRecord stops the session's record from being written, by root too: a
// folder that is not empty stands where the file goes.
func lockRecord(t *testing.T, h *harness) (unlock func()) {
	t.Helper()
	path, aside := h.s.statePath, h.s.statePath+".aside"
	moved := os.Rename(path, aside)
	if !errors.Is(moved, fs.ErrNotExist) {
		require.NoError(t, moved)
	}
	require.NoError(t, os.MkdirAll(filepath.Join(path, "in-the-way"), 0o700))
	return func() {
		require.NoError(t, os.RemoveAll(path))
		if moved == nil {
			require.NoError(t, os.Rename(aside, path))
		}
	}
}

// An ID set while the record is being written must not be written back over.
func TestRecordWriteKeepsANewerSnapshotID(t *testing.T) {
	h := newHarness(t)
	const id = "20260102T030405Z-0a0b0c0d"
	set := make(chan struct{})
	require.NoError(t, h.s.writeRecord(func(r *sessionRecord) {
		r.Own = true
		go func() {
			defer close(set)
			h.s.setSnapshot(snapshot.Ref{ID: id}, nil)
		}()
		// Long enough for it to happen now, if nothing holds it back.
		select {
		case <-set:
		case <-time.After(100 * time.Millisecond):
		}
	}))
	<-set
	assert.Equal(t, id, h.s.status().Snapshot)
}

// A first save that half succeeds leaves a snapshot behind, so the home machine
// no longer calls the session new. Its tree must stay usable all the same.
func TestOwnSessionStaysOpenAfterAFailedFirstSave(t *testing.T) {
	for name, fail := range map[string]func(t *testing.T, h *harness) (mend func()){
		"the last manifest write": func(t *testing.T, h *harness) func() {
			c := h.s.configured()
			replicas, err := backend.Open(c.Replicas)
			require.NoError(t, err)
			// The first replica is written last.
			replicas[0] = manifestFails{replicas[0]}
			c.store = store.New(replicas, store.LimitsFor(c.Replicas), testPol)
			return func() {}
		},
		"the record write": lockRecord,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.put("etc/os-release", "base")
			c := h.serve(allowAll)
			s := newSettings(t)
			s.Replicas = append(s.Replicas, config.ReplicaConfig{Name: "second", Kind: "local", Path: t.TempDir()})
			configure(t, c, s)
			h.put("work/a", "a")
			mend := fail(t, h)
			require.NoError(t, c.Snapshot(t.Context()))
			_, err := c.WaitState(t.Context(), "ready", wait)
			require.Error(t, err)
			mend()

			next := h.restarted()
			next.s.jobs = h.s.jobs
			c = next.serve(allowAll)
			s.NewSession = false
			configure(t, c, s)
			assert.False(t, waitState(t, c, "idle").NeedsRestore)
			require.NoError(t, c.Snapshot(t.Context()))
			waitState(t, c, "ready")
			require.NoError(t, c.StartJob(t.Context(), job.Spec{Command: []string{"true"}, Dir: t.TempDir()}))
			require.Eventually(t, func() bool { return next.s.jobs.Status().State == "exited" }, wait, tick)
			require.NoError(t, c.ResumeJob(t.Context()))
		})
	}
}

func TestConfigureFailsIfTheSessionCannotBeNoted(t *testing.T) {
	h := newHarness(t)
	h.put("etc/os-release", "base")
	c := h.serve(allowAll)
	unlock := lockRecord(t, h)
	require.ErrorContains(t, c.Configure(t.Context(), newSettings(t)), "record")
	assert.Nil(t, h.s.configured())
	unlock()
	configure(t, c, newSettings(t))
}

func TestStatusSaysWhenARestoreIsNeeded(t *testing.T) {
	old := newHarness(t)
	c := old.serve(allowAll)
	s := newSettings(t)
	configure(t, c, s)
	assert.False(t, waitState(t, c, "idle").NeedsRestore, "a new session")
	old.put("work/a", "a")
	require.NoError(t, c.Snapshot(t.Context()))
	waitState(t, c, "ready")

	h := newHarness(t)
	h.put("etc/os-release", "base")
	c = h.serve(allowAll)
	assert.False(t, waitState(t, c, "idle").NeedsRestore, "nothing is known before configure")
	s.NewSession = false
	configure(t, c, s)
	assert.True(t, waitState(t, c, "idle").NeedsRestore)

	h.hookReads(failAfter(2))
	require.NoError(t, c.Restore(t.Context(), newest(t, h)))
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.Error(t, err)
	next := h.restarted()
	c = next.serve(allowAll)
	st, err := c.WaitState(t.Context(), "idle", wait)
	require.NoError(t, err)
	assert.True(t, st.NeedsRestore, "an unfinished restore, before configure")

	configure(t, c, s)
	require.NoError(t, c.Restore(t.Context(), newest(t, next)))
	assert.False(t, waitState(t, c, "ready").NeedsRestore)
}

// failAfter lets n reads through.
func failAfter(n int) func() error {
	var mu sync.Mutex
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		if n == 0 {
			return errors.New("the replica is gone")
		}
		n--
		return nil
	}
}

func TestShutdownRefusesRestoreAndSnapshot(t *testing.T) {
	h := newHarness(t)
	h.run()
	c := h.client()
	configure(t, c, newSettings(t))
	dir := startJob(t, c, slowJob, 0)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		h.stop()
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "asked"))
		return err == nil
	}, wait, tick)
	assert.ErrorContains(t, c.Restore(t.Context(), newest(t, h)), "shutting down")
	assert.ErrorContains(t, c.Snapshot(t.Context()), "shutting down")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "save"), nil, 0o600))
	<-stopped
}

func TestConfigureOfANewSessionMakesWork(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	s := settings(t)
	configure(t, c, s)
	assert.NoDirExists(t, filepath.Join(h.root, "work"), "a restore brings its own")
	s.NewSession = true
	configure(t, c, s)
	info, err := os.Stat(filepath.Join(h.root, "work"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o755), info.Mode().Perm())

	// What is already there stays as it is.
	require.NoError(t, os.Chmod(filepath.Join(h.root, "work"), 0o700))
	h.put("work/a", "a")
	configure(t, c, s)
	info, err = os.Stat(filepath.Join(h.root, "work"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), info.Mode().Perm())
	assert.Equal(t, "a", h.read("work/a"))
}

func TestARenameOutlastsARestart(t *testing.T) {
	h := newHarness(t)
	h.put("etc/base", "x") // a base that lists nothing is refused at the next start
	h.run()
	c := h.client()
	configure(t, c, newSettings(t))
	require.NoError(t, c.Promote(t.Context(), "satchel-moved"))
	h.stop()

	next := h.restarted()
	next.run()
	assert.Equal(t, "satchel-moved", next.node().hostname, "not the one the container was made with")
}

func TestSettingsAreNotTakenWithoutAWorkFolder(t *testing.T) {
	h := newHarness(t)
	c := h.serve(allowAll)
	// Nothing can be made under a file.
	h.put("a-file", "x")
	h.s.Root = filepath.Join(h.root, "a-file")
	assert.ErrorContains(t, c.Configure(t.Context(), newSettings(t)), "work folder")
	assert.Nil(t, h.s.configured())
	assert.NoFileExists(t, h.s.statePath, "not noted as the session's own")
}

// The one asked for is restored even if a past host has added a later one, or has
// put its own under the same ID.
func TestOnlyThePinnedSnapshotIsRestored(t *testing.T) {
	h := newHarness(t)
	h.put("etc/os-release", "base")
	c := h.serve(allowAll)
	configure(t, c, newSettings(t))
	h.put("work/a", "mine")
	require.NoError(t, c.Snapshot(t.Context()))
	mine := waitState(t, c, "ready").Saved()
	require.Equal(t, newest(t, h), mine)

	h.put("work/a", "forged")
	require.NoError(t, c.Snapshot(t.Context()))
	require.Eventually(t, func() bool { return waitState(t, c, "ready").Snapshot != mine.ID }, wait, tick)
	forged := latest(t, h)

	require.NoError(t, c.Restore(t.Context(), mine))
	assert.Equal(t, mine, waitState(t, c, "ready").Saved())
	assert.Equal(t, "mine", h.read("work/a"))

	conf := h.s.configured()
	forged.ID = mine.ID
	require.NoError(t, conf.store.PutSealed(t.Context(), conf.Domain, "snapshots/demo/"+mine.ID, forged))
	require.NoError(t, c.Restore(t.Context(), mine))
	_, err := c.WaitState(t.Context(), "ready", wait)
	require.ErrorContains(t, err, "no valid copy")
	assert.Equal(t, "mine", h.read("work/a"))

	assert.ErrorContains(t, c.Restore(t.Context(), snapshot.Ref{ID: mine.ID}), "400")
}
