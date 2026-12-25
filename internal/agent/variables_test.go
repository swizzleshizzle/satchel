package agent

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/snapshot"
)

// saved takes a snapshot and returns what is in it by path.
func (h *harness) saved(c *Client) map[string]snapshot.Entry {
	h.t.Helper()
	require.NoError(h.t, c.Snapshot(h.t.Context()))
	waitState(h.t, c, stateReady)
	conf := h.s.configured()
	_, idx, err := snapshot.Latest(h.t.Context(), conf.store, conf.Domain, "demo")
	require.NoError(h.t, err)
	entries := map[string]snapshot.Entry{}
	for _, e := range idx.Entries {
		entries[e.Path] = e
	}
	return entries
}

// A provider's image can write the variables of the container to a file. Whoever
// can read the session's snapshots could then pass as its agent.
func TestFilesWithTheAgentsVariablesAreNotSaved(t *testing.T) {
	var logged strings.Builder
	log.SetOutput(&logged)
	defer log.SetOutput(io.Discard)
	h := newHarness(t)
	h.put("etc/environment", "A=1")
	h.put("root/.bashrc", "alias a=b")
	c := h.serve(allowAll)
	s := settings(t)
	s.NewSession = true
	configure(t, c, s)

	// The user's own change travels.
	h.put("etc/environment", "A=1\nMINE=2")
	h.put("work/a", "b")
	entries := h.saved(c)
	assert.Contains(t, entries, "/etc/environment")
	assert.Contains(t, entries, "/work/a")

	holding := []string{"/etc/environment", "/etc/profile.d/[x] y.sh", "/root/.bashrc", "/.launch"}
	h.put(holding[0], "A=1\nSATCHEL_PROOF="+string(testProof))
	h.put(holding[1], "export TS_AUTHKEY='tskey-first'")
	h.put(holding[2], "export SATCHEL_PROOF="+string(testProof))
	h.put(holding[3], "SATCHEL_PROOF="+string(testProof)+" /start")
	h.put("etc/other", "c")
	entries = h.saved(c)
	for _, p := range holding {
		// Nor called deleted, which would remove the file elsewhere.
		assert.NotContains(t, entries, p)
		assert.Contains(t, logged.String(), p)
	}
	assert.Contains(t, entries, "/etc/other")
	assert.Contains(t, entries, "/work/a")
	assert.NotContains(t, logged.String(), string(testProof))
}

func TestTheStatusNamesTheFilesNotSaved(t *testing.T) {
	h := newHarness(t)
	h.put("etc/os", "x")
	c := h.serve(allowAll)
	s := settings(t)
	s.NewSession = true
	configure(t, c, s)
	h.put("root/.bashrc", "alias a=b\nexport SATCHEL_PROOF="+string(testProof))
	require.NoError(t, c.Snapshot(t.Context()))
	assert.Equal(t, []string{"/root/.bashrc"}, waitState(t, c, stateReady).NotSaved)

	h.put("root/.bashrc", "alias a=b")
	require.NoError(t, c.Snapshot(t.Context()))
	assert.Empty(t, waitState(t, c, stateReady).NotSaved, "it is about the last snapshot")
}

func TestAFileThatCannotBeReadFailsTheSnapshot(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root can read everything")
	}
	h := newHarness(t)
	h.put("etc/os", "x")
	c := h.serve(allowAll)
	s := settings(t)
	s.NewSession = true
	configure(t, c, s)
	h.put("root/.bashrc", "alias a=b")
	require.NoError(t, os.Chmod(filepath.Join(h.root, "root/.bashrc"), 0))
	require.NoError(t, c.Snapshot(t.Context()))
	_, err := c.WaitState(t.Context(), stateReady, wait)
	assert.ErrorContains(t, err, "/root/.bashrc")
}

// A rented host can answer anything.
func TestTheFilesNotSavedAreFitToPrint(t *testing.T) {
	answer, err := json.Marshal(map[string]any{"state": "ready", "notSaved": slices.Repeat([]string{"/a\x1b[2J"}, 500)})
	require.NoError(t, err)
	c := newTestClient(at(startAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == provePath {
			var req proofRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mac, _ := testProof.Answer(req.Nonce, testPeer)
			writeReply(w, http.StatusOK, proofReply{mac})
			return
		}
		_, _ = w.Write(answer)
	}))))
	st, err := c.Status(t.Context())
	require.NoError(t, err)
	assert.NotContains(t, st.NotSavedWarning(), "\x1b")
	assert.Less(t, len(st.NotSavedWarning()), 2000)
	assert.Contains(t, st.NotSavedWarning(), "480 more")
	assert.Empty(t, Status{}.NotSavedWarning())
}
