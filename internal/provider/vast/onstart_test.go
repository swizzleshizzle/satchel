//go:build unix

package vast

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const onstartURL = "https://bin.invalid/satchel?X-Amz-Signature=cafe"

// machine is a rented one that has only the given download tools, each a script.
// It runs the onstart script and returns what ends up in the log.
func machine(t *testing.T, shell string, tools map[string]string, url string, real ...string) string {
	t.Helper()
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	// Without it python has to do.
	if len(real) == 0 {
		real = []string{"sha256sum"}
	}
	for _, name := range append(real, "mkdir", "mv", "chmod", "nohup", "cat") {
		path, err := exec.LookPath(name)
		require.NoError(t, err)
		require.NoError(t, os.Symlink(path, filepath.Join(bin, name)))
	}
	tools["sleep"] = "exit 0"
	for name, script := range tools {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o755))
	}
	// Under "home" is the binary that the home machine has, if not program, and
	// under "present" one left by an earlier start.
	if old, ok := tools["present"]; ok {
		require.NoError(t, os.Mkdir(filepath.Join(root, "opt"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, "opt", "satchel"), []byte(old), 0o755))
	}
	log := filepath.Join(root, "satchel.log")
	script := strings.NewReplacer("/opt/satchel", filepath.Join(root, "opt"), "/var/log/satchel.log", log).Replace(Onstart(sumOf(cmp.Or(tools["home"], program))))

	sh, err := exec.LookPath(shell)
	require.NoError(t, err)
	cmd := exec.Command(sh, "-c", script)
	cmd.Env = []string{"PATH=" + bin, "SATCHEL_BIN_URL=" + url}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	assert.NotContains(t, string(out), "Signature")

	// The agent is left running in the background.
	var got []byte
	require.Eventually(t, func() bool {
		got, err = os.ReadFile(log)
		return err == nil && len(got) > 0
	}, 5*time.Second, 10*time.Millisecond)
	return string(got)
}

// program is a stand-in for the satchel binary.
const program = "#!/bin/sh\necho \"started: $*\"\n"

func sumOf(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// download writes program to the file in $out.
const download = `printf '#!/bin/sh\necho "started: $*"\n' > "$out"`

// The base image may have no curl.
func TestOnstartDownloadsWithWhatIsThere(t *testing.T) {
	for _, shell := range []string{"sh", "bash"} {
		for name, tools := range map[string]map[string]string{
			"curl":    {"curl": `out=$4; ` + download},
			"wget":    {"wget": `out=$3; ` + download},
			"python3": {"python3": `out=$3; ` + download},
			"python":  {"python": `out=$3; ` + download},
		} {
			t.Run(shell+" "+name, func(t *testing.T) {
				assert.Equal(t, "started: agent serve\n", machine(t, shell, tools, onstartURL))
			})
		}
	}
}

func TestOnstartTriesAgainAndSaysThatItFailed(t *testing.T) {
	// Each tool says the URL, as they do when they fail.
	const fail = `echo "cannot get $SATCHEL_BIN_URL" >&2; echo "$SATCHEL_BIN_URL"; exit 1`
	t.Run("twice", func(t *testing.T) {
		tried := filepath.Join(t.TempDir(), "tried")
		curl := `echo x >> ` + tried + `; [ "$(cat ` + tried + `)" = "x
x
x" ] || { ` + fail + `; }; out=$4; ` + download
		assert.Equal(t, "started: agent serve\n", machine(t, "sh", map[string]string{"curl": curl}, onstartURL))
	})
	t.Run("for good", func(t *testing.T) {
		log := machine(t, "sh", map[string]string{"curl": fail}, onstartURL)
		assert.Contains(t, log, "could not download")
		assert.NotContains(t, log, "Signature")
		assert.NotContains(t, log, "started: ")
	})
}

func TestOnstartFitsAndParses(t *testing.T) {
	assert.LessOrEqual(t, len(Onstart(sumOf(program))), 4048)
	for _, shell := range []string{"sh", "bash"} {
		out, err := exec.Command(shell, "-n", "-c", Onstart(sumOf(program))).CombinedOutput()
		assert.NoError(t, err, "%s: %s", shell, out)
	}
}

// The python fallback for real: the other tests stand a script in for it.
func TestOnstartDownloadsWithPython(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("no python3")
	}
	served := filepath.Join(t.TempDir(), "satchel")
	require.NoError(t, os.WriteFile(served, []byte(program), 0o600))
	assert.Equal(t, "started: agent serve\n",
		machine(t, "sh", map[string]string{}, "file://"+served, "python3"))
}

// A restarted machine starts its agent after the link has expired.
func TestOnstartKeepsABinaryThatRuns(t *testing.T) {
	const kept = "#!/bin/sh\necho \"kept: $*\"\n"
	log := machine(t, "sh", map[string]string{"curl": "exit 1", "present": kept, "home": kept}, onstartURL)
	assert.Equal(t, "kept: agent serve\n", log)
}

// Whoever has rented a machine for satchel had the key to the bucket, and could
// have put another program there.
func TestOnstartRunsOnlyTheHomeMachinesBinary(t *testing.T) {
	const planted = "#!/bin/sh\necho \"planted: $*\" >> \"${0%/*}/../satchel.log\"\n"
	plant := `printf '%s' "$PLANTED" > "$out"`
	for name, real := range map[string][]string{"sha256sum": nil, "python": {"python3"}, "neither": {"sh"}} {
		t.Run(name, func(t *testing.T) {
			log := machine(t, "sh", map[string]string{"curl": "out=$4; PLANTED='" + planted + "'; " + plant}, onstartURL, real...)
			assert.Contains(t, log, "could not download")
			assert.Equal(t, 1, strings.Count(log, "\n"), log)
			assert.NotContains(t, log, "planted: ")
		})
	}
	t.Run("already there", func(t *testing.T) {
		tools := map[string]string{"curl": "out=$4; " + download, "present": planted}
		assert.Equal(t, "started: agent serve\n", machine(t, "sh", tools, onstartURL))
	})
}
