package mesh

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gossh "golang.org/x/crypto/ssh"
)

func files(t *testing.T, c *gossh.Client) *sftp.Client {
	t.Helper()
	f, err := sftp.NewClient(c)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })
	return f
}

func TestSFTPRoundTrip(t *testing.T) {
	c, _ := connect(t)
	f := files(t, c)
	data := randomBytes(t, 20<<20)

	// It starts where a shell does.
	at, err := f.Getwd()
	require.NoError(t, err)
	shell, err := session(t, c).Output("pwd")
	require.NoError(t, err)
	assert.Equal(t, string(shell), at+"\n")

	up, err := f.Create("model.bin")
	require.NoError(t, err)
	_, err = io.Copy(up, bytes.NewReader(data))
	require.NoError(t, err)
	require.NoError(t, up.Close())
	require.NoError(t, f.Chmod("model.bin", 0o640))
	full := filepath.Join(os.Getenv("HOME"), "model.bin")
	stored, err := os.ReadFile(full)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(data, stored), "as stored")
	info, err := os.Stat(full)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o640), info.Mode())

	// Any place in the file system, by its full path.
	down, err := f.Open(full)
	require.NoError(t, err)
	var got bytes.Buffer
	_, err = io.Copy(&got, down)
	require.NoError(t, err)
	require.NoError(t, down.Close())
	assert.True(t, bytes.Equal(data, got.Bytes()), "as read back")
}

func TestSFTPReportsSuccess(t *testing.T) {
	c, _ := connect(t)
	// The client library has no way to wait for a subsystem.
	ch, requests, err := c.OpenChannel("session", nil)
	require.NoError(t, err)
	ok, err := ch.SendRequest("subsystem", true, gossh.Marshal(struct{ Name string }{"sftp"}))
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, ch.CloseWrite())
	ended := make(chan struct{})
	var status []byte
	go func() {
		defer close(ended)
		for r := range requests {
			if r.Type == "exit-status" {
				status = r.Payload
			}
		}
	}()
	waitFor(t, ended, "the channel stayed open")
	// scp takes anything else for a failure.
	assert.Equal(t, []byte{0, 0, 0, 0}, status)
}

func TestSFTPEndsWithTheConnection(t *testing.T) {
	for name, end := range map[string]func(c *gossh.Client, stop func()){
		"client drops": func(c *gossh.Client, _ func()) { c.Close() },
		"server stops": func(_ *gossh.Client, stop func()) { stop() },
	} {
		t.Run(name, func(t *testing.T) {
			c, stop := connect(t)
			f := files(t, c)
			_, err := f.Create("open") // and never closed
			require.NoError(t, err)
			full := filepath.Join(os.Getenv("HOME"), "open")
			require.True(t, holds(full))
			end(c, stop)
			assert.Eventually(t, func() bool { return !holds(full) && !goroutinesIn("mesh.serveFiles") },
				wait, 20*time.Millisecond, "the files were not released")
		})
	}
}

// Opening a pipe that nobody writes to blocks for good, which must not keep the
// agent from stopping.
func TestSFTPStuckOnAPipeDoesNotHoldUpTheEnd(t *testing.T) {
	c, stop := connect(t)
	pipe := filepath.Join(os.Getenv("HOME"), "pipe")
	require.NoError(t, syscall.Mkfifo(pipe, 0o600))
	f := files(t, c)
	go func() { _, _ = f.Open(pipe) }()
	require.Eventually(t, func() bool { return goroutinesIn("syscall.openat") }, wait, 10*time.Millisecond)
	started := time.Now()
	stop()
	assert.Less(t, time.Since(started), wait)
	// Lets the open go, so that nothing is left for the next test.
	w, err := os.OpenFile(pipe, os.O_RDWR, 0)
	require.NoError(t, err)
	defer w.Close()
	assert.Eventually(t, func() bool { return !goroutinesIn("syscall.openat") }, wait, 10*time.Millisecond)
}
