package envdiff

import (
	"encoding/json"
	"io/fs"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var baseTime = time.Date(2020, 1, 2, 3, 4, 5, 123456789, time.UTC)

// put writes a file with a fixed mtime, so a later rewrite is always visible.
func put(t *testing.T, root, p, content string) {
	t.Helper()
	full := filepath.Join(root, p)
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	require.NoError(t, os.Chmod(full, 0o644)) // independent of the umask
	require.NoError(t, os.Chtimes(full, baseTime, baseTime))
}

func scan(t *testing.T, root string, ex Excludes) BaseIndex {
	t.Helper()
	idx, err := Scan(root, ex)
	require.NoError(t, err)
	return idx
}

func diff(t *testing.T, root string, base BaseIndex, ex Excludes) []Change {
	t.Helper()
	changes, err := Diff(root, base, ex)
	require.NoError(t, err)
	return changes
}

func TestDiffDetectsAddModifyDelete(t *testing.T) {
	root := t.TempDir()
	put(t, root, "work/keep.txt", "same")
	put(t, root, "work/edit.txt", "before")
	put(t, root, "work/touch.txt", "same")
	put(t, root, "work/gone.txt", "bye")
	put(t, root, "work/old/deep/a.txt", "a")
	base := scan(t, root, nil)
	assert.Empty(t, diff(t, root, base, nil))

	put(t, root, "work/edit.txt", "after, and longer")
	later := baseTime.Add(time.Nanosecond * 1000)
	require.NoError(t, os.Chtimes(filepath.Join(root, "work/touch.txt"), later, later))
	require.NoError(t, os.Remove(filepath.Join(root, "work/gone.txt")))
	require.NoError(t, os.RemoveAll(filepath.Join(root, "work/old")))
	put(t, root, "work/new.txt", "hi")

	assert.Equal(t, []Change{
		{"/work/edit.txt", Modified},
		{"/work/gone.txt", Deleted},
		{"/work/new.txt", Added},
		{"/work/old", Deleted},
		{"/work/old/deep", Deleted},
		{"/work/old/deep/a.txt", Deleted},
		{"/work/touch.txt", Modified},
	}, diff(t, root, base, nil))
}

func TestDiffReportsTypeChanges(t *testing.T) {
	root := t.TempDir()
	put(t, root, "file-to-link", "x")
	put(t, root, "dir-to-file/child", "x")
	base := scan(t, root, nil)

	require.NoError(t, os.Remove(filepath.Join(root, "file-to-link")))
	require.NoError(t, os.Symlink("elsewhere", filepath.Join(root, "file-to-link")))
	require.NoError(t, os.RemoveAll(filepath.Join(root, "dir-to-file")))
	put(t, root, "dir-to-file", "now a file")

	assert.Equal(t, []Change{
		{"/dir-to-file", Modified},
		{"/dir-to-file/child", Deleted},
		{"/file-to-link", Modified},
	}, diff(t, root, base, nil))
}

func TestDiffComparesOwner(t *testing.T) {
	root := t.TempDir()
	put(t, root, "d/f", "x")
	base := scan(t, root, nil)
	for _, p := range []string{"/d", "/d/f"} {
		st := base[p]
		st.UID++
		base[p] = st
	}

	assert.Equal(t, []Change{{"/d", Modified}, {"/d/f", Modified}}, diff(t, root, base, nil))
}

func TestDiffIgnoresFolderTimes(t *testing.T) {
	root := t.TempDir()
	put(t, root, "work/a", "a")
	require.NoError(t, os.Chtimes(filepath.Join(root, "work"), baseTime, baseTime))
	base := scan(t, root, nil)

	put(t, root, "work/b", "b")
	assert.Equal(t, []Change{{"/work/b", Added}}, diff(t, root, base, nil))

	require.NoError(t, os.Chmod(filepath.Join(root, "work"), 0o700))
	assert.Equal(t, []Change{{"/work", Modified}, {"/work/b", Added}}, diff(t, root, base, nil))
}

func TestDefaultExcludesList(t *testing.T) {
	assert.Equal(t, Excludes{
		"/proc/", "/sys/", "/dev/", "/run/", "/tmp/", "/var/tmp/", "/mnt/", "/media/", "/lost+found/",
		"/etc/hostname", "/etc/hosts", "/etc/resolv.conf", "/etc/mtab", "/root/.ssh/", "/etc/ssh/ssh_host_*",
		"/usr/lib/wsl/", "/usr/lib/x86_64-linux-gnu/libcuda*", "/usr/lib/x86_64-linux-gnu/libnvidia*",
		"/usr/lib/x86_64-linux-gnu/libnvcuvid*", "/usr/bin/nvidia-*", "/var/lib/satchel/", "/opt/satchel/",
		"/var/log/satchel.log", "/root/.claude/.credentials.json", "/root/.netrc", "/root/.git-credentials",
		"/root/.cache/huggingface/hub/", "/root/.cache/huggingface/token", "/var/cache/apt/",
	}, DefaultExcludes())
	for _, pat := range DefaultExcludes() {
		_, err := path.Match(pat, "")
		assert.NoError(t, err, pat)
	}
}

func TestDefaultExcludesSecretsAndDrivers(t *testing.T) {
	ex := DefaultExcludes()
	for _, p := range []string{
		"/root/.claude/.credentials.json",
		"/root/.ssh/id_ed25519",
		"/usr/lib/x86_64-linux-gnu/libcuda.so.1",
		"/usr/lib/wsl/lib/libcuda.so",
		"/etc/hosts",
		"/etc/ssh/ssh_host_ed25519_key",
		"/root/.cache/huggingface/token",
		"/proc/1/status",
	} {
		assert.True(t, ex.Match(p), p)
	}
	for _, p := range []string{
		"/",
		"/root/.claude/projects/x.jsonl",
		"/work/train.py",
		"/usr/lib/python3/dist-packages/foo.py",
		"/etc/ssh/sshd_config",
	} {
		assert.False(t, ex.Match(p), p)
	}
}

func TestMatchCoversChildren(t *testing.T) {
	ex := Excludes{"/proc/", "/usr/bin/nvidia-*", "/etc/hosts", "/home/*/.ssh/"}
	for _, p := range []string{
		"/proc", "/proc/1/status", "/usr/bin/nvidia-x/y", "/etc/hosts", "/etc/hosts/x",
		"/home/u/.ssh", "/home/u/.ssh/key",
	} {
		assert.True(t, ex.Match(p), p)
	}
	for _, p := range []string{"/procfoo", "/usr/bin/nvidia", "/etc/hosts.allow", "/home/a/b/.ssh"} {
		assert.False(t, ex.Match(p), p)
	}
}

func TestScanRejectsBadPattern(t *testing.T) {
	// A pattern that can never match would silently let through what it was meant to keep out.
	_, err := Scan(t.TempDir(), Excludes{"/root/[secret"})
	assert.ErrorIs(t, err, path.ErrBadPattern)
}

func TestDiffIgnoresExcluded(t *testing.T) {
	root := t.TempDir()
	base := scan(t, root, DefaultExcludes())
	put(t, root, "root/.claude/.credentials.json", "secret")

	assert.Equal(t, []Change{{"/root", Added}, {"/root/.claude", Added}},
		diff(t, root, base, DefaultExcludes()))
}

func TestDiffNeverReportsExcludedBasePaths(t *testing.T) {
	// The base may have been scanned with a shorter exclude list.
	root := t.TempDir()
	base := scan(t, root, nil)
	base["/root/.netrc"] = FileStat{Mode: 0o600}
	base["/proc/1/status"] = FileStat{Mode: 0o444}

	assert.Empty(t, diff(t, root, base, DefaultExcludes()))
}

func TestScanContinuesAfterExcludedFile(t *testing.T) {
	root := t.TempDir()
	put(t, root, "root/.netrc", "secret")
	put(t, root, "root/.zshrc", "alias")

	idx := scan(t, root, DefaultExcludes())
	assert.NotContains(t, idx, "/root/.netrc")
	assert.Contains(t, idx, "/root/.zshrc")
}

func TestContainerPath(t *testing.T) {
	for _, tc := range []struct{ root, p, want string }{
		{"/", "/", "/"},
		{"/", "/etc/hosts", "/etc/hosts"},
		{"/srv/x", "/srv/x", "/"},
		{"/srv/x", "/srv/x/etc/hosts", "/etc/hosts"},
		{"/srv/x/", "/srv/x/etc", "/etc"},
	} {
		got, err := containerPath(tc.root, tc.p)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got, "%s in %s", tc.p, tc.root)
	}
}

func TestScanDoesNotFollowSymlinks(t *testing.T) {
	root := t.TempDir()
	put(t, root, "real/file", "x")
	require.NoError(t, os.Symlink("real", filepath.Join(root, "dirlink")))
	require.NoError(t, os.Symlink("/nowhere", filepath.Join(root, "dangling")))

	idx := scan(t, root, nil)
	assert.ElementsMatch(t, []string{"/", "/real", "/real/file", "/dirlink", "/dangling"}, keys(idx))
	assert.Equal(t, fs.ModeSymlink, idx["/dirlink"].Mode.Type())
	assert.Equal(t, "real", idx["/dirlink"].Link)
	assert.Equal(t, "/nowhere", idx["/dangling"].Link)

	require.NoError(t, os.Remove(filepath.Join(root, "dangling")))
	require.NoError(t, os.Symlink("/nowhere-else", filepath.Join(root, "dangling")))
	assert.Equal(t, []Change{{"/dangling", Modified}}, diff(t, root, idx, nil))
}

func keys(idx BaseIndex) []string {
	var out []string
	for k := range idx {
		out = append(out, k)
	}
	return out
}

func TestScanRecordsStat(t *testing.T) {
	root := t.TempDir()
	put(t, root, "f", "12345")

	assert.Equal(t, FileStat{
		Mode: 0o644, Size: 5, MTime: baseTime.UnixNano(), UID: os.Getuid(), GID: os.Getgid(),
	}, scan(t, root, nil)["/f"])
}

func TestScanSurvivesJSONRoundTrip(t *testing.T) {
	root := t.TempDir()
	put(t, root, "dir/plain", "x")
	require.NoError(t, os.Symlink("plain", filepath.Join(root, "dir/link")))
	// Linux names are bytes, not text; these two are not valid UTF-8 and differ by one byte.
	put(t, root, "dir/caf\xe9", "latin-1")
	put(t, root, "dir/caf\xe8", "latin-1")
	require.NoError(t, os.Symlink("caf\xe9", filepath.Join(root, "dir/oddlink")))
	idx := scan(t, root, nil)

	data, err := json.Marshal(idx)
	require.NoError(t, err)
	var back BaseIndex
	require.NoError(t, json.Unmarshal(data, &back))

	assert.Equal(t, idx, back)
	// Ordinary names are stored exactly as the default encoding would store them.
	plain := BaseIndex{"/a": {Mode: 0o644, Size: 1, Link: "b"}}
	want, err := json.Marshal(map[string]FileStat(plain))
	require.NoError(t, err)
	got, err := json.Marshal(plain)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(got))
	assert.Empty(t, diff(t, root, back, nil))
}

func TestScanSkipsSpecialFiles(t *testing.T) {
	root := t.TempDir()
	put(t, root, "regular", "x")
	require.NoError(t, syscall.Mkfifo(filepath.Join(root, "pipe"), 0o600))
	l, err := net.Listen("unix", filepath.Join(root, "sock"))
	require.NoError(t, err)
	defer l.Close()

	assert.ElementsMatch(t, []string{"/", "/regular"}, keys(scan(t, root, nil)))
}

func TestScanFailsOnUnreadableFolder(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any folder")
	}
	root := t.TempDir()
	locked := filepath.Join(root, "locked")
	put(t, root, "locked/f", "x")
	require.NoError(t, os.Chmod(locked, 0))
	t.Cleanup(func() { assert.NoError(t, os.Chmod(locked, 0o755)) })

	idx, err := Scan(root, nil)
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.Nil(t, idx)

	// An excluded folder is never opened, so it cannot fail the scan.
	scan(t, root, Excludes{"/locked/"})
}

func TestScanFailsOnBadRoot(t *testing.T) {
	// An empty result here would make Diff report the whole base as deleted.
	dir := t.TempDir()
	put(t, dir, "file", "x")

	_, err := Scan(filepath.Join(dir, "missing"), nil)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	_, err = Scan(filepath.Join(dir, "file"), nil)
	assert.ErrorContains(t, err, "not a folder")
}

func TestScanSkipsVanishingEntries(t *testing.T) {
	// A session keeps writing while it is scanned.
	root := t.TempDir()
	put(t, root, "stable", "x")
	churn := filepath.Join(root, "churn")

	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		// Each name keeps its type, so "not found" is the only error the scan can meet.
		cycle := func() error {
			for i := range 20 {
				dir := filepath.Join(churn, strconv.Itoa(i))
				if err := os.MkdirAll(dir, 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(dir, "f"), nil, 0o644); err != nil {
					return err
				}
				if err := os.Symlink("f", filepath.Join(dir, "l")); err != nil {
					return err
				}
			}
			return os.RemoveAll(churn)
		}
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if err := cycle(); err != nil {
				done <- err
				return
			}
		}
	}()
	defer func() {
		close(stop)
		assert.NoError(t, <-done)
	}()

	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); {
		idx, err := Scan(root, nil)
		require.NoError(t, err)
		require.Contains(t, idx, "/stable")
	}
}

func TestMatchDoesNotAllocate(t *testing.T) {
	ex := DefaultExcludes()
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		ex.Match("/usr/lib/python3/dist-packages/pkg/module.py")
	}))
}
