package envdiff

import (
	"encoding/json"
	"errors"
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
	// TestDiffReportsTheTypeItSaw looks at the types.
	for i := range changes {
		changes[i].Type = 0
	}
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
		{Path: "/work/edit.txt", Kind: Modified},
		{Path: "/work/gone.txt", Kind: Deleted},
		{Path: "/work/new.txt", Kind: Added},
		{Path: "/work/old", Kind: Deleted},
		{Path: "/work/old/deep", Kind: Deleted},
		{Path: "/work/old/deep/a.txt", Kind: Deleted},
		{Path: "/work/touch.txt", Kind: Modified},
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
		{Path: "/dir-to-file", Kind: Modified},
		{Path: "/dir-to-file/child", Kind: Deleted},
		{Path: "/file-to-link", Kind: Modified},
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

	assert.Equal(t, []Change{{Path: "/d", Kind: Modified}, {Path: "/d/f", Kind: Modified}}, diff(t, root, base, nil))
}

func TestDiffIgnoresFolderTimes(t *testing.T) {
	root := t.TempDir()
	put(t, root, "work/a", "a")
	require.NoError(t, os.Chtimes(filepath.Join(root, "work"), baseTime, baseTime))
	base := scan(t, root, nil)

	put(t, root, "work/b", "b")
	assert.Equal(t, []Change{{Path: "/work/b", Kind: Added}}, diff(t, root, base, nil))

	require.NoError(t, os.Chmod(filepath.Join(root, "work"), 0o700))
	assert.Equal(t, []Change{{Path: "/work", Kind: Modified}, {Path: "/work/b", Kind: Added}}, diff(t, root, base, nil))
}

func TestDefaultExcludesList(t *testing.T) {
	assert.ElementsMatch(t, Excludes{
		"/proc/", "/sys/", "/dev/", "/run/", "/tmp/", "/var/tmp/", "/mnt/", "/media/", "/lost+found/",
		"/etc/hostname", "/etc/hosts", "/etc/resolv.conf", "/etc/mtab",
		"/usr/lib/wsl/", "/usr/lib/x86_64-linux-gnu/libcuda*", "/usr/lib/x86_64-linux-gnu/libnvidia*",
		"/usr/lib/x86_64-linux-gnu/libnvcuvid*", "/usr/lib/x86_64-linux-gnu/libnvoptix*",
		"/usr/lib/x86_64-linux-gnu/lib*_nvidia*", "/usr/lib/x86_64-linux-gnu/vdpau/libvdpau_nvidia*",
		"/usr/lib/x86_64-linux-gnu/libdxcore.so", "/usr/lib/i386-linux-gnu/libcuda*",
		"/usr/lib/i386-linux-gnu/libnvidia*", "/usr/lib/firmware/nvidia/", "/usr/bin/nvidia-*", "/var/lib/satchel/", "/opt/satchel/",
		"/var/log/satchel.log",
		"/root/.ssh/", "/etc/ssh/ssh_host_*", "/root/.claude/.credentials.json*", "/root/.netrc*",
		"/root/.git-credentials*", "/root/.cache/huggingface/token", "/root/.cache/huggingface/token[^a-z]*",
		"/root/.cache/huggingface/stored_tokens", "/root/.cache/huggingface/stored_tokens[^a-z]*",
		"/root/.cache/huggingface/hub/", "/var/cache/apt/",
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
		"/usr/lib/x86_64-linux-gnu/libGLX_nvidia.so.0",
		"/usr/lib/x86_64-linux-gnu/vdpau/libvdpau_nvidia.so.1",
		"/usr/lib/firmware/nvidia/1.0/gsp.bin",
		"/root/.cache/huggingface/stored_tokens",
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

func TestRejectsRelativePattern(t *testing.T) {
	for _, pattern := range []string{"", "root/.ssh/", "*.key"} {
		_, err := Scan(t.TempDir(), Excludes{pattern})
		assert.ErrorContains(t, err, "must start with /", "%q", pattern)
		_, err = Diff(t.TempDir(), BaseIndex{}, Excludes{pattern})
		assert.ErrorContains(t, err, "must start with /", "%q", pattern)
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

	assert.Equal(t, []Change{{Path: "/root", Kind: Added}, {Path: "/root/.claude", Kind: Added}},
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

// What a marked path was is not known, so a pattern for files does not cover it.
func TestDiffReportsAMarkedPathThatIsGone(t *testing.T) {
	ex := Excludes{"/work/token", OnlyFiles + "/work/token.old"}
	base := BaseIndex{"/work/token": Differs, "/work/token.old": Differs, "/work/token.old/keep": Differs}
	assert.Equal(t, []Change{{Path: "/work/token.old", Kind: Deleted}, {Path: "/work/token.old/keep", Kind: Deleted}},
		diff(t, t.TempDir(), base, ex))
}

func TestDiffNeverReportsTheRoot(t *testing.T) {
	// An index stored by an earlier version has an entry for the root.
	root := t.TempDir()
	base := scan(t, root, nil)
	base["/"] = FileStat{Mode: fs.ModeDir | 0o755}

	assert.Empty(t, diff(t, root, base, nil))
}

func TestScanContinuesAfterExcludedFile(t *testing.T) {
	root := t.TempDir()
	put(t, root, "root/.netrc", "secret")
	put(t, root, "root/.zshrc", "alias")

	idx := scan(t, root, DefaultExcludes())
	assert.NotContains(t, idx, "/root/.netrc")
	assert.Contains(t, idx, "/root/.zshrc")
}

func TestScanRootIsNotAnEntry(t *testing.T) {
	root := t.TempDir()
	put(t, root, "etc/f", "x")
	// Keys must not depend on how the root is written.
	base := scan(t, root+"/", nil)
	assert.ElementsMatch(t, []string{"/etc", "/etc/f"}, keys(base))

	require.NoError(t, os.Chmod(root, 0o700))
	assert.Empty(t, diff(t, root, base, nil))
}

func TestScanDoesNotFollowSymlinks(t *testing.T) {
	root := t.TempDir()
	put(t, root, "real/file", "x")
	require.NoError(t, os.Symlink("real", filepath.Join(root, "dirlink")))
	require.NoError(t, os.Symlink("/nowhere", filepath.Join(root, "dangling")))

	idx := scan(t, root, nil)
	assert.ElementsMatch(t, []string{"/real", "/real/file", "/dirlink", "/dangling"}, keys(idx))
	assert.Equal(t, fs.ModeSymlink, idx["/dirlink"].Mode.Type())
	assert.Equal(t, "real", idx["/dirlink"].Link)
	assert.Equal(t, "/nowhere", idx["/dangling"].Link)

	require.NoError(t, os.Remove(filepath.Join(root, "dangling")))
	require.NoError(t, os.Symlink("/nowhere-else", filepath.Join(root, "dangling")))
	assert.Equal(t, []Change{{Path: "/dangling", Kind: Modified}}, diff(t, root, idx, nil))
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

	assert.ElementsMatch(t, []string{"/regular"}, keys(scan(t, root, nil)))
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

func TestScanRefusesAnEmptyRoot(t *testing.T) {
	// The current folder is a good root, so this would otherwise succeed.
	t.Chdir(t.TempDir())

	idx, err := Scan("", nil)
	assert.ErrorContains(t, err, "empty path")
	assert.Nil(t, idx)
	changes, err := Diff("", BaseIndex{}, nil)
	assert.ErrorContains(t, err, "empty path")
	assert.Nil(t, changes)
}

func TestScanCopesWithVanishingEntries(t *testing.T) {
	// A session keeps writing while it is scanned.
	root := t.TempDir()
	put(t, root, "stable", "x")
	// Each name keeps its type, so a scan can only meet entries that are gone.
	defer churn(t, func() error {
		for i := range 20 {
			dir := filepath.Join(root, "churn", strconv.Itoa(i))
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
		time.Sleep(churnPause)
		err := os.RemoveAll(filepath.Join(root, "churn"))
		time.Sleep(churnPause)
		return err
	})()

	finished := 0
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); {
		idx, err := Scan(root, nil)
		if errors.Is(err, ErrBusy) {
			continue
		}
		require.NoError(t, err)
		finished++
		require.Contains(t, idx, "/stable")
	}
	assert.Positive(t, finished, "no scan finished, so nothing was checked")
}

func TestMatchDoesNotAllocate(t *testing.T) {
	ex := DefaultExcludes()
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		ex.Match("/usr/lib/python3/dist-packages/pkg/module.py")
	}))
}

// setHook installs fn for one test.
func setHook(t *testing.T, hook *func(string), fn func(string)) {
	t.Helper()
	*hook = fn
	t.Cleanup(func() { *hook = nil })
}

// once runs fn the first time the hook fires for dir.
func once(dir string, fn func()) func(string) {
	done := false
	return func(p string) {
		if p == dir && !done {
			done = true
			fn()
		}
	}
}

// secretTree has an excluded folder holding a key, and an ordinary folder that a
// link to it can replace.
func secretTree(t *testing.T) (root string, swap func()) {
	t.Helper()
	root = t.TempDir()
	put(t, root, "secret/key", "k")
	put(t, root, "work/d/mine", "m")
	d := filepath.Join(root, "work/d")
	return root, func() {
		require.NoError(t, os.Rename(d, d+".old"))
		require.NoError(t, os.Symlink("../secret", d))
	}
}

func TestScanNeverListsThroughALinkThatReplacedAFolder(t *testing.T) {
	for name, hook := range map[string]*func(string){
		"after the parent was listed":  &onListed,
		"after the folder was statted": &onOpen,
	} {
		t.Run(name, func(t *testing.T) {
			root, swap := secretTree(t)
			at := "/work"
			if hook == &onOpen {
				at = "/work/d"
			}
			setHook(t, hook, once(at, swap))

			idx := scan(t, root, Excludes{"/secret/"})
			assert.NotContains(t, idx, "/work/d/key")
			assert.Equal(t, fs.ModeSymlink, idx["/work/d"].Mode.Type())
			assert.Contains(t, idx, "/work/d.old/mine")
		})
	}
}

func TestScanSeesContentsOfAFolderThatReplacedAFile(t *testing.T) {
	root := t.TempDir()
	put(t, root, "d/x", "file")
	setHook(t, &onListed, once("/d", func() {
		require.NoError(t, os.Remove(filepath.Join(root, "d/x")))
		put(t, root, "d/x/inside", "y")
	}))

	assert.Contains(t, scan(t, root, nil), "/d/x/inside")
}

func TestScanDropsAFileThatBecameAPipe(t *testing.T) {
	root := t.TempDir()
	put(t, root, "f", "file")
	base := scan(t, root, nil)
	setHook(t, &onListed, once("/", func() {
		require.NoError(t, os.Remove(filepath.Join(root, "f")))
		require.NoError(t, syscall.Mkfifo(filepath.Join(root, "f"), 0o600))
	}))

	assert.Equal(t, []Change{{Path: "/f", Kind: Deleted}}, diff(t, root, base, nil))
}

func TestDiffRenameIntoAListedFolderIsNotABareDeletion(t *testing.T) {
	root := t.TempDir()
	put(t, root, "a/other", "o")
	put(t, root, "b/f", "data")
	base := scan(t, root, nil)
	// Neither folder's listing holds the file, and no listed name goes missing.
	setHook(t, &onListed, once("/a", func() {
		require.NoError(t, os.Rename(filepath.Join(root, "b/f"), filepath.Join(root, "a/f")))
	}))

	assert.Equal(t, []Change{{Path: "/a/f", Kind: Added}, {Path: "/b/f", Kind: Deleted}}, diff(t, root, base, nil))
}

// renameOnEveryListing moves a file between two names, the first n times the root
// is listed, so that the listed name is always gone when the scan looks for it.
func renameOnEveryListing(t *testing.T, root string, n int) *int {
	t.Helper()
	names := []string{filepath.Join(root, "f"), filepath.Join(root, "g")}
	put(t, root, "f", "x")
	calls := new(int)
	setHook(t, &onListed, func(p string) {
		if p == "/" && *calls < n {
			require.NoError(t, os.Rename(names[*calls%2], names[(*calls+1)%2]))
			*calls++
		}
	})
	return calls
}

func TestScanRetriesUntilStable(t *testing.T) {
	root := t.TempDir()
	calls := renameOnEveryListing(t, root, scanAttempts-1)

	idx := scan(t, root, nil)
	assert.Equal(t, scanAttempts-1, *calls)
	assert.Equal(t, []string{"/f"}, keys(idx))
}

func TestScanAndDiffGiveUpWhenBusy(t *testing.T) {
	root := t.TempDir()
	calls := renameOnEveryListing(t, root, 100)

	idx, err := Scan(root, nil)
	assert.ErrorIs(t, err, ErrBusy)
	assert.Nil(t, idx)
	assert.Equal(t, 3, *calls)

	_, err = Diff(root, BaseIndex{}, nil)
	assert.ErrorIs(t, err, ErrBusy)
}

// Longer than a scan of these small trees, so that some scans finish and their
// results get checked, and short enough that others are interrupted.
const churnPause = 60 * time.Millisecond

// churn runs cycle in a loop until the returned function is called.
func churn(t *testing.T, cycle func() error) (stop func()) {
	t.Helper()
	quit, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			select {
			case <-quit:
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
	return func() {
		close(quit)
		assert.NoError(t, <-done)
	}
}

func TestScanUnderLinkSwapsNeverEntersTheExcludedFolder(t *testing.T) {
	root := t.TempDir()
	put(t, root, "secret/key", "k")
	for i := range 20 {
		put(t, root, "work/d/mine"+strconv.Itoa(i), "m")
	}
	d := filepath.Join(root, "work/d")
	pause := time.Duration(0)
	defer churn(t, func() error {
		// Alternates between swapping without rest and standing still.
		pause = churnPause - pause
		err := errors.Join(
			os.Rename(d, d+".old"),
			os.Symlink("../secret", d),
			os.Remove(d),
			os.Rename(d+".old", d),
		)
		time.Sleep(pause)
		return err
	})()

	finished := 0
	for deadline := time.Now().Add(1500 * time.Millisecond); time.Now().Before(deadline); {
		idx, err := Scan(root, Excludes{"/secret/"})
		if errors.Is(err, ErrBusy) {
			continue
		}
		require.NoError(t, err)
		finished++
		for p := range idx {
			require.NotEqual(t, "key", path.Base(p), p)
		}
	}
	assert.Positive(t, finished, "no scan finished, so nothing was checked")
}

func TestScanUnderRenamesNeverLosesTheFile(t *testing.T) {
	root := t.TempDir()
	for i := range 50 {
		put(t, root, "a/other"+strconv.Itoa(i), "o")
		put(t, root, "b/other"+strconv.Itoa(i), "o")
	}
	put(t, root, "a/moving", "data")
	a, b := filepath.Join(root, "a/moving"), filepath.Join(root, "b/moving")
	defer churn(t, func() error {
		if err := os.Rename(a, b); err != nil {
			return err
		}
		time.Sleep(churnPause)
		err := os.Rename(b, a)
		time.Sleep(churnPause)
		return err
	})()

	finished := 0
	for deadline := time.Now().Add(1500 * time.Millisecond); time.Now().Before(deadline); {
		idx, err := Scan(root, nil)
		if errors.Is(err, ErrBusy) {
			continue
		}
		require.NoError(t, err)
		finished++
		_, inA := idx["/a/moving"]
		_, inB := idx["/b/moving"]
		require.True(t, inA || inB, "the file is in neither folder")
	}
	assert.Positive(t, finished, "no scan finished, so nothing was checked")
}

func TestDiffReportsAFileReplacedBySpecialFileAsDeleted(t *testing.T) {
	root := t.TempDir()
	put(t, root, "f", "x")
	base := scan(t, root, nil)
	require.NoError(t, os.Remove(filepath.Join(root, "f")))
	require.NoError(t, syscall.Mkfifo(filepath.Join(root, "f"), 0o600))

	assert.Equal(t, []Change{{Path: "/f", Kind: Deleted}}, diff(t, root, base, nil))
}

func TestCredentials(t *testing.T) {
	ex := Credentials()
	assert.Equal(t, Excludes{
		"/root/.ssh/", "/etc/ssh/ssh_host_*", "/root/.claude/.credentials.json*", "/root/.netrc*",
		"/root/.git-credentials*", "/root/.cache/huggingface/token", "/root/.cache/huggingface/token[^a-z]*",
		"/root/.cache/huggingface/stored_tokens", "/root/.cache/huggingface/stored_tokens[^a-z]*",
	}, ex)
	assert.Subset(t, DefaultExcludes(), ex)
	for _, p := range []string{
		"/root/.netrc.bak", "/root/.claude/.credentials.json.tmp", "/root/.cache/huggingface/token.lock",
	} {
		assert.True(t, DefaultExcludes().Match(p), p)
	}
	// Ordinary training files whose names start the same way.
	for _, p := range []string{
		"/root/.cache/huggingface/tokenizer.json", "/root/.cache/huggingface/tokenizers/x",
		"/root/.cache/huggingface/tokenized_data/y", "/root/.cache/huggingface/stored_tokenizers",
	} {
		assert.False(t, DefaultExcludes().Match(p), p)
	}
}

func TestDiffReportsTheTypeItSaw(t *testing.T) {
	root := t.TempDir()
	base := scan(t, root, nil)
	put(t, root, "d/f", "x")
	require.NoError(t, os.Symlink("f", filepath.Join(root, "d/l")))

	changes, err := Diff(root, base, nil)
	require.NoError(t, err)
	assert.Equal(t, []Change{
		{Path: "/d", Kind: Added, Type: fs.ModeDir},
		{Path: "/d/f", Kind: Added},
		{Path: "/d/l", Kind: Added, Type: fs.ModeSymlink},
	}, changes)
}
