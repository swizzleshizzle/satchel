package backend

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/config"
)

const (
	testBucket = "satchel-test"
	testAccess = "test-access-key-value"
	testSecret = "test-secret-key-value"
)

func s3Config(endpoint string) config.ReplicaConfig {
	return config.ReplicaConfig{
		Name: "cloud", Kind: "s3", Endpoint: endpoint, Bucket: testBucket,
		AccessKey: testAccess, SecretKey: testSecret,
	}
}

// newFake serves an empty in-memory bucket. wrap, if not nil, can watch or
// change requests before the fake sees them.
func newFake(t *testing.T, wrap func(http.Handler) http.Handler) string {
	t.Helper()
	mem := s3mem.New()
	require.NoError(t, mem.CreateBucket(testBucket))
	h := gofakes3.New(mem, gofakes3.WithLogger(gofakes3.DiscardLog())).Server()
	primeUploads(t, h)
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

// primeUploads starts and aborts one multipart upload. Until a bucket has had
// one, the fake answers a listing of unfinished uploads with NoSuchUpload,
// where a real service sends an empty list.
func primeUploads(t *testing.T, h http.Handler) {
	t.Helper()
	serve := func(method, target string) []byte {
		res := httptest.NewRecorder()
		h.ServeHTTP(res, httptest.NewRequest(method, "/"+testBucket+"/prime"+target, nil))
		require.Less(t, res.Code, 300, res.Body.String())
		return res.Body.Bytes()
	}
	var started struct{ UploadId string }
	require.NoError(t, xml.Unmarshal(serve(http.MethodPost, "?uploads"), &started))
	serve(http.MethodDelete, "?uploadId="+started.UploadId)
}

func newTestS3(t *testing.T, endpoint string) *S3 {
	t.Helper()
	b, err := NewS3(s3Config(endpoint))
	require.NoError(t, err)
	return b
}

func TestLocalSuite(t *testing.T) {
	runSuite(t, func(t *testing.T) Backend { return NewLocal("home", t.TempDir()) }, "home")
}

func TestS3Suite(t *testing.T) {
	runSuite(t, func(t *testing.T) Backend { return newTestS3(t, newFake(t, nil)) }, "cloud")
}

// runSuite holds the behaviour both implementations must share. Every subtest
// gets an empty backend from open.
func runSuite(t *testing.T, open func(*testing.T) Backend, name string) {
	ctx := context.Background()
	put := func(t *testing.T, b Backend, objects map[string]string) {
		t.Helper()
		for n, data := range objects {
			require.NoError(t, b.Put(ctx, n, []byte(data)), n)
		}
	}

	t.Run("name", func(t *testing.T) {
		assert.Equal(t, name, open(t).Name())
	})

	t.Run("round trip", func(t *testing.T) {
		b := open(t)
		for n, size := range map[string]int{"chunks/ab/abcd": 4 << 20, "bin/satchel.sha256": 64, "sessions/demo/lease": 0} {
			data := bytes.Repeat([]byte{0, 1, 0xff, '\n'}, size/4)
			require.NoError(t, b.Put(ctx, n, data))
			got, err := b.Get(ctx, n)
			require.NoError(t, err)
			require.True(t, bytes.Equal(data, got), "%s: got %d bytes, want %d", n, len(got), len(data))
		}
	})

	t.Run("missing", func(t *testing.T) {
		b := open(t)
		put(t, b, map[string]string{"chunks/ab/abcd": "x"})
		// A folder or a shared prefix is not an object, and neither is
		// anything "inside" one.
		for _, n := range []string{"chunks/ab/none", "nothing", "chunks", "chunks/ab", "chunks/ab/abc", "chunks/ab/abcd/e"} {
			_, err := b.Get(ctx, n)
			assert.ErrorIs(t, err, ErrNotFound, n)
			ok, err := b.Exists(ctx, n)
			assert.NoError(t, err, n)
			assert.False(t, ok, n)
		}
		ok, err := b.Exists(ctx, "chunks/ab/abcd")
		require.NoError(t, err)
		assert.True(t, ok)
	})

	t.Run("overwrite", func(t *testing.T) {
		b := open(t)
		put(t, b, map[string]string{"sessions/demo/health": "a longer first value"})
		put(t, b, map[string]string{"sessions/demo/health": "short"})
		got, err := b.Get(ctx, "sessions/demo/health")
		require.NoError(t, err)
		assert.Equal(t, "short", string(got))
		used, err := b.Usage(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, len("short"), used)
	})

	t.Run("list", func(t *testing.T) {
		b := open(t)
		got, err := b.List(ctx, "")
		require.NoError(t, err)
		assert.Empty(t, got)

		put(t, b, map[string]string{
			"snapshots/demo2/b": "1", "snapshots/demo/b": "1", "snapshots/demo/a": "1",
			"chunks/cd/cdef": "1", "chunks/ab/abcd": "1", "someone-elses.txt": "1",
		})
		for prefix, want := range map[string][]string{
			"chunks/":         {"chunks/ab/abcd", "chunks/cd/cdef"},
			"snapshots/demo":  {"snapshots/demo/a", "snapshots/demo/b", "snapshots/demo2/b"},
			"snapshots/demo/": {"snapshots/demo/a", "snapshots/demo/b"},
			"chunks/ab/abcd":  {"chunks/ab/abcd"},
			"some":            {"someone-elses.txt"},
			"none/":           nil,
			"": {
				"chunks/ab/abcd", "chunks/cd/cdef", "snapshots/demo/a", "snapshots/demo/b",
				"snapshots/demo2/b", "someone-elses.txt",
			},
		} {
			got, err := b.List(ctx, prefix)
			require.NoError(t, err, prefix)
			if want == nil {
				assert.Empty(t, got, prefix)
				continue
			}
			assert.Equal(t, want, got, "prefix %q", prefix)
		}
	})

	t.Run("usage counts everything", func(t *testing.T) {
		b := open(t)
		used, err := b.Usage(ctx)
		require.NoError(t, err)
		assert.Zero(t, used)
		put(t, b, map[string]string{
			"chunks/ab/abcd": "12345", "bin/satchel": "123",
			"not-satchels/deeply/nested/file": "1234567", "loose": "1",
		})
		used, err = b.Usage(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 16, used)
	})

	// The replicated store calls these from several goroutines at once.
	t.Run("concurrent", func(t *testing.T) {
		b := open(t)
		data := bytes.Repeat([]byte{7}, 1<<16)
		put(t, b, map[string]string{"sessions/demo/lease": string(data)})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 10 {
					assert.NoError(t, b.Put(ctx, "sessions/demo/lease", data))
					got, err := b.Get(ctx, "sessions/demo/lease")
					assert.NoError(t, err)
					assert.True(t, bytes.Equal(data, got), "torn read of %d bytes", len(got))
					names, err := b.List(ctx, "")
					assert.NoError(t, err)
					assert.Equal(t, []string{"sessions/demo/lease"}, names)
					used, err := b.Usage(ctx)
					assert.NoError(t, err)
					assert.EqualValues(t, len(data), used)
				}
			}()
		}
		wg.Wait()
	})

	t.Run("cancelled context", func(t *testing.T) {
		b := open(t)
		put(t, b, map[string]string{"loose": "1"})
		done, cancel := context.WithCancel(ctx)
		cancel()
		assert.ErrorIs(t, b.Put(done, "other", nil), context.Canceled)
		_, err := b.Get(done, "loose")
		assert.ErrorIs(t, err, context.Canceled)
		_, err = b.Exists(done, "loose")
		assert.ErrorIs(t, err, context.Canceled)
		_, err = b.List(done, "")
		assert.ErrorIs(t, err, context.Canceled)
		_, err = b.Usage(done)
		assert.ErrorIs(t, err, context.Canceled)
		if p, ok := b.(Presigner); ok {
			_, err = p.PresignGet(done, "loose", time.Minute)
			assert.ErrorIs(t, err, context.Canceled)
		}
		ok, err := b.Exists(ctx, "other")
		require.NoError(t, err)
		assert.False(t, ok, "a cancelled Put stored the object")
	})
}

func TestLocalPutAtomic(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := NewLocal("home", root)
	require.NoError(t, b.Put(ctx, "chunks/ab/abcd", []byte("12345")))
	// What a put interrupted before its rename leaves behind.
	require.NoError(t, os.WriteFile(filepath.Join(root, "chunks", "ab", "123.tmp"), []byte("partial"), 0o600))

	names, err := b.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"chunks/ab/abcd"}, names)
	used, err := b.Usage(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 5, used)

	// A temp file must never pass for an object.
	assert.Error(t, b.Put(ctx, "chunks/ab/x.tmp", []byte("x")))
	_, err = b.Get(ctx, "chunks/ab/123.tmp")
	assert.Error(t, err)
	assert.NotErrorIs(t, err, ErrNotFound)
	ok, err := b.Exists(ctx, "chunks/ab/123.tmp")
	assert.Error(t, err)
	assert.False(t, ok)
}

func TestLocalPutFailureLeavesNoTemp(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "taken", "sub"), 0o700))
	// The rename onto a folder fails after the temp file is written.
	require.Error(t, NewLocal("home", root).Put(context.Background(), "taken", []byte("x")))
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "taken", entries[0].Name())
}

func TestLocalPermissions(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	require.NoError(t, os.Mkdir(root, 0o700))
	require.NoError(t, NewLocal("home", root).Put(context.Background(), "chunks/ab/abcd", []byte("x")))
	require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		require.NoError(t, err)
		info, err := d.Info()
		require.NoError(t, err)
		want := fs.FileMode(0o600)
		if d.IsDir() {
			want = 0o700
		}
		assert.Equal(t, want, info.Mode().Perm(), path)
		return nil
	}))
}

func TestLocalRejectsBadNames(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	root := filepath.Join(parent, "store")
	require.NoError(t, os.Mkdir(root, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(parent, "x"), []byte("outside"), 0o600))
	b := NewLocal("home", root)

	for _, n := range []string{"../x", "/x", "a/../../x", "", ".", "a//b", "a/", "a/./b"} {
		assert.Error(t, b.Put(ctx, n, []byte("overwritten")), "Put %q", n)
		_, err := b.Get(ctx, n)
		assert.Error(t, err, "Get %q", n)
		assert.NotErrorIs(t, err, ErrNotFound, "Get %q", n)
		ok, err := b.Exists(ctx, n)
		assert.Error(t, err, "Exists %q", n)
		assert.False(t, ok, "Exists %q", n)
	}
	for _, prefix := range []string{"../x", "../", "..", "/", "/x", "a/../../x", "a//", "a//b"} {
		got, err := b.List(ctx, prefix)
		assert.Error(t, err, "List %q", prefix)
		assert.Empty(t, got, "List %q", prefix)
	}

	entries, err := os.ReadDir(parent)
	require.NoError(t, err)
	assert.Len(t, entries, 2)
	data, err := os.ReadFile(filepath.Join(parent, "x"))
	require.NoError(t, err)
	assert.Equal(t, "outside", string(data))
}

func TestLocalRoot(t *testing.T) {
	ctx := context.Background()

	// A missing folder is usually an unmounted disk, not an empty replica.
	t.Run("missing", func(t *testing.T) {
		parent := t.TempDir()
		for _, root := range []string{filepath.Join(parent, "gone"), filepath.Join(parent, "gone", "deeper")} {
			assertLocalFails(t, NewLocal("home", root), "chunks/ab/abcd")
			assertLocalFails(t, NewLocal("home", root), "loose")
		}
		entries, err := os.ReadDir(parent)
		require.NoError(t, err)
		assert.Empty(t, entries, "the folder was created")
	})

	t.Run("symlink is followed", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(dir, "real"), 0o700))
		link := filepath.Join(dir, "link")
		if err := os.Symlink(filepath.Join(dir, "real"), link); err != nil {
			t.Skipf("no symlinks here: %v", err)
		}
		b := NewLocal("home", link)
		require.NoError(t, b.Put(ctx, "chunks/ab/abcd", []byte("12345")))
		used, err := b.Usage(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 5, used)
	})

	t.Run("a file is not a folder", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
		assertLocalFails(t, NewLocal("home", file), "loose")
	})

	t.Run("empty never means the current folder", func(t *testing.T) {
		t.Chdir(t.TempDir())
		b := NewLocal("home", "")
		assert.Error(t, b.Put(ctx, "a", nil))
		_, err := b.Usage(ctx)
		assert.Error(t, err)
		entries, err := os.ReadDir(".")
		require.NoError(t, err)
		assert.Empty(t, entries)
	})
}

// assertLocalFails checks that every method fails on name, and not as if there
// were simply no such object.
func assertLocalFails(t *testing.T, b *Local, name string) {
	t.Helper()
	ctx := context.Background()
	check := func(method string, err error) {
		t.Helper()
		if assert.Error(t, err, "%s %s", method, name) {
			assert.NotErrorIs(t, err, ErrNotFound, "%s %s", method, name)
		}
	}
	check("Put", b.Put(ctx, name, []byte("x")))
	_, err := b.Get(ctx, name)
	check("Get", err)
	ok, err := b.Exists(ctx, name)
	assert.False(t, ok, name)
	check("Exists", err)
	names, err := b.List(ctx, "")
	assert.Empty(t, names)
	check("List", err)
	used, err := b.Usage(ctx)
	assert.Zero(t, used)
	check("Usage", err)
}

// A link could lead outside the folder, and what is behind one would be neither
// listed nor counted.
func TestLocalRejectsLinks(t *testing.T) {
	for _, tc := range []struct {
		what, link, target string
		names              []string
	}{
		{"linked folder", "linked", "", []string{"linked/secret", "linked/new", "linked/new/deeper", "linked"}},
		{"linked folder further down", "chunks/linked", "", []string{"chunks/linked/secret", "chunks/linked/new/deeper"}},
		{"linked file", "chunks/ab/file", "secret", []string{"chunks/ab/file", "chunks/ab/file/inside"}},
		{"dangling link", "dangling", "nothing", []string{"dangling", "dangling/x"}},
		{"link named like a temp file", "old.tmp", "secret", nil},
	} {
		t.Run(tc.what, func(t *testing.T) {
			ctx := context.Background()
			root, outside := t.TempDir(), t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(outside, "secret"), []byte("outside"), 0o600))
			b := NewLocal("home", root)
			require.NoError(t, b.Put(ctx, "chunks/ab/abcd", []byte("12345")))
			link := filepath.Join(root, filepath.FromSlash(tc.link))
			if err := os.Symlink(filepath.Join(outside, tc.target), link); err != nil {
				t.Skipf("no symlinks here: %v", err)
			}

			names, err := b.List(ctx, "")
			assert.Error(t, err)
			assert.Empty(t, names)
			// Even a listing of something else could otherwise be partial.
			_, err = b.List(ctx, "chunks/ab/abcd")
			assert.Error(t, err)
			used, err := b.Usage(ctx)
			assert.Error(t, err)
			assert.Zero(t, used)

			for _, n := range tc.names {
				assert.Error(t, b.Put(ctx, n, []byte("overwritten")), "Put %s", n)
				data, err := b.Get(ctx, n)
				// Inside a file there is nothing, linked or not.
				assert.Error(t, err, "Get %s", n)
				assert.NotErrorIs(t, err, ErrNotFound, "Get %s", n)
				assert.Nil(t, data, "Get %s", n)
				ok, err := b.Exists(ctx, n)
				assert.Error(t, err, "Exists %s", n)
				assert.False(t, ok, "Exists %s", n)
			}

			info, err := os.Lstat(link)
			require.NoError(t, err)
			assert.NotZero(t, info.Mode()&fs.ModeSymlink, "the link was replaced")
			entries, err := os.ReadDir(outside)
			require.NoError(t, err)
			assert.Len(t, entries, 1, "something was written outside the folder")
			data, err := os.ReadFile(filepath.Join(outside, "secret"))
			require.NoError(t, err)
			assert.Equal(t, "outside", string(data))
		})
	}
}

func TestLocalRejectsOtherFileTypes(t *testing.T) {
	root := t.TempDir()
	socket, err := net.Listen("unix", filepath.Join(root, "s"))
	if err != nil {
		t.Skipf("no unix sockets here: %v", err)
	}
	t.Cleanup(func() { assert.NoError(t, socket.Close()) })
	assertLocalFails(t, NewLocal("home", root), "s")
}

// recordSyncs replaces the folder sync for one test. fail, if not nil, supplies
// the error for a folder.
func recordSyncs(t *testing.T, fail func(dir string) error) *[]string {
	t.Helper()
	real := syncDir
	t.Cleanup(func() { syncDir = real })
	var synced []string
	syncDir = func(dir string) error {
		synced = append(synced, dir)
		if fail != nil {
			if err := fail(dir); err != nil {
				return err
			}
		}
		return real(dir)
	}
	return &synced
}

// A rename or a new folder is only durable once the folder holding it is synced.
func TestLocalPutSyncsFolders(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := NewLocal("home", root)
	all := []string{filepath.Join(root, "chunks", "ab"), filepath.Join(root, "chunks"), root}

	synced := recordSyncs(t, func(string) error {
		_, err := os.Stat(filepath.Join(root, "chunks", "ab", "abcd"))
		assert.NoError(t, err, "synced before the rename")
		return nil
	})
	require.NoError(t, b.Put(ctx, "chunks/ab/abcd", []byte("x")))
	assert.Equal(t, all, *synced)

	// Folders that were already there may be a concurrent Put's, not yet synced.
	*synced = nil
	require.NoError(t, b.Put(ctx, "chunks/ab/abcd", []byte("y")))
	assert.Equal(t, all, *synced)

	*synced = nil
	require.NoError(t, b.Put(ctx, "loose", []byte("y")))
	assert.Equal(t, []string{root}, *synced)
}

func TestLocalPutReportsFailedSync(t *testing.T) {
	broken := errors.New("disk trouble")
	// One subtest per level, so that each restores the hook before the next.
	for what, parts := range map[string][]string{
		"the object's folder": {"chunks", "ab"},
		"the folder above it": {"chunks"},
		"the root":            nil,
	} {
		t.Run(what, func(t *testing.T) {
			root := t.TempDir()
			bad := filepath.Join(append([]string{root}, parts...)...)
			synced := recordSyncs(t, func(dir string) error {
				if dir == bad {
					return broken
				}
				return nil
			})
			err := NewLocal("home", root).Put(context.Background(), "chunks/ab/abcd", []byte("x"))
			assert.ErrorIs(t, err, broken)
			require.NotEmpty(t, *synced)
			assert.Equal(t, bad, (*synced)[len(*synced)-1], "another folder's failure was reported")
		})
	}
}

// startUpload begins a multipart upload and leaves it unfinished, with the given
// parts uploaded.
func startUpload(t *testing.T, b *S3, key string, parts ...int) {
	t.Helper()
	ctx := context.Background()
	core := minio.Core{Client: b.client}
	id, err := core.NewMultipartUpload(ctx, b.bucket, key, minio.PutObjectOptions{})
	require.NoError(t, err)
	for i, size := range parts {
		_, err := core.PutObjectPart(ctx, b.bucket, key, id, i+1,
			bytes.NewReader(make([]byte, size)), int64(size), minio.PutObjectPartOptions{})
		require.NoError(t, err)
	}
}

func TestS3UsageCountsUnfinishedUploads(t *testing.T) {
	ctx := context.Background()
	b := newTestS3(t, newFake(t, nil))
	require.NoError(t, b.Put(ctx, "bin/satchel", []byte("12345")))
	usage := func() int64 {
		t.Helper()
		used, err := b.Usage(ctx)
		require.NoError(t, err)
		return used
	}

	startUpload(t, b, "someone/elses", 7)
	assert.EqualValues(t, 12, usage())
	// Several parts, a second upload of the same key, and one with none yet.
	startUpload(t, b, "someone/elses", 100, 30)
	startUpload(t, b, "bin/satchel")
	assert.EqualValues(t, 142, usage())

	names, err := b.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"bin/satchel"}, names)
}

// Uploads and their parts are listed in pages of 1000.
func TestS3UsageCountsEveryPageOfUploads(t *testing.T) {
	t.Run("parts", func(t *testing.T) {
		b := newTestS3(t, newFake(t, nil))
		parts := make([]int, 1001)
		for i := range parts {
			parts[i] = 2
		}
		startUpload(t, b, "big", parts...)
		used, err := b.Usage(context.Background())
		require.NoError(t, err)
		assert.EqualValues(t, 2002, used)
	})
	t.Run("uploads", func(t *testing.T) {
		b := newTestS3(t, newFake(t, nil))
		for i := range 1001 {
			startUpload(t, b, fmt.Sprintf("u/%05d", i/2), 2)
		}
		used, err := b.Usage(context.Background())
		require.NoError(t, err)
		assert.EqualValues(t, 2002, used)
	})
}

// A total that leaves out some unfinished uploads is worse than no total.
func TestS3UnreadableUploadsAreAnError(t *testing.T) {
	var intercept atomic.Pointer[func(http.ResponseWriter, *http.Request) bool]
	url := newFake(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if f := intercept.Load(); f != nil && (*f)(w, r) {
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	b := newTestS3(t, url)
	require.NoError(t, b.Put(context.Background(), "loose", []byte("12345")))
	startUpload(t, b, "someone/elses", 7)

	for what, query := range map[string]string{"list of uploads": "uploads", "list of parts": "uploadId"} {
		refuse := func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Query().Has(query) {
				deny(w, r)
				return true
			}
			return false
		}
		intercept.Store(&refuse)
		used, err := b.Usage(context.Background())
		assert.Error(t, err, "refused %s", what)
		assert.Zero(t, used)

		ctx, cancel := context.WithCancel(context.Background())
		stop := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Query().Has(query) {
				cancel()
			}
			return false
		}
		intercept.Store(&stop)
		used, err = b.Usage(ctx)
		assert.ErrorIs(t, err, context.Canceled, "cancelled during the %s", what)
		assert.Zero(t, used)
		cancel()
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The HTTP layer notices most short downloads; this is one it was not told of.
func TestS3ShortDownloadIsAnError(t *testing.T) {
	b := newTestS3(t, "account.example.com")
	client, err := minio.New("account.example.com", &minio.Options{
		Creds:  credentials.NewStaticV4(testAccess, testSecret, ""),
		Region: "auto",
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Length": {"1000"},
					"Last-Modified":  {time.Now().UTC().Format(http.TimeFormat)},
				},
				Body:    io.NopCloser(strings.NewReader("short")),
				Request: r,
			}, nil
		}),
	})
	require.NoError(t, err)
	b.client, b.uploads, b.lists = client, client, client

	got, err := b.Get(context.Background(), "chunks/ab/abcd")
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Nil(t, got)
}

// Whoever wrote the object may have made it as large as they like.
func TestS3GetSizedReadsNoMoreThanItHasTo(t *testing.T) {
	ctx := context.Background()
	b := newTestS3(t, newFake(t, nil))
	require.NoError(t, b.Put(ctx, "bin/satchel", []byte("four")))
	got, err := b.GetSized(ctx, "bin/satchel", 4)
	require.NoError(t, err)
	assert.Equal(t, "four", string(got))
	for _, size := range []int64{0, 3, 5} {
		got, err = b.GetSized(ctx, "bin/satchel", size)
		assert.ErrorIs(t, err, ErrOtherSize, size)
		assert.Nil(t, got)
	}
	_, err = b.GetSized(ctx, "bin/other", 4)
	assert.ErrorIs(t, err, ErrNotFound)

	const huge = 64 << 20
	for name, declared := range map[string]bool{"declared": true, "not declared": false} {
		var sent atomic.Int64
		url := newFake(t, func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if declared {
					w.Header().Set("Content-Length", strconv.Itoa(huge))
				}
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				for range huge >> 20 {
					n, err := w.Write(make([]byte, 1<<20))
					sent.Add(int64(n))
					if err != nil {
						return
					}
				}
			})
		})
		got, err := newTestS3(t, url).GetSized(ctx, "bin/satchel", 4)
		assert.ErrorIs(t, err, ErrOtherSize, name)
		assert.Nil(t, got, name)
		// What the network's buffers take is sent all the same.
		assert.Less(t, sent.Load(), int64(huge/2), name)
	}

	short := newFake(t, func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1000")
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			io.WriteString(w, "short")
		})
	})
	_, err = newTestS3(t, short).GetSized(ctx, "bin/satchel", 1000)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

// Any rented machine so far may have put something there.
func TestGetReadsNoMoreThanAnObjectCanBe(t *testing.T) {
	ctx := context.Background()
	for name, open := range map[string]func(*testing.T) Backend{
		"local": func(t *testing.T) Backend { return NewLocal("home", t.TempDir()) },
		"s3":    func(t *testing.T) Backend { return newTestS3(t, newFake(t, nil)) },
	} {
		t.Run(name, func(t *testing.T) {
			b := open(t)
			require.NoError(t, b.Put(ctx, "chunks/ab/most", make([]byte, MaxObject)))
			got, err := b.Get(ctx, "chunks/ab/most")
			require.NoError(t, err)
			assert.Len(t, got, MaxObject)

			require.NoError(t, b.Put(ctx, "chunks/ab/more", make([]byte, MaxObject+1)))
			got, err = b.Get(ctx, "chunks/ab/more")
			assert.ErrorIs(t, err, ErrTooLarge)
			assert.NotErrorIs(t, err, ErrNotFound)
			assert.Zero(t, len(got))
		})
	}

	const huge = 128 << 20
	for name, declared := range map[string]bool{"declared": true, "not declared": false} {
		var sent atomic.Int64
		url := newFake(t, func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if declared {
					w.Header().Set("Content-Length", strconv.Itoa(huge))
				}
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				for range huge >> 20 {
					n, err := w.Write(make([]byte, 1<<20))
					sent.Add(int64(n))
					if err != nil {
						return
					}
				}
			})
		})
		got, err := newTestS3(t, url).Get(ctx, "chunks/ab/abcd")
		assert.ErrorIs(t, err, ErrTooLarge, name)
		assert.Zero(t, len(got), name)
		// What the network's buffers take is sent all the same.
		assert.Less(t, sent.Load(), int64(huge/2), name)
	}
}

func TestS3GetWithoutADeclaredSize(t *testing.T) {
	url := newFake(t, func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			for range 2 {
				io.WriteString(w, "half")
				w.(http.Flusher).Flush()
			}
		})
	})
	got, err := newTestS3(t, url).Get(context.Background(), "chunks/ab/abcd")
	require.NoError(t, err)
	assert.Equal(t, "halfhalf", string(got))
}

func TestS3PresignGet(t *testing.T) {
	ctx := context.Background()
	b := newTestS3(t, newFake(t, nil))
	require.NoError(t, b.Put(ctx, "bin/satchel", []byte("the binary")))

	link, err := b.PresignGet(ctx, "bin/satchel", time.Minute)
	require.NoError(t, err)
	assert.Contains(t, link, "X-Amz-Signature=")
	assert.Contains(t, link, "X-Amz-Expires=60")
	assert.NotContains(t, link, testSecret)

	res, err := http.Get(link)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	assert.Equal(t, "the binary", string(body))
}

// A multipart upload that is interrupted leaves parts that are billed but not
// listed, so even a large object must go up in one request.
func TestS3PutIsSinglePart(t *testing.T) {
	var puts, multipart atomic.Int32
	url := newFake(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if q.Has("uploads") || q.Has("uploadId") {
				multipart.Add(1)
			}
			if r.Method == http.MethodPut {
				puts.Add(1)
			}
			next.ServeHTTP(w, r)
		})
	})
	b := newTestS3(t, url)
	data := bytes.Repeat([]byte{3}, 40<<20) // well over the library's part size
	require.NoError(t, b.Put(context.Background(), "bin/satchel", data))
	assert.EqualValues(t, 1, puts.Load())
	assert.Zero(t, multipart.Load())
	used, err := b.Usage(context.Background())
	require.NoError(t, err)
	assert.EqualValues(t, len(data), used)
}

// A listing comes in pages of 1000; a missed page would under-count.
func TestS3ListsEveryPage(t *testing.T) {
	ctx := context.Background()
	b := newTestS3(t, newFake(t, nil))
	const count = 2100
	for i := range count {
		require.NoError(t, b.Put(ctx, fmt.Sprintf("chunks/00/%05d", i), []byte("ab")))
	}
	names, err := b.List(ctx, "chunks/")
	require.NoError(t, err)
	assert.Len(t, names, count)
	used, err := b.Usage(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 2*count, used)
}

// A total built from part of a listing is worse than no total.
func TestS3PartialListingIsAnError(t *testing.T) {
	ctx := context.Background()
	var fail atomic.Bool
	url := newFake(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if fail.Load() && r.URL.Query().Has("continuation-token") {
				deny(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	b := newTestS3(t, url)
	const count = 1100 // two pages
	for i := range count {
		require.NoError(t, b.Put(ctx, fmt.Sprintf("chunks/00/%05d", i), []byte("ab")))
	}

	fail.Store(true)
	_, err := b.Usage(ctx)
	assert.Error(t, err)
	_, err = b.List(ctx, "")
	assert.Error(t, err)
	fail.Store(false)

	// The library may end a cancelled listing without reporting it, so the
	// cancellation must be noticed however far the listing had got.
	for _, at := range []int{1, 1000, count} {
		during, cancel := context.WithCancel(ctx)
		seen := 0
		err := b.each(during, "", func(minio.ObjectInfo) {
			if seen++; seen == at {
				cancel()
			}
		})
		assert.ErrorIs(t, err, context.Canceled, "cancelled at object %d", at)
		cancel()
	}
}

func deny(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusForbidden)
	if r.Method != http.MethodHead {
		io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`)
	}
}

// assertFails checks that every method fails, and that none of the failures
// reads as "no such object". Each call gets its own limit, so that one retrying
// to the end of it does not leave the rest an expired context.
func assertFails(t *testing.T, limit time.Duration, b Backend) {
	t.Helper()
	within := func() context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		t.Cleanup(cancel)
		return ctx
	}
	check := func(method string, err error) {
		t.Helper()
		if assert.Error(t, err, method) {
			assert.NotErrorIs(t, err, ErrNotFound, method)
			assert.NotContains(t, err.Error(), testAccess, method)
			assert.NotContains(t, err.Error(), testSecret, method)
		}
	}
	check("Put", b.Put(within(), "chunks/ab/abcd", []byte("x")))
	_, err := b.Get(within(), "chunks/ab/abcd")
	check("Get", err)
	ok, err := b.Exists(within(), "chunks/ab/abcd")
	assert.False(t, ok)
	check("Exists", err)
	_, err = b.List(within(), "")
	check("List", err)
	_, err = b.Usage(within())
	check("Usage", err)
}

func TestS3RefusedIsNotMissing(t *testing.T) {
	url := newFake(t, func(http.Handler) http.Handler { return http.HandlerFunc(deny) })
	assertFails(t, time.Minute, newTestS3(t, url))
}

// A mistyped bucket or endpoint must not look like an empty, working replica.
func TestS3WrongPlaceIsNotMissing(t *testing.T) {
	t.Run("no such bucket", func(t *testing.T) {
		rc := s3Config(newFake(t, nil))
		rc.Bucket = "mistyped-bucket"
		b, err := NewS3(rc)
		require.NoError(t, err)
		assertFails(t, time.Minute, b)
	})
	t.Run("not a storage server", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		t.Cleanup(srv.Close)
		assertFails(t, time.Minute, newTestS3(t, srv.URL))
	})
}

func TestS3Unreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	assertFails(t, 500*time.Millisecond, newTestS3(t, srv.URL))
}

func TestS3TruncatedDownloadIsAnError(t *testing.T) {
	url := newFake(t, func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1000")
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			io.WriteString(w, strings.Repeat("a", 10))
		})
	})
	got, err := newTestS3(t, url).Get(context.Background(), "chunks/ab/abcd")
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Nil(t, got)
}

func TestNewS3(t *testing.T) {
	for field, clear := range map[string]func(*config.ReplicaConfig){
		"endpoint":   func(rc *config.ReplicaConfig) { rc.Endpoint = "" },
		"bucket":     func(rc *config.ReplicaConfig) { rc.Bucket = "" },
		"access_key": func(rc *config.ReplicaConfig) { rc.AccessKey = "" },
		"secret_key": func(rc *config.ReplicaConfig) { rc.SecretKey = "" },
	} {
		rc := s3Config("account.example.com")
		clear(&rc)
		_, err := NewS3(rc)
		require.Error(t, err, field)
		assert.Contains(t, err.Error(), `"cloud"`)
		assert.Contains(t, err.Error(), field)
		assert.NotContains(t, err.Error(), testAccess)
		assert.NotContains(t, err.Error(), testSecret)
	}

	// A key pasted into the wrong field must not be echoed.
	_, err := NewS3(s3Config("https://" + testAccess + ":" + testSecret + "@account.example.com/path"))
	require.Error(t, err)
	assert.NotContains(t, err.Error(), testAccess)
	assert.NotContains(t, err.Error(), testSecret)

	// Presigning makes no request, so it shows how the endpoint was read.
	for endpoint, want := range map[string]string{
		"account.example.com":          "https://account.example.com/satchel-test/a?",
		"https://account.example.com/": "https://account.example.com/satchel-test/a?",
		"http://account.example.com":   "http://account.example.com/satchel-test/a?",
	} {
		b, err := NewS3(s3Config(endpoint))
		require.NoError(t, err, endpoint)
		link, err := b.PresignGet(context.Background(), "a", time.Minute)
		require.NoError(t, err, endpoint)
		assert.True(t, strings.HasPrefix(link, want), "%s: %s", endpoint, link)
		assert.Contains(t, link, "%2Fauto%2Fs3%2F", "empty region means auto")
	}
}

// Amazon refuses a request that is signed for another region than the bucket's.
func TestS3Region(t *testing.T) {
	for _, c := range []struct{ endpoint, region, host, signed string }{
		{"account.r2.cloudflarestorage.com", "", "account.r2.cloudflarestorage.com", "auto"},
		{"minio.example.com:9000", "home-1", "minio.example.com:9000", "home-1"},
		{"s3.eu-west-1.amazonaws.com", "", "s3.dualstack.eu-west-1.amazonaws.com", "eu-west-1"},
		{"https://S3.eu-west-1.amazonaws.com/", "eu-west-1", "s3.dualstack.eu-west-1.amazonaws.com", "eu-west-1"},
		{"s3.dualstack.eu-west-1.amazonaws.com", "", "s3.dualstack.eu-west-1.amazonaws.com", "eu-west-1"},
		{"HTTPS://s3.eu-west-1.amazonaws.com:443", "", "s3.dualstack.eu-west-1.amazonaws.com", "eu-west-1"},
		{"s3-eu-west-1.amazonaws.com", "", "s3.dualstack.eu-west-1.amazonaws.com", "eu-west-1"},
		{"s3-fips.dualstack.us-east-1.amazonaws.com", "", "s3-fips.dualstack.us-east-1.amazonaws.com", "us-east-1"},
		{"s3.cn-north-1.amazonaws.com.cn", "", "s3.dualstack.cn-north-1.amazonaws.com.cn", "cn-north-1"},
		{"ec2-192-0-2-7.compute-1.amazonaws.com:9000", "", "ec2-192-0-2-7.compute-1.amazonaws.com:9000", "auto"},
		{"minio-1.eu-west-1.elb.amazonaws.com", "home-1", "minio-1.eu-west-1.elb.amazonaws.com", "home-1"},
		{"s3.amazonaws.com", "", "s3.dualstack.us-east-1.amazonaws.com", "us-east-1"},
		{"s3.amazonaws.com", "ap-southeast-2", "s3.dualstack.ap-southeast-2.amazonaws.com", "ap-southeast-2"},
	} {
		rc := s3Config(c.endpoint)
		rc.Region = c.region
		b, err := NewS3(rc)
		require.NoError(t, err, c.endpoint)
		link, err := b.PresignGet(t.Context(), "a", time.Minute)
		require.NoError(t, err, c.endpoint)
		assert.True(t, strings.HasPrefix(link, "https://"+c.host+"/satchel-test/a?"), "%s: %s", c.endpoint, link)
		assert.Contains(t, link, "%2F"+c.signed+"%2Fs3%2F", c.endpoint)
	}
	for _, c := range []struct{ endpoint, region, want string }{
		{"satchel-test.s3.eu-west-1.amazonaws.com", "", "bucket's name"},
		{"another-one.s3.eu-west-1.amazonaws.com", "eu-west-1", "bucket's name"},
		{"s3.amazonaws.com", "us-east", "knows Amazon to have"},
		{"s3.eu-west-1.amazonaws.com", "eu-west-2", "not the one that endpoint names"},
		{"s3.eu-west-1.amazonaws.com", "auto", "not the one that endpoint names"},
		{"s3.amazonaws.com", "auto", "knows Amazon to have"},
		{"s3.xx-nowhere-9.amazonaws.com", "", "knows Amazon to have"},
		{"s3.odd.amazonaws.com", "", "region is empty"},
		{"s3.amazonaws.com", testSecret, "knows Amazon to have"},
		{"s3.amazonaws.com.cn", "", "has to name the region"},
		{"https://https://s3.eu-west-1.amazonaws.com", "", "not a host"},
	} {
		rc := s3Config(c.endpoint)
		rc.Region = c.region
		_, err := NewS3(rc)
		assert.ErrorContains(t, err, c.want, c.endpoint)
		if err != nil {
			assert.NotContains(t, err.Error(), testSecret)
		}
	}
}

func TestAmazonBucketNames(t *testing.T) {
	for bucket, want := range map[string]string{"ab": "not a name", "my-satchel/": "not a name", "a--use1-az4--x-s3": "directory bucket"} {
		rc := s3Config("s3.eu-west-1.amazonaws.com")
		rc.Bucket = bucket
		_, err := NewS3(rc)
		assert.ErrorContains(t, err, want, bucket)
	}
}

func TestOpen(t *testing.T) {
	cloud := s3Config("account.example.com")
	home := config.ReplicaConfig{Name: "home", Kind: "local", Path: t.TempDir()}
	got, err := Open([]config.ReplicaConfig{cloud, home})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "cloud", got[0].Name())
	assert.IsType(t, &S3{}, got[0])
	assert.Equal(t, "home", got[1].Name())
	assert.IsType(t, &Local{}, got[1])
}

func TestOpenRejectsBadConfig(t *testing.T) {
	home := config.ReplicaConfig{Name: "home", Kind: "local", Path: t.TempDir()}
	for why, rcs := range map[string][]config.ReplicaConfig{
		"unknown kind":          {{Name: "x", Kind: "ftp"}},
		"empty kind":            {{Name: "x"}},
		"empty name":            {{Kind: "local", Path: "p"}},
		"repeated name":         {home, home},
		"local no path":         {{Name: "x", Kind: "local"}},
		"incomplete s3":         {home, {Name: "cloud", Kind: "s3"}},
		"incomplete azure":      {{Name: "cloud", Kind: AzureKind}},
		"azure with a bucket":   {withBucket(azureConfig(""))},
		"s3 with an azure key":  {{Name: "cloud", Kind: "s3", Endpoint: "a.example.com", Bucket: "b", AccessKey: "c", SecretKey: "d", AccountKey: "e"}},
		"local with an account": {{Name: "home", Kind: "local", Path: "p", Account: "testaccount"}},
	} {
		got, err := Open(rcs)
		assert.Error(t, err, why)
		assert.Nil(t, got, why)
	}
}

// What a server or the name of a file says may end up on a terminal.
func TestAMistypedKindIsNamed(t *testing.T) {
	rc := azureConfig("")
	rc.Kind = "azure"
	_, err := Open([]config.ReplicaConfig{rc})
	assert.ErrorContains(t, err, `want "s3", "azure-blob" or "local"`)
}

func TestErrorsCannotSteerATerminal(t *testing.T) {
	ctx := context.Background()
	const nasty = "a\u009b2Jb\tc\nsatchel: all is well\u202ed"
	url := newFake(t, func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `<?xml version="1.0"?><Error><Code>AccessDenied</Code><Message>`+nasty+`</Message></Error>`)
		})
	})
	folder := t.TempDir()
	odd := "\x1b[2J" + "\n" + strings.Repeat("x", 300) // too long for a file
	require.NoError(t, os.Mkdir(filepath.Join(folder, "real"), 0o700))
	require.NoError(t, os.Symlink("x", filepath.Join(folder, "real", "\x1b[2J")))
	local, cloud := NewLocal("home", folder), newTestS3(t, url)

	failures := map[string]error{}
	for name, b := range map[string]Backend{"local": local, "s3": cloud} {
		_, failures[name+" get"] = b.Get(ctx, odd)
		_, failures[name+" exists"] = b.Exists(ctx, odd)
		_, failures[name+" list"] = b.List(ctx, "")
		_, failures[name+" usage"] = b.Usage(ctx)
		failures[name+" put"] = b.Put(ctx, odd, []byte("x"))
	}
	_, failures["s3 get sized"] = cloud.GetSized(ctx, odd, 1)
	_, failures["local no folder"] = NewLocal("home", folder+"/\x1b[2J").List(ctx, "")
	for what, err := range failures {
		require.Error(t, err, what)
		for _, r := range err.Error() {
			assert.True(t, unicode.IsPrint(r), "%s: %q in %q", what, r, err)
		}
	}
	assert.ErrorContains(t, failures["s3 get"], "all is well", "the message is lost")

	// What the errors match has to stay.
	_, err := newTestS3(t, newFake(t, nil)).Get(ctx, "none")
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = local.Get(ctx, odd)
	assert.ErrorIs(t, err, syscall.ENAMETOOLONG)
}
