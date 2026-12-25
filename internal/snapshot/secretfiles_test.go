package snapshot

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"satchel/internal/crypt"
	"satchel/internal/envdiff"
)

// ownSecret is a file that only the user's configuration says is a secret.
const ownSecret = "/work/app/token"

func TestSecretFilesNeverCaptured(t *testing.T) {
	const oddName = `/work/app/[a]*?\x`
	for name, setUp := range map[string]func(t *testing.T, root string){
		"the file": func(t *testing.T, root string) { put(t, root, ownSecret, secret) },
		"a link to it elsewhere": func(t *testing.T, root string) {
			link(t, root, ownSecret, "../kept/t")
			put(t, root, "work/kept/t", secret)
		},
		"a folder on the way is a link": func(t *testing.T, root string) {
			remove(t, root, "work/app")
			link(t, root, "work/app", "/work/moved")
			put(t, root, "work/moved/token", secret)
		},
		"a hard link": func(t *testing.T, root string) {
			put(t, root, ownSecret, secret)
			require.NoError(t, os.Link(filepath.Join(root, ownSecret), filepath.Join(root, "work/copy")))
		},
		"copies left beside it": func(t *testing.T, root string) {
			for _, end := range []string{"", "~", ".tmp", ".tmp-123", ".tmp.4", ".bak", ".old", ".orig",
				".swp", ".swo", ".new", ".prev", ".1", ".2026-01-02", ".~1~"} {
				put(t, root, ownSecret+end, secret)
			}
			for _, end := range []string{"swp", "swx"} {
				put(t, root, "work/app/.token."+end, secret)
			}
		},
		"a name that reads as a pattern": func(t *testing.T, root string) { put(t, root, oddName, secret) },
	} {
		t.Run(name, func(t *testing.T) {
			st, _ := newStore(t)
			root := newRoot(t)
			mkdir(t, root, "work/app", 0o755)
			base := scan(t, root)
			setUp(t, root)
			// Its neighbours are work.
			mine := map[string]string{"/work/token.py": "mine", "/work/tokens": "mine", "/work/app2/token": "mine"}
			for p, content := range mine {
				put(t, root, p, content)
			}
			for _, ex := range []envdiff.Excludes{nil, envdiff.DefaultExcludes()} {
				idx, err := Capture(ctx, st, domain, root, base, ex, []string{ownSecret, oddName})
				require.NoError(t, err)
				assert.Equal(t, mine, contents(t, st, idx))
				assert.NotContains(t, paths(idx), ownSecret, "not even as a link")

				n, err := Estimate(ctx, st, domain, root, base, ex, []string{ownSecret, oddName})
				require.NoError(t, err)
				assert.EqualValues(t, len("mine")+crypt.Overhead, n)
			}
		})
	}
}

// Only files are copies of a file. A folder that is called so is work, and so is
// what is in it, however it is reached.
func TestFoldersNamedLikeCopiesAreCaptured(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	mine := map[string]string{}
	for _, end := range []string{"~", ".tmp", ".bak", ".old", ".orig", ".new", ".prev", ".1", ".swp"} {
		p := ownSecret + end + "/deep/notes"
		put(t, root, p, "mine")
		mine[p] = "mine"
	}
	put(t, root, "work/data/set", "mine")
	mine["/work/data/set"] = "mine"
	link(t, root, ownSecret+".2", "/work/data")
	idx, err := Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
	require.NoError(t, err)
	assert.Equal(t, mine, contents(t, st, idx))

	fresh := newRoot(t)
	require.NoError(t, Apply(ctx, st, domain, fresh, idx, nil, []string{ownSecret}))
	for p := range mine {
		assert.FileExists(t, filepath.Join(fresh, p))
	}

	// Removing them is work as well.
	base = scan(t, root)
	remove(t, root, ownSecret+".old")
	idx, err = Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
	require.NoError(t, err)
	assert.Equal(t, []string{ownSecret + ".old", ownSecret + ".old/deep", ownSecret + ".old/deep/notes"}, paths(idx))
	require.NoError(t, Apply(ctx, st, domain, fresh, idx, nil, []string{ownSecret}))
	assert.NoDirExists(t, filepath.Join(fresh, ownSecret+".old"))
}

func TestSecretFileNeighboursAreCaptured(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	base := scan(t, root)
	mine := map[string]string{}
	for _, p := range []string{"/work/app/token.py", "/work/app/tokens", "/work/app/tokenizer.json", "/work/app/token.tmpl", "/work/app/token.example"} {
		put(t, root, p, "mine")
		mine[p] = "mine"
	}
	put(t, root, ownSecret, secret)
	idx, err := Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
	require.NoError(t, err)
	assert.Equal(t, mine, contents(t, st, idx))
}

// The image may come with the file: neither changing nor removing it shows.
func TestSecretFileOfTheImageIsNotCompared(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, root string){
		"changed": func(t *testing.T, root string) { put(t, root, ownSecret, secret) },
		"removed": func(t *testing.T, root string) { remove(t, root, ownSecret) },
	} {
		st, _ := newStore(t)
		root := newRoot(t)
		put(t, root, ownSecret, "placeholder")
		base := scan(t, root)
		require.Contains(t, base, ownSecret)
		change(t, root)
		idx, err := Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
		require.NoError(t, err)
		assert.Empty(t, idx.Entries, name)
	}
}

// It would leave out a whole folder of work without a word.
func TestSecretFileThatIsAFolder(t *testing.T) {
	st, _ := newStore(t)
	for name, setUp := range map[string]func(t *testing.T, root string){
		"a folder": func(t *testing.T, root string) { put(t, root, ownSecret+"/model", "weights") },
		"a link to one": func(t *testing.T, root string) {
			put(t, root, "work/models/model", "weights")
			link(t, root, ownSecret, "/work/models")
		},
	} {
		root := newRoot(t)
		base := scan(t, root)
		setUp(t, root)
		_, err := Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
		assert.ErrorContains(t, err, ownSecret+" is a folder", name)
	}
}

func TestApplyLeavesSecretFilesAlone(t *testing.T) {
	st, _ := newStore(t)
	for name, e := range map[string]Entry{
		"deleted": deleted(ownSecret),
		"a file":  stored(t, st, ownSecret, "from an older snapshot"),
		"a link":  symlink(ownSecret, "/dev/shm/satchel/x"),
	} {
		root := newRoot(t)
		put(t, root, ownSecret, secret)
		// The folder it is in is listed as deleted too, and has to stay for it.
		entries := []Entry{e, stored(t, st, "/work/b", "b")}
		if e.Deleted {
			entries = slices.Insert(entries, 0, deleted(filepath.Dir(ownSecret)))
		}
		require.NoError(t, Apply(ctx, st, domain, root, Index{Entries: entries}, nil, []string{ownSecret}), name)
		assert.FileExists(t, filepath.Join(root, "work/b"), name)
		data, err := os.ReadFile(filepath.Join(root, ownSecret))
		require.NoError(t, err, name)
		assert.Equal(t, secret, string(data), name)
	}
}

// A restored file counts as changed whatever it is. If it then becomes a copy of
// a secret, the scan leaves it out, but it is still there.
func TestFileThatBecameASecretIsNotDeleted(t *testing.T) {
	st, _ := newStore(t)
	root := newRoot(t)
	put(t, root, ownSecret+".old", secret)
	base := scan(t, root)
	base[ownSecret+".old"] = envdiff.Differs
	idx, err := Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
	require.NoError(t, err)
	assert.Empty(t, idx.Entries)

	remove(t, root, ownSecret+".old")
	_, err = Capture(ctx, st, domain, root, base, nil, []string{ownSecret})
	require.NoError(t, err)
}
