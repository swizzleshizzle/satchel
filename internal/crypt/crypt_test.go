package crypt

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testRoot is an obviously fake key: the bytes 0..31.
func testRoot() (k Key) {
	for i := range k {
		k[i] = byte(i)
	}
	return k
}

func testDomain() Domain { return SessionDomain(testRoot(), "example") }

var testPlace = ObjectPlace("sessions/example/lease")

func TestSealOpenRoundTrip(t *testing.T) {
	d := testDomain()
	for _, size := range []int{0, 1, 1000, 4 << 20} {
		plain := bytes.Repeat([]byte{0xa5}, size)
		sealed := d.Seal(testPlace, plain)
		// Stored layout: 24-byte nonce, ciphertext, 16-byte tag.
		require.Len(t, sealed, 24+size+16)
		require.Equal(t, Overhead, len(sealed)-size)

		kept := bytes.Clone(sealed)
		got, err := d.Open(testPlace, sealed)
		require.NoError(t, err)
		require.True(t, bytes.Equal(plain, got), "size %d", size)
		require.True(t, bytes.Equal(kept, sealed), "Open changed its input")
		require.True(t, bytes.Equal(bytes.Repeat([]byte{0xa5}, size), plain), "Seal changed its input")
	}
}

func TestOpenTamperedFails(t *testing.T) {
	d := testDomain()
	sealed := d.Seal(testPlace, []byte("some chunk"))
	for i := range sealed {
		bad := bytes.Clone(sealed)
		bad[i] ^= 1
		_, err := d.Open(testPlace, bad)
		require.ErrorIs(t, err, ErrDecrypt, "flipped byte %d", i)
	}
}

func TestOpenBadInputFails(t *testing.T) {
	d := testDomain()
	sealed := d.Seal(testPlace, []byte("some chunk"))
	for name, bad := range map[string][]byte{
		"nil":            nil,
		"empty":          {},
		"short of nonce": sealed[:23],
		"nonce only":     sealed[:24],
		"short of tag":   make([]byte, 39),
		"truncated":      sealed[:len(sealed)-1],
		"extended":       append(bytes.Clone(sealed), 0),
	} {
		got, err := d.Open(testPlace, bad)
		require.ErrorIs(t, err, ErrDecrypt, name)
		require.Nil(t, got, name)
	}
}

func TestOpenWithOtherDomainFails(t *testing.T) {
	sealed := testDomain().Seal(testPlace, []byte("some chunk"))
	_, err := SessionDomain(testRoot(), "other").Open(testPlace, sealed)
	require.ErrorIs(t, err, ErrDecrypt)
}

func TestSessionDomainsDiffer(t *testing.T) {
	a, b := SessionDomain(testRoot(), "a"), SessionDomain(testRoot(), "b")
	require.NotEqual(t, a, b)
	require.NotEqual(t, a.Enc, a.IDKey)
	require.NotEqual(t, a.ChunkID([]byte("x")), b.ChunkID([]byte("x")))

	other := testRoot()
	other[0] ^= 1
	require.NotEqual(t, a, SessionDomain(other, "a"))
}

func TestChunkIDDeterministic(t *testing.T) {
	d := testDomain()
	require.Equal(t, d.ChunkID([]byte("x")), testDomain().ChunkID([]byte("x")))
	require.NotEqual(t, d.ChunkID([]byte("x")), d.ChunkID([]byte("y")))
}

func TestSealNonceRandom(t *testing.T) {
	d := testDomain()
	a, b := d.Seal(testPlace, []byte("same")), d.Seal(testPlace, []byte("same"))
	require.NotEqual(t, a[:24], b[:24])
	require.NotEqual(t, a[24:], b[24:])
}

// What an object was sealed as is part of the encryption, so the storage cannot
// pass it off as another.
func TestOpenInAnotherPlaceFails(t *testing.T) {
	d := testDomain()
	id := d.ChunkID([]byte("x"))
	other := id
	other[31] ^= 1
	places := []Place{
		ChunkPlace(id), ChunkPlace(other),
		ObjectPlace("sessions/example/lease"), ObjectPlace("sessions/example/leas"), ObjectPlace("sessions/example/lease\x00"),
		ObjectPlace(""),
		// Names that look like the ID or like the encoding of a place.
		ObjectPlace(string(id[:])), ObjectPlace(id.String()), ObjectPlace("chunks/" + id.String()[:2] + "/" + id.String()),
		ObjectPlace(ChunkPlace(id).data), ObjectPlace(ObjectPlace("sessions/example/lease").data),
	}
	for i, sealedAt := range places {
		sealed := d.Seal(sealedAt, []byte("text"))
		for j, openedAt := range places {
			got, err := d.Open(openedAt, sealed)
			if i == j {
				require.NoError(t, err)
				require.Equal(t, "text", string(got))
				continue
			}
			require.ErrorIs(t, err, ErrDecrypt, "%q opened as %q", sealedAt, openedAt)
			require.Nil(t, got)
		}
		_, err := d.Open(Place{}, sealed)
		require.ErrorIs(t, err, ErrDecrypt)
	}
	require.Panics(t, func() { d.Seal(Place{}, []byte("text")) })
}

// Stored data depends on these formats. The expected values were computed
// outside this package, so never update them to match a code change. The keys
// and the chunk ID come from Python's hmac and hashlib. The sealed blobs, with
// the bytes 0x00..0x17 as their nonce, come from a from-the-spec Python
// implementation checked against the published draft-irtf-cfrg-xchacha test
// vector, which has associated data too. Theirs is "satchel/v1/chunk", a zero
// byte and the 32 bytes of the ID, or "satchel/v1/object", a zero byte and the
// object's name.
func TestStoredFormatsNeverChange(t *testing.T) {
	d := testDomain()
	assert.Equal(t, "ec6eea3faad56ae35e47e476ee4beaa153146686ed01ff84f7594a12315edcf4", hex.EncodeToString(d.Enc[:]))
	assert.Equal(t, "b5a905692aa5461e112810be24b6a658d00f48ee558cc4c9a86d661723479a04", hex.EncodeToString(d.IDKey[:]))
	id := d.ChunkID([]byte("hello satchel"))
	assert.Equal(t, "ec303009aeeb7da6402e072408705532685559284da88b3f056f0e1492a31838", id.String())

	const sameStart = "000102030405060708090a0b0c0d0e0f1011121314151617" + "d18ec58019e43238c37c5fdc3c"
	for _, c := range []struct {
		at  Place
		tag string
	}{
		{ChunkPlace(id), "d99bc2e2ca44eaadc6d0a868534f8eb3"},
		{ObjectPlace("sessions/example/lease"), "c96e603a6d5a16d0da2a092898aac927"},
	} {
		sealed, err := hex.DecodeString(sameStart + c.tag)
		require.NoError(t, err)
		plain, err := d.Open(c.at, sealed)
		require.NoError(t, err)
		assert.Equal(t, "hello satchel", string(plain))
	}

	// Sealed before places were bound in: it opens as nothing.
	old, err := hex.DecodeString(sameStart + "dd6338034093e8506fbe8124723d8fa3")
	require.NoError(t, err)
	for _, at := range []Place{ChunkPlace(id), ObjectPlace("sessions/example/lease"), {}} {
		_, err := d.Open(at, old)
		assert.ErrorIs(t, err, ErrDecrypt)
	}
}

func TestParseID(t *testing.T) {
	id := testDomain().ChunkID([]byte("x"))
	s := id.String()
	require.Regexp(t, "^[0-9a-f]{64}$", s)
	got, err := ParseID(s)
	require.NoError(t, err)
	require.Equal(t, id, got)

	lower := strings.Repeat("ab", 32)
	for name, bad := range map[string]string{
		"empty":          "",
		"uppercase":      strings.ToUpper(lower),
		"one uppercase":  "A" + lower[1:],
		"too short":      lower[:63],
		"too long":       lower + "a",
		"two bytes long": lower + "ab",
		"not hex":        "g" + lower[1:],
		"leading space":  " " + lower[1:],
		"newline":        lower + "\n",
	} {
		got, err := ParseID(bad)
		require.Error(t, err, name)
		require.Zero(t, got, name)
	}
}

func TestLoadRoot(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		return path
	}

	want := testRoot()
	got, err := LoadRoot(write("good", want[:]))
	require.NoError(t, err)
	require.Equal(t, want, got)

	for _, size := range []int{0, 31, 33} {
		path := write(fmt.Sprintf("size%d", size), bytes.Repeat([]byte("S"), size))
		got, err := LoadRoot(path)
		require.ErrorContains(t, err, path)
		require.NotContains(t, err.Error(), "SSS")
		require.Zero(t, got)
	}

	missing := filepath.Join(dir, "missing")
	_, err = LoadRoot(missing)
	require.ErrorContains(t, err, missing)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestLoadRootRefusesFileOpenToOthers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "root.key")
	want := testRoot()
	require.NoError(t, os.WriteFile(path, want[:], 0o600))
	for _, mode := range []os.FileMode{0o640, 0o620, 0o610, 0o604, 0o602, 0o601, 0o666} {
		// Chmod, unlike WriteFile, is not narrowed by the umask.
		require.NoError(t, os.Chmod(path, mode))
		got, err := LoadRoot(path)
		require.ErrorContains(t, err, "chmod 600 "+path, "mode %o", mode)
		require.Zero(t, got)
		fi, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, mode, fi.Mode().Perm(), "LoadRoot changed the mode")
	}
	for _, mode := range []os.FileMode{0o600, 0o400, 0o700} {
		require.NoError(t, os.Chmod(path, mode))
		got, err := LoadRoot(path)
		require.NoError(t, err, "mode %o", mode)
		require.Equal(t, want, got)
	}
}

func TestIDsEncodeAsStrings(t *testing.T) {
	ids := []ID{testDomain().ChunkID([]byte("x")), testDomain().ChunkID([]byte("y"))}
	data, err := json.Marshal(ids)
	require.NoError(t, err)
	require.JSONEq(t, `["`+ids[0].String()+`","`+ids[1].String()+`"]`, string(data))
	var got []ID
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, ids, got)

	lower := strings.Repeat("ab", 32)
	for _, bad := range []string{"", strings.ToUpper(lower), lower[:63], lower + "ab", "g" + lower[1:]} {
		var id ID
		require.Error(t, json.Unmarshal([]byte(`"`+bad+`"`), &id), "%q", bad)
		require.Zero(t, id)
	}
}

func TestKeysAreRedactedWhenPrinted(t *testing.T) {
	d := testDomain()
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%d"} {
		for _, v := range []any{d.Enc, &d.Enc} {
			assert.Equal(t, "crypt.Key(redacted)", strings.TrimPrefix(fmt.Sprintf(verb, v), "&"), verb)
		}
		for _, v := range []any{d, &d} {
			assert.Equal(t, "crypt.Domain(redacted)", strings.TrimPrefix(fmt.Sprintf(verb, v), "&"), verb)
		}
	}
}

// The storage layer seals and opens chunks from several goroutines at once.
func TestDomainConcurrentUse(t *testing.T) {
	d := testDomain()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			plain := bytes.Repeat([]byte{byte(i)}, 1<<16)
			got, err := d.Open(testPlace, d.Seal(testPlace, plain))
			assert.NoError(t, err)
			assert.True(t, bytes.Equal(plain, got))
			assert.Equal(t, testDomain().ChunkID(plain), d.ChunkID(plain))
		})
	}
	wg.Wait()
}
