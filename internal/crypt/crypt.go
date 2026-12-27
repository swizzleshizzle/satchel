// Package crypt derives per-session keys, seals chunk data and names chunks.
package crypt

import (
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
)

// Key is 32 bytes of secret key material.
type Key [32]byte

// Format keeps key bytes out of logs and error messages, whatever the verb. It
// does not cover a Key in another struct's unexported field, where fmt cannot
// call it, or encoding/json: both write out the bytes.
func (Key) Format(f fmt.State, _ rune) { io.WriteString(f, "crypt.Key(redacted)") }

// ID names a chunk.
type ID [32]byte

// String returns the ID as lowercase hex.
func (id ID) String() string { return hex.EncodeToString(id[:]) }

// MarshalText encodes the ID as String does, so that JSON holds it as a string.
func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

// UnmarshalText accepts what ParseID accepts, and leaves id alone otherwise.
func (id *ID) UnmarshalText(text []byte) error {
	parsed, err := ParseID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// ParseID accepts only what String produces. IDs become object names, so one
// ID must not have two spellings.
func ParseID(s string) (ID, error) {
	var id ID
	b, err := hex.DecodeString(s)
	if err != nil {
		return ID{}, fmt.Errorf("parse chunk id %q: %w", s, err)
	}
	if len(b) != len(id) || hex.EncodeToString(b) != s {
		return ID{}, fmt.Errorf("parse chunk id %q: want %d lowercase hex characters", s, 2*len(id))
	}
	copy(id[:], b)
	return id, nil
}

// Domain holds the keys for one session.
type Domain struct{ Enc, IDKey Key }

// Format keeps key bytes out of logs and error messages, whatever the verb. It
// does not cover a Domain in another struct's unexported field, where fmt cannot
// call it, or encoding/json: both write out the bytes.
func (Domain) Format(f fmt.State, _ rune) { io.WriteString(f, "crypt.Domain(redacted)") }

// ErrDecrypt reports data that is damaged, or was sealed with another key or for
// another place.
var ErrDecrypt = errors.New("decryption failed")

// LoadRoot reads the root key that init wrote. It refuses a file that other
// users can read or write.
func LoadRoot(path string) (Key, error) {
	var root Key
	f, err := os.Open(path)
	if err != nil {
		return Key{}, fmt.Errorf("load root key: %w", err)
	}
	defer f.Close()
	// Checked on the open file, so it cannot be swapped between check and read.
	fi, err := f.Stat()
	if err != nil {
		return Key{}, fmt.Errorf("load root key: %w", err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return Key{}, fmt.Errorf("load root key: %s is open to other users: run chmod 600 %s", path, path)
	}
	// One byte past the key size is enough to detect an oversized file.
	data, err := io.ReadAll(io.LimitReader(f, int64(len(root))+1))
	if err != nil {
		return Key{}, fmt.Errorf("load root key: %w", err)
	}
	if len(data) != len(root) {
		return Key{}, fmt.Errorf("load root key %s: file must hold exactly %d bytes", path, len(root))
	}
	copy(root[:], data)
	return root, nil
}

// SessionDomain derives the keys for session from the root key.
func SessionDomain(root Key, session string) Domain {
	return Domain{
		Enc:   derive(root, "satchel/session/"+session+"/enc"),
		IDKey: derive(root, "satchel/session/"+session+"/id"),
	}
}

// HomeDomain derives, for what home notes about session, keys that no agent is
// given: a past host can neither read nor make what is sealed with them.
func HomeDomain(root Key, session string) Domain {
	return Domain{
		Enc:   derive(root, "satchel/home/"+session+"/enc"),
		IDKey: derive(root, "satchel/home/"+session+"/id"),
	}
}

func derive(root Key, info string) (k Key) {
	// HKDF only fails when asked for more than 255 hashes of output.
	if _, err := io.ReadFull(hkdf.New(sha256.New, root[:], nil, []byte(info)), k[:]); err != nil {
		panic(fmt.Sprintf("derive key: %v", err))
	}
	return k
}

// ChunkID is keyed so that stored names do not reveal which plaintext they hold.
func (d Domain) ChunkID(plain []byte) (id ID) {
	mac := hmac.New(sha256.New, d.IDKey[:])
	mac.Write(plain)
	mac.Sum(id[:0])
	return id
}

// Overhead is how many bytes sealing adds: the nonce and the tag.
const Overhead = chacha20poly1305.NonceSizeX + chacha20poly1305.Overhead

// Place says what a sealed object is: a chunk with its ID, or another object with
// its full name. It is bound into the encryption, so that an object opens only as
// what it was sealed as, wherever someone with access to the storage has put it.
// The zero Place is nothing, and is neither sealed nor opened.
type Place struct{ data string }

// These are part of the stored format. The zero byte ends the label, so that no
// two different places give the same bytes.
const (
	chunkLabel  = "satchel/v1/chunk\x00"
	objectLabel = "satchel/v1/object\x00"
)

// ChunkPlace is the place of the chunk called id.
func ChunkPlace(id ID) Place { return Place{chunkLabel + string(id[:])} }

// ObjectPlace is the place of the object with this full name, which is not a
// chunk.
func ObjectPlace(name string) Place { return Place{objectLabel + name} }

// Seal encrypts plain for its place and returns the random nonce followed by the
// ciphertext.
func (d Domain) Seal(at Place, plain []byte) []byte {
	if at == (Place{}) {
		panic("crypt: seal without a place")
	}
	aead := d.aead()
	out := make([]byte, aead.NonceSize(), aead.NonceSize()+len(plain)+aead.Overhead())
	rand.Read(out) // never returns an error: it crashes the program instead
	return aead.Seal(out, out, plain, []byte(at.data))
}

// Open reverses Seal, given the same place. Every failure matches ErrDecrypt.
func (d Domain) Open(at Place, sealed []byte) ([]byte, error) {
	if at == (Place{}) {
		return nil, fmt.Errorf("open without a place: %w", ErrDecrypt)
	}
	aead := d.aead()
	if len(sealed) < aead.NonceSize()+aead.Overhead() {
		return nil, fmt.Errorf("open %d bytes: too short: %w", len(sealed), ErrDecrypt)
	}
	nonce, body := sealed[:aead.NonceSize()], sealed[aead.NonceSize():]
	plain, err := aead.Open(nil, nonce, body, []byte(at.data))
	if err != nil {
		return nil, fmt.Errorf("open %d bytes: %w: %w", len(sealed), ErrDecrypt, err)
	}
	return plain, nil
}

// aead is built per call so that a Domain stays a plain comparable value.
func (d Domain) aead() cipher.AEAD {
	aead, err := chacha20poly1305.NewX(d.Enc[:])
	if err != nil {
		// NewX only rejects a wrong key length, which Key rules out.
		panic(fmt.Sprintf("create cipher: %v", err))
	}
	return aead
}
