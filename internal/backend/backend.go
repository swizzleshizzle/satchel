// Package backend puts, gets and lists named objects in one place where
// session data is kept: a local folder, an S3-compatible bucket
// or a container of Azure Blob Storage.
package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode"

	"github.com/restic/chunker"

	"satchel/internal/crypt"
)

// MaxObject is the most bytes that Get reads: the largest chunk, sealed. No other
// sealed object comes near it, and satchel's own binary is not read with Get.
const MaxObject = chunker.MaxSize + crypt.Overhead

// ErrTooLarge reports an object of more than MaxObject bytes, which satchel
// cannot have written.
var ErrTooLarge = errors.New("object is larger than any of satchel's")

// ErrNotFound reports that no object has the requested name. Any other failure,
// such as a refused request, is a different error.
var ErrNotFound = errors.New("object not found")

// ErrOtherSize reports an object that is not of the size it was to have.
var ErrOtherSize = errors.New("object has another size")

// Backend stores named objects. Names are slash-separated and relative to the
// backend's root. There is deliberately no Delete: nothing stored is removed.
// Implementations are safe for concurrent use, and their errors to print.
type Backend interface {
	Name() string
	Put(ctx context.Context, name string, data []byte) error
	// Get returns ErrTooLarge for an object larger than MaxObject, having read no
	// more than that.
	Get(ctx context.Context, name string) ([]byte, error)
	Exists(ctx context.Context, name string) (bool, error)
	// List returns, sorted, the names that start with prefix. The prefix is a
	// plain string, not a folder; an empty one lists everything.
	List(ctx context.Context, prefix string) ([]string, error)
	// Usage is the total size in bytes of every object in the bucket or folder,
	// whoever wrote it, plus the parts of unfinished multipart uploads, which
	// are billed but not listed.
	Usage(ctx context.Context) (int64, error)
}

// Presigner is a backend that can hand out temporary download links.
type Presigner interface {
	PresignGet(ctx context.Context, name string, ttl time.Duration) (string, error)
}

var (
	_ Backend   = (*Local)(nil)
	_ Backend   = (*S3)(nil)
	_ Presigner = (*S3)(nil)
)

// readObject reads all of r, which says that it holds size bytes, or -1 if it
// does not say. What it says is not relied on.
func readObject(r io.Reader, size int64) ([]byte, error) {
	if size > MaxObject {
		return nil, ErrTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(r, MaxObject+1))
	switch {
	case err != nil:
		return nil, err
	case len(data) > MaxObject:
		return nil, ErrTooLarge
	case size >= 0 && int64(len(data)) != size:
		return nil, fmt.Errorf("got %d of %d bytes: %w", len(data), size, io.ErrUnexpectedEOF)
	}
	return data, nil
}

// printable is an error whose text may be shown on a terminal. It matches what
// the original did.
type printable struct {
	text string
	err  error
}

func (e printable) Error() string { return e.text }
func (e printable) Unwrap() error { return e.err }

// clean makes an error of a backend fit to show, as one line. A server, or the
// name of a file that a rented machine chose, can have put anything into it, and
// must neither steer the terminal nor write lines that look like satchel's.
func clean(err error) error {
	text := strings.ReplaceAll(err.Error(), "\n", "; ")
	return printable{strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, text), err}
}
