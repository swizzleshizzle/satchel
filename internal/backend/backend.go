// Package backend puts, gets and lists named objects in one place where
// session data is kept: a local folder or an S3-compatible bucket.
package backend

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound reports that no object has the requested name. Any other failure,
// such as a refused request, is a different error.
var ErrNotFound = errors.New("object not found")

// ErrOtherSize reports an object that is not of the size it was to have.
var ErrOtherSize = errors.New("object has another size")

// Backend stores named objects. Names are slash-separated and relative to the
// backend's root. There is deliberately no Delete: nothing stored is removed.
// Implementations are safe for concurrent use.
type Backend interface {
	Name() string
	Put(ctx context.Context, name string, data []byte) error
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
