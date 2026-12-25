// Package parallel runs many small pieces of work side by side.
package parallel

import (
	"context"
	"sync"
	"sync/atomic"
)

// AtOnce is how many calls ForEach has under way at most. It suits files and
// chunks: there can be thousands of small ones, and each takes a few round trips
// to a replica.
const AtOnce = 16

// ForEach calls fn for 0 to n-1, several at once. The first error cancels the
// context of the others, stops any more from starting, and is returned.
func ForEach(ctx context.Context, n int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(AtOnce, n) {
		workers.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(ctx, i); err != nil {
					cancel(err) // only the first cause is kept
					return
				}
			}
		})
	}
	workers.Wait()
	return context.Cause(ctx)
}
