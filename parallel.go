package conc

import (
	"context"
	"runtime"
	"sync/atomic"
)

// Parallel configures eager, bounded slice operations. Its zero value uses
// [runtime.GOMAXPROCS]. An operation fails with the first callback error, or
// with the cause of ctx if it ends before every callback has succeeded; once
// every callback has succeeded, the operation succeeds. A Parallel value can be shared by concurrent callers.
// Callbacks must be safe for concurrent use and must cooperate with context
// cancellation. Panics are propagated as [Panic] after all workers exit.
type Parallel struct {
	// Limit is the maximum number of workers per operation. Zero or a
	// negative value uses the current GOMAXPROCS.
	Limit int
}

// Map transforms s into a new slice in input order. It returns nil and the
// first error on failure. A nil input produces a nil result on success.
func (p Parallel) Map[S ~[]T, T, R any](ctx context.Context, s S, fn func(context.Context, T) (R, error)) ([]R, error) {
	if fn == nil {
		panic("conc: nil map callback")
	}
	if err := contextError(ctx); err != nil || s == nil {
		return nil, err
	}
	out := make([]R, len(s))
	err := runParallel(ctx, p.workers(len(s)), len(s), func(ctx context.Context, i int) error {
		var err error
		out[i], err = fn(ctx, s[i])
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ForEach calls fn for each element of s. Calls can overlap and execute in
// any order. The first error cancels pending work; completed side effects
// remain. ForEach waits for started calls to finish.
func (p Parallel) ForEach[S ~[]T, T any](ctx context.Context, s S, fn func(context.Context, T) error) error {
	if fn == nil {
		panic("conc: nil foreach callback")
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	return runParallel(ctx, p.workers(len(s)), len(s), func(ctx context.Context, i int) error { return fn(ctx, s[i]) })
}

// Filter returns a new slice of the same type as s, in input order, with
// items for which keep returns true. It returns nil and the first error on
// failure. A nil input produces a nil result on success.
func (p Parallel) Filter[S ~[]T, T any](ctx context.Context, s S, keep func(context.Context, T) (bool, error)) (S, error) {
	if keep == nil {
		panic("conc: nil filter callback")
	}
	if err := contextError(ctx); err != nil || s == nil {
		return nil, err
	}
	selected := make([]bool, len(s))
	err := runParallel(ctx, p.workers(len(s)), len(s), func(ctx context.Context, i int) error {
		var err error
		selected[i], err = keep(ctx, s[i])
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make(S, 0, len(s))
	for i, v := range s {
		if selected[i] {
			out = append(out, v)
		}
	}
	return out, nil
}

func (p Parallel) workers(size int) int {
	limit := p.Limit
	if limit <= 0 {
		limit = runtime.GOMAXPROCS(0)
	}
	return min(limit, size)
}

// runParallel calls fn once per index on at most workers goroutines. The
// caller has already checked ctx.
func runParallel(ctx context.Context, workers, size int, fn func(context.Context, int) error) error {
	if workers == 0 {
		return nil
	}
	g := NewGroup(ctx, GroupConfig{})
	var next, succeeded atomic.Uint64
	work := func(ctx context.Context) error {
		var done uint64
		defer func() { succeeded.Add(done) }()
		for ctx.Err() == nil {
			i := next.Add(1) - 1
			if i >= uint64(size) {
				break
			}
			if err := fn(ctx, int(i)); err != nil {
				return err
			}
			done++
		}
		return nil
	}
	for range workers {
		if g.Go(work) != nil {
			break
		}
	}
	err := g.Wait()
	if succeeded.Load() == uint64(size) {
		// Every callback succeeded, so err can only be a cancellation
		// observed after the work was done.
		return nil
	}
	return err
}
