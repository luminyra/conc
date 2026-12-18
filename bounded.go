package conc

import (
	"context"
	"time"
)

// Bounded calls fn in a new goroutine and waits for it until its context
// ends, so that a caller is not held up by work that ignores cancellation,
// such as closing a stuck connection or calling a remote cache.
//
// fn receives a context derived from ctx that also ends after d when d is
// positive; with d zero or negative only ctx bounds the wait. Bounded returns
// fn's result if fn returns before that context ends, or if its result is
// ready when the context ends. Otherwise Bounded returns the zero T and the
// context's cause (see [context.Cause]): [context.DeadlineExceeded] when d
// elapsed, or ctx's cause. fn is then abandoned: it keeps running in the
// background, its context is canceled, and its late result is discarded
// without blocking its goroutine. fn's context is canceled when Bounded
// returns in any case.
//
// fn is always started, even when ctx has already ended, so that work such
// as releasing a resource is still attempted. A panic in fn is returned as a
// *[Panic], and a call to [runtime.Goexit] as [ErrGoexit]; neither escapes
// the goroutine. A nil fn panics.
func Bounded[T any](ctx context.Context, d time.Duration, fn func(context.Context) (T, error)) (T, error) {
	if fn == nil {
		panic("conc: nil Bounded callback")
	}
	var cancel context.CancelFunc
	if d > 0 {
		ctx, cancel = context.WithTimeout(ctx, d)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()
	type result struct {
		value T
		err   error
	}
	// Buffered, so an abandoned fn can deliver its result and exit.
	done := make(chan result, 1)
	go func() {
		var value T
		Run(func() error {
			var err error
			value, err = fn(ctx)
			return err
		}, func(err error, failure *Panic) {
			if failure != nil {
				err = failure
			}
			done <- result{value, err}
		})
	}()
	select {
	case r := <-done:
		return r.value, r.err
	case <-ctx.Done():
	}
	// A result that is ready when the context ends wins.
	select {
	case r := <-done:
		return r.value, r.err
	default:
		var zero T
		return zero, context.Cause(ctx)
	}
}
