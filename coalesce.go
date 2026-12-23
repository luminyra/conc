package conc

import (
	"context"
	"sync"
	"time"
)

// Coalesce calls fn after a trigger calls notify, until ctx ends, so that a
// burst of notifications costs one call. It suits work that reads the latest
// state, such as reloading a file, for which one call after the last
// notification is as good as one per notification.
//
// Each trigger runs in a goroutine of its own, calls notify whenever fn is
// due and returns when its context ends. notify never blocks and is safe for
// concurrent use. With a positive d, fn runs d after the first notification
// and covers all that arrive meanwhile; otherwise it runs at once. Calls to
// fn never overlap: a notification that arrives while fn runs causes one
// more call.
//
// report receives the errors of fn, which do not stop Coalesce, and the error
// of a trigger, which stops that trigger alone; an error a trigger returns
// after its context ended is dropped. Triggers report from their own
// goroutines, so report must be safe for concurrent use.
//
// Once ctx ends, Coalesce starts no further call, waits for a running fn and
// for the triggers, and returns. A trigger that ignores its context therefore
// holds it up. A panic in a trigger crashes the program, and one in fn
// reaches the caller after the triggers have returned. A nil fn or report
// panics.
func Coalesce[T ~func(ctx context.Context, notify func()) error](ctx context.Context, d time.Duration, fn func() error, report func(error), triggers ...T) {
	if fn == nil || report == nil {
		panic("conc: nil Coalesce callback")
	}
	due := make(chan struct{}, 1)
	notify := func() {
		select {
		case due <- struct{}{}:
		default:
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	for _, trigger := range triggers {
		wg.Go(func() {
			if err := trigger(ctx, notify); err != nil && ctx.Err() == nil {
				report(err)
			}
		})
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-due:
		}
		if d > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(d):
			}
			select {
			case <-due: // covered by the call below
			default:
			}
		}
		// A select with both cases ready may have picked the notification.
		if ctx.Err() != nil {
			return
		}
		if err := fn(); err != nil {
			report(err)
		}
	}
}
