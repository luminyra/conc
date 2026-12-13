package conc

import (
	"context"
	"sync"
)

// Singleflight coalesces concurrent calls for the same key. Its zero value
// uses [context.Background] for shared work. It is safe for concurrent use
// and must not be copied after first use. Results are shared as returned by
// the callback; callers must synchronize access to mutable result data.
type Singleflight[K comparable, V any] struct {
	// OnOrphanPanic, if set, receives the panic of a callback that every
	// caller had stopped waiting for, instead of the worker goroutine
	// re-panicking and crashing the process. It runs on the worker
	// goroutine. Set it before the first call to Do.
	OnOrphanPanic func(Panic)

	work context.Context

	mu    sync.Mutex
	calls map[K]*flight[V]
}

type flight[V any] struct {
	done    chan struct{}
	waiters int // callers still waiting before done closes, protected by s.mu
	value   V
	err     error
	failure *Panic
}

// NewSingleflight returns a Singleflight whose callbacks receive workCtx.
// The owner of workCtx controls the lifetime of the shared work. Canceling
// it prevents new calls from starting and signals any running callbacks.
func NewSingleflight[K comparable, V any](workCtx context.Context) *Singleflight[K, V] {
	if workCtx == nil {
		panic("conc: nil singleflight work context")
	}
	return &Singleflight[K, V]{work: workCtx}
}

// Do runs fn in a goroutine if there is no call in flight for key, or joins
// the existing call. It returns the callback's value and error. Canceling
// ctx ends only this caller's wait and returns its cause. Work continues even if every waiter
// leaves. If cancellation races with completion, either outcome may win.
// After completion a later Do starts fresh work.
//
// A waiting caller observing a panic re-panics with [Panic]. If all callers
// have already stopped waiting, the worker re-panics with [Panic], which
// crashes the program unless [Singleflight.OnOrphanPanic] is set. A callback
// that calls runtime.Goexit reports [ErrGoexit]. A nil fn or key that cannot
// be compared to itself panics. A callback must not wait on its own flight.
func (s *Singleflight[K, V]) Do(ctx context.Context, key K, fn func(context.Context) (V, error)) (V, error) {
	if fn == nil {
		panic("conc: nil singleflight callback")
	}
	// A non-reflexive key, such as NaN, could never be removed from a map.
	// Comparing here also keeps invalid interface keys out of the mutex.
	if key != key {
		panic("conc: non-reflexive singleflight key")
	}
	var zero V
	if err := contextError(ctx); err != nil {
		return zero, err
	}
	work := s.work
	if work == nil {
		work = context.Background()
	}
	workErr := contextError(work)

	s.mu.Lock()
	call := s.calls[key]
	if call == nil {
		if workErr != nil {
			s.mu.Unlock()
			return zero, workErr
		}
		if s.calls == nil {
			s.calls = make(map[K]*flight[V])
		}
		call = &flight[V]{done: make(chan struct{}), waiters: 1}
		s.calls[key] = call
		s.mu.Unlock()
		go s.run(work, key, call, fn)
	} else {
		call.waiters++
		s.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		s.mu.Lock()
		select {
		case <-call.done:
			s.mu.Unlock() // completion won the race to publish
		default:
			call.waiters--
			s.mu.Unlock()
			return zero, context.Cause(ctx)
		}
	case <-call.done:
	}
	if call.failure != nil {
		panic(*call.failure)
	}
	return call.value, call.err
}

func (s *Singleflight[K, V]) run(ctx context.Context, key K, call *flight[V], fn func(context.Context) (V, error)) {
	Run(func() error {
		var err error
		call.value, err = fn(ctx)
		return err
	}, func(err error, failure *Panic) {
		s.mu.Lock()
		call.err, call.failure = err, failure
		delete(s.calls, key)
		close(call.done)
		orphaned := call.waiters == 0
		s.mu.Unlock()
		if orphaned && failure != nil {
			if s.OnOrphanPanic != nil {
				s.OnOrphanPanic(*failure)
				return
			}
			panic(*failure)
		}
	})
}
