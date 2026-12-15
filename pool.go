package conc

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// ErrFull reports that a Pool's queue has no room for a nonblocking submission.
var ErrFull = errors.New("conc: pool queue full")

// ErrPoolPanic rejects submissions after a job panics. Close re-panics
// with the original panic and stack once the pool drains.
var ErrPoolPanic = errors.New("conc: pool job panicked")

// Pool runs jobs on a fixed number of reusable workers. Create it with
// [NewPool] and call [Pool.Close] to drain it and release its workers. Its
// methods are safe for concurrent use. A Pool must not be copied or reused.
//
// A job that panics or calls [runtime.Goexit] fails the pool, as a failed task
// fails a [Group]: the pool stops accepting submissions and reports the
// failure to submitters, accepted jobs still drain, and Close re-panics or
// returns [ErrGoexit].
type Pool struct {
	jobs chan func()
	wg   sync.WaitGroup

	mu      sync.Mutex
	space   chan struct{} // allocated only while submitters wait for capacity
	drained chan struct{} // closed once every worker has exited after Close
	closed  bool
	err     error
	failure *Panic
}

// NewPool starts the specified number of workers and allows capacity pending
// jobs in the queue. It panics unless both values are positive.
func NewPool(workers, capacity int) *Pool {
	if workers <= 0 || capacity <= 0 {
		panic(fmt.Sprintf("conc: pool workers and queue capacity must be positive, got %d and %d", workers, capacity))
	}
	p := &Pool{jobs: make(chan func(), capacity)}
	p.wg.Add(workers)
	for range workers {
		go p.work()
	}
	return p
}

// Submit enqueues fn, blocking for space until ctx is done or the pool stops
// accepting jobs. It returns [ErrClosed] after Close seals the pool, the
// failure after a job fails the pool, or the cause of ctx. An accepted job
// stays in the queue even if ctx later ends. Submitters have no guaranteed
// admission order. A nil fn panics. A worker must not block on its own pool's
// queue.
func (p *Pool) Submit(ctx context.Context, fn func()) error {
	if fn == nil {
		panic("conc: nil pool job")
	}
	for {
		err := contextError(ctx)
		p.mu.Lock()
		if rejected := p.rejection(); rejected != nil {
			p.mu.Unlock()
			return rejected
		}
		if err != nil {
			p.mu.Unlock()
			return err
		}
		if p.enqueue(fn) {
			p.mu.Unlock()
			return nil
		}
		if p.space == nil {
			p.space = make(chan struct{})
		}
		space := p.space
		p.mu.Unlock()
		select {
		case <-space:
		case <-ctx.Done():
		}
	}
}

// TrySubmit enqueues fn without blocking for space. It returns [ErrClosed]
// if the pool is closed, the failure if a job failed the pool, or [ErrFull]
// if no queue slot is available. A nil fn panics.
func (p *Pool) TrySubmit(fn func()) error {
	if fn == nil {
		panic("conc: nil pool job")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.rejection(); err != nil {
		return err
	}
	if !p.enqueue(fn) {
		return ErrFull
	}
	return nil
}

// rejection returns the reason the pool refuses jobs, if any. The caller
// holds p.mu.
func (p *Pool) rejection() error {
	switch {
	case p.closed:
		return ErrClosed
	case p.failure != nil:
		return ErrPoolPanic
	default:
		return p.err
	}
}

func (p *Pool) enqueue(fn func()) bool {
	select {
	case p.jobs <- fn:
		return true
	default:
		return false
	}
}

// Pending returns the number of jobs currently in the queue.
func (p *Pool) Pending() int { return len(p.jobs) }

// IsClosed reports whether the pool has stopped accepting submissions, either
// because Close was called or because a job failed. Jobs can still be running
// or queued.
func (p *Pool) IsClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rejection() != nil
}

// Close stops accepting submissions and waits for all accepted jobs and
// workers to exit. It returns [ErrGoexit] if a job called runtime.Goexit.
// If a job panicked, Close re-panics with the first [Panic] after draining.
// Concurrent and later calls observe the same outcome. A job must not call
// Close on its own pool. Use [Pool.CloseContext] to bound the wait.
func (p *Pool) Close() error {
	return p.CloseContext(context.Background())
}

// CloseContext is like [Pool.Close], but stops waiting when ctx is done and
// returns its cause. The pool stays sealed and its workers keep draining the
// accepted jobs in the background; a later Close or CloseContext waits for
// them again. Once the pool has drained, CloseContext reports the same
// outcome as Close, re-panicking if a job panicked.
func (p *Pool) CloseContext(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
		p.notifySpace()
		p.drained = make(chan struct{})
		go func() {
			p.wg.Wait()
			close(p.drained)
		}()
	}
	drained := p.drained
	p.mu.Unlock()
	select {
	case <-drained:
	case <-ctx.Done():
		// Prefer the outcome if draining finished at the same time.
		select {
		case <-drained:
		default:
			return context.Cause(ctx)
		}
	}
	if p.failure != nil {
		panic(*p.failure)
	}
	return p.err
}

// notifySpace wakes submitters when space opens or the pool stops accepting
// jobs. The caller holds p.mu.
func (p *Pool) notifySpace() {
	if p.space != nil {
		close(p.space)
		p.space = nil
	}
}

func (p *Pool) work() {
	drained := false
	defer func() {
		if drained {
			p.wg.Done()
			return
		}
		// Goexit ended this worker. Transfer its slot to a replacement,
		// even during Close, so queued jobs can still drain.
		go p.work()
	}()
	for fn := range p.jobs {
		p.mu.Lock()
		p.notifySpace()
		p.mu.Unlock()
		Run(func() error { fn(); return nil }, p.record)
	}
	drained = true
}

func (p *Pool) record(err error, failure *Panic) {
	if err == nil && failure == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		p.err = err
	}
	if p.failure == nil {
		p.failure = failure
	}
	p.notifySpace()
}
