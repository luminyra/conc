package conc

import (
	"context"
	"errors"
	"reflect"
	"sync"
)

// GroupConfig configures a [Group]. The zero value accepts any number of
// concurrent tasks and returns only the first task error.
type GroupConfig struct {
	// Limit is the maximum number of concurrent tasks. Zero or a negative
	// value means unlimited.
	Limit int
	// JoinErrors returns the task errors with [errors.Join]. Once a task
	// fails, a later error that only reports the group's cancellation is
	// omitted. An error that also contains another error is retained.
	JoinErrors bool
}

// Group runs a finite set of tasks in a shared context. Create one with
// [NewGroup] and call [Group.Wait] to seal it and release its context. Its
// methods are safe for concurrent use. A Group must not be copied or reused.
type Group struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	slots  chan struct{}
	sealed chan struct{}
	wait   func() error
	join   bool

	wg      sync.WaitGroup
	mu      sync.Mutex
	first   error
	errs    []error
	failure *Panic
}

// NewGroup returns a Group whose task context derives from ctx.
func NewGroup(ctx context.Context, cfg GroupConfig) *Group {
	ctx, cancel := context.WithCancelCause(ctx)
	g := &Group{ctx: ctx, cancel: cancel, sealed: make(chan struct{}), join: cfg.JoinErrors}
	if cfg.Limit > 0 {
		g.slots = make(chan struct{}, cfg.Limit)
	}
	g.wait = sync.OnceValue(g.finish)
	return g
}

// Go waits for capacity and starts fn in a goroutine. It returns [ErrClosed]
// after Wait seals the group, or the group context's cause if cancellation
// prevents admission: the first task error or [Panic] after a failure, or the
// parent's cause. The return value only describes admission. A nil fn
// panics. A task must not call Wait or submit recursively when that could
// block on its own slot.
func (g *Group) Go(fn func(context.Context) error) error {
	if fn == nil {
		panic("conc: nil group task")
	}
	if g.slots != nil {
		select {
		case <-g.sealed:
			return ErrClosed
		case <-g.ctx.Done():
			return g.admissionError()
		case g.slots <- struct{}{}:
		}
	}

	g.mu.Lock()
	err := g.admissionError()
	if err == nil {
		g.wg.Add(1)
	}
	g.mu.Unlock()
	if err != nil {
		g.releaseSlot()
		return err
	}
	go func() {
		defer g.wg.Done()
		defer g.releaseSlot()
		Run(func() error { return fn(g.ctx) }, g.record)
	}()
	return nil
}

func (g *Group) admissionError() error {
	select {
	case <-g.sealed:
		return ErrClosed
	default:
		return contextError(g.ctx)
	}
}

func (g *Group) releaseSlot() {
	if g.slots != nil {
		<-g.slots
	}
}

func (g *Group) record(err error, failure *Panic) {
	if err == nil && failure == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	firstFailure := g.first == nil && g.failure == nil
	if failure != nil {
		if g.failure == nil {
			g.failure = failure
		}
	} else {
		if g.first == nil {
			g.first = err
		}
		if g.join && (firstFailure || !g.reportsCancellation(err)) {
			g.errs = append(g.errs, err)
		}
	}
	if firstFailure {
		if failure != nil {
			err = *failure
		}
		g.cancel(err)
	}
}

// reportsCancellation reports whether err, returned after the group failed,
// only describes that failure's cancellation. The caller holds g.mu.
func (g *Group) reportsCancellation(err error) bool {
	cause := context.Cause(g.ctx)
	return cancellationOnly(err, cause)
}

// cancellationOnly reports whether an error tree contains cancellation and no
// other error. In particular, errors.Join(context.Canceled, businessError)
// must be retained by JoinErrors because it carries a business failure.
func cancellationOnly(err, cause error) bool {
	if err == nil {
		return false
	}
	if sameError(err, context.Canceled) || sameError(err, cause) {
		return true
	}
	switch err := err.(type) {
	case interface {
		error
		Unwrap() []error
	}:
		errs := err.Unwrap()
		if len(errs) == 0 {
			return errors.Is(err, context.Canceled)
		}
		for _, child := range errs {
			if !cancellationOnly(child, cause) {
				return false
			}
		}
		return true
	case interface {
		error
		Unwrap() error
	}:
		child := err.Unwrap()
		if child == nil {
			return errors.Is(err, context.Canceled)
		}
		return cancellationOnly(child, cause)
	default:
		return errors.Is(err, context.Canceled)
	}
}

func sameError(err, cause error) bool {
	if cause == nil || reflect.TypeOf(err) != reflect.TypeOf(cause) {
		return false
	}
	// A comparable type can still hold an uncomparable value, such as a
	// Panic whose Value is a slice; comparing that would panic, so check the
	// values themselves.
	return reflect.ValueOf(cause).Comparable() &&
		reflect.ValueOf(err).Comparable() && err == cause
}

// Wait seals the group and waits for every admitted task to exit. The first
// task error triggers cancellation and is returned unless JoinErrors is set.
// If there are no task errors, Wait returns the parent context's cause at
// completion, if any, even when every admitted task succeeded: the
// cancellation may have kept tasks from being admitted, and a caller that
// stopped at the first error from [Group.Go] relies on Wait to report it. A
// caller that needs to know whether all its work succeeded should count
// successful tasks itself, as [Parallel] does. If a task panicked, Wait re-panics with the first
// [Panic] after cleanup. Concurrent and later calls observe the same outcome.
func (g *Group) Wait() error {
	return g.wait()
}

func (g *Group) finish() error {
	g.mu.Lock()
	close(g.sealed)
	g.mu.Unlock()
	g.wg.Wait()
	defer g.cancel(nil)
	if g.failure != nil {
		panic(*g.failure)
	}
	if g.join && len(g.errs) > 0 {
		return errors.Join(g.errs...)
	}
	if g.first != nil {
		return g.first
	}
	return contextError(g.ctx)
}
