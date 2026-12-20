package conc

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
)

// ErrClosed reports that a Group or Pool no longer accepts submissions.
var ErrClosed = errors.New("conc: closed")

// ErrGoexit reports that a callback exited its goroutine via [runtime.Goexit].
var ErrGoexit = errors.New("conc: task called runtime.Goexit")

// contextError returns nil while ctx is live and its cause once it ends. A
// context canceled without an explicit cause reports [context.Canceled] or
// [context.DeadlineExceeded], as ctx.Err would.
func contextError(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	return context.Cause(ctx)
}

// Panic is the value re-panicked by a caller observing a task panic. Value
// holds the original panic value and Stack is the original goroutine's stack.
// When Value is an error, [errors.Is] and [errors.As] see it through Unwrap.
// The caller is responsible for synchronizing access to mutable data in Value.
//
// Group, Pool, Parallel and Singleflight re-panic with, and Group reports as
// its cancellation cause, a Panic value, while [Protect] and [Bounded] return
// a *Panic. Code that inspects both should match either form, for example
// with [errors.AsType] for Panic and for *Panic.
type Panic struct {
	// Value is the original argument passed to panic.
	Value any
	// Stack is the stack captured in the goroutine that panicked.
	Stack string
}

// Error formats the original panic value and stack. The stack is part of the
// text because the runtime prints only Error for an unrecovered panic: a
// crash then shows where the task panicked, not just where it was re-panicked.
// Because the text includes the stack, do not send it to untrusted clients;
// report a generic message and log Error instead.
func (p Panic) Error() string {
	return fmt.Sprintf("conc: task panicked: %v\n%s", p.Value, p.Stack)
}

// Unwrap returns Value if it is an error, or nil.
func (p Panic) Unwrap() error {
	err, _ := p.Value.(error)
	return err
}

// Run calls fn in the calling goroutine and then calls finish exactly once,
// however fn ends. It is the building block for code that must publish an
// outcome to other goroutines, such as waking every caller waiting on a
// result, even when the work does not return normally.
//
// finish receives fn's error when fn returns. When fn panics, the panic is
// recovered and finish receives a [Panic] with the original value and stack;
// finish decides whether to re-panic, hand the Panic to waiters, or both.
// When fn calls [runtime.Goexit], finish receives [ErrGoexit] and the
// goroutine continues to exit after finish returns. A nil fn or finish
// panics.
func Run(fn func() error, finish func(err error, p *Panic)) {
	if fn == nil || finish == nil {
		panic("conc: nil Run callback")
	}
	// protect returns after a panic (including legacy panic(nil)) but not
	// after Goexit, which keeps unwinding through this deferred call.
	returned := false
	defer func() {
		if !returned {
			finish(ErrGoexit, nil)
		}
	}()
	failure, err := protect(fn)
	returned = true
	finish(err, failure)
}

// Protect calls fn in the calling goroutine and returns its error, or a
// *[Panic] with the panic value and the stack of the panicking goroutine if
// fn panics. A panic value that is an error stays reachable through the
// returned error with [errors.Is] and [errors.As].
//
// Protect cannot stop [runtime.Goexit]: when fn calls it, Protect does not
// return and the goroutine keeps exiting, running its deferred calls. Use
// [Run] to observe Goexit as [ErrGoexit], or [Bounded], which runs fn in a
// goroutine of its own and returns ErrGoexit. A nil fn panics.
func Protect(fn func() error) error {
	if fn == nil {
		panic("conc: nil Protect callback")
	}
	failure, err := protect(fn)
	if failure != nil {
		return failure
	}
	return err
}

// protect calls fn and recovers a panic into a Panic. It does not return
// when fn calls runtime.Goexit.
func protect(fn func() error) (failure *Panic, err error) {
	returned := false
	defer func() {
		if !returned {
			// recover returns nil during Goexit; the caller never sees this
			// Panic because Goexit keeps unwinding past protect.
			failure = &Panic{Value: recover(), Stack: string(debug.Stack())}
		}
	}()
	err = fn()
	returned = true
	return nil, err
}
