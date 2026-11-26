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
// The caller is responsible for synchronizing access to mutable data in Value.
type Panic struct {
	// Value is the original argument passed to panic.
	Value any
	// Stack is the stack trace captured in the task goroutine.
	Stack string
}

// Error formats the original panic value and stack.
func (p Panic) Error() string {
	return fmt.Sprintf("conc: task panicked: %v\n%s", p.Value, p.Stack)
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
	// Returning from the inner function after recover distinguishes a panic
	// (including legacy panic(nil)) from Goexit, which continues unwinding.
	var err error
	var failure *Panic
	returned, recovered := false, false
	defer func() {
		if !returned && !recovered {
			finish(ErrGoexit, nil)
			return
		}
		finish(err, failure)
	}()
	func() {
		defer func() {
			if !returned {
				failure = &Panic{Value: recover(), Stack: string(debug.Stack())}
			}
		}()
		err = fn()
		returned = true
	}()
	recovered = !returned
}
