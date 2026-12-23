// Package conc provides bounded concurrent execution and resource control
// for Go 1.27 and later.
//
// Use [Group] for a finite set of tasks, [Pool] for a stream of jobs, and
// [Parallel] for ordered, eager slice operations. [Singleflight] coalesces
// in-flight calls by key. [Semaphore] limits access to a weighted resource.
// [BufferPool] recycles size-classed byte buffers for copy loops and scratch
// space without allocating. [Run] lets other packages publish an outcome to
// waiters however their own asynchronous work ends. [Protect] turns a panic
// into an error, and [Bounded] stops waiting for a call that overruns its
// deadline. [Coalesce] turns bursts of notifications into single calls, such
// as reloads.
//
// Cancellation is cooperative. A context can end a wait or signal a running
// callback, and the callback controls when it returns. Errors from an ended
// context are reported as [context.Cause], which is [context.Canceled] or
// [context.DeadlineExceeded] unless the canceler supplied a cause. Task panics are
// propagated as [Panic] values with their original stack. A task that calls
// [runtime.Goexit] is reported as [ErrGoexit].
package conc
