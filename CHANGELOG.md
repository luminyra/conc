# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.1] - 2026-12-30

Released as `v0.6.1`.

### Fixed

- Preserve business errors joined with cancellation errors when concurrent work stops.

## [0.6.0] - 2026-12-23

Released as `v0.6.0`.

### Added

- `Coalesce(ctx, d, fn, report, triggers...)` runs `fn` after its triggers notify, once for all notifications that arrive within `d`, until `ctx` ends, and then waits for the triggers. Errors of `fn` and of triggers go to `report`. It replaces the reload loops that conf, vane, comb and glot each had.

## [0.5.1] - 2026-12-20

Released as `v0.5.1`.

### Fixed

- A `JoinErrors` group no longer crashes when a task panics with an uncomparable value, such as a slice, and a peer returns `context.Cause(ctx)`. The cancellation check now compares values only when both are comparable, and the group's lock is released even if recording panics.

### Changed

- Documented that `Panic.Error` includes the stack and should not reach untrusted clients, and which APIs produce a `Panic` value and which a `*Panic`.

## [0.5.0] - 2026-12-18

Released as `v0.5.0`.

### Added

- `Protect(fn func() error) error` calls `fn` and returns its error, or a `*Panic` with the panic value and stack when it panics, for the callers that used to write their own recover. `runtime.Goexit` keeps exiting the goroutine, as with `Run`.
- `Bounded[T](ctx, d, fn) (T, error)` runs `fn` in a goroutine with a context bounded by `ctx` and, when positive, `d`, and returns its result or, once that context ends, its cause, leaving a `fn` that ignores cancellation to finish in the background. A result ready when the context ends wins; a panic is returned as a `*Panic` and Goexit as `ErrGoexit`. `fn` is started even when `ctx` has already ended.

### Changed

- `Run` recovers panics through the same code as `Protect`; behavior is unchanged.

## [0.4.0] - 2026-12-15

Released as `v0.4.0`.

- Cancel failed groups before reopening admission. Pool submissions report ErrPoolPanic without a stack, while Close still re-panics.

## [0.3.0] - 2026-12-14

Released as `v0.3.0`.

### Added

- `BufferPool` recycles byte buffers in power-of-two size classes from 512 B to 1 MiB, one `sync.Pool` of `*[]byte` per class, so `Get` and `Put` do not allocate once warm. Larger buffers are allocated exactly and not retained.
- `BufferPool.Copy` copies like `io.Copy` with a pooled 32 KiB buffer.
- `BufferPool.Slices` returns a `SlicePool` whose `Get() []byte` and `Put([]byte)` satisfy `httputil.BufferPool` without allocating, for `httputil.ReverseProxy`.

## [0.2.0] - 2026-12-14

Released as `v0.2.0`.

### Added

- `Panic.Unwrap` returns the panic value when it is an error, so `errors.Is` and `errors.As` reach the cause.
- `Pool.CloseContext` bounds the wait of `Close` with a context: when the context ends it returns the context's cause, and the pool stays sealed while its workers keep draining.
- `Singleflight.OnOrphanPanic`, when set, receives the panic of a callback that every caller had stopped waiting for, instead of the worker re-panicking and crashing the program. The default is unchanged.

### Changed

- The documentation of `Group.Wait` explains why it reports the parent's cancellation even when every admitted task succeeded.

## [0.1.0] - 2026-11-26

### Added

- `Group` for finite tasks with context cancellation, optional concurrency limits, and first-error or joined-error handling.
- `Pool` with reusable workers, a bounded queue, cancellable submission and graceful draining.
- `Parallel.Map`, `Parallel.ForEach` and `Parallel.Filter` for eager bounded slice processing.
- Typed `Singleflight` with independent waiter cancellation and an owner-controlled work context.
- FIFO weighted `Semaphore` with cancellable and immediate acquisition.
- `Run` calls a function and then a finish callback exactly once, reporting its error, a recovered `Panic` or `ErrGoexit`, so code outside the package can wake its waiters however its work ends.
- Context errors are reported as `context.Cause`, so a cause set with `WithCancelCause`, `WithTimeoutCause` or a failed group task reaches the caller of `Group.Go`, `Group.Wait`, `Parallel`, `Pool.Submit`, `Semaphore.Acquire` and `Singleflight.Do`.
- Constructors return only the value. A zero or negative `GroupConfig.Limit` means unlimited and a zero or negative `Parallel.Limit` uses GOMAXPROCS; `NewPool` and `NewSemaphore` panic on nonpositive sizes.
- With `JoinErrors`, errors from peers that only report the group's cancellation are omitted after the first failure.
- A job that panics or calls `runtime.Goexit` stops the pool from accepting submissions, which then report the failure; accepted jobs still drain.
- `Parallel` operations succeed once every callback has succeeded, even if the context ends afterwards.
- Runnable GoDoc examples, standalone example programs, benchmarks, and the shared Go 1.27 CI checks.
