<img align="right" src="https://images.luminyra.dev/luminyra/github/conc/logo-v5.webp" alt="Three shuttles passing under a wooden bar in parallel grooves." width="96" height="96">

# conc

## Introduction

`conc` provides bounded concurrent execution and resource control, including pooled byte buffers, for Go 1.27 and later. It uses ordinary functions, contexts and errors, with the standard library as its only dependency.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/conc/cover.webp" alt="A tabletop dispatch fixture meters work with a brass admission bar and parallel tracks." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it)
- [Install](#install)
- [Getting started](#getting-started)
- [Common tasks](#common-tasks)
- [How it works](#how-it-works)
- [Performance](#performance)
- [API at a glance](#api-at-a-glance)
- [Versioning](#versioning)
- [Contributing](#contributing)

## When to use it

| Use | When |
| --- | --- |
| `Group` | A finite set of tasks shares cancellation, a concurrency limit or error handling. |
| `Pool` | Jobs arrive over time and a fixed set of workers needs a bounded queue. |
| `Parallel` | Processing an in-memory slice can benefit from a bounded number of workers. |
| `Singleflight` | Concurrent requests for the same key can share the result of one in-flight call. |
| `Semaphore` | Concurrent operations consume different amounts of a shared resource. |
| `BufferPool` | Hot paths such as proxy body copies need byte buffers without allocating one per request. |
| `Run` | Your own asynchronous code must publish an outcome to waiters even if the work panics or calls `runtime.Goexit`. |
| `Protect` | A callback you do not control, such as a plugin hook or an adapter, must report a panic as an error instead of crashing the caller. |
| `Bounded` | A call that may ignore cancellation, such as closing a resource or calling a remote cache, must not hold up its caller past a deadline. |
| `Coalesce` | A burst of notifications, such as a file or a configuration that changes, should cause one call that reads the latest state. |

Use `sync.WaitGroup` to join goroutines that just need to finish, a buffered channel for a simple unit-weight limit, and `sync.Once` or `sync.OnceValue` for permanent initialization. A loop is usually cheaper for small per-item computations.

## Install

Requires Go 1.27 or later. Install with this command.

```sh
go get github.com/luminyra/conc
```

From the source checkout, run the examples with `make examples`.

## Getting started

Refresh inventory for several SKUs concurrently. The group limits the number of active refreshes and cancels the remaining work when one fails.

```go
func refreshInventory(ctx context.Context, skus []string, refresh func(context.Context, string) error) error {
    g := conc.NewGroup(ctx, conc.GroupConfig{Limit: 4})
    for _, sku := range skus {
        if err := g.Go(func(ctx context.Context) error { return refresh(ctx, sku) }); err != nil {
            break
        }
    }
    return g.Wait()
}
```

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/conc/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/conc/demo.webp" alt="With a group limit of four, tasks A through D run and the submission for E blocks. After B finishes, E starts in the freed slot." width="760"></a>
</p>

## Common tasks

- **Process incoming shipments.** Create a `Pool`, use `Submit` for backpressure or `TrySubmit` to handle a full queue immediately, and call `Close` during shutdown. See [`ExamplePool`](example_test.go).
- **Transform a slice of SKUs.** Use `Parallel.Map` for a new element type, `ForEach` for side effects, or `Filter` for a subsequence with the same named slice type. Use `slices.Collect` to collect a finite `iter.Seq` before processing it. For a finite `iter.Seq2`, collect or project the pairs with a loop. See [`ExampleParallel_Map`](example_test.go).
- **Share a customer lookup across requests.** Keep a `Singleflight` per lookup domain. Use each request's context to wait, and give the instance a service-lifetime context if shutdown should signal shared work. See [`ExampleSingleflight`](example_test.go).
- **Copy proxy bodies with pooled buffers.** Keep one `BufferPool` per process. Call `Copy` instead of `io.Copy`, or pass `Slices(conc.CopyBufferSize)` as the `BufferPool` of an `httputil.ReverseProxy`. For scratch space, call `Get(n)` and `Put` the same pointer when done. See [`ExampleBufferPool`](example_test.go).
- **Publish a result however the work ends.** Wrap the work in `Run` and wake every waiter in its `finish` callback. `finish` runs once whether the work returns, panics or calls `runtime.Goexit`, and decides what to do with a `Panic`.
- **Contain a panicking hook.** Call it through `Protect`, which returns its error or a `*Panic` with the value and stack. See [`ExampleProtect`](example_test.go).
- **Close a resource within a grace period.** Call the close through `Bounded(ctx, d, fn)`. It returns when `fn` does or when the context, bounded further by `d`, ends, leaving a stuck `fn` running in the background with its context canceled. See [`ExampleBounded`](example_test.go).
- **Reload when something changes.** Pass `Coalesce` the reload and the triggers that announce changes. It merges the notifications that arrive within a delay into one call, never overlaps calls, and returns once its context has ended and the triggers have stopped. See [`ExampleCoalesce`](example_test.go).
- **Reserve capacity for payment calls.** Call `Acquire`, then `defer Release` with the same weight. Use `TryAcquire` when a busy resource should cause immediate rejection. See [`ExampleSemaphore`](example_test.go).

## How it works

- **Group.** `Go` blocks for capacity when a positive limit is set; zero or a negative limit means unlimited. A successful submission starts a goroutine and returns before the task finishes. `Wait` seals the group, wakes blocked submitters with `ErrClosed`, waits for every admitted task and releases the derived context. The first task failure triggers cancellation. `Wait` returns the first task error, or an `errors.Join` of the task errors with `JoinErrors`. After the first failure, joined errors omit peers that only report the group's cancellation, either an error matching `context.Canceled` or the cause itself. Without task errors, it reports the parent's cancellation cause observed at completion, even if every admitted task succeeded, because the cancellation may have kept tasks from being admitted; count successes yourself, as `Parallel` does, when you need to know that all the work was done. Once a task fails, `Go` rejects new submissions with that task's error. The callback can call `context.Cause(ctx)` for the reason the group ended. Create a fresh group for a new batch.
- **Pool.** `NewPool` starts a fixed number of workers with a bounded queue, and panics unless both sizes are positive. `Submit` uses its context to wait for admission. After acceptance, the job runs even if that context ends. Capture a separate execution context when a job needs one. `TrySubmit` reports `ErrFull` when the queue is full. `Close` seals the queue, rejects new and blocked submissions with `ErrClosed`, drains all accepted jobs, and joins the workers. `CloseContext` does the same but stops waiting when its context ends, returning the context's cause while the workers keep draining in the background; call it again to wait for the outcome. Submitter fairness and job completion order are unspecified. A job that panics or calls `runtime.Goexit` fails the pool the way a failed task fails a group: new and blocked submissions are rejected with `ErrPoolPanic` or `ErrGoexit`, accepted jobs still drain, and `Close` re-panics or returns `ErrGoexit`. A worker that called `runtime.Goexit` is replaced.
- **Parallel.** Each call uses at most the smaller of the input length and the limit. A zero or negative limit uses the current `runtime.GOMAXPROCS(0)`. `Map` and `Filter` return results in input order, while callbacks may execute in any order. On failure these methods return a nil slice after the started callbacks finish. Side effects from callbacks that ran remain visible. A cancellation racing with a worker taking its next item can leave that callback in flight. Once every callback has succeeded, the operation succeeds even if the context ended afterwards.
- **Singleflight.** Only the first callback for a key runs until its result is published. Other keys can run independently. The zero value uses `context.Background()` for shared work. With `NewSingleflight`, the owner context is passed unchanged to the callback and stops new work once it ends. Each request context controls only its own wait, and a canceled first caller does not interrupt other callers. Work continues even when all waiters leave. Results are published once and removed from the in-flight map, so a later call runs anew. Keys must be comparable to themselves. Use a key that captures all dimensions of the shared request, and synchronize access to mutable values returned to several callers.
- **Semaphore.** Requests consume a positive weight no greater than capacity. Queued waiters acquire in order of arrival at the queue. A heavy request at the head can keep smaller requests waiting while some units are free. Cancellation removes the request if a grant has not won the race. Always release after a successful acquisition, even if the context has ended. Release panics for nonpositive or excessive weight. Counts are global, so each caller tracks its own holdings and balances its releases.

- **BufferPool.** Buffers live in power-of-two size classes from 512 B (`MinBufferSize`) to 1 MiB (`MaxBufferSize`), one `sync.Pool` per class. `Get(n)` returns a buffer of length `n` from the smallest class that fits, so its capacity is at least `n`; contents are not zeroed. A request above 1 MiB is allocated exactly and dropped by `Put`, so a rare large body never pins memory. `Put` files a buffer under the largest class its capacity covers and drops buffers under 512 B. The pools hold `*[]byte`, so `Get` and `Put` do not allocate once warm. `Slices(n)` adapts the pool to APIs that pass plain slices, such as `httputil.BufferPool`; it keeps a second pool of empty `*[]byte` headers so its `Get` and `Put` also stay allocation-free. `Copy` behaves like `io.Copy` with a pooled 32 KiB buffer, and like `io.CopyBuffer` it skips the buffer when the source implements `io.WriterTo` or the destination `io.ReaderFrom`. The garbage collector releases idle buffers, so the pool caps nothing; it only avoids repeated allocation. Never use a buffer after `Put`, and do not `Put` a buffer twice.
- **Coalesce.** Each trigger runs in a goroutine of its own and calls `notify`, which never blocks. The first notification starts the delay, and `fn` runs once when it is over, so a steady stream of notifications cannot put `fn` off for ever; without a positive delay `fn` runs at once. A notification that arrives while `fn` runs causes one more call. An error of `fn` or of a trigger goes to `report`: a failed `fn` runs again at the next notification, and a failed trigger leaves the others running. When the context ends, no further call starts, even with a notification pending, and `Coalesce` waits for a running `fn` and for every trigger, so a trigger that ignores its context holds it up. A panic in a trigger is not recovered. `Coalesce` does not call `fn` before the first notification; load the initial state yourself, or let a trigger notify when it starts.

Wherever a context ending stops a wait or admission, the error is `context.Cause` of that context. It is `context.Canceled` or `context.DeadlineExceeded` unless the canceler supplied a cause through `WithCancelCause` or a related function, so `errors.Is` checks for those values keep working for plain cancellation.

All methods on a constructed Group, Pool or Semaphore, and on a zero or constructed Singleflight, are safe for concurrent use. Do not copy these values after initialization or first use. A Parallel configuration can be shared as a value. User callbacks run outside the library's locks. They control when they finish, so a callback that ignores cancellation can keep its group, pool or parallel operation waiting. A task must avoid waiting for its own group or pool, and a flight callback must avoid joining itself.

`Wait`, `Close` and the `Parallel` methods re-panic with the first `Panic` after joining workers. `Panic.Value` holds the original value and `Panic.Stack` holds the original goroutine's stack. `Panic.Error` prints both, so an unrecovered `Panic` crashes with the task's stack, and a value that is an `error` stays reachable with `errors.Is` and `errors.As`. Because that text includes the stack, log it rather than returning it to untrusted clients. These re-panics, and a Group's cancellation cause, use the `Panic` value, while `Protect` and `Bounded` return a `*Panic` and `Run` passes one to `finish`, so code inspecting both should match either form. In a Singleflight, waiting callers receive the panic. If every waiter has already left, the worker itself re-panics, which crashes the program, unless `OnOrphanPanic` is set to receive the panic instead. Set it in servers, where a client disconnecting before a panicking load finishes is common. `runtime.Goexit` is reported as `ErrGoexit` using the same error path as a failed task. For Group and Pool, a failure also stops admission right away, so `Go` and `Submit` report it before `Wait` or `Close` does.

`coll` can prepare finite inputs for `Parallel` and process the results synchronously. Use `memo` when results need to persist after the call completes. For a concurrency limit on a dependency call, use `resil.Bulkhead`, which is built on `Semaphore` and composes with retries and breakers. `memo` uses `Run` to finish its batch loads and `Semaphore` for `MaxConcurrentLoads`, and `rx` uses `Run` to carry panics from stream goroutines to the consumer. `conf`, `vane`, `comb` and `glot` reload through `Coalesce`.

## Performance

Measured on an Apple M5 with Go 1.27.3 and `GOMAXPROCS=4`, taking the median of five runs. A group of 64 no-op tasks took 24.9 µs. A steady pool batch of 64 jobs took 9.21 µs. Mapping 1,024 SHA-256 inputs took 73.2 µs with four workers and 181.5 µs in a sequential loop. One uncontended Singleflight call took 428 ns. One uncontended semaphore acquire and release took 9.87 ns with zero allocations. A `BufferPool` `Get` and `Put` of a 32 KiB buffer took 7.3 ns, 14.9 ns through `Slices`, and 2.0 ns per operation across four goroutines, all with zero allocations, against 1.49 µs and 32 KiB for `make`. Copying 64 KiB through reader and writer wrappers that hide `WriterTo` and `ReaderFrom` took 1.06 µs and zero allocations with `Copy`, against 2.17 µs and 32 KiB with `io.Copy`.

Run `make bench` for the standard-library comparisons. Run `sh benchmarks/compare.sh -count=5 -benchtime=300ms` for the published library comparisons in a temporary module. See the [performance report](PERFORMANCE.md) for results, pinned versions and workload details.

## API at a glance

| API | Purpose |
| --- | --- |
| `NewGroup(ctx, cfg)` → `*Group` | Create a finite group with an optional limit and error aggregation. |
| `Group.Go(fn)`, `Group.Wait()` | Admit a callback and join the sealed group. |
| `NewPool(workers, capacity)` → `*Pool` | Start a persistent pool with a bounded queue; panics on nonpositive sizes. |
| `Pool.Submit(ctx, fn)`, `Pool.TrySubmit(fn)` | Submit a job, with or without waiting for space. |
| `Pool.Pending()`, `Pool.IsClosed()`, `Pool.Close()`, `Pool.CloseContext(ctx)` | Inspect queue and admission state, or seal and drain the pool, optionally with a deadline. |
| `Parallel.Map`, `Parallel.ForEach`, `Parallel.Filter` | Execute typed slice operations with bounded concurrency. |
| `NewSingleflight[K, V](workCtx)`, `Singleflight.Do(ctx, key, fn)` | Set the shared work context and coalesce concurrent calls by key. |
| `Singleflight.OnOrphanPanic` | Receive the panic of a callback nobody waits for instead of crashing. |
| `NewSemaphore(capacity)` → `*Semaphore` | Create a fixed weighted capacity; panics on nonpositive capacity. |
| `Semaphore.Acquire(ctx, n)`, `Semaphore.TryAcquire(n)`, `Semaphore.Release(n)` | Acquire and return resource units. |
| `BufferPool.Get(n)` → `*[]byte`, `BufferPool.Put(b)` | Borrow and return a size-classed byte buffer without allocating. |
| `BufferPool.Copy(dst, src)` | Copy like `io.Copy` with a pooled `CopyBufferSize` buffer. |
| `BufferPool.Slices(n)` → `*SlicePool` | Adapt the pool to plain-slice `Get() []byte` and `Put([]byte)`, satisfying `httputil.BufferPool`. |
| `MinBufferSize`, `MaxBufferSize`, `CopyBufferSize` | Size class bounds and the copy buffer size. |
| `Run(fn, finish)` | Call `fn` and then `finish` exactly once, with its error, a recovered `Panic`, or `ErrGoexit`. |
| `Protect(fn)` → `error` | Call `fn` and return its error, or a `*Panic` if it panics. Goexit still exits the goroutine. |
| `Bounded(ctx, d, fn)` → `(T, error)` | Run `fn` in a goroutine and wait at most until `ctx` ends or `d` elapses; a panic is a `*Panic`, Goexit is `ErrGoexit`. |
| `Coalesce(ctx, d, fn, report, triggers...)` | Run `fn` once for the notifications that the triggers send within `d`, until `ctx` ends; errors go to `report`. |
| `Panic`, `ErrClosed`, `ErrFull`, `ErrGoexit`, `ErrInvalidWeight` | Inspect asynchronous panics and execution or admission errors. |

## Versioning

The project follows semantic versioning. See the [changelog](CHANGELOG.md) for changes.

## Contributing

Use `make check`, `make fix` and `make examples` before submitting changes. The standard coverage gate is 95% of the library package. See the [Luminyra contribution guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md).
