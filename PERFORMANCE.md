# Benchmark report

Measured on 2026-11-26 with Go 1.27.3 on an Apple M5 running macOS (`darwin/arm64`). All variants ran in the same benchmark binary with `GOMAXPROCS=4`. Each row uses the median of five runs with a minimum target duration of 300 ms per run. The time range shows the fastest and slowest samples. [Raw Go benchmark output](benchmarks/results-2026-11-26.txt).

```sh
GOWORK=off GOTOOLCHAIN=local GOMAXPROCS=4 sh benchmarks/compare.sh -count=5 -benchtime=300ms
```

The script puts `golang.org/x/sync` v0.25.0 and `github.com/sourcegraph/conc` v0.3.0 in a temporary module and imports the local checkout. The normal benchmark suite uses the standard library and the local package. [Comparison harness](benchmarks/compare.sh), [Go sync source](https://github.com/golang/sync), [Sourcegraph conc v0.3.0](https://github.com/sourcegraph/conc/releases/tag/v0.3.0).

| Workload | Implementation | Median ns/op | Range ns/op | B/op | Allocs/op | Loads/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Group | `conc.Group` | 24,860 | 24,757–26,588 | 2,200 | 73 | — |
| Group | `sync.WaitGroup` + channel | 15,987 | 15,875–16,042 | 1,688 | 68 | — |
| Group | `x/sync/errgroup` | 16,192 | 16,116–16,287 | 1,808 | 68 | — |
| Pool | `conc.Pool` | 9,214 | 9,015–9,488 | 321 | 2 | — |
| Pool | Buffered channel + workers | 9,882 | 8,584–10,094 | 0 | 0 | — |
| Pool | `sourcegraph/conc/pool` | 14,211 | 13,133–14,486 | 0 | 0 | — |
| Parallel Map | `conc.Parallel.Map` | 73,210 | 73,006–74,766 | 33,424 | 15 | — |
| Parallel Map | `sync.WaitGroup` + atomic index | 70,719 | 69,967–71,779 | 33,168 | 12 | — |
| Parallel Map | Sequential loop | 181,508 | 181,239–181,689 | 32,768 | 1 | — |
| Parallel Map | `sourcegraph/conc/iter.Mapper.MapErr` | 72,540 | 72,288–74,048 | 33,048 | 11 | — |
| Single call | `conc.Singleflight` | 428.4 | 418.3–429.7 | 256 | 4 | — |
| Single call | Goroutine + result channel | 310.5 | 306.9–312.7 | 152 | 2 | — |
| Single call | `x/sync/singleflight.DoChan` | 458.6 | 453.1–459.7 | 312 | 6 | — |
| Overlapping calls | `conc.Singleflight` | 619.1 | 603.7–630.7 | 96 | 2 | 0.3346 |
| Overlapping calls | `x/sync/singleflight.DoChan` | 586.3 | 577.3–690.6 | 232 | 4 | 0.3232 |
| Semaphore | `conc.Semaphore` | 9.87 | 9.86–9.91 | 0 | 0 | — |
| Semaphore | Buffered channel | 34.13 | 33.88–34.19 | 0 | 0 | — |
| Semaphore | `x/sync/semaphore.Weighted` | 10.68 | 10.35–11.25 | 0 | 0 | — |

## Workloads

- **Group.** One operation creates a group, starts 64 no-op tasks with at most four active, and joins them. `errgroup` also derives a context. The `WaitGroup` baseline uses a channel for capacity. The baseline omits error reporting, cancellation-aware admission and cross-goroutine panic propagation.
- **Pool.** One operation submits 64 jobs to four workers, reusing workers across operations, and waits for the batch. The channel baseline and `conc` buffer up to 16 jobs. The Sourcegraph pool uses direct handoff, which affects the scheduling of these short jobs.
- **Parallel Map.** One operation hashes 1,024 inputs of 512 bytes and writes one ordered output slice. The parallel implementations use four workers. The `WaitGroup` baseline uses the same atomic-index scheduling and checks its context between items. The Sourcegraph iterator returns callback errors but has no caller context in this API.
- **Singleflight.** The single-call cases wait on one in-flight result. The standard-library case starts a goroutine and waits with a context, without coalescing. The overlap cases use four calling goroutines with one shared key. The loader yields the processor once to give requests a chance to overlap. `loads/op` counts actual executions per request and depends on scheduler interleaving. `DoChan` uses one result channel per caller and stores values in `any`.
- **Semaphore.** One operation acquires and releases one unit of a four-unit capacity without contention. The channel baseline models unit weights. Weighted FIFO contention and cancellation are covered by the correctness tests.

These measurements describe the listed workloads. The implementations make different guarantees for admission, buffering, and abnormal completion. The timing ranges describe this run and do not establish statistical significance.
