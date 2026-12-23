package conc_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/conc"
)

const (
	benchWorkers = 4
	benchJobs    = 64
	benchQueue   = 16
)

func checkBenchmark(b *testing.B, err error) {
	if err != nil {
		b.Helper()
		b.Fatal(err)
	}
}

func BenchmarkGroup(b *testing.B) {
	b.Run("conc", func(b *testing.B) {
		ctx := b.Context()
		task := func(context.Context) error { return nil }
		for b.Loop() {
			g := conc.NewGroup(ctx, conc.GroupConfig{Limit: benchWorkers})
			for range benchJobs {
				checkBenchmark(b, g.Go(task))
			}
			checkBenchmark(b, g.Wait())
		}
	})
	b.Run("WaitGroup", func(b *testing.B) {
		for b.Loop() {
			var wg sync.WaitGroup
			slots := make(chan struct{}, benchWorkers)
			task := func() { <-slots }
			for range benchJobs {
				slots <- struct{}{}
				wg.Go(task)
			}
			wg.Wait()
		}
	})
}

func benchPool(b *testing.B, submit func(func()) error, closePool func() error) {
	b.Helper()
	var jobs sync.WaitGroup
	job := jobs.Done
	for b.Loop() {
		jobs.Add(benchJobs)
		for range benchJobs {
			checkBenchmark(b, submit(job))
		}
		jobs.Wait()
	}
	checkBenchmark(b, closePool())
}

func BenchmarkPool(b *testing.B) {
	b.Run("conc", func(b *testing.B) {
		p := conc.NewPool(benchWorkers, benchQueue)
		ctx := b.Context()
		benchPool(b, func(fn func()) error { return p.Submit(ctx, fn) }, p.Close)
	})
	b.Run("Channel", func(b *testing.B) {
		queue := make(chan func(), benchQueue)
		var workers sync.WaitGroup
		for range benchWorkers {
			workers.Go(func() {
				for job := range queue {
					job()
				}
			})
		}
		ctx := b.Context()
		benchPool(b, func(job func()) error {
			select {
			case queue <- job:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, func() error {
			close(queue)
			workers.Wait()
			return nil
		})
	})
}

var digestSink [][sha256.Size]byte

func benchInputs() [][]byte {
	inputs := make([][]byte, 1024)
	storage := make([]byte, len(inputs)*512)
	for i := range inputs {
		inputs[i] = storage[i*512 : (i+1)*512]
		inputs[i][0] = byte(i)
	}
	return inputs
}

func BenchmarkParallelMap(b *testing.B) {
	inputs := benchInputs()
	b.Run("conc", func(b *testing.B) {
		ctx := b.Context()
		p := conc.Parallel{Limit: benchWorkers}
		for b.Loop() {
			out, err := p.Map(ctx, inputs, func(_ context.Context, item []byte) ([sha256.Size]byte, error) {
				return sha256.Sum256(item), nil
			})
			checkBenchmark(b, err)
			digestSink = out
		}
	})
	b.Run("WaitGroup", func(b *testing.B) {
		ctx := b.Context()
		for b.Loop() {
			out := make([][sha256.Size]byte, len(inputs))
			var wg sync.WaitGroup
			var next atomic.Uint64
			for range benchWorkers {
				wg.Go(func() {
					for ctx.Err() == nil {
						i := next.Add(1) - 1
						if i >= uint64(len(inputs)) {
							return
						}
						out[i] = sha256.Sum256(inputs[i])
					}
				})
			}
			wg.Wait()
			digestSink = out
		}
	})
	b.Run("Loop", func(b *testing.B) {
		for b.Loop() {
			out := make([][sha256.Size]byte, len(inputs))
			for i, data := range inputs {
				out[i] = sha256.Sum256(data)
			}
			digestSink = out
		}
	})
}

func benchSingleflight(b *testing.B, call func(ctx context.Context, load func() int) (int, error)) {
	b.Helper()
	ctx := b.Context()
	load := func() int { return 42 }
	for b.Loop() {
		v, err := call(ctx, load)
		if v != 42 || err != nil {
			b.Fatalf("call = %d, %v", v, err)
		}
	}
}

func benchSingleflightOverlap(b *testing.B, call func(ctx context.Context, load func() int) (int, error)) {
	b.Helper()
	ctx := b.Context()
	var loads atomic.Uint64
	load := func() int {
		loads.Add(1)
		runtime.Gosched() // make request overlap measurable without a timer
		return 42
	}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v, err := call(ctx, load)
			if v != 42 || err != nil {
				b.Errorf("call = %d, %v", v, err)
				return
			}
		}
	})
	b.ReportMetric(float64(loads.Load())/float64(b.N), "loads/op")
}

func BenchmarkSingleflight(b *testing.B) {
	b.Run("conc", func(b *testing.B) {
		var s conc.Singleflight[string, int]
		benchSingleflight(b, func(ctx context.Context, load func() int) (int, error) {
			return s.Do(ctx, "shared", func(context.Context) (int, error) { return load(), nil })
		})
	})
	b.Run("Channel", func(b *testing.B) {
		benchSingleflight(b, func(ctx context.Context, load func() int) (int, error) {
			result := make(chan int, 1)
			go func() { result <- load() }()
			select {
			case v := <-result:
				return v, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	})
}

func BenchmarkSingleflightOverlap(b *testing.B) {
	var s conc.Singleflight[string, int]
	benchSingleflightOverlap(b, func(ctx context.Context, load func() int) (int, error) {
		return s.Do(ctx, "shared", func(context.Context) (int, error) { return load(), nil })
	})
}

func BenchmarkSemaphore(b *testing.B) {
	b.Run("conc", func(b *testing.B) {
		s := conc.NewSemaphore(benchWorkers)
		ctx := b.Context()
		for b.Loop() {
			checkBenchmark(b, s.Acquire(ctx, 1))
			s.Release(1)
		}
	})
	b.Run("Channel", func(b *testing.B) {
		s := make(chan struct{}, benchWorkers)
		ctx := b.Context()
		for b.Loop() {
			select {
			case s <- struct{}{}:
			case <-ctx.Done():
				b.Fatal(ctx.Err())
			}
			<-s
		}
	})
}

func BenchmarkBufferPool(b *testing.B) {
	b.Run("Get+Put", func(b *testing.B) {
		var p conc.BufferPool
		b.ReportAllocs()
		for b.Loop() {
			p.Put(p.Get(conc.CopyBufferSize))
		}
	})
	b.Run("Slices", func(b *testing.B) {
		var p conc.BufferPool
		s := p.Slices(conc.CopyBufferSize)
		b.ReportAllocs()
		for b.Loop() {
			s.Put(s.Get())
		}
	})
	b.Run("make", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sinkBuffer = make([]byte, conc.CopyBufferSize)
		}
	})
	b.Run("Parallel", func(b *testing.B) {
		var p conc.BufferPool
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				p.Put(p.Get(conc.CopyBufferSize))
			}
		})
	})
}

var sinkBuffer []byte

// benchCopy copies 64 KiB through wrappers that hide WriterTo and ReaderFrom,
// so the copy loop uses its buffer as a proxy body copy does.
func benchCopy(b *testing.B, copyFn func(io.Writer, io.Reader) (int64, error)) {
	b.Helper()
	payload := bytes.Repeat([]byte("x"), 64<<10)
	src := bytes.NewReader(payload)
	var dst io.Writer = struct{ io.Writer }{io.Discard}
	var r io.Reader = struct{ io.Reader }{src}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		src.Reset(payload)
		if _, err := copyFn(dst, r); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBufferCopy(b *testing.B) {
	b.Run("conc", func(b *testing.B) {
		var p conc.BufferPool
		benchCopy(b, p.Copy)
	})
	b.Run("io.Copy", func(b *testing.B) { benchCopy(b, io.Copy) })
}

// BenchmarkCoalesce measures one notification to the call it causes.
func BenchmarkCoalesce(b *testing.B) {
	for _, bm := range []struct {
		name string
		d    time.Duration
	}{{"immediate", 0}, {"delayed", 1}} {
		b.Run(bm.name, func(b *testing.B) {
			ctx, cancel := context.WithCancel(b.Context())
			ready, called, done := make(chan func(), 1), make(chan struct{}, 1), make(chan struct{})
			go func() {
				defer close(done)
				conc.Coalesce(ctx, bm.d, func() error { called <- struct{}{}; return nil }, func(error) {},
					func(ctx context.Context, notify func()) error { ready <- notify; <-ctx.Done(); return nil })
			}()
			notify := <-ready
			b.ReportAllocs()
			for b.Loop() {
				notify()
				<-called
			}
			cancel()
			<-done
		})
	}
}
