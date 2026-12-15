package conc

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestPoolBackpressureAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1, 1)
		started, release := make(chan struct{}), make(chan struct{})
		checkError(t, p.Submit(t.Context(), func() { close(started); <-release }), nil)
		<-started
		var ran atomic.Int32
		job := func() { ran.Add(1) }
		checkError(t, p.TrySubmit(job), nil)
		checkError(t, p.TrySubmit(job), ErrFull)
		if p.Pending() != 1 || p.IsClosed() {
			t.Error("expected one pending job in an open pool")
		}
		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		submitted := make(chan error, 1)
		go func() { canceled <- p.Submit(ctx, job) }()
		go func() { submitted <- p.Submit(t.Context(), job) }()
		synctest.Wait()
		if len(canceled) != 0 || len(submitted) != 0 {
			t.Error("submission returned before space or cancellation")
		}
		cancel()
		checkError(t, <-canceled, context.Canceled)
		close(release)
		checkError(t, <-submitted, nil)
		checkError(t, p.Close(), nil)
		if ran.Load() != 2 || p.Pending() != 0 || !p.IsClosed() {
			t.Errorf("closed=%t pending=%d executed=%d", p.IsClosed(), p.Pending(), ran.Load())
		}
	})
}

func TestPoolCloseWakesSubmittersAndDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(2, 2)
		started, release := make(chan struct{}, 4), make(chan struct{})
		job := func() { started <- struct{}{}; <-release }
		for range 4 {
			checkError(t, p.Submit(t.Context(), job), nil)
		}
		synctest.Wait()
		if len(started) != 2 || p.Pending() != 2 {
			t.Errorf("active=%d pending=%d", len(started), p.Pending())
		}
		blocked, closed := make(chan error, 3), make(chan error, 3)
		for range 3 {
			go func() { blocked <- p.Submit(t.Context(), job) }()
		}
		synctest.Wait()
		for range 3 {
			go func() { closed <- p.Close() }()
		}
		for range 3 {
			checkError(t, <-blocked, ErrClosed)
		}
		if len(closed) != 0 {
			t.Error("Close returned before draining")
		}
		checkError(t, p.TrySubmit(job), ErrClosed)
		close(release)
		for range 3 {
			checkError(t, <-closed, nil)
		}
		if len(started) != 4 {
			t.Errorf("ran %d jobs, want 4", len(started))
		}
	})
}

func TestPoolFailureStopsAdmissionAndDrains(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := NewPool(1, 1)
				fail := make(chan struct{})
				checkError(t, p.Submit(t.Context(), func() {
					<-fail
					if mode == "panic" {
						panic("pool failure")
					}
					runtime.Goexit()
				}), nil)
				synctest.Wait()
				var ran bool
				checkError(t, p.Submit(t.Context(), func() { ran = true }), nil)
				blocked := make(chan error, 1)
				go func() { blocked <- p.Submit(t.Context(), func() { t.Error("job admitted after failure") }) }()
				synctest.Wait()
				close(fail)
				synctest.Wait()

				checkFailure := func(err error) {
					t.Helper()
					if mode == "panic" {
						checkError(t, err, ErrPoolPanic)
					} else {
						checkError(t, err, ErrGoexit)
					}
				}
				checkFailure(<-blocked)
				checkFailure(p.Submit(t.Context(), func() {}))
				checkFailure(p.TrySubmit(func() {}))
				if !p.IsClosed() {
					t.Error("IsClosed = false after a failure")
				}
				if !ran {
					t.Error("accepted job did not run after the failure")
				}
				for range 2 {
					if mode == "panic" {
						checkPanic(t, catch(func() { _ = p.Close() }), "pool failure", "TestPoolFailureStopsAdmissionAndDrains")
					} else {
						checkError(t, p.Close(), ErrGoexit)
					}
				}
				checkError(t, p.Submit(t.Context(), func() {}), ErrClosed)
			})
		})
	}
}

func TestPoolValidation(t *testing.T) {
	for _, cfg := range [][2]int{{0, 1}, {1, 0}, {1, -1}} {
		if catch(func() { NewPool(cfg[0], cfg[1]) }) == nil {
			t.Errorf("accepted invalid configuration %v", cfg)
		}
	}
	p := NewPool(1, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	checkError(t, p.Submit(ctx, func() { t.Error("canceled job ran") }), context.Canceled)
	if catch(func() { _ = p.Submit(t.Context(), nil) }) == nil || catch(func() { _ = p.TrySubmit(nil) }) == nil {
		t.Error("nil job did not panic")
	}
	checkError(t, p.Close(), nil)
}

func TestPoolSubmitRacesWithClose(t *testing.T) {
	p := NewPool(4, 4)
	const size = 40
	var wg sync.WaitGroup
	var accepted, executed atomic.Int32
	start := make(chan struct{})
	for i := range size {
		wg.Go(func() {
			<-start
			job := func() { executed.Add(1) }
			var err error
			if i%2 == 0 {
				err = p.Submit(t.Context(), job)
			} else {
				err = p.TrySubmit(job)
			}
			switch err {
			case nil:
				accepted.Add(1)
			case ErrClosed, ErrFull:
			default:
				t.Errorf("submission failed with %v", err)
			}
		})
	}
	close(start)
	checkError(t, p.Close(), nil)
	wg.Wait()
	if accepted.Load() != executed.Load() {
		t.Errorf("accepted %d, executed %d", accepted.Load(), executed.Load())
	}
}

func TestPoolSubmitReportsCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1, 1)
		release := make(chan struct{})
		checkError(t, p.Submit(t.Context(), func() { <-release }), nil)
		synctest.Wait()
		checkError(t, p.Submit(t.Context(), func() {}), nil)
		cause := errors.New("request abandoned")
		ctx, cancel := context.WithCancelCause(t.Context())
		blocked := make(chan error, 1)
		go func() { blocked <- p.Submit(ctx, func() { t.Error("canceled job ran") }) }()
		synctest.Wait()
		cancel(cause)
		checkError(t, <-blocked, cause)
		checkError(t, p.Submit(ctx, func() { t.Error("canceled job ran") }), cause)
		close(release)
		checkError(t, p.Close(), nil)
	})
}

func TestPoolCloseContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1, 2)
		release := make(chan struct{})
		var ran atomic.Int32
		checkError(t, p.Submit(t.Context(), func() { <-release; ran.Add(1) }), nil)
		checkError(t, p.Submit(t.Context(), func() { ran.Add(1) }), nil)

		ctx, cancel := context.WithCancelCause(t.Context())
		stuck := errors.New("shutdown deadline")
		closed := make(chan error, 1)
		go func() { closed <- p.CloseContext(ctx) }()
		synctest.Wait()
		if len(closed) != 0 || !p.IsClosed() {
			t.Fatal("CloseContext must seal the pool and wait for the stuck job")
		}
		cancel(stuck)
		checkError(t, <-closed, stuck)
		checkError(t, p.Submit(t.Context(), func() {}), ErrClosed)

		// The workers keep draining after the deadline, and a later call
		// waits again and reports the outcome.
		close(release)
		checkError(t, p.CloseContext(t.Context()), nil)
		checkError(t, p.Close(), nil)
		if ran.Load() != 2 {
			t.Errorf("ran %d jobs, want 2", ran.Load())
		}
		done, stop := context.WithCancel(t.Context())
		stop()
		checkError(t, p.CloseContext(done), nil) // drained wins over a done context
	})
}

func TestPoolCloseContextRepanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1, 1)
		checkError(t, p.Submit(t.Context(), func() { panic("pool failure") }), nil)
		checkPanic(t, catch(func() { _ = p.CloseContext(t.Context()) }), "pool failure", "TestPoolCloseContextRepanics")
	})
}

func TestPoolRejectionOmitsStack(t *testing.T) {
	p := &Pool{failure: &Panic{Value: "failure", Stack: "private stack"}}
	err := p.TrySubmit(func() {})
	if err == nil || err.Error() != "conc: pool job panicked" {
		t.Fatalf("rejection %v", err)
	}
}
