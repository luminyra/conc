package conc

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

type numbers []int

func TestParallelMapKeepsOrderAndBoundsWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Parallel{Limit: 2}
		input := numbers{1, 2, 3, 4, 5}
		started := make(chan int, len(input))
		var gates [5]chan struct{}
		for i := range gates {
			gates[i] = make(chan struct{})
		}
		done := make(chan []string, 1)
		go func() {
			got, err := p.Map(t.Context(), input, func(_ context.Context, n int) (string, error) {
				started <- n
				<-gates[n-1]
				return strconv.Itoa(n * 2), nil
			})
			checkError(t, err, nil)
			done <- got
		}()
		synctest.Wait()
		if len(started) != 2 {
			t.Fatalf("started workers = %d, want 2", len(started))
		}
		for i := 1; i < len(gates); i++ {
			close(gates[i])
		}
		synctest.Wait()
		if len(done) != 0 {
			t.Error("Map returned while its first element was blocked")
		}
		close(gates[0])
		if got := <-done; !slices.Equal(got, []string{"2", "4", "6", "8", "10"}) {
			t.Errorf("Map = %v", got)
		}
		if !slices.Equal(input, numbers{1, 2, 3, 4, 5}) {
			t.Errorf("changed input: %v", input)
		}
	})
}

func TestParallelFilterAndForEach(t *testing.T) {
	p := Parallel{}
	ctx := t.Context()
	in := numbers{3, 2, 1, 4, 0}
	even := func(_ context.Context, n int) (bool, error) { return n%2 == 0, nil }
	got, err := p.Filter(ctx, in, even)
	var named numbers = got
	if err != nil || !slices.Equal(named, numbers{2, 4, 0}) {
		t.Fatalf("Filter = %v, %v", named, err)
	}
	named[0] = 99
	if in[1] != 2 {
		t.Error("Filter output aliases input")
	}
	var total atomic.Int32
	checkError(t, p.ForEach(ctx, in, func(_ context.Context, n int) error { total.Add(int32(n)); return nil }), nil)
	if total.Load() != 10 {
		t.Errorf("sum = %d", total.Load())
	}
	twice := func(_ context.Context, n int) (int, error) { return n * 2, nil }
	if got, err := p.Map(ctx, numbers(nil), twice); got != nil || err != nil {
		t.Errorf("Map(nil) = %v, %v", got, err)
	}
	if got, err := p.Map(ctx, numbers{}, twice); got == nil || len(got) != 0 || err != nil {
		t.Errorf("Map(empty) = %#v, %v", got, err)
	}
	if got, err := p.Filter(ctx, numbers(nil), even); got != nil || err != nil {
		t.Errorf("Filter(nil) = %v, %v", got, err)
	}
	if got, err := p.Filter(ctx, numbers{1}, even); got == nil || len(got) != 0 || err != nil {
		t.Errorf("Filter(no match) = %#v, %v", got, err)
	}
}

func TestParallelFailureCancelsInFlightAndDropsPartialResult(t *testing.T) {
	p := Parallel{Limit: 2}
	boom := errors.New("bad item")
	var ran atomic.Int32
	started := make(chan struct{})
	got, err := p.Map(t.Context(), []int{0, 1, 2, 3}, func(ctx context.Context, n int) (int, error) {
		ran.Add(1)
		if n == 0 {
			<-started
			return 0, boom
		}
		if n == 1 {
			close(started)
			<-ctx.Done()
			return 1, nil
		}
		return n, nil
	})
	if got != nil || err != boom || ran.Load() != 2 {
		t.Errorf("Map = %v, %v after %d callbacks", got, err, ran.Load())
	}
	filtered, err := p.Filter(t.Context(), numbers{0}, func(context.Context, int) (bool, error) { return true, boom })
	if filtered != nil || err != boom {
		t.Errorf("Filter = %v, %v", filtered, err)
	}
}

func TestParallelReportsCause(t *testing.T) {
	cause := errors.New("shutdown")
	ctx, cancel := context.WithCancelCause(t.Context())
	out, err := Parallel{Limit: 1}.Map(ctx, []int{0, 1}, func(_ context.Context, n int) (int, error) {
		cancel(cause)
		return n, nil
	})
	if out != nil {
		t.Errorf("Map = %v, want nil after cancellation", out)
	}
	checkError(t, err, cause)
	checkError(t, Parallel{}.ForEach(ctx, []int{0}, func(context.Context, int) error { t.Error("called under canceled context"); return nil }), cause)
	_, err = Parallel{}.Filter(ctx, []int{}, func(context.Context, int) (bool, error) { return true, nil })
	checkError(t, err, cause)
}

func TestParallelKeepsResultsWhenEveryCallbackSucceeded(t *testing.T) {
	cause := errors.New("late shutdown")
	ctx, cancel := context.WithCancelCause(t.Context())
	out, err := Parallel{Limit: 1}.Map(ctx, []int{1, 2, 3}, func(_ context.Context, n int) (int, error) {
		if n == 3 {
			cancel(cause)
		}
		return n * 2, nil
	})
	checkError(t, err, nil)
	if !slices.Equal(out, []int{2, 4, 6}) {
		t.Errorf("Map = %v, want every result", out)
	}

	out, err = Parallel{Limit: -1}.Map(t.Context(), []int{1, 2}, func(_ context.Context, n int) (int, error) { return n, nil })
	checkError(t, err, nil)
	if !slices.Equal(out, []int{1, 2}) {
		t.Errorf("Map with negative limit = %v", out)
	}
}

func TestParallelCancellationAndGoexit(t *testing.T) {
	p := Parallel{Limit: 1}
	ctx, cancel := context.WithCancel(t.Context())
	checkError(t, p.ForEach(ctx, []int{0, 1}, func(_ context.Context, n int) error {
		if n != 0 {
			t.Error("started another item after cancellation")
		}
		cancel()
		return nil
	}), context.Canceled)
	checkError(t, p.ForEach(ctx, []int{0}, func(context.Context, int) error { t.Error("called under canceled context"); return nil }), context.Canceled)
	checkError(t, p.ForEach(t.Context(), []int{0}, func(context.Context, int) error { runtime.Goexit(); return nil }), ErrGoexit)
}

func TestParallelPanicAndNilCallbacks(t *testing.T) {
	p := Parallel{Limit: 1}
	checkPanic(t, catch(func() {
		_ = p.ForEach(t.Context(), []int{0}, func(context.Context, int) error { panic("parallel failure") })
	}), "parallel failure", "TestParallelPanicAndNilCallbacks")
	for _, fn := range []func(){
		func() { _, _ = p.Map[[]int, int, int](t.Context(), []int{}, nil) },
		func() { _ = p.ForEach(t.Context(), []int{}, nil) },
		func() { _, _ = p.Filter(t.Context(), []int{}, nil) },
	} {
		if catch(fn) == nil {
			t.Error("nil callback did not panic")
		}
	}
}
