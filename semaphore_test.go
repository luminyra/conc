package conc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestSemaphoreFIFOAndNoBarging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(3)
		checkError(t, s.Acquire(t.Context(), 2), nil)
		got := make(chan int64, 2)
		for _, n := range []int64{3, 1} {
			go func() {
				checkError(t, s.Acquire(t.Context(), n), nil)
				got <- n
			}()
			synctest.Wait()
		}
		if len(got) != 0 || s.TryAcquire(1) {
			t.Fatal("barged past the queue head")
		}
		s.Release(2)
		if first := <-got; first != 3 {
			t.Fatalf("granted weight %d first, want 3", first)
		}
		s.Release(3)
		if second := <-got; second != 1 {
			t.Fatalf("granted weight %d second, want 1", second)
		}
		s.Release(1)
		if !s.TryAcquire(3) {
			t.Fatal("capacity leaked")
		}
		s.Release(3)
	})
}

func TestSemaphoreCancellationUnblocksFollowingWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(3)
		checkError(t, s.Acquire(t.Context(), 1), nil)
		ctx, cancel := context.WithCancel(t.Context())
		first, next := make(chan error, 1), make(chan error, 1)
		go func() { first <- s.Acquire(ctx, 3) }()
		synctest.Wait()
		go func() { next <- s.Acquire(t.Context(), 2) }()
		synctest.Wait()
		if len(next) != 0 {
			t.Error("follower obtained capacity before head cancelled")
		}
		cancel()
		checkError(t, <-first, context.Canceled)
		checkError(t, <-next, nil)
		s.Release(2)
		s.Release(1)
		checkError(t, s.Acquire(ctx, 1), context.Canceled)
	})
}

func TestSemaphoreGrantCancellationRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		for range 20 {
			checkError(t, s.Acquire(t.Context(), 1), nil)
			ctx, cancel := context.WithCancel(t.Context())
			result := make(chan error, 1)
			go func() { result <- s.Acquire(ctx, 1) }()
			synctest.Wait()
			cancel()
			s.Release(1)
			if err := <-result; err == nil {
				s.Release(1)
			} else {
				checkError(t, err, context.Canceled)
			}
			if !s.TryAcquire(1) {
				t.Fatal("capacity leaked")
			}
			s.Release(1)
		}
	})
}

func TestSemaphoreValidation(t *testing.T) {
	for _, n := range []int64{0, -1} {
		if catch(func() { NewSemaphore(n) }) == nil {
			t.Errorf("accepted capacity %d", n)
		}
	}
	s := NewSemaphore(2)
	for _, n := range []int64{-1, 0, 3} {
		checkError(t, s.Acquire(t.Context(), n), ErrInvalidWeight)
		if s.TryAcquire(n) {
			t.Errorf("TryAcquire accepted weight %d", n)
		}
	}
	checkError(t, s.Acquire(t.Context(), 1), nil)
	for _, n := range []int64{-1, 0, 2} {
		if catch(func() { s.Release(n) }) == nil {
			t.Errorf("Release accepted weight %d", n)
		}
	}
	s.Release(1)
	if catch(func() { s.Release(1) }) == nil || !s.TryAcquire(2) {
		t.Fatal("invalid releases should panic without changing capacity")
	}
	s.Release(2)
}

func TestSemaphoreConcurrentWeightAccounting(t *testing.T) {
	const capacity = 7
	s := NewSemaphore(capacity)
	var used atomic.Int64
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			n := int64(i%4 + 1)
			for range 32 {
				if err := s.Acquire(t.Context(), n); err != nil {
					t.Error(err)
					return
				}
				if weight := used.Add(n); weight > capacity {
					t.Errorf("held %d units with capacity %d", weight, capacity)
				}
				used.Add(-n)
				s.Release(n)
			}
		})
	}
	wg.Wait()
	if !s.TryAcquire(capacity) {
		t.Error("capacity leaked")
	}
}

func TestSemaphoreAcquireReportsCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSemaphore(1)
		checkError(t, s.Acquire(t.Context(), 1), nil)
		cause := errors.New("request abandoned")
		ctx, cancel := context.WithCancelCause(t.Context())
		waiting := make(chan error, 1)
		go func() { waiting <- s.Acquire(ctx, 1) }()
		synctest.Wait()
		cancel(cause)
		checkError(t, <-waiting, cause)
		checkError(t, s.Acquire(ctx, 1), cause)
		s.Release(1)
	})
}
