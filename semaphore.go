package conc

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sync"
)

// ErrInvalidWeight reports an acquisition weight outside [1, capacity].
var ErrInvalidWeight = errors.New("conc: invalid semaphore weight")

// Semaphore controls access to a fixed number of resource units. Create one
// with [NewSemaphore]. It is safe for concurrent use and must not be copied.
// Queued waiters acquire in arrival order, so a large request can keep
// smaller requests waiting even when some units are idle.
type Semaphore struct {
	capacity int64

	mu      sync.Mutex
	used    int64
	waiters list.List
}

type semaphoreWaiter struct {
	n     int64
	ready chan struct{}
}

// NewSemaphore returns a Semaphore with capacity units. It panics unless
// capacity is positive.
func NewSemaphore(capacity int64) *Semaphore {
	if capacity <= 0 {
		panic(fmt.Sprintf("conc: semaphore capacity must be positive, got %d", capacity))
	}
	return &Semaphore{capacity: capacity}
}

// Acquire waits for n units or for ctx to end, in which case it returns the
// cause of ctx. Invalid weights return [ErrInvalidWeight]. A cancellation racing with a grant may return success;
// on success the caller must release n units even if ctx has ended.
func (s *Semaphore) Acquire(ctx context.Context, n int64) error {
	if !s.valid(n) {
		return ErrInvalidWeight
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	if s.tryAcquire(n) {
		s.mu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	elem := s.waiters.PushBack(semaphoreWaiter{n: n, ready: ready})
	s.mu.Unlock()

	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		err := context.Cause(ctx)
		s.mu.Lock()
		defer s.mu.Unlock()
		select {
		case <-ready:
			return nil // the grant already removed the waiter
		default:
			s.waiters.Remove(elem)
			s.grant()
			return err
		}
	}
}

// TryAcquire takes n units immediately if capacity is available and there
// are no queued waiters. It returns false for an invalid weight.
func (s *Semaphore) TryAcquire(n int64) bool {
	if !s.valid(n) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tryAcquire(n)
}

func (s *Semaphore) valid(n int64) bool { return n > 0 && n <= s.capacity }

// tryAcquire is the direct acquisition path. The caller holds s.mu.
func (s *Semaphore) tryAcquire(n int64) bool {
	if s.waiters.Len() != 0 || n > s.capacity-s.used {
		return false
	}
	s.used += n
	return true
}

// Release returns n units and permits queued waiters to proceed. It panics
// if n is nonpositive or exceeds the total outstanding weight. Units are
// counted globally, so callers must track their own acquisitions.
func (s *Semaphore) Release(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n <= 0 || n > s.used {
		panic("conc: release exceeds semaphore acquisitions or is nonpositive")
	}
	s.used -= n
	s.grant()
}

// grant serves queued waiters in order. The caller holds s.mu.
func (s *Semaphore) grant() {
	for elem := s.waiters.Front(); elem != nil; elem = s.waiters.Front() {
		w := elem.Value.(semaphoreWaiter)
		if w.n > s.capacity-s.used {
			return
		}
		s.used += w.n
		s.waiters.Remove(elem)
		close(w.ready)
	}
}
