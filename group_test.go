package conc

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func checkError(t testing.TB, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Errorf("error = %v, want %v", got, want)
	}
}

func catch(fn func()) (value any) {
	defer func() { value = recover() }()
	fn()
	return nil
}

func checkPanic(t *testing.T, got any, original any, frame string) {
	t.Helper()
	p, ok := got.(Panic)
	if !ok || p.Value != original || !strings.Contains(p.Stack, frame) {
		t.Errorf("panic = %v, want Panic holding %v and stack with %q", got, original, frame)
	}
	if ok && !strings.Contains(p.Error(), p.Stack) {
		t.Error("Panic.Error omitted the task stack")
	}
}

func TestGroupSealsAndWakesSubmitters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGroup(t.Context(), GroupConfig{Limit: 1})
		release := make(chan struct{})
		checkError(t, g.Go(func(context.Context) error { <-release; return nil }), nil)
		const n = 6
		blocked := make(chan error, n)
		for range n {
			go func() { blocked <- g.Go(func(context.Context) error { t.Error("late task ran"); return nil }) }()
		}
		synctest.Wait()
		if len(blocked) != 0 {
			t.Error("submissions did not wait for a slot")
		}
		waited := make(chan error, n)
		for range n {
			go func() { waited <- g.Wait() }()
		}
		for range n {
			checkError(t, <-blocked, ErrClosed)
		}
		if len(waited) != 0 {
			t.Error("Wait returned before task completion")
		}
		close(release)
		for range n {
			checkError(t, <-waited, nil)
		}
		checkError(t, g.Go(func(context.Context) error { return nil }), ErrClosed)
	})
}

func TestGroupFirstErrorCancelsPeersAndAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := errors.New("first failure")
		second := errors.New("peer failure")
		g := NewGroup(t.Context(), GroupConfig{Limit: 2})
		fail, exit := make(chan struct{}), make(chan struct{})
		checkError(t, g.Go(func(ctx context.Context) error {
			<-ctx.Done()
			checkError(t, context.Cause(ctx), first)
			<-exit
			return second
		}), nil)
		checkError(t, g.Go(func(context.Context) error { <-fail; return first }), nil)
		admission := make(chan error, 1)
		go func() {
			admission <- g.Go(func(context.Context) error { t.Error("canceled task admitted"); return nil })
		}()
		synctest.Wait()
		close(fail)
		checkError(t, <-admission, first)
		close(exit)
		if err := g.Wait(); err != first {
			t.Errorf("Wait = %v, want original first error", err)
		}
	})
}

func TestGroupJoinsAdmittedErrors(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{JoinErrors: true})
	release := make(chan struct{})
	first, second := errors.New("a"), errors.New("b")
	for _, err := range []error{first, second, nil} {
		checkError(t, g.Go(func(context.Context) error { <-release; return err }), nil)
	}
	close(release)
	err := g.Wait()
	checkError(t, err, first)
	checkError(t, err, second)
	if g.Wait() != err {
		t.Error("Wait did not reuse the outcome")
	}
}

func TestGroupJoinOmitsPeerCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, independent := errors.New("first failure"), errors.New("independent failure")
		g := NewGroup(t.Context(), GroupConfig{JoinErrors: true})
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }), nil)
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return fmt.Errorf("fetch: %w", ctx.Err()) }), nil)
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return context.Cause(ctx) }), nil)
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return independent }), nil)
		synctest.Wait()
		checkError(t, g.Go(func(context.Context) error { return first }), nil)
		err := g.Wait()
		checkError(t, err, first)
		checkError(t, err, independent)
		if errors.Is(err, context.Canceled) {
			t.Errorf("Wait = %q, want peer cancellation omitted", err)
		}
		if n := len(err.(interface{ Unwrap() []error }).Unwrap()); n != 2 {
			t.Errorf("Wait joined %d errors, want 2: %q", n, err)
		}
	})

	// After parent cancellation, the first task to report it is kept.
	ctx, cancel := context.WithCancel(t.Context())
	g := NewGroup(ctx, GroupConfig{JoinErrors: true})
	for range 3 {
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }), nil)
	}
	cancel()
	err := g.Wait()
	checkError(t, err, context.Canceled)
	if n := len(err.(interface{ Unwrap() []error }).Unwrap()); n != 1 {
		t.Errorf("Wait joined %d errors, want 1: %q", n, err)
	}
}

func TestGroupJoinKeepsCompositePeerFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := errors.New("first failure")
		business := errors.New("flush failure")
		g := NewGroup(t.Context(), GroupConfig{JoinErrors: true})
		checkError(t, g.Go(func(context.Context) error { return first }), nil)
		checkError(t, g.Go(func(ctx context.Context) error {
			<-ctx.Done()
			return errors.Join(context.Canceled, business)
		}), nil)
		err := g.Wait()
		checkError(t, err, first)
		checkError(t, err, business)
		joined, ok := err.(interface{ Unwrap() []error })
		if !ok {
			t.Fatalf("Wait returned %T, want joined error", err)
		}
		if n := len(joined.Unwrap()); n != 2 {
			t.Errorf("Wait joined %d errors, want 2: %q", n, err)
		}
	})
}

// A peer returning the cause of a panic whose value is uncomparable must not
// crash record by comparing it with the group's cause.
func TestGroupJoinUncomparablePanicCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGroup(t.Context(), GroupConfig{JoinErrors: true})
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return context.Cause(ctx) }), nil)
		synctest.Wait()
		checkError(t, g.Go(func(context.Context) error { panic([]int{1}) }), nil)
		got := catch(func() { _ = g.Wait() })
		p, ok := got.(Panic)
		if !ok {
			t.Fatalf("Wait panicked with %T, want Panic", got)
		}
		if v, ok := p.Value.([]int); !ok || len(v) != 1 || v[0] != 1 {
			t.Errorf("Panic.Value = %#v, want []int{1}", p.Value)
		}
	})
}

func TestGroupNegativeLimitIsUnlimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGroup(t.Context(), GroupConfig{Limit: -1})
		release := make(chan struct{})
		for range 4 {
			checkError(t, g.Go(func(context.Context) error { <-release; return nil }), nil)
		}
		close(release)
		checkError(t, g.Wait(), nil)
	})
}

func TestGroupCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	g := NewGroup(ctx, GroupConfig{})
	checkError(t, g.Go(func(context.Context) error { t.Error("canceled task ran"); return nil }), context.Canceled)
	checkError(t, g.Wait(), context.Canceled)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		g := NewGroup(ctx, GroupConfig{})
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return nil }), nil)
		checkError(t, g.Wait(), context.DeadlineExceeded)
	})
}

func TestGroupReportsParentCause(t *testing.T) {
	cause := errors.New("shutdown")
	ctx, cancel := context.WithCancelCause(t.Context())
	g := NewGroup(ctx, GroupConfig{})
	checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return nil }), nil)
	cancel(cause)
	checkError(t, g.Go(func(context.Context) error { t.Error("canceled task ran"); return nil }), cause)
	checkError(t, g.Wait(), cause)

	synctest.Test(t, func(t *testing.T) {
		timeout := errors.New("budget exhausted")
		ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, timeout)
		defer cancel()
		g := NewGroup(ctx, GroupConfig{Limit: 1})
		checkError(t, g.Go(func(ctx context.Context) error { <-ctx.Done(); return nil }), nil)
		checkError(t, g.Go(func(context.Context) error { t.Error("admitted after timeout"); return nil }), timeout)
		checkError(t, g.Wait(), timeout)
	})
}

func TestGroupReleasesTaskContext(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{})
	var taskCtx context.Context
	checkError(t, g.Go(func(ctx context.Context) error { taskCtx = ctx; return nil }), nil)
	checkError(t, g.Wait(), nil)
	checkError(t, taskCtx.Err(), context.Canceled)
}

func TestGroupPanicWaitsForPeers(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{})
	release := make(chan struct{})
	var finished bool
	checkError(t, g.Go(func(ctx context.Context) error {
		<-ctx.Done()
		finished = true
		return ctx.Err()
	}), nil)
	checkError(t, g.Go(func(context.Context) error { <-release; panic("group failure") }), nil)
	close(release)
	for range 2 {
		checkPanic(t, catch(func() { _ = g.Wait() }), "group failure", "TestGroupPanicWaitsForPeers")
	}
	if !finished {
		t.Error("peer did not finish before Wait propagated panic")
	}
}

func TestGroupGoexit(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{Limit: 1})
	checkError(t, g.Go(func(context.Context) error { runtime.Goexit(); return nil }), nil)
	checkError(t, g.Wait(), ErrGoexit)
	checkError(t, g.Wait(), ErrGoexit)
}

func TestGroupNilPanic(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{})
	checkError(t, g.Go(func(context.Context) error { panic(nil) }), nil)
	value := catch(func() { _ = g.Wait() })
	p, ok := value.(Panic)
	if !ok || !strings.Contains(p.Stack, "TestGroupNilPanic") {
		t.Errorf("panic(nil) published %v, want Panic with the original stack", value)
	}
}

func TestGroupValidation(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{})
	if catch(func() { _ = g.Go(nil) }) == nil {
		t.Error("nil task did not panic")
	}
	checkError(t, g.Wait(), nil)
}

func TestGroupSubmitRacesWithWait(t *testing.T) {
	for _, limit := range []int{0, 4} {
		g := NewGroup(t.Context(), GroupConfig{Limit: limit})
		const size = 32
		flags := make([]bool, size)
		results := make([]error, size)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range size {
			wg.Go(func() {
				<-start
				results[i] = g.Go(func(context.Context) error { flags[i] = true; return nil })
			})
		}
		close(start)
		checkError(t, g.Wait(), nil)
		wg.Wait()
		for i, err := range results {
			if err == nil && !flags[i] || err != nil && (err != ErrClosed || flags[i]) {
				t.Errorf("submission %d, task ran = %t, error = %v", i, flags[i], err)
			}
		}
	}
}

func TestCancelBeforeAdmissionUnlock(t *testing.T) {
	g := NewGroup(t.Context(), GroupConfig{})
	cancel := g.cancel
	g.cancel = func(err error) {
		if g.mu.TryLock() {
			g.mu.Unlock()
			t.Error("admission open before cancellation")
		}
		cancel(err)
	}
	g.record(errors.New("failed"), nil)
}
