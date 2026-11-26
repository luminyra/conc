package conc_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/luminyra/conc"
)

func ExampleGroup() {
	ctx := context.Background()
	g := conc.NewGroup(ctx, conc.GroupConfig{Limit: 2})
	numbers := []int{2, 3, 4}
	squares := make([]int, len(numbers))
	for i, n := range numbers {
		if err := g.Go(func(context.Context) error {
			squares[i] = n * n
			return nil
		}); err != nil {
			break
		}
	}
	if err := g.Wait(); err != nil {
		panic(err)
	}
	fmt.Println(squares)
	fmt.Println(errors.Is(g.Go(func(context.Context) error { return nil }), conc.ErrClosed))
	// Output:
	// [4 9 16]
	// true
}

func ExamplePool() {
	p := conc.NewPool(2, 8)
	var processed atomic.Int64
	for range 12 {
		if err := p.Submit(context.Background(), func() { processed.Add(1) }); err != nil {
			panic(err)
		}
	}
	if err := p.Close(); err != nil {
		panic(err)
	}
	fmt.Println(processed.Load(), p.Pending(), p.IsClosed())
	// Output: 12 0 true
}

func ExamplePool_TrySubmit() {
	p := conc.NewPool(1, 1)
	started, resume := make(chan struct{}), make(chan struct{})
	if err := p.TrySubmit(func() { close(started); <-resume }); err != nil {
		panic(err)
	}
	<-started
	fmt.Println(p.TrySubmit(func() {}))
	fmt.Println(errors.Is(p.TrySubmit(func() {}), conc.ErrFull))
	close(resume)
	if err := p.Close(); err != nil {
		panic(err)
	}
	// Output:
	// <nil>
	// true
}

func ExampleParallel_Map() {
	p := conc.Parallel{Limit: 2}
	got, err := p.Map(context.Background(), []string{"blue", "green", "red"},
		func(_ context.Context, s string) (string, error) { return strings.ToUpper(s), nil })
	fmt.Println(got, err)
	// Output: [BLUE GREEN RED] <nil>
}

func ExampleParallel_ForEach() {
	p := conc.Parallel{}
	var sum atomic.Int64
	err := p.ForEach(context.Background(), []int64{1, 2, 3}, func(_ context.Context, item int64) error {
		sum.Add(item)
		return nil
	})
	fmt.Println(sum.Load(), err)
	// Output: 6 <nil>
}

func ExampleParallel_Filter() {
	type IDs []int
	active, err := (conc.Parallel{Limit: 4}).Filter(context.Background(), IDs{9, 2, 7, 4},
		func(_ context.Context, id int) (bool, error) { return id%2 == 0, nil })
	fmt.Println(active, err)
	// Output: [2 4] <nil>
}

func ExampleSingleflight() {
	owner, stop := context.WithCancel(context.Background())
	defer stop()
	flights := conc.NewSingleflight[string, string](owner)
	value, err := flights.Do(context.Background(), "user:alice", func(ctx context.Context) (string, error) {
		return "Alice", ctx.Err()
	})
	fmt.Println(value, err)
	// Output: Alice <nil>
}

func ExampleSemaphore() {
	limit := conc.NewSemaphore(4)
	if err := limit.Acquire(context.Background(), 3); err != nil {
		panic(err)
	}
	fmt.Println(limit.TryAcquire(2))
	limit.Release(3)
	if limit.TryAcquire(2) {
		fmt.Println("acquired two units")
		limit.Release(2)
	}
	// Output:
	// false
	// acquired two units
}

func ExampleRun() {
	// A result shared with waiting goroutines must be published however the
	// work ends, or the waiters block forever.
	type result struct {
		done  chan struct{}
		value int
		err   error
	}
	r := &result{done: make(chan struct{})}
	go conc.Run(func() error {
		panic("loader bug")
	}, func(err error, p *conc.Panic) {
		if p != nil {
			err = fmt.Errorf("load panicked: %v", p.Value)
		}
		r.err = err
		close(r.done)
	})
	<-r.done
	fmt.Println(r.err)
	// Output: load panicked: loader bug
}

func ExamplePanic() {
	defer func() {
		if p, ok := recover().(conc.Panic); ok {
			fmt.Println(p.Value, len(p.Stack) > 0)
		}
	}()
	g := conc.NewGroup(context.Background(), conc.GroupConfig{})
	if err := g.Go(func(context.Context) error { panic("unexpected task failure") }); err != nil {
		panic(err)
	}
	_ = g.Wait()
	// Output: unexpected task failure true
}
