package conc_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httputil"
	"strings"
	"sync/atomic"
	"time"

	"github.com/luminyra/conc"
)

func ExampleGroup() {
	ctx := context.Background()
	g := conc.NewGroup(ctx, conc.GroupConfig{Limit: 2})
	inventory := map[string]int{"SKU-A": 12, "SKU-B": 0, "SKU-C": 7}
	skus := []string{"SKU-B", "SKU-C", "SKU-A"}
	available := make([]int, len(skus))
	for i, sku := range skus {
		if err := g.Go(func(context.Context) error {
			available[i] = inventory[sku]
			return nil
		}); err != nil {
			break
		}
	}
	if err := g.Wait(); err != nil {
		panic(err)
	}
	fmt.Println(available)
	fmt.Println(errors.Is(g.Go(func(context.Context) error { return nil }), conc.ErrClosed))
	// Output:
	// [0 7 12]
	// true
}

func ExamplePool() {
	p := conc.NewPool(2, 8)
	var shipments atomic.Int64
	for range 12 {
		if err := p.Submit(context.Background(), func() { shipments.Add(1) }); err != nil {
			panic(err)
		}
	}
	if err := p.Close(); err != nil {
		panic(err)
	}
	fmt.Println("shipments:", shipments.Load(), "pending:", p.Pending(), "closed:", p.IsClosed())
	// Output: shipments: 12 pending: 0 closed: true
}

func ExamplePool_TrySubmit() {
	p := conc.NewPool(1, 1)
	// One shipment occupies the worker while another waits in the queue.
	started, resume := make(chan struct{}), make(chan struct{})
	var shipped []string // only the single worker writes this slice
	if err := p.TrySubmit(func() {
		close(started)
		<-resume
		shipped = append(shipped, "order-42")
	}); err != nil {
		panic(err)
	}
	<-started
	submit := func(order string) error {
		return p.TrySubmit(func() { shipped = append(shipped, order) })
	}
	fmt.Println(submit("order-43"))
	fmt.Println(errors.Is(submit("order-44"), conc.ErrFull))
	close(resume)
	if err := p.Close(); err != nil {
		panic(err)
	}
	fmt.Println(shipped)
	// Output:
	// <nil>
	// true
	// [order-42 order-43]
}

func ExampleParallel_Map() {
	p := conc.Parallel{Limit: 2}
	skus, err := p.Map(context.Background(), []string{"sku-b", "sku-c", "sku-a"},
		func(_ context.Context, sku string) (string, error) { return strings.ToUpper(sku), nil })
	fmt.Println(skus, err)
	// Output: [SKU-B SKU-C SKU-A] <nil>
}

func ExampleParallel_ForEach() {
	p := conc.Parallel{}
	var units atomic.Int64
	orderQuantities := []int64{1, 2, 3}
	err := p.ForEach(context.Background(), orderQuantities, func(_ context.Context, quantity int64) error {
		units.Add(quantity)
		return nil
	})
	fmt.Println(units.Load(), err)
	// Output: 6 <nil>
}

func ExampleParallel_Filter() {
	type SKUs []string
	inventory := map[string]int{"SKU-A": 0, "SKU-B": 4, "SKU-C": 2}
	available, err := (conc.Parallel{Limit: 4}).Filter(context.Background(), SKUs{"SKU-C", "SKU-A", "SKU-B"},
		func(_ context.Context, sku string) (bool, error) { return inventory[sku] > 0, nil })
	fmt.Println(available, err)
	// Output: [SKU-C SKU-B] <nil>
}

func ExampleSingleflight() {
	owner, stop := context.WithCancel(context.Background())
	defer stop()
	flights := conc.NewSingleflight[string, string](owner)
	value, err := flights.Do(context.Background(), "customer:alice", func(ctx context.Context) (string, error) {
		return "alice", ctx.Err()
	})
	fmt.Println(value, err)
	// Output: alice <nil>
}

func ExampleCoalesce() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Announces three price changes in a row, as a file watcher or a message
	// subscription might.
	changes := func(ctx context.Context, notify func()) error {
		for range 3 {
			notify()
		}
		<-ctx.Done()
		return nil
	}
	conc.Coalesce(ctx, 10*time.Millisecond, func() error {
		fmt.Println("reload prices")
		cancel() // a service would go on until it shuts down
		return nil
	}, func(err error) {
		fmt.Println("keep the old prices:", err)
	}, changes)
	// Output: reload prices
}

func ExampleSemaphore() {
	// Each payment authorization needs one gateway slot. Reserve slots for a batch.
	limit := conc.NewSemaphore(4)
	if err := limit.Acquire(context.Background(), 3); err != nil {
		panic(err)
	}
	fmt.Println(limit.TryAcquire(2))
	limit.Release(3)
	if limit.TryAcquire(2) {
		fmt.Println("reserved slots for two payments")
		limit.Release(2)
	}
	// Output:
	// false
	// reserved slots for two payments
}

func ExampleRun() {
	// A result shared with waiting goroutines must be published however the
	// work ends, or the waiters block forever.
	type result struct {
		done chan struct{}
		err  error
	}
	r := &result{done: make(chan struct{})}
	go conc.Run(func() error {
		panic("invalid SKU")
	}, func(err error, p *conc.Panic) {
		if p != nil {
			err = fmt.Errorf("inventory lookup panicked: %v", p.Value)
		}
		r.err = err
		close(r.done)
	})
	<-r.done
	fmt.Println(r.err)
	// Output: inventory lookup panicked: invalid SKU
}

func ExampleProtect() {
	// A plugin hook must not take the server down with it.
	err := conc.Protect(func() error {
		var limits map[string]int
		limits["checkout"] = 10
		return nil
	})
	if p, ok := errors.AsType[*conc.Panic](err); ok {
		fmt.Println("hook panicked:", p.Value)
	}
	// Output: hook panicked: assignment to entry in nil map
}

func ExampleBounded() {
	// Closing a connection that ignores its context must not hold up
	// shutdown for longer than the grace period.
	_, err := conc.Bounded(context.Background(), 10*time.Millisecond, func(context.Context) (struct{}, error) {
		time.Sleep(time.Second) // a stuck close
		return struct{}{}, nil
	})
	fmt.Println(err)
	// Output: context deadline exceeded
}

func ExamplePanic() {
	defer func() {
		if p, ok := recover().(conc.Panic); ok {
			fmt.Println(p.Value, len(p.Stack) > 0)
		}
	}()
	g := conc.NewGroup(context.Background(), conc.GroupConfig{})
	if err := g.Go(func(context.Context) error { panic("shipment update failed") }); err != nil {
		panic(err)
	}
	_ = g.Wait()
	// Output: shipment update failed true
}

func ExampleBufferPool() {
	// One pool per process; proxy connections borrow copy buffers from it.
	var buffers conc.BufferPool
	var upstream strings.Builder
	n, err := buffers.Copy(&upstream, strings.NewReader("GET /orders HTTP/1.1\r\n"))
	fmt.Println(n, err)

	scratch := buffers.Get(3000)
	fmt.Println(len(*scratch), cap(*scratch))
	buffers.Put(scratch)
	// Output:
	// 22 <nil>
	// 3000 4096
}

func ExampleBufferPool_Slices() {
	var buffers conc.BufferPool
	proxy := &httputil.ReverseProxy{
		Rewrite:    func(r *httputil.ProxyRequest) {},
		BufferPool: buffers.Slices(conc.CopyBufferSize),
	}
	fmt.Println(proxy.BufferPool != nil)
	// Output: true
}
