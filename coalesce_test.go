package conc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type trigger = func(context.Context, func()) error

// at returns a trigger that notifies at each offset from its start.
func at(offsets ...time.Duration) trigger {
	return func(ctx context.Context, notify func()) error {
		start := time.Now()
		for _, d := range offsets {
			time.Sleep(time.Until(start.Add(d)))
			notify()
		}
		<-ctx.Done()
		return ctx.Err()
	}
}

func noReport(t *testing.T) func(error) {
	return func(err error) { t.Errorf("reported %v", err) }
}

func TestCoalesce(t *testing.T) {
	const ms = time.Millisecond
	tests := []struct {
		name     string
		d        time.Duration
		takes    time.Duration // how long fn runs
		triggers []trigger
		want     []time.Duration // when fn starts
	}{
		{name: "no trigger", d: 100 * ms},
		{name: "no notification", triggers: []trigger{at()}},
		{name: "at once", triggers: []trigger{at(0, 10*ms, 20*ms)}, want: []time.Duration{0, 10 * ms, 20 * ms}},
		{name: "negative delay", d: -1, triggers: []trigger{at(10 * ms)}, want: []time.Duration{10 * ms}},
		{name: "burst", d: 100 * ms, triggers: []trigger{at(0, 0, 50*ms, 99*ms)}, want: []time.Duration{100 * ms}},
		{
			// The delay counts from the first notification, so a steady
			// stream does not put fn off for ever.
			name: "stream", d: 100 * ms,
			triggers: []trigger{at(0, 60*ms, 120*ms, 180*ms, 240*ms)},
			want:     []time.Duration{100 * ms, 220 * ms, 340 * ms},
		},
		{name: "several triggers", d: 100 * ms, triggers: []trigger{at(0), at(30 * ms), at(500 * ms)}, want: []time.Duration{100 * ms, 600 * ms}},
		{name: "while fn runs", takes: 50 * ms, triggers: []trigger{at(0, 10*ms, 20*ms, 30*ms)}, want: []time.Duration{0, 50 * ms}},
		{name: "while fn runs, delayed", d: 100 * ms, takes: 50 * ms, triggers: []trigger{at(0, 110*ms, 120*ms)}, want: []time.Duration{100 * ms, 250 * ms}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				start := time.Now()
				var got []time.Duration
				Coalesce(ctx, tt.d, func() error {
					got = append(got, time.Since(start))
					time.Sleep(tt.takes)
					return nil
				}, noReport(t), tt.triggers...)
				if !slices.Equal(got, tt.want) {
					t.Errorf("fn ran at %v, want %v", got, tt.want)
				}
				if elapsed := time.Since(start); elapsed != time.Minute {
					t.Errorf("returned after %v, want when ctx ended", elapsed)
				}
			})
		})
	}
}

// A failing fn runs again, and a failing trigger leaves the others running.
func TestCoalesceReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errFn, errTrigger := errors.New("fn"), errors.New("trigger")
		ctx, cancel := context.WithCancel(t.Context())
		var mu sync.Mutex
		var got []error
		done := make(chan struct{})
		go func() {
			defer close(done)
			Coalesce(ctx, 0, func() error { return errFn }, func(err error) {
				mu.Lock()
				defer mu.Unlock()
				got = append(got, err)
			},
				func(context.Context, func()) error { return errTrigger },
				func(context.Context, func()) error { return nil },
				at(time.Second, 2*time.Second), // returns ctx.Err(), which is not reported
			)
		}()
		time.Sleep(3 * time.Second)
		cancel()
		<-done
		if want := []error{errTrigger, errFn, errFn}; !slices.Equal(got, want) {
			t.Errorf("reported %v, want %v", got, want)
		}
	})
}

// No call of fn starts once ctx has ended, even when a notification is
// pending. The cases repeat because a select with two ready cases picks one at
// random.
func TestCoalesceCancel(t *testing.T) {
	tests := []struct {
		name  string
		d     time.Duration
		after time.Duration // when ctx ends
		takes time.Duration // how long fn runs
		want  int           // calls of fn
	}{
		{name: "before the start"},
		{name: "during the delay", d: time.Second, after: time.Second / 2},
		{name: "while fn runs", after: time.Second, takes: 2 * time.Second, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range 50 {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), tt.after)
					defer cancel()
					calls := 0
					Coalesce(ctx, tt.d, func() error {
						calls++
						time.Sleep(tt.takes)
						return nil
					}, noReport(t), at(0, time.Second/4))
					if calls != tt.want {
						t.Fatalf("%d calls, want %d", calls, tt.want)
					}
				})
			}
		})
	}
}

// Coalesce leaves no goroutine behind: it waits for its triggers, and
// synctest.Test fails if one is left when the test returns.
func TestCoalesceWaitsForTriggers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		var late func()
		Coalesce(ctx, 0, func() error { return nil }, noReport(t),
			func(ctx context.Context, notify func()) error {
				late = notify
				<-ctx.Done()
				time.Sleep(time.Second)
				return errors.New("failed to stop")
			}, at(0))
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Errorf("returned after %v, want 2s", elapsed)
		}
		late() // neither blocks nor panics
		late()
	})
}

func TestCoalescePanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopped := false
		defer func() {
			if got := recover(); got != "boom" {
				t.Errorf("recovered %v, want boom", got)
			}
			if !stopped {
				t.Error("the panic left before the trigger stopped")
			}
		}()
		Coalesce(t.Context(), 0, func() error { panic("boom") }, noReport(t),
			func(ctx context.Context, notify func()) error {
				notify()
				<-ctx.Done()
				stopped = true
				return nil
			})
	})
}

func TestCoalesceNil(t *testing.T) {
	for name, call := range map[string]func(){
		"fn":     func() { Coalesce(t.Context(), 0, nil, func(error) {}, at()) },
		"report": func() { Coalesce(t.Context(), 0, func() error { return nil }, nil, at()) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("no panic")
				}
			}()
			call()
		})
	}
}

// With notifications racing from many goroutines, calls never overlap and the
// last one sees everything that was written before a notification.
func TestCoalesceConcurrent(t *testing.T) {
	for _, d := range []time.Duration{0, time.Microsecond} {
		t.Run(d.String(), func(t *testing.T) {
			const triggers, writes = 8, 500
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var written atomic.Int64
			var running atomic.Bool
			write := func(ctx context.Context, notify func()) error {
				var wg sync.WaitGroup
				for range 2 {
					wg.Go(func() {
						for range writes {
							written.Add(1)
							notify()
						}
					})
				}
				wg.Wait()
				<-ctx.Done()
				return nil
			}
			var seen int64
			Coalesce(ctx, d, func() error {
				if !running.CompareAndSwap(false, true) {
					t.Error("calls overlap")
				}
				defer running.Store(false)
				if seen = written.Load(); seen == triggers*2*writes {
					cancel()
				}
				return nil
			}, noReport(t), slices.Repeat([]trigger{write}, triggers)...)
			if seen != triggers*2*writes {
				t.Errorf("the last call saw %d writes, want %d", seen, triggers*2*writes)
			}
		})
	}
}
