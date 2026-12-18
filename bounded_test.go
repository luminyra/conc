package conc

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

func TestBounded(t *testing.T) {
	errFail := errors.New("fail")
	errStop := errors.New("stop")
	tests := []struct {
		name      string
		parent    time.Duration // ends ctx with errStop after it; negative: before the call
		d         time.Duration
		fn        func(context.Context) (int, error)
		want      int
		wantErr   error
		wantPanic bool
		wantAfter time.Duration
	}{
		{
			name: "value",
			fn:   func(context.Context) (int, error) { return 7, nil },
			want: 7,
		},
		{
			name:    "error",
			fn:      func(context.Context) (int, error) { return 7, errFail },
			want:    7,
			wantErr: errFail,
		},
		{
			name:      "panic",
			fn:        func(context.Context) (int, error) { panic(errFail) },
			wantErr:   errFail,
			wantPanic: true,
		},
		{
			name:    "goexit",
			fn:      func(context.Context) (int, error) { runtime.Goexit(); return 7, nil },
			wantErr: ErrGoexit,
		},
		{
			name: "finishes within timeout",
			d:    time.Second,
			fn: func(context.Context) (int, error) {
				time.Sleep(time.Second / 2)
				return 7, nil
			},
			want:      7,
			wantAfter: time.Second / 2,
		},
		{
			name: "ignores timeout",
			d:    time.Second,
			fn: func(context.Context) (int, error) {
				time.Sleep(time.Hour)
				return 7, nil
			},
			wantErr:   context.DeadlineExceeded,
			wantAfter: time.Second,
		},
		{
			name: "honors timeout",
			d:    time.Second,
			fn: func(ctx context.Context) (int, error) {
				<-ctx.Done()
				return 7, errFail
			},
			// Whichever of the result and the deadline wins, the call
			// ends at the deadline.
			wantAfter: time.Second,
		},
		{
			name:   "parent cause",
			parent: time.Minute,
			fn: func(context.Context) (int, error) {
				time.Sleep(time.Hour)
				return 7, nil
			},
			wantErr:   errStop,
			wantAfter: time.Minute,
		},
		{
			name:   "parent before timeout",
			parent: time.Second,
			d:      time.Minute,
			fn: func(context.Context) (int, error) {
				time.Sleep(time.Hour)
				return 7, nil
			},
			wantErr:   errStop,
			wantAfter: time.Second,
		},
		{
			name:   "ended parent still starts fn",
			parent: -1,
			fn: func(ctx context.Context) (int, error) {
				// The result may or may not be ready before Bounded sees
				// the end; both give the same outcome.
				return 0, context.Cause(ctx)
			},
			wantErr: errStop,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if tt.parent != 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeoutCause(ctx, max(tt.parent, 0), errStop)
					defer cancel()
				}
				start := time.Now()
				got, err := Bounded(ctx, tt.d, tt.fn)
				// Let abandoned calls finish before the bubble ends.
				defer time.Sleep(time.Hour)
				if elapsed := time.Since(start); elapsed != tt.wantAfter {
					t.Errorf("returned after %v, want %v", elapsed, tt.wantAfter)
				}
				if tt.name == "honors timeout" {
					if got != 0 && err != errFail || got == 0 && !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("Bounded = %d, %v; want fn's result or the deadline", got, err)
					}
					return
				}
				if got != tt.want {
					t.Errorf("value = %d, want %d", got, tt.want)
				}
				if !errors.Is(err, tt.wantErr) || tt.wantErr == nil && err != nil {
					t.Errorf("err = %v, want %v", err, tt.wantErr)
				}
				if _, ok := errors.AsType[*Panic](err); ok != tt.wantPanic {
					t.Errorf("err is a *Panic: %v, want %v", ok, tt.wantPanic)
				}
			})
		})
	}
}

func TestBoundedAbandonsFn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		canceled := make(chan bool, 1)
		_, err := Bounded(t.Context(), time.Second, func(ctx context.Context) (int, error) {
			<-release
			canceled <- ctx.Err() != nil
			return 7, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		// The abandoned fn finishes later without blocking, and its
		// context has been canceled.
		close(release)
		if !<-canceled {
			t.Error("the abandoned fn's context was not canceled")
		}
		synctest.Wait()
	})
}

func TestBoundedStartsFnAfterEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		started := make(chan struct{})
		_, err := Bounded(ctx, 0, func(ctx context.Context) (int, error) {
			close(started)
			return 0, ctx.Err()
		})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		<-started
	})
}

func TestBoundedNil(t *testing.T) {
	if catch(func() { _, _ = Bounded[int](t.Context(), 0, nil) }) == nil {
		t.Error("nil fn did not panic")
	}
}
