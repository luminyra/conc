package conc

import (
	"context"
	"errors"
	"math"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestSingleflightSharesValueAndErrorByKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s Singleflight[string, int]
		var calls atomic.Int32
		release := make(chan struct{})
		boom := errors.New("shared failure")
		load := func(context.Context) (int, error) {
			calls.Add(1)
			<-release
			return 42, boom
		}
		const n = 12
		done := make(chan struct{}, n)
		for range n {
			go func() {
				v, err := s.Do(t.Context(), "same", load)
				if v != 42 || err != boom {
					t.Errorf("Do = %d, %v", v, err)
				}
				done <- struct{}{}
			}()
		}
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Errorf("shared callback ran %d times", got)
		}
		v, err := s.Do(t.Context(), "other", func(context.Context) (int, error) { return 5, nil })
		if v != 5 || err != nil {
			t.Errorf("independent key: %d, %v", v, err)
		}
		close(release)
		for range n {
			<-done
		}
		v, err = s.Do(t.Context(), "same", func(context.Context) (int, error) { return 9, nil })
		if v != 9 || err != nil || len(s.calls) != 0 {
			t.Errorf("fresh value = %d, error = %v, calls left = %d", v, err, len(s.calls))
		}
	})
}

func TestSingleflightWaiterCancellationIsIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s Singleflight[int, string]
		ctx, cancel := context.WithCancel(t.Context())
		first := make(chan error, 1)
		started, release := make(chan struct{}), make(chan struct{})
		go func() {
			_, err := s.Do(ctx, 1, func(work context.Context) (string, error) {
				close(started)
				<-release
				checkError(t, work.Err(), nil)
				return "original", nil
			})
			first <- err
		}()
		<-started
		cancel()
		checkError(t, <-first, context.Canceled)
		second := make(chan string, 1)
		go func() {
			v, err := s.Do(t.Context(), 1, func(context.Context) (string, error) { return "replacement", nil })
			checkError(t, err, nil)
			second <- v
		}()
		synctest.Wait()
		close(release)
		if got := <-second; got != "original" {
			t.Errorf("second caller got %q", got)
		}
		_, err := s.Do(ctx, 2, func(context.Context) (string, error) { t.Error("pre-canceled call started"); return "", nil })
		checkError(t, err, context.Canceled)
	})
}

func TestSingleflightWorkContextOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		work, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		s := NewSingleflight[string, int](work)
		done := make(chan error, 1)
		go func() {
			_, err := s.Do(t.Context(), "shared", func(ctx context.Context) (int, error) {
				if ctx != work {
					t.Error("callback did not receive owner context")
				}
				<-ctx.Done()
				return 0, ctx.Err()
			})
			done <- err
		}()
		checkError(t, <-done, context.DeadlineExceeded)
		_, err := s.Do(t.Context(), "new", func(context.Context) (int, error) { t.Error("owner canceled"); return 0, nil })
		checkError(t, err, context.DeadlineExceeded)
	})
}

func TestSingleflightAbnormalExitReleasesWaiters(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var s Singleflight[int, int]
				release := make(chan struct{})
				const n = 5
				results := make(chan any, n)
				for range n {
					go func() {
						var err error
						p := catch(func() {
							_, err = s.Do(t.Context(), 1, func(context.Context) (int, error) {
								<-release
								if mode == "panic" {
									panic("flight failure")
								}
								runtime.Goexit()
								return 0, nil
							})
						})
						if p != nil {
							results <- p
						} else {
							results <- err
						}
					}()
				}
				synctest.Wait()
				close(release)
				for range n {
					got := <-results
					if mode == "panic" {
						checkPanic(t, got, "flight failure", "TestSingleflightAbnormalExitReleasesWaiters")
					} else if got != ErrGoexit {
						t.Errorf("Do = %v, want ErrGoexit", got)
					}
				}
				if v, err := s.Do(t.Context(), 1, func(context.Context) (int, error) { return 10, nil }); v != 10 || err != nil {
					t.Errorf("new flight = %d, %v", v, err)
				}
			})
		})
	}
}

func TestSingleflightValidation(t *testing.T) {
	var s Singleflight[any, int]
	fn := func(context.Context) (int, error) { return 0, nil }
	for _, run := range []func(){
		func() { NewSingleflight[int, int](nil) },
		func() { _, _ = s.Do(t.Context(), 1, nil) },
		func() { _, _ = s.Do(t.Context(), math.NaN(), fn) },
		func() { _, _ = s.Do(t.Context(), []int{1}, fn) },
	} {
		if catch(run) == nil {
			t.Error("invalid input did not panic")
		}
	}
	_, err := s.Do(t.Context(), 1, fn)
	checkError(t, err, nil)
}

func TestSingleflightPanicWithoutWaiters(t *testing.T) {
	const child = "CONC_TEST_ORPHANED_FLIGHT"
	if os.Getenv(child) == "1" {
		synctest.Test(t, func(t *testing.T) {
			var s Singleflight[int, int]
			ctx, cancel := context.WithCancel(t.Context())
			started, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				_, err := s.Do(ctx, 1, func(context.Context) (int, error) {
					close(started)
					<-release
					panic("panic after every waiter left")
				})
				done <- err
			}()
			<-started
			cancel()
			checkError(t, <-done, context.Canceled)
			close(release)
			synctest.Wait()
		})
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSingleflightPanicWithoutWaiters$")
	cmd.Env = append(os.Environ(), child+"=1")
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "panic: conc: task panicked: panic after every waiter left") {
		t.Fatalf("child error = %v, output:\n%s", err, output)
	}
}

func TestSingleflightReportsCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s Singleflight[string, int]
		release := make(chan struct{})
		owner := make(chan error, 1)
		go func() {
			_, err := s.Do(t.Context(), "k", func(context.Context) (int, error) { <-release; return 1, nil })
			owner <- err
		}()
		synctest.Wait()
		cause := errors.New("request abandoned")
		ctx, cancel := context.WithCancelCause(t.Context())
		waiting := make(chan error, 1)
		go func() {
			_, err := s.Do(ctx, "k", func(context.Context) (int, error) { t.Error("joined call ran"); return 0, nil })
			waiting <- err
		}()
		synctest.Wait()
		cancel(cause)
		checkError(t, <-waiting, cause)
		_, err := s.Do(ctx, "k", func(context.Context) (int, error) { t.Error("canceled call ran"); return 0, nil })
		checkError(t, err, cause)
		close(release)
		checkError(t, <-owner, nil)

		shutdown := errors.New("service stopping")
		workCtx, stop := context.WithCancelCause(t.Context())
		stop(shutdown)
		_, err = NewSingleflight[string, int](workCtx).Do(t.Context(), "k", func(context.Context) (int, error) { t.Error("stopped work ran"); return 0, nil })
		checkError(t, err, shutdown)
	})
}

func TestSingleflightOnOrphanPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		orphans := make(chan Panic, 1)
		s := Singleflight[int, int]{OnOrphanPanic: func(p Panic) { orphans <- p }}
		ctx, cancel := context.WithCancel(t.Context())
		started, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := s.Do(ctx, 1, func(context.Context) (int, error) {
				close(started)
				<-release
				panic("panic after every waiter left")
			})
			done <- err
		}()
		<-started
		cancel()
		checkError(t, <-done, context.Canceled)
		close(release)
		synctest.Wait()
		select {
		case p := <-orphans:
			checkPanic(t, p, "panic after every waiter left", "TestSingleflightOnOrphanPanic")
		default:
			t.Fatal("OnOrphanPanic was not called")
		}
		// The flight is gone, so a later call runs anew.
		if v, err := s.Do(t.Context(), 1, func(context.Context) (int, error) { return 2, nil }); v != 2 || err != nil {
			t.Errorf("Do after an orphaned panic = %d, %v", v, err)
		}
	})
}
