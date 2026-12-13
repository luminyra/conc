package conc

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"testing"
)

func TestRunReportsEveryExit(t *testing.T) {
	errFail := errors.New("fail")
	tests := []struct {
		name      string
		fn        func() error
		wantErr   error
		wantPanic any
	}{
		{name: "nil", fn: func() error { return nil }},
		{name: "error", fn: func() error { return errFail }, wantErr: errFail},
		{name: "panic", fn: func() error { panic("boom") }, wantPanic: "boom"},
		{name: "goexit", fn: func() error { runtime.Goexit(); return nil }, wantErr: ErrGoexit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				calls   int
				gotErr  error
				gotFail *Panic
			)
			done := make(chan struct{})
			go func() {
				defer close(done)
				Run(tt.fn, func(err error, p *Panic) {
					calls++
					gotErr, gotFail = err, p
				})
			}()
			<-done
			if calls != 1 {
				t.Fatalf("finish called %d times, want 1", calls)
			}
			if !errors.Is(gotErr, tt.wantErr) || (tt.wantErr == nil && gotErr != nil) {
				t.Errorf("err = %v, want %v", gotErr, tt.wantErr)
			}
			switch {
			case tt.wantPanic == nil && gotFail != nil:
				t.Errorf("unexpected panic %v", gotFail.Value)
			case tt.wantPanic != nil && (gotFail == nil || gotFail.Value != tt.wantPanic):
				t.Errorf("panic = %v, want %v", gotFail, tt.wantPanic)
			case gotFail != nil && gotFail.Stack == "":
				t.Error("panic has no stack")
			}
		})
	}
}

func TestRunGoexitStillExits(t *testing.T) {
	afterGoexit := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(func() error { runtime.Goexit(); return nil }, func(error, *Panic) {})
		afterGoexit = true
	}()
	<-done
	if afterGoexit {
		t.Error("Run returned normally after Goexit")
	}
}

func TestRunNilCallbacks(t *testing.T) {
	for name, fn := range map[string]func(){
		"fn":     func() { Run(nil, func(error, *Panic) {}) },
		"finish": func() { Run(func() error { return nil }, nil) },
	} {
		if catch(fn) == nil {
			t.Errorf("nil %s did not panic", name)
		}
	}
}

func TestPanicError(t *testing.T) {
	cause := fmt.Errorf("decode: %w", io.ErrUnexpectedEOF)
	p := Panic{Value: cause, Stack: "goroutine 7 [running]:\nmain.task()\n"}
	if !errors.Is(p, io.ErrUnexpectedEOF) || p.Unwrap() != cause {
		t.Error("an error value must stay in the chain")
	}
	if (Panic{Value: "boom"}).Unwrap() != nil {
		t.Error("a non-error value must not unwrap")
	}
	// The runtime prints only Error for an unrecovered panic, so the task's
	// stack must be in it.
	if got, want := p.Error(), "conc: task panicked: decode: unexpected EOF\n"+p.Stack; got != want {
		t.Errorf("Error = %q, want %q", got, want)
	}
}
