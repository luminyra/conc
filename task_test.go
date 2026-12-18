package conc

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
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

func TestProtect(t *testing.T) {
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
		{name: "error panic", fn: func() error { panic(errFail) }, wantErr: errFail, wantPanic: errFail},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Protect(tt.fn)
			if tt.wantErr == nil && tt.wantPanic == nil && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want it to match %v", err, tt.wantErr)
			}
			p, isPanic := errors.AsType[*Panic](err)
			switch {
			case tt.wantPanic == nil && isPanic:
				t.Errorf("unexpected panic %v", p.Value)
			case tt.wantPanic != nil && (!isPanic || p.Value != tt.wantPanic):
				t.Errorf("err = %v, want a *Panic of %v", err, tt.wantPanic)
			case isPanic && !strings.Contains(p.Stack, "TestProtect"):
				t.Errorf("stack does not show the panicking function:\n%s", p.Stack)
			}
		})
	}
}

func TestProtectGoexitKeepsExiting(t *testing.T) {
	returned := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = Protect(func() error { runtime.Goexit(); return nil })
		returned = true
	}()
	<-done
	if returned {
		t.Error("Protect returned after Goexit")
	}
}

func TestProtectNil(t *testing.T) {
	if catch(func() { _ = Protect(nil) }) == nil {
		t.Error("nil fn did not panic")
	}
}
