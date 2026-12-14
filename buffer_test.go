package conc

import (
	"bytes"
	"errors"
	"io"
	"net/http/httputil"
	"strings"
	"testing"
)

var _ httputil.BufferPool = (*SlicePool)(nil)

func TestBufferClasses(t *testing.T) {
	tests := []struct {
		size, wantCap int
	}{
		{0, 512},
		{1, 512},
		{512, 512},
		{513, 1024},
		{4096, 4096},
		{4097, 8192},
		{CopyBufferSize, CopyBufferSize},
		{MaxBufferSize, MaxBufferSize},
		{MaxBufferSize + 1, MaxBufferSize + 1},
	}
	var p BufferPool
	for _, tt := range tests {
		bp := p.Get(tt.size)
		if len(*bp) != tt.size || cap(*bp) != tt.wantCap {
			t.Errorf("Get(%d): len %d cap %d, want len %d cap %d", tt.size, len(*bp), cap(*bp), tt.size, tt.wantCap)
		}
		p.Put(bp)
		b := p.Slices(tt.size).Get()
		if len(b) != tt.size || cap(b) < tt.wantCap {
			t.Errorf("Slices(%d).Get: len %d cap %d, want len %d cap >= %d", tt.size, len(b), cap(b), tt.size, tt.wantCap)
		}
	}
}

func TestBufferPutClass(t *testing.T) {
	tests := []struct {
		cap, want int
	}{
		{0, -1},
		{511, -1},
		{512, 0},
		{1000, 0},
		{1024, 1},
		{MaxBufferSize - 1, bufferClasses - 2},
		{MaxBufferSize, bufferClasses - 1},
		{MaxBufferSize + 1, -1},
	}
	for _, tt := range tests {
		if got := putClass(tt.cap); got != tt.want {
			t.Errorf("putClass(%d) = %d, want %d", tt.cap, got, tt.want)
		}
	}
}

func TestBufferReuse(t *testing.T) {
	if raceEnabled {
		t.Skip("sync.Pool drops items at random under the race detector")
	}
	var p BufferPool
	bp := p.Get(1500)
	(*bp)[0] = 7
	p.Put(bp)
	again := p.Get(2000)
	if again != bp || len(*again) != 2000 || (*again)[0] != 7 {
		t.Fatalf("Get after Put did not reuse the buffer")
	}
	base := &(*again)[0]
	p.Put(again)

	s := p.Slices(2048)
	b := s.Get()
	if &b[0] != base {
		t.Fatal("slice adapter did not share the pointer pool")
	}
	s.Put(b)
	if got := p.Get(1025); &(*got)[0] != &b[0] {
		t.Fatal("pointer pool did not see a buffer returned through the adapter")
	}
}

func TestBufferDropsUnfitBuffers(t *testing.T) {
	if raceEnabled {
		t.Skip("sync.Pool drops items at random under the race detector")
	}
	var p BufferPool
	p.Put(nil)
	small := make([]byte, 100)
	p.Put(&small)
	big := p.Get(MaxBufferSize + 1)
	p.Put(big)
	s := p.Slices(MaxBufferSize + 1)
	s.Put(s.Get())
	s.Put(make([]byte, 10))
	for class := range bufferClasses {
		if got := p.classes[class].Get(); got != nil {
			t.Errorf("class %d retained a buffer it should have dropped", class)
		}
	}
}

func TestBufferAllocations(t *testing.T) {
	if raceEnabled {
		t.Skip("sync.Pool drops items at random under the race detector")
	}
	var p BufferPool
	p.Put(p.Get(CopyBufferSize))
	if n := testing.AllocsPerRun(100, func() { p.Put(p.Get(CopyBufferSize)) }); n != 0 {
		t.Errorf("Get and Put: %v allocs, want 0", n)
	}
	s := p.Slices(CopyBufferSize)
	s.Put(s.Get())
	if n := testing.AllocsPerRun(100, func() { s.Put(s.Get()) }); n != 0 {
		t.Errorf("slice Get and Put: %v allocs, want 0", n)
	}
}

func TestBufferNegativeSize(t *testing.T) {
	var p BufferPool
	for name, fn := range map[string]func(){
		"Get":    func() { p.Get(-1) },
		"Slices": func() { p.Slices(-1) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s(-1) did not panic", name)
				}
			}()
			fn()
		}()
	}
}

// onlyReader hides io.WriterTo so Copy must use its buffer.
type onlyReader struct{ io.Reader }

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestBufferCopy(t *testing.T) {
	var p BufferPool
	payload := strings.Repeat("payload ", 10000)
	var dst bytes.Buffer
	n, err := p.Copy(onlyWriter{&dst}, onlyReader{strings.NewReader(payload)})
	if err != nil || n != int64(len(payload)) || dst.String() != payload {
		t.Fatalf("Copy = %d, %v; copied %d bytes", n, err, dst.Len())
	}
	if _, err := p.Copy(failingWriter{}, onlyReader{strings.NewReader(payload)}); err == nil {
		t.Fatal("Copy did not report the write error")
	}
}

// onlyWriter hides io.ReaderFrom so Copy must use its buffer.
type onlyWriter struct{ io.Writer }
