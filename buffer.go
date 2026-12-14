package conc

import (
	"fmt"
	"io"
	"math/bits"
	"sync"
)

const (
	// MinBufferSize is the capacity of the smallest [BufferPool] size class.
	MinBufferSize = 1 << minBufferShift
	// MaxBufferSize is the capacity of the largest [BufferPool] size class.
	// Larger buffers are allocated on demand and never retained.
	MaxBufferSize = 1 << maxBufferShift
	// CopyBufferSize is the buffer size [BufferPool.Copy] takes from the pool,
	// the same size [io.Copy] allocates.
	CopyBufferSize = 32 << 10

	minBufferShift = 9  // 512 B
	maxBufferShift = 20 // 1 MiB
	bufferClasses  = maxBufferShift - minBufferShift + 1
)

// BufferPool recycles byte buffers in power-of-two size classes from
// [MinBufferSize] to [MaxBufferSize], one [sync.Pool] per class. Use it for
// proxy copy buffers and per-request scratch space. The zero value is ready to
// use; a BufferPool is safe for concurrent use and must not be copied after
// first use.
//
// The pools hold *[]byte, so [BufferPool.Get] and [BufferPool.Put] do not
// allocate once the pool is warm. Like any [sync.Pool], idle buffers are
// released by the garbage collector, so a pool bounds nothing and never holds
// memory that is not being reused.
type BufferPool struct {
	classes [bufferClasses]sync.Pool
	holders sync.Pool // empty *[]byte headers for the slice adapter
}

// Get returns a buffer of length size from the smallest size class that fits.
// Its capacity is at least the class size, so the caller may reslice up to
// cap. The contents are not zeroed. A size above [MaxBufferSize] is allocated
// exactly and is dropped by Put. Get panics if size is negative.
func (p *BufferPool) Get(size int) *[]byte {
	class := getClass(size)
	if class < 0 {
		b := make([]byte, size)
		return &b
	}
	if bp, _ := p.classes[class].Get().(*[]byte); bp != nil {
		*bp = (*bp)[:size]
		return bp
	}
	b := make([]byte, size, MinBufferSize<<class)
	return &b
}

// Put returns a buffer to the pool. The buffer joins the largest size class
// its capacity covers, so any buffer of at least [MinBufferSize] is accepted;
// smaller and oversize buffers, and nil, are dropped. The caller must not use
// the buffer or the pointer after Put.
func (p *BufferPool) Put(b *[]byte) {
	if b == nil {
		return
	}
	if class := putClass(cap(*b)); class >= 0 {
		p.classes[class].Put(b)
	}
}

// Copy copies from src to dst like [io.Copy], using a [CopyBufferSize] buffer
// from the pool instead of allocating one. As with [io.CopyBuffer], the buffer
// is not used when src implements [io.WriterTo] or dst implements
// [io.ReaderFrom].
func (p *BufferPool) Copy(dst io.Writer, src io.Reader) (written int64, err error) {
	bp := p.Get(CopyBufferSize)
	defer p.Put(bp)
	return io.CopyBuffer(dst, src, *bp)
}

// Slices returns an adapter whose Get returns buffers of length size from p,
// for APIs that take buffers as plain slices. It satisfies
// [net/http/httputil.BufferPool], so a reverse proxy can copy response bodies
// with pooled buffers. Get and Put on the adapter do not allocate once warm.
// Slices panics if size is negative.
func (p *BufferPool) Slices(size int) *SlicePool {
	if size < 0 {
		panic(fmt.Sprintf("conc: negative buffer size %d", size))
	}
	return &SlicePool{pool: p, size: size}
}

// SlicePool hands out fixed-length buffers from a [BufferPool] as plain
// slices. Create one with [BufferPool.Slices]. It is safe for concurrent use.
type SlicePool struct {
	pool *BufferPool
	size int
}

// Get returns a buffer of the adapter's length. The contents are not zeroed.
func (s *SlicePool) Get() []byte {
	p := s.pool
	class := getClass(s.size)
	if class < 0 {
		return make([]byte, s.size)
	}
	if bp, _ := p.classes[class].Get().(*[]byte); bp != nil {
		b := (*bp)[:s.size]
		*bp = nil
		p.holders.Put(bp)
		return b
	}
	return make([]byte, s.size, MinBufferSize<<class)
}

// Put returns b to the underlying [BufferPool] under the same rules as
// [BufferPool.Put]. The caller must not use b after Put.
func (s *SlicePool) Put(b []byte) {
	class := putClass(cap(b))
	if class < 0 {
		return
	}
	p := s.pool
	bp, _ := p.holders.Get().(*[]byte)
	if bp == nil {
		bp = new([]byte)
	}
	*bp = b
	p.classes[class].Put(bp)
}

// getClass returns the index of the smallest class holding size bytes, or -1
// when size exceeds MaxBufferSize.
func getClass(size int) int {
	if size <= MinBufferSize {
		if size < 0 {
			panic(fmt.Sprintf("conc: negative buffer size %d", size))
		}
		return 0
	}
	if size > MaxBufferSize {
		return -1
	}
	return bits.Len(uint(size-1)) - minBufferShift
}

// putClass returns the index of the largest class a buffer of capacity c
// covers, or -1 when the buffer is too small or too large to keep.
func putClass(c int) int {
	if c < MinBufferSize || c > MaxBufferSize {
		return -1
	}
	return bits.Len(uint(c)) - 1 - minBufferShift
}
