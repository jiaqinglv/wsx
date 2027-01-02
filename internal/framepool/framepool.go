// Package framepool provides an opt-in, bounded, concurrency-safe pool of
// library-owned byte buffers for future frame-pool and zero-copy work.
//
// The pool never accepts user-owned slices for reuse implicitly. Buffers enter
// the pool only through a successful Put of a slice previously returned by
// Acquire from the same pool and still checked out.
// Callers own the lifecycle of every acquired buffer and must obey the
// writer-done invariant: do not call Put until all writes to the buffer have
// completed and no goroutine will read or write it again. Once Put returns
// true, ownership transfers to the pool and the caller must not use the slice
// or its contents. If Put returns false, the pool did not retain the buffer
// and ownership remains with the caller.
//
// The pool is created with New; the zero value is a safe but disabled pool
// whose Acquire calls all fail with nil and whose Put calls all discard. The
// pool does not rely on finalizers and holds no package-level mutable state.
package framepool

import (
	"errors"
	"fmt"
	"sync"
)

// ErrInvalidConfig is returned by New when a Config field is invalid.
var ErrInvalidConfig = errors.New("framepool: invalid config")

// Config controls the bounds and clearing behavior of a Pool.
//
// All numeric limits must be strictly positive; zero and negative values are
// rejected by New with ErrInvalidConfig. MaxTotalBytes may be smaller than
// MaxBufferBytes: buffers larger than MaxTotalBytes can still be acquired up
// to MaxBufferBytes, but Put will discard them instead of retaining them.
type Config struct {
	// MaxBuffers is the maximum number of buffers retained by the pool.
	MaxBuffers int
	// MaxBufferBytes is the maximum requested size for Acquire and the
	// maximum capacity for a buffer retained by Put.
	MaxBufferBytes int
	// MaxTotalBytes is the maximum sum of capacities of all retained buffers.
	MaxTotalBytes int
	// ClearOnPut zeroes the full capacity of a buffer before retaining it.
	// Clearing the full capacity (not just len) is a deliberate security
	// choice: callers may have written into spare capacity, and a later
	// consumer could append or reslice into that region.
	ClearOnPut bool
}

// Stats is a snapshot of pool counters and current occupancy.
//
// Acquire counts successful calls that returned a non-nil buffer. Reuse is
// the subset of Acquire calls served from retained buffers. Put counts all Put
// invocations; Release counts the subset that returned true and transferred
// ownership to the pool. Discard counts rejected oversized Acquire calls and
// Put invocations that returned false. Zero and negative Acquire sizes return
// nil without changing counters. CurrentBuffers and CurrentBytes describe the
// buffers retained by the pool at snapshot time.
type Stats struct {
	// Acquire 成功返回非 nil 缓冲的调用次数。
	Acquire uint64
	// Reuse 从池中复用缓冲的 Acquire 次数。
	Reuse uint64
	// Put 累计调用次数。
	Put uint64
	// Release 成功归还并移交所有权给池的次数。
	Release uint64
	// Discard 被拒绝的超限 Acquire 与未归还的 Put 次数。
	Discard uint64
	// CurrentBuffers 快照时池保留的缓冲数。
	CurrentBuffers int
	// CurrentBytes 快照时池保留缓冲的总容量。
	CurrentBytes int
}

// Pool is a bounded, concurrency-safe buffer pool. A Pool must be created by
// New for normal operation; the zero value is a disabled pool.
type Pool struct {
	mu           sync.Mutex
	cfg          Config
	free         [][]byte
	currentBytes int
	stats        Stats
	// checkedOut 记录当前由调用方独占、尚未成功归还的缓冲首字节指针。
	// 用于拒绝来源不明或重复 Put 的切片，避免同一底层数组被放入 free 两次
	// 造成两个调用方共享缓冲（ABA/UAF）。仅在 mu 保护下访问。
	checkedOut map[*byte]struct{}
}

// New validates cfg and returns a new Pool. It returns an error wrapping
// ErrInvalidConfig if any limit is zero or negative.
func New(cfg Config) (*Pool, error) {
	switch {
	case cfg.MaxBuffers <= 0:
		return nil, fmt.Errorf("%w: MaxBuffers must be > 0", ErrInvalidConfig)
	case cfg.MaxBufferBytes <= 0:
		return nil, fmt.Errorf("%w: MaxBufferBytes must be > 0", ErrInvalidConfig)
	case cfg.MaxTotalBytes <= 0:
		return nil, fmt.Errorf("%w: MaxTotalBytes must be > 0", ErrInvalidConfig)
	}
	return &Pool{cfg: cfg}, nil
}

// Acquire returns a slice with len == size and cap >= size.
//
// If size <= 0, Acquire returns nil without changing stats. If size exceeds
// Config.MaxBufferBytes, Acquire returns nil and increments Stats.Discard.
// Otherwise Acquire reuses a retained buffer when one has enough capacity or
// allocates a fresh buffer. The returned buffer belongs exclusively to the
// caller until it is successfully returned via Put.
func (p *Pool) Acquire(size int) []byte {
	if size <= 0 {
		return nil
	}

	p.mu.Lock()
	if size > p.cfg.MaxBufferBytes {
		p.stats.Discard++
		p.mu.Unlock()
		return nil
	}

	idx := -1
	for i, b := range p.free {
		if cap(b) >= size {
			idx = i
			break
		}
	}
	if idx >= 0 {
		b := p.free[idx]
		last := len(p.free) - 1
		p.free[idx] = p.free[last]
		p.free[last] = nil
		p.free = p.free[:last]
		p.currentBytes -= cap(b)
		p.stats.Acquire++
		p.stats.Reuse++
		out := b[:size]
		p.checkedOut[&out[0]] = struct{}{}
		p.mu.Unlock()
		return out
	}

	p.stats.Acquire++
	p.mu.Unlock()
	// 新缓冲分配在锁外执行，避免大块分配拖长临界区、放大并发 Acquire 的锁争用；
	// 统计已在锁内提交，语义与持锁分配一致。分配后再登记到在途集合。
	out := make([]byte, size)
	p.mu.Lock()
	if p.checkedOut == nil {
		p.checkedOut = make(map[*byte]struct{})
	}
	p.checkedOut[&out[0]] = struct{}{}
	p.mu.Unlock()
	return out
}

// Put releases a caller-owned buffer back to the pool.
//
// Put returns true only when the pool retains the buffer. It returns false
// and increments Stats.Discard for a nil buffer, a zero-capacity buffer, a
// buffer whose capacity exceeds Config.MaxBufferBytes, or a buffer that would
// exceed Config.MaxBuffers or Config.MaxTotalBytes. A rejected buffer is not
// added to the free list and is not modified. When ClearOnPut is set, an
// accepted buffer has its full capacity zeroed before being retained.
//
// Put only accepts a buffer previously returned by Acquire from the same pool
// and still checked out. A foreign slice, a slice whose first byte does not
// match a checked-out buffer, or an immediate duplicate Put of an already
// released buffer is discarded (returning false). The pool tracks checked-out
// buffers by first-byte pointer until they are released or rejected, which
// prevents foreign provenance and immediate double-Put ABA; callers that share
// buffers across goroutines should still use an owned lease wrapper whose
// Release is atomic (for example protocol.PooledBuffer) so a stale alias from
// an earlier checkout can never Put a later checkout of the same backing array.
// Callers must only call Put after all writes are complete. The pool does not
// use finalizers.
func (p *Pool) Put(buf []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stats.Put++

	if buf == nil {
		p.stats.Discard++
		return false
	}
	n := cap(buf)
	if n == 0 || n > p.cfg.MaxBufferBytes {
		p.stats.Discard++
		return false
	}
	if _, ok := p.checkedOut[&buf[:1][0]]; !ok {
		p.stats.Discard++
		return false
	}
	if len(p.free) >= p.cfg.MaxBuffers || p.currentBytes+n > p.cfg.MaxTotalBytes {
		p.stats.Discard++
		return false
	}

	delete(p.checkedOut, &buf[:1][0])
	if p.cfg.ClearOnPut {
		clear(buf[:n])
	}
	p.free = append(p.free, buf[:0])
	p.currentBytes += n
	p.stats.Release++
	return true
}

// Stats returns a concurrency-safe snapshot of pool counters and occupancy.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()

	s := p.stats
	s.CurrentBuffers = len(p.free)
	s.CurrentBytes = p.currentBytes
	return s
}
