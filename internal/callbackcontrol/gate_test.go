package callbackcontrol

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type gateWaitSignalContext struct {
	base    context.Context
	entered chan struct{}
	once    sync.Once
}

func newGateWaitSignalContext() (*gateWaitSignalContext, <-chan struct{}) {
	entered := make(chan struct{})
	return &gateWaitSignalContext{base: context.Background(), entered: entered}, entered
}

func (c *gateWaitSignalContext) Deadline() (time.Time, bool) { return c.base.Deadline() }
func (c *gateWaitSignalContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.base.Done()
}
func (c *gateWaitSignalContext) Err() error      { return c.base.Err() }
func (c *gateWaitSignalContext) Value(k any) any { return c.base.Value(k) }

func TestNewGateValidationAndCapacity(t *testing.T) {
	for _, cap := range []int{-1, 0} {
		g, err := NewGate(cap)
		if !errors.Is(err, ErrInvalidCapacity) || g != nil {
			t.Fatalf("NewGate(%d) = %v,%v", cap, g, err)
		}
	}
	g, err := NewGate(3)
	if err != nil || g.Capacity() != 3 || g.Active() != 0 || g.IsClosed() {
		t.Fatalf("NewGate(3) = cap %d active %d closed %v err %v", g.Capacity(), g.Active(), g.IsClosed(), err)
	}
}

func TestGateNilAndZeroValueSafety(t *testing.T) {
	var nilGate *Gate
	if nilGate.Capacity() != 0 || nilGate.Active() != 0 || !nilGate.IsClosed() {
		t.Fatal("nil Gate accessors")
	}
	if err := nilGate.TryAcquire(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil TryAcquire = %v", err)
	}
	if err := nilGate.Acquire(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Acquire = %v", err)
	}
	if nilGate.Release() {
		t.Fatal("nil Release should be false")
	}
	nilGate.Close() // must not panic

	var zero Gate
	if zero.Capacity() != 0 || zero.Active() != 0 || zero.IsClosed() {
		t.Fatal("zero Gate accessors")
	}
	if err := zero.TryAcquire(); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("zero TryAcquire = %v", err)
	}
	if err := zero.Acquire(context.Background()); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("zero Acquire = %v", err)
	}
	if zero.Release() {
		t.Fatal("zero Release should be false")
	}
	zero.Close()
	if zero.IsClosed() {
		t.Fatal("zero Close should be no-op")
	}
}

func TestGateTryAcquireReleaseExactlyOnce(t *testing.T) {
	g, _ := NewGate(2)
	if err := g.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire 1: %v", err)
	}
	if err := g.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire 2: %v", err)
	}
	if g.Active() != 2 {
		t.Fatalf("Active = %d", g.Active())
	}
	if err := g.TryAcquire(); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("TryAcquire full = %v", err)
	}
	if !g.Release() {
		t.Fatal("Release 1 should succeed")
	}
	if g.Active() != 1 {
		t.Fatalf("Active after release = %d", g.Active())
	}
	if !g.Release() {
		t.Fatal("Release remaining slot should succeed")
	}
	if g.Release() {
		t.Fatal("duplicate Release should fail")
	}
	if g.Active() != 0 {
		t.Fatalf("Active final = %d", g.Active())
	}
}

func TestGateAcquireSuccessNilContextAndCancelTimeout(t *testing.T) {
	g, _ := NewGate(1)
	if err := g.Acquire(nil); err != nil {
		t.Fatalf("Acquire nil ctx: %v", err)
	}
	if g.Active() != 1 {
		t.Fatalf("Active = %d", g.Active())
	}

	// 已取消的 ctx 在槽位已满时立即返回取消错误。
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.Acquire(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire canceled = %v", err)
	}

	// 槽位已满且带超时等待，返回 DeadlineExceeded。
	tctx, tcancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer tcancel()
	if err := g.Acquire(tctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire timeout = %v", err)
	}
	if !g.Release() {
		t.Fatal("release held slot")
	}
	// 释放后带取消 ctx 且未满时，预检查仍返回 ctx.Err。
	if err := g.Acquire(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire canceled free slot = %v", err)
	}
	// 正常获取。
	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	g.Release()
}

func TestGateCloseBehavior(t *testing.T) {
	g, _ := NewGate(1)
	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	// 阻塞等待者在 Close 时被唤醒。
	done := make(chan error, 1)
	waitCtx, entered := newGateWaitSignalContext()
	go func() { done <- g.Acquire(waitCtx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Acquire did not reach wait state")
	}
	g.Close()
	g.Close() // 幂等
	if !g.IsClosed() {
		t.Fatal("gate should be closed")
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("blocked Acquire = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Acquire did not wake on close")
	}
	if err := g.TryAcquire(); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryAcquire closed = %v", err)
	}
	if err := g.Acquire(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Acquire closed = %v", err)
	}
	// 关闭后已占用槽位仍可释放。
	if !g.Release() || g.Active() != 0 {
		t.Fatalf("Release after close active=%d", g.Active())
	}
	if g.Release() {
		t.Fatal("extra release should fail")
	}
}

func TestGateConcurrentBoundedAcquire(t *testing.T) {
	g, _ := NewGate(4)
	const workers = 64
	var accepted atomic.Int64
	var wg sync.WaitGroup
	proceed := make(chan struct{})
	ready := make(chan struct{}, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := g.TryAcquire(); err != nil {
				ready <- struct{}{}
				return
			}
			accepted.Add(1)
			ready <- struct{}{}
			<-proceed
			if !g.Release() {
				t.Error("Release failed")
			}
		}()
	}
	for i := 0; i < workers; i++ {
		<-ready
	}
	if got := accepted.Load(); got != 4 {
		t.Fatalf("accepted = %d, want 4", got)
	}
	if g.Active() != 4 {
		t.Fatalf("Active = %d, want 4", g.Active())
	}
	close(proceed)
	wg.Wait()
	if g.Active() != 0 {
		t.Fatalf("Active after workers = %d", g.Active())
	}
}

func TestGateConcurrentBlockingAcquire(t *testing.T) {
	g, _ := NewGate(2)
	if err := g.TryAcquire(); err != nil {
		t.Fatal(err)
	}
	if err := g.TryAcquire(); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	enteredCh := make(chan (<-chan struct{}), 2)
	for i := 0; i < 2; i++ {
		waitCtx, entered := newGateWaitSignalContext()
		enteredCh <- entered
		go func(ctx context.Context) { results <- g.Acquire(ctx) }(waitCtx)
	}
	for i := 0; i < 2; i++ {
		select {
		case entered := <-enteredCh:
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("blocked Acquire did not reach wait state")
			}
		case <-time.After(time.Second):
			t.Fatal("missing waiter signal context")
		}
	}
	g.Release()
	select {
	case err := <-results:
		if err != nil {
			t.Fatalf("woken Acquire = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Acquire not woken by release")
	}
	g.Release()
	select {
	case err := <-results:
		if err != nil {
			t.Fatalf("second woken Acquire = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second blocked Acquire not woken")
	}
	g.Release()
	g.Release() // 释放第二个初始占用槽位
	if g.Active() != 0 {
		t.Fatalf("Active = %d", g.Active())
	}
}
