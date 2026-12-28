package connect

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

// trackingAfterFuncContext 实现 context.AfterFunc 可观察注册/注销状态，
// 用于验证连接关闭时确实注销上下文取消回调且后续取消不再触发回调。
type trackingAfterFuncContext struct {
	mu         sync.Mutex
	done       chan struct{}
	canceled   bool
	next       int
	callbacks  map[int]func()
	registered int
	stopped    int
	fired      int
}

func newTrackingAfterFuncContext() *trackingAfterFuncContext {
	return &trackingAfterFuncContext{
		done:      make(chan struct{}),
		callbacks: make(map[int]func()),
	}
}

func (c *trackingAfterFuncContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *trackingAfterFuncContext) Done() <-chan struct{}       { return c.done }
func (c *trackingAfterFuncContext) Value(any) any               { return nil }

func (c *trackingAfterFuncContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.canceled {
		return context.Canceled
	}
	return nil
}

func (c *trackingAfterFuncContext) AfterFunc(f func()) func() bool {
	c.mu.Lock()
	if c.canceled {
		c.mu.Unlock()
		go f()
		return func() bool { return false }
	}
	id := c.next
	c.next++
	c.callbacks[id] = f
	c.registered++
	c.mu.Unlock()
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if _, ok := c.callbacks[id]; !ok {
			return false
		}
		delete(c.callbacks, id)
		c.stopped++
		return true
	}
}

func (c *trackingAfterFuncContext) cancel() {
	c.mu.Lock()
	if c.canceled {
		c.mu.Unlock()
		return
	}
	c.canceled = true
	close(c.done)
	cbs := make([]func(), 0, len(c.callbacks))
	for _, f := range c.callbacks {
		cbs = append(cbs, f)
	}
	c.callbacks = nil
	c.fired += len(cbs)
	c.mu.Unlock()
	for _, f := range cbs {
		f()
	}
}

func (c *trackingAfterFuncContext) stats() (registered, stopped, pending, fired int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.registered, c.stopped, len(c.callbacks), c.fired
}

func TestContextWatchAfterFuncStoppedOnClose(t *testing.T) {
	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	ctx := newTrackingAfterFuncContext()
	c.baseContext = ctx
	var onCloseCalls atomic.Int32
	c.OnClose = func(int64, string) error {
		onCloseCalls.Add(1)
		return nil
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if reg, stopped, pending, fired := ctx.stats(); reg != 1 || stopped != 0 || pending != 1 || fired != 0 {
		t.Fatalf("after Start stats = reg:%d stopped:%d pending:%d fired:%d, want 1/0/1/0", reg, stopped, pending, fired)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if reg, stopped, pending, fired := ctx.stats(); reg != 1 || stopped != 1 || pending != 0 || fired != 0 {
		t.Fatalf("after Close stats = reg:%d stopped:%d pending:%d fired:%d, want 1/1/0/0", reg, stopped, pending, fired)
	}
	// 关闭后再取消上下文不得再次触发已注销的回调。
	ctx.cancel()
	if _, stopped, pending, fired := ctx.stats(); stopped != 1 || pending != 0 || fired != 0 {
		t.Fatalf("after late cancel stats = stopped:%d pending:%d fired:%d, want 1/0/0", stopped, pending, fired)
	}
	if got := onCloseCalls.Load(); got != 1 {
		t.Fatalf("OnClose calls = %d, want 1", got)
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer waitCancel()
	if err := c.waitContext(waitCtx); err != nil {
		t.Fatalf("listeners did not exit: %v", err)
	}

	t.Run("tracked cancel triggers close and releases listener", func(t *testing.T) {
		ts := newTestWSServer(t, nil)
		c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		ctx := newTrackingAfterFuncContext()
		c.baseContext = ctx
		var onCloseCalls atomic.Int32
		c.OnClose = func(int64, string) error {
			onCloseCalls.Add(1)
			return nil
		}
		if err := c.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		ctx.cancel()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = c.waitContext(waitCtx)
		waitCancel()
		if err != nil {
			t.Fatalf("listeners did not exit after tracked cancel: %v", err)
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("client status = %v, want CLOSED", status)
		}
		if got := onCloseCalls.Load(); got != 1 {
			t.Fatalf("OnClose calls = %d, want 1", got)
		}
		if _, _, pending, fired := ctx.stats(); pending != 0 || fired != 1 {
			t.Fatalf("after cancel stats = pending:%d fired:%d, want 0/1", pending, fired)
		}
	})
}

func TestContextCancelWaitsForCloseBeforeListenDone(t *testing.T) {
	ts := newTestWSServer(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
		ConnectUrl:    ts.wsURL,
		NoAuth:        true,
		HeartbeatTime: time.Hour,
	}, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var onCloseCalls atomic.Int32
	c.OnClose = func(int64, string) error {
		onCloseCalls.Add(1)
		close(entered)
		<-release
		return nil
	}
	if err := c.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	cancel()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("context cancel did not enter OnClose")
	}
	// watchContext 计数槽位保持语义：Close 未完成前 listenDone 不得关闭。
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	err = c.waitContext(waitCtx)
	waitCancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitContext during blocking OnClose err = %v, want DeadlineExceeded", err)
	}
	close(release)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 2*time.Second)
	err = c.waitContext(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatalf("listeners did not exit after OnClose release: %v", err)
	}
	if _, status := c.getConn(); status != ws.CLOSED {
		t.Fatalf("client status = %v, want CLOSED", status)
	}
	if got := onCloseCalls.Load(); got != 1 {
		t.Fatalf("OnClose calls = %d, want 1", got)
	}
}

func TestContextCancelAndCloseConcurrent(t *testing.T) {
	for i := 0; i < 16; i++ {
		ts := newTestWSServer(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			cancel()
			t.Fatalf("iteration %d dial failed: %v", i, err)
		}
		var onCloseCalls atomic.Int32
		c.OnClose = func(int64, string) error {
			onCloseCalls.Add(1)
			return nil
		}
		if err := c.Start(); err != nil {
			cancel()
			t.Fatalf("iteration %d Start failed: %v", i, err)
		}
		gate := make(chan struct{})
		closeRes := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-gate
			cancel()
		}()
		go func() {
			defer wg.Done()
			<-gate
			closeRes <- c.Close()
		}()
		close(gate)
		wg.Wait()
		if err := <-closeRes; err != nil {
			t.Fatalf("iteration %d Close err = %v", i, err)
		}
		cancel()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = c.waitContext(waitCtx)
		waitCancel()
		if err != nil {
			t.Fatalf("iteration %d waitContext err = %v", i, err)
		}
		if got := onCloseCalls.Load(); got != 1 {
			t.Fatalf("iteration %d OnClose calls = %d, want 1", i, got)
		}
	}
}

func TestContextCancelImmediatelyAfterStart(t *testing.T) {
	for i := 0; i < 16; i++ {
		ts := newTestWSServer(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		c, err := NewWebSocketClientWithContext(ctx, &ClientConfig{
			ConnectUrl:    ts.wsURL,
			NoAuth:        true,
			HeartbeatTime: time.Hour,
		}, nil)
		if err != nil {
			cancel()
			t.Fatalf("iteration %d dial failed: %v", i, err)
		}
		if err := c.Start(); err != nil {
			cancel()
			t.Fatalf("iteration %d Start failed: %v", i, err)
		}
		cancel()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = c.waitContext(waitCtx)
		waitCancel()
		if err != nil {
			t.Fatalf("iteration %d waitContext err = %v", i, err)
		}
		if _, status := c.getConn(); status != ws.CLOSED {
			t.Fatalf("iteration %d status = %v, want CLOSED", i, status)
		}
	}
}
