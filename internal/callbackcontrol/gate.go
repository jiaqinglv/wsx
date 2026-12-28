package callbackcontrol

import (
	"context"
	"sync"
)

// Gate 是有界并发信号量。所有方法并发安全且不启动 goroutine；
// 零值与 nil 指针均安全但容量为 0（不分配槽位）。
type Gate struct {
	mu       sync.Mutex
	capacity int
	active   int
	waiters  int
	closed   bool
	closedCh chan struct{}
	changed  chan struct{}
}

// NewGate 创建容量为 capacity 的 Gate；capacity <= 0 返回 ErrInvalidCapacity。
func NewGate(capacity int) (*Gate, error) {
	if capacity <= 0 {
		return nil, ErrInvalidCapacity
	}
	return &Gate{
		capacity: capacity,
		closedCh: make(chan struct{}),
		changed:  make(chan struct{}),
	}, nil
}

// Capacity 返回容量；nil/零值返回 0。
func (g *Gate) Capacity() int {
	if g == nil {
		return 0
	}
	return g.capacity
}

// Active 返回当前占用槽位数；nil/零值返回 0。
func (g *Gate) Active() int {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active
}

// IsClosed 返回是否已关闭；nil 视为已关闭，零值未关闭。
func (g *Gate) IsClosed() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// Close 幂等关闭 Gate 并唤醒阻塞中的 Acquire；不影响已占用槽位的 Release。
func (g *Gate) Close() {
	if g == nil || g.capacity == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.closed = true
	close(g.closedCh)
}

// TryAcquire 非阻塞获取一个槽位。关闭返回 ErrClosed，容量已满返回 ErrWouldBlock。
func (g *Gate) TryAcquire() error {
	if g == nil {
		return ErrClosed
	}
	if g.capacity == 0 {
		return ErrWouldBlock
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ErrClosed
	}
	if g.active >= g.capacity {
		return ErrWouldBlock
	}
	g.active++
	return nil
}

// Acquire 阻塞获取一个槽位，直到成功、Gate 关闭或 ctx 完成。
// ctx 为 nil 时按 context.Background() 处理；超时/取消返回 ctx.Err()。
func (g *Gate) Acquire(ctx context.Context) error {
	return g.acquire(ctx, nil)
}

// acquire 与 Acquire 相同，并额外响应 stop 通道关闭（用于按连接 Sequencer.Close
// 中断仍在等待共享 Controller 槽位的任务）；stop 为 nil 表示不启用。
func (g *Gate) acquire(ctx context.Context, stop <-chan struct{}) error {
	if g == nil {
		return ErrClosed
	}
	if g.capacity == 0 {
		return ErrWouldBlock
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return ErrClosed
		}
		if g.active < g.capacity {
			g.active++
			g.mu.Unlock()
			return nil
		}
		changed := g.changed
		closedCh := g.closedCh
		g.waiters++
		g.mu.Unlock()
		var waitErr error
		select {
		case <-changed:
		case <-closedCh:
			waitErr = ErrClosed
		case <-stop:
			waitErr = ErrClosed
		case <-ctx.Done():
			waitErr = ctx.Err()
		}
		g.mu.Lock()
		g.waiters--
		g.mu.Unlock()
		if waitErr != nil {
			return waitErr
		}
	}
}

// Release 释放一个槽位，返回是否确实释放了一个已占用槽位；
// 重复释放、无占用、nil/零值均返回 false，不阻塞也不 panic。
func (g *Gate) Release() bool {
	if g == nil || g.capacity == 0 {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active == 0 {
		return false
	}
	g.active--
	if g.waiters > 0 {
		close(g.changed)
		g.changed = make(chan struct{})
	}
	return true
}
