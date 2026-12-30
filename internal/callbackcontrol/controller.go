package callbackcontrol

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/safecall"
)

// workerIdleTimeout 限制空闲执行协程的存活时间：持续负载下复用同一批有界 worker，
// 空闲后自动退出，避免未显式 Close 的 Controller 遗留常驻 goroutine。
const workerIdleTimeout = 100 * time.Millisecond

// Stats 是 Controller 的一致性快照。
type Stats struct {
	// Active 当前活跃回调数。
	Active int
	// Residual 超时后残留回调数。
	Residual int
	// Timeouts 超时次数。
	Timeouts uint64
	// Acquired 累计获取并发槽次数。
	Acquired uint64
	// Rejected 因并发满拒绝次数。
	Rejected uint64
}

// Controller 用有界 Gate 管理回调执行预算并统计超时与残余执行。
// 所有方法并发安全；nil/零值 Controller 安全，Do 返回 ErrClosed。
type Controller struct {
	gate     *Gate
	capacity int
	residual atomic.Int64
	timeouts atomic.Uint64
	acquired atomic.Uint64
	rejected atomic.Uint64

	poolMu     sync.Mutex
	idle       []*worker
	workers    int
	pending    []*task
	poolClosed bool
}

// New 创建容量为 capacity 的 Controller；capacity <= 0 返回 ErrInvalidCapacity。
func New(capacity int) (*Controller, error) {
	g, err := NewGate(capacity)
	if err != nil {
		return nil, err
	}
	return &Controller{gate: g, capacity: capacity}, nil
}

// Capacity 返回并发容量；nil/零值返回 0。
func (c *Controller) Capacity() int {
	if c == nil {
		return 0
	}
	return c.gate.Capacity()
}

// Close 幂等关闭控制器；已开始的回调仍会完成并释放槽位，后续 Do 被拒绝。
func (c *Controller) Close() {
	if c == nil {
		return
	}
	c.gate.Close()
	c.poolMu.Lock()
	if !c.poolClosed {
		c.poolClosed = true
		idle := c.idle
		c.idle = nil
		c.workers -= len(idle)
		for _, w := range idle {
			close(w.tasks)
		}
	}
	c.poolMu.Unlock()
}

// Stats 返回当前统计快照。Active 为占用槽位数，Residual 为已超时/放弃但仍运行的回调数。
func (c *Controller) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	return Stats{
		Active:   c.gate.Active(),
		Residual: int(c.residual.Load()),
		Timeouts: c.timeouts.Load(),
		Acquired: c.acquired.Load(),
		Rejected: c.rejected.Load(),
	}
}

// ResetStats 重置累计计数（Timeouts/Acquired/Rejected），保留 Active 与 Residual。
func (c *Controller) ResetStats() {
	if c == nil {
		return
	}
	c.timeouts.Store(0)
	c.acquired.Store(0)
	c.rejected.Store(0)
}

// Do 在有界槽位内执行 fn。
//   - timeout <= 0：同步执行 fn，不启动额外 goroutine。
//   - timeout > 0：在受跟踪的有界复用 worker 上执行 fn；成功返回 fn 的错误/panic 错误，
//     超时返回 ErrTimeout 并计入 Timeouts/Residual，槽位在 fn 真正结束后释放。
//
// ctx 取消会终止等待并返回 ctx.Err()；不会取消已运行的 fn，此时同样计入 Residual。
// fn panic 会被恢复为 *PanicError，不向调用方传播。
func (c *Controller) Do(ctx context.Context, timeout time.Duration, fn func()) error {
	return c.doImpl(ctx, nil, timeout, nil, fn, releaseHook{})
}

// DoWithGID 与 Do 语义一致，并将执行 fn 的 goroutine ID 作为参数传入，
// 供调用方在复用 worker 上缓存/记录回调归属，避免每次回调调用 runtime.Stack。
func (c *Controller) DoWithGID(ctx context.Context, timeout time.Duration, fn func(gid uint64)) error {
	return c.doImpl(ctx, nil, timeout, fn, nil, releaseHook{})
}

// doWithStop 与 do 相同，并在等待 Gate 准入时额外响应 stop 关闭（返回 ErrClosed），
// 但不取消已获准入并开始执行的 fn。
func (c *Controller) doWithStop(ctx context.Context, stop <-chan struct{}, timeout time.Duration, fn func(), onDone func()) error {
	return c.doImpl(ctx, stop, timeout, nil, fn, releaseHook{fn: onDone})
}

// doImpl 是回调并发控制核心：参数校验、准入、超时/取消裁决与资源回收。
func (c *Controller) doImpl(ctx context.Context, stop <-chan struct{}, timeout time.Duration, fnGID func(uint64), fn func(), hook releaseHook) error {
	finish := func(err error) error {
		hook.run()
		return err
	}
	if c == nil || c.gate == nil {
		return finish(ErrClosed)
	}
	if c.gate.IsClosed() {
		c.rejected.Add(1)
		return finish(ErrClosed)
	}
	if fn == nil && fnGID == nil {
		c.rejected.Add(1)
		return finish(ErrNilFunc)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		c.rejected.Add(1)
		return finish(err)
	}
	if stop != nil {
		select {
		case <-stop:
			c.rejected.Add(1)
			return finish(ErrClosed)
		default:
		}
	}
	if err := c.gate.acquire(ctx, stop); err != nil {
		c.rejected.Add(1)
		return finish(err)
	}
	c.acquired.Add(1)

	// 无超时路径直接在调用方 goroutine 执行并立即归还槽位，不经过 worker 队列。
	if timeout <= 0 {
		var err error
		if fnGID != nil {
			err = invokeGID(fnGID, safecall.CurrentGoroutineID())
		} else {
			err = invoke(fn)
		}
		c.gate.Release()
		return finish(err)
	}

	// 超时路径提交异步 worker；settle 在超时/取消时标记 abandoned 并计入 residual，
	// 回调仍可能在 worker 中继续运行，但不阻塞调用方返回。
	t := acquireTask(c, fnGID, fn, hook)
	c.enqueueTask(t)

	timer := acquireTimer(timeout)
	defer releaseTimer(timer)

	settle := func(timeoutFired bool, ctxErr error) error {
		t.mu.Lock()
		if t.finished {
			t.mu.Unlock()
			err := <-t.done
			recycleTask(t)
			return err
		}
		t.abandoned = true
		if timeoutFired {
			c.timeouts.Add(1)
		}
		c.residual.Add(1)
		t.mu.Unlock()
		if timeoutFired {
			return ErrTimeout
		}
		return ctxErr
	}

	select {
	case err := <-t.done:
		recycleTask(t)
		return err
	case <-timer.C:
		return settle(true, nil)
	case <-ctx.Done():
		return settle(false, ctx.Err())
	}
}

// releaseHook 描述异步任务真正结束时需要执行的释放动作（Sequencer 节点或自定义回调）。
type releaseHook struct {
	fn   func()
	seq  *Sequencer
	node *seqNode
}

// run 是 worker 主循环：消费任务、记录 goroutine ID 并在空闲超时后退出。
func (h releaseHook) run() {
	if h.seq != nil {
		h.seq.releaseNode(h.node)
	} else if h.fn != nil {
		h.fn()
	}
}

// task 是一次已获准入的异步回调；done 仅由执行该任务的 worker 写入一次。
// task 与 done 通过 sync.Pool 复用；放弃路径由 worker 回收，完成路径由调用方回收。
type task struct {
	ctrl  *Controller
	done  chan error
	fn    func()
	fnGID func(uint64)
	hook  releaseHook

	mu        sync.Mutex
	finished  bool
	abandoned bool
}

var taskPool = sync.Pool{
	New: func() any { return &task{done: make(chan error, 1)} },
}

// acquireTask 从对象池获取并初始化异步任务。
func acquireTask(c *Controller, fnGID func(uint64), fn func(), hook releaseHook) *task {
	t := taskPool.Get().(*task)
	t.ctrl = c
	t.fn = fn
	t.fnGID = fnGID
	t.hook = hook
	t.finished = false
	t.abandoned = false
	return t
}

// recycleTask 清空任务引用后归还对象池。
func recycleTask(t *task) {
	t.ctrl = nil
	t.fn = nil
	t.fnGID = nil
	t.hook = releaseHook{}
	t.finished = false
	t.abandoned = false
	taskPool.Put(t)
}

var timerPool sync.Pool

// acquireTimer 从对象池获取已停止的 time.Timer。
func acquireTimer(d time.Duration) *time.Timer {
	if v := timerPool.Get(); v != nil {
		t := v.(*time.Timer)
		t.Reset(d)
		return t
	}
	return time.NewTimer(d)
}

// releaseTimer 停止并排空 timer 后归还对象池。
func releaseTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	timerPool.Put(t)
}

// worker 是执行异步回调的常驻 worker 及其 goroutine ID。
type worker struct {
	ctrl  *Controller
	tasks chan *task
	gid   uint64
}

// enqueueTask 将已获准入的任务交给有界 worker：优先复用空闲 worker，
// 否则在容量内按需启动；容量用尽时进入有界 pending（由当前在跑 worker 完成后续接）。
func (c *Controller) enqueueTask(t *task) {
	c.poolMu.Lock()
	if n := len(c.idle); n > 0 {
		w := c.idle[n-1]
		c.idle[n-1] = nil
		c.idle = c.idle[:n-1]
		w.tasks <- t
		c.poolMu.Unlock()
		return
	}
	if c.workers < c.capacity {
		c.workers++
		w := &worker{ctrl: c, tasks: make(chan *task, 1)}
		c.poolMu.Unlock()
		go w.run(t)
		return
	}
	c.pending = append(c.pending, t)
	c.poolMu.Unlock()
}

// executeTask 执行任务、写回结果并回收已完成任务。
func (c *Controller) executeTask(w *worker, t *task) {
	err := invokeTask(t.fnGID, t.fn, w.gid)
	t.mu.Lock()
	t.finished = true
	wasAbandoned := t.abandoned
	t.mu.Unlock()
	if wasAbandoned {
		c.residual.Add(-1)
	}
	c.gate.Release()
	t.hook.run()
	if wasAbandoned {
		recycleTask(t)
		return
	}
	t.done <- err
}

// run 是 worker 主循环：消费任务、记录 goroutine ID 并在空闲超时后退出。
func (w *worker) run(initial *task) {
	w.gid = safecall.CurrentGoroutineID()
	c := w.ctrl
	t := initial
	timer := time.NewTimer(workerIdleTimeout)
	timer.Stop()
	defer timer.Stop()
	for {
		if t != nil {
			c.executeTask(w, t)
			t = nil
			continue
		}
		c.poolMu.Lock()
		if len(c.pending) > 0 {
			t = c.pending[0]
			c.pending[0] = nil
			c.pending = c.pending[1:]
			c.poolMu.Unlock()
			continue
		}
		if c.poolClosed {
			c.workers--
			c.poolMu.Unlock()
			return
		}
		c.idle = append(c.idle, w)
		c.poolMu.Unlock()

		timer.Reset(workerIdleTimeout)
		select {
		case task := <-w.tasks:
			timer.Stop()
			if task == nil {
				return
			}
			t = task
		case <-timer.C:
			c.poolMu.Lock()
			idx := -1
			for i := len(c.idle) - 1; i >= 0; i-- {
				if c.idle[i] == w {
					idx = i
					break
				}
			}
			if idx >= 0 {
				last := len(c.idle) - 1
				c.idle[idx] = c.idle[last]
				c.idle[last] = nil
				c.idle = c.idle[:last]
				c.workers--
				c.poolMu.Unlock()
				return
			}
			c.poolMu.Unlock()
			task := <-w.tasks
			if task == nil {
				return
			}
			t = task
		}
	}
}
