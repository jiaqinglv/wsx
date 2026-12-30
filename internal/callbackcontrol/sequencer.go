package callbackcontrol

import (
	"context"
	"sync"
	"time"
)

// Sequencer 串行化单个逻辑通道（例如单连接）上的回调执行顺序。
// 后提交的任务必须等待前一个任务真正执行结束（含超时/取消后仍运行的残留）
// 才可开始；多个 Sequencer 可共享同一个 Controller 复用全局有界并发与统计。
// Sequencer 不启动常驻 goroutine，Close 拒绝后续与排队任务但不影响正在执行的任务。
type Sequencer struct {
	ctrl     *Controller
	mu       sync.Mutex
	closed   bool
	closedCh chan struct{}
	head     *seqNode
	tail     *seqNode
	// inline 复用无竞争（head == nil）时唯一头节点，避免每条串行回调分配 node+channel。
	inline seqNode
}

// seqNode 是入站回调顺序链中的节点，通过 ready channel 串行唤醒后继。
type seqNode struct {
	ready chan struct{}
	prev  *seqNode
	next  *seqNode
}

// NewSequencer 创建共享 ctrl 的有序链；ctrl 为 nil/零值时 Do 返回 ErrClosed。
func NewSequencer(ctrl *Controller) *Sequencer {
	return &Sequencer{
		ctrl:     ctrl,
		closedCh: make(chan struct{}),
	}
}

// Close 幂等关闭 Sequencer：后续 Do 与排队等待任务被拒绝，正在执行的任务继续完成。
func (s *Sequencer) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.closedCh != nil {
		close(s.closedCh)
	}
}

// Do 按提交顺序串行执行 fn。
//   - 等待前驱任务期间受 ctx、Sequencer.Close 与 Controller.Close 约束，未获准入时
//     计入 Rejected 且不调用 fn；ctx 超时/取消返回 ctx.Err()，关闭返回 ErrClosed。
//   - 准入后按 Controller.Do 语义执行；timeout 仅约束本次回调执行，提前返回不解除
//     顺序约束，后驱任务仍等待 fn 真正返回。
func (s *Sequencer) Do(ctx context.Context, timeout time.Duration, fn func()) error {
	return s.do(ctx, timeout, nil, fn)
}

// DoWithGID 与 Do 语义一致，并将实际执行 fn 的 goroutine ID 传入 fn；
// timeout > 0 时由 Controller 复用的 worker 执行，timeout <= 0 时在调用方 goroutine 执行。
func (s *Sequencer) DoWithGID(ctx context.Context, timeout time.Duration, fn func(gid uint64)) error {
	return s.do(ctx, timeout, fn, nil)
}

// do 在顺序链中排队并在前序完成后执行回调。
func (s *Sequencer) do(ctx context.Context, timeout time.Duration, fnGID func(uint64), fn func()) error {
	if s == nil || s.ctrl == nil || s.ctrl.gate == nil {
		return ErrClosed
	}
	if s.isClosed() {
		s.ctrl.rejected.Add(1)
		return ErrClosed
	}
	if fn == nil && fnGID == nil {
		s.ctrl.rejected.Add(1)
		return ErrNilFunc
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		s.ctrl.rejected.Add(1)
		return err
	}
	node, err := s.enqueue()
	if err != nil {
		s.ctrl.rejected.Add(1)
		return err
	}

	if node.ready != nil {
		select {
		case <-node.ready:
		case <-ctx.Done():
			s.releaseNode(node)
			s.ctrl.rejected.Add(1)
			return ctx.Err()
		case <-s.closedCh:
			s.releaseNode(node)
			s.ctrl.rejected.Add(1)
			return ErrClosed
		case <-s.ctrl.gate.closedCh:
			s.releaseNode(node)
			s.ctrl.rejected.Add(1)
			return ErrClosed
		}
	}

	if err := ctx.Err(); err != nil {
		s.releaseNode(node)
		s.ctrl.rejected.Add(1)
		return err
	}
	if s.stopped() {
		s.releaseNode(node)
		s.ctrl.rejected.Add(1)
		return ErrClosed
	}
	if fnGID != nil {
		return s.ctrl.doImpl(ctx, s.closedCh, timeout, fnGID, nil, releaseHook{seq: s, node: node})
	}
	return s.ctrl.doImpl(ctx, s.closedCh, timeout, nil, fn, releaseHook{seq: s, node: node})
}

// isClosed 报告 Sequencer 是否已关闭。
func (s *Sequencer) isClosed() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed || s.ctrl.gate.IsClosed()
}

// stopped 报告 Sequencer 是否已停止接纳新节点。
func (s *Sequencer) stopped() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed || s.ctrl.gate.IsClosed()
}

// enqueue 在当前顺序链尾追加节点并返回新节点。
func (s *Sequencer) enqueue() (*seqNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ctrl.gate.IsClosed() {
		return nil, ErrClosed
	}
	if s.head == nil {
		n := &s.inline
		n.ready = nil
		n.prev = nil
		n.next = nil
		s.head = n
		s.tail = n
		return n, nil
	}
	n := &seqNode{ready: make(chan struct{})}
	n.prev = s.tail
	s.tail.next = n
	s.tail = n
	return n, nil
}

// releaseNode 释放节点并唤醒后继节点。
func (s *Sequencer) releaseNode(n *seqNode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.head == n {
		s.head = n.next
		if s.head != nil {
			s.head.prev = nil
			close(s.head.ready)
		} else {
			s.tail = nil
		}
		return
	}
	n.prev.next = n.next
	if n.next != nil {
		n.next.prev = n.prev
	}
	if s.tail == n {
		s.tail = n.prev
	}
}
