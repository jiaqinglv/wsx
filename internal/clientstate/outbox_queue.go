package clientstate

import "sync"

// OutboxQueue 是客户端发送队列的严格有界队列封装，作为 channel-only Outbox[M]
// 的替代基础实现并存；它不依赖根包，不启动任何 goroutine，因此不存在 goroutine
// 泄漏或后台调度开销。
//
// 存储模型：
//   - 默认使用按需增长的紧凑环形缓冲（ring），容量上限在生命周期内固定为
//     NewOutboxQueue(capacity) 传入的 capacity；空闲/低水位连接只持有首条消息
//     所需的小缓冲，而不是预分配 capacity 个槽位，避免大连接数下过量常驻内存。
//   - Wait 返回可用于 select 的唤醒通知 channel（收到通知仅代表队列可能非空或
//     已关闭，消费方应配合 TryDequeue/Closed 使用），由根包 writeLoop 使用；
//     writer pool 路径仅使用 TryDequeue/Len，不触发任何 channel 分配。
//   - Recv 为了兼容旧 Outbox 的 channel 接收模式，在首次调用时惰性切换为
//     channel 支撑模式：把已存在的 ring 元素按 FIFO 迁入底层 channel 并返回该
//     channel；此后所有操作共享同一底层 channel。切换后内存行为与旧实现一致，
//     但只在调用方实际依赖 Recv 时才付出该成本。
//
// 语义与并发约定：
//   - 零值（未构造）表示未启用：Enabled 为 false，Recv/Wait 返回 nil，所有入队/
//     出队返回 false；Close/Closed 为无操作/false。
//   - NewOutboxQueue(capacity) 创建容量为 capacity 的有界队列（capacity 为 0 时
//     是 rendezvous 通道）；负数保持 make(chan) 的 panic 行为。容量在生命周期内
//     固定，不会无界分配。
//   - 多生产者/多消费者安全：TryEnqueue 与 TryDequeue 在内部互斥锁下串行化，
//     FIFO 顺序按入队串行化顺序确定；Recv 返回同一底层 channel，可与 TryDequeue
//     混合并发消费。所有入队/出队在锁下裁决后均为非阻塞操作。
//   - Recv 返回只读接收端，供 select 兼容旧 Outbox 的 writer 消费模式；队列关闭后
//     该 channel 被关闭，select 接收返回零值与 ok=false。
//   - Close 幂等且并发安全：首次 Close 在锁内标记关闭并丢弃所有待处理元素，随后
//     关闭底层 channel（若已切换）与 Wait 通知 channel；所有发送都在同一把锁内
//     检查 closed 并完成，因此不会出现 close/send 竞态 panic。关闭后 TryEnqueue
//     返回 false，TryDequeue 返回零值与 false，Recv 立即返回 ok=false。Close 返回
//     后状态与队列内容确定。
//   - Len/Cap 返回快照；并发下仅作观测，不作为准入依据。
type OutboxQueue[M any] struct {
	mu       sync.Mutex
	capacity int
	enabled  bool
	// channel 模式（ch != nil）：无缓冲队列（capacity==0）或 Recv 被调用后使用。
	ch chan M
	// ring 模式（ch == nil）：按需增长的环形缓冲，len(buf) <= capacity。
	buf  []M
	head int
	size int
	// grown 记录缓冲是否曾增长到超过 outboxShrinkThreshold，供清空时释放已压缩的
	// 大缓冲（即使低水位压缩后 len(buf) 已回落到小缓冲阈值内）。
	grown bool
	// notify 仅在 Wait 被调用后惰性创建；Close 时关闭以唤醒等待方。
	notify chan struct{}
	closed bool
}

const (
	outboxMinRingCap      = 4
	outboxShrinkThreshold = 16
)

// NewOutboxQueue 创建容量为 capacity 的已启用有界队列。
func NewOutboxQueue[M any](capacity int) *OutboxQueue[M] {
	q := &OutboxQueue[M]{capacity: capacity, enabled: true}
	if capacity <= 0 {
		// capacity < 0 保持 make(chan) 的 panic；capacity == 0 为无缓冲
		// rendezvous channel，直接使用 channel 模式。
		q.ch = make(chan M, capacity)
	}
	return q
}

// Enabled 报告队列是否已构造启用；零值与 nil 接收者返回 false。
func (q *OutboxQueue[M]) Enabled() bool { return q != nil && q.enabled }

// Len 返回当前队列长度快照；未启用队列返回 0。
func (q *OutboxQueue[M]) Len() int {
	if !q.Enabled() {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ch != nil {
		return len(q.ch)
	}
	return q.size
}

// Cap 返回队列容量；未启用队列返回 0。
func (q *OutboxQueue[M]) Cap() int {
	if !q.Enabled() {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ch != nil {
		return cap(q.ch)
	}
	return q.capacity
}

// Recv 返回用于 select 的接收端；未启用队列返回 nil（select 中永久禁用）。
// 首次调用会将队列惰性切换为 channel 支撑模式并迁移已有元素（保持 FIFO）。
func (q *OutboxQueue[M]) Recv() <-chan M {
	if !q.Enabled() {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ch != nil {
		return q.ch
	}
	ch := make(chan M, q.capacity)
	for q.size > 0 {
		ch <- q.popLocked()
	}
	q.buf = nil
	q.head = 0
	q.size = 0
	q.ch = ch
	if q.closed {
		close(ch)
	}
	q.signalLocked()
	return ch
}

// Wait 返回可用于 select 的唤醒通知 channel；收到通知表示队列可能已有元素或
// 已关闭，等待方应随后调用 TryDequeue/Closed 确认。未启用队列返回 nil。
// 队列关闭时该 channel 被关闭，select 会立即返回；多次调用返回同一 channel。
func (q *OutboxQueue[M]) Wait() <-chan struct{} {
	if !q.Enabled() {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.notify == nil {
		q.notify = make(chan struct{}, 1)
		if q.closed {
			close(q.notify)
			return q.notify
		}
		if q.lenLocked() > 0 {
			q.signalLocked()
		}
	}
	return q.notify
}

// Closed 报告队列是否已关闭；未启用队列返回 false。并发安全。
func (q *OutboxQueue[M]) Closed() bool {
	if !q.Enabled() {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}

// TryEnqueue 非阻塞入队。未启用、已关闭或队列已满时返回 false；成功返回 true。
// 对已关闭队列调用不会 panic。
func (q *OutboxQueue[M]) TryEnqueue(msg M) bool {
	if !q.Enabled() {
		return false
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return false
	}
	if q.ch != nil {
		select {
		case q.ch <- msg:
			q.signalLocked()
			q.mu.Unlock()
			return true
		default:
			q.mu.Unlock()
			return false
		}
	}
	if q.size >= q.capacity {
		q.mu.Unlock()
		return false
	}
	q.pushLocked(msg)
	q.signalLocked()
	q.mu.Unlock()
	return true
}

// TryDequeue 非阻塞出队。未启用、已关闭或队列为空时返回零值与 false；
// 成功返回队列元素与 true。
func (q *OutboxQueue[M]) TryDequeue() (msg M, ok bool) {
	if !q.Enabled() {
		return msg, false
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return msg, false
	}
	if q.ch != nil {
		select {
		case msg = <-q.ch:
			q.mu.Unlock()
			return msg, true
		default:
			q.mu.Unlock()
			return msg, false
		}
	}
	if q.size == 0 {
		q.mu.Unlock()
		return msg, false
	}
	msg = q.popLocked()
	q.shrinkLocked()
	q.mu.Unlock()
	return msg, true
}

// Drain 在队列锁内取走并返回当前全部待处理元素，保持队列开启；
// 未启用或队列为空时返回 nil。调用方需在锁外释放元素持有的预算/资源。
func (q *OutboxQueue[M]) Drain() []M {
	if !q.Enabled() {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.drainLocked()
}

// CloseAndDrain 幂等关闭队列，并返回首次关闭时被丢弃的待处理元素供调用方在锁外
// 释放资源；已关闭或未启用队列返回 nil。关闭后 Recv 立即返回 ok=false。
func (q *OutboxQueue[M]) CloseAndDrain() []M {
	if !q.Enabled() {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	drained := q.drainLocked()
	if q.ch == nil {
		q.buf = nil
		q.head = 0
		q.size = 0
	}
	q.closeLocked()
	return drained
}

// Close 幂等关闭队列：首次关闭丢弃所有待处理元素并关闭底层 channel（若已切换）
// 及 Wait 通知 channel，使 select 中的 Recv/Wait 立即返回；后续 Close 为无操作。
// 并发 Close/入队/出队安全，不会向已关闭 channel 发送或重复关闭。
func (q *OutboxQueue[M]) Close() {
	if !q.Enabled() {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	if q.ch != nil {
		_ = q.drainLocked()
	} else {
		q.buf = nil
		q.head = 0
		q.size = 0
	}
	q.closeLocked()
}

// closeLocked 关闭底层 channel 与通知 channel；调用方已设置 closed 并清空元素。
func (q *OutboxQueue[M]) closeLocked() {
	if q.ch != nil {
		close(q.ch)
	}
	if q.notify != nil {
		// 清空可能已缓冲的唤醒令牌，保证关闭后接收立即得到 ok=false。
		select {
		case <-q.notify:
		default:
		}
		close(q.notify)
	}
}

// lenLocked 在持锁状态下返回队列当前长度。
func (q *OutboxQueue[M]) lenLocked() int {
	if q.ch != nil {
		return len(q.ch)
	}
	return q.size
}

// signalLocked 非阻塞唤醒一个 Wait 等待方；未创建通知 channel 或已关闭时无操作。
func (q *OutboxQueue[M]) signalLocked() {
	if q.notify == nil || q.closed {
		return
	}
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// pushLocked 在持锁状态下追加消息并按需扩容环形缓冲。
func (q *OutboxQueue[M]) pushLocked(msg M) {
	if len(q.buf) == 0 {
		initial := outboxMinRingCap
		if initial > q.capacity {
			initial = q.capacity
		}
		q.buf = make([]M, initial)
	}
	if q.size == len(q.buf) {
		q.growLocked()
	}
	idx := q.head + q.size
	if idx >= len(q.buf) {
		idx -= len(q.buf)
	}
	q.buf[idx] = msg
	q.size++
}

// growLocked 在持锁状态下将环形缓冲容量翻倍（不超过上限）。
func (q *OutboxQueue[M]) growLocked() {
	newCap := len(q.buf) * 2
	if newCap > q.capacity {
		newCap = q.capacity
	}
	if newCap <= len(q.buf) {
		return
	}
	nb := make([]M, newCap)
	n := copy(nb, q.buf[q.head:])
	if n < q.size {
		copy(nb[n:], q.buf[:q.size-n])
	}
	q.buf = nb
	q.head = 0
	if newCap > outboxShrinkThreshold {
		q.grown = true
	}
}

// popLocked 在持锁状态下弹出队头消息并推进头指针。
func (q *OutboxQueue[M]) popLocked() (msg M) {
	msg = q.buf[q.head]
	var zero M
	q.buf[q.head] = zero
	q.head++
	if q.head == len(q.buf) {
		q.head = 0
	}
	q.size--
	if q.size == 0 {
		q.head = 0
	}
	return msg
}

// shrinkLocked 在持锁状态下回收曾经因突发积压增长出来的较大缓冲，避免慢消费者
// 瞬态峰值永久抬高每个连接的常驻内存：清空时释放，低水位（当前元素不足容量
// 1/4）时压缩到仍能容纳现有元素的最小 2 的幂容量；小缓冲保留以免高频入队/出队
// 反复分配。
func (q *OutboxQueue[M]) shrinkLocked() {
	if q.size == 0 {
		if q.grown || len(q.buf) > outboxShrinkThreshold {
			q.buf = nil
			q.head = 0
			q.grown = false
		}
		return
	}
	if len(q.buf) <= outboxShrinkThreshold {
		return
	}
	if q.size*4 > len(q.buf) {
		return
	}
	newCap := outboxMinRingCap
	for newCap < q.size {
		newCap *= 2
	}
	nb := make([]M, newCap)
	tail := q.buf[q.head:]
	if len(tail) > q.size {
		tail = tail[:q.size]
	}
	n := copy(nb, tail)
	if n < q.size {
		copy(nb[n:], q.buf[:q.size-n])
	}
	q.buf = nb
	q.head = 0
}

// drainLocked 在持锁状态下取出全部消息并重置队列。
func (q *OutboxQueue[M]) drainLocked() []M {
	n := q.lenLocked()
	if n == 0 {
		return nil
	}
	drained := make([]M, 0, n)
	if q.ch != nil {
		for {
			select {
			case msg := <-q.ch:
				drained = append(drained, msg)
			default:
				return drained
			}
		}
	}
	for q.size > 0 {
		drained = append(drained, q.popLocked())
	}
	q.shrinkLocked()
	return drained
}
