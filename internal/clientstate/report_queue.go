// Package clientstate 提供客户端内部状态容器；按状态域拆分纯数据结构与队列逻辑，
// 不依赖根包 ws，用户回调通过注入的 Execute 在锁外执行。
package clientstate

import "sync"

// DefaultReportQueueLimit 是错误上报队列的默认容量上限。
const DefaultReportQueueLimit = 64

// Execute 在队列锁外执行一次已出队的错误上报回调；由根包注入以接入
// GID 重入跟踪与 callbackScope。Execute 自身通常已隔离 panic/记录日志；
// 队列 loop 仍会兜底 recover 任意 Execute/handler panic，确保 worker 存活且 Done 必定关闭。
type Execute[E any] func(handler func(E, error), event E, err error)

// ReportTask 是一次待串行执行的错误上报任务；Done 在回调执行完成后关闭，
// 或被调用方在队列满淘汰时关闭。
type ReportTask[E any] struct {
	// Event 上报事件。
	Event E
	// Err 上报错误。
	Err error
	// Done 回调执行完成或队列淘汰时关闭的通知 channel。
	Done chan struct{}

	handler  func(E, error)
	critical bool
}

// ReportQueue 是单 worker 串行消费的有界错误上报队列，零值可用（容量使用 DefaultReportQueueLimit，
// execute 为 nil 时直接调用 handler）。队列满时非关键任务丢弃，关键任务可挤出一条非关键任务；
// 回调执行与 Done 关闭在锁外进行。
type ReportQueue[E any] struct {
	mu           sync.Mutex
	limit        int
	queue        []*ReportTask[E]
	wake         chan struct{}
	closed       bool
	workerActive bool
	execute      Execute[E]
}

// NewReportQueue 创建指定容量上限与执行器的上报队列；limit <= 0 使用 DefaultReportQueueLimit。
func NewReportQueue[E any](limit int, execute Execute[E]) *ReportQueue[E] {
	if limit <= 0 {
		limit = DefaultReportQueueLimit
	}
	return &ReportQueue[E]{limit: limit, execute: execute}
}

// effectiveLimitLocked 返回生效容量；零值队列使用默认值。
func (q *ReportQueue[E]) effectiveLimitLocked() int {
	if q.limit <= 0 {
		return DefaultReportQueueLimit
	}
	return q.limit
}

// wakeLocked 唤醒空闲 worker；调用方必须持有 q.mu。
func (q *ReportQueue[E]) wakeLocked() {
	if q.wake == nil {
		q.wake = make(chan struct{}, 1)
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// Enqueue 将任务加入有界队列。非关键任务在队列满时直接丢弃；关键任务可挤出
// 第一条非关键任务并通过返回值返回（由调用方在锁外关闭其 Done 并记录计数）；
// 全为关键任务且队列满时丢弃新任务。Enqueue 在队列锁内完成裁决，不执行回调/不关闭 Done。
func (q *ReportQueue[E]) Enqueue(handler func(E, error), event E, err error, critical bool) (*ReportTask[E], bool, *ReportTask[E]) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var evicted *ReportTask[E]
	if len(q.queue) >= q.effectiveLimitLocked() {
		if !critical {
			return nil, false, nil
		}
		dropIdx := -1
		for i := range q.queue {
			if !q.queue[i].critical {
				dropIdx = i
				break
			}
		}
		if dropIdx < 0 {
			return nil, false, nil
		}
		evicted = q.queue[dropIdx]
		copy(q.queue[dropIdx:], q.queue[dropIdx+1:])
		last := len(q.queue) - 1
		q.queue[last] = nil
		q.queue = q.queue[:last]
	}
	task := &ReportTask[E]{
		Event:    event,
		Err:      err,
		Done:     make(chan struct{}),
		handler:  handler,
		critical: critical,
	}
	q.queue = append(q.queue, task)
	q.wakeLocked()
	if !q.workerActive {
		q.workerActive = true
		go q.loop()
	}
	return task, true, evicted
}

// Stop 标记停止：若当前无排空任务且 worker 存活则唤醒让其退出；已入队任务仍会先排空，
// 之后 late Enqueue 会重新启动一次性 worker。
func (q *ReportQueue[E]) Stop() {
	q.mu.Lock()
	q.closed = true
	if q.workerActive && len(q.queue) == 0 {
		q.wakeLocked()
	}
	q.mu.Unlock()
}

// Len 返回当前队列中待处理任务数快照。
func (q *ReportQueue[E]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue)
}

// loop 串行消费队列任务；执行回调与关闭 Done 均在锁外。
func (q *ReportQueue[E]) loop() {
	for {
		q.mu.Lock()
		if len(q.queue) == 0 {
			if q.closed {
				q.workerActive = false
				q.mu.Unlock()
				return
			}
			wake := q.wake
			q.mu.Unlock()
			<-wake
			continue
		}
		task := q.queue[0]
		q.queue[0] = nil
		q.queue = q.queue[1:]
		if len(q.queue) == 0 {
			q.queue = nil
		}
		q.mu.Unlock()
		q.runTask(task)
	}
}

// runTask 在锁外执行单条任务并关闭 Done；兜底 recover Execute/handler panic，
// 避免 worker 退出后 workerActive 永久为 true 或等待方永远阻塞。
func (q *ReportQueue[E]) runTask(task *ReportTask[E]) {
	defer func() {
		_ = recover()
		close(task.Done)
	}()
	if q.execute != nil {
		q.execute(task.handler, task.Event, task.Err)
		return
	}
	task.handler(task.Event, task.Err)
}
