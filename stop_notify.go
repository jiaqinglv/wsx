package ws

// 本文件实现 Stop/Close 异步通知协调：有界终端槽准入、通知器 worker、
// 错误队列关键优先与关闭结果聚合；纯配置归一化/等待辅助委托 internal/stopnotify。

import (
	"context"
	"github.com/jiaqinglv/wsx/internal/stopnotify"
	"sync"
	"time"
)

const (
	maxStopNotifyWorkers        = stopnotify.MaxWorkers
	maxStopNotifyQueueSize      = stopnotify.MaxQueueSize
	maxStopNotifyErrorQueueSize = stopnotify.MaxErrorQueueSize
	maxStopNotifyTimeoutSeconds = stopnotify.MaxTimeoutSeconds
)

// stopNotifyConfig 为归一化后的 Stop/Close 异步通知配置快照。
type stopNotifyConfig struct {
	mode           string
	workers        int
	queueSize      int
	errorQueueSize int
	timeout        time.Duration
}

// normalizeStopNotifyConfig 将配置归一化为有效值；nil/手工未 ApplyDefaults 的配置按默认值处理。
func normalizeStopNotifyConfig(cfg *WSConfig) stopNotifyConfig {
	var mode string
	var workers, queueSize, errorQueueSize, timeoutSeconds int
	if cfg != nil {
		mode = cfg.StopNotifyMode
		workers = cfg.StopNotifyWorkers
		queueSize = cfg.StopNotifyQueueSize
		errorQueueSize = cfg.StopNotifyErrorQueueSize
		timeoutSeconds = cfg.StopNotifyTimeoutSeconds
	}
	out := stopnotify.Normalize(mode, workers, queueSize, errorQueueSize, timeoutSeconds)
	return stopNotifyConfig{
		mode:           out.Mode,
		workers:        out.Workers,
		queueSize:      out.QueueSize,
		errorQueueSize: out.ErrorQueueSize,
		timeout:        out.Timeout,
	}
}

// 返回客户端生效的 Stop 通知配置快照（nil 客户端返回默认同步配置）。
func (c *Client) effectiveStopNotifyConfig() stopNotifyConfig {
	if c == nil {
		return normalizeStopNotifyConfig(nil)
	}
	return normalizeStopNotifyConfig(c.effectiveConfig())
}

// stopNotifyTerminalTask 是异步停止通知的终端回调任务。
type stopNotifyTerminalTask struct {
	entry   *closingEntry
	client  *Client
	outcome *closeOutcome
}

// stopNotifyErrorTask 是异步停止通知的错误回调任务。
type stopNotifyErrorTask struct {
	client  *Client
	handler func(EventError, error)
	event   EventError
	err     error
}

// stopNotifier 是 Server 拥有的固定有界异步通知器（仅 async 模式懒创建）。
// 终端队列由终端槽预准入保证不会溢出/丢弃；错误队列固定容量并保留关键错误。
type stopNotifier struct {
	server         *Server
	workers        int
	queueSize      int
	errorQueueSize int

	mu               sync.Mutex
	cond             *sync.Cond
	terminalQueue    []*stopNotifyTerminalTask // 环形缓冲区（len 为容量，空时置 nil）
	terminalHead     int                       // 终端环形缓冲区首个槽位下标
	terminalCount    int                       // 终端环形缓冲区有效任务数
	errorQueue       []*stopNotifyErrorTask    // 环形缓冲区（len 为容量，空时置 nil）
	errorHead        int                       // 环形缓冲区首个槽位下标
	errorSpan        int                       // 从 errorHead 起占用的槽位数（含被淘汰的 nil 槽）
	errorLive        int                       // 仍在队列中的有效错误任务数
	activeErrClients map[*Client]int
	slotsInUse       int
	stopping         bool
	slotWake         chan struct{}
	workersLeft      int
	exitCh           chan struct{}
}

// 读取当前已创建的异步 Stop 通知器（可能为 nil）。
func (s *Server) currentStopNotifier() *stopNotifier {
	if s == nil {
		return nil
	}
	s.stopNotifyMu.Lock()
	n := s.stopNotify
	s.stopNotifyMu.Unlock()
	return n
}

// errStopNotifierStopped 表示异步 Stop 通知器已进入 stopping（shutdown 后不再接收新任务）。
var errStopNotifierStopped = stopnotify.ErrNotifierStopped

// prepareStopNotifier 返回（必要时懒创建）Server 通知器；Server 已 stopped 或通知器已 stopping 时返回 nil。
func (s *Server) prepareStopNotifier(cfg stopNotifyConfig) (*stopNotifier, bool) {
	if s == nil {
		return nil, false
	}
	if s.stateValue() == serverStateStopped {
		return nil, false
	}
	s.stopNotifyMu.Lock()
	if s.stateValue() == serverStateStopped {
		s.stopNotifyMu.Unlock()
		return nil, false
	}
	if s.stopNotify != nil {
		n := s.stopNotify
		n.mu.Lock()
		stopping := n.stopping
		n.mu.Unlock()
		s.stopNotifyMu.Unlock()
		if stopping {
			return nil, false
		}
		return n, true
	}
	n := &stopNotifier{
		server:           s,
		workers:          cfg.workers,
		queueSize:        cfg.queueSize,
		errorQueueSize:   cfg.errorQueueSize,
		activeErrClients: make(map[*Client]int),
		slotWake:         make(chan struct{}),
		workersLeft:      cfg.workers,
		exitCh:           make(chan struct{}),
	}
	n.cond = sync.NewCond(&n.mu)
	s.stopNotify = n
	s.stopNotifyMu.Unlock()
	for i := 0; i < cfg.workers; i++ {
		go n.worker()
	}
	return n, true
}

// broadcastSlotWakeLocked 释放终端槽后广播唤醒所有准入等待者；调用方需持有 n.mu。
func (n *stopNotifier) broadcastSlotWakeLocked() {
	close(n.slotWake)
	n.slotWake = make(chan struct{})
}

// 幂等关闭 closingEntry.done，通知等待关闭结果的一方。
func closeClosingEntryDoneLocked(entry *closingEntry) {
	if entry == nil || entry.done == nil {
		return
	}
	select {
	case <-entry.done:
	default:
		close(entry.done)
	}
}

// 将 ErrStopCallbacksPending 与附加错误合并（保留 errors.Is 链）。
func joinPendingErrors(base ...error) error {
	return stopnotify.JoinPending(ErrStopCallbacksPending, base...)
}

// admitStopCallback 在 closingMu -> notify.mu 锁序内原子检查终端槽并提交关闭所有权。
// 返回 owner=true 表示本次调用成功提交并拥有资源清理/终态提交职责；false 表示复用已提交条目。
func (s *Server) admitStopCallback(
	ctx context.Context,
	c *Client,
	outcome *closeOutcome,
	notify *stopNotifier,
	deadline time.Time,
	attempt uint64,
) (*closingEntry, bool, error) {
	if s == nil || c == nil || notify == nil {
		return nil, false, nil
	}
	countedFull := false
	// 循环在 closingMu -> notify.mu 锁序下检查/预占终端槽；槽满时先释放两把锁再等待 slotWake。
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				s.stopCallbackWaitTimeout.Add(1)
				return nil, false, joinPendingErrors(err)
			}
		}
		s.closingMu.Lock()
		entry := s.closingClients[c.ID]
		if entry != nil && entry.client == c && entry.slotState == closingSlotAdmitted && entry.outcome != nil {
			s.closingMu.Unlock()
			return entry, false, nil
		}
		notify.mu.Lock()
		if notify.stopping {
			notify.mu.Unlock()
			s.closingMu.Unlock()
			return nil, false, errStopNotifierStopped
		}
		if notify.slotsInUse < notify.queueSize {
			// 槽位可用时初始化/复用 closingEntry 并置 admitted，重复 Close 复用同一关闭结果。
			if entry == nil {
				entry = &closingEntry{done: make(chan struct{}), state: closingClientQueued}
				if s.closingClients == nil {
					s.closingClients = make(map[int64]*closingEntry)
				}
				s.closingClients[c.ID] = entry
			}
			entry.client = c
			entry.outcome = outcome
			entry.slotState = closingSlotAdmitted
			entry.admitAttempt = attempt
			entry.committed = true
			entry.finalized = false
			entry.submitted = false
			entry.firstErr = nil
			if entry.state != closingClientRunning {
				entry.state = closingClientRunning
			}
			if entry.startedAt.IsZero() {
				entry.startedAt = time.Now()
			}
			notify.slotsInUse++
			notify.mu.Unlock()
			s.closingMu.Unlock()
			return entry, true, nil
		}
		// 仅在首次观察到槽满时计数，避免等待期间重复累加 queueFull。
		if !countedFull {
			s.stopNotifyQueueFull.Add(1)
			countedFull = true
		}
		wake := notify.slotWake
		notify.mu.Unlock()
		s.closingMu.Unlock()
		if err := waitForStopSlot(ctx, wake, deadline); err != nil {
			s.stopCallbackWaitTimeout.Add(1)
			return nil, false, joinPendingErrors(err)
		}
	}
}

var errStopSlotWaitTimeout = stopnotify.ErrSlotWaitTimeout

// 等待终端槽位唤醒/ctx/截止时间；委托 internal/stopnotify 实现。
func waitForStopSlot(ctx context.Context, wake <-chan struct{}, deadline time.Time) error {
	return stopnotify.WaitForSlot(ctx, wake, deadline)
}

// submitStopTerminal 将已提交的终端通知入队；终端槽预准入保证队列容量不会溢出或阻塞。
// 通知器已停止/不可用时返回明确错误，由调用方同步完成回调与终态释放，避免槽位/资源滞留。
func (s *Server) submitStopTerminal(entry *closingEntry) error {
	if s == nil || entry == nil || entry.outcome == nil || entry.client == nil {
		return nil
	}
	notify := s.currentStopNotifier()
	if notify == nil {
		return errStopNotifierStopped
	}
	s.closingMu.Lock()
	notify.mu.Lock()
	if notify.stopping {
		notify.mu.Unlock()
		s.closingMu.Unlock()
		// 通知器已停止：同步完成 OnClosed/finalize 以释放槽位与关闭信号，再返回明确错误。
		entry.client.finalizeCallbackPhase(entry.outcome, s, true, false, entry)
		return errStopNotifierStopped
	}
	if !entry.submitted {
		entry.submitted = true
		notify.appendTerminalLocked(&stopNotifyTerminalTask{
			entry:   entry,
			client:  entry.client,
			outcome: entry.outcome,
		})
		notify.cond.Signal()
	}
	notify.mu.Unlock()
	s.closingMu.Unlock()
	return nil
}

// releaseStopCallback 在 finalize 后释放终端槽恰好一次，并按 worker/finalize 完成情况清理 closingEntry。
func (s *Server) releaseStopCallback(entry *closingEntry, firstErr error) {
	if s == nil || entry == nil {
		return
	}
	notify := s.currentStopNotifier()
	s.closingMu.Lock()
	if entry.slotState != closingSlotAdmitted || entry.finalized {
		s.closingMu.Unlock()
		return
	}
	if notify != nil {
		notify.mu.Lock()
	}
	entry.finalized = true
	entry.firstErr = firstErr
	if notify != nil {
		if notify.slotsInUse > 0 {
			notify.slotsInUse--
		}
		notify.broadcastSlotWakeLocked()
		notify.cond.Broadcast()
	}
	if entry.client != nil {
		if existing := s.closingClients[entry.client.ID]; existing == entry && (!entry.hasStopWorker || entry.workerDone) {
			delete(s.closingClients, entry.client.ID)
			closeClosingEntryDoneLocked(entry)
		}
	}
	if notify != nil {
		notify.mu.Unlock()
	}
	s.closingMu.Unlock()
}

// 按客户端 ID 查询 closingEntry 快照。
func (s *Server) closingEntryByID(id int64) *closingEntry {
	if s == nil {
		return nil
	}
	s.closingMu.Lock()
	entry := s.closingClients[id]
	s.closingMu.Unlock()
	return entry
}

// 按客户端指针身份查询 closingEntry（防止同 ID 新连接误匹配）。
func (s *Server) closingEntryForClient(c *Client) *closingEntry {
	if s == nil || c == nil {
		return nil
	}
	s.closingMu.Lock()
	defer s.closingMu.Unlock()
	entry := s.closingClients[c.ID]
	if entry != nil && entry.client == c {
		return entry
	}
	return nil
}

// 等待客户端资源清理完成（优先 closingEntry 的 outcome）。
func (s *Server) waitClientResourceReady(ctx context.Context, c *Client, deadline time.Time) error {
	if s == nil || c == nil {
		return nil
	}
	if entry := s.closingEntryForClient(c); entry != nil && entry.slotState == closingSlotAdmitted && entry.outcome != nil {
		return waitOutcomeResourceDone(ctx, entry.outcome, deadline, s)
	}
	if o := c.currentCloseOutcome(); o != nil {
		return waitOutcomeResourceDone(ctx, o, deadline, s)
	}
	return nil
}

// abortStopCallbackAdmission 释放已提交但无需回调的重复准入槽位（并发关闭竞态收敛）。
func (s *Server) abortStopCallbackAdmission(entry *closingEntry, outcome *closeOutcome) {
	if s == nil || entry == nil {
		return
	}
	var err error
	if outcome != nil {
		select {
		case <-outcome.closeDone:
			err = outcomeFinalError(outcome)
		default:
			select {
			case <-outcome.resourceDone:
				err = outcome.baseErr
			default:
			}
		}
	}
	s.releaseStopCallback(entry, err)
}

// 聚合 closeOutcome 的基础/回调/panic 错误为最终错误。
func outcomeFinalError(o *closeOutcome) error {
	if o == nil {
		return nil
	}
	return joinNonNilErrors(o.baseErr, o.callbackErr, o.panicErr)
}

// terminalAtLocked 返回逻辑下标 i 对应的终端环形物理槽位；调用方需持有 n.mu。
func (n *stopNotifier) terminalAtLocked(i int) *stopNotifyTerminalTask {
	idx := n.terminalHead + i
	if idx >= len(n.terminalQueue) {
		idx -= len(n.terminalQueue)
	}
	return n.terminalQueue[idx]
}

// appendTerminalLocked 将终端任务追加到环形队列尾部；调用方需持有 n.mu。
func (n *stopNotifier) appendTerminalLocked(task *stopNotifyTerminalTask) {
	if n.terminalCount == 0 {
		n.terminalQueue = []*stopNotifyTerminalTask{task}
		n.terminalHead = 0
		n.terminalCount = 1
		return
	}
	if n.terminalCount == len(n.terminalQueue) {
		buf := make([]*stopNotifyTerminalTask, len(n.terminalQueue)*2)
		for i := 0; i < n.terminalCount; i++ {
			buf[i] = n.terminalAtLocked(i)
		}
		n.terminalQueue = buf
		n.terminalHead = 0
	}
	idx := n.terminalHead + n.terminalCount
	if idx >= len(n.terminalQueue) {
		idx -= len(n.terminalQueue)
	}
	n.terminalQueue[idx] = task
	n.terminalCount++
}

// popTerminalLocked 从环形队列头部取出终端任务；空队列返回 nil。调用方需持有 n.mu。
func (n *stopNotifier) popTerminalLocked() *stopNotifyTerminalTask {
	if n.terminalCount == 0 {
		return nil
	}
	task := n.terminalQueue[n.terminalHead]
	n.terminalQueue[n.terminalHead] = nil
	n.terminalHead++
	if n.terminalHead == len(n.terminalQueue) {
		n.terminalHead = 0
	}
	n.terminalCount--
	if n.terminalCount == 0 {
		n.terminalQueue = nil
		n.terminalHead = 0
	}
	return task
}

// terminalQueueDepthLocked 返回当前待派发终端任务数；调用方需持有 n.mu。
func (n *stopNotifier) terminalQueueDepthLocked() int {
	return n.terminalCount
}

// normalizeErrorRingLocked 处理 errorQueue 被直接置 nil（复位）时的元数据一致性。
func (n *stopNotifier) normalizeErrorRingLocked() {
	if n.errorQueue == nil {
		n.errorHead = 0
		n.errorSpan = 0
		n.errorLive = 0
	}
}

// errorSlotLocked 返回逻辑下标 i 对应的环形物理槽位；调用方需持有 n.mu。
func (n *stopNotifier) errorSlotLocked(i int) int {
	idx := n.errorHead + i
	if idx >= len(n.errorQueue) {
		idx -= len(n.errorQueue)
	}
	return idx
}

// errorAtLocked 返回逻辑下标 i 对应的错误任务；调用方需持有 n.mu。
func (n *stopNotifier) errorAtLocked(i int) *stopNotifyErrorTask {
	return n.errorQueue[n.errorSlotLocked(i)]
}

// trimErrorHeadLocked 跳过队首已淘汰的 nil 槽并回收空队列存储。
func (n *stopNotifier) trimErrorHeadLocked() {
	for n.errorSpan > 0 && n.errorAtLocked(0) == nil {
		n.errorHead++
		if n.errorHead == len(n.errorQueue) {
			n.errorHead = 0
		}
		n.errorSpan--
	}
	if n.errorLive == 0 {
		n.errorQueue = nil
		n.errorHead = 0
		n.errorSpan = 0
	}
}

// ensureErrorRingSpaceLocked 在环形缓冲区占满容量时压缩 nil 槽或按需扩容。
func (n *stopNotifier) ensureErrorRingSpaceLocked() {
	if n.errorSpan < len(n.errorQueue) {
		return
	}
	oldCap := len(n.errorQueue)
	newCap := oldCap
	if n.errorLive == oldCap {
		newCap = oldCap * 2
	}
	buf := make([]*stopNotifyErrorTask, newCap)
	j := 0
	for i := 0; i < n.errorSpan; i++ {
		if task := n.errorAtLocked(i); task != nil {
			buf[j] = task
			j++
		}
	}
	n.errorQueue = buf
	n.errorHead = 0
	n.errorSpan = j
}

// appendErrorLocked 将任务追加到错误环形队列尾部；调用方需持有 n.mu。
func (n *stopNotifier) appendErrorLocked(task *stopNotifyErrorTask) {
	if n.errorLive == 0 {
		n.errorQueue = []*stopNotifyErrorTask{task}
		n.errorHead = 0
		n.errorSpan = 1
		n.errorLive = 1
		return
	}
	n.ensureErrorRingSpaceLocked()
	idx := n.errorHead + n.errorSpan
	if idx >= len(n.errorQueue) {
		idx -= len(n.errorQueue)
	}
	n.errorQueue[idx] = task
	n.errorSpan++
	n.errorLive++
}

// removeErrorAtLocked 删除逻辑下标 i 的任务并以 nil 槽占位；
// 队首删除后立即前移，后续出队均摊 O(1)。
func (n *stopNotifier) removeErrorAtLocked(i int) *stopNotifyErrorTask {
	slot := n.errorSlotLocked(i)
	task := n.errorQueue[slot]
	n.errorQueue[slot] = nil
	n.errorLive--
	if i == 0 {
		n.trimErrorHeadLocked()
	}
	return task
}

// enqueueStopNotifyError 将错误通知放入有界错误队列；满时淘汰非关键错误并计数，关键错误优先保留。
func (s *Server) enqueueStopNotifyError(c *Client, handler func(EventError, error), event EventError, err error, cfg stopNotifyConfig) bool {
	if s == nil || c == nil || handler == nil || err == nil {
		return false
	}
	notify, ok := s.prepareStopNotifier(cfg)
	if !ok || notify == nil {
		return false
	}
	notify.mu.Lock()
	if notify.stopping {
		notify.mu.Unlock()
		return false
	}
	notify.normalizeErrorRingLocked()
	if notify.errorLive >= notify.errorQueueSize {
		if !isCriticalReportEvent(event) {
			s.stopNotifyDropped.Add(1)
			notify.mu.Unlock()
			return true
		}
		dropIdx := -1
		for i := 0; i < notify.errorSpan; i++ {
			queued := notify.errorAtLocked(i)
			if queued == nil {
				continue
			}
			if !isCriticalReportEvent(queued.event) {
				dropIdx = i
				break
			}
		}
		if dropIdx < 0 {
			s.stopNotifyDropped.Add(1)
			notify.mu.Unlock()
			return true
		}
		notify.removeErrorAtLocked(dropIdx)
		s.stopNotifyDropped.Add(1)
	}
	notify.appendErrorLocked(&stopNotifyErrorTask{
		client:  c,
		handler: handler,
		event:   event,
		err:     err,
	})
	notify.cond.Signal()
	notify.mu.Unlock()
	return true
}

// pickErrorLocked 选择首个所属客户端未在派发中的错误任务，保证同客户端错误串行且保持顺序。
// 调用方需持有 n.mu。
func (n *stopNotifier) pickErrorLocked() int {
	n.normalizeErrorRingLocked()
	for i := 0; i < n.errorSpan; i++ {
		task := n.errorAtLocked(i)
		if task == nil {
			continue
		}
		if n.activeErrClients[task.client] == 0 {
			return i
		}
	}
	return -1
}

// 异步通知 worker 主循环：优先消费终端队列，其次串行派发每客户端错误队列。
func (n *stopNotifier) worker() {
	scope := &callbackScope{}
	gid := scope.goroutineID()
	for {
		n.mu.Lock()
		n.normalizeErrorRingLocked()
		var term *stopNotifyTerminalTask
		var errTask *stopNotifyErrorTask
		if term = n.popTerminalLocked(); term != nil {
			// 终端任务优先派发（FIFO 由环形队列保证）。
		} else if idx := n.pickErrorLocked(); idx >= 0 {
			errTask = n.removeErrorAtLocked(idx)
			n.activeErrClients[errTask.client]++
		} else {
			if n.stopping && n.terminalCount == 0 && n.errorLive == 0 {
				n.workersLeft--
				if n.workersLeft == 0 {
					close(n.exitCh)
				}
				n.mu.Unlock()
				return
			}
			n.cond.Wait()
			n.mu.Unlock()
			continue
		}
		n.mu.Unlock()
		if term != nil {
			n.runTerminalTask(term)
			continue
		}
		if errTask != nil {
			n.runErrorTask(errTask, gid)
			n.mu.Lock()
			delete(n.activeErrClients, errTask.client)
			n.cond.Broadcast()
			n.mu.Unlock()
		}
	}
}

// 执行终端关闭通知任务（OnClosed）并 finalize closeOutcome。
func (n *stopNotifier) runTerminalTask(task *stopNotifyTerminalTask) {
	if task == nil || task.client == nil {
		return
	}
	task.client.finalizeCallbackPhase(task.outcome, n.server, true, true, task.entry)
}

// 在当前 worker 串行上下文执行单客户端 OnError 回调并隔离 panic。
func (n *stopNotifier) runErrorTask(task *stopNotifyErrorTask, gid uint64) {
	c := task.client
	c.enterReportCallback(gid)
	defer c.leaveReportCallback(gid)
	panicErr := c.runCallbackWithGID("Client.OnError", gid, func() {
		task.handler(task.event, task.err)
	})
	if panicErr != nil && n.server != nil {
		n.server.stopNotifyPanics.Add(1)
	}
}

// shutdownStopNotifier 在 Stop 成功后通知固定 worker 排空退出（失败/pending 时不调用）。
func (s *Server) shutdownStopNotifier(deadline time.Time) {
	if s == nil {
		return
	}
	s.stopNotifyMu.Lock()
	notify := s.stopNotify
	if notify == nil {
		// 记录已 shutdown（stopping 哨兵），阻止后续懒创建新 worker 永久阻塞。
		notify = &stopNotifier{
			server:           s,
			activeErrClients: make(map[*Client]int),
			slotWake:         make(chan struct{}),
			stopping:         true,
			exitCh:           make(chan struct{}),
		}
		notify.cond = sync.NewCond(&notify.mu)
		close(notify.exitCh)
		s.stopNotify = notify
		s.stopNotifyMu.Unlock()
		return
	}
	notify.mu.Lock()
	notify.stopping = true
	notify.broadcastSlotWakeLocked()
	notify.cond.Broadcast()
	exitCh := notify.exitCh
	notify.mu.Unlock()
	s.stopNotifyMu.Unlock()
	if deadline.IsZero() {
		<-exitCh
		return
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		select {
		case <-exitCh:
		default:
		}
		return
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-exitCh:
	case <-timer.C:
	}
}
