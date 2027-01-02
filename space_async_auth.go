package ws

// 本文件实现空间异步广播的有界认证执行器（7b）：固定槽位、策略版本校验、
// 超时/panic/容量不足 fail-closed，以及任务级认证请求计数收敛。

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// 7b 异步认证执行器内部错误；文本包含 auth 以映射到 BroadcastErrorCategoryAuth。
var (
	errSpaceBroadcastAuthDenied        = errors.New("space broadcast auth denied")
	errSpaceBroadcastAuthPanic         = errors.New("space broadcast auth panic")
	errSpaceBroadcastAuthTimeout       = errors.New("space broadcast auth timeout")
	errSpaceBroadcastAuthPolicyChanged = errors.New("space broadcast auth policy changed")
	errSpaceBroadcastAuthNotBound      = errors.New("space broadcast auth policy not bound")
)

// asyncAuthFailure 保留 auth 哨兵/ErrNotAuthenticated 错误链，同时让 Error 文本包含 auth
// 且不包含 "not authenticated"，以稳定归入 BroadcastErrorCategoryAuth。
type asyncAuthFailure struct {
	msg   string
	cause error
}

// Error 返回构造时传入的消息文本（调用方保证文案可归入 Auth 分类）。
func (e *asyncAuthFailure) Error() string { return e.msg }

// 返回认证失败聚合的底层错误链。
func (e *asyncAuthFailure) Unwrap() error { return e.cause }

// 构造同时保留哨兵与 ErrNotAuthenticated 的认证失败错误。
func newAsyncAuthFailure(msg string, sentinel error, extra ...error) error {
	causes := make([]error, 0, 2+len(extra))
	causes = append(causes, sentinel, ErrNotAuthenticated)
	causes = append(causes, extra...)
	return &asyncAuthFailure{msg: msg, cause: errors.Join(causes...)}
}

// broadcastAuthResult 是单次广播认证回调的结果。
type broadcastAuthResult struct {
	allowed  bool
	panicErr error
}

// broadcastAuthRequest 是提交给认证执行器的请求参数。
type broadcastAuthRequest struct {
	hub           *spaceBroadcastHub
	task          *broadcastTask
	space         *Space
	member        spaceMember
	auth          SpaceAuth
	policyVersion uint64
	deadline      time.Time

	mu               sync.Mutex
	callbackReturned bool
	abandoned        bool
	settled          bool
	stopCtx          func() bool

	// authTimeoutIndex 为集中超时最小堆中的下标（仅由 h.mu 保护）；-1 表示未登记。
	authTimeoutIndex int
}

// inAuthCallback 检查 gid 是否正在执行本任务的活动认证回调。
func (t *BroadcastTask) inAuthCallback(gid uint64) bool {
	if t == nil || gid == 0 {
		return false
	}
	t.authCallbacksMu.Lock()
	_, ok := t.authCallbacks[gid]
	t.authCallbacksMu.Unlock()
	return ok
}

// 记录正在执行本任务认证回调的 goroutine ID（支持嵌套计数）。
func (t *BroadcastTask) registerAuthCallback(gid uint64) {
	if t == nil || gid == 0 {
		return
	}
	t.authCallbacksMu.Lock()
	if t.authCallbacks == nil {
		t.authCallbacks = make(map[uint64]int)
	}
	t.authCallbacks[gid]++
	t.authCallbacksMu.Unlock()
}

// 移除一次认证回调 goroutine 记录。
func (t *BroadcastTask) unregisterAuthCallback(gid uint64) {
	if t == nil || gid == 0 {
		return
	}
	t.authCallbacksMu.Lock()
	if n := t.authCallbacks[gid]; n > 1 {
		t.authCallbacks[gid] = n - 1
	} else {
		delete(t.authCallbacks, gid)
	}
	t.authCallbacksMu.Unlock()
}

// trackAuthRequest 登记未决认证请求，供任务中止/取消/停止/删除时同步收敛。
func (t *broadcastTask) trackAuthRequest(req *broadcastAuthRequest) {
	if t == nil || req == nil {
		return
	}
	t.authCallbacksMu.Lock()
	if t.authReqs == nil {
		t.authReqs = make(map[*broadcastAuthRequest]struct{}, 4)
	}
	t.authReqs[req] = struct{}{}
	t.authCallbacksMu.Unlock()
}

// untrackAuthRequest 移除已收敛的认证请求登记。
func (t *broadcastTask) untrackAuthRequest(req *broadcastAuthRequest) {
	if t == nil || req == nil {
		return
	}
	t.authCallbacksMu.Lock()
	delete(t.authReqs, req)
	t.authCallbacksMu.Unlock()
}

// abortAuthRequests 在任务中止路径同步收敛所有未决认证请求（锁外逐一 settle）。
func (t *broadcastTask) abortAuthRequests() {
	if t == nil {
		return
	}
	t.authCallbacksMu.Lock()
	if len(t.authReqs) == 0 {
		t.authCallbacksMu.Unlock()
		return
	}
	reqs := make([]*broadcastAuthRequest, 0, len(t.authReqs))
	for req := range t.authReqs {
		reqs = append(reqs, req)
	}
	t.authCallbacksMu.Unlock()
	for _, req := range reqs {
		if req != nil && req.hub != nil {
			req.hub.finishAuthAborted(req)
		}
	}
}

// claimSettle 原子声明单次 settle 归属并同步清理请求登记；重复路径返回 false。
func (req *broadcastAuthRequest) claimSettle() bool {
	if req == nil {
		return false
	}
	req.mu.Lock()
	if req.settled {
		req.mu.Unlock()
		return false
	}
	req.settled = true
	task := req.task
	req.mu.Unlock()
	if task != nil {
		task.untrackAuthRequest(req)
	}
	return true
}

// setStopCtx 登记 ctx 取消监听；若请求已 settle 则立即注销回调避免泄漏。
func (req *broadcastAuthRequest) setStopCtx(stopCtx func() bool) {
	if req == nil || stopCtx == nil {
		return
	}
	req.mu.Lock()
	if req.settled {
		req.mu.Unlock()
		stopCtx()
		return
	}
	req.stopCtx = stopCtx
	req.mu.Unlock()
}

// stopAux 释放该请求的 ctx 取消监听并从集中超时最小堆摘除。
func (req *broadcastAuthRequest) stopAux() {
	if req == nil {
		return
	}
	req.mu.Lock()
	stopCtx := req.stopCtx
	req.stopCtx = nil
	req.mu.Unlock()
	if stopCtx != nil {
		stopCtx()
	}
	if req.hub != nil {
		req.hub.removeAuthTimeout(req)
	}
}

// markAbandoned 在请求已 settled 但回调尚未真实返回时登记有界残留。
func (req *broadcastAuthRequest) markAbandoned() {
	req.mu.Lock()
	if !req.callbackReturned && !req.abandoned {
		req.abandoned = true
		if req.hub != nil && req.hub.hub != nil {
			req.hub.hub.AddAuthResidual()
		}
	}
	req.mu.Unlock()
}

// submitAuthRequest 尝试占用固定认证槽位并提交一次认证回调到固定 worker 池；
// 槽位耗尽立即失败关闭。超时由 hub 集中超时轮调度，任务中止/取消/停止/删除经
// task.abortAuthRequests 同步收敛，ctx 取消经 context.AfterFunc 监听。
func (h *spaceBroadcastHub) submitAuthRequest(task *broadcastTask, auth SpaceAuth, policyVersion uint64, member spaceMember) {
	if h == nil || task == nil {
		return
	}
	if h.hub == nil || !h.hub.TryAcquireAuthSlot() {
		task.recordOutcome(asyncSendFailed, member.id, newAsyncAuthFailure(ErrSpaceBroadcastAuthCapacity.Error(), ErrSpaceBroadcastAuthCapacity))
		return
	}
	task.mu.Lock()
	task.pendingAuth++
	task.mu.Unlock()
	req := &broadcastAuthRequest{
		hub:              h,
		task:             task,
		space:            task.space,
		member:           member,
		auth:             auth,
		policyVersion:    policyVersion,
		deadline:         time.Now().Add(h.cfg.authTimeout),
		authTimeoutIndex: -1,
	}
	task.trackAuthRequest(req)
	// 安装 ctx 监听与集中超时登记后再做中止补判；各路径通过 claimSettle 互斥单次 settle。
	if ctx := task.ctx; ctx != nil && ctx.Done() != nil {
		req.setStopCtx(context.AfterFunc(ctx, func() {
			h.finishAuthAborted(req)
		}))
	}
	h.registerAuthTimeout(req)
	// 若中止在登记前已发生，requestAbort 未看到该请求，此处补判并立即收敛；
	// 已取得槽位的请求仍入队由固定 worker 执行回调，其迟回结果由 claimSettle 忽略
	// 并在回调真实返回后释放残留/槽位，避免队列丢失或槽位泄漏。
	if task.abortCh != nil {
		select {
		case <-task.abortCh:
			h.finishAuthAborted(req)
		default:
		}
	}
	h.enqueueAuthRequest(req)
}

// authWorkerLimit 返回归一化后的认证 worker 上限（默认 4，范围 1..64）。
func (h *spaceBroadcastHub) authWorkerLimit() int {
	limit := h.cfg.authWorkers
	if limit < 1 {
		limit = defaultSpaceBroadcastAuthWorkers
	}
	if limit > maxSpaceBroadcastAuthWorkers {
		limit = maxSpaceBroadcastAuthWorkers
	}
	return limit
}

// wakeAuthLocked 唤醒全部空闲认证 worker 重新检查队列/状态；调用方必须持有 h.mu。
func (h *spaceBroadcastHub) wakeAuthLocked() {
	if h.authWake != nil {
		close(h.authWake)
	}
	h.authWake = make(chan struct{})
}

// enqueueAuthRequest 将已取得槽位的请求按 FIFO 加入认证队列并按需补充固定 worker。
func (h *spaceBroadcastHub) enqueueAuthRequest(req *broadcastAuthRequest) {
	h.mu.Lock()
	if h.authWake == nil {
		h.authWake = make(chan struct{})
	}
	h.authQueue = append(h.authQueue, req)
	h.authInFlight++
	need := h.authWorkerLimit() - h.authWorkersRunning
	if need > len(h.authQueue) {
		need = len(h.authQueue)
	}
	if need > 0 {
		h.authWorkersRunning += need
		for i := 0; i < need; i++ {
			go h.authWorkerLoop()
		}
	}
	h.wakeAuthLocked()
	h.mu.Unlock()
}

// authWorkerLoop 是固定认证 worker 池成员：FIFO 消费队列请求，队列暂空但仍有在途
// 回调时等待唤醒以复用 worker；无在途请求或 hub 停止时退出且不泄漏 goroutine。
func (h *spaceBroadcastHub) authWorkerLoop() {
	defer h.authWorkerExited()
	for {
		h.mu.Lock()
		if len(h.authQueue) > 0 {
			req := h.authQueue[0]
			h.authQueue[0] = nil
			h.authQueue = h.authQueue[1:]
			if len(h.authQueue) == 0 {
				h.authQueue = nil
			}
			h.authWorkersBusy++
			h.mu.Unlock()
			h.runAuthCallback(req)
			h.mu.Lock()
			if h.authWorkersBusy > 0 {
				h.authWorkersBusy--
			}
			h.mu.Unlock()
			continue
		}
		if h.authInFlight == 0 || h.stoppingFlag.Load() {
			h.mu.Unlock()
			return
		}
		wake := h.authWake
		h.mu.Unlock()
		<-wake
	}
}

// authWorkerExited 递减认证 worker 计数并在停止且无等待中的空闲 worker 时收敛通知。
func (h *spaceBroadcastHub) authWorkerExited() {
	h.mu.Lock()
	if h.authWorkersRunning > 0 {
		h.authWorkersRunning--
	}
	h.maybeCloseWorkersDoneLocked()
	h.mu.Unlock()
}

// authCallbackDone 在回调（含结果收敛）真实返回后递减在途计数并释放空闲 worker。
func (h *spaceBroadcastHub) authCallbackDone() {
	h.mu.Lock()
	if h.authInFlight > 0 {
		h.authInFlight--
	}
	if h.authInFlight == 0 {
		h.wakeAuthLocked()
	}
	h.mu.Unlock()
}

// registerAuthTimeout 将请求登记到按 deadline 排序的集中超时最小堆并重设唯一定时器；
// 若登记并发期间请求已 settle，则立即摘除以避免遗留超时项。
func (h *spaceBroadcastHub) registerAuthTimeout(req *broadcastAuthRequest) {
	h.mu.Lock()
	h.pushAuthTimeoutLocked(req)
	h.scheduleAuthTimeoutLocked()
	h.mu.Unlock()
	req.mu.Lock()
	settled := req.settled
	req.mu.Unlock()
	if settled {
		h.removeAuthTimeout(req)
	}
}

// pushAuthTimeoutLocked 将请求追加到最小堆并按 deadline 上滤；调用方必须持有 h.mu。
func (h *spaceBroadcastHub) pushAuthTimeoutLocked(req *broadcastAuthRequest) {
	idx := len(h.authTimeouts)
	h.authTimeouts = append(h.authTimeouts, req)
	req.authTimeoutIndex = idx
	h.siftAuthTimeoutUpLocked(idx)
}

// swapAuthTimeoutLocked 交换最小堆两个槽位并同步回写下标。
func (h *spaceBroadcastHub) swapAuthTimeoutLocked(i, j int) {
	h.authTimeouts[i], h.authTimeouts[j] = h.authTimeouts[j], h.authTimeouts[i]
	h.authTimeouts[i].authTimeoutIndex = i
	h.authTimeouts[j].authTimeoutIndex = j
}

// siftAuthTimeoutUpLocked 自下标 i 向上维护最小堆性质。
func (h *spaceBroadcastHub) siftAuthTimeoutUpLocked(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !h.authTimeouts[i].deadline.Before(h.authTimeouts[parent].deadline) {
			break
		}
		h.swapAuthTimeoutLocked(i, parent)
		i = parent
	}
}

// siftAuthTimeoutDownLocked 自下标 i 向下维护最小堆性质。
func (h *spaceBroadcastHub) siftAuthTimeoutDownLocked(i int) {
	n := len(h.authTimeouts)
	for {
		left := 2*i + 1
		if left >= n {
			return
		}
		smallest := left
		if right := left + 1; right < n && h.authTimeouts[right].deadline.Before(h.authTimeouts[left].deadline) {
			smallest = right
		}
		if !h.authTimeouts[smallest].deadline.Before(h.authTimeouts[i].deadline) {
			return
		}
		h.swapAuthTimeoutLocked(i, smallest)
		i = smallest
	}
}

// removeAuthTimeout 从集中超时最小堆 O(log n) 摘除请求并按需重设/停止唯一定时器。
func (h *spaceBroadcastHub) removeAuthTimeout(req *broadcastAuthRequest) {
	h.mu.Lock()
	removed := h.removeAuthTimeoutLocked(req)
	if removed {
		h.scheduleAuthTimeoutLocked()
	}
	h.mu.Unlock()
}

// removeAuthTimeoutLocked 在持有 h.mu 时按登记下标摘除请求并维护堆性质。
func (h *spaceBroadcastHub) removeAuthTimeoutLocked(req *broadcastAuthRequest) bool {
	idx := req.authTimeoutIndex
	if idx < 0 || idx >= len(h.authTimeouts) || h.authTimeouts[idx] != req {
		return false
	}
	last := len(h.authTimeouts) - 1
	if idx != last {
		h.swapAuthTimeoutLocked(idx, last)
	}
	h.authTimeouts[last] = nil
	req.authTimeoutIndex = -1
	h.authTimeouts = h.authTimeouts[:last]
	if idx < last {
		h.siftAuthTimeoutUpLocked(idx)
		h.siftAuthTimeoutDownLocked(idx)
	}
	return true
}

// scheduleAuthTimeoutLocked 依据超时轮最早 deadline 创建/重置/停止唯一共享定时器。
func (h *spaceBroadcastHub) scheduleAuthTimeoutLocked() {
	if len(h.authTimeouts) == 0 {
		if h.authTimer != nil {
			h.authTimer.Stop()
			h.authTimer = nil
		}
		return
	}
	delay := time.Until(h.authTimeouts[0].deadline)
	if delay < 0 {
		delay = 0
	}
	if h.authTimer == nil {
		h.authTimer = time.AfterFunc(delay, h.authTimeoutTimerFired)
	} else {
		h.authTimer.Reset(delay)
	}
}

// authTimeoutTimerFired 由唯一共享定时器触发：锁内摘除全部到期请求并重设下一轮，
// 锁外逐一按超时 fail-closed 收敛。
func (h *spaceBroadcastHub) authTimeoutTimerFired() {
	now := time.Now()
	var expired []*broadcastAuthRequest
	h.mu.Lock()
	for len(h.authTimeouts) > 0 && !h.authTimeouts[0].deadline.After(now) {
		req := h.authTimeouts[0]
		h.removeAuthTimeoutLocked(req)
		expired = append(expired, req)
	}
	h.scheduleAuthTimeoutLocked()
	h.mu.Unlock()
	for _, req := range expired {
		h.finishAuthTimeout(req)
	}
}

// runAuthCallback 在固定池 worker 中锁外执行用户回调并隔离 panic；
// 槽位仅在回调真实返回（含 panic recover）后释放；回调返回时仍按 deadline
// 判定超时 fail-closed，避免集中轮询竞态下放行已过期回调结果。
func (h *spaceBroadcastHub) runAuthCallback(req *broadcastAuthRequest) {
	scope := &callbackScope{}
	gid := scope.goroutineID()
	req.task.registerAuthCallback(gid)
	allowed, panicErr := runUserCallbackBool(nil, "Space.SpaceAuth", func() bool {
		return req.auth(req.member.client)
	})
	req.task.unregisterAuthCallback(gid)

	req.mu.Lock()
	req.callbackReturned = true
	abandoned := req.abandoned
	req.mu.Unlock()
	if abandoned && h.hub != nil {
		h.hub.ReleaseAuthResidual()
	}
	if h.hub != nil {
		h.hub.ReleaseAuthSlot()
	}
	if !req.deadline.IsZero() && !time.Now().Before(req.deadline) {
		h.finishAuthTimeout(req)
	} else {
		h.finishAuthResult(req, broadcastAuthResult{allowed: allowed, panicErr: panicErr})
	}
	h.authCallbackDone()
}

// 认证回调超时后按 fail-closed 标记残留、记录失败结果并调用 completeAuth 收敛任务。
func (h *spaceBroadcastHub) finishAuthTimeout(req *broadcastAuthRequest) {
	if !req.claimSettle() {
		return
	}
	req.stopAux()
	req.markAbandoned()
	if h.hub != nil {
		h.hub.RecordAuthTimeout()
	}
	req.task.recordOutcome(asyncSendFailed, req.member.id, newAsyncAuthFailure(errSpaceBroadcastAuthTimeout.Error(), errSpaceBroadcastAuthTimeout))
	h.completeAuth(req.task)
}

// 任务中止/取消时结束未决认证请求，记录取消/删除结果并调用 completeAuth 收敛任务。
func (h *spaceBroadcastHub) finishAuthAborted(req *broadcastAuthRequest) {
	if !req.claimSettle() {
		return
	}
	req.stopAux()
	req.markAbandoned()
	status, aborted, sampleErr := req.task.abortedOutcome()
	if !aborted {
		status = asyncSendCanceled
		sampleErr = ErrBroadcastCanceled
	}
	req.task.recordOutcome(status, req.member.id, sampleErr)
	h.completeAuth(req.task)
}

// 按认证执行结果（中止/拒绝/panic/策略版本失配/允许后最终入队）记录结果并收敛请求。
func (h *spaceBroadcastHub) finishAuthResult(req *broadcastAuthRequest, res broadcastAuthResult) {
	if !req.claimSettle() {
		return
	}
	req.stopAux()
	task := req.task
	if status, aborted, sampleErr := task.abortedOutcome(); aborted {
		task.recordOutcome(status, req.member.id, sampleErr)
		h.completeAuth(task)
		return
	}
	if res.panicErr != nil || !res.allowed {
		if h.hub != nil {
			h.hub.RecordAuthRejected()
		}
		var err error
		if res.panicErr != nil {
			err = newAsyncAuthFailure(fmt.Sprintf("%s: %v", errSpaceBroadcastAuthPanic.Error(), res.panicErr),
				errSpaceBroadcastAuthPanic, res.panicErr)
		} else {
			err = newAsyncAuthFailure(errSpaceBroadcastAuthDenied.Error(), errSpaceBroadcastAuthDenied)
		}
		task.recordOutcome(asyncSendFailed, req.member.id, err)
		h.completeAuth(task)
		return
	}
	if req.space == nil || req.space.policyVersion.Load() != req.policyVersion {
		if h.hub != nil {
			h.hub.RecordAuthRejected()
		}
		task.recordOutcome(asyncSendFailed, req.member.id,
			newAsyncAuthFailure(errSpaceBroadcastAuthPolicyChanged.Error(), errSpaceBroadcastAuthPolicyChanged))
		h.completeAuth(task)
		return
	}
	sendRes := req.member.client.sendPreparedForSpaceAsync(req.space, req.member.token, task.messageType, task.data, task.requireAuth, task.frame, task)
	if sendRes.status == asyncSendFailed && isAsyncAuthRejection(sendRes.err) {
		if h.hub != nil {
			h.hub.RecordAuthRejected()
		}
	}
	h.recordAsyncSendResult(task, req.member.id, sendRes)
	h.completeAuth(task)
}

// 判断错误是否属于异步认证拒绝/失败类别。
func isAsyncAuthRejection(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errSpaceBroadcastAuthPolicyChanged) ||
		errors.Is(err, errSpaceBroadcastAuthNotBound) ||
		errors.Is(err, ErrNotAuthenticated)
}

// completeAuth 减少任务在途认证请求计数，并在所有批次/认证 settled 后唯一触发终态收敛。
func (h *spaceBroadcastHub) completeAuth(task *broadcastTask) {
	task.mu.Lock()
	if task.pendingAuth > 0 {
		task.pendingAuth--
	}
	claim := task.pendingBatches == 0 && task.pendingAuth == 0 && !task.finishing && !task.finished
	if claim {
		task.finishing = true
	}
	task.mu.Unlock()
	if claim {
		h.finishClaimed(task)
	}
}
