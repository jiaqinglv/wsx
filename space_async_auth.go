package ws

// 本文件实现空间异步广播的有界认证执行器（7b）：固定槽位、策略版本校验、
// 超时/panic/容量不足 fail-closed，以及任务级认证请求计数收敛。

import (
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
	resultCh      chan broadcastAuthResult
	deadline      time.Time

	mu               sync.Mutex
	callbackReturned bool
	abandoned        bool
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

// submitAuthRequest 尝试占用固定认证槽位并异步派发一次认证回调；槽位耗尽立即失败关闭。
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
		hub:           h,
		task:          task,
		space:         task.space,
		member:        member,
		auth:          auth,
		policyVersion: policyVersion,
		resultCh:      make(chan broadcastAuthResult, 1),
		deadline:      time.Now().Add(h.cfg.authTimeout),
	}
	go h.runAuthCallback(req)
	go h.settleAuthRequest(req)
}

// runAuthCallback 在独立 goroutine 中锁外执行用户回调并隔离 panic；
// 槽位仅在回调真实返回（含 panic recover）后释放。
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
	req.resultCh <- broadcastAuthResult{allowed: allowed, panicErr: panicErr}
}

// settleAuthRequest 等待回调结果/超时/任务终止，只执行一次 settle 决策。
func (h *spaceBroadcastHub) settleAuthRequest(req *broadcastAuthRequest) {
	timer := time.NewTimer(time.Until(req.deadline))
	defer timer.Stop()
	var ctxDone <-chan struct{}
	if req.task.ctx != nil {
		ctxDone = req.task.ctx.Done()
	}
	select {
	case res := <-req.resultCh:
		h.handleAuthCallbackResult(req, res, timer)
	case <-timer.C:
		h.finishAuthTimeout(req)
	case <-req.task.abortCh:
		h.finishAuthAborted(req)
	case <-ctxDone:
		h.finishAuthAborted(req)
	}
}

// handleAuthCallbackResult 处理回调结果并在 timer 已到期时按超时 fail-closed。
func (h *spaceBroadcastHub) handleAuthCallbackResult(req *broadcastAuthRequest, res broadcastAuthResult, timer *time.Timer) {
	if !timer.Stop() {
		h.finishAuthTimeout(req)
		return
	}
	h.finishAuthResult(req, res)
}

// 认证回调超时后按 fail-closed 标记残留、记录失败结果并调用 completeAuth 收敛任务。
func (h *spaceBroadcastHub) finishAuthTimeout(req *broadcastAuthRequest) {
	req.markAbandoned()
	if h.hub != nil {
		h.hub.RecordAuthTimeout()
	}
	req.task.recordOutcome(asyncSendFailed, req.member.id, newAsyncAuthFailure(errSpaceBroadcastAuthTimeout.Error(), errSpaceBroadcastAuthTimeout))
	h.completeAuth(req.task)
}

// 任务中止/取消时结束未决认证请求，记录取消/删除结果并调用 completeAuth 收敛任务。
func (h *spaceBroadcastHub) finishAuthAborted(req *broadcastAuthRequest) {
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
