package serverstate

import (
	"context"
	"errors"
	"sync"
)

// ErrStopActive 表示 StopState 仍有进行中的 Stop 尝试，不能 Reset。
var ErrStopActive = errors.New("serverstate: stop attempt active")

// StopAttempt 是一次 Stop 尝试的不可变标识与结果载体。
// done 在结果发布时关闭；Err 在 Complete 后稳定，旧 attempt 的等待者不会
// 因后续重试覆盖结果而看到新尝试的错误。
type StopAttempt struct {
	state *StopState
	seq   uint64
	done  chan struct{}
	err   error
}

// Seq 返回本次尝试的递增序号（Reset 后从 1 重新计数）。
func (a *StopAttempt) Seq() uint64 {
	return a.seq
}

// Done 返回在本次尝试完成时关闭的通知 channel。
func (a *StopAttempt) Done() <-chan struct{} {
	return a.done
}

// Completed 报告本次尝试是否已发布结果。
func (a *StopAttempt) Completed() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

// Err 返回本次尝试已发布的结果错误；未完成时为 nil。
func (a *StopAttempt) Err() error {
	a.state.mu.Lock()
	err := a.err
	a.state.mu.Unlock()
	return err
}

// Wait 阻塞等待本次尝试完成或 ctx 取消；ctx=nil 按 Background 处理。
// 不启动 goroutine、不持锁等待；返回尝试结果错误或 ctx.Err()。
func (a *StopAttempt) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-a.done:
		return a.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Complete 发布本 attempt 的结果；仅当它仍是当前活动 attempt 时成功且幂等。
func (a *StopAttempt) Complete(err error) bool {
	return a.state.completeAttempt(a, err)
}

// StopState 封装 Server Stop 调度状态：当前活动尝试（stopRunning）、完成通知
// （stopDone）、最近发布结果（stopErr）、尝试计数与阶段进度（StopProgress）。
//
// 零值可用；所有方法并发安全。Begin/Retry 原子决定新尝试 owner 或返回已有
// attempt 供并发调用方等待；Complete 发布结果并关闭对应 done，等待者无唤醒
// 丢失且旧 attempt 结果隔离。ErrStopCallbacksPending 等可重试语义不在内部
// 判断：调用方在失败时 Complete(err) 后保持 Lifecycle Stopping，成功时再
// FinishStop。内部仅使用叶子互斥锁 s.mu（嵌套 s.mu -> progress.mu），不持有
// 回调、不启动 goroutine、不在持锁时等待 channel。首次使用后不得复制。
type StopState struct {
	mu       sync.Mutex
	active   *StopAttempt
	err      error
	attempts uint64
	progress StopProgress
}

// StopSnapshot 是 StopState 的受锁只读快照。
type StopSnapshot struct {
	// Running 是否正在执行停止。
	Running bool
	Attempt uint64 // 当前活动尝试序号；空闲时为 0
	// Attempts 累计尝试次数。
	Attempts uint64
	// Err 最近已完成尝试的错误。
	Err error
	// Progress Stop 阶段进度快照。
	Progress StopProgressSnapshot
}

// Begin 加入当前活动尝试（owner=false），或在空闲时创建新尝试（owner=true）。
// 只有 owner 可调用 Complete；每次创建新尝试递增尝试计数。
func (s *StopState) Begin() (*StopAttempt, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return s.active, false
	}
	return s.startLocked(), true
}

// Retry 在已有历史尝试且当前空闲时创建新的重试尝试（owner=true）。
// 若存在活动尝试返回该 attempt,false；尚无任何尝试返回 nil,false，应改用 Begin。
func (s *StopState) Retry() (*StopAttempt, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return s.active, false
	}
	if s.attempts == 0 {
		return nil, false
	}
	return s.startLocked(), true
}

// startLocked 在锁内创建新的 Stop 尝试并递增序号。
func (s *StopState) startLocked() *StopAttempt {
	s.attempts++
	a := &StopAttempt{state: s, seq: s.attempts, done: make(chan struct{})}
	s.active = a
	return a
}

// Complete 发布当前活动尝试的结果并唤醒等待者；无活动尝试时返回 false。
// 结果错误持久化到 Error()/Snapshot()，直到下一次 Complete 或 Reset。
func (s *StopState) Complete(err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.completeLocked(s.active, err)
}

// completeAttempt 加锁完成指定尝试并发布结果。
func (s *StopState) completeAttempt(a *StopAttempt, err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.completeLocked(a, err)
}

// completeLocked 在锁内验证活动尝试并发布结果、唤醒等待者。
func (s *StopState) completeLocked(a *StopAttempt, err error) bool {
	if a == nil || s.active != a {
		return false
	}
	a.err = err
	s.err = err
	s.active = nil
	close(a.done)
	return true
}

// Wait 等待当前活动尝试（或空闲时立即返回最近发布结果）直到完成或 ctx 取消。
// 需要精确绑定某次尝试的并发调用方应使用 Begin 返回的 *StopAttempt.Wait。
func (s *StopState) Wait(ctx context.Context) error {
	s.mu.Lock()
	a := s.active
	if a == nil {
		err := s.err
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()
	return a.Wait(ctx)
}

// Error 返回最近一次已发布的结果错误（未完成或从未完成时为 nil）。
func (s *StopState) Error() error {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return err
}

// Running 报告当前是否有活动 Stop 尝试。
func (s *StopState) Running() bool {
	s.mu.Lock()
	running := s.active != nil
	s.mu.Unlock()
	return running
}

// Attempts 返回自零值/上次 Reset 以来的尝试次数。
func (s *StopState) Attempts() uint64 {
	s.mu.Lock()
	n := s.attempts
	s.mu.Unlock()
	return n
}

// Reset 在无活动尝试时清空结果、尝试计数与阶段进度；活动时返回 ErrStopActive。
func (s *StopState) Reset() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return ErrStopActive
	}
	s.err = nil
	s.attempts = 0
	s.progress.Reset()
	return nil
}

// Snapshot 返回在 s.mu 下一致读取的值快照（阶段快照嵌套 progress.mu）。
func (s *StopState) Snapshot() StopSnapshot {
	s.mu.Lock()
	snap := StopSnapshot{
		Running:  s.active != nil,
		Attempts: s.attempts,
		Err:      s.err,
		Progress: s.progress.Snapshot(),
	}
	if s.active != nil {
		snap.Attempt = s.active.seq
	}
	s.mu.Unlock()
	return snap
}

// StageDone 报告阶段是否已完成（委托 progress，锁序 s.mu -> progress.mu）。
func (s *StopState) StageDone(stage Stage) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.progress.StageDone(stage)
}

// MarkStageDone 持久化记录阶段已完成。
func (s *StopState) MarkStageDone(stage Stage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.progress.MarkStageDone(stage)
}

// SetLastErrorStage 记录最近失败阶段名。
func (s *StopState) SetLastErrorStage(stage string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.progress.SetLastErrorStage(stage)
}

// ClearLastErrorStage 清空最近失败阶段名。
func (s *StopState) ClearLastErrorStage() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.progress.ClearLastErrorStage()
}

// LastErrorStage 返回最近失败阶段名快照。
func (s *StopState) LastErrorStage() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.progress.LastErrorStage()
}
