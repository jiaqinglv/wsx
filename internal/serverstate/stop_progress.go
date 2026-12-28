package serverstate

import "sync"

// Stage 是 Stop 流程阶段索引（跨重试持久化记录已完成阶段）。
type Stage uint8

const (
	StagePrecheck Stage = iota
	StageHeartbeat
	StageWaitInFlight
	StageCloseClients
	StageHTTPShutdown
	StageWaitGroup
	StageReleaseTask
	StageDrainCallbacks
	StageClearSpaces
	StageCount
)

// String 返回与现有 StopLastErrorStage 一致的阶段名；非法阶段返回空字符串。
func (s Stage) String() string {
	switch s {
	case StagePrecheck:
		return "precheck"
	case StageHeartbeat:
		return "heartbeat"
	case StageWaitInFlight:
		return "waitInFlight"
	case StageCloseClients:
		return "closeClients"
	case StageHTTPShutdown:
		return "httpShutdown"
	case StageWaitGroup:
		return "waitGroup"
	case StageReleaseTask:
		return "releaseTask"
	case StageDrainCallbacks:
		return "drainCallbacks"
	case StageClearSpaces:
		return "clearSpaces"
	default:
		return ""
	}
}

// StopProgress 记录跨 Stop 重试的阶段完成标记与最近失败阶段；零值可用。
type StopProgress struct {
	mu             sync.Mutex
	done           [StageCount]bool
	lastErrorStage string
}

// StageDone 返回阶段是否已成功完成并持久化（跨 Stop 重试跳过）；非法阶段返回 false。
func (p *StopProgress) StageDone(stage Stage) bool {
	if stage >= StageCount {
		return false
	}
	p.mu.Lock()
	done := p.done[stage]
	p.mu.Unlock()
	return done
}

// MarkStageDone 持久化记录阶段成功完成；非法阶段忽略（与 Stage.String 容错一致）。
func (p *StopProgress) MarkStageDone(stage Stage) {
	if stage >= StageCount {
		return
	}
	p.mu.Lock()
	p.done[stage] = true
	p.mu.Unlock()
}

// SetLastErrorStage 记录最近一次失败 attempt 的阶段名。
func (p *StopProgress) SetLastErrorStage(stage string) {
	p.mu.Lock()
	p.lastErrorStage = stage
	p.mu.Unlock()
}

// ClearLastErrorStage 清空最近失败阶段名（Stop 成功完成后调用）。
func (p *StopProgress) ClearLastErrorStage() {
	p.mu.Lock()
	p.lastErrorStage = ""
	p.mu.Unlock()
}

// StopProgressSnapshot 是 StopProgress 的只读值快照。
type StopProgressSnapshot struct {
	Done           [StageCount]bool
	LastErrorStage string
}

// LastErrorStage 返回受锁保护的最近失败阶段快照。
func (p *StopProgress) LastErrorStage() string {
	p.mu.Lock()
	stage := p.lastErrorStage
	p.mu.Unlock()
	return stage
}

// Snapshot 返回阶段完成标记与最近失败阶段的受锁值快照。
func (p *StopProgress) Snapshot() StopProgressSnapshot {
	p.mu.Lock()
	snap := StopProgressSnapshot{
		Done:           p.done,
		LastErrorStage: p.lastErrorStage,
	}
	p.mu.Unlock()
	return snap
}

// Reset 清空全部阶段完成标记与最近失败阶段，供 StopState 复用。
func (p *StopProgress) Reset() {
	p.mu.Lock()
	p.done = [StageCount]bool{}
	p.lastErrorStage = ""
	p.mu.Unlock()
}
