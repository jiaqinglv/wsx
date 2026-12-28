// Package serverstate 提供服务端生命周期与 Stop 进度的纯状态容器。
// 不持有 *Server/*Client/*closeOutcome，不触发回调，便于独立测试。
package serverstate

// State 是 Server 生命周期状态值（与根包 int32 常量保持数值一致）。
type State int32

const (
	StateCreated State = iota
	StateRunning
	StateStopping
	StateStopped
)

// IsRunning 报告是否处于运行中。
func (s State) IsRunning() bool { return s == StateRunning }

// IsStopped 报告是否已完成停止。
func (s State) IsStopped() bool { return s == StateStopped }

// IsStoppingOrStopped 报告是否正在停止或已停止。
func (s State) IsStoppingOrStopped() bool { return s == StateStopping || s == StateStopped }

// CanStart 报告是否允许启动（仅 Created）。
func (s State) CanStart() bool { return s == StateCreated }
