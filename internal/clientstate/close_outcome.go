package clientstate

import (
	"errors"
	"sync"
)

// CloseOutcome 是关闭流程的纯两阶段结果基础：资源清理完成信号（ResourceDone）
// 与包含回调阶段结果的完整关闭完成信号（CloseDone）。它不执行任何回调、不依赖
// 根包、不启动 goroutine；根包的通知/上报/panic 隔离等回调逻辑仍保留在根包，
// 通过 Set*Error 与 Finalize 将结果汇入本结构。
//
// 所有权与生命周期：
//   - 由关闭 owner 持有并写入；其他并发 Close/重试方只等待 ResourceDone/CloseDone
//     并读取 Result。零值可直接使用（通道按需惰性创建），NewCloseOutcome 预创建
//     通道；两者语义一致。
//   - 阶段一：MarkResourceDone 恰好一次关闭 ResourceDone（可携带可选 baseErr），
//     不等待回调。
//   - 阶段二：SetBaseError/SetCallbackError/SetPanicError 可在 Finalize 前记录各阶段
//     错误（后写覆盖）；Finalize 在锁内按 base→callback→panic 的稳定顺序用
//     errors.Join 聚合非 nil 错误且只计算一次，随后关闭 ResourceDone（若尚未关闭）
//     与 CloseDone 并返回结果。Finalize 可并发/重复调用，只有首个调用执行聚合，
//     其余返回同一结果；Finalize 之后的 Set*/MarkResourceDone 均被忽略，保证结果
//     不可变。Finalize 可选接收 callbackErr、panicErr 覆盖先前 Set 值，与根包
//     finalize 参数顺序兼容。
//   - CloseDone 关闭（Done 为其别名）意味着完整结果已确定；CloseDone 关闭前
//     Result 始终为 nil。
type CloseOutcome struct {
	mu             sync.Mutex
	resourceDone   chan struct{}
	resourceClosed bool
	closeDone      chan struct{}
	finalized      bool
	closeClosed    bool
	result         error
	pendingResult  error
	baseErr        error
	callbackErr    error
	panicErr       error
}

// NewCloseOutcome 创建预初始化两个阶段通道的 CloseOutcome。
func NewCloseOutcome() *CloseOutcome {
	return NewCloseOutcomeWithChannels(nil, nil)
}

// NewCloseOutcomeWithChannels 使用调用方提供的通道创建 CloseOutcome；nil 通道按需
// 新建。用于根包保持既有 closeDone 通道身份兼容。
func NewCloseOutcomeWithChannels(resourceDone, closeDone chan struct{}) *CloseOutcome {
	if resourceDone == nil {
		resourceDone = make(chan struct{})
	}
	if closeDone == nil {
		closeDone = make(chan struct{})
	}
	return &CloseOutcome{
		resourceDone: resourceDone,
		closeDone:    closeDone,
	}
}

// resourceChLocked 返回资源完成信号通道，零值按需惰性创建；调用方必须持有 o.mu。
func (o *CloseOutcome) resourceChLocked() chan struct{} {
	if o.resourceDone == nil {
		o.resourceDone = make(chan struct{})
	}
	return o.resourceDone
}

// closeChLocked 返回完整关闭完成信号通道，零值按需惰性创建；调用方必须持有 o.mu。
func (o *CloseOutcome) closeChLocked() chan struct{} {
	if o.closeDone == nil {
		o.closeDone = make(chan struct{})
	}
	return o.closeDone
}

// ResourceDone 返回资源清理完成信号；零值按需创建且多次调用返回同一通道。
func (o *CloseOutcome) ResourceDone() <-chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.resourceChLocked()
}

// CloseDone 返回完整关闭完成信号（含回调结果）；零值按需创建且多次调用返回同一通道。
func (o *CloseOutcome) CloseDone() <-chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closeChLocked()
}

// closeChanIfOpen 仅在通道尚未关闭时关闭，用于兼容通道已由外部兼容路径关闭的场景。
func closeChanIfOpen(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// Done 是 CloseDone 的别名，用于等待完整关闭结果确定。
func (o *CloseOutcome) Done() <-chan struct{} { return o.CloseDone() }

// MarkResourceDone 标记资源清理阶段完成并关闭 ResourceDone，幂等且并发安全。
// 可选传入一个 baseErr，在首次标记时记录为资源阶段错误；后续调用被忽略。
func (o *CloseOutcome) MarkResourceDone(baseErr ...error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.resourceClosed {
		return
	}
	if len(baseErr) > 0 {
		o.baseErr = baseErr[0]
	}
	o.resourceClosed = true
	closeChanIfOpen(o.resourceChLocked())
}

// ResourceClosed 返回资源清理阶段是否已完成。
func (o *CloseOutcome) ResourceClosed() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.resourceClosed
}

// BaseError 返回已记录的资源清理阶段错误。
func (o *CloseOutcome) BaseError() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.baseErr
}

// CallbackError 返回已记录的关闭回调阶段错误。
func (o *CloseOutcome) CallbackError() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.callbackErr
}

// PanicError 返回已记录的 panic 转换错误。
func (o *CloseOutcome) PanicError() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.panicErr
}

// IsFinalized 返回关闭结果是否已被首次 finalize 认领（此后结果不可变）。
func (o *CloseOutcome) IsFinalized() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.finalized
}

// setErrorLocked 在未 finalize 时写入目标错误字段；调用方必须持有 o.mu。
func (o *CloseOutcome) setErrorLocked(dst *error, err error) {
	if o.finalized {
		return
	}
	*dst = err
}

// SetBaseError 记录资源清理阶段错误；Finalize 后写入被忽略。
func (o *CloseOutcome) SetBaseError(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.setErrorLocked(&o.baseErr, err)
}

// SetCallbackError 记录关闭回调阶段错误；Finalize 后写入被忽略。
func (o *CloseOutcome) SetCallbackError(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.setErrorLocked(&o.callbackErr, err)
}

// SetPanicError 记录回调/清理 panic 转换后的错误；Finalize 后写入被忽略。
func (o *CloseOutcome) SetPanicError(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.setErrorLocked(&o.panicErr, err)
}

// joinOutcomeErrors 按固定入参顺序合并非 nil 错误；全部为空返回 nil，单个错误
// 保持原值，多个错误使用 errors.Join。
func joinOutcomeErrors(errs ...error) error {
	list := make([]error, 0, len(errs))
	for _, err := range errs {
		if err != nil {
			list = append(list, err)
		}
	}
	switch len(list) {
	case 0:
		return nil
	case 1:
		return list[0]
	default:
		return errors.Join(list...)
	}
}

// BeginFinalize 原子认领首次 finalize、记录可选 callbackErr/panicErr、确保资源阶段
// 关闭并按 base→callback→panic 聚合结果，但暂不关闭 CloseDone；返回聚合结果与是否
// 为首次认领。非首次调用会等待 CloseDone 关闭后返回同一结果。结果在 CommitFinalize
// 前对外仍不可见（Result 返回 nil），供根包在关闭 CloseDone 前执行上报/槽位释放。
func (o *CloseOutcome) BeginFinalize(errs ...error) (error, bool) {
	o.mu.Lock()
	if o.finalized {
		done := o.closeChLocked()
		o.mu.Unlock()
		<-done
		o.mu.Lock()
		result := o.result
		o.mu.Unlock()
		return result, false
	}
	if len(errs) > 0 {
		o.callbackErr = errs[0]
	}
	if len(errs) > 1 {
		o.panicErr = errs[1]
	}
	o.finalized = true
	if !o.resourceClosed {
		o.resourceClosed = true
		closeChanIfOpen(o.resourceChLocked())
	}
	o.pendingResult = joinOutcomeErrors(o.baseErr, o.callbackErr, o.panicErr)
	result := o.pendingResult
	o.mu.Unlock()
	return result, true
}

// CommitFinalize 发布首次 BeginFinalize 计算的结果并关闭 CloseDone；幂等且仅在所有
// 根包终态副作用完成后调用。
func (o *CloseOutcome) CommitFinalize() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.finalized || o.closeClosed {
		return
	}
	o.result = o.pendingResult
	o.closeClosed = true
	closeChanIfOpen(o.closeChLocked())
}

// Finalize 完成关闭 outcome：首次调用按 base→callback→panic 聚合错误（最多计算
// 一次），确保 ResourceDone 已关闭，关闭 CloseDone 并返回结果；并发或重复调用
// 仅返回同一结果，不重复聚合/关闭。可选参数依次覆盖 callbackErr、panicErr。
func (o *CloseOutcome) Finalize(errs ...error) error {
	result, first := o.BeginFinalize(errs...)
	if first {
		o.CommitFinalize()
	}
	return result
}

// Result 返回 Finalize 计算的聚合错误；Finalize 完成前返回 nil。
func (o *CloseOutcome) Result() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.closeClosed {
		return nil
	}
	return o.result
}
