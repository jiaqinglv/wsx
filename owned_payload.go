package ws

import (
	"sync/atomic"

	"github.com/jiaqinglv/wsx/internal/clientstate"
	"github.com/jiaqinglv/wsx/internal/framepool"
)

// FramePool 是可选有界帧/缓冲池（内部实现位于 internal/framepool），可通过
// NewFramePool 创建并配合所有权发送 API 的 onRelease 回调归还/复用缓冲：
//
//	buf := pool.Acquire(n)
//	copy(buf, payload)
//	err := client.SendBytesOwned(buf, func() { pool.Put(buf) })
//
// 池只保留 Put 成功且 writer 已退出的缓冲；Acquire 取出后到 Release 回调执行 Put 前，
// 调用方与 writer 独占该缓冲，禁止提前复用（默认安全拷贝 API 不使用池，行为不变）。
type FramePool = framepool.Pool

// FramePoolConfig 是 FramePool 的有界容量/清理配置。
type FramePoolConfig = framepool.Config

// FramePoolStats 是 FramePool 的只读统计快照。
type FramePoolStats = framepool.Stats

// NewFramePool 按 cfg 创建有界并发安全 FramePool；非法配置返回包装 ErrInvalidConfig 的错误。
func NewFramePool(cfg FramePoolConfig) (*FramePool, error) {
	return framepool.New(cfg)
}

// sharedPayloadOwner 为跨收件人共享只读 payload 的所有权引用计数聚合器。
// 基准引用由广播调用/异步任务持有，每个实际进入发送路径的收件人通过 newLease 增加一个
// 引用；每个收件人租约在 writer 退出/丢弃/关闭后恰好释放一次并递减引用；基准引用在广播
// 全部收件人处理完成（同步）或任务终态（异步）释放。引用归零时 onRelease 恰好调用一次
// （panic 被隔离），确保共享 payload 在所有 writer 退出前不会被复用/归还池。
type sharedPayloadOwner struct {
	remaining  atomic.Int64
	baseDone   atomic.Bool
	onRelease  func()
	releaseRun atomic.Bool
}

// newSharedPayloadOwner 创建持有 1 个基准引用的共享 payload owner。
func newSharedPayloadOwner(onRelease func()) *sharedPayloadOwner {
	o := &sharedPayloadOwner{onRelease: onRelease}
	o.remaining.Store(1)
	return o
}

// newLease 创建绑定到该共享 owner 的新收件人租约（引用 +1）。
func (o *sharedPayloadOwner) newLease() *clientstate.PayloadLease {
	if o == nil {
		return clientstate.NewPayloadLease(nil)
	}
	o.remaining.Add(1)
	return clientstate.NewPayloadLease(o.releaseRef)
}

// releaseBase 释放基准引用；幂等，仅首次生效。
func (o *sharedPayloadOwner) releaseBase() {
	if o == nil || !o.baseDone.CompareAndSwap(false, true) {
		return
	}
	o.releaseRef()
}

// releaseRef 递减一个引用；归零时恰好一次触发用户 onRelease（panic 隔离）。
func (o *sharedPayloadOwner) releaseRef() {
	if o == nil {
		return
	}
	if o.remaining.Add(-1) != 0 {
		return
	}
	if o.onRelease == nil || !o.releaseRun.CompareAndSwap(false, true) {
		return
	}
	invokeOwnedRelease(o.onRelease)
}

// invokeOwnedRelease 锁外执行用户释放回调并隔离 panic。
func invokeOwnedRelease(callback func()) {
	if callback == nil {
		return
	}
	defer func() { _ = recover() }()
	callback()
}

// callOwnedPayload 为共享 owner 创建收件人租约并调用发送 helper；若 helper panic 则中止
// 该租约（递减引用）后重新 panic。helper 正常返回时保证租约已移交 writer 或已释放。
func callOwnedPayload(owner *sharedPayloadOwner, fn func(*clientstate.PayloadLease) error) error {
	lease := owner.newLease()
	defer func() {
		if r := recover(); r != nil {
			// 仅中止仍由调用方持有（尚未移交）的租约；已入队/在途租约由 writer/发送路径负责释放。
			if lease.State() == clientstate.LeaseOwned {
				abortMessageLease(lease)
			}
			panic(r)
		}
	}()
	return fn(lease)
}

// abortOwnedCallback 通过 PayloadLease 让独立 onRelease 回调恰好执行一次（panic 隔离）。
func abortOwnedCallback(onRelease func()) {
	if onRelease == nil {
		return
	}
	lease := clientstate.NewPayloadLease(onRelease)
	abortMessageLease(lease)
}
