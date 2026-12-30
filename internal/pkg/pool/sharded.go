package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/panjf2000/ants/v2"
)

const maxShardedPoolShards = 64

// ErrInvalidShards 在 ShardedPool 分片数不是 [1,64] 内 2 的幂时返回。
var ErrInvalidShards = errors.New("pool: shards must be a power of two in [1, 64]")

// ShardedStats 是 ShardedPool 的聚合指标快照（各 shard Stats 之和/聚合，非跨 shard 原子一致快照）。
type ShardedStats struct {
	// Shards 分片数。
	Shards int `json:"shards"`
	Cap    int `json:"cap"` // 各分片容量之和；任一分片无界（<0）时为 -1
	// Active 已获得准入名额的任务数。
	Active int `json:"active"`
	// Waiting 等待准入名额的调用方数量。
	Waiting int `json:"waiting"`
	// RetryWaiting 准入后因底层过载等待重试的调用方数量。
	RetryWaiting int `json:"retry_waiting"`
	// Running 底层 ants worker 数。
	Running int `json:"running"`
	// OverloadRetry 准入后过载重试累计次数。
	OverloadRetry uint64 `json:"overload_retry"`
	// OverloadReject 因过载被拒绝的累计提交次数。
	OverloadReject uint64 `json:"overload_reject"`
	Release        uint64 `json:"release"` // ShardedPool 关闭类 API 调用累计
	Closed         bool   `json:"closed"`  // 所有分片均已关闭

	// 以下扩展指标聚合各分片 Pool.Stats 与 ShardedPool 自身自调用检测；
	// Options.ExtendedMetrics=false 时均为 0。
	AdmitWaitCount    uint64 `json:"admit_wait_count"`     // 各分片准入等待完成次数之和
	AdmitWaitNanos    uint64 `json:"admit_wait_nanos"`     // 各分片准入等待累计耗时之和（纳秒）
	AdmitWaitMaxNanos uint64 `json:"admit_wait_max_nanos"` // 各分片准入等待单次最大耗时（纳秒，取最大值而非求和）
	RetryWaitCount    uint64 `json:"retry_wait_count"`     // 各分片重试等待完成次数之和
	RetryWaitNanos    uint64 `json:"retry_wait_nanos"`     // 各分片重试等待累计耗时之和（纳秒）
	RetryWaitMaxNanos uint64 `json:"retry_wait_max_nanos"` // 各分片重试等待单次最大耗时（纳秒，取最大值而非求和）
	AdmitWaitCanceled uint64 `json:"admit_wait_canceled"`  // 各分片准入等待 ctx 取消终止次数之和
	AdmitWaitTimeout  uint64 `json:"admit_wait_timeout"`   // 各分片准入等待 ctx 超时终止次数之和
	AdmitWaitClosed   uint64 `json:"admit_wait_closed"`    // 各分片准入等待池关闭终止次数之和
	RetryWaitCanceled uint64 `json:"retry_wait_canceled"`  // 各分片重试等待 ctx 取消终止次数之和
	RetryWaitTimeout  uint64 `json:"retry_wait_timeout"`   // 各分片重试等待超时/ctx 超时终止次数之和
	RetryWaitClosed   uint64 `json:"retry_wait_closed"`    // 各分片重试等待池关闭终止次数之和
	SelfCallDetected  uint64 `json:"self_call_detected"`   // 各分片与 ShardedPool 自身自调用检测命中次数之和

	// 以下锁采样指标聚合各分片 Pool.Stats；Options.LockSampleEnabled=false 时均为 0。
	LockAcquireCount uint64 `json:"lock_acquire_count"`  // 各分片加锁总次数之和（饱和聚合）
	LockWaitCount    uint64 `json:"lock_wait_count"`     // 各分片竞争等待次数之和（饱和聚合）
	LockWaitNanos    uint64 `json:"lock_wait_nanos"`     // 各分片竞争等待累计耗时之和（饱和聚合）
	LockWaitMaxNanos uint64 `json:"lock_wait_max_nanos"` // 各分片单次竞争等待最大耗时（取最大值）
}

// ShardedPool 是 opt-in 多池路由封装：每个 shard 是完全独立的 Pool，
// 只做 round-robin 分片选择与 Stats 聚合；跨 shard 不保证全局 FIFO 或公平性。
// Options 原样作用于每个分片（Options.Size 为每分片容量）。
// 不替换 Server.Task 默认池；关闭前先关闭全部分片准入再统一等待与释放。
type ShardedPool struct {
	shards           []*Pool
	extendedMetrics  bool
	next             atomic.Uint64
	releaseCalls     atomic.Uint64
	selfCallDetected atomic.Uint64
}

// newShardedPoolWithDeps 按分片数与依赖创建 ShardedPool。
func newShardedPoolWithDeps(opts Options, shards int, deps poolDeps) (*ShardedPool, error) {
	if shards < 1 || shards > maxShardedPoolShards || shards&(shards-1) != 0 {
		return nil, ErrInvalidShards
	}
	sp := &ShardedPool{
		shards:          make([]*Pool, 0, shards),
		extendedMetrics: opts.ExtendedMetrics,
	}
	for i := 0; i < shards; i++ {
		p, err := newWithDeps(opts, deps)
		if err != nil {
			for _, created := range sp.shards {
				created.pool.Release()
			}
			return nil, err
		}
		sp.shards = append(sp.shards, p)
	}
	return sp, nil
}

// NewShardedPool 创建 opt-in 分片池。shards 必须为 [1,64] 内 2 的幂，否则返回 ErrInvalidShards。
// Options 按分片生效（Size 为每分片容量，0 为每分片默认 4*GOMAXPROCS，-1 为每分片无界）。
func NewShardedPool(opts Options, shards int) (*ShardedPool, error) {
	return newShardedPoolWithDeps(opts, shards, defaultPoolDeps())
}

// ShardCount 返回分片数；nil 接收者返回 0。
func (p *ShardedPool) ShardCount() int {
	if p == nil {
		return 0
	}
	return len(p.shards)
}

// shardForNext 以轮询方式选择下一个分片。
func (p *ShardedPool) shardForNext() *Pool {
	idx := (p.next.Add(1) - 1) & uint64(len(p.shards)-1)
	return p.shards[idx]
}

// SubmitGuarded 按 round-robin 路由到目标分片执行，任务令牌归属目标分片。
func (p *ShardedPool) SubmitGuarded(ctx context.Context, task func(context.Context)) error {
	if task == nil {
		return ErrNilTask
	}
	return p.shardForNext().SubmitGuarded(ctx, task)
}

// RunGuarded 按 round-robin 路由到目标分片阻塞执行，任务令牌归属目标分片。
func (p *ShardedPool) RunGuarded(ctx context.Context, task func(context.Context) error) error {
	if task == nil {
		return ErrNilTask
	}
	return p.shardForNext().RunGuarded(ctx, task)
}

// IsTaskContext 报告 ctx 是否携带属于任一分片且处于活跃执行期的 TaskGuard 令牌。
func (p *ShardedPool) IsTaskContext(ctx context.Context) bool {
	if p == nil || ctx == nil {
		return false
	}
	for _, sh := range p.shards {
		if sh.IsTaskContext(ctx) {
			return true
		}
	}
	return false
}

// TuneContext 对所有分片应用相同的每分片容量调整：在任一分片任务内通过
// guarded context 调用返回 ErrTuneFromTask 且不调整；外部调用沿用 Pool.tune
// 的忽略规则。
func (p *ShardedPool) TuneContext(ctx context.Context, size int) error {
	if p.IsTaskContext(ctx) {
		p.recordSelfCall()
		return ErrTuneFromTask
	}
	for _, sh := range p.shards {
		sh.tune(size)
	}
	return nil
}

// closeAllAdmission 关闭所有分片的准入。
func (p *ShardedPool) closeAllAdmission() {
	for _, sh := range p.shards {
		sh.closeAdmission()
	}
}

// releaseShards 释放所有分片底层 ants 池。
func (p *ShardedPool) releaseShards() {
	for _, sh := range p.shards {
		sh.pool.Release()
	}
}

// anyActive 报告任一分片是否仍有活跃任务。
func (p *ShardedPool) anyActive() bool {
	for _, sh := range p.shards {
		sh.lock()
		active := sh.active != 0
		sh.unlock()
		if active {
			return true
		}
	}
	return false
}

// recordSelfCall 在开启扩展指标时累计自调用检测次数。
func (p *ShardedPool) recordSelfCall() {
	if p.extendedMetrics {
		p.selfCallDetected.Add(1)
	}
}

// ReleaseContext 关闭所有分片准入，并响应 ctx 取消等待已准入任务收敛。
// 任一分片等待返回错误则返回该错误；池保持关闭且可重试。
func (p *ShardedPool) ReleaseContext(ctx context.Context) error {
	if p.IsTaskContext(ctx) {
		p.recordSelfCall()
		return ErrReleaseFromTask
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.releaseCalls.Add(1)
	p.closeAllAdmission()
	var waitErr error
	for _, sh := range p.shards {
		if err := sh.waitActive(ctx); err != nil && waitErr == nil {
			waitErr = err
		}
	}
	p.releaseShards()
	return waitErr
}

// ReleaseTimeoutContext 关闭所有分片准入并最多等待 timeout 让已准入任务收敛：
// 在任一分片任务内通过 guarded context 调用返回 ErrReleaseFromTask；timeout > 0 时
// 父 ctx 取消优先返回 ctx.Err()，仅自身 timeout 到期返回 ants.ErrTimeout；timeout <= 0
// 不等待，按是否存在活跃任务返回 ants.ErrTimeout（不检查父 ctx，与单 Pool 语义一致）。
func (p *ShardedPool) ReleaseTimeoutContext(ctx context.Context, timeout time.Duration) error {
	if p.IsTaskContext(ctx) {
		p.recordSelfCall()
		return ErrReleaseFromTask
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.releaseCalls.Add(1)
	p.closeAllAdmission()
	var waitErr error
	if timeout > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, timeout)
		for _, sh := range p.shards {
			if err := sh.waitActive(waitCtx); err != nil && waitErr == nil {
				waitErr = err
			}
		}
		cancel()
		if waitErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				waitErr = ctxErr
			} else {
				waitErr = ants.ErrTimeout
			}
		}
	} else if p.anyActive() {
		waitErr = ants.ErrTimeout
	}
	p.releaseShards()
	return waitErr
}

// Stats 返回各分片 Stats 的聚合快照；非跨 shard 原子一致快照。
func (p *ShardedPool) Stats() ShardedStats {
	stats := ShardedStats{
		Shards:           len(p.shards),
		Release:          p.releaseCalls.Load(),
		Closed:           true,
		SelfCallDetected: p.selfCallDetected.Load(),
	}
	unbounded := false
	for _, sh := range p.shards {
		s := sh.Stats()
		if s.Cap < 0 {
			unbounded = true
		} else {
			stats.Cap += s.Cap
		}
		stats.Active += s.Active
		stats.Waiting += s.Waiting
		stats.RetryWaiting += s.RetryWaiting
		stats.Running += s.Running
		stats.OverloadRetry += s.OverloadRetry
		stats.OverloadReject += s.OverloadReject
		stats.AdmitWaitCount += s.AdmitWaitCount
		stats.AdmitWaitNanos += s.AdmitWaitNanos
		if s.AdmitWaitMaxNanos > stats.AdmitWaitMaxNanos {
			stats.AdmitWaitMaxNanos = s.AdmitWaitMaxNanos
		}
		stats.RetryWaitCount += s.RetryWaitCount
		stats.RetryWaitNanos += s.RetryWaitNanos
		if s.RetryWaitMaxNanos > stats.RetryWaitMaxNanos {
			stats.RetryWaitMaxNanos = s.RetryWaitMaxNanos
		}
		stats.AdmitWaitCanceled += s.AdmitWaitCanceled
		stats.AdmitWaitTimeout += s.AdmitWaitTimeout
		stats.AdmitWaitClosed += s.AdmitWaitClosed
		stats.RetryWaitCanceled += s.RetryWaitCanceled
		stats.RetryWaitTimeout += s.RetryWaitTimeout
		stats.RetryWaitClosed += s.RetryWaitClosed
		stats.SelfCallDetected += s.SelfCallDetected
		stats.LockAcquireCount = saturatingAddUint64Value(stats.LockAcquireCount, s.LockAcquireCount)
		stats.LockWaitCount = saturatingAddUint64Value(stats.LockWaitCount, s.LockWaitCount)
		stats.LockWaitNanos = saturatingAddUint64Value(stats.LockWaitNanos, s.LockWaitNanos)
		if s.LockWaitMaxNanos > stats.LockWaitMaxNanos {
			stats.LockWaitMaxNanos = s.LockWaitMaxNanos
		}
		if !s.Closed {
			stats.Closed = false
		}
	}
	if unbounded {
		stats.Cap = -1
	}
	return stats
}
