// Copyright (c) 2020 go-kratos
//
// Ported from github.com/go-kratos/kratos-layout/internal/pkg/pool
// (local upstream snapshot commit b136184, synced 2026-12-19).
// Licensed under the MIT License; see the repository LICENSE and NOTICE files.
// Local modifications include cancellable admission/retry controls, panic
// recovery, FIFO/channel-handoff waiting, metrics, and ReleaseContext/
// ReleaseTimeoutContext waiting for admitted tasks to converge.
// Upstream synchronization is manual: when updating, update this header and
// NOTICE with the upstream commit/date.

// Package pool 对 ants worker 池提供轻量封装，支持 panic 日志、上下文感知
// 提交和优雅关闭。
package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
	"github.com/panjf2000/ants/v2"
)

const (
	defaultRetryBackoff        = time.Millisecond
	defaultMaxBackoff          = 10 * time.Millisecond
	defaultOverloadRetryWindow = time.Second
)

// ErrNilTask 在提交 nil 任务时返回。
var ErrNilTask = errors.New("pool: task is nil")

// ErrTaskPanicked 在 RunGuarded 执行的任务发生 panic 时返回。
var ErrTaskPanicked = errors.New("pool: task panicked")

// ErrInvalidSize 在 size 小于 -1 时返回。
var ErrInvalidSize = errors.New("pool: size must be -1 (unlimited), 0 (default) or positive")

// ErrReleaseFromTask 在同一池任务内通过自己的 guarded context 调用
// ReleaseContext/ReleaseTimeoutContext 时返回。
var ErrReleaseFromTask = errors.New("pool: release called from task context")

// ErrTuneFromTask 在同一池任务通过自己的 guarded context 调用 TuneContext
// 时返回。
var ErrTuneFromTask = errors.New("pool: tune called from task context")

// Options 配置 worker 池。
type Options struct {
	// Size 是最大并发 worker 数：正数表示容量上限，0 表示默认
	// 4*GOMAXPROCS，-1 表示不限制（透传给 ants 的无界池）。
	Size int
	// PreAlloc 在启动时预分配 worker。
	PreAlloc bool
	// Nonblocking 使池饱和时 SubmitGuarded/RunGuarded 直接返回 ants.ErrPoolOverload，
	// 而不是阻塞等待。准入成功后底层 ants 仍因 worker 尚未归还而报告过载时，也立即
	// 释放准入槽位并返回 ants.ErrPoolOverload。
	Nonblocking bool
	// MaxBlockingTasks 限制在 SubmitGuarded/RunGuarded 中阻塞的调用方数量，0 表示不限制。
	MaxBlockingTasks int
	// Expiry 控制空闲 worker 被回收前的保留时长。
	Expiry time.Duration
	// OverloadRetryWindow 限制任务已获得准入名额后，底层 ants 池暂时仍报告
	// 满载（worker 尚未归还）时的重试总时长。
	// 0 表示使用默认值（1s）；正数使用指定时长；负数表示显式不设总时限，
	// 持续重试直到提交成功、ctx 取消或池关闭。默认有限窗口避免
	// SubmitGuarded(context.Background(), task) 在底层异常时永久阻塞。
	OverloadRetryWindow time.Duration
	// Logger 接收恢复的 panic，默认 slog.Default()。
	Logger *slog.Logger
	// LegacySelfCallDetection 已废弃（v2 / B21b）：旧 Pool API
	// (Submit/SubmitContext/Run/Release/ReleaseTimeout/Tune) 与 GID 自调用检测
	// 已移除，自调用保护统一由始终生效的 guarded context API
	// (SubmitGuarded/RunGuarded/ReleaseContext/ReleaseTimeoutContext/TuneContext)
	// 提供。该字段仅为源码兼容保留，默认 false，设为 true 不再改变任何行为。
	LegacySelfCallDetection bool
	// Clock 提供池内重试窗口与重试等待计时的时间源。nil 表示使用真实时钟
	// (clock.Real)；测试可注入 clock.Fake 以确定性推进时间。ShardedPool
	// 将同一选项传入每个分片。
	Clock clock.Clock
	// ExtendedMetrics 开启可选的扩展等待/取消/自调用指标采集，默认 false。
	// 关闭时不读取 Clock 测量等待耗时、不更新扩展计数，扩展 Stats 字段保持 0，
	// 保持既有热路径性能。开启后使用 Options.Clock（nil 为真实时钟）记录
	// 准入/重试等待次数、累计与最大耗时、取消/超时/关闭终态计数以及自调用
	// 检测次数；阻塞等待路径会额外调用 Clock 并进行原子更新。ShardedPool
	// 各分片沿用该选项。锁采样由独立的 Options.LockSampleEnabled 控制。
	ExtendedMetrics bool
	// LockSampleEnabled 开启 Pool 状态锁（p.mu）的等待/竞争诊断采样，默认
	// false。关闭时不调用 Clock、不执行额外原子操作，Stats 中的 Lock* 字段
	// 保持 0。开启后每次标准加锁路径先 TryLock 探测竞争：无竞争仅累计
	// LockAcquireCount；TryLock 失败时使用 Options.Clock 记录一次竞争等待
	// （LockWaitCount/LockWaitNanos/LockWaitMaxNanos）。计数采用饱和语义，
	// 达到 math.MaxUint64 后不回绕；负耗时按 0 处理。ShardedPool 各分片
	// 沿用该选项并聚合。仅覆盖 Pool.mu，不包含 gidMu 等其它内部锁。
	LockSampleEnabled bool
}

// poolDeps 是每个池实例独立的 ants 依赖，避免包级可变测试钩子在并发场景
// 下互相污染。
type poolDeps struct {
	newAnts func(int, ...ants.Option) (*ants.Pool, error)
	submit  func(*ants.Pool, func()) error
}

// defaultPoolDeps 返回使用 ants 默认实现的依赖集合。
func defaultPoolDeps() poolDeps {
	return poolDeps{
		newAnts: ants.NewPool,
		submit: func(pool *ants.Pool, task func()) error {
			return pool.Submit(task)
		},
	}
}

// waiterState 是等待者的显式生命周期状态。等待者及其一次性 channel 永不复用：
// 任一等待者只会从 queued 迁移到 granted/closed/canceled 中的恰好一个终态，
// 终态迁移与一次性 channel 的关闭都在 p.mu 内唯一裁决。
type waiterState uint8

const (
	waiterQueued waiterState = iota
	waiterGranted
	waiterClosed
	waiterCanceled
)

// admitWaiter 表示一次性的准入等待对象。ch 仅在获得准入时关闭。
type admitWaiter struct {
	ch    chan struct{}
	state waiterState
	prev  *admitWaiter
	next  *admitWaiter
}

// newAdmitWaiter 创建并初始化准入等待者。
func newAdmitWaiter() *admitWaiter {
	return &admitWaiter{ch: make(chan struct{})}
}

// retryWaiter 表示一次性的过载重试等待对象。ch 仅在被定向唤醒重试时关闭。
type retryWaiter struct {
	ch    chan struct{}
	state waiterState
	prev  *retryWaiter
	next  *retryWaiter
}

// newRetryWaiter 创建并初始化过载重试等待者。
func newRetryWaiter() *retryWaiter {
	return &retryWaiter{ch: make(chan struct{})}
}

// taskWrapper 将任务与槽位释放包装为可复用对象，避免每次 Submit 分配闭包。
// 同一 wrapper 在任意时刻最多只属于一个已准入任务；任务执行完成后归还。
type taskWrapper struct {
	p    *Pool
	task func()
	fn   func()
}

// newTaskWrapper 创建并绑定复用任务包装器的执行函数。
func newTaskWrapper(p *Pool) *taskWrapper {
	w := &taskWrapper{p: p}
	w.fn = w.run
	return w
}

// run 执行包装任务并在结束时归还槽位与包装器。
func (w *taskWrapper) run() {
	task := w.task
	w.task = nil
	p := w.p
	// defer 按 LIFO 执行：先 finish（releaseSlot + 归还 wrapper），再恢复并
	// 记录任务 panic；即使任务或 logger panic，名额与 wrapper 也必定先归还。
	// 日志 panic 由 logPanic 独立恢复，不影响已完成的释放。
	defer func() {
		if r := recover(); r != nil {
			logPanic(context.Background(), p.logger, "worker pool panic recovered", r, debug.Stack())
		}
	}()
	defer w.finish()
	task()
}

// finish 归还任务槽位并把包装器放回对象池。
func (w *taskWrapper) finish() {
	w.p.releaseSlot()
	w.p.putTaskWrapper(w)
}

// taskGuardContextKey 是 guarded context 中存放任务令牌的私有 key。使用
// 结构化类型避免与调用方自定义 key 冲突；只有 SubmitGuarded/RunGuarded
// 包装出的 context 才会携带令牌。
type taskGuardContextKey struct{}

// taskGuard 是一次 guarded 提交的独立令牌。pool 与 id 在创建后不可变，
// id 由池内原子递增序列分配且永不复用（防 ABA）；active 仅在任务实际开始
// 执行前置位，并在任务返回或 panic 时通过 defer 清除。
type taskGuard struct {
	pool   *Pool
	id     uint64
	active atomic.Bool
}

// activeFor 报告令牌是否属于指定池且任务仍活跃。
func (g *taskGuard) activeFor(p *Pool) bool {
	return g != nil && g.pool == p && g.id != 0 && g.active.Load()
}

// run 将令牌标记为活跃后执行 fn；无论 fn 正常返回还是 panic，令牌都会在
// 返回前恢复为非活跃。仅在任务真正开始执行时调用，准入等待/重试/取消跳过
// 等路径不得激活令牌。
func (g *taskGuard) run(fn func()) {
	g.active.Store(true)
	defer g.active.Store(false)
	fn()
}

// guardedContext 将父 context 的所有截止时间、取消、错误与值语义透传给
// 任务，同时仅对私有 key 暴露本次任务的唯一令牌。派生的 context.WithValue
// /context.WithCancel 等仍可通过 Value 链查询到令牌；但子协程继承该
// context 属于逃逸风险：任务结束后令牌自动失效，逃逸 context 再调用
// checked API 将按普通外部调用处理。slave goroutine 在任务仍活跃期间使用
// 该 context 调用 checked API 仍会被识别并拒绝。
type guardedContext struct {
	context.Context
	guard *taskGuard
}

// Value 优先返回 TaskGuard 令牌上下文值，其余委托包装的 context。
func (c *guardedContext) Value(key any) any {
	if _, ok := key.(taskGuardContextKey); ok {
		return c.guard
	}
	return c.Context.Value(key)
}

// logPanic 记录恢复的 panic 与堆栈并隔离 logger panic。
func logPanic(ctx context.Context, logger *slog.Logger, msg string, r any, stack []byte) {
	defer func() { _ = recover() }()
	logger.ErrorContext(ctx, msg, slog.Any("panic", r), slog.String("stack", string(stack)))
}

// contextError 在锁外读取 ctx 的取消结果。done 为锁外捕获的 ctx.Done()；
// 对违反 context 契约（Done 已关闭但 Err 返回 nil）的自定义 Context 回退为
// context.Canceled，避免等待循环空转。
func contextError(ctx context.Context, done <-chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if done != nil {
		select {
		case <-done:
			return context.Canceled
		default:
		}
	}
	return nil
}

// Stats 是池的瞬时与累计指标快照。
type Stats struct {
	// Cap 池容量上限；无界时为 -1。
	Cap            int    `json:"cap"`
	Active         int    `json:"active"`          // 已获得准入名额（含执行与重试中）的任务数
	Waiting        int    `json:"waiting"`         // 等待准入名额的调用方数量
	RetryWaiting   int    `json:"retry_waiting"`   // 准入后因底层过载等待重试的调用方数量
	Running        int    `json:"running"`         // 底层 ants worker 数（含尚未回收的空闲 worker）
	OverloadRetry  uint64 `json:"overload_retry"`  // 准入后过载触发重试的累计次数
	OverloadReject uint64 `json:"overload_reject"` // 因过载被拒绝的累计提交次数
	Release        uint64 `json:"release"`         // ReleaseContext/ReleaseTimeoutContext 累计调用次数
	Closed         bool   `json:"closed"`          // 是否已关闭准入

	// 以下扩展指标仅在 Options.ExtendedMetrics=true 时采集，默认关闭时均为 0。
	AdmitWaitCount    uint64 `json:"admit_wait_count"`     // 完成的准入阻塞等待次数（含成功/取消/超时/关闭）
	AdmitWaitNanos    uint64 `json:"admit_wait_nanos"`     // 准入阻塞等待累计耗时（纳秒）
	AdmitWaitMaxNanos uint64 `json:"admit_wait_max_nanos"` // 准入阻塞等待单次最大耗时（纳秒）
	RetryWaitCount    uint64 `json:"retry_wait_count"`     // 完成的过载重试等待次数（含成功/取消/超时/关闭）
	RetryWaitNanos    uint64 `json:"retry_wait_nanos"`     // 过载重试等待累计耗时（纳秒）
	RetryWaitMaxNanos uint64 `json:"retry_wait_max_nanos"` // 过载重试等待单次最大耗时（纳秒）
	AdmitWaitCanceled uint64 `json:"admit_wait_canceled"`  // 准入等待因 ctx 取消（非 DeadlineExceeded）终止次数
	AdmitWaitTimeout  uint64 `json:"admit_wait_timeout"`   // 准入等待因 ctx DeadlineExceeded 终止次数
	AdmitWaitClosed   uint64 `json:"admit_wait_closed"`    // 准入等待因池关闭终止次数
	RetryWaitCanceled uint64 `json:"retry_wait_canceled"`  // 重试等待因 ctx 取消（非 DeadlineExceeded）终止次数
	RetryWaitTimeout  uint64 `json:"retry_wait_timeout"`   // 重试等待因 ctx DeadlineExceeded 或重试 timer 到期终止次数
	RetryWaitClosed   uint64 `json:"retry_wait_closed"`    // 重试等待因池关闭终止次数
	SelfCallDetected  uint64 `json:"self_call_detected"`   // guarded context API 自调用检测命中并拒绝累计次数

	// 以下锁采样指标仅在 Options.LockSampleEnabled=true 时采集，默认关闭时均为 0。
	LockAcquireCount uint64 `json:"lock_acquire_count"`  // 采样开启时 Pool.mu 加锁总次数
	LockWaitCount    uint64 `json:"lock_wait_count"`     // 采样开启时 TryLock 探测到竞争并阻塞等待的次数
	LockWaitNanos    uint64 `json:"lock_wait_nanos"`     // 竞争等待累计耗时（纳秒，饱和累加）
	LockWaitMaxNanos uint64 `json:"lock_wait_max_nanos"` // 单次竞争等待最大耗时（纳秒）
}

// Pool 封装 ants worker 池，默认有界，显式配置 Size=-1 时为无界池。
// 容量与阻塞等待由 Pool 自身以可取消方式管理，避免向 ants 提交时不可取消阻塞。
//
// 任务回调内不得调用关闭/调容方法：调用方任务本身持有已准入槽位，同步等待
// 自身槽位释放会自死锁。v2 起旧 Pool API (Submit/SubmitContext/Run/Release/
// ReleaseTimeout/Tune) 与 GID 自调用检测已移除，统一使用 guarded context API：
// 通过 SubmitGuarded/RunGuarded 提交的任务收到带本次唯一令牌的包装 context，
// 任务内（含派生 context 与继承该 context 的子协程，令牌仍活跃期间）调用
// ReleaseContext/ReleaseTimeoutContext/TuneContext 会立即返回
// ErrReleaseFromTask/ErrTuneFromTask 而不关闭/不等待/不调整池。跨池令牌、
// 任务结束后逃逸的 context 与普通外部 context 均按外部调用处理。
// guarded context 应只传递给当前任务使用，不要把令牌当作跨任务/跨协程逃逸的
// 通用凭据。
type Pool struct {
	pool   *ants.Pool
	logger *slog.Logger
	opts   Options
	deps   poolDeps
	clk    clock.Clock

	// retryWindow 为底层瞬态过载重试总时限；<0 表示不设总时限。
	retryWindow     time.Duration
	retryBackoff    time.Duration
	retryMaxBackoff time.Duration

	overloadRetry  atomic.Uint64
	overloadReject atomic.Uint64
	releaseCalls   atomic.Uint64
	taskGuardSeq   atomic.Uint64

	extendedMetrics   bool
	lockSampleEnabled bool
	admitWaitCount    atomic.Uint64
	admitWaitNanos    atomic.Uint64
	admitWaitMaxNanos atomic.Uint64
	retryWaitCount    atomic.Uint64
	retryWaitNanos    atomic.Uint64
	retryWaitMaxNanos atomic.Uint64
	admitWaitCanceled atomic.Uint64
	admitWaitTimeout  atomic.Uint64
	admitWaitClosed   atomic.Uint64
	retryWaitCanceled atomic.Uint64
	retryWaitTimeout  atomic.Uint64
	retryWaitClosed   atomic.Uint64
	selfCallDetected  atomic.Uint64

	lockAcquireCount atomic.Uint64
	lockWaitCount    atomic.Uint64
	lockWaitNanos    atomic.Uint64
	lockWaitMaxNanos atomic.Uint64

	mu           sync.Mutex
	closed       bool
	active       int
	waiting      int
	retryWaiting int
	admitHead    *admitWaiter
	admitTail    *admitWaiter
	retryHead    *retryWaiter
	retryTail    *retryWaiter
	notifyGen    atomic.Uint64
	// stateCh 是全局状态广播条件通道：关闭、Tune、active 归零时在锁内关闭并
	// 替换为新 channel，等待者锁内捕获当前 channel 后在锁外 select，醒来回锁
	// 重新检查状态，从而 O(1) 唤醒全部相关等待者且无丢失唤醒。
	stateCh    chan struct{}
	stateWatch chan struct{} // 仅测试用于确定性等待状态变化

	taskWrappers sync.Pool
}

// New 创建 worker 池。
func New(opts Options) (*Pool, error) {
	return newWithDeps(opts, defaultPoolDeps())
}

// newWithDeps 按选项与依赖创建 Pool 并初始化准入等待队列。
func newWithDeps(opts Options, deps poolDeps) (*Pool, error) {
	size := opts.Size
	switch {
	case size == -1:
		// 保持 -1 交给 ants 作为不限制容量。
	case size == 0:
		size = runtime.GOMAXPROCS(0) * 4
	case size < -1:
		return nil, ErrInvalidSize
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	antOpts := []ants.Option{
		ants.WithPreAlloc(opts.PreAlloc),
		// 容量与阻塞策略由 Pool 的准入控制统一实现；底层始终非阻塞，避免
		// 准入成功后阻塞在不可取消的 ants.Submit。
		ants.WithNonblocking(true),
		ants.WithPanicHandler(func(v any) {
			logPanic(context.Background(), logger, "worker pool panic recovered", v, debug.Stack())
		}),
	}
	if opts.Expiry > 0 {
		antOpts = append(antOpts, ants.WithExpiryDuration(opts.Expiry))
	}
	p, err := deps.newAnts(size, antOpts...)
	if err != nil {
		return nil, err
	}
	retryWindow := opts.OverloadRetryWindow
	if retryWindow == 0 {
		retryWindow = defaultOverloadRetryWindow
	}
	pool := &Pool{
		pool:              p,
		logger:            logger,
		opts:              opts,
		deps:              deps,
		clk:               clock.Or(opts.Clock),
		retryWindow:       retryWindow,
		retryBackoff:      defaultRetryBackoff,
		retryMaxBackoff:   defaultMaxBackoff,
		stateCh:           make(chan struct{}),
		extendedMetrics:   opts.ExtendedMetrics,
		lockSampleEnabled: opts.LockSampleEnabled,
	}
	return pool, nil
}

// SubmitGuarded 是唯一的异步提交入口：把任务加入执行队列，任务收到的是
// 包装后的 context：它保留父 ctx 的 Deadline/Done/Err/Value 语义，并携带
// 本次提交唯一的任务令牌。令牌仅在任务真正开始执行时激活，任务返回或 panic
// 时清除；提交失败、准入等待取消、重试中止或任务执行前 ctx 已取消跳过都不会
// 激活令牌。任务内通过该 ctx 调用 ReleaseContext/ReleaseTimeoutContext/
// TuneContext 会立即得到 ErrReleaseFromTask/ErrTuneFromTask，而不会等待自身
// 槽位。提交前已取消的上下文会直接返回错误；容量等待期间 ctx 取消会中止等待
// 且不执行任务；任务开始前上下文已取消的任务会被跳过。
func (p *Pool) SubmitGuarded(ctx context.Context, task func(context.Context)) error {
	if task == nil {
		return ErrNilTask
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	guard := p.newTaskGuard()
	gctx := &guardedContext{Context: ctx, guard: guard}
	return p.submit(ctx, func() {
		if err := ctx.Err(); err != nil {
			p.logger.WarnContext(ctx, "task skipped: context done", slog.Any("error", err))
			return
		}
		guard.run(func() {
			task(gctx)
		})
	}, p.opts.Nonblocking)
}

// newTaskGuard 为池创建唯一令牌的守卫对象。
func (p *Pool) newTaskGuard() *taskGuard {
	return &taskGuard{pool: p, id: p.taskGuardSeq.Add(1)}
}

// RunGuarded 是唯一的阻塞执行入口：在池中阻塞执行 task 并返回结果错误。
// 任务收到带本次唯一令牌的包装 context（保留父 ctx 的 Deadline/Done/Err/
// Value 语义），在任务内通过该 ctx 调用 ReleaseContext/ReleaseTimeoutContext/
// TuneContext 会立即返回 ErrReleaseFromTask/ErrTuneFromTask。ctx 取消会中止
// 阻塞入队或等待并返回 ctx.Err；任务 panic 会被恢复为 ErrTaskPanicked 包装
// 错误返回。任务开始前上下文已取消时任务会被跳过并直接返回 ctx.Err。令牌在
// 任务结束或 panic 后、结果发布前清除，ctx 取消跳过或提交失败不激活令牌。
func (p *Pool) RunGuarded(ctx context.Context, task func(context.Context) error) error {
	if task == nil {
		return ErrNilTask
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	guard := p.newTaskGuard()
	gctx := &guardedContext{Context: ctx, guard: guard}
	results := make(chan error, 1)
	err := p.submit(ctx, func() {
		if err := ctx.Err(); err != nil {
			results <- err
			return
		}
		var taskErr error
		guard.run(func() {
			taskErr = p.runTask(gctx, task)
		})
		results <- taskErr
	}, p.opts.Nonblocking)
	if err != nil {
		return err
	}
	select {
	case err := <-results:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// submit 获取准入后提交任务到 ants 池。
func (p *Pool) submit(ctx context.Context, task func(), nonblocking bool) error {
	if err := p.acquire(ctx, nonblocking); err != nil {
		return err
	}
	w := p.getTaskWrapper()
	w.task = task
	var deadline time.Time
	hasDeadline := p.retryWindow > 0
	if hasDeadline {
		deadline = p.clk.Now().Add(p.retryWindow)
	}
	backoff := p.retryBackoff
	for {
		gen := p.generation()
		faultpoint.Trigger(faultpoint.PointEnqueueBefore)
		err := p.deps.submit(p.pool, w.fn)
		faultpoint.Trigger(faultpoint.PointEnqueueAfter)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ants.ErrPoolOverload) {
			p.releaseSlot()
			p.putTaskWrapper(w)
			return err
		}
		if nonblocking {
			p.overloadReject.Add(1)
			p.releaseSlot()
			p.putTaskWrapper(w)
			faultpoint.Trigger(faultpoint.PointQueueFull)
			return err
		}
		p.overloadRetry.Add(1)
		// 槽位释放与 ants worker 归还之间存在瞬态时窗；底层非阻塞提交
		// 返回过载时等待定向重试通知或退避，同时响应 ctx 取消与池关闭。
		// 准入名额已经保证容量最终可用，因此不把该瞬态时窗当作
		// 调用方过载（可通过 Options.OverloadRetryWindow 设置默认/自定义
		// 上限，负数显式关闭总时限）。
		if ctxErr := ctx.Err(); ctxErr != nil {
			p.releaseSlot()
			p.putTaskWrapper(w)
			return ctxErr
		}
		delay := backoff
		if hasDeadline {
			remaining := deadline.Sub(p.clk.Now())
			if remaining <= 0 {
				p.overloadReject.Add(1)
				p.releaseSlot()
				p.putTaskWrapper(w)
				return err
			}
			if delay > remaining {
				delay = remaining
			}
		}
		waitErr := p.waitRetry(ctx, gen, delay)
		if waitErr != nil {
			p.releaseSlot()
			p.putTaskWrapper(w)
			return waitErr
		}
		if backoff < p.retryMaxBackoff {
			backoff *= 2
			if backoff > p.retryMaxBackoff {
				backoff = p.retryMaxBackoff
			}
		}
	}
}

// generation 返回当前状态通知代次。
func (p *Pool) generation() uint64 {
	return p.notifyGen.Load()
}

// getTaskWrapper 从对象池获取可复用任务包装器。
func (p *Pool) getTaskWrapper() *taskWrapper {
	if v := p.taskWrappers.Get(); v != nil {
		return v.(*taskWrapper)
	}
	return newTaskWrapper(p)
}

// putTaskWrapper 清空任务引用后归还包装器对象池。
func (p *Pool) putTaskWrapper(w *taskWrapper) {
	w.task = nil
	p.taskWrappers.Put(w)
}

// waitOutcome 表示一次扩展等待的终态分类。
type waitOutcome uint8

const (
	waitOutcomeOK waitOutcome = iota
	waitOutcomeCanceled
	waitOutcomeTimeout
	waitOutcomeClosed
)

// updateMaxUint64 以 CAS 更新最大观测值；并发下允许重试直到不小于 v。
func updateMaxUint64(dst *atomic.Uint64, v uint64) {
	for {
		cur := dst.Load()
		if v <= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

// recordAdmitWait 在开启扩展指标时记录准入等待终态与耗时。
func (p *Pool) recordAdmitWait(start time.Time, outcome waitOutcome) {
	elapsed := p.clk.Since(start)
	if elapsed < 0 {
		elapsed = 0
	}
	nanos := uint64(elapsed)
	p.admitWaitCount.Add(1)
	p.admitWaitNanos.Add(nanos)
	updateMaxUint64(&p.admitWaitMaxNanos, nanos)
	switch outcome {
	case waitOutcomeCanceled:
		p.admitWaitCanceled.Add(1)
	case waitOutcomeTimeout:
		p.admitWaitTimeout.Add(1)
	case waitOutcomeClosed:
		p.admitWaitClosed.Add(1)
	}
}

// recordRetryWait 在开启扩展指标时记录重试等待终态与耗时。
func (p *Pool) recordRetryWait(start time.Time, outcome waitOutcome) {
	elapsed := p.clk.Since(start)
	if elapsed < 0 {
		elapsed = 0
	}
	nanos := uint64(elapsed)
	p.retryWaitCount.Add(1)
	p.retryWaitNanos.Add(nanos)
	updateMaxUint64(&p.retryWaitMaxNanos, nanos)
	switch outcome {
	case waitOutcomeCanceled:
		p.retryWaitCanceled.Add(1)
	case waitOutcomeTimeout:
		p.retryWaitTimeout.Add(1)
	case waitOutcomeClosed:
		p.retryWaitClosed.Add(1)
	}
}

// recordSelfCall 在开启扩展指标时累计一次自调用检测命中。
func (p *Pool) recordSelfCall() {
	if p.extendedMetrics {
		p.selfCallDetected.Add(1)
	}
}

// waitRetry 等待一次重试机会。每次等待使用全新的 retryWaiter/一次性 channel
// 与全新 timer，禁止跨等待复用。ctx 方法全部在锁外调用，锁内仅做状态裁决与
// 队列/计数操作。
func (p *Pool) waitRetry(ctx context.Context, gen uint64, delay time.Duration) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	done := ctx.Done()
	w := newRetryWaiter()
	// 先创建 timer 再入队并对外可见 retryWaiting，保证观察到重试等待者的
	// 调用方（如注入 fake clock 的测试）推进时钟时定时器已注册，不会丢失本次等待。
	timer := p.clk.NewTimer(delay)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C():
			default:
			}
		}
	}()
	p.lock()
	if p.closed {
		p.unlock()
		return ants.ErrPoolClosed
	}
	if p.notifyGen.Load() != gen {
		p.unlock()
		return nil
	}
	p.enqueueRetryLocked(w)
	p.retryWaiting++
	p.signalStateLocked()
	stateCh := p.stateCh
	var waitStart time.Time
	waitTimedOut := false
	if p.extendedMetrics {
		waitStart = p.clk.Now()
		defer func() {
			outcome := waitOutcomeOK
			switch {
			case waitTimedOut:
				outcome = waitOutcomeTimeout
			case retErr == nil:
			case errors.Is(retErr, ants.ErrPoolClosed):
				outcome = waitOutcomeClosed
			case errors.Is(retErr, context.DeadlineExceeded):
				outcome = waitOutcomeTimeout
			default:
				outcome = waitOutcomeCanceled
			}
			p.recordRetryWait(waitStart, outcome)
		}()
	}
	p.unlock()

	for {
		timedOut := false
		select {
		case <-w.ch:
		case <-stateCh:
		case <-done:
		case <-timer.C():
			timedOut = true
		}
		// 锁外读取取消错误，锁内仅依据 waiter 状态与锁内状态唯一裁决。
		ctxErr := contextError(ctx, done)
		p.lock()
		if w.state == waiterGranted {
			if ctxErr != nil {
				w.state = waiterCanceled
				p.unlock()
				return ctxErr
			}
			p.unlock()
			return nil
		}
		if w.state == waiterClosed {
			p.unlock()
			if ctxErr != nil {
				return ctxErr
			}
			return ants.ErrPoolClosed
		}
		// w.state == waiterQueued：仍留在 FIFO 队列中。
		if ctxErr != nil {
			p.dequeueRetryLocked(w)
			p.unlock()
			return ctxErr
		}
		if p.notifyGen.Load() != gen {
			p.dequeueRetryLocked(w)
			p.unlock()
			return nil
		}
		if timedOut {
			p.dequeueRetryLocked(w)
			p.unlock()
			waitTimedOut = true
			return nil
		}
		// 被无关状态广播唤醒：捕获新的广播 channel 后继续等待。
		stateCh = p.stateCh
		p.signalStateLocked()
		p.unlock()
	}
}

// enqueueRetryLocked 将重试等待者追加到 FIFO 双向链表尾部。
func (p *Pool) enqueueRetryLocked(w *retryWaiter) {
	w.state = waiterQueued
	w.prev, w.next = p.retryTail, nil
	if p.retryTail != nil {
		p.retryTail.next = w
	} else {
		p.retryHead = w
	}
	p.retryTail = w
}

// popRetryHeadLocked 弹出队首重试等待者并维护链表指针。
func (p *Pool) popRetryHeadLocked() *retryWaiter {
	w := p.retryHead
	p.retryHead = w.next
	if p.retryHead != nil {
		p.retryHead.prev = nil
	} else {
		p.retryTail = nil
	}
	w.prev, w.next = nil, nil
	return w
}

// dequeueRetryLocked 以 O(1) 从重试等待队列移除仍排队的等待者。
func (p *Pool) dequeueRetryLocked(w *retryWaiter) {
	if w.state != waiterQueued {
		return
	}
	w.state = waiterCanceled
	p.retryWaiting--
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		p.retryHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		p.retryTail = w.prev
	}
	w.prev, w.next = nil, nil
	p.signalStateLocked()
}

// acquire 在容量/阻塞策略下获取准入名额，必要时排队等待。
func (p *Pool) acquire(ctx context.Context, nonblocking bool) (retErr error) {
	done := ctx.Done()
	p.lock()
	if p.closed {
		p.unlock()
		return ants.ErrPoolClosed
	}
	capacity := p.pool.Cap()
	if capacity < 0 || p.active < capacity {
		p.active++
		p.signalStateLocked()
		p.unlock()
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
		return nil
	}
	p.unlock()

	// 满容量路径在锁外预检 Context；未满容量快速路径保持既有语义（不在准入
	// 内重复调用 ctx.Err，任务开始前的取消由提交包装检查）。
	if err := ctx.Err(); err != nil {
		return err
	}

	p.lock()
	if p.closed {
		p.unlock()
		return ants.ErrPoolClosed
	}
	capacity = p.pool.Cap()
	if capacity < 0 || p.active < capacity {
		p.active++
		p.signalStateLocked()
		p.unlock()
		faultpoint.Trigger(faultpoint.PointBudgetReserve)
		return nil
	}
	if nonblocking {
		p.overloadReject.Add(1)
		p.unlock()
		faultpoint.Trigger(faultpoint.PointQueueFull)
		return ants.ErrPoolOverload
	}
	if p.opts.MaxBlockingTasks > 0 && p.waiting >= p.opts.MaxBlockingTasks {
		p.overloadReject.Add(1)
		p.unlock()
		faultpoint.Trigger(faultpoint.PointQueueFull)
		return ants.ErrPoolOverload
	}
	w := newAdmitWaiter()
	p.enqueueAdmitLocked(w)
	p.waiting++
	p.signalStateLocked()
	stateCh := p.stateCh
	if p.extendedMetrics {
		waitStart := p.clk.Now()
		defer func() {
			outcome := waitOutcomeOK
			switch {
			case retErr == nil:
			case errors.Is(retErr, ants.ErrPoolClosed):
				outcome = waitOutcomeClosed
			case errors.Is(retErr, context.DeadlineExceeded):
				outcome = waitOutcomeTimeout
			default:
				outcome = waitOutcomeCanceled
			}
			p.recordAdmitWait(waitStart, outcome)
		}()
	}
	p.unlock()

	for {
		select {
		case <-w.ch:
		case <-stateCh:
		case <-done:
		}
		// 锁外读取取消结果，锁内仅做唯一状态裁决。
		ctxErr := contextError(ctx, done)
		p.lock()
		if w.state == waiterGranted {
			if ctxErr != nil {
				w.state = waiterCanceled
				p.active--
				_ = p.activeDecreasedLocked()
				p.unlock()
				faultpoint.Trigger(faultpoint.PointBudgetRelease)
				return ctxErr
			}
			p.unlock()
			faultpoint.Trigger(faultpoint.PointBudgetReserve)
			return nil
		}
		if w.state == waiterClosed {
			p.unlock()
			if ctxErr != nil {
				return ctxErr
			}
			return ants.ErrPoolClosed
		}
		// w.state == waiterQueued：仍留在 FIFO 队列中。
		if ctxErr != nil {
			p.removeAdmitLocked(w)
			p.unlock()
			return ctxErr
		}
		stateCh = p.stateCh
		p.signalStateLocked()
		p.unlock()
	}
}

// enqueueAdmitLocked 将准入等待者追加到 FIFO 双向链表尾部。
func (p *Pool) enqueueAdmitLocked(w *admitWaiter) {
	w.state = waiterQueued
	w.prev, w.next = p.admitTail, nil
	if p.admitTail != nil {
		p.admitTail.next = w
	} else {
		p.admitHead = w
	}
	p.admitTail = w
}

// popAdmitHeadLocked 弹出队首准入等待者并维护链表指针。
func (p *Pool) popAdmitHeadLocked() *admitWaiter {
	w := p.admitHead
	p.admitHead = w.next
	if p.admitHead != nil {
		p.admitHead.prev = nil
	} else {
		p.admitTail = nil
	}
	w.prev, w.next = nil, nil
	return w
}

// removeAdmitLocked 以 O(1) 从准入等待队列移除等待者；重复/终态移除安全。
func (p *Pool) removeAdmitLocked(w *admitWaiter) {
	if w.state != waiterQueued {
		return
	}
	w.state = waiterCanceled
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		p.admitHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		p.admitTail = w.prev
	}
	w.prev, w.next = nil, nil
	p.waiting--
	p.signalStateLocked()
}

// dispatchAdmissionLocked 在锁内按容量唤醒排队等待者。
func (p *Pool) dispatchAdmissionLocked() bool {
	woken := false
	for !p.closed && p.admitHead != nil && (p.pool.Cap() < 0 || p.active < p.pool.Cap()) {
		w := p.popAdmitHeadLocked()
		w.state = waiterGranted
		p.waiting--
		p.active++
		close(w.ch)
		p.signalStateLocked()
		woken = true
	}
	return woken
}

// wakeRetryOneLocked 在锁内唤醒一个过载重试等待者。
func (p *Pool) wakeRetryOneLocked() bool {
	if p.retryHead == nil {
		return false
	}
	w := p.popRetryHeadLocked()
	p.retryWaiting--
	w.state = waiterGranted
	close(w.ch)
	p.signalStateLocked()
	return true
}

// activeDecreasedLocked 在锁内处理活跃数下降后的重试/准入唤醒。
func (p *Pool) activeDecreasedLocked() bool {
	p.notifyGen.Add(1)
	woken := p.dispatchAdmissionLocked()
	if p.active == 0 {
		p.broadcastStateLocked()
	} else {
		p.signalStateLocked()
	}
	if p.wakeRetryOneLocked() {
		woken = true
	}
	return woken
}

// releaseSlot 在锁内归还一个活跃槽位并触发后续唤醒。
func (p *Pool) releaseSlot() {
	p.lock()
	p.active--
	woke := p.activeDecreasedLocked()
	p.unlock()
	faultpoint.Trigger(faultpoint.PointBudgetRelease)
	if woke {
		faultpoint.Trigger(faultpoint.PointWorkerWake)
	}
}

// broadcastStateLocked 通过关闭并替换共享条件通道 O(1) 广播全局状态变化。
func (p *Pool) broadcastStateLocked() {
	close(p.stateCh)
	p.stateCh = make(chan struct{})
	p.signalStateLocked()
}

// signalStateLocked 在锁内通知状态观察者（关闭并重建通知 channel）。
func (p *Pool) signalStateLocked() {
	if p.stateWatch != nil {
		close(p.stateWatch)
		p.stateWatch = make(chan struct{})
	}
}

// runTask 执行 guarded 任务、捕获 panic 并返回任务错误。
func (p *Pool) runTask(ctx context.Context, task func(context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrTaskPanicked, r)
			logPanic(ctx, p.logger, "worker pool panic recovered", r, debug.Stack())
		}
	}()
	return task(ctx)
}

// Running 返回底层 ants 池当前存活 worker 数（含尚未被 Expiry 回收的
// 空闲 worker），可能大于 Active()。需要精确统计已准入但未完成任务数时
// 使用 Active()/Stats()。
func (p *Pool) Running() int { return p.pool.Running() }

// Active 返回已获得准入名额（含正在执行与准入后重试中）的任务数量。
func (p *Pool) Active() int {
	p.lock()
	defer p.unlock()
	return p.active
}

// Waiting 返回等待可用执行名额的调用方数量（不含准入后重试等待者）。
func (p *Pool) Waiting() int {
	p.lock()
	defer p.unlock()
	return p.waiting
}

// RetryWaiting 返回准入成功后因底层临时过载正在等待重试的调用方数量。
func (p *Pool) RetryWaiting() int {
	p.lock()
	defer p.unlock()
	return p.retryWaiting
}

// Cap 返回池容量。
func (p *Pool) Cap() int { return p.pool.Cap() }

// IsClosed 报告池是否已释放或正在释放（已拒绝新任务）。
func (p *Pool) IsClosed() bool {
	return p.isClosed() || p.pool.IsClosed()
}

// Stats 返回池的指标快照。
func (p *Pool) Stats() Stats {
	p.lock()
	s := Stats{
		Active:       p.active,
		Waiting:      p.waiting,
		RetryWaiting: p.retryWaiting,
		Closed:       p.closed,
	}
	p.unlock()
	s.Cap = p.pool.Cap()
	s.Running = p.pool.Running()
	s.OverloadRetry = p.overloadRetry.Load()
	s.OverloadReject = p.overloadReject.Load()
	s.Release = p.releaseCalls.Load()
	s.AdmitWaitCount = p.admitWaitCount.Load()
	s.AdmitWaitNanos = p.admitWaitNanos.Load()
	s.AdmitWaitMaxNanos = p.admitWaitMaxNanos.Load()
	s.RetryWaitCount = p.retryWaitCount.Load()
	s.RetryWaitNanos = p.retryWaitNanos.Load()
	s.RetryWaitMaxNanos = p.retryWaitMaxNanos.Load()
	s.AdmitWaitCanceled = p.admitWaitCanceled.Load()
	s.AdmitWaitTimeout = p.admitWaitTimeout.Load()
	s.AdmitWaitClosed = p.admitWaitClosed.Load()
	s.RetryWaitCanceled = p.retryWaitCanceled.Load()
	s.RetryWaitTimeout = p.retryWaitTimeout.Load()
	s.RetryWaitClosed = p.retryWaitClosed.Load()
	s.SelfCallDetected = p.selfCallDetected.Load()
	s.LockAcquireCount = p.lockAcquireCount.Load()
	s.LockWaitCount = p.lockWaitCount.Load()
	s.LockWaitNanos = p.lockWaitNanos.Load()
	s.LockWaitMaxNanos = p.lockWaitMaxNanos.Load()
	return s
}

// tune 在允许条件下调整动态池容量。
func (p *Pool) tune(size int) {
	p.lock()
	if p.closed || size <= 0 || p.pool.Cap() < 0 || p.opts.PreAlloc || p.pool.Cap() == size {
		p.unlock()
		return
	}
	p.pool.Tune(size)
	p.notifyGen.Add(1)
	p.dispatchAdmissionLocked()
	p.broadcastStateLocked()
	p.unlock()
	faultpoint.Trigger(faultpoint.PointStateTransition)
}

// isTaskGuardActive 在锁外从 ctx 中提取任务令牌，并仅在令牌属于当前池且
// 当前处于活跃任务期时返回 true。nil ctx 或自定义 Context 均不会在 p.mu
// 持锁期间调用其 Value 方法。
func (p *Pool) isTaskGuardActive(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	g, _ := ctx.Value(taskGuardContextKey{}).(*taskGuard)
	return g.activeFor(p)
}

// IsTaskContext 报告 ctx 是否携带属于当前 Pool 且处于活跃任务执行期的
// TaskGuard 令牌。nil Pool 或 nil ctx 返回 false；普通外部 ctx、跨池令牌、
// 任务结束/panic/取消跳过/提交失败后逃逸的 ctx 均返回 false。通过
// context.WithCancel/WithValue/WithTimeout 等派生的子 context 保留父令牌，
// 在任务仍活跃期间（含继承 ctx 的子协程）会被识别为 true，与
// ReleaseContext/ReleaseTimeoutContext/TuneContext 的判定一致（均复用
// isTaskGuardActive 的令牌解析逻辑）。
//
// 该方法是纯查询：不修改任何池/task 状态、不关闭或等待池、不启动 goroutine，
// 并在锁外调用 ctx.Value。它用于 Server.Stop 等 API 在状态机变更前检测
// 任务内自调用，而不是关闭/释放池的 API。
func (p *Pool) IsTaskContext(ctx context.Context) bool {
	if p == nil || ctx == nil {
		return false
	}
	return p.isTaskGuardActive(ctx)
}

// TaskContextPool 返回 ctx 携带的活跃 TaskGuard 令牌所属的 Pool。
// nil ctx、普通 context、非活跃/已结束令牌均返回 nil。该函数仅做锁外
// 令牌解析与查询，不修改任何池状态，供上层按池注册表以 O(1) 识别任务
// 上下文归属（例如 Server.Stop 跨多代任务池的自调用检测）。
func TaskContextPool(ctx context.Context) *Pool {
	if ctx == nil {
		return nil
	}
	g, _ := ctx.Value(taskGuardContextKey{}).(*taskGuard)
	if g == nil || g.id == 0 || !g.active.Load() {
		return nil
	}
	return g.pool
}

// TuneContext 在运行时调整池容量：当同一池任务通过自己的 guarded
// context 调用时立即返回 ErrTuneFromTask 且不做任何调整；跨池令牌、过期/
// 逃逸令牌或普通外部 context 视为外部调用并返回 nil（包括对非法 size/
// 无界/PreAlloc/已关闭池的忽略）。ctx 仅用于锁外令牌检查，不会被阻塞或取消
// TuneContext 本身。仅对已创建、未关闭、有界（Options.Size != -1）且非
// PreAlloc 的池生效；size <= 0、无界池、PreAlloc 池、已关闭池以及容量未变化
// 的调用会被忽略。
func (p *Pool) TuneContext(ctx context.Context, size int) error {
	if p.isTaskGuardActive(ctx) {
		p.recordSelfCall()
		return ErrTuneFromTask
	}
	p.tune(size)
	return nil
}

// isClosed 在锁内读取池关闭状态。
func (p *Pool) isClosed() bool {
	p.lock()
	closed := p.closed
	p.unlock()
	return closed
}

// closeAdmission 关闭新任务准入：置位 closed、清理准入/重试队列并标记其中
// 所有等待者终态，然后通过 stateCh 一次性广播 O(1) 唤醒全部等待者/重试者。
func (p *Pool) closeAdmission() {
	p.lock()
	transitioned := !p.closed
	if transitioned {
		p.closed = true
		p.notifyGen.Add(1)
		for p.admitHead != nil {
			w := p.popAdmitHeadLocked()
			p.waiting--
			w.state = waiterClosed
		}
		for p.retryHead != nil {
			w := p.popRetryHeadLocked()
			p.retryWaiting--
			w.state = waiterClosed
		}
		p.broadcastStateLocked()
	}
	p.unlock()
	if transitioned {
		faultpoint.Trigger(faultpoint.PointStateTransition)
	}
	faultpoint.Trigger(faultpoint.PointClose)
}

// waitActive 等待已准入任务（含尚未提交成功的重试中任务）全部收敛。
// 通过 stateCh 条件广播感知 active==0，不维护 drain 等待队列；
// ctx 取消时若 active 已归零返回 nil，否则返回 ctx.Err()。
func (p *Pool) waitActive(ctx context.Context) error {
	done := ctx.Done()
	for {
		p.lock()
		if p.active == 0 {
			p.unlock()
			return nil
		}
		stateCh := p.stateCh
		p.unlock()

		// 锁外读取取消结果；取消后回锁复核 active 是否已归零。
		if err := contextError(ctx, done); err != nil {
			p.lock()
			active := p.active
			p.unlock()
			if active == 0 {
				return nil
			}
			return err
		}
		select {
		case <-stateCh:
		case <-done:
		}
	}
}

// ReleaseContext 关闭池并等待所有已准入任务执行完成：先锁外检查 ctx 是否携带当前
// 池活跃任务令牌，若是则立即返回 ErrReleaseFromTask（不关闭池、不增加
// release 计数、不等待自身）。否则按外部调用处理：关闭准入并等待已准入
// 任务完成，等待同时响应 ctx 取消；ctx 取消且仍有活跃任务时返回 ctx.Err，
// 但池保持关闭且可再次调用 ReleaseContext/ReleaseTimeoutContext 继续收敛。
// ctx 为 nil 时等价于 context.Background()。跨池令牌与任务结束后逃逸的
// 令牌均按外部调用处理。
func (p *Pool) ReleaseContext(ctx context.Context) error {
	if p.isTaskGuardActive(ctx) {
		p.recordSelfCall()
		return ErrReleaseFromTask
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.releaseCalls.Add(1)
	p.closeAdmission()
	err := p.waitActive(ctx)
	p.pool.Release()
	return err
}

// ReleaseTimeoutContext 关闭池并最多等待 timeout 让已准入任务执行完成：
// 通过 guarded context 的自调用立即返回 ErrReleaseFromTask（不关闭池、不等待）。
// 外部调用时池保持关闭且可重试；timeout > 0 时最多等待 timeout，timeout <= 0
// 表示不等待（仍有活跃任务返回 ants.ErrTimeout）；若返回时仍有已准入任务未完成
// 则返回 ants.ErrTimeout，父 ctx 先取消/超时则返回 ctx.Err()；无论是否超时，
// 池都会保持关闭并立即拒绝新任务，已提交到底层 worker 的任务继续执行，调用方
// 可再次调用 ReleaseContext/ReleaseTimeoutContext 等待剩余任务收敛。ctx 为 nil
// 时等价于 context.Background()。
func (p *Pool) ReleaseTimeoutContext(ctx context.Context, timeout time.Duration) error {
	if p.isTaskGuardActive(ctx) {
		p.recordSelfCall()
		return ErrReleaseFromTask
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.releaseCalls.Add(1)
	p.closeAdmission()
	var waitErr error
	if timeout > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, timeout)
		waitErr = p.waitActive(waitCtx)
		cancel()
		if waitErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				waitErr = ctxErr
			} else {
				waitErr = ants.ErrTimeout
			}
		}
	} else {
		p.lock()
		if p.active != 0 {
			waitErr = ants.ErrTimeout
		}
		p.unlock()
	}
	p.pool.Release()
	return waitErr
}
