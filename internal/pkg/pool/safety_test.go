package pool

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func waitChan(t *testing.T, ch <-chan struct{}, timeout time.Duration, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("等待%s超时", desc)
	}
}

func waitErrChan(t *testing.T, ch <-chan error, timeout time.Duration, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(timeout):
		t.Fatalf("等待%s超时", desc)
		return nil
	}
}

// scriptedCtx 允许在第 blockOn 次 Err 调用时阻塞并返回指定错误，用于确定性
// 注入取消/关闭/容量变化交错。
type scriptedCtx struct {
	base     context.Context
	calls    atomic.Int32
	blockOn  int32
	blockErr error
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (c *scriptedCtx) Deadline() (time.Time, bool) { return c.base.Deadline() }
func (c *scriptedCtx) Done() <-chan struct{}       { return c.base.Done() }
func (c *scriptedCtx) Value(key any) any           { return c.base.Value(key) }
func (c *scriptedCtx) Err() error {
	n := c.calls.Add(1)
	if c.blockOn != 0 && n == c.blockOn {
		c.once.Do(func() { close(c.entered) })
		<-c.release
		return c.blockErr
	}
	return c.base.Err()
}

type blockingDoneCtx struct {
	base    context.Context
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingDoneCtx) Deadline() (time.Time, bool) { return c.base.Deadline() }
func (c *blockingDoneCtx) Err() error                  { return c.base.Err() }
func (c *blockingDoneCtx) Value(key any) any           { return c.base.Value(key) }
func (c *blockingDoneCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return c.base.Done()
}

type barrierErrCtx struct {
	base    context.Context
	count   atomic.Int32
	want    int32
	entered chan struct{}
	release chan struct{}
}

func (c *barrierErrCtx) Deadline() (time.Time, bool) { return c.base.Deadline() }
func (c *barrierErrCtx) Done() <-chan struct{}       { return c.base.Done() }
func (c *barrierErrCtx) Value(key any) any           { return c.base.Value(key) }
func (c *barrierErrCtx) Err() error {
	if c.count.Add(1) <= c.want {
		c.entered <- struct{}{}
		<-c.release
	}
	return c.base.Err()
}

type closedNilErrCtx struct{}

func (closedNilErrCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (closedNilErrCtx) Done() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}
func (closedNilErrCtx) Err() error    { return nil }
func (closedNilErrCtx) Value(any) any { return nil }

func TestContextErrorMalformedDone(t *testing.T) {
	ctx := closedNilErrCtx{}
	if err := contextError(ctx, ctx.Done()); !errors.Is(err, context.Canceled) {
		t.Fatalf("contextError(malformed) = %v, want context.Canceled", err)
	}
	if err := contextError(context.Background(), context.Background().Done()); err != nil {
		t.Fatalf("contextError(background) = %v, want nil", err)
	}
}

func TestPoolAcquireCapacityAvailableWhilePrechecking(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	gctx := &scriptedCtx{
		base:     context.Background(),
		blockOn:  2, // SubmitContext 预检 #1，acquire 满容量路径预检 #2
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		blockErr: nil,
	}
	res := make(chan error, 1)
	ran := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(gctx, func(context.Context) { close(ran) })
	}()
	waitChan(t, gctx.entered, time.Second, "acquire ctx precheck")

	// 锁外调用 Context，锁必须仍可被其它操作获取。
	if st := p.Stats(); st.Active != 1 || st.Closed {
		t.Fatalf("Stats() while ctx blocked = %+v", st)
	}
	close(unblock)
	waitState(t, p, time.Second, "blocker released", func() bool { return p.Active() == 0 })
	close(gctx.release)
	waitChan(t, ran, time.Second, "task ran after capacity freed")
	if err := waitErrChan(t, res, time.Second, "SubmitContext result"); err != nil {
		t.Fatalf("SubmitContext() error = %v", err)
	}
	waitState(t, p, time.Second, "task released", func() bool { return p.Active() == 0 })
}

func TestPoolAcquireClosedWhilePrechecking(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	gctx := &scriptedCtx{
		base:    context.Background(),
		blockOn: 2,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	res := make(chan error, 1)
	ran := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(gctx, func(context.Context) { close(ran) })
	}()
	waitChan(t, gctx.entered, time.Second, "acquire ctx precheck")
	p.closeAdmission()
	if !p.IsClosed() {
		t.Fatal("IsClosed() = false after closeAdmission")
	}
	close(gctx.release)
	if err := waitErrChan(t, res, time.Second, "closed acquire result"); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("SubmitContext() error = %v, want ErrPoolClosed", err)
	}
	select {
	case <-ran:
		t.Fatal("canceled/closed submit task ran")
	default:
	}
	close(unblock)
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolAcquireQueuedSpuriousBroadcast(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	gctx := &scriptedCtx{
		base:    context.Background(),
		blockOn: 3, // SubmitContext 预检 #1，acquire 满容量预检 #2，广播后复核 #3
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	res := make(chan error, 1)
	ran := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(gctx, func(context.Context) { close(ran) })
	}()
	waitState(t, p, time.Second, "admit waiter", func() bool { return p.Waiting() == 1 })

	p.mu.Lock()
	p.stateWatch = make(chan struct{})
	watch := p.stateWatch
	// 注入与全局状态无关的广播（不触发 stateWatch 信号，由等待者重新入等触发）。
	close(p.stateCh)
	p.stateCh = make(chan struct{})
	p.mu.Unlock()

	waitChan(t, gctx.entered, time.Second, "post-broadcast ctx check")
	if p.Waiting() != 1 {
		t.Fatalf("Waiting() = %d while ctx blocked, want 1", p.Waiting())
	}
	close(gctx.release)
	waitChan(t, watch, time.Second, "admit waiter re-armed after spurious broadcast")
	if p.Waiting() != 1 {
		t.Fatalf("Waiting() = %d after re-arm, want 1", p.Waiting())
	}
	close(unblock)
	waitChan(t, ran, time.Second, "task ran after grant")
	if err := waitErrChan(t, res, time.Second, "SubmitContext result"); err != nil {
		t.Fatalf("SubmitContext() error = %v", err)
	}
	waitState(t, p, time.Second, "released", func() bool { return p.Active() == 0 })
}

func TestPoolAcquireCloseAndCancelReturnsContextError(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	base, cancel := context.WithCancel(context.Background())
	gctx := &scriptedCtx{
		base:     base,
		blockOn:  3,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		blockErr: context.Canceled,
	}
	res := make(chan error, 1)
	ran := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(gctx, func(context.Context) { close(ran) })
	}()
	waitState(t, p, time.Second, "admit waiter", func() bool { return p.Waiting() == 1 })
	cancel()
	p.closeAdmission()
	waitChan(t, gctx.entered, time.Second, "post-close ctx check")
	if st := p.Stats(); !st.Closed || st.Waiting != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() while close+ctx blocked = %+v", st)
	}
	close(gctx.release)
	if err := waitErrChan(t, res, time.Second, "close+cancel result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
	}
	select {
	case <-ran:
		t.Fatal("close+cancel task ran")
	default:
	}
	close(unblock)
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolWaitRetryGrantedThenCancelReleasesAndDispatches(t *testing.T) {
	var calls atomic.Int32
	deps := defaultPoolDeps()
	deps.submit = func(ap *ants.Pool, task func()) error {
		if calls.Add(1) == 1 {
			return ap.Submit(task)
		}
		return ants.ErrPoolOverload
	}
	p, err := newWithDeps(Options{Size: 2, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	gctx := &scriptedCtx{
		base:     context.Background(),
		blockOn:  4, // 预检 #1，过载后 #2，waitRetry 预检 #3，唤醒后复核 #4
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		blockErr: context.Canceled,
	}
	res := make(chan error, 1)
	ran := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(gctx, func(context.Context) { close(ran) })
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })
	close(unblock)
	waitChan(t, gctx.entered, time.Second, "grant+cancel ctx check")
	if st := p.Stats(); st.Active != 1 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() while grant+cancel blocked = %+v", st)
	}
	close(gctx.release)
	if err := waitErrChan(t, res, time.Second, "grant+cancel result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
	}
	select {
	case <-ran:
		t.Fatal("grant+cancel task ran")
	default:
	}
	waitState(t, p, time.Second, "slot released", func() bool {
		return p.Active() == 0 && p.RetryWaiting() == 0
	})
}

func TestPoolWaitRetryClosedAndCanceledReturnsContextError(t *testing.T) {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}

	gctx := &scriptedCtx{
		base:     context.Background(),
		blockOn:  4, // 预检 #1，过载后 #2，waitRetry 预检 #3，关闭广播后复核 #4
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		blockErr: context.Canceled,
	}
	res := make(chan error, 1)
	ran := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(gctx, func(context.Context) { close(ran) })
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })
	p.closeAdmission()
	waitChan(t, gctx.entered, time.Second, "closed retry ctx check")
	if st := p.Stats(); !st.Closed || st.RetryWaiting != 0 {
		t.Fatalf("Stats() while closed retry blocked = %+v", st)
	}
	close(gctx.release)
	if err := waitErrChan(t, res, time.Second, "closed retry result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext() error = %v, want context.Canceled", err)
	}
	select {
	case <-ran:
		t.Fatal("closed retry task ran")
	default:
	}
	waitState(t, p, time.Second, "retry slot released", func() bool { return p.Active() == 0 })
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolWaitRetryQueuedSpuriousBroadcast(t *testing.T) {
	deps := defaultPoolDeps()
	deps.submit = func(*ants.Pool, func()) error { return ants.ErrPoolOverload }
	p, err := newWithDeps(Options{Size: 1, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	p.retryWindow = 10 * time.Second
	p.retryBackoff = 5 * time.Second
	p.retryMaxBackoff = 5 * time.Second

	res := make(chan error, 1)
	go func() {
		res <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("task should not run") })
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })

	p.mu.Lock()
	p.stateWatch = make(chan struct{})
	watch := p.stateWatch
	close(p.stateCh)
	p.stateCh = make(chan struct{})
	p.mu.Unlock()

	waitChan(t, watch, time.Second, "retry waiter re-armed after spurious broadcast")
	if p.RetryWaiting() != 1 {
		t.Fatalf("RetryWaiting() = %d after spurious broadcast, want 1", p.RetryWaiting())
	}
	p.closeAdmission()
	if err := waitErrChan(t, res, time.Second, "retry aborted on close"); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("Submit() error = %v, want ErrPoolClosed", err)
	}
	waitState(t, p, time.Second, "retry slot released", func() bool { return p.Active() == 0 })
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolWaitActiveBroadcastActiveZero(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	const waiters = 3
	ctx := &barrierErrCtx{
		base:    context.Background(),
		want:    waiters,
		entered: make(chan struct{}, waiters),
		release: make(chan struct{}),
	}
	results := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() { results <- p.waitActive(ctx) }()
	}
	for i := 0; i < waiters; i++ {
		waitChan(t, ctx.entered, time.Second, "waitActive captured stateCh")
	}
	p.mu.Lock()
	oldStateCh := p.stateCh
	p.mu.Unlock()

	close(unblock)
	waitState(t, p, time.Second, "active zero", func() bool { return p.Active() == 0 })
	select {
	case <-oldStateCh:
	default:
		t.Fatal("active 1->0 did not close old stateCh")
	}
	p.mu.Lock()
	newStateCh := p.stateCh
	p.mu.Unlock()
	if newStateCh == oldStateCh {
		t.Fatal("stateCh was not replaced on active zero broadcast")
	}
	close(ctx.release)
	for i := 0; i < waiters; i++ {
		if err := waitErrChan(t, results, time.Second, "waitActive result"); err != nil {
			t.Fatalf("waitActive() error = %v, want nil", err)
		}
	}
}

func TestPoolWaitActiveActiveZeroDuringCanceledCheck(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	gctx := &scriptedCtx{
		base:     context.Background(),
		blockOn:  1,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		blockErr: context.Canceled,
	}
	res := make(chan error, 1)
	go func() { res <- p.waitActive(gctx) }()
	waitChan(t, gctx.entered, time.Second, "waitActive ctx check")
	if p.Active() != 1 {
		t.Fatalf("Active() = %d while ctx blocked, want 1", p.Active())
	}
	close(unblock)
	waitState(t, p, time.Second, "active zero", func() bool { return p.Active() == 0 })
	close(gctx.release)
	if err := waitErrChan(t, res, time.Second, "waitActive result"); err != nil {
		t.Fatalf("waitActive() error = %v, want nil when active became zero", err)
	}
}

func TestPoolCloseBroadcastClearsAdmitAndRetryQueues(t *testing.T) {
	var calls atomic.Int32
	deps := defaultPoolDeps()
	deps.submit = func(ap *ants.Pool, task func()) error {
		if calls.Add(1) == 1 {
			return ap.Submit(task)
		}
		return ants.ErrPoolOverload
	}
	p, err := newWithDeps(Options{Size: 2, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	retryRes := make(chan error, 1)
	go func() {
		retryRes <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("retry task should not run") })
	}()
	waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == 1 })

	admitRes := make(chan error, 1)
	go func() {
		admitRes <- p.SubmitGuarded(context.Background(), func(context.Context) { t.Error("admit task should not run") })
	}()
	waitState(t, p, time.Second, "admit waiter", func() bool { return p.Waiting() == 1 })

	p.mu.Lock()
	oldStateCh := p.stateCh
	admitW := p.admitHead
	retryW := p.retryHead
	p.mu.Unlock()
	if admitW == nil || retryW == nil {
		t.Fatalf("expected queued waiters: admit=%v retry=%v", admitW, retryW)
	}

	if err := p.ReleaseTimeoutContext(context.Background(), 0); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeout(0) error = %v, want ErrTimeout", err)
	}
	// 关闭同步清空队列/计数并通过 stateCh O(1) 广播，而非逐节点发送。
	if st := p.Stats(); !st.Closed || st.Waiting != 0 || st.RetryWaiting != 0 {
		t.Fatalf("Stats() after close = %+v", st)
	}
	p.mu.Lock()
	queuesEmpty := p.admitHead == nil && p.admitTail == nil && p.retryHead == nil && p.retryTail == nil
	p.mu.Unlock()
	if !queuesEmpty {
		t.Fatal("admit/retry queues not empty after close")
	}
	if admitW.state != waiterClosed || retryW.state != waiterClosed {
		t.Fatalf("waiter states after close = %v/%v, want closed", admitW.state, retryW.state)
	}
	select {
	case <-admitW.ch:
		t.Fatal("close closed admit waiter per-node channel")
	default:
	}
	select {
	case <-retryW.ch:
		t.Fatal("close closed retry waiter per-node channel")
	default:
	}
	select {
	case <-oldStateCh:
	default:
		t.Fatal("close did not close old stateCh")
	}
	p.mu.Lock()
	newStateCh := p.stateCh
	p.mu.Unlock()
	if newStateCh == oldStateCh {
		t.Fatal("stateCh not replaced on close broadcast")
	}

	if err := waitErrChan(t, admitRes, time.Second, "admit waiter close result"); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("admit Submit() error = %v, want ErrPoolClosed", err)
	}
	if err := waitErrChan(t, retryRes, time.Second, "retry waiter close result"); !errors.Is(err, ants.ErrPoolClosed) {
		t.Fatalf("retry Submit() error = %v, want ErrPoolClosed", err)
	}
	close(unblock)
	waitState(t, p, time.Second, "all tasks converged", func() bool { return p.Active() == 0 })
	if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout() error = %v", err)
	}
}

func TestPoolTuneBroadcastWakesAllRetryWaiters(t *testing.T) {
	var succeed atomic.Bool
	deps := defaultPoolDeps()
	deps.submit = func(_ *ants.Pool, task func()) error {
		if !succeed.Load() {
			return ants.ErrPoolOverload
		}
		task()
		return nil
	}
	p, err := newWithDeps(Options{Size: 2, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	p.retryWindow = 10 * time.Second
	p.retryBackoff = 5 * time.Second
	p.retryMaxBackoff = 5 * time.Second

	const waiters = 2
	results := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() { results <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
		want := i + 1
		waitState(t, p, time.Second, "retry waiter", func() bool { return p.RetryWaiting() == want })
	}
	succeed.Store(true)
	p.mu.Lock()
	oldStateCh := p.stateCh
	oldGen := p.notifyGen.Load()
	p.mu.Unlock()
	p.TuneContext(context.Background(), 4)
	select {
	case <-oldStateCh:
	default:
		t.Fatal("Tune did not close old stateCh")
	}
	p.mu.Lock()
	newStateCh := p.stateCh
	newGen := p.notifyGen.Load()
	p.mu.Unlock()
	if newStateCh == oldStateCh || newGen <= oldGen {
		t.Fatalf("Tune broadcast state: sameCh=%v gen=%d->%d", newStateCh == oldStateCh, oldGen, newGen)
	}
	for i := 0; i < waiters; i++ {
		if err := waitErrChan(t, results, time.Second, "retry result"); err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
	}
	waitState(t, p, time.Second, "retry converged", func() bool {
		return p.Active() == 0 && p.RetryWaiting() == 0 && p.Waiting() == 0
	})
}

func TestPoolSingleSlotReleaseWakesOnlyRetryHead(t *testing.T) {
	var calls atomic.Int32
	retryEntered := make(chan struct{})
	releaseRetry := make(chan struct{})
	var succeed atomic.Bool
	deps := defaultPoolDeps()
	deps.submit = func(ap *ants.Pool, task func()) error {
		switch n := calls.Add(1); {
		case n == 1:
			return ap.Submit(task) // blocker
		case n == 4:
			close(retryEntered)
			<-releaseRetry
			task()
			return nil
		default:
			if succeed.Load() {
				task()
				return nil
			}
			return ants.ErrPoolOverload
		}
	}
	p, err := newWithDeps(Options{Size: 3, Logger: discardLogger()}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	p.retryWindow = 10 * time.Second
	p.retryBackoff = 5 * time.Second
	p.retryMaxBackoff = 5 * time.Second

	started := make(chan struct{})
	unblock := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-unblock
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	firstRes := make(chan error, 1)
	go func() { firstRes <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, p, time.Second, "first retry waiter", func() bool { return p.RetryWaiting() == 1 })
	secondRes := make(chan error, 1)
	go func() { secondRes <- p.SubmitGuarded(context.Background(), func(context.Context) {}) }()
	waitState(t, p, time.Second, "second retry waiter", func() bool { return p.RetryWaiting() == 2 })

	close(unblock)
	waitChan(t, retryEntered, time.Second, "retry head entered")
	if got := calls.Load(); got != 4 {
		t.Fatalf("submit calls = %d, want 4 (only head retried)", got)
	}
	if got := p.RetryWaiting(); got != 1 {
		t.Fatalf("RetryWaiting() = %d, want 1 (non-head still waiting)", got)
	}
	select {
	case err := <-secondRes:
		t.Fatalf("second waiter returned early: %v", err)
	default:
	}
	succeed.Store(true)
	close(releaseRetry)
	if err := waitErrChan(t, firstRes, time.Second, "first result"); err != nil {
		t.Fatalf("first Submit() error = %v", err)
	}
	p.TuneContext(context.Background(), 4)
	if err := waitErrChan(t, secondRes, time.Second, "second result"); err != nil {
		t.Fatalf("second Submit() error = %v", err)
	}
	waitState(t, p, time.Second, "all slots released", func() bool {
		return p.Active() == 0 && p.RetryWaiting() == 0
	})
}

func TestPoolPanicLoggerIsolationAndReleaseOrder(t *testing.T) {
	logged := make(chan struct{}, 1)
	var activeAtLog atomic.Int32
	var p *Pool
	panicLogger := slog.New(slog.NewTextHandler(writerFunc(func([]byte) (int, error) {
		activeAtLog.Store(int32(p.Active()))
		select {
		case logged <- struct{}{}:
		default:
		}
		panic("logger panic")
	}), nil))
	p, err := New(Options{Size: 1, Logger: panicLogger})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	if err := p.SubmitGuarded(context.Background(), func(context.Context) { panic("task boom") }); err != nil {
		t.Fatal(err)
	}
	waitChan(t, logged, time.Second, "panic logged")
	if got := activeAtLog.Load(); got != 0 {
		t.Fatalf("Active() during task panic log = %d, want 0 (release before log)", got)
	}
	if got := p.Active(); got != 0 {
		t.Fatalf("Active() = %d after panic task, want 0", got)
	}
	// 下一个任务仍可执行，说明槽位与 wrapper 已归还。
	ran := make(chan struct{})
	if err := p.SubmitGuarded(context.Background(), func(context.Context) { close(ran) }); err != nil {
		t.Fatal(err)
	}
	waitChan(t, ran, time.Second, "post-panic task ran")
	waitState(t, p, time.Second, "post-panic release", func() bool { return p.Active() == 0 })

	// Run 中任务 panic + logger panic 仍返回 ErrTaskPanicked 并释放槽位。
	if err := p.RunGuarded(context.Background(), func(context.Context) error { panic("run boom") }); !errors.Is(err, ErrTaskPanicked) {
		t.Fatalf("Run(panic) error = %v, want ErrTaskPanicked", err)
	}
	waitState(t, p, time.Second, "run panic released", func() bool { return p.Active() == 0 })
}

func TestPoolUnderlyingAntsPanicHandlerCovered(t *testing.T) {
	logged := make(chan struct{}, 1)
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		select {
		case logged <- struct{}{}:
		default:
		}
		return len(p), nil
	}), nil))
	p, err := New(Options{Size: 1, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)
	if err := p.pool.Submit(func() { panic("raw ants panic") }); err != nil {
		t.Fatal(err)
	}
	waitChan(t, logged, time.Second, "ants panic handler logged")
}

func TestPoolBlockingDoneContextOutsideLock(t *testing.T) {
	p, err := New(Options{Size: 1, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.ReleaseTimeoutContext(context.Background(), time.Second)

	ctx := &blockingDoneCtx{
		base:    context.Background(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	res := make(chan error, 1)
	ctxTask := make(chan struct{})
	go func() {
		res <- p.SubmitGuarded(ctx, func(context.Context) { close(ctxTask) })
	}()
	waitChan(t, ctx.entered, time.Second, "Done call")
	if st := p.Stats(); st.Closed {
		t.Fatalf("Stats() while Done blocked = %+v", st)
	}
	otherRes := make(chan error, 1)
	otherDone := make(chan struct{})
	go func() {
		otherRes <- p.SubmitGuarded(context.Background(), func(context.Context) { close(otherDone) })
	}()
	waitChan(t, otherDone, time.Second, "other Submit while Done blocked")
	if err := waitErrChan(t, otherRes, time.Second, "other Submit result"); err != nil {
		t.Fatalf("other Submit() error = %v", err)
	}
	close(ctx.release)
	waitChan(t, ctxTask, time.Second, "blocked ctx task ran")
	if err := waitErrChan(t, res, time.Second, "SubmitContext result"); err != nil {
		t.Fatalf("SubmitContext() error = %v", err)
	}
	waitState(t, p, time.Second, "all done", func() bool { return p.Active() == 0 })
}

func TestPoolConcurrentSubmitCancelCloseStress(t *testing.T) {
	p, err := New(Options{Size: 4, OverloadRetryWindow: 20 * time.Millisecond, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	const blockers = 4
	blockStarted := make(chan struct{}, blockers)
	unblock := make(chan struct{})
	for i := 0; i < blockers; i++ {
		if err := p.SubmitGuarded(context.Background(), func(context.Context) {
			blockStarted <- struct{}{}
			<-unblock
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < blockers; i++ {
		waitChan(t, blockStarted, time.Second, "blocker started")
	}

	const workers = 12
	const attempts = 20
	var wg sync.WaitGroup
	var ran atomic.Int64
	errCh := make(chan error, workers*attempts)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for j := 0; j < attempts; j++ {
				switch (id + j) % 3 {
				case 0:
					ctx, cancel := context.WithCancel(context.Background())
					res := make(chan error, 1)
					go func() {
						res <- p.SubmitGuarded(ctx, func(context.Context) { ran.Add(1) })
					}()
					cancel()
					var err error
					select {
					case err = <-res:
					case <-time.After(5 * time.Second):
						errCh <- errors.New("concurrent SubmitContext timed out")
						continue
					}
					if err != nil && !errors.Is(err, context.Canceled) &&
						!errors.Is(err, ants.ErrPoolClosed) && !errors.Is(err, ants.ErrPoolOverload) {
						errCh <- err
					}
				case 1:
					err := p.SubmitGuarded(context.Background(), func(context.Context) { ran.Add(1) })
					if err != nil && !errors.Is(err, ants.ErrPoolClosed) && !errors.Is(err, ants.ErrPoolOverload) {
						errCh <- err
					}
				default:
					err := p.RunGuarded(context.Background(), func(context.Context) error {
						ran.Add(1)
						return nil
					})
					if err != nil && !errors.Is(err, ants.ErrPoolClosed) && !errors.Is(err, ants.ErrPoolOverload) &&
						!errors.Is(err, context.Canceled) {
						errCh <- err
					}
				}
			}
		}(i)
	}

	closerDone := make(chan struct{})
	go func() {
		defer close(closerDone)
		<-start
		for i := 0; i < 5; i++ {
			_ = p.ReleaseTimeoutContext(context.Background(), 0)
			_ = p.ReleaseTimeoutContext(context.Background(), time.Millisecond)
		}
		close(unblock)
		_ = p.ReleaseTimeoutContext(context.Background(), 5*time.Second)
	}()
	close(start)
	waitGroupTimeout(t, &wg, 10*time.Second)
	waitChan(t, closerDone, 10*time.Second, "closer done")
	if err := p.ReleaseTimeoutContext(context.Background(), 5*time.Second); err != nil {
		t.Fatalf("final ReleaseTimeout() error = %v", err)
	}
	close(errCh)
	for err := range errCh {
		t.Fatalf("unexpected concurrent submit error: %v", err)
	}
	waitState(t, p, 2*time.Second, "stress converged", func() bool {
		st := p.Stats()
		return st.Closed && st.Active == 0 && st.Waiting == 0 && st.RetryWaiting == 0
	})
	p.mu.Lock()
	clean := p.admitHead == nil && p.admitTail == nil && p.retryHead == nil && p.retryTail == nil &&
		p.active == 0 && p.waiting == 0 && p.retryWaiting == 0
	p.mu.Unlock()
	if !clean {
		t.Fatal("pool queues/counters not clean after stress")
	}
}
