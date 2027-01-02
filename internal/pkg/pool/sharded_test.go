package pool

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
)

func waitShardedState(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		if cond() {
			return
		}
		select {
		case <-timer.C:
			if cond() {
				return
			}
			t.Fatalf("等待%s超时", desc)
		default:
			runtime.Gosched()
		}
	}
}

func TestShardedPoolConstructionAndStats(t *testing.T) {
	for _, shards := range []int{-1, 0, 3, 63, 65, 128} {
		if _, err := NewShardedPool(Options{Size: 1}, shards); !errors.Is(err, ErrInvalidShards) {
			t.Fatalf("NewShardedPool(shards=%d) err = %v, want ErrInvalidShards", shards, err)
		}
	}
	var nilSP *ShardedPool
	if nilSP.ShardCount() != 0 || nilSP.IsTaskContext(context.Background()) {
		t.Fatal("nil ShardedPool helpers should be zero-safe")
	}
	if nilSP.IsTaskContext(nil) {
		t.Fatal("nil ctx should not be task context")
	}

	sp1, err := NewShardedPool(Options{Size: 1}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if sp1.ShardCount() != 1 {
		t.Fatalf("shards=1 ShardCount = %d", sp1.ShardCount())
	}
	sp1.ReleaseContext(context.Background())

	sp, err := NewShardedPool(Options{Size: 8}, 4)
	if err != nil {
		t.Fatal(err)
	}
	stats := sp.Stats()
	if stats.Shards != 4 || stats.Cap != 32 || stats.Closed {
		t.Fatalf("initial stats = %+v", stats)
	}
	sp.ReleaseContext(context.Background())
	stats = sp.Stats()
	if !stats.Closed || stats.Release == 0 {
		t.Fatalf("stats after Release = %+v", stats)
	}

	unbounded, err := NewShardedPool(Options{Size: -1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if st := unbounded.Stats(); st.Cap != -1 || st.Shards != 2 {
		t.Fatalf("unbounded stats = %+v", st)
	}
	unbounded.ReleaseContext(context.Background())

	// 构造失败清理：首片失败（无已建分片）与后续分片失败（已建分片需释放）。
	if _, err := NewShardedPool(Options{Size: -2}, 2); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("invalid size err = %v, want ErrInvalidSize", err)
	}
	errBoom := errors.New("boom")
	for _, failAt := range []int{1, 2} {
		var calls atomic.Int32
		deps := defaultPoolDeps()
		deps.newAnts = func(size int, opts ...ants.Option) (*ants.Pool, error) {
			if int(calls.Add(1)) == failAt {
				return nil, errBoom
			}
			return ants.NewPool(size, opts...)
		}
		if _, err := newShardedPoolWithDeps(Options{Size: 1}, 4, deps); !errors.Is(err, errBoom) {
			t.Fatalf("failAt=%d err = %v, want boom", failAt, err)
		}
	}
}

func TestShardedPoolRoutingAndTaskMethods(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 4}, 4)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 8)
	gate := make(chan struct{})
	for i := 0; i < 8; i++ {
		if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
			started <- struct{}{}
			<-gate
		}); err != nil {
			t.Fatalf("Submit %d err = %v", i, err)
		}
	}
	for i := 0; i < 8; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("blocked task did not start")
		}
	}
	for i, sh := range sp.shards {
		if got := sh.Active(); got != 2 {
			t.Fatalf("shard %d active = %d, want 2 (round-robin)", i, got)
		}
	}
	if stats := sp.Stats(); stats.Active != 8 || stats.Closed {
		t.Fatalf("active stats = %+v", stats)
	}
	close(gate)
	sp.ReleaseContext(context.Background())

	// nil task 在所有提交/执行入口返回 ErrNilTask 且不消耗路由。
	spNil, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(spNil.SubmitGuarded(context.Background(), nil), ErrNilTask) ||
		!errors.Is(spNil.SubmitGuarded(context.Background(), nil), ErrNilTask) ||
		!errors.Is(spNil.SubmitGuarded(context.Background(), nil), ErrNilTask) ||
		!errors.Is(spNil.RunGuarded(context.Background(), nil), ErrNilTask) ||
		!errors.Is(spNil.RunGuarded(context.Background(), nil), ErrNilTask) {
		t.Fatal("nil task should return ErrNilTask for all sharded entrypoints")
	}
	// 以下按 2 的幂 round-robin 覆盖各执行方法。
	done := make(chan struct{})
	if err := spNil.SubmitGuarded(context.Background(), func(ctx context.Context) {
		if ctx == nil {
			t.Error("SubmitContext got nil ctx")
		}
		close(done)
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("SubmitContext task did not run")
	}

	guardedDone := make(chan error, 1)
	var escapedCtx context.Context
	if err := spNil.SubmitGuarded(context.Background(), func(ctx context.Context) {
		escapedCtx = ctx
		if !spNil.IsTaskContext(ctx) {
			guardedDone <- errors.New("guarded ctx not recognized")
			return
		}
		if err := spNil.ReleaseContext(ctx); !errors.Is(err, ErrReleaseFromTask) {
			guardedDone <- err
			return
		}
		if err := spNil.ReleaseTimeoutContext(ctx, time.Second); !errors.Is(err, ErrReleaseFromTask) {
			guardedDone <- err
			return
		}
		if err := spNil.TuneContext(ctx, 1); !errors.Is(err, ErrTuneFromTask) {
			guardedDone <- err
			return
		}
		guardedDone <- nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := waitErrChan(t, guardedDone, time.Second, "SubmitGuarded result"); err != nil {
		t.Fatalf("SubmitGuarded guarded checks err = %v", err)
	}
	// 回调在返回前发送结果，令牌在任务真正退出时清除；先等待任务槽位归还再断言逃逸 ctx 失效。
	waitState(t, spNil.shards[0], time.Second, "SubmitGuarded task finished", func() bool {
		return spNil.shards[0].Active() == 0
	})
	if spNil.IsTaskContext(escapedCtx) {
		t.Fatal("escaped guarded ctx should not be task context after task ends")
	}

	errTask := errors.New("run error")
	if err := spNil.RunGuarded(context.Background(), func(_ context.Context) error {
		return errTask
	}); !errors.Is(err, errTask) {
		t.Fatalf("Run err = %v, want errTask", err)
	}

	if err := spNil.RunGuarded(context.Background(), func(ctx context.Context) error {
		if !spNil.IsTaskContext(ctx) {
			return errors.New("RunGuarded ctx not recognized")
		}
		return nil
	}); err != nil {
		t.Fatalf("RunGuarded err = %v", err)
	}

	// Tune / TuneContext 外部调用生效；无任务 ctx 返回 nil。
	if err := spNil.TuneContext(context.Background(), 5); err != nil {
		t.Fatalf("TuneContext external err = %v", err)
	}
	for i, sh := range spNil.shards {
		if got := sh.Cap(); got != 5 {
			t.Fatalf("shard %d cap after Tune = %d, want 5", i, got)
		}
	}
	spNil.TuneContext(context.Background(), 3)
	stats := spNil.Stats()
	if stats.Cap != 6 {
		t.Fatalf("stats cap after Tune = %d, want 6", stats.Cap)
	}
	spNil.ReleaseContext(context.Background())
}

func TestShardedPoolRelease(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	gate := make(chan struct{})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-gate
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	done := make(chan struct{})
	go func() {
		sp.ReleaseContext(context.Background())
		close(done)
	}()
	waitShardedState(t, time.Second, "all shards closed admission", func() bool {
		for _, sh := range sp.shards {
			if !sh.isClosed() {
				return false
			}
		}
		return true
	})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {}); err == nil {
		t.Fatal("Submit after Release should fail")
	}
	close(gate)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Release did not return after task finished")
	}
	// 重复 Release 幂等。
	sp.ReleaseContext(context.Background())
}

func TestShardedPoolReleaseTimeout(t *testing.T) {
	// timeout <= 0 且无活跃任务。
	noActive, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := noActive.ReleaseTimeoutContext(context.Background(), 0); err != nil {
		t.Fatalf("ReleaseTimeout(0) no active err = %v", err)
	}

	sp, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	gate := make(chan struct{})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-gate
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	// timeout <= 0 且存在活跃任务。
	if err := sp.ReleaseTimeoutContext(context.Background(), 0); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeout(0) active err = %v, want ErrTimeout", err)
	}
	close(gate)
	if err := sp.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("ReleaseTimeout after unblock err = %v", err)
	}

	// timeout > 0 超时后重试收敛。
	sp2, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started2 := make(chan struct{})
	gate2 := make(chan struct{})
	if err := sp2.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-gate2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	result := make(chan error, 1)
	go func() {
		result <- sp2.ReleaseTimeoutContext(context.Background(), 20*time.Millisecond)
	}()
	if err := waitErrChan(t, result, time.Second, "ReleaseTimeout timeout result"); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeout timeout err = %v, want ErrTimeout", err)
	}
	close(gate2)
	if err := sp2.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("second ReleaseTimeout err = %v", err)
	}
}

func TestShardedPoolReleaseContextVariants(t *testing.T) {
	// 无任务 + nil ctx。
	empty, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := empty.ReleaseContext(nil); err != nil { //nolint:staticcheck
		t.Fatalf("ReleaseContext(nil) err = %v", err)
	}

	// ctx 取消返回 ctx.Err 且任务仍运行，可重试收敛。
	sp, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	gate := make(chan struct{})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-gate
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result := make(chan error, 1)
	go func() {
		result <- sp.ReleaseContext(ctx)
	}()
	if err := waitErrChan(t, result, time.Second, "ReleaseContext cancel result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReleaseContext canceled err = %v, want context.Canceled", err)
	}
	close(gate)
	if err := sp.ReleaseContext(context.Background()); err != nil {
		t.Fatalf("ReleaseContext retry err = %v", err)
	}
}

func TestShardedPoolReleaseTimeoutContextVariants(t *testing.T) {
	// timeout > 0 成功（nil ctx 走默认 background）。
	okPool, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := okPool.ReleaseTimeoutContext(nil, time.Second); err != nil { //nolint:staticcheck
		t.Fatalf("ReleaseTimeoutContext(nil) err = %v", err)
	}

	// timeout <= 0 无活跃任务。
	noActive, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := noActive.ReleaseTimeoutContext(context.Background(), 0); err != nil {
		t.Fatalf("ReleaseTimeoutContext(0) no active err = %v", err)
	}

	// 父 ctx 取消优先返回 ctx.Err。
	parentCanceled, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	gate := make(chan struct{})
	if err := parentCanceled.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-gate
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result := make(chan error, 1)
	go func() {
		result <- parentCanceled.ReleaseTimeoutContext(ctx, time.Second)
	}()
	if err := waitErrChan(t, result, time.Second, "ReleaseTimeoutContext parent cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("parent canceled err = %v, want context.Canceled", err)
	}
	close(gate)
	if err := parentCanceled.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("parent canceled retry err = %v", err)
	}

	// 自身 timeout 到期返回 ants.ErrTimeout。
	selfTimeout, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started2 := make(chan struct{})
	gate2 := make(chan struct{})
	if err := selfTimeout.SubmitGuarded(context.Background(), func(context.Context) {
		close(started2)
		<-gate2
	}); err != nil {
		t.Fatal(err)
	}
	<-started2
	result2 := make(chan error, 1)
	go func() {
		result2 <- selfTimeout.ReleaseTimeoutContext(context.Background(), 20*time.Millisecond)
	}()
	if err := waitErrChan(t, result2, time.Second, "ReleaseTimeoutContext self timeout"); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("self timeout err = %v, want ErrTimeout", err)
	}
	close(gate2)
	if err := selfTimeout.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("self timeout retry err = %v", err)
	}

	// timeout <= 0 且存在活跃任务。
	activeZero, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started3 := make(chan struct{})
	gate3 := make(chan struct{})
	if err := activeZero.SubmitGuarded(context.Background(), func(context.Context) {
		close(started3)
		<-gate3
	}); err != nil {
		t.Fatal(err)
	}
	<-started3
	if err := activeZero.ReleaseTimeoutContext(context.Background(), 0); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeoutContext(0) active err = %v, want ErrTimeout", err)
	}
	// timeout <= 0 不检查父 ctx：即使父 ctx 已取消，仍有活跃任务时返回 ErrTimeout。
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := activeZero.ReleaseTimeoutContext(canceledCtx, 0); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeoutContext(0, canceled ctx) active err = %v, want ErrTimeout", err)
	}
	close(gate3)
	if err := activeZero.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("active zero retry err = %v", err)
	}
}

func TestShardedPoolConcurrentSubmitReleaseStress(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 2}, 4)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	ready := make(chan struct{}, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = sp.SubmitGuarded(context.Background(), func(context.Context) {})
				if j == 0 {
					ready <- struct{}{}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 16; i++ {
			<-ready
		}
		sp.ReleaseContext(context.Background())
	}()
	wg.Wait()
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {}); err == nil {
		t.Fatal("Submit after concurrent Release should fail")
	}
	if st := sp.Stats(); !st.Closed || st.Active != 0 {
		t.Fatalf("stats after concurrent release = %+v", st)
	}
}

func TestShardedPoolAllShardsActiveReleaseTimeout(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 2)
	gate := make(chan struct{})
	for i := 0; i < 2; i++ {
		if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
			started <- struct{}{}
			<-gate
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		<-started
	}
	if err := sp.ReleaseTimeoutContext(context.Background(), 0); !errors.Is(err, ants.ErrTimeout) {
		t.Fatalf("ReleaseTimeout(0) all active err = %v, want ErrTimeout", err)
	}
	if st := sp.Stats(); !st.Closed || st.Active != 2 {
		t.Fatalf("all-active stats = %+v, want Closed/Action=2", st)
	}
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {}); err == nil {
		t.Fatal("Submit after closing all shards should fail")
	}
	close(gate)
	if err := sp.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("retry ReleaseTimeout err = %v", err)
	}
}

func TestShardedPoolOverloadNoMigration(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 1, Nonblocking: true}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.ReleaseContext(context.Background())
	started := make(chan struct{})
	gate := make(chan struct{})
	// round-robin 第 0 个任务路由到 shard 0 并阻塞。
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-gate
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	// 第 1 个任务路由到空闲 shard 1 成功；第 2 个任务路由回占满的 shard 0 必须过载失败，不迁移到 shard 1。
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("second shard submit err = %v", err)
	}
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) {}); !errors.Is(err, ants.ErrPoolOverload) {
		t.Fatalf("overloaded target shard err = %v, want ErrPoolOverload", err)
	}
	close(gate)
}

func TestShardedPoolTaskGuardCrossPool(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.ReleaseContext(context.Background())
	other, err := New(Options{Size: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer other.ReleaseContext(context.Background())

	var escaped context.Context
	if err := sp.RunGuarded(context.Background(), func(ctx context.Context) error {
		if !sp.IsTaskContext(ctx) {
			return errors.New("own guarded ctx not recognized")
		}
		if other.IsTaskContext(ctx) {
			return errors.New("other pool recognized foreign ctx")
		}
		if err := sp.TuneContext(ctx, 2); !errors.Is(err, ErrTuneFromTask) {
			return errors.New("TuneContext in guarded task should fail")
		}
		escaped = ctx
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if sp.IsTaskContext(escaped) {
		t.Fatal("escaped guarded ctx should not stay active")
	}
	sp2, err := NewShardedPool(Options{Size: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer sp2.ReleaseContext(context.Background())
	if sp2.IsTaskContext(escaped) {
		t.Fatal("foreign sharded pool recognized escaped ctx")
	}
}

func TestShardedPoolTiltedStatsAndNilTaskRoundRobin(t *testing.T) {
	sp, err := NewShardedPool(Options{Size: 1, Nonblocking: true}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.ReleaseContext(context.Background())
	// nil task 不消耗 round-robin 序号：连续 nil 提交后首个真实任务仍落 shard 0。
	if err := sp.SubmitGuarded(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("nil Submit err = %v", err)
	}
	if err := sp.SubmitGuarded(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("nil SubmitContext err = %v", err)
	}
	if err := sp.SubmitGuarded(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("nil SubmitGuarded err = %v", err)
	}
	started := make(chan struct{})
	gate := make(chan struct{})
	if err := sp.SubmitGuarded(context.Background(), func(context.Context) { close(started); <-gate }); err != nil {
		t.Fatal(err)
	}
	<-started
	if got := sp.shards[0].Stats().Active; got != 1 {
		t.Fatalf("first real task active shard0 = %d, want 1", got)
	}
	if got := sp.shards[1].Stats().Active; got != 0 {
		t.Fatalf("shard1 active = %d, want 0", got)
	}
	close(gate)
	if st := sp.Stats(); st.Shards != 2 || st.Cap != 2 {
		t.Fatalf("stats = %+v", st)
	}
}
