package clientstate

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPayloadLeaseLifecycleTransitions(t *testing.T) {
	releases := 0
	lease := NewPayloadLease(func() { releases++ })

	if lease.State() != LeaseOwned {
		t.Fatalf("initial state = %v, want owned", lease.State())
	}
	// owned 状态仅允许 Enqueue/Abort/ForceAbort。
	if lease.StartWrite() {
		t.Fatal("owned StartWrite should be rejected")
	}
	if lease.WriteDone(nil) {
		t.Fatal("owned WriteDone should be rejected")
	}
	if lease.Release() {
		t.Fatal("owned Release should be rejected")
	}
	if !lease.Enqueue() {
		t.Fatal("owned Enqueue should succeed")
	}
	if lease.Enqueue() {
		t.Fatal("duplicate Enqueue should be rejected")
	}
	if lease.WriteDone(nil) {
		t.Fatal("queued WriteDone should be rejected")
	}
	if lease.Release() {
		t.Fatal("queued Release should be rejected")
	}
	if !lease.StartWrite() {
		t.Fatal("queued StartWrite should succeed")
	}
	if lease.StartWrite() {
		t.Fatal("duplicate StartWrite should be rejected")
	}
	if lease.Enqueue() {
		t.Fatal("in-flight Enqueue should be rejected")
	}
	if lease.Abort() {
		t.Fatal("in-flight Abort should be rejected in favor of ForceAbort")
	}
	if lease.Release() {
		t.Fatal("in-flight Release should be rejected before writer exit")
	}
	if !lease.WriteDone(nil) {
		t.Fatal("in-flight WriteDone(nil) should succeed")
	}
	if lease.WriteDone(nil) {
		t.Fatal("duplicate WriteDone should be rejected")
	}
	if lease.State() != LeaseWritten {
		t.Fatalf("state = %v, want written", lease.State())
	}
	if lease.Enqueue() || lease.StartWrite() || lease.Abort() || lease.ForceAbort() {
		t.Fatal("written lease should reject further lifecycle transitions")
	}
	if !lease.Release() {
		t.Fatal("written Release should succeed")
	}
	if releases != 1 {
		t.Fatalf("release callback count = %d, want 1", releases)
	}
	if lease.State() != LeaseReleased {
		t.Fatalf("state = %v, want released", lease.State())
	}
	// 重复释放与释放后的所有写/迁移均被拒绝且不重复回调。
	if lease.Release() {
		t.Fatal("double Release should be rejected")
	}
	if lease.Enqueue() || lease.StartWrite() || lease.WriteDone(nil) || lease.Abort() || lease.ForceAbort() {
		t.Fatal("released lease should reject all transitions (write-after-release)")
	}
	if releases != 1 {
		t.Fatalf("release callback count after double release = %d, want 1", releases)
	}
}

func TestPayloadLeaseFailedAndAbortPaths(t *testing.T) {
	// Writer 失败路径：WriteDone(err) -> failed。
	failedCalls := 0
	failed := NewPayloadLease(func() { failedCalls++ })
	if !failed.Enqueue() || !failed.StartWrite() {
		t.Fatal("failed path enqueue/start failed")
	}
	if !failed.WriteDone(errors.New("write failed")) {
		t.Fatal("WriteDone(err) should succeed")
	}
	if failed.State() != LeaseFailed {
		t.Fatalf("state = %v, want failed", failed.State())
	}
	if failed.ForceAbort() {
		t.Fatal("failed ForceAbort should be rejected")
	}
	if !failed.Release() || failedCalls != 1 {
		t.Fatalf("failed Release = true,calls=%d want true,1", failedCalls)
	}

	// 写入前 Abort：owned 与 queued 立即进入 aborted，释放后不重复回调。
	ownedAbortCalls := 0
	ownedAbort := NewPayloadLease(func() { ownedAbortCalls++ })
	if !ownedAbort.Abort() {
		t.Fatal("owned Abort should succeed")
	}
	if ownedAbort.State() != LeaseAborted {
		t.Fatalf("state = %v, want aborted", ownedAbort.State())
	}
	if ownedAbort.Abort() || ownedAbort.ForceAbort() || ownedAbort.StartWrite() || ownedAbort.WriteDone(nil) {
		t.Fatal("aborted lease should reject further lifecycle transitions")
	}
	if !ownedAbort.Release() || ownedAbortCalls != 1 {
		t.Fatalf("owned-abort Release = true,calls=%d want true,1", ownedAbortCalls)
	}
	if ownedAbort.Wait() != LeaseReleased {
		t.Fatalf("Wait after release = %v, want released", ownedAbort.Wait())
	}
	if ownedAbort.Release() || ownedAbortCalls != 1 {
		t.Fatal("double Release after abort should be rejected without callback")
	}

	queuedAbort := NewPayloadLease(nil)
	if !queuedAbort.Enqueue() || !queuedAbort.Abort() {
		t.Fatal("queued Abort should succeed")
	}
	if queuedAbort.State() != LeaseAborted || !queuedAbort.Release() {
		t.Fatal("queued abort should transition to aborted then release")
	}

	// 写入前 ForceAbort：owned 与 queued 同样立即 aborted。
	ownedForce := NewPayloadLease(nil)
	if !ownedForce.ForceAbort() {
		t.Fatal("owned ForceAbort should succeed")
	}
	if ownedForce.State() != LeaseAborted || ownedForce.ForceAbort() {
		t.Fatal("owned ForceAbort should abort once")
	}
	if !ownedForce.Release() {
		t.Fatal("owned ForceAbort Release should succeed")
	}

	queuedForce := NewPayloadLease(nil)
	if !queuedForce.Enqueue() || !queuedForce.ForceAbort() {
		t.Fatal("queued ForceAbort should succeed")
	}
	if queuedForce.State() != LeaseAborted || !queuedForce.Release() {
		t.Fatal("queued ForceAbort should transition to aborted then release")
	}

	// 零值租约无需构造即可使用；未 Wait 时 Abort 走 done 懒创建路径。
	var zero PayloadLease
	if zero.State() != LeaseOwned || zero.IsSettled() {
		t.Fatalf("zero lease state = %v settled=%v, want owned,false", zero.State(), zero.IsSettled())
	}
	if !zero.Abort() {
		t.Fatal("zero lease Abort should succeed")
	}
	if zero.State() != LeaseAborted || !zero.Release() {
		t.Fatal("zero lease abort/release failed")
	}
}

func TestPayloadLeaseForceAbortInFlightDefersRelease(t *testing.T) {
	calls := 0
	lease := NewPayloadLease(func() { calls++ })
	if !lease.Enqueue() || !lease.StartWrite() {
		t.Fatal("enqueue/start failed")
	}
	if !lease.ForceAbort() {
		t.Fatal("in-flight ForceAbort should be accepted")
	}
	if lease.ForceAbort() {
		t.Fatal("duplicate in-flight ForceAbort should be rejected")
	}
	if lease.State() != LeaseInFlight {
		t.Fatalf("state after in-flight ForceAbort = %v, want in-flight", lease.State())
	}
	// writer 尚未退出：释放必须被拒绝，回调不得提前执行。
	if lease.Release() {
		t.Fatal("Release before WriteDone must be rejected")
	}
	if calls != 0 {
		t.Fatalf("release callback ran before writer exit: %d", calls)
	}
	// 强关期间 WriteDone 统一进入 aborted，即使 err 非 nil。
	if !lease.WriteDone(errors.New("ignored after force abort")) {
		t.Fatal("WriteDone after ForceAbort should succeed")
	}
	if lease.State() != LeaseAborted {
		t.Fatalf("state after forced WriteDone = %v, want aborted", lease.State())
	}
	if !lease.Release() || calls != 1 {
		t.Fatalf("Release after writer exit = true,calls=%d want true,1", calls)
	}
	if lease.Release() || calls != 1 {
		t.Fatal("second Release should not re-run callback")
	}

	// 强关期间 WriteDone(nil) 同样进入 aborted。
	leaseNil := NewPayloadLease(nil)
	if !leaseNil.Enqueue() || !leaseNil.StartWrite() || !leaseNil.ForceAbort() {
		t.Fatal("setup failed")
	}
	if !leaseNil.WriteDone(nil) || leaseNil.State() != LeaseAborted {
		t.Fatal("force-aborted WriteDone(nil) should enter aborted")
	}
	if !leaseNil.Release() {
		t.Fatal("release after forced nil write should succeed")
	}
}

func TestPayloadLeaseSettlementDecoupledFromRelease(t *testing.T) {
	lease := NewPayloadLease(nil)
	if lease.IsSettled() {
		t.Fatal("new lease should not be settled")
	}
	if !lease.MarkSettled() {
		t.Fatal("first MarkSettled should succeed")
	}
	if lease.MarkSettled() {
		t.Fatal("second MarkSettled should be rejected")
	}
	if !lease.IsSettled() {
		t.Fatal("lease should report settled")
	}
	// 结算不推进生命周期，也不允许释放未完成写入的租约。
	if lease.State() != LeaseOwned || lease.Release() {
		t.Fatalf("settlement changed lifecycle: state=%v", lease.State())
	}

	// 释放后再结算仍被允许，体现二者解耦。
	released := NewPayloadLease(nil)
	if !released.Enqueue() || !released.StartWrite() || !released.WriteDone(nil) || !released.Release() {
		t.Fatal("release-without-settle setup failed")
	}
	if released.IsSettled() {
		t.Fatal("released lease should still be unsettled")
	}
	if !released.MarkSettled() || !released.IsSettled() || released.MarkSettled() {
		t.Fatal("post-release settlement semantics broken")
	}
}

func TestPayloadLeaseCallbackNilPanicAndReentrant(t *testing.T) {
	// nil 回调安全（零值）。
	var zero PayloadLease
	if !zero.Enqueue() || !zero.StartWrite() || !zero.WriteDone(nil) || !zero.Release() {
		t.Fatal("zero-value nil callback lifecycle failed")
	}
	if zero.Release() {
		t.Fatal("zero-value double release should be rejected")
	}

	// 回调 panic 被隔离，释放状态保持已提交且不重复调用。
	panicCalls := 0
	panicLease := NewPayloadLease(func() {
		panicCalls++
		panic("callback panic")
	})
	if !panicLease.Enqueue() || !panicLease.StartWrite() || !panicLease.WriteDone(nil) {
		t.Fatal("panic callback setup failed")
	}
	if !panicLease.Release() {
		t.Fatal("Release should succeed even if callback panics")
	}
	if panicLease.State() != LeaseReleased {
		t.Fatalf("state after panic callback = %v, want released", panicLease.State())
	}
	if panicLease.Release() || panicCalls != 1 {
		t.Fatalf("second Release = false,calls=%d want false,1", panicCalls)
	}

	// 回调在锁外执行：重入 State/Release 不会死锁，且看到已释放状态。
	var reentrant *PayloadLease
	var stateInCallback LeaseState
	var doubleReleaseInCallback bool
	reentrant = NewPayloadLease(func() {
		stateInCallback = reentrant.State()
		doubleReleaseInCallback = reentrant.Release()
	})
	if !reentrant.Enqueue() || !reentrant.StartWrite() || !reentrant.WriteDone(nil) {
		t.Fatal("reentrant callback setup failed")
	}
	if !reentrant.Release() {
		t.Fatal("reentrant Release should succeed")
	}
	if stateInCallback != LeaseReleased || doubleReleaseInCallback {
		t.Fatalf("callback observed state=%v doubleRelease=%v, want released,false", stateInCallback, doubleReleaseInCallback)
	}
}

func waitPayloadLeaseWaiter(t *testing.T, l *PayloadLease) {
	t.Helper()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		l.mu.Lock()
		ready := l.done != nil
		l.mu.Unlock()
		if ready {
			return
		}
		select {
		case <-timer.C:
			t.Fatal("PayloadLease waiter not registered")
		default:
			runtime.Gosched()
		}
	}
}

func TestPayloadLeaseWaitUnblocking(t *testing.T) {
	// 零值 Wait 阻塞，Abort 唤醒；wait 首次懒创建 channel。
	var zero PayloadLease
	result := make(chan LeaseState, 1)
	go func() { result <- zero.Wait() }()
	waitPayloadLeaseWaiter(t, &zero)
	select {
	case got := <-result:
		t.Fatalf("Wait returned before abort: %v", got)
	default:
	}
	if !zero.Abort() {
		t.Fatal("zero Abort failed")
	}
	select {
	case got := <-result:
		if got != LeaseAborted {
			t.Fatalf("Wait after abort = %v, want aborted", got)
		}
	case <-time.After(time.Second):
		t.Fatal("Wait did not unblock after Abort")
	}

	// 构造租约预先创建 channel：多 waiter 在 Release 时全部唤醒。
	released := NewPayloadLease(nil)
	if !released.Enqueue() || !released.StartWrite() || !released.WriteDone(nil) {
		t.Fatal("release wait setup failed")
	}
	const waiters = 4
	results := make(chan LeaseState, waiters)
	for i := 0; i < waiters; i++ {
		go func() { results <- released.Wait() }()
	}
	runtime.Gosched()
	select {
	case got := <-results:
		t.Fatalf("Wait returned before release: %v", got)
	default:
	}
	if !released.Release() {
		t.Fatal("Release failed")
	}
	for i := 0; i < waiters; i++ {
		select {
		case got := <-results:
			if got != LeaseReleased {
				t.Fatalf("Wait after release = %v, want released", got)
			}
		case <-time.After(time.Second):
			t.Fatal("Wait did not unblock after Release")
		}
	}

	// in-flight 强关立即通过 AbortCh 通知，但 Wait 仍等待 writer 调用 WriteDone；
	// Release 仍延迟到 writer 退出，避免 Wait 返回 InFlight 引发忙旋。
	inflight := NewPayloadLease(nil)
	if !inflight.Enqueue() || !inflight.StartWrite() {
		t.Fatal("inflight wait setup failed")
	}
	abortCh := inflight.AbortCh()
	inflightResult := make(chan LeaseState, 1)
	go func() { inflightResult <- inflight.Wait() }()
	runtime.Gosched()
	select {
	case got := <-inflightResult:
		t.Fatalf("Wait returned before ForceAbort: %v", got)
	default:
	}
	if !inflight.ForceAbort() {
		t.Fatal("inflight ForceAbort failed")
	}
	select {
	case <-abortCh:
	case <-time.After(time.Second):
		t.Fatal("AbortCh did not close after in-flight ForceAbort")
	}
	select {
	case got := <-inflightResult:
		t.Fatalf("Wait returned while still in-flight after ForceAbort: %v", got)
	default:
	}
	if inflight.Release() {
		t.Fatal("Release must remain rejected until writer calls WriteDone")
	}
	if !inflight.WriteDone(nil) {
		t.Fatal("WriteDone after force abort failed")
	}
	select {
	case got := <-inflightResult:
		if got != LeaseAborted {
			t.Fatalf("Wait after WriteDone = %v, want aborted", got)
		}
	case <-time.After(time.Second):
		t.Fatal("Wait did not unblock after WriteDone")
	}
	if !inflight.Release() {
		t.Fatal("release after writer exit failed")
	}
}

func TestPayloadLeaseConcurrentReleaseSettleAndTransitions(t *testing.T) {
	const workers = 16
	// 并发 Release/MarkSettled：恰好一次释放与结算、回调仅一次。
	for iter := 0; iter < 64; iter++ {
		var callbacks atomic.Int64
		lease := NewPayloadLease(func() { callbacks.Add(1) })
		if !lease.Enqueue() || !lease.StartWrite() || !lease.WriteDone(nil) {
			t.Fatal("concurrent settle setup failed")
		}
		var releaseWins atomic.Int64
		var settleWins atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				if lease.Release() {
					releaseWins.Add(1)
				}
			}()
			go func() {
				defer wg.Done()
				if lease.MarkSettled() {
					settleWins.Add(1)
				}
			}()
		}
		wg.Wait()
		if releaseWins.Load() != 1 || callbacks.Load() != 1 {
			t.Fatalf("release wins=%d callbacks=%d, want 1,1", releaseWins.Load(), callbacks.Load())
		}
		if settleWins.Load() != 1 || !lease.IsSettled() {
			t.Fatalf("settle wins=%d settled=%v, want 1,true", settleWins.Load(), lease.IsSettled())
		}
		if lease.State() != LeaseReleased || lease.Release() || callbacks.Load() != 1 {
			t.Fatalf("post-concurrent state=%v callbacks=%d", lease.State(), callbacks.Load())
		}
	}

	// 全操作并发竞争：无 data race/死锁，最终清理后恰好一次回调。
	for iter := 0; iter < 128; iter++ {
		var callbacks atomic.Int64
		var invalidCallback atomic.Bool
		var lease *PayloadLease
		lease = NewPayloadLease(func() {
			if lease.State() != LeaseReleased {
				invalidCallback.Store(true)
			}
			callbacks.Add(1)
		})
		start := make(chan struct{})
		ops := []func(){
			func() { lease.Enqueue() },
			func() { lease.StartWrite() },
			func() { lease.WriteDone(nil) },
			func() { lease.Abort() },
			func() { lease.ForceAbort() },
			func() { lease.Release() },
			func() { lease.MarkSettled() },
			func() { _ = lease.IsSettled(); _ = lease.State() },
		}
		var wg sync.WaitGroup
		for _, op := range ops {
			wg.Add(1)
			go func(f func()) {
				defer wg.Done()
				<-start
				f()
				lease.Release()
			}(op)
		}
		close(start)
		wg.Wait()
		// 清理可能停留在 queued/in-flight 的合法中间态。
		lease.ForceAbort()
		if lease.State() == LeaseInFlight {
			if !lease.WriteDone(nil) {
				t.Fatal("cleanup WriteDone on in-flight failed")
			}
		}
		if !lease.Release() && lease.State() != LeaseReleased {
			t.Fatalf("cleanup release failed in state %v", lease.State())
		}
		if lease.State() != LeaseReleased {
			t.Fatalf("final state = %v, want released", lease.State())
		}
		if callbacks.Load() != 1 {
			t.Fatalf("callbacks = %d, want 1", callbacks.Load())
		}
		if invalidCallback.Load() {
			t.Fatal("callback observed non-released state")
		}
	}
}
