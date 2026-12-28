package ws

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// 同步/异步路径共享 OnClosed+finalize 串行执行器：回调返回前不得关闭 closeDone，
// 且 OnClosed 在并发路径下恰好一次。
func TestFixF3CloseFinalizeSerializesOnClosed(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	cbErrSentinel := errors.New("fix-f3-onclosed")
	var calls atomic.Int32
	srv.OnClosed = func(*Client) error {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return cbErrSentinel
	}
	cfg := normalizeStopNotifyConfig(srv.config)
	notify, ok := srv.prepareStopNotifier(cfg)
	if !ok || notify == nil {
		t.Fatal("prepareStopNotifier failed")
	}
	c := covNewClient(13001, nil, srv)
	c.OnError = nil
	o := c.ensureCloseOutcome()
	c.finishCloseResource(o, nil)
	entry, owner, err := srv.admitStopCallback(c, o, notify, time.Now().Add(2*time.Second), nil, 0)
	if err != nil || !owner {
		t.Fatalf("admit = owner=%v err=%v", owner, err)
	}
	first := make(chan error, 1)
	go func() { first <- c.finalizeCallbackPhase(o, srv, true, true, entry) }()
	<-started
	second := make(chan error, 1)
	go func() { second <- c.finalizeCallbackPhase(o, srv, true, false, nil) }()
	select {
	case <-c.closeDone:
		t.Fatal("closeDone closed before OnClosed returned")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	for _, ch := range []chan error{first, second} {
		if err := <-ch; !errors.Is(err, cbErrSentinel) {
			t.Fatalf("finalizeCallbackPhase err = %v, want onclosed error", err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("OnClosed calls = %d, want 1", calls.Load())
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("closeDone not closed after finalize")
	}
	srv.releaseStopCallback(entry, nil)
	srv.shutdownStopNotifier(time.Now().Add(time.Second))
}

// shutdown 后 prepare/admit/submit 均感知 stopping：拒绝新工作并返回明确错误。
func TestFixF3StopNotifierStoppingRejects(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) { c.StopNotifyWorkers = 1 })
	cfg := normalizeStopNotifyConfig(srv.config)
	notify, ok := srv.prepareStopNotifier(cfg)
	if !ok || notify == nil {
		t.Fatal("prepareStopNotifier failed")
	}
	admitted := covNewClient(13006, nil, srv)
	admitted.OnError = nil
	oAdmitted := admitted.ensureCloseOutcome()
	admitted.finishCloseResource(oAdmitted, nil)
	entry, owner, err := srv.admitStopCallback(admitted, oAdmitted, notify, time.Now().Add(time.Second), nil, 0)
	if err != nil || !owner {
		t.Fatalf("pre-shutdown admit = owner=%v err=%v", owner, err)
	}
	srv.shutdownStopNotifier(time.Now().Add(time.Second))
	if n, ok := srv.prepareStopNotifier(cfg); ok || n != nil {
		t.Fatalf("prepare after shutdown = %v,%v, want nil,false", n, ok)
	}
	c := covNewClient(13002, nil, srv)
	o := c.ensureCloseOutcome()
	if e, ow, err := srv.admitStopCallback(c, o, notify, time.Now().Add(time.Second), nil, 0); e != nil || ow || !errors.Is(err, errStopNotifierStopped) {
		t.Fatalf("admit after shutdown = %v,%v,%v", e, ow, err)
	}
	if err := srv.submitStopTerminal(entry); !errors.Is(err, errStopNotifierStopped) {
		t.Fatalf("submit after shutdown err = %v", err)
	}
	if st := srv.Stats(); st.StopCallbacksPending != 0 {
		t.Fatalf("submit after shutdown leaked slot: pending=%d", st.StopCallbacksPending)
	}
	select {
	case <-admitted.closeDone:
	default:
		t.Fatal("submit after shutdown did not finalize closeDone")
	}

	// 通知器从未创建时的 shutdown 同样阻止后续懒创建 worker。
	srv2 := covManualServer()
	srv2.config = covValidConfig()
	srv2.config.StopNotifyMode = "async"
	srv2.shutdownStopNotifier(time.Now())
	if n, ok := srv2.prepareStopNotifier(cfg); ok || n != nil {
		t.Fatalf("prepare after nil-notifier shutdown = %v,%v, want nil,false", n, ok)
	}
}

// 多 worker 并发执行 OnError 时按 goroutine 集合跟踪，重入抑制仍准确。
func TestFixF3ReportCallbackGIDsConcurrent(t *testing.T) {
	c := covNewClient(13003, nil, nil)
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var bad atomic.Bool
	handler := func(EventError, error) {
		gid := currentGoroutineID()
		if !c.inReportCallback(gid) {
			bad.Store(true)
		}
		started <- struct{}{}
		<-release
		if !c.inReportCallback(gid) {
			bad.Store(true)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.executeReportTask(handler, PING_ERROR, errors.New("concurrent"))
		}()
	}
	<-started
	<-started
	close(release)
	wg.Wait()
	if bad.Load() {
		t.Fatal("report callback goroutine set lost concurrently")
	}
	if c.inReportCallback(currentGoroutineID()) {
		t.Fatal("report callback gid leaked after execution")
	}

	var calls atomic.Int32
	c.OnError = func(EventError, error) { calls.Add(1) }
	gid := currentGoroutineID()
	c.enterReportCallback(gid)
	c.reportError(PING_ERROR, errors.New("nested"))
	c.leaveReportCallback(gid)
	if calls.Load() != 0 || c.DroppedErrorCount() != 1 {
		t.Fatalf("reentrant suppression calls=%d dropped=%d", calls.Load(), c.DroppedErrorCount())
	}
}

// 零值 BinaryRouter 并发 Use 安全初始化；nil handler 不初始化表。
func TestFixF3BinaryRouterZeroConcurrentUse(t *testing.T) {
	var r BinaryRouter
	var wg sync.WaitGroup
	for i := uint32(0); i < 32; i++ {
		wg.Add(1)
		go func(i uint32) {
			defer wg.Done()
			r.Use(i, func(*Client, *[]byte) error { return nil })
		}(i)
	}
	wg.Wait()
	if r.Len() != 32 {
		t.Fatalf("router Len = %d, want 32", r.Len())
	}
	zero := &BinaryRouter{}
	zero.Use(1, nil)
	if zero.Snapshot() != nil || zero.Len() != 0 {
		t.Fatalf("zero router Should stay uninitialized: snapshot=%v len=%d", zero.Snapshot(), zero.Len())
	}
}

// StartWrite 失败时跳过网络写并释放租约；panic 路径同样提交 WriteDone/Release。
func TestFixF3OwnedLeaseStartWriteFalseAndPanic(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	c := covNewClient(13004, cc, nil)
	var releases atomic.Int32
	lease := clientstate.NewPayloadLease(func() { releases.Add(1) })
	lease.Enqueue()
	lease.ForceAbort()
	if err := c.writeRawSyncOwned(cc, 2, []byte("skip"), lease); !errors.Is(err, errOwnedMessageWriteFailed) {
		t.Fatalf("writeRawSyncOwned aborted lease err = %v", err)
	}
	if releases.Load() != 1 {
		t.Fatalf("aborted lease release calls = %d, want 1", releases.Load())
	}

	var msgReleases atomic.Int32
	lease2 := clientstate.NewPayloadLease(func() { msgReleases.Add(1) })
	lease2.Enqueue()
	lease2.ForceAbort()
	if ok := c.writeMessageWithDeadline(outboundMessage{messageType: 2, data: []byte("skip"), lease: lease2}, time.Time{}); ok {
		t.Fatal("writeMessageWithDeadline aborted lease should skip write")
	}
	if msgReleases.Load() != 1 {
		t.Fatalf("aborted message lease release calls = %d, want 1", msgReleases.Load())
	}

	var panicReleases atomic.Int32
	lease3 := clientstate.NewPayloadLease(func() { panicReleases.Add(1) })
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected nil conn write panic")
			}
		}()
		_ = (&Client{}).writeRawSyncOwned(nil, 2, []byte("panic"), lease3)
	}()
	if panicReleases.Load() != 1 {
		t.Fatalf("panic lease release calls = %d, want 1", panicReleases.Load())
	}
	if st := lease3.State(); st != clientstate.LeaseReleased {
		t.Fatalf("panic lease state = %v, want released", st)
	}
}

// cbErr+panicErr 并存时 OnError 收到合并错误（保留 errors.Is 链）。
func TestFixF3FinalizeMergesCallbackAndPanicError(t *testing.T) {
	srv := covManualServer()
	srv.OnClosed = func(*Client) error { return nil }
	c := covNewClient(13005, nil, srv)
	cbErr := errors.New("cb-err")
	panicErr := errors.New("panic-err")
	var reported error
	done := make(chan struct{})
	c.OnError = func(_ EventError, err error) {
		reported = err
		close(done)
	}
	o := c.ensureCloseOutcome()
	c.finishCloseResource(o, nil)
	res := c.finalizeCloseOutcome(o, srv, cbErr, panicErr, false, nil)
	if !errors.Is(res, cbErr) || !errors.Is(res, panicErr) {
		t.Fatalf("finalize result = %v, want cb+panic", res)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("OnError not reported")
	}
	if !errors.Is(reported, cbErr) || !errors.Is(reported, panicErr) {
		t.Fatalf("reported err = %v, want merged cb+panic", reported)
	}
}
