package connect

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
)

func newNotifyTestClient(conf ReconnectConfig) *ReconnectClient {
	rc := &ReconnectClient{
		ctx:           context.Background(),
		conf:          conf,
		events:        make(map[string]ws.ClientEvent),
		closed:        make(chan struct{}),
		notifyWake:    make(chan struct{}, 1),
		notifyStop:    make(chan struct{}),
		notifyStarted: true,
	}
	return rc
}

func TestNotifyNormalRingFIFOEvictAndRateLimitedLog(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	rc := newNotifyTestClient(ReconnectConfig{Logger: logger})

	total := maxNotifyQueue + 101
	startAt := 101
	var got []int
	for i := 0; i < total; i++ {
		idx := i
		rc.enqueueNotify(func() { got = append(got, idx) }, true, false)
	}
	if rc.DroppedNotifyCount() != uint64(startAt) {
		t.Fatalf("DroppedNotifyCount = %d, want %d", rc.DroppedNotifyCount(), startAt)
	}
	// 首次与每 100 次丢弃各记录一次限频日志。
	if logs := strings.Count(buf.String(), "reconnect notify queue dropped callback"); logs != 2 {
		t.Fatalf("drop log count = %d, want 2, logs=%s", logs, buf.String())
	}
	rc.drainNotify()
	if len(got) != maxNotifyQueue {
		t.Fatalf("drained %d, want %d", len(got), maxNotifyQueue)
	}
	for i, v := range got {
		if v != startAt+i {
			t.Fatalf("fifo[%d] = %d, want %d", i, v, startAt+i)
		}
	}
	rc.stopNotifier()
}

func TestNotifyQueueMixedFIFOAndIndependentTerminal(t *testing.T) {
	rc := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 4})
	var order []string
	push := func(terminal bool, label string) {
		rc.mu.Lock()
		defer rc.mu.Unlock()
		rc.notifyMu.Lock()
		item := notifyItem{fn: func() { order = append(order, label) }}
		if terminal {
			if ok, _ := rc.tryAcquireTerminalSlotLocked(); !ok {
				rc.notifyMu.Unlock()
				t.Fatal("acquire terminal slot failed")
			}
			rc.pushTerminalLocked(item)
		} else {
			rc.pushNormalLocked(item)
		}
		rc.notifyMu.Unlock()
	}
	push(false, "n1")
	push(true, "t1")
	push(false, "n2")
	push(true, "t2")
	rc.drainNotify()
	if strings.Join(order, ",") != "n1,t1,n2,t2" {
		t.Fatalf("mixed order = %v", order)
	}
	// 仅普通、仅终态与空队列分支。
	rc.drainNotify()
	var only string
	rc.mu.Lock()
	rc.notifyMu.Lock()
	rc.pushNormalLocked(notifyItem{fn: func() { only = "normal" }})
	rc.notifyMu.Unlock()
	rc.mu.Unlock()
	rc.drainNotify()
	if only != "normal" {
		t.Fatalf("only normal = %q", only)
	}
	rc.mu.Lock()
	rc.notifyMu.Lock()
	if ok, _ := rc.tryAcquireTerminalSlotLocked(); !ok {
		rc.notifyMu.Unlock()
		rc.mu.Unlock()
		t.Fatal("acquire terminal slot failed")
	}
	rc.pushTerminalLocked(notifyItem{fn: func() { only = "terminal" }})
	rc.notifyMu.Unlock()
	rc.mu.Unlock()
	rc.drainNotify()
	if only != "terminal" {
		t.Fatalf("only terminal = %q", only)
	}
	rc.stopNotifier()
}

func TestNotifyTerminalQueueConfigAndBackpressure(t *testing.T) {
	for _, size := range []int{-1, maxTerminalNotifyQueueSize + 1} {
		_, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:                  ClientConfig{ConnectUrl: "ws://example.invalid"},
			TerminalNotifyQueueSize: size,
		})
		if !errors.Is(err, ws.ErrConfigInvalid) {
			t.Fatalf("size=%d err=%v, want config invalid", size, err)
		}
	}
	rcDefault, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{ConnectUrl: "ws://example.invalid"},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if rcDefault.conf.TerminalNotifyQueueSize != defaultTerminalNotifyQueueSize {
		t.Fatalf("default terminal notify size = %d", rcDefault.conf.TerminalNotifyQueueSize)
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	rc := newNotifyTestClient(ReconnectConfig{Logger: logger, TerminalNotifyQueueSize: 2})
	var called atomic.Int32
	for i := 0; i < 2; i++ {
		rc.mu.Lock()
		_, err := rc.enqueueNotifyLocked(func() { called.Add(1) }, true, true)
		rc.mu.Unlock()
		if err != nil {
			t.Fatalf("terminal enqueue %d err=%v", i, err)
		}
	}
	for i := 0; i < 100; i++ {
		rc.mu.Lock()
		logEv, err := rc.enqueueNotifyLocked(func() {}, true, true)
		rc.mu.Unlock()
		logEv.emit(rc.logger())
		if !errors.Is(err, ErrReconnectNotifyFull) {
			t.Fatalf("full enqueue %d err=%v, want ErrReconnectNotifyFull", i, err)
		}
	}
	if got := rc.TerminalNotifyBackpressureCount(); got != 100 {
		t.Fatalf("backpressure = %d, want 100", got)
	}
	if logs := strings.Count(buf.String(), "terminal notify backpressure"); logs != 2 {
		t.Fatalf("terminal backpressure log count = %d, want 2", logs)
	}
	rc.notifyMu.Lock()
	terminalLen := rc.notifyTerminalCount
	inflight := rc.notifyTerminalInflight
	rc.notifyMu.Unlock()
	if terminalLen != 2 || inflight != 2 {
		t.Fatalf("terminal len=%d inflight=%d, want 2/2", terminalLen, inflight)
	}
	rc.drainNotify()
	if called.Load() != 2 {
		t.Fatalf("terminal callbacks = %d, want 2", called.Load())
	}
	rc.notifyMu.Lock()
	inflight = rc.notifyTerminalInflight
	rc.notifyMu.Unlock()
	if inflight != 0 {
		t.Fatalf("inflight after drain = %d, want 0", inflight)
	}
	rc.stopNotifier()
}

func TestNotifySessionReservationExactlyOncePerSession(t *testing.T) {
	ts := newTestWSServer(t, nil)
	closedIDs := make(chan int64, 4)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ID:            7,
			Name:          "session",
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
		},
		TerminalNotifyQueueSize: 2,
		MinBackoff:              time.Millisecond,
		MaxBackoff:              time.Millisecond,
		Jitter:                  -1,
		StableDuration:          time.Hour,
		Logger:                  newBenchLogging(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.SetOnClose(func(id int64, name string) error {
		closedIDs <- id
		return nil
	})
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	conn1 := <-ts.newConn
	_ = conn1.Close()
	select {
	case <-closedIDs:
	case <-time.After(2 * time.Second):
		t.Fatal("first session OnClose not delivered")
	}
	var conn2 interface{ Close() error }
	select {
	case c2 := <-ts.newConn:
		conn2 = c2
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect did not establish second session")
	}
	_ = conn2.Close()
	select {
	case <-closedIDs:
	case <-time.After(2 * time.Second):
		t.Fatal("second session OnClose not delivered")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-closedIDs:
		t.Fatal("unexpected extra OnClose")
	case <-time.After(20 * time.Millisecond):
	}
	rc.notifyMu.Lock()
	inflight := rc.notifyTerminalInflight
	reserved := len(rc.notifySessionReserved)
	rc.notifyMu.Unlock()
	if inflight != 0 || reserved != 0 {
		t.Fatalf("terminal inflight=%d reserved=%d after close", inflight, reserved)
	}
}

func TestNotifyStartReturnsExplicitErrorWhenTerminalFull(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:                  ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, Logger: newBenchLogging()},
		TerminalNotifyQueueSize: 1,
		Logger:                  newBenchLogging(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	rc.enqueueCallback(func() {
		close(entered)
		<-release
	})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("notifier did not block")
	}
	rc.mu.Lock()
	if _, err := rc.enqueueNotifyLocked(func() {}, true, true); err != nil {
		rc.mu.Unlock()
		t.Fatalf("prefill terminal err=%v", err)
	}
	rc.mu.Unlock()
	if err := rc.Start(); !errors.Is(err, ErrReconnectNotifyFull) {
		close(release)
		_ = rc.Close()
		t.Fatalf("Start err=%v, want ErrReconnectNotifyFull", err)
	}
	select {
	case <-ts.newConn:
		close(release)
		_ = rc.Close()
		t.Fatal("Start must not create session while terminal slots full")
	default:
	}
	if rc.TerminalNotifyBackpressureCount() == 0 {
		close(release)
		_ = rc.Close()
		t.Fatal("backpressure count not incremented")
	}
	close(release)
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNotifyStopTerminalFullReportsErrorWithoutBlocking(t *testing.T) {
	var called atomic.Int32
	rc := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1})
	rc.onClose = func(int64, string) error {
		called.Add(1)
		return nil
	}
	rc.current = &ClientConnect{id: 1, name: "n"}
	rc.mu.Lock()
	if _, err := rc.enqueueNotifyLocked(func() {}, true, true); err != nil {
		rc.mu.Unlock()
		t.Fatalf("prefill terminal err=%v", err)
	}
	rc.mu.Unlock()
	err := rc.Close()
	if !errors.Is(err, ErrReconnectNotifyFull) {
		t.Fatalf("Close err=%v, want ErrReconnectNotifyFull", err)
	}
	if called.Load() != 0 {
		t.Fatalf("OnClose called %d times while terminal full", called.Load())
	}
	if got := rc.TerminalNotifyBackpressureCount(); got != 1 {
		t.Fatalf("backpressure = %d, want 1", got)
	}
	select {
	case <-rc.Done():
	default:
		t.Fatal("Done should be closed after stop")
	}
}

func TestNotifyFailReconnectBackpressureWaitsOutsideLock(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	failed := make(chan error, 1)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:                  ClientConfig{ConnectUrl: "ws://example.invalid", Logger: newBenchLogging()},
		TerminalNotifyQueueSize: 1,
		CloseTimeout:            time.Second,
		Logger:                  newBenchLogging(),
		OnReconnectFailed: func(_ int, err error) {
			failed <- err
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.enqueueCallback(func() {
		close(entered)
		<-release
	})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("notifier did not block")
	}
	rc.mu.Lock()
	if _, err := rc.enqueueNotifyLocked(func() {}, true, true); err != nil {
		rc.mu.Unlock()
		t.Fatalf("prefill terminal err=%v", err)
	}
	rc.mu.Unlock()
	go rc.failReconnect(1, errors.New("exhausted"))
	reconnectWait(t, 2*time.Second, func() bool {
		return rc.TerminalNotifyBackpressureCount() > 0
	}, "failReconnect did not hit terminal backpressure")
	select {
	case <-rc.Done():
		close(release)
		t.Fatal("failReconnect must wait outside lock instead of dropping terminal")
	default:
	}
	close(release)
	select {
	case got := <-failed:
		if got == nil || !strings.Contains(got.Error(), "exhausted") {
			t.Fatalf("OnReconnectFailed err=%v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnReconnectFailed not delivered after slot released")
	}
	reconnectWaitDone(t, rc.Done(), "Done not closed after failReconnect")
}

func TestNotifyFailReconnectBackpressureAbortsOnCancel(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	rc, err := NewReconnectClient(parent, ReconnectConfig{
		Client:                  ClientConfig{ConnectUrl: "ws://example.invalid", Logger: newBenchLogging()},
		TerminalNotifyQueueSize: 1,
		CloseTimeout:            50 * time.Millisecond,
		Logger:                  newBenchLogging(),
		OnReconnectFailed: func(int, error) {
			calls.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.enqueueCallback(func() {
		close(entered)
		<-release
	})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("notifier did not block")
	}
	rc.mu.Lock()
	if _, err := rc.enqueueNotifyLocked(func() {}, true, true); err != nil {
		rc.mu.Unlock()
		t.Fatalf("prefill terminal err=%v", err)
	}
	rc.mu.Unlock()
	go rc.failReconnect(1, errors.New("exhausted"))
	reconnectWait(t, 2*time.Second, func() bool {
		return rc.TerminalNotifyBackpressureCount() > 0
	}, "failReconnect did not hit terminal backpressure")
	cancel()
	reconnectWaitDone(t, rc.Done(), "Done not closed after cancel in backpressure")
	close(release)
	_ = rc.Close()
	if calls.Load() != 0 {
		t.Fatalf("OnReconnectFailed calls = %d, want 0 after cancellation", calls.Load())
	}
}

func TestReconnectLoopNotifyFullBackpressureRecovers(t *testing.T) {
	ts := newTestWSServer(t, nil)
	reconnected := make(chan int, 4)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client:                  ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, Logger: newBenchLogging()},
		TerminalNotifyQueueSize: 1,
		MinBackoff:              time.Millisecond,
		MaxBackoff:              time.Millisecond,
		Jitter:                  -1,
		MaxRetries:              5,
		StableDuration:          time.Hour,
		Logger:                  newBenchLogging(),
		OnReconnect: func(attempt int) {
			reconnected <- attempt
		},
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.SetOnClose(func(int64, string) error { return nil })
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	conn := <-ts.newConn
	entered := make(chan struct{})
	release := make(chan struct{})
	rc.enqueueCallback(func() {
		close(entered)
		<-release
	})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("notifier did not block")
	}
	_ = conn.Close()
	reconnectWait(t, 2*time.Second, func() bool {
		return rc.Current() == nil && rc.TerminalNotifyBackpressureCount() > 0
	}, "reconnect loop did not backpressure on terminal slots")
	close(release)
	select {
	case attempt := <-reconnected:
		if attempt != 1 {
			t.Fatalf("reconnect attempt = %d, want 1 (backpressure must not consume retry budget)", attempt)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect did not recover after slot release")
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReconnectLoopNotifyFullBackpressureAbortsOnCancel(t *testing.T) {
	ts := newTestWSServer(t, nil)
	parent, cancel := context.WithCancel(context.Background())
	rc, err := NewReconnectClient(parent, ReconnectConfig{
		Client:                  ClientConfig{ConnectUrl: ts.wsURL, HeartbeatTime: time.Hour, Logger: newBenchLogging()},
		TerminalNotifyQueueSize: 1,
		MinBackoff:              time.Millisecond,
		MaxBackoff:              time.Millisecond,
		Jitter:                  -1,
		MaxRetries:              5,
		StableDuration:          time.Hour,
		Logger:                  newBenchLogging(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	rc.SetOnClose(func(int64, string) error { return nil })
	if err := rc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	conn := <-ts.newConn
	entered := make(chan struct{})
	release := make(chan struct{})
	rc.enqueueCallback(func() {
		close(entered)
		<-release
	})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("notifier did not block")
	}
	_ = conn.Close()
	reconnectWait(t, 2*time.Second, func() bool {
		return rc.TerminalNotifyBackpressureCount() > 0
	}, "reconnect loop did not backpressure on terminal slots")
	cancel()
	reconnectWaitDone(t, rc.Done(), "Done not closed after cancel during backpressure")
	close(release)
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNotifyFailReconnectStopsAfterConcurrentCtxDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	var cancelOnce sync.Once
	logger := slog.New(notifyFuncHandler{fn: func() { cancelOnce.Do(cancel) }})
	rc := &ReconnectClient{
		ctx: ctx,
		conf: ReconnectConfig{
			Client:                  ClientConfig{ConnectUrl: "ws://example.invalid", Logger: logger},
			Logger:                  logger,
			TerminalNotifyQueueSize: 1,
			OnReconnectFailed:       func(int, error) { calls.Add(1) },
		},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	rc.failReconnect(1, errors.New("exhausted"))
	if calls.Load() != 0 {
		t.Fatalf("OnReconnectFailed calls = %d, want 0", calls.Load())
	}
	select {
	case <-rc.Done():
	default:
		t.Fatal("Done should be closed after ctx cancel in failReconnect")
	}
}

type notifyFuncHandler struct {
	fn func()
}

func (h notifyFuncHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h notifyFuncHandler) Handle(context.Context, slog.Record) error {
	if h.fn != nil {
		h.fn()
	}
	return nil
}
func (h notifyFuncHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h notifyFuncHandler) WithGroup(string) slog.Handler      { return h }

func TestNotifyWaitForTerminalSlotBranches(t *testing.T) {
	var nilRC *ReconnectClient
	if nilRC.waitForTerminalSlot() {
		t.Fatal("nil client should not wait successfully")
	}
	if !(&ReconnectClient{}).waitForTerminalSlot() {
		t.Fatal("zero client with free slots should proceed")
	}
	stopped := &ReconnectClient{}
	stopped.mu.Lock()
	stopped.stopped = true
	stopped.mu.Unlock()
	if stopped.waitForTerminalSlot() {
		t.Fatal("stopped client should abort wait")
	}
	closedRC := &ReconnectClient{}
	closedRC.stopNotifier()
	if closedRC.waitForTerminalSlot() {
		t.Fatal("notifyClosed client should abort wait")
	}
	rc := &ReconnectClient{conf: ReconnectConfig{TerminalNotifyQueueSize: 1, Logger: newBenchLogging()}}
	rc.notifyMu.Lock()
	if ok, _ := rc.tryAcquireTerminalSlotLocked(); !ok {
		rc.notifyMu.Unlock()
		t.Fatal("acquire failed")
	}
	rc.notifyMu.Unlock()
	result := make(chan bool, 1)
	go func() { result <- rc.waitForTerminalSlot() }()
	reconnectWait(t, time.Second, func() bool {
		rc.notifyMu.Lock()
		defer rc.notifyMu.Unlock()
		return rc.notifySlotWait != nil
	}, "waiter did not register slot wait channel")
	rc.notifyMu.Lock()
	rc.releaseTerminalSlotLocked()
	rc.notifyMu.Unlock()
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("wait should succeed after slot release")
		}
	case <-time.After(time.Second):
		t.Fatal("wait did not wake after slot release")
	}
	// stopNotifier 唤醒等待中的背压。
	rc.notifyMu.Lock()
	if ok, _ := rc.tryAcquireTerminalSlotLocked(); !ok {
		rc.notifyMu.Unlock()
		t.Fatal("acquire failed")
	}
	rc.notifyMu.Unlock()
	go func() { result <- rc.waitForTerminalSlot() }()
	reconnectWait(t, time.Second, func() bool {
		rc.notifyMu.Lock()
		defer rc.notifyMu.Unlock()
		return rc.notifySlotWait != nil
	}, "waiter did not register slot wait channel before stop")
	rc.stopNotifier()
	select {
	case ok := <-result:
		if ok {
			t.Fatal("wait should abort on notifyClosed")
		}
	case <-time.After(time.Second):
		t.Fatal("wait did not wake on stopNotifier")
	}
}

func TestNotifyNoLostWakeupDrainAndDoneOnce(t *testing.T) {
	rc := &ReconnectClient{
		ctx:    context.Background(),
		conf:   ReconnectConfig{Logger: newBenchLogging(), CloseTimeout: time.Second},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	var count atomic.Int32
	const total = maxNotifyQueue
	for i := 0; i < total; i++ {
		rc.enqueueCallback(func() { count.Add(1) })
	}
	rc.stop()
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if count.Load() != total {
		t.Fatalf("drained callbacks = %d, want %d", count.Load(), total)
	}
	select {
	case <-rc.notifierDone():
	default:
		t.Fatal("notifierDone not closed")
	}
	// finishNotifyLoop 幂等，不会重复关闭 notifyDone。
	rc.finishNotifyLoop()
	rc2 := &ReconnectClient{}
	rc2.finishNotifyLoop()
}

func TestNotifyCallbackPanicIsolationAndTerminalSlotRelease(t *testing.T) {
	rc := &ReconnectClient{
		ctx:    context.Background(),
		conf:   ReconnectConfig{Logger: newBenchLogging(), CloseTimeout: time.Second},
		events: make(map[string]ws.ClientEvent),
		closed: make(chan struct{}),
	}
	panicCh := make(chan ws.EventError, 2)
	rc.SetOnError(func(et ws.EventError, _ error) {
		panicCh <- et
	})
	rc.enqueueNotify(func() { panic("normal panic") }, true, false)
	rc.mu.Lock()
	_, err := rc.enqueueNotifyLocked(func() { panic("terminal panic") }, true, true)
	rc.mu.Unlock()
	if err != nil {
		t.Fatalf("terminal enqueue err=%v", err)
	}
	for i := 0; i < 2; i++ {
		select {
		case et := <-panicCh:
			if et != ws.RECOVER_ERROR {
				t.Fatalf("panic event = %v, want RECOVER_ERROR", et)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("panic not isolated/reported")
		}
	}
	reconnectWait(t, time.Second, func() bool {
		rc.notifyMu.Lock()
		defer rc.notifyMu.Unlock()
		return rc.notifyTerminalInflight == 0 && rc.notifyTerminalCount == 0
	}, "terminal slot not released after panic")
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNotifyConcurrentEnqueueStopClose(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
			Client:                  ClientConfig{ConnectUrl: "ws://example.invalid", Logger: newBenchLogging()},
			TerminalNotifyQueueSize: 4,
			CloseTimeout:            time.Second,
			Logger:                  newBenchLogging(),
		})
		if err != nil {
			t.Fatalf("NewReconnectClient: %v", err)
		}
		var executed atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					rc.enqueueCallback(func() { executed.Add(1) })
					rc.mu.Lock()
					_, _ = rc.enqueueNotifyLocked(func() { executed.Add(1) }, true, true)
					rc.mu.Unlock()
				}
			}()
		}
		closeDone := make(chan error, 1)
		go func() { closeDone <- rc.Close() }()
		workersDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(workersDone)
		}()
		select {
		case <-workersDone:
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent enqueue deadlocked")
		}
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close err=%v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close deadlocked")
		}
		select {
		case <-rc.Done():
		default:
			t.Fatal("Done not closed")
		}
	}
}

func TestNotifyHelperBranches(t *testing.T) {
	var nilRC *ReconnectClient
	if nilRC.TerminalNotifyBackpressureCount() != 0 {
		t.Fatal("nil backpressure count should be 0")
	}
	if !errors.Is(nilRC.reserveSessionTerminalSlot(), ErrReconnectClientClosed) {
		t.Fatal("nil reserve should fail closed")
	}
	if _, err := nilRC.enqueueNotifyLocked(func() {}, false, false); err != nil {
		t.Fatal(err)
	}
	nilRC.enqueueNotify(func() {}, true, false)
	nilRC.enqueueNotify(nil, true, false)
	nilRC.releaseUnboundTerminalSlot()
	nilRC.bindSessionTerminalSlot(nil)
	nilRC.releaseSessionTerminalSlot(nil)

	stopped := &ReconnectClient{}
	stopped.mu.Lock()
	stopped.stopped = true
	stopped.mu.Unlock()
	if !errors.Is(stopped.reserveSessionTerminalSlot(), ErrReconnectClientClosed) {
		t.Fatal("stopped reserve should fail closed")
	}

	closedRC := &ReconnectClient{}
	closedRC.stopNotifier()
	if !errors.Is(closedRC.reserveSessionTerminalSlot(), ErrReconnectClientClosed) {
		t.Fatal("notifyClosed reserve should fail closed")
	}

	fullRC := &ReconnectClient{conf: ReconnectConfig{TerminalNotifyQueueSize: 1, Logger: newBenchLogging()}}
	fullRC.notifyMu.Lock()
	_, _ = fullRC.tryAcquireTerminalSlotLocked()
	fullRC.notifyMu.Unlock()
	if !errors.Is(fullRC.reserveSessionTerminalSlot(), ErrReconnectNotifyFull) {
		t.Fatal("full reserve should return ErrReconnectNotifyFull")
	}

	rc := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1})
	rc.mu.Lock()
	if _, err := rc.enqueueNotifyLocked(nil, false, false); err != nil {
		rc.mu.Unlock()
		t.Fatal(err)
	}
	rc.stopped = true
	if _, err := rc.enqueueNotifyLocked(func() {}, false, false); err != nil {
		rc.mu.Unlock()
		t.Fatal(err)
	}
	rc.mu.Unlock()

	rc2 := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1})
	rc2.notifyMu.Lock()
	rc2.notifyClosed = true
	rc2.notifyMu.Unlock()
	rc2.mu.Lock()
	if _, err := rc2.enqueueNotifyLocked(func() {}, false, false); err != nil {
		rc2.mu.Unlock()
		t.Fatal(err)
	}
	if _, err := rc2.enqueueNotifyLocked(func() {}, false, true); err != nil {
		rc2.mu.Unlock()
		t.Fatal(err)
	}
	rc2.mu.Unlock()

	// enqueueTerminalForSessionLocked: nil、notifyClosed（有/无预留）、无预留满。
	var nilClient *ClientConnect
	nilRC.enqueueTerminalForSessionLocked(nilClient, nil)
	rc3 := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1})
	client := &ClientConnect{id: 9}
	rc3.notifyMu.Lock()
	rc3.notifyClosed = true
	rc3.notifyMu.Unlock()
	if _, err := rc3.enqueueTerminalForSessionLocked(client, func() {}); err != nil {
		t.Fatal(err)
	}
	rc4 := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1})
	rc4.notifyMu.Lock()
	rc4.notifyClosed = true
	rc4.notifySessionReserved = map[*ClientConnect]struct{}{client: {}}
	rc4.notifyTerminalInflight = 1
	rc4.notifyMu.Unlock()
	if _, err := rc4.enqueueTerminalForSessionLocked(client, func() {}); err != nil {
		t.Fatal(err)
	}
	rc4.notifyMu.Lock()
	inflight := rc4.notifyTerminalInflight
	rc4.notifyMu.Unlock()
	if inflight != 0 {
		t.Fatalf("reserved slot should be released when notifyClosed, inflight=%d", inflight)
	}
	rc5 := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging(), TerminalNotifyQueueSize: 1})
	rc5.mu.Lock()
	if _, err := rc5.enqueueNotifyLocked(func() {}, true, true); err != nil {
		rc5.mu.Unlock()
		t.Fatal(err)
	}
	rc5.mu.Unlock()
	rc5.mu.Lock()
	_, err := rc5.enqueueTerminalForSessionLocked(client, func() {})
	rc5.mu.Unlock()
	if !errors.Is(err, ErrReconnectNotifyFull) {
		t.Fatalf("unreserved session terminal err=%v, want ErrReconnectNotifyFull", err)
	}

	// 预留绑定/释放幂等与缺失分支。
	rc5.bindSessionTerminalSlot(client)
	rc5.mu.Lock()
	rc5.releaseSessionTerminalSlot(client)
	rc5.releaseSessionTerminalSlot(client)
	rc5.releaseSessionTerminalSlot(&ClientConnect{id: 10})
	rc5.mu.Unlock()
	// setCurrent 替换已有会话时释放旧会话预留槽位。
	rcReplace := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging()})
	oldClient := &ClientConnect{id: 1}
	newClient := &ClientConnect{id: 2}
	rcReplace.notifyMu.Lock()
	if ok, _ := rcReplace.tryAcquireTerminalSlotLocked(); !ok {
		rcReplace.notifyMu.Unlock()
		t.Fatal("acquire old session slot failed")
	}
	rcReplace.notifyMu.Unlock()
	rcReplace.bindSessionTerminalSlot(oldClient)
	if !rcReplace.setCurrent(oldClient) {
		t.Fatal("setCurrent old failed")
	}
	if !rcReplace.setCurrent(newClient) {
		t.Fatal("setCurrent new failed")
	}
	rcReplace.notifyMu.Lock()
	_, oldReserved := rcReplace.notifySessionReserved[oldClient]
	inflightAfterReplace := rcReplace.notifyTerminalInflight
	rcReplace.notifyMu.Unlock()
	if oldReserved || inflightAfterReplace != 0 {
		t.Fatalf("old reservation not released: reserved=%v inflight=%d", oldReserved, inflightAfterReplace)
	}

	// 环形队列空 pop 分支、ensure 复用分支。
	rc6 := newNotifyTestClient(ReconnectConfig{Logger: newBenchLogging()})
	rc6.notifyMu.Lock()
	if _, ok := rc6.popNormalLocked(); ok {
		rc6.notifyMu.Unlock()
		t.Fatal("empty normal pop should fail")
	}
	if _, ok := rc6.popTerminalLocked(); ok {
		rc6.notifyMu.Unlock()
		t.Fatal("empty terminal pop should fail")
	}
	rc6.pushNormalLocked(notifyItem{fn: func() {}})
	rc6.pushNormalLocked(notifyItem{fn: func() {}})
	rc6.notifyMu.Unlock()
	rc6.drainNotify()
	rc6.stopNotifier()
}

type notifyOnceHandler struct {
	once sync.Once
	fn   func()
}

func (h *notifyOnceHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *notifyOnceHandler) Handle(context.Context, slog.Record) error {
	h.once.Do(h.fn)
	return nil
}
func (h *notifyOnceHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *notifyOnceHandler) WithGroup(string) slog.Handler      { return h }

func TestNotifyLoggerReentryNoDeadlock(t *testing.T) {
	t.Run("drop logger stats and close", func(t *testing.T) {
		triggered := make(chan struct{})
		var rc *ReconnectClient
		handler := &notifyOnceHandler{}
		handler.fn = func() {
			close(triggered)
			_ = rc.DroppedNotifyCount()
			_ = rc.TerminalNotifyBackpressureCount()
			_ = rc.Close()
		}
		rc = newNotifyTestClient(ReconnectConfig{Logger: slog.New(handler), CloseTimeout: time.Second})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i <= maxNotifyQueue; i++ {
				rc.enqueueCallback(func() {})
			}
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("logger reentry deadlocked on dropped notify log")
		}
		select {
		case <-triggered:
		default:
			t.Fatal("drop notify log not emitted")
		}
		if got := rc.DroppedNotifyCount(); got != 1 {
			t.Fatalf("dropped = %d, want 1", got)
		}
	})

	t.Run("backpressure logger stats and close", func(t *testing.T) {
		triggered := make(chan struct{})
		var rc *ReconnectClient
		handler := &notifyOnceHandler{}
		handler.fn = func() {
			close(triggered)
			_ = rc.TerminalNotifyBackpressureCount()
			_ = rc.DroppedNotifyCount()
			_ = rc.Close()
		}
		rc = newNotifyTestClient(ReconnectConfig{
			Logger:                  slog.New(handler),
			TerminalNotifyQueueSize: 1,
			CloseTimeout:            time.Second,
		})
		rc.enqueueNotify(func() {}, true, true)
		result := make(chan error, 1)
		go func() { result <- rc.reserveSessionTerminalSlot() }()
		select {
		case err := <-result:
			if !errors.Is(err, ErrReconnectNotifyFull) {
				t.Fatalf("reserve err=%v, want ErrReconnectNotifyFull", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("logger reentry deadlocked on terminal backpressure log")
		}
		select {
		case <-triggered:
		default:
			t.Fatal("terminal backpressure log not emitted")
		}
		if got := rc.TerminalNotifyBackpressureCount(); got != 1 {
			t.Fatalf("backpressure = %d, want 1", got)
		}
	})

	t.Run("fail reconnect logger stats and close", func(t *testing.T) {
		triggered := make(chan struct{})
		var rc *ReconnectClient
		handler := &notifyOnceHandler{}
		handler.fn = func() {
			close(triggered)
			_ = rc.TerminalNotifyBackpressureCount()
			_ = rc.DroppedNotifyCount()
			_ = rc.Close()
		}
		rc = newNotifyTestClient(ReconnectConfig{Logger: slog.New(handler), CloseTimeout: time.Second})
		done := make(chan struct{})
		go func() {
			defer close(done)
			rc.failReconnect(1, errors.New("exhausted"))
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("logger reentry deadlocked on reconnect failed log")
		}
		select {
		case <-triggered:
		default:
			t.Fatal("reconnect failed log not emitted")
		}
	})

	t.Run("stop backpressure logger stats and close", func(t *testing.T) {
		triggered := make(chan struct{})
		var rc *ReconnectClient
		handler := &notifyOnceHandler{}
		handler.fn = func() {
			close(triggered)
			_ = rc.TerminalNotifyBackpressureCount()
			_ = rc.DroppedNotifyCount()
			_ = rc.Close()
		}
		rc = newNotifyTestClient(ReconnectConfig{
			Logger:                  slog.New(handler),
			TerminalNotifyQueueSize: 1,
			CloseTimeout:            time.Second,
		})
		rc.onClose = func(int64, string) error { return nil }
		rc.current = &ClientConnect{id: 1, name: "n"}
		rc.mu.Lock()
		_, err := rc.enqueueNotifyLocked(func() {}, true, true)
		rc.mu.Unlock()
		if err != nil {
			t.Fatalf("prefill terminal err=%v", err)
		}
		result := make(chan error, 1)
		go func() { result <- rc.Close() }()
		select {
		case err := <-result:
			if !errors.Is(err, ErrReconnectNotifyFull) {
				t.Fatalf("Close err=%v, want ErrReconnectNotifyFull", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("logger reentry deadlocked on stop backpressure log")
		}
		select {
		case <-triggered:
		default:
			t.Fatal("stop backpressure log not emitted")
		}
	})
}

func TestReconnectAdoptCanceledSessionKeepsReservedSlotForOnClose(t *testing.T) {
	ts := newTestWSServer(t, nil)
	rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
		Client: ClientConfig{
			ID:            7,
			Name:          "session",
			ConnectUrl:    ts.wsURL,
			HeartbeatTime: time.Hour,
			Logger:        newBenchLogging(),
		},
		TerminalNotifyQueueSize: 1,
		CloseTimeout:            time.Second,
		Logger:                  newBenchLogging(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	closedIDs := make(chan int64, 2)
	rc.SetOnClose(func(id int64, name string) error {
		closedIDs <- id
		return nil
	})
	client, _, err := rc.connectSession()
	if err != nil {
		t.Fatalf("connectSession: %v", err)
	}
	var present atomic.Int32
	var missing atomic.Int32
	origOnClose := client.OnClose
	client.OnClose = func(id int64, name string) error {
		rc.notifyMu.Lock()
		_, reserved := rc.notifySessionReserved[client]
		rc.notifyMu.Unlock()
		if reserved {
			present.Add(1)
		} else {
			missing.Add(1)
		}
		return origOnClose(id, name)
	}
	rc.notifyMu.Lock()
	inflightBefore := rc.notifyTerminalInflight
	capacity := rc.terminalNotifyCapacityLocked()
	rc.notifyMu.Unlock()
	if inflightBefore != capacity {
		t.Fatalf("session reservation inflight=%d capacity=%d, want full", inflightBefore, capacity)
	}
	rc.cancel()
	if rc.adoptSession(client) {
		t.Fatal("adoptSession should fail when context is canceled")
	}
	select {
	case id := <-closedIDs:
		if id != 7 {
			t.Fatalf("OnClose id=%d, want 7", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnClose not delivered after adopt failure")
	}
	if present.Load() != 1 || missing.Load() != 0 {
		t.Fatalf("reserved at OnClose present=%d missing=%d, want 1/0", present.Load(), missing.Load())
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case id := <-closedIDs:
		t.Fatalf("duplicate OnClose id=%d", id)
	default:
	}
	rc.notifyMu.Lock()
	inflight := rc.notifyTerminalInflight
	reserved := len(rc.notifySessionReserved)
	rc.notifyMu.Unlock()
	if inflight != 0 || reserved != 0 {
		t.Fatalf("terminal inflight=%d reserved=%d after close", inflight, reserved)
	}

	stoppedRC := &ReconnectClient{events: make(map[string]ws.ClientEvent), closed: make(chan struct{})}
	stoppedRC.stopped = true
	if stoppedRC.adoptSession(&ClientConnect{}) {
		t.Fatal("adoptSession on stopped client should fail")
	}
}

func TestReconnectTerminalFullStopCloseContextRace(t *testing.T) {
	t.Run("connected session concurrent stop and remote close", func(t *testing.T) {
		for iter := 0; iter < 5; iter++ {
			ts := newTestWSServer(t, nil)
			var calls atomic.Int32
			closedIDs := make(chan int64, 4)
			rc, err := NewReconnectClient(context.Background(), ReconnectConfig{
				Client: ClientConfig{
					ID:            11,
					ConnectUrl:    ts.wsURL,
					HeartbeatTime: time.Hour,
					Logger:        newBenchLogging(),
				},
				TerminalNotifyQueueSize: 1,
				MinBackoff:              time.Millisecond,
				MaxBackoff:              time.Millisecond,
				Jitter:                  -1,
				StableDuration:          time.Hour,
				CloseTimeout:            time.Second,
				Logger:                  newBenchLogging(),
			})
			if err != nil {
				t.Fatalf("NewReconnectClient: %v", err)
			}
			rc.SetOnClose(func(id int64, name string) error {
				calls.Add(1)
				closedIDs <- id
				return nil
			})
			if err := rc.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			var serverConn interface{ Close() error }
			select {
			case serverConn = <-ts.newConn:
			case <-time.After(2 * time.Second):
				t.Fatal("session did not connect")
			}
			start := make(chan struct{})
			closeRes := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				closeRes <- rc.CloseContext(context.Background())
			}()
			close(start)
			// 等待显式关闭请求生效后再触发远端关闭，确保两者竞争同一会话的关闭路径，
			// 而不是在关闭请求尚未开始时允许重连建立第二个会话。
			reconnectWait(t, time.Second, func() bool {
				return rc.userClosed.Load()
			}, "CloseContext did not mark close requested")
			var serverWg sync.WaitGroup
			serverWg.Add(1)
			go func() {
				defer serverWg.Done()
				_ = serverConn.Close()
			}()
			serverWg.Wait()
			wg.Wait()
			select {
			case err := <-closeRes:
				if err != nil {
					t.Fatalf("CloseContext err=%v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("CloseContext did not finish")
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("OnClose calls=%d, want 1", got)
			}
			select {
			case <-closedIDs:
			default:
				t.Fatal("OnClose callback not observed")
			}
			rc.notifyMu.Lock()
			inflight := rc.notifyTerminalInflight
			reserved := len(rc.notifySessionReserved)
			rc.notifyMu.Unlock()
			if inflight != 0 || reserved != 0 {
				t.Fatalf("terminal inflight=%d reserved=%d after close", inflight, reserved)
			}
			if got := rc.TerminalNotifyBackpressureCount(); got != 0 {
				t.Fatalf("backpressure=%d, want 0", got)
			}
		}
	})

	t.Run("start stop closecontext race with full terminal slot", func(t *testing.T) {
		for iter := 0; iter < 5; iter++ {
			ts := newTestWSServer(t, nil)
			parent, cancel := context.WithCancel(context.Background())
			var calls atomic.Int32
			closedIDs := make(chan int64, 4)
			entered := make(chan struct{})
			release := make(chan struct{})
			var enteredOnce sync.Once
			rc, err := NewReconnectClient(parent, ReconnectConfig{
				Client: ClientConfig{
					ID:            13,
					ConnectUrl:    ts.wsURL,
					HeartbeatTime: time.Hour,
					Logger:        newBenchLogging(),
				},
				AuthData:                []byte("auth"),
				TerminalNotifyQueueSize: 1,
				MinBackoff:              time.Millisecond,
				MaxBackoff:              time.Millisecond,
				Jitter:                  -1,
				StableDuration:          time.Hour,
				CloseTimeout:            time.Second,
				Logger:                  newBenchLogging(),
			})
			if err != nil {
				cancel()
				t.Fatalf("NewReconnectClient: %v", err)
			}
			rc.SetOnClose(func(id int64, name string) error {
				calls.Add(1)
				closedIDs <- id
				return nil
			})
			rc.sendAuthData = func(client *ClientConnect, data *[]byte) error {
				enteredOnce.Do(func() { close(entered) })
				<-release
				return client.SendAuthData(data)
			}
			startRes := make(chan error, 1)
			go func() { startRes <- rc.Start() }()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				cancel()
				close(release)
				t.Fatal("auth send did not block")
			}
			start := make(chan struct{})
			closeRes := make(chan error, 1)
			go func() {
				<-start
				closeRes <- rc.CloseContext(context.Background())
			}()
			go func() {
				<-start
				cancel()
			}()
			close(start)
			close(release)
			var startErr error
			select {
			case startErr = <-startRes:
			case <-time.After(2 * time.Second):
				cancel()
				t.Fatal("Start did not finish")
			}
			if startErr != nil && !errors.Is(startErr, ErrReconnectClientClosed) && !errors.Is(startErr, context.Canceled) {
				t.Fatalf("Start err=%v", startErr)
			}
			select {
			case closeErr := <-closeRes:
				if closeErr != nil {
					t.Fatalf("CloseContext err=%v", closeErr)
				}
			case <-time.After(2 * time.Second):
				cancel()
				t.Fatal("CloseContext did not finish")
			}
			if got := calls.Load(); got > 1 {
				t.Fatalf("OnClose calls=%d, want <=1", got)
			}
			rc.notifyMu.Lock()
			inflight := rc.notifyTerminalInflight
			reserved := len(rc.notifySessionReserved)
			rc.notifyMu.Unlock()
			if inflight != 0 || reserved != 0 {
				t.Fatalf("terminal inflight=%d reserved=%d after close", inflight, reserved)
			}
			if got := rc.TerminalNotifyBackpressureCount(); got != 0 {
				t.Fatalf("backpressure=%d, want 0", got)
			}
			cancel()
		}
	})
}
