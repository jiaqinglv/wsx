package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func websocketConnZero() *websocket.Conn { return &websocket.Conn{} }

func newStopNotifyAsyncServer(t *testing.T, mutate func(*WSConfig)) *Server {
	t.Helper()
	srv := covManualServer()
	cfg := covValidConfig()
	cfg.StopNotifyMode = "async"
	if mutate != nil {
		mutate(cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("async test config invalid: %v", err)
	}
	srv.config = cfg
	srv.cfg = nil
	t.Cleanup(func() {
		// 测试可能只关闭客户端而未 Stop Server；显式排空 async notifier worker，避免跨用例泄漏。
		srv.shutdownStopNotifier(time.Now().Add(5 * time.Second))
	})
	return srv
}

func TestStopNotifyConfigValidationAndDefaults(t *testing.T) {
	cfg := covValidConfig()
	cfg.ApplyDefaults()
	if cfg.StopNotifyMode != "sync" || cfg.StopNotifyWorkers != 4 ||
		cfg.StopNotifyQueueSize != 1024 || cfg.StopNotifyErrorQueueSize != 256 ||
		cfg.StopNotifyTimeoutSeconds != 5 {
		t.Fatalf("stop notify defaults = %+v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
	cp := cfg.Clone()
	cp.StopNotifyMode = "async"
	cp.StopNotifyWorkers = 2
	if cfg.StopNotifyMode != "sync" || cfg.StopNotifyWorkers != 4 {
		t.Fatal("Clone did not deep copy stop notify fields")
	}
	if err := cp.Validate(); err != nil {
		t.Fatalf("async config invalid: %v", err)
	}

	cases := []struct {
		name    string
		mutate  func(*WSConfig)
		code    int32
		message string
	}{
		{"bad mode", func(c *WSConfig) { c.StopNotifyMode = "later" }, ConfigErrorCodeStopNotifyMode, `stop_notify_mode must be "sync" or "async"`},
		{"bad workers", func(c *WSConfig) { c.StopNotifyWorkers = 65 }, ConfigErrorCodeStopNotifyWorkers, "stop_notify_workers must be in [1,64]"},
		{"bad queue", func(c *WSConfig) { c.StopNotifyQueueSize = 65537 }, ConfigErrorCodeStopNotifyQueueSize, "stop_notify_queue_size must be in [1,65536]"},
		{"bad error queue", func(c *WSConfig) { c.StopNotifyErrorQueueSize = -1 }, ConfigErrorCodeStopNotifyErrorQueueSize, "stop_notify_error_queue_size must be in [1,4096]"},
		{"bad timeout", func(c *WSConfig) { c.StopNotifyTimeoutSeconds = 301 }, ConfigErrorCodeStopNotifyTimeout, "stop_notify_timeout_seconds must be in [1,300]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := covValidConfig()
			tc.mutate(c)
			err := c.Validate()
			if !errors.Is(err, ErrConfigInvalid) {
				t.Fatalf("err = %v, want ErrConfigInvalid", err)
			}
			var wsErr *Error
			if !errors.As(err, &wsErr) || wsErr.Code != tc.code || wsErr.Message != tc.message {
				t.Fatalf("err = %#v, want code=%d msg=%q", wsErr, tc.code, tc.message)
			}
		})
	}
	// Validation precedence is field order top-down; sync validates too.
	both := covValidConfig()
	both.StopNotifyMode = "sync"
	both.StopNotifyWorkers = 0
	both.StopNotifyQueueSize = -3
	both.StopNotifyErrorQueueSize = 999999
	err := both.Validate()
	var wsErr *Error
	if !errors.As(err, &wsErr) || wsErr.Code != ConfigErrorCodeStopNotifyQueueSize {
		t.Fatalf("expected first invalid stop notify field, got %v", err)
	}
}

func TestStopNotifySyncDefaultStatsAndPanicCount(t *testing.T) {
	srv := covManualServer()
	srv.OnClosed = func(*Client) error { panic("sync onclosed panic") }
	c := covNewClient(9801, nil, srv)
	srv.clients.Insert(c.ID, c)
	if err := c.Close(); err == nil {
		t.Fatal("Close with OnClosed panic should fail")
	}
	st := srv.Stats()
	if st.StopNotifyMode != "sync" || st.StopNotifyWorkers != 4 ||
		st.StopNotifyQueueDepth != 0 || st.StopNotifyQueueFull != 0 ||
		st.StopNotifyDropped != 0 || st.StopCallbacksPending != 0 ||
		st.StopCallbackWaitTimeout != 0 {
		t.Fatalf("sync stop notify stats = %+v", st)
	}
	if st.StopNotifyPanics != 1 {
		t.Fatalf("sync OnClosed panic count = %d, want 1", st.StopNotifyPanics)
	}
}

func TestStopNotifyAsyncCloseBasicAndPanic(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 2
		c.StopNotifyQueueSize = 8
		c.StopNotifyErrorQueueSize = 4
	})
	var once atomic.Int32
	srv.OnClosed = func(_ *Client) error {
		once.Add(1)
		return nil
	}
	c := covNewClient(9810, nil, srv)
	srv.clients.Insert(c.ID, c)
	if err := c.Close(); err != nil {
		t.Fatalf("async Close: %v", err)
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("status = %v, want CLOSED", c.GetStatus())
	}
	if once.Load() != 1 {
		t.Fatalf("OnClosed calls = %d, want 1", once.Load())
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("closeDone not closed after async Close")
	}
	st := srv.Stats()
	if st.StopNotifyMode != "async" || st.StopNotifyWorkers != 2 ||
		st.StopNotifyQueueDepth != 0 || st.StopCallbacksPending != 0 {
		t.Fatalf("async stats after close = %+v", st)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop after async Close: %v", err)
	}

	// OnClosed panic isolated, counted and slot released.
	srv2 := newStopNotifyAsyncServer(t, func(c *WSConfig) { c.StopNotifyWorkers = 1 })
	srv2.OnClosed = func(*Client) error { panic("async onclosed panic") }
	pc := covNewClient(9811, nil, srv2)
	srv2.clients.Insert(pc.ID, pc)
	if err := pc.Close(); err == nil {
		t.Fatal("async Close with OnClosed panic should fail")
	}
	if st := srv2.Stats(); st.StopNotifyPanics != 1 || st.StopCallbacksPending != 0 {
		t.Fatalf("panic stats = %+v", st)
	}
	if err := srv2.Stop(context.Background()); err != nil {
		t.Fatalf("Stop after panic: %v", err)
	}
}

func TestStopNotifyAsyncConcurrentCloseSharesResult(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	sentinel := errors.New("callback business")
	srv.OnClosed = func(*Client) error {
		close(started)
		<-release
		return sentinel
	}
	c := covNewClient(9820, nil, srv)
	srv.clients.Insert(c.ID, c)
	first := make(chan error, 1)
	go func() { first <- c.Close() }()
	<-started
	if st := srv.Stats(); st.StopCallbacksPending != 1 {
		t.Fatalf("pending callbacks = %d, want 1", st.StopCallbacksPending)
	}
	second := make(chan error, 1)
	go func() { second <- c.Close() }()
	select {
	case err := <-second:
		t.Fatalf("concurrent Close returned before callback finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-first; !errors.Is(err, sentinel) {
		t.Fatalf("first Close err = %v, want sentinel", err)
	}
	if err := <-second; !errors.Is(err, sentinel) {
		t.Fatalf("second Close err = %v, want sentinel", err)
	}
	if err := c.Close(); !errors.Is(err, sentinel) {
		t.Fatalf("subsequent Close err = %v, want shared sentinel", err)
	}
	if st := srv.Stats(); st.StopCallbacksPending != 0 {
		t.Fatalf("pending callbacks after finalize = %+v", st)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopNotifyAsyncCloseCallbackTimeoutAndRetry(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 1
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	srv.OnClosed = func(*Client) error {
		calls.Add(1)
		close(started)
		<-release
		return nil
	}
	c := covNewClient(9830, nil, srv)
	srv.clients.Insert(c.ID, c)
	start := time.Now()
	err := c.Close()
	if !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("Close timeout err = %v, want ErrStopCallbacksPending", err)
	}
	if time.Since(start) < 800*time.Millisecond {
		t.Fatalf("Close returned too early: %v", time.Since(start))
	}
	<-started
	if c.GetStatus() != CLOSED {
		t.Fatalf("status after resource done = %v, want CLOSED", c.GetStatus())
	}
	select {
	case <-c.closeDone:
		t.Fatal("closeDone closed while callback still blocked")
	default:
	}
	st := srv.Stats()
	if st.StopCallbacksPending != 1 || st.StopCallbackWaitTimeout < 1 {
		t.Fatalf("pending timeout stats = %+v", st)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for c.Stats().CloseDone == false && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !c.Stats().CloseDone {
		t.Fatal("closeDone not closed after callback release")
	}
	if calls.Load() != 1 {
		t.Fatalf("OnClosed calls = %d, want 1", calls.Load())
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close retry after finalize err = %v", err)
	}
	if st := srv.Stats(); st.StopCallbacksPending != 0 {
		t.Fatalf("pending after retry = %+v", st)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopNotifyAsyncSlotFullTimeoutAndRetry(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyQueueSize = 1
		c.StopNotifyTimeoutSeconds = 1
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	srv.OnClosed = func(*Client) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	}
	c1 := covNewClient(9840, nil, srv)
	srv.clients.Insert(c1.ID, c1)
	firstDone := make(chan error, 1)
	go func() { firstDone <- c1.Close() }()
	<-started
	if st := srv.Stats(); st.StopCallbacksPending != 1 {
		t.Fatalf("pending = %d, want 1", st.StopCallbacksPending)
	}

	c2 := covNewClient(9841, nil, srv)
	srv.clients.Insert(c2.ID, c2)
	start := time.Now()
	err := c2.Close()
	if !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("admission full err = %v, want ErrStopCallbacksPending", err)
	}
	if time.Since(start) < 800*time.Millisecond {
		t.Fatalf("admission wait too short: %v", time.Since(start))
	}
	if c2.GetStatus() != CONNECTED {
		t.Fatalf("admission timeout changed status to %v", c2.GetStatus())
	}
	if c2.closeNotified.Load() {
		t.Fatal("admission timeout should not trigger OnClosed")
	}
	st := srv.Stats()
	if st.StopNotifyQueueFull == 0 || st.StopCallbackWaitTimeout == 0 {
		t.Fatalf("admission full stats = %+v", st)
	}
	close(release)
	if err := <-firstDone; err != nil && !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("first close unexpected err: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return c1.Stats().CloseDone }, "c1 closeDone not finalized after release")
	if err := c1.Close(); err != nil {
		t.Fatalf("c1 retry Close: %v", err)
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("c2 retry Close: %v", err)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopNotifyAsyncFallbackAndNoNotifyCleanup(t *testing.T) {
	// Isolated manual client with async config snapshot but no owner Server falls back sync.
	c := covNewClient(9850, nil, nil)
	c.config = &WSConfig{StopNotifyMode: "async", StopNotifyTimeoutSeconds: 1}
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("fallback sync close: %v", err)
	}
	if time.Since(start) > 300*time.Millisecond {
		t.Fatalf("fallback sync close too slow: %v", time.Since(start))
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("fallback sync close did not close closeDone synchronously")
	}
	timeoutClient := covNewClient(9852, nil, nil)
	timeoutClient.config = &WSConfig{StopNotifyMode: "async", StopNotifyTimeoutSeconds: 1}
	supportSetStatus(timeoutClient, CLOSEING)
	if err := timeoutClient.Close(); !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("fallback concurrent close err = %v, want ErrCloseTimeout", err)
	}

	// closeInternal(false): no OnClosed, no slot/notifier submission, completes resource.
	srv := newStopNotifyAsyncServer(t, func(cfg *WSConfig) { cfg.StopNotifyWorkers = 1 })
	var closedCalls atomic.Int32
	srv.OnClosed = func(*Client) error { closedCalls.Add(1); return nil }
	mc := covNewClient(9851, nil, srv)
	srv.clients.Insert(mc.ID, mc)
	if err := mc.closeInternal(false); err != nil {
		t.Fatalf("closeInternal(false): %v", err)
	}
	if closedCalls.Load() != 0 {
		t.Fatalf("closeInternal(false) called OnClosed %d times", closedCalls.Load())
	}
	if mc.GetStatus() != CLOSED {
		t.Fatalf("closeInternal(false) status = %v", mc.GetStatus())
	}
	select {
	case <-mc.closeDone:
	default:
		t.Fatal("closeInternal(false) did not close closeDone")
	}
	st := srv.Stats()
	if st.StopCallbacksPending != 0 || st.StopNotifyQueueFull != 0 {
		t.Fatalf("closeInternal(false) occupied slot: %+v", st)
	}
	if srv.currentStopNotifier() != nil {
		t.Fatal("closeInternal(false) created async notifier")
	}
}

func TestStopNotifyAsyncStopDrainPendingRetryAndStageSkip(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 1
	})
	sp, err := NewSpace("async-stop-space", nil)
	if err != nil {
		t.Fatal(err)
	}
	testAddServerSpace(srv, "async-stop-space", sp)
	sentinel := errors.New("async stop callback business")
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	srv.OnClosed = func(*Client) error {
		calls.Add(1)
		close(started)
		<-release
		return sentinel
	}
	c := covNewClient(9860, nil, srv)
	srv.clients.Insert(c.ID, c)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel1()
	firstErr := srv.Stop(ctx1)
	if !errors.Is(firstErr, ErrStopCallbacksPending) {
		t.Fatalf("first Stop err = %v, want ErrStopCallbacksPending", firstErr)
	}
	if !errors.Is(firstErr, context.DeadlineExceeded) {
		t.Fatalf("first Stop err = %v, want joined DeadlineExceeded", firstErr)
	}
	<-started
	st1 := srv.Stats()
	if st1.State == serverStateStopped || !st1.Stopping {
		t.Fatalf("pending Stop should remain stopping: %+v", st1)
	}
	if st1.StopLastErrorStage != "drainCallbacks" {
		t.Fatalf("stage = %q, want drainCallbacks", st1.StopLastErrorStage)
	}
	if srv.GetSpace("async-stop-space") == nil {
		t.Fatal("pending Stop must not clear spaces")
	}
	if st1.StopCallbacksPending != 1 || st1.StopCallbackWaitTimeout == 0 || st1.StopNotifyQueueDepth != 0 {
		t.Fatalf("drain pending stats = %+v", st1)
	}
	if st1.StopRemainingClients != 0 {
		t.Fatalf("async StopRemainingClients should count resource readiness only: %+v", st1)
	}
	if st1.StopClearSpacesNanos != 0 {
		t.Fatalf("pending Stop recorded clearSpaces: %+v", st1)
	}
	if st1.StopCloseDurationNanos <= 0 || st1.StopHeartbeatNanos <= 0 ||
		st1.StopInFlightNanos <= 0 || st1.StopReleaseTaskNanos <= 0 {
		t.Fatalf("completed stage timings missing: %+v", st1)
	}
	firstStageTimings := []int64{
		st1.StopHeartbeatNanos, st1.StopInFlightNanos,
		st1.StopCloseDurationNanos, st1.StopWaitGroupNanos,
		st1.StopReleaseTaskNanos,
	}

	close(release)
	if err := srv.Stop(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("retry Stop err = %v, want sentinel business error", err)
	}
	st2 := srv.Stats()
	if st2.State != serverStateStopped || st2.StopLastErrorStage != "" {
		t.Fatalf("retry Stop stats = %+v", st2)
	}
	if srv.GetSpace("async-stop-space") != nil {
		t.Fatal("successful Stop did not clear spaces")
	}
	if calls.Load() != 1 {
		t.Fatalf("OnClosed calls = %d, want 1", calls.Load())
	}
	if st2.StopCallbacksPending != 0 || st2.StopNotifyQueueDepth != 0 {
		t.Fatalf("post-stop notify stats = %+v", st2)
	}
	if st2.StopClearSpacesNanos <= 0 {
		t.Fatalf("retry Stop missing clearSpaces timing: %+v", st2)
	}
	secondStageTimings := []int64{
		st2.StopHeartbeatNanos, st2.StopInFlightNanos,
		st2.StopCloseDurationNanos, st2.StopWaitGroupNanos,
		st2.StopReleaseTaskNanos,
	}
	for i := range firstStageTimings {
		if secondStageTimings[i] != firstStageTimings[i] {
			t.Fatalf("retry refreshed completed stage %d: before=%d after=%d", i, firstStageTimings[i], secondStageTimings[i])
		}
	}
	notify := srv.currentStopNotifier()
	if notify == nil {
		t.Fatal("expected async notifier after async Stop")
	}
	select {
	case <-notify.exitCh:
	default:
		t.Fatal("notifier workers did not exit after successful Stop")
	}
}

func TestStopNotifyAsyncStopAdmissionPendingStageCloseClients(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyQueueSize = 1
		c.StopNotifyTimeoutSeconds = 1
	})
	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnClosed = func(*Client) error {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		return nil
	}
	holder := covNewClient(9870, nil, srv)
	srv.clients.Insert(holder.ID, holder)
	holderDone := make(chan error, 1)
	go func() { holderDone <- holder.Close() }()
	<-started

	blocked := covNewClient(9871, nil, srv)
	srv.clients.Insert(blocked.ID, blocked)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	err := srv.Stop(ctx)
	if !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("Stop admission full err = %v, want ErrStopCallbacksPending", err)
	}
	st := srv.Stats()
	if st.StopLastErrorStage != "closeClients" || st.State == serverStateStopped {
		t.Fatalf("admission pending stats = %+v", st)
	}
	if st.StopNotifyQueueFull == 0 || st.StopCallbackWaitTimeout == 0 {
		t.Fatalf("admission full counters missing: %+v", st)
	}
	if blocked.GetStatus() != CONNECTED {
		t.Fatalf("admission timeout changed blocked status to %v", blocked.GetStatus())
	}
	// Completed earlier stages are skipped on retry; clearSpaces not yet recorded.
	if st.StopClearSpacesNanos != 0 || st.StopWaitGroupNanos != 0 {
		t.Fatalf("failed closeClients recorded later stages: %+v", st)
	}
	close(release)
	_ = <-holderDone
	waitForCondition(t, 2*time.Second, func() bool { return holder.Stats().CloseDone }, "holder closeDone not finalized")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop after slot release: %v", err)
	}
	if st := srv.Stats(); st.State != serverStateStopped || st.StopLastErrorStage != "" {
		t.Fatalf("retry admission Stop stats = %+v", st)
	}
}

func TestStopNotifyAsyncQueueDepthAndCallbackOrdering(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyQueueSize = 4
		c.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	srv.OnClosed = func(_ *Client) error {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	}
	c1 := covNewClient(9880, nil, srv)
	c2 := covNewClient(9881, nil, srv)
	srv.clients.Insert(c1.ID, c1)
	srv.clients.Insert(c2.ID, c2)
	done1 := make(chan error, 1)
	done2 := make(chan error, 1)
	go func() { done1 <- c1.Close() }()
	<-started
	go func() { done2 <- c2.Close() }()
	waitForCondition(t, time.Second, func() bool {
		st := srv.Stats()
		return st.StopCallbacksPending == 2 && st.StopNotifyQueueDepth == 1
	}, "expected one queued terminal callback")
	close(release)
	if err := <-done1; err != nil {
		t.Fatalf("c1 close: %v", err)
	}
	if err := <-done2; err != nil {
		t.Fatalf("c2 close: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("OnClosed calls = %d, want 2", calls.Load())
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopNotifyAsyncErrorQueueRetentionDropAndPanic(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyErrorQueueSize = 2
		c.StopNotifyTimeoutSeconds = 2
	})
	blockStarted := make(chan struct{})
	blockRelease := make(chan struct{})
	cA := covNewClient(9890, nil, srv)
	cA.OnError = func(EventError, error) {
		close(blockStarted)
		<-blockRelease
	}
	cB := covNewClient(9891, nil, srv)
	var mu sync.Mutex
	var got []error
	var events []EventError
	cB.OnError = func(et EventError, err error) {
		mu.Lock()
		events = append(events, et)
		got = append(got, err)
		mu.Unlock()
	}
	cA.reportError(PING_ERROR, errors.New("block"))
	<-blockStarted
	cB.reportError(PING_ERROR, errors.New("b1"))
	cB.reportError(PING_ERROR, errors.New("b2"))
	cB.reportError(PING_ERROR, errors.New("b3"))
	cB.reportError(CLOSE_ERROR, errors.New("critical"))
	st := srv.Stats()
	if st.StopNotifyDropped != 2 {
		t.Fatalf("dropped = %d, want 2", st.StopNotifyDropped)
	}
	close(blockRelease)
	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 2
	}, "error queue did not deliver retained errors")
	mu.Lock()
	if got[0].Error() != "b2" {
		t.Fatalf("first retained error = %v, want b2", got[0])
	}
	if events[1] != CLOSE_ERROR || got[1].Error() != "critical" {
		t.Fatalf("critical error not retained last: events=%v got=%v", events, got)
	}
	mu.Unlock()

	// Panic in async OnError is isolated and counted.
	cP := covNewClient(9892, nil, srv)
	cP.OnError = func(EventError, error) { panic("async onerror panic") }
	cP.reportError(PING_ERROR, errors.New("panic-me"))
	waitForCondition(t, 2*time.Second, func() bool { return srv.Stats().StopNotifyPanics >= 1 }, "async OnError panic not counted")
	if err := srv.Stop(context.Background()); err != nil {
		// cB callback errors are not close errors; Stop should succeed.
		t.Fatalf("Stop after error queue: %v", err)
	}
}

func TestStopNotifyAsyncErrorSerialPerClientAndSlowOnErrorIsolation(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 2
		c.StopNotifyErrorQueueSize = 8
		c.StopNotifyTimeoutSeconds = 2
	})
	startedA := make(chan struct{})
	releaseA := make(chan struct{})
	var activeA, maxActiveA, callsA atomic.Int32
	cA := covNewClient(9900, nil, srv)
	cA.OnError = func(EventError, error) {
		cur := activeA.Add(1)
		if callsA.Add(1) == 1 {
			for {
				old := maxActiveA.Load()
				if cur <= old || maxActiveA.CompareAndSwap(old, cur) {
					break
				}
			}
			close(startedA)
			<-releaseA
		}
		activeA.Add(-1)
	}
	startedB := make(chan struct{})
	cB := covNewClient(9901, nil, srv)
	cB.OnError = func(EventError, error) {
		select {
		case <-startedB:
		default:
			close(startedB)
		}
	}
	cA.reportError(PING_ERROR, errors.New("a1"))
	<-startedA
	cA.reportError(PING_ERROR, errors.New("a2"))
	cB.reportError(PING_ERROR, errors.New("b1"))
	select {
	case <-startedB:
	case <-time.After(time.Second):
		t.Fatal("different client error did not run on isolated worker")
	}
	if callsA.Load() != 1 {
		t.Fatalf("same client second OnError ran concurrently: calls=%d", callsA.Load())
	}
	if maxActiveA.Load() != 1 {
		t.Fatalf("same client concurrent OnError = %d, want 1", maxActiveA.Load())
	}

	// Slow OnError on another goroutine must not block Close/closeDone.
	srv.OnClosed = func(*Client) error { return nil }
	closer := covNewClient(9902, nil, srv)
	closeStart := time.Now()
	if err := closer.Close(); err != nil {
		t.Fatalf("Close with slow OnError in flight: %v", err)
	}
	if time.Since(closeStart) > 500*time.Millisecond {
		t.Fatalf("Close blocked by slow OnError: %v", time.Since(closeStart))
	}
	select {
	case <-closer.closeDone:
	default:
		t.Fatal("closeDone not closed while OnError blocked")
	}
	close(releaseA)
	waitForCondition(t, 2*time.Second, func() bool { return callsA.Load() == 2 && activeA.Load() == 0 }, "blocked/serial OnError did not finish")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopNotifyAsyncSlotWakeAndNoTimeout(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyQueueSize = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	srv.OnClosed = func(c *Client) error {
		if c.ID == 9910 {
			close(started)
			<-release
		}
		return nil
	}
	c1 := covNewClient(9910, nil, srv)
	c2 := covNewClient(9911, nil, srv)
	srv.clients.Insert(c1.ID, c1)
	srv.clients.Insert(c2.ID, c2)
	done1 := make(chan error, 1)
	go func() { done1 <- c1.Close() }()
	<-started
	done2 := make(chan error, 1)
	go func() { done2 <- c2.Close() }()
	waitForCondition(t, time.Second, func() bool { return srv.Stats().StopNotifyQueueFull >= 1 }, "second admission did not hit full slot")
	releaseOnce.Do(func() { close(release) })
	if err := <-done1; err != nil {
		t.Fatalf("c1 close: %v", err)
	}
	if err := <-done2; err != nil {
		t.Fatalf("c2 close after slot wake: %v", err)
	}
	st := srv.Stats()
	if st.StopCallbackWaitTimeout != 0 || st.StopCallbacksPending != 0 {
		t.Fatalf("wake close stats = %+v", st)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopNotifyAsyncResourcePanicAndCallbackErrorJoin(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	cbSentinel := errors.New("callback after panic")
	srv.OnClosed = func(*Client) error { return cbSentinel }
	c := covNewClient(9920, nil, srv)
	srv.clients.Insert(c.ID, c)
	// Zero websocket.Conn.Close panics, exercising async resource panic cleanup.
	c.rwMutex.Lock()
	testSetClientConn(c, websocketConnZero())
	testSetClientStatus(c, CONNECTED)
	c.rwMutex.Unlock()
	err := c.Close()
	if err == nil {
		t.Fatal("async Close with resource panic should return error")
	}
	if !errors.Is(err, cbSentinel) {
		t.Fatalf("Close err = %v, want joined callback error", err)
	}
	if c.GetStatus() != CLOSED {
		t.Fatalf("status after panic cleanup = %v, want CLOSED", c.GetStatus())
	}
	select {
	case <-c.closeDone:
	default:
		t.Fatal("closeDone not closed after async panic cleanup")
	}
	st := srv.Stats()
	if st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 {
		t.Fatalf("panic cleanup left notify resources: %+v", st)
	}
}

func TestStopNotifyAsyncStopWithAlreadyPendingDirectClose(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	started := make(chan struct{})
	release := make(chan struct{})
	sentinel := errors.New("direct close callback")
	srv.OnClosed = func(*Client) error {
		close(started)
		<-release
		return sentinel
	}
	c := covNewClient(9930, nil, srv)
	srv.clients.Insert(c.ID, c)
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	<-started
	// Resource cleanup removed client from registry; re-insert to make Stop snapshot include it.
	srv.clients.Insert(c.ID, c)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := srv.Stop(ctx); !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("Stop pending direct close err = %v, want ErrStopCallbacksPending", err)
	}
	if st := srv.Stats(); st.StopLastErrorStage != "drainCallbacks" {
		t.Fatalf("stage = %q, want drainCallbacks", st.StopLastErrorStage)
	}
	close(release)
	if err := <-closeDone; !errors.Is(err, sentinel) {
		t.Fatalf("direct close err = %v, want sentinel", err)
	}
	if err := srv.Stop(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("retry Stop err = %v, want sentinel", err)
	}
	if st := srv.Stats(); st.State != serverStateStopped || st.StopCallbacksPending != 0 {
		t.Fatalf("retry Stop stats = %+v", st)
	}
}

func TestStopNotifyAsyncAdmissionCancelAndRollback(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyQueueSize = 1
		c.StopNotifyTimeoutSeconds = 5
	})
	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnClosed = func(c *Client) error {
		if c.ID == 9940 {
			close(started)
			<-release
		}
		return nil
	}
	holder := covNewClient(9940, nil, srv)
	srv.clients.Insert(holder.ID, holder)
	holderDone := make(chan error, 1)
	go func() { holderDone <- holder.Close() }()
	<-started
	blocked := covNewClient(9941, nil, srv)
	srv.clients.Insert(blocked.ID, blocked)
	ctx, cancel := context.WithCancel(context.Background())
	stopDone := make(chan error, 1)
	go func() { stopDone <- srv.Stop(ctx) }()
	waitForCondition(t, time.Second, func() bool { return srv.Stats().StopNotifyQueueFull >= 1 }, "Stop did not reach slot admission")
	cancel()
	err := <-stopDone
	if !errors.Is(err, ErrStopCallbacksPending) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission Stop err = %v, want pending+canceled", err)
	}
	if st := srv.Stats(); st.StopLastErrorStage != "closeClients" || st.State == serverStateStopped {
		t.Fatalf("canceled admission stats = %+v", st)
	}
	close(release)
	_ = <-holderDone
	waitForCondition(t, 2*time.Second, func() bool { return holder.Stats().CloseDone }, "holder closeDone not finalized")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop after cancel: %v", err)
	}

	// Rollback: already admitted entry completes via existing notifier after reload to sync;
	// new client uses sync snapshot and sync Stop does not create new workers.
	srv2 := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	started2 := make(chan struct{})
	release2 := make(chan struct{})
	srv2.OnClosed = func(c *Client) error {
		if c.ID == 9950 {
			close(started2)
			<-release2
		}
		return nil
	}
	oldClient := covNewClient(9950, nil, srv2)
	srv2.clients.Insert(oldClient.ID, oldClient)
	oldDone := make(chan error, 1)
	go func() { oldDone <- oldClient.Close() }()
	<-started2
	notify := srv2.currentStopNotifier()
	if notify == nil {
		t.Fatal("expected notifier after async admission")
	}
	// Reload server config to sync.
	syncCfg := covValidConfig()
	syncCfg.StopNotifyMode = "sync"
	srv2.config = syncCfg
	srv2.cfg = nil
	newClient := covNewClient(9951, nil, srv2)
	srv2.clients.Insert(newClient.ID, newClient)
	if err := newClient.Close(); err != nil {
		t.Fatalf("new sync client close: %v", err)
	}
	close(release2)
	if err := <-oldDone; err != nil {
		t.Fatalf("old admitted async client close: %v", err)
	}
	if st := srv2.Stats(); st.StopNotifyMode != "sync" || st.StopCallbacksPending != 0 || st.StopNotifyQueueDepth != 0 {
		t.Fatalf("rollback stats = %+v", st)
	}
	if err := srv2.Stop(context.Background()); err != nil {
		t.Fatalf("rollback Stop: %v", err)
	}
	select {
	case <-notify.exitCh:
	default:
		t.Fatal("existing notifier did not exit after rollback Stop success")
	}
}

func TestStopNotifyAsyncErrorQueueAllCriticalAndStopStatus(t *testing.T) {
	srv := newStopNotifyAsyncServer(t, func(c *WSConfig) {
		c.StopNotifyWorkers = 1
		c.StopNotifyErrorQueueSize = 1
		c.StopNotifyTimeoutSeconds = 2
	})
	blockStarted := make(chan struct{})
	blockRelease := make(chan struct{})
	cA := covNewClient(9960, nil, srv)
	cA.OnError = func(EventError, error) {
		close(blockStarted)
		<-blockRelease
	}
	cB := covNewClient(9961, nil, srv)
	var got atomic.Int32
	cB.OnError = func(EventError, error) { got.Add(1) }
	cA.reportError(PING_ERROR, errors.New("block"))
	<-blockStarted
	cB.reportError(CLOSE_ERROR, errors.New("crit1"))
	cB.reportError(CLOSE_ERROR, errors.New("crit2"))
	if st := srv.Stats(); st.StopNotifyDropped != 1 {
		t.Fatalf("all-critical drop count = %d, want 1", st.StopNotifyDropped)
	}
	close(blockRelease)
	waitForCondition(t, 2*time.Second, func() bool { return got.Load() == 1 }, "first critical error not delivered exactly once")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// Late reportError after notifier stopping falls back to client queue without panic.
	cB.OnError = func(EventError, error) { got.Add(1) }
	cB.reportError(PING_ERROR, errors.New("late after stop"))
}
