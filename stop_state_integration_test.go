package ws

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/pkg/pool"
	"github.com/jiaqinglv/wsx/internal/serverstate"
)

// TestStopStateIntegrationStartLifecycle 验证 Start 经 Lifecycle 迁移与失败路径状态语义。
func TestStopStateIntegrationStartLifecycle(t *testing.T) {
	t.Run("listen failure keeps created", func(t *testing.T) {
		srv := covManualServer()
		srv.HttpServer = &http.Server{}
		srv.listenFn = func(string, string) (net.Listener, error) {
			return nil, errors.New("listen failed")
		}
		if err := srv.Start(context.Background()); err == nil {
			t.Fatal("Start with failing listen should error")
		}
		if got := srv.lc().Load(); got != serverstate.StateCreated {
			t.Fatalf("state after listen failure = %v, want Created", got)
		}
		if got := atomic.LoadInt32(&srv.state); got != serverStateCreated {
			t.Fatalf("state projection after listen failure = %d, want created", got)
		}
		if st := srv.Stats(); st.State != serverStateCreated || st.StopAttempts != 0 {
			t.Fatalf("stats after listen failure = %+v", st)
		}
		if srv.stopState.Attempts() != 0 || srv.stopState.Running() {
			t.Fatal("listen failure must not touch StopState")
		}
	})

	cases := []struct {
		name  string
		state int32
		check func(error) bool
	}{
		{"running", serverStateRunning, func(err error) bool { return errors.Is(err, ErrServerAlreadyStarted) }},
		{"stopping", serverStateStopping, func(err error) bool { return errors.Is(err, ErrServerClosed) }},
		{"invalid", 99, func(err error) bool { return errors.Is(err, serverstate.ErrInvalidState) }},
	}
	for _, tc := range cases {
		t.Run("transition race "+tc.name, func(t *testing.T) {
			srv := covManualServer()
			srv.HttpServer = &http.Server{}
			srv.listenFn = func(string, string) (net.Listener, error) {
				atomic.StoreInt32(&srv.state, tc.state)
				return &covFailListener{addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}}, nil
			}
			err := srv.Start(context.Background())
			if !tc.check(err) {
				t.Fatalf("Start transition race err = %v", err)
			}
			if got := atomic.LoadInt32(&srv.state); got != tc.state {
				t.Fatalf("state = %d, want %d", got, tc.state)
			}
			if got := srv.lc().Load(); int32(got) != tc.state {
				t.Fatalf("lifecycle state = %v, want %d", got, tc.state)
			}
			if srv.stopState.Attempts() != 0 || srv.stopState.Running() {
				t.Fatal("Start failure must not touch StopState")
			}
		})
	}
}

// TestStopStateIntegrationStopInvalidState 覆盖 Stop 生命周期迁移失败时保持状态且不创建 attempt。
func TestStopStateIntegrationStopInvalidState(t *testing.T) {
	srv := covManualServer()
	atomic.StoreInt32(&srv.state, 99)
	err := srv.Stop(context.Background())
	if err == nil {
		t.Fatal("Stop with invalid state should error")
	}
	if !errors.Is(err, serverstate.ErrInvalidState) {
		t.Fatalf("Stop invalid state err = %v, want ErrInvalidState", err)
	}
	if got := atomic.LoadInt32(&srv.state); got != 99 {
		t.Fatalf("state = %d, want 99", got)
	}
	if srv.stopState.Attempts() != 0 || srv.stopState.Running() {
		t.Fatalf("invalid Stop created attempt: attempts=%d running=%v", srv.stopState.Attempts(), srv.stopState.Running())
	}
}

// TestStopStateIntegrationConcurrentOwnerJoinCancel 覆盖并发 Stop 单一 owner、加入等待、
// ctx 取消不丢失等待能力、完成后投影与阶段/指标一致性。
func TestStopStateIntegrationConcurrentOwnerJoinCancel(t *testing.T) {
	srv := covManualServer()
	started := make(chan struct{})
	release := make(chan struct{})
	srv.OnClosed = func(*Client) error {
		close(started)
		<-release
		return nil
	}
	c := covNewClient(9401, nil, srv)
	round9RegisterClient(srv, c)

	ownerDone := make(chan error, 1)
	go func() { ownerDone <- srv.Stop(context.Background()) }()
	<-started

	if got := srv.lc().Load(); got != serverstate.StateStopping {
		t.Fatalf("lifecycle state while stopping = %v, want Stopping", got)
	}
	snap := srv.stopState.Snapshot()
	if !snap.Running || snap.Attempt != 1 || snap.Attempts != 1 || snap.Err != nil {
		t.Fatalf("active snapshot = %+v", snap)
	}
	if !snap.Progress.Done[serverstate.StageHeartbeat] || !snap.Progress.Done[serverstate.StagePrecheck] ||
		snap.Progress.Done[serverstate.StageCloseClients] {
		t.Fatalf("progress while closeClients blocked = %+v", snap.Progress)
	}
	if st := srv.Stats(); st.StopAttempts != 1 || st.State != serverStateStopping || !st.Stopping {
		t.Fatalf("stopping stats = %+v", st)
	}
	projectedRunning := srv.stopState.Running()
	activeAttempt, _ := srv.stopState.Begin()
	if !projectedRunning || activeAttempt == nil || activeAttempt.Done() == nil {
		t.Fatalf("stop state running=%v attempt=%v", projectedRunning, activeAttempt)
	}
	projectedDone := activeAttempt.Done()

	// ctx 取消的并发 Stop 加入同一 attempt 并立即返回 ctx 错误，不改变计数/状态。
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.Stop(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled joined Stop err = %v, want context.Canceled", err)
	}
	if snap := srv.stopState.Snapshot(); !snap.Running || snap.Attempts != 1 || snap.Err != nil {
		t.Fatalf("canceled joiner mutated active attempt: %+v", snap)
	}
	if srv.lc().Load() != serverstate.StateStopping {
		t.Fatal("canceled joiner changed lifecycle state")
	}

	// 其他并发 Stop 竞争同一 owner attempt。
	const joiners = 4
	results := make(chan error, joiners)
	var wg sync.WaitGroup
	for i := 0; i < joiners; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- srv.Stop(context.Background())
		}()
	}
	time.Sleep(10 * time.Millisecond)

	close(release)
	if err := <-ownerDone; err != nil {
		t.Fatalf("owner Stop err = %v", err)
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("joined Stop err = %v", err)
		}
	}

	if got := srv.lc().Load(); got != serverstate.StateStopped {
		t.Fatalf("final lifecycle state = %v, want Stopped", got)
	}
	snap = srv.stopState.Snapshot()
	if snap.Running || snap.Attempts != 1 || snap.Err != nil {
		t.Fatalf("final snapshot = %+v", snap)
	}
	for stage := serverstate.Stage(0); stage < serverstate.StageCount; stage++ {
		if !snap.Progress.Done[stage] {
			t.Fatalf("stage %s not done: %+v", stage, snap.Progress)
		}
	}
	if snap.Progress.LastErrorStage != "" {
		t.Fatalf("last error stage = %q", snap.Progress.LastErrorStage)
	}
	select {
	case <-projectedDone:
	default:
		t.Fatal("stopDone projection not closed after completion")
	}
	if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 1 ||
		st.StopLastErrorStage != "" || st.Stopping {
		t.Fatalf("final stats = %+v", st)
	}
	stopMetrics := srv.metrics.Snapshot()
	if stopMetrics.StopAttempts != 1 || stopMetrics.StopTotalNanos <= 0 ||
		stopMetrics.StopStageNanos[serverstate.StageHeartbeat] <= 0 ||
		stopMetrics.StopStageNanos[serverstate.StageCloseClients] <= 0 ||
		stopMetrics.StopStageNanos[serverstate.StageClearSpaces] <= 0 {
		t.Fatalf("stop metrics = %+v", stopMetrics)
	}
	// 已 Stopped 的后续 Stop 复用结果且不递增尝试次数。
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("post-stop Stop err = %v", err)
	}
	if srv.stopState.Attempts() != 1 {
		t.Fatalf("post-stop Stop incremented attempts: %d", srv.stopState.Attempts())
	}
}

// TestStopStateIntegrationRetryPreservesProgress 覆盖失败保持 Stopping、进度跨重试保留、
// StopState.Retry 路径与指标不重复刷新已完成阶段。
func TestStopStateIntegrationRetryPreservesProgress(t *testing.T) {
	srv := covManualServer()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.Stop(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("precheck Stop err = %v, want context.Canceled", err)
	}
	if got := srv.lc().Load(); got != serverstate.StateStopping {
		t.Fatalf("failed Stop lifecycle = %v, want Stopping", got)
	}
	snap := srv.stopState.Snapshot()
	if snap.Running || snap.Attempts != 1 || !errors.Is(snap.Err, context.Canceled) {
		t.Fatalf("failed snapshot = %+v", snap)
	}
	if !snap.Progress.Done[serverstate.StageHeartbeat] || snap.Progress.Done[serverstate.StagePrecheck] ||
		snap.Progress.LastErrorStage != "precheck" {
		t.Fatalf("failed progress = %+v", snap.Progress)
	}
	if got := srv.stopState.LastErrorStage(); got != "precheck" {
		t.Fatalf("LastErrorStage = %q, want precheck", got)
	}
	if got := srv.stopState.LastErrorStage(); got != "precheck" {
		t.Fatalf("stopProgress projection stage = %q, want precheck", got)
	}
	firstHeartbeatNanos := srv.metrics.Snapshot().StopStageNanos[serverstate.StageHeartbeat]

	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("retry Stop err = %v", err)
	}
	if got := srv.lc().Load(); got != serverstate.StateStopped {
		t.Fatalf("retry lifecycle = %v, want Stopped", got)
	}
	snap = srv.stopState.Snapshot()
	if snap.Running || snap.Attempts != 2 || snap.Err != nil {
		t.Fatalf("retry snapshot = %+v", snap)
	}
	for stage := serverstate.Stage(0); stage < serverstate.StageCount; stage++ {
		if !snap.Progress.Done[stage] {
			t.Fatalf("retry stage %s not done: %+v", stage, snap.Progress)
		}
	}
	if snap.Progress.LastErrorStage != "" || srv.stopState.LastErrorStage() != "" {
		t.Fatalf("retry did not clear last error stage: %+v", snap.Progress)
	}
	if got := srv.stopState.LastErrorStage(); got != "" {
		t.Fatalf("stopProgress projection stage not cleared: %q", got)
	}
	if got := srv.metrics.Snapshot().StopStageNanos[serverstate.StageHeartbeat]; got != firstHeartbeatNanos {
		t.Fatalf("retry refreshed completed heartbeat stage: before=%d after=%d", firstHeartbeatNanos, got)
	}
	if st := srv.Stats(); st.State != serverStateStopped || st.StopAttempts != 2 || st.StopLastErrorStage != "" {
		t.Fatalf("retry stats = %+v", st)
	}
}

// TestStopStateIntegrationCallbacksPendingRetryable 覆盖 ErrStopCallbacksPending 不进入 Stopped
// 且重试可完成停止。
func TestStopStateIntegrationCallbacksPendingRetryable(t *testing.T) {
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
	holder := covNewClient(9402, nil, srv)
	srv.clients.Insert(holder.ID, holder)
	holderDone := make(chan error, 1)
	go func() { holderDone <- holder.Close() }()
	<-started

	blocked := covNewClient(9403, nil, srv)
	srv.clients.Insert(blocked.ID, blocked)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	err := srv.Stop(ctx)
	if !errors.Is(err, ErrStopCallbacksPending) {
		t.Fatalf("Stop pending err = %v, want ErrStopCallbacksPending", err)
	}
	if got := srv.lc().Load(); got != serverstate.StateStopping {
		t.Fatalf("pending lifecycle = %v, want Stopping", got)
	}
	snap := srv.stopState.Snapshot()
	if snap.Running || snap.Attempts != 1 || !errors.Is(snap.Err, ErrStopCallbacksPending) {
		t.Fatalf("pending snapshot = %+v", snap)
	}
	if snap.Progress.Done[serverstate.StageCloseClients] || snap.Progress.Done[serverstate.StageClearSpaces] ||
		snap.Progress.LastErrorStage != "closeClients" {
		t.Fatalf("pending progress = %+v", snap.Progress)
	}
	if st := srv.Stats(); st.State == serverStateStopped || st.StopAttempts != 1 ||
		st.StopLastErrorStage != "closeClients" {
		t.Fatalf("pending stats = %+v", st)
	}

	close(release)
	_ = <-holderDone
	waitForCondition(t, 2*time.Second, func() bool { return holder.Stats().CloseDone }, "holder closeDone not finalized")
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("retry after pending err = %v", err)
	}
	if got := srv.lc().Load(); got != serverstate.StateStopped {
		t.Fatalf("retry pending lifecycle = %v, want Stopped", got)
	}
	snap = srv.stopState.Snapshot()
	if snap.Running || snap.Attempts != 2 || snap.Err != nil ||
		!snap.Progress.Done[serverstate.StageCloseClients] ||
		!snap.Progress.Done[serverstate.StageClearSpaces] ||
		snap.Progress.LastErrorStage != "" {
		t.Fatalf("retry pending snapshot = %+v", snap)
	}
}

// TestStopStateIntegrationSelfCallAndCallbackReentry 验证前置返回不改变状态/计数/阶段/指标。
func TestStopStateIntegrationSelfCallAndCallbackReentry(t *testing.T) {
	t.Run("task guarded ctx self call", func(t *testing.T) {
		p := newRound9Pool(t, 1)
		srv := newRound9RunningServerWithTask(t, p)
		var stopErr error
		if err := p.RunGuarded(context.Background(), func(taskCtx context.Context) error {
			stopErr = srv.Stop(taskCtx)
			return nil
		}); err != nil {
			t.Fatalf("RunGuarded: %v", err)
		}
		if !errors.Is(stopErr, pool.ErrReleaseFromTask) {
			t.Fatalf("self Stop err = %v, want ErrReleaseFromTask", stopErr)
		}
		if got := srv.lc().Load(); got != serverstate.StateRunning {
			t.Fatalf("self-call lifecycle = %v, want Running", got)
		}
		if srv.stopState.Attempts() != 0 || srv.stopState.Running() ||
			srv.stopState.LastErrorStage() != "" {
			t.Fatalf("self-call mutated StopState: att=%d run=%v stage=%q",
				srv.stopState.Attempts(), srv.stopState.Running(), srv.stopState.LastErrorStage())
		}
		snap := srv.stopState.Snapshot()
		for stage := serverstate.Stage(0); stage < serverstate.StageCount; stage++ {
			if snap.Progress.Done[stage] {
				t.Fatalf("self-call marked stage %s done", stage)
			}
		}
		if stopMetrics := srv.metrics.Snapshot(); stopMetrics.StopAttempts != 0 ||
			stopMetrics.StopTotalNanos != 0 || stopMetrics.StopStageNanos[serverstate.StageHeartbeat] != 0 {
			t.Fatalf("self-call mutated stop metrics: %+v", stopMetrics)
		}
		if st := srv.Stats(); st.State != serverStateRunning || st.StopAttempts != 0 ||
			st.StopLastErrorStage != "" || st.StopDurationNanos != 0 || st.StopHeartbeatNanos != 0 {
			t.Fatalf("self-call stats = %+v", st)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("normal Stop after self-call: %v", err)
		}
		if srv.stopState.Attempts() != 1 {
			t.Fatalf("normal Stop attempts = %d, want 1", srv.stopState.Attempts())
		}
	})

	t.Run("callback reentry", func(t *testing.T) {
		srv := covManualServer()
		var stopErr error
		if _, panicErr := srv.runServerCallbackErr("stop-reentry", func() error {
			stopErr = srv.Stop(context.Background())
			return nil
		}); panicErr != nil {
			t.Fatalf("callback panic = %v", panicErr)
		}
		if !errors.Is(stopErr, ErrStopFromCallback) {
			t.Fatalf("callback Stop err = %v, want ErrStopFromCallback", stopErr)
		}
		if got := srv.lc().Load(); got != serverstate.StateCreated {
			t.Fatalf("callback reentry lifecycle = %v, want Created", got)
		}
		if srv.stopState.Attempts() != 0 || srv.stopState.Running() {
			t.Fatalf("callback reentry mutated StopState: att=%d run=%v",
				srv.stopState.Attempts(), srv.stopState.Running())
		}
		if st := srv.Stats(); st.State != serverStateCreated || st.StopAttempts != 0 ||
			st.StopLastErrorStage != "" || st.StopDurationNanos != 0 {
			t.Fatalf("callback reentry stats = %+v", st)
		}
	})
}

// TestStopStateIntegrationLifecycleBindProjection 验证 state 兼容字段与 Lifecycle 共享存储。
func TestStopStateIntegrationLifecycleBindProjection(t *testing.T) {
	srv := &Server{state: serverStateRunning}
	if got := srv.lc().Load(); got != serverstate.StateRunning {
		t.Fatalf("bound lifecycle sees = %v, want Running", got)
	}
	atomic.StoreInt32(&srv.state, serverStateStopping)
	if got := srv.stateValue(); got != serverStateStopping {
		t.Fatalf("stateValue after direct store = %d, want stopping", got)
	}
	if err := srv.lc().FinishStop(); err != nil {
		t.Fatalf("FinishStop after direct store err = %v", err)
	}
	if got := atomic.LoadInt32(&srv.state); got != serverStateStopped {
		t.Fatalf("state projection after FinishStop = %d, want stopped", got)
	}
}
