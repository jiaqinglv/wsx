package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/broadcaststate"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

func TestRootClientOwnerHelperCoverage(t *testing.T) {
	var nilClient *Client
	if nilClient.GetID() != 0 || nilClient.TraceID() != "" || nilClient.SpanID() != "" || nilClient.TraceFlags() != 0 {
		t.Fatal("nil identity accessors mismatch")
	}
	if got := nilClient.identityFields(); got != (clientstate.IdentityFields{}) {
		t.Fatalf("nil identityFields = %+v", got)
	}
	if nilClient.getOrInitConnState() != nil {
		t.Fatal("nil getOrInitConnState should be nil")
	}
	nilClient.setInboundTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	nilClient.setIdentityLocation("127.0.0.1:1", "127.0.0.1:1", "/")
	nilClient.setIdentityFields(nil)
	c := &Client{ID: 5}
	c.setIdentityFields(nil)
	c.setIdentityLocation("127.0.0.1:2", "127.0.0.1:3", "/p")
	if c.GetID() != 5 || c.GetPath() != "/p" || c.GetRealRemoteAddr() != "127.0.0.1:3" || c.GetRemoteAddr() != "127.0.0.1:2" {
		t.Fatalf("identity location mismatch: %+v", c.Snapshot())
	}
	// 映射边界（未知状态与负数）。
	if got := clientStatusFromConn(clientstate.ConnStatus(-1)); got != NO_CONN {
		t.Fatalf("negative conn status = %v", got)
	}
	if got := clientStatusFromConn(clientstate.ConnStatus(50)); got != ClientStatus(51) {
		t.Fatalf("unknown conn status = %v", got)
	}
	if got := connStatusFromClient(ClientStatus(-3)); got != clientstate.ConnNoConn {
		t.Fatalf("negative client status = %v", got)
	}
	if got := connStatusFromClient(ClientStatus(0)); got != clientstate.ConnNoConn {
		t.Fatalf("zero client status = %v", got)
	}
}

func TestRootHeartbeatDeadlineRelConnectTimeFallback(t *testing.T) {
	srv := covManualServer()
	srv.config = &WSConfig{Addr: "x", HeartbeatTimeSeconds: 5, AuthTimeoutSeconds: 10}
	srv.cfg = srv.config
	c := &Client{ID: 91, ConnectTime: time.Unix(100, 0), rwMutex: newTestRWMutex()}
	c.connState = testClientConnState(CONNECTED, true, false, "")
	srv.initHeartbeatRuntimeState()
	if got := srv.heartbeatDeadlineRel(c, 0); got == 0 {
		t.Fatal("connectTime fallback deadlineRel should be computed")
	}
}

func newTestRWMutex() *sync.RWMutex { return new(sync.RWMutex) }

func TestRootAsyncOwnerCoverage(t *testing.T) {
	ctx := context.Background()
	// handleJobSpacePanic nil/empty/nil-value/started-wrapper 分支。
	var nilHub *spaceBroadcastHub
	nilHub.handleJobSpacePanic(nil, errors.New("x"))
	hEmpty := &spaceBroadcastHub{hub: broadcaststate.NewHub[*Space](broadcaststate.Config{QueueSize: 4})}
	hEmpty.handleJobSpacePanic(nil, errors.New("x"))
	sp := &Space{name: "owner-cov", spaceMutex: new(sync.RWMutex)}
	hEmpty.handleJobSpacePanic(sp, errors.New("x"))
	taskNilValue, _ := hEmpty.hub.SubmitWithValue(sp, 1, nil)
	hEmpty.handleJobSpacePanic(sp, errors.New("x"))
	if !taskNilValue.Started() {
		// not started yet -> skip branch
	}
	hEmpty.hub.Close()

	// submitSpaceBroadcast h.hub nil 分支：配置启用但已有空 hub。
	srv := asyncTestServer(t, nil)
	sp2 := asyncRegisterSpace(t, srv, "owner-cov-disabled")
	asyncJoinClient(t, srv, sp2, 1)
	srv.spaceBroadcastInitMu.Lock()
	srv.spaceBroadcast = &spaceBroadcastHub{cfg: normalizeSpaceBroadcastConfig(srv.configSnapshot())}
	srv.spaceBroadcastInitMu.Unlock()
	p := []byte("x")
	if _, err := srv.SendAllSpaceBytesAsync(ctx, "owner-cov-disabled", &p); !errors.Is(err, ErrSpaceBroadcastDisabled) {
		t.Fatalf("empty hub submit err = %v", err)
	}

	// ErrHubStopped 映射。
	srv2 := asyncTestServer(t, nil)
	sp3 := asyncRegisterSpace(t, srv2, "owner-cov-stopped")
	asyncJoinClient(t, srv2, sp3, 1)
	h2 := srv2.spaceBroadcastHubForUse()
	h2.hub.Close()
	if _, err := srv2.SendAllSpaceBytesAsync(ctx, "owner-cov-stopped", &p); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("hub stopped submit err = %v", err)
	}

	// detachSpace 中 nil Value 任务跳过分支 + tryRetireWorkers nil/未标记分支。
	h := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 1, queueSize: 8, queueBytes: 1024, maxSpaces: 4, maxErrorSamples: 4},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{QueueSize: 8, MaxSpaces: 4}),
	}
	var nilH *spaceBroadcastHub
	nilH.tryRetireWorkers()
	h.tryRetireWorkers()
	space := &Space{name: "detach-nil-value", spaceMutex: new(sync.RWMutex)}
	if _, err := h.hub.SubmitWithValue(space, 1, nil); err != nil {
		t.Fatal(err)
	}
	h.detachSpace(space)

	// runDispatchJob finishing/finished guard 分支。
	srv3 := asyncTestServer(t, nil)
	sp4 := asyncRegisterSpace(t, srv3, "owner-cov-dispatch")
	c4 := asyncJoinClient(t, srv3, sp4, 1)
	_ = c4
	h3 := srv3.spaceBroadcastHubForUse()
	finTask := newDirectTask(ctx, sp4)
	finTask.finishing = true
	finTask.hub = h3
	ht, err := h3.hub.SubmitWithValue(sp4, finTask.payloadBytes, finTask)
	if err != nil {
		t.Fatal(err)
	}
	finTask.hubTask = ht
	h3.runDispatchJob(sp4)
	if !ht.Finished() {
		t.Fatal("finishing task should be completed by dispatch")
	}

	// finishClaimed 第二 finished guard：在第一次检查后由 context Err 注入 finished。
	srv4 := asyncTestServer(t, nil)
	sp5 := asyncRegisterSpace(t, srv4, "owner-cov-finish")
	asyncJoinClient(t, srv4, sp5, 1)
	h4 := srv4.spaceBroadcastHubForUse()
	fin2 := newDirectTask(ctx, sp5)
	fin2.hub = h4
	ht2, err := h4.hub.SubmitWithValue(sp5, fin2.payloadBytes, fin2)
	if err != nil {
		t.Fatal(err)
	}
	fin2.hubTask = ht2
	fin2.ctx = &finishedOnErrContext{Context: ctx, task: fin2}
	h4.finishClaimed(fin2)

	// finishClaimed 将 stop/delete/cancel/authUnsupported 同步到 Hub 统计。
	srv5 := asyncTestServer(t, nil)
	sp6 := asyncRegisterSpace(t, srv5, "owner-cov-flags")
	asyncJoinClient(t, srv5, sp6, 1)
	h5 := srv5.spaceBroadcastHubForUse()
	flagTask := newDirectTask(ctx, sp6)
	flagTask.hub = h5
	ht3, err := h5.hub.SubmitWithValue(sp6, flagTask.payloadBytes, flagTask)
	if err != nil {
		t.Fatal(err)
	}
	flagTask.hubTask = ht3
	flagTask.stopRequested.Store(true)
	flagTask.deleteRequested.Store(true)
	flagTask.cancelRequested.Store(true)
	flagTask.authUnsupported.Store(true)
	h5.finishClaimed(flagTask)
	if st := h5.hub.Stats(); st.Deleted != 1 {
		t.Fatalf("flagged task hub stats = %+v", st)
	}
}

// finishedOnErrContext 在 snapshotContextErr 期间并发标记任务 finished，覆盖 finishClaimed 二次检查。
type finishedOnErrContext struct {
	context.Context
	task *BroadcastTask
	done atomic.Bool
}

func (c *finishedOnErrContext) Err() error {
	if c.done.CompareAndSwap(false, true) {
		c.task.mu.Lock()
		c.task.finished = true
		c.task.mu.Unlock()
	}
	return nil
}

func TestRootSpaceBroadcastAsyncNilHubValue(t *testing.T) {
	// 覆盖 detachSpace 的 handle(nil task) 与 handleJobSpacePanic started nil-value 分支。
	h := &spaceBroadcastHub{hub: broadcaststate.NewHub[*Space](broadcaststate.Config{QueueSize: 4, MaxSpaces: 2})}
	sp := &Space{name: "nil-value-space", spaceMutex: new(sync.RWMutex)}
	if _, err := h.hub.SubmitWithValue(sp, 1, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.hub.Next(sp); !ok {
		t.Fatal("Next nil-value task failed")
	}
	h.handleJobSpacePanic(sp, errors.New("panic"))
	h.hub.Close()
	_ = websocket.BinaryMessage
}

func TestRootJobSpacePanicStartedWrapper(t *testing.T) {
	h := &spaceBroadcastHub{
		cfg: spaceBroadcastConfig{workers: 1, queueSize: 4, queueBytes: 1024, maxSpaces: 2, maxErrorSamples: 4},
		hub: broadcaststate.NewHub[*Space](broadcaststate.Config{QueueSize: 4, MaxSpaces: 2}),
	}
	sp := &Space{name: "panic-started", spaceMutex: new(sync.RWMutex)}
	bt := newDirectTask(context.Background(), sp)
	bt.hub = h
	ht, err := h.hub.SubmitWithValue(sp, bt.payloadBytes, bt)
	if err != nil {
		t.Fatal(err)
	}
	bt.hubTask = ht
	if _, ok := h.hub.Next(sp); !ok {
		t.Fatal("Next failed")
	}
	h.handleJobPanic(broadcastJob{space: sp}, errors.New("space panic"))
	if _, err := bt.Wait(context.Background()); err == nil {
		t.Fatal("space panic outcome should carry error")
	}
}
