package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

type coverageStepErrCtx struct {
	calls atomic.Int32
}

func (c *coverageStepErrCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *coverageStepErrCtx) Done() <-chan struct{}       { return nil }
func (c *coverageStepErrCtx) Err() error {
	if c.calls.Add(1) <= 1 {
		return nil
	}
	return context.Canceled
}
func (c *coverageStepErrCtx) Value(any) any { return nil }

func setupClientEnvWithServer(t *testing.T, ctx context.Context, srvAddr string, clientCtx context.Context) (*env, error) {
	t.Helper()
	wsCfg := &ws.WSConfig{HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto"}
	return setupClientEnv(clientCtx, wsCfg, "ws://"+srvAddr+"/", false, nil, nil, testLoadLogger()), nil
}

func writeCoverageConfig(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCoverageDialClientHooksCallbacksAndSetupErrors(t *testing.T) {
	addr := freeTCPAddr(t)
	wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 1, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
	ctx := context.Background()
	e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "all")
	if err != nil {
		t.Fatalf("setupEnv: %v", err)
	}
	defer stopEnvServer(e)

	oldStart := startLoadClientFn
	startLoadClientFn = func(c *connect.ClientConnect) error { return errors.New("start boom") }
	if _, err := e.dialClient(ctx, 5001, false); err == nil {
		t.Fatal("dialClient start error not returned")
	}
	startLoadClientFn = oldStart

	oldSendAuth := sendAuthDataFn
	sendAuthDataFn = func(c *connect.ClientConnect, data *[]byte) error { return errors.New("auth send boom") }
	if _, err := e.dialClient(ctx, 5002, false); err == nil {
		t.Fatal("dialClient send auth error not returned")
	}
	sendAuthDataFn = oldSendAuth
	if e.ctr.authSendErrors.Load() == 0 {
		t.Fatal("authSendErrors not incremented")
	}

	clients, failed := e.dialMany(5003, 1, 1, nil)
	if failed != 0 || len(clients) != 1 {
		t.Fatalf("dialMany after hooks = %d,%d", len(clients), failed)
	}
	if clients[0].OnError != nil {
		clients[0].OnError(0, errors.New("callback boom"))
	}
	if e.ctr.callbackErrors.Load() == 0 {
		t.Fatal("OnError callback not invoked")
	}
	_ = closeClients(clients, 1)

	// setupEnv error branches: invalid config and canceled context.
	if _, err := setupEnv(ctx, &ws.WSConfig{}, "ws://bad/", false, nil, nil, testLoadLogger(), "all"); err == nil {
		t.Fatal("setupEnv invalid config should fail")
	}
	oldJoin := joinRoomFn
	joinRoomFn = func(s *ws.Server, room *ws.Space) error { return errors.New("join boom") }
	joinAddr := freeTCPAddr(t)
	if _, err := setupEnv(ctx, &ws.WSConfig{Addr: joinAddr, ProtocolVersion: "v1"}, "ws://"+joinAddr+"/", false, nil, nil, testLoadLogger(), "all"); err == nil {
		joinRoomFn = oldJoin
		t.Fatal("setupEnv join error should fail")
	}
	joinRoomFn = oldJoin
	busyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	busyAddr := busyLn.Addr().String()
	if e2, err := setupEnv(ctx, &ws.WSConfig{Addr: busyAddr, ProtocolVersion: "v1"}, "ws://"+busyAddr+"/", false, nil, nil, testLoadLogger(), "all"); err == nil {
		stopEnvServer(e2)
		_ = busyLn.Close()
		t.Fatal("setupEnv busy address should fail")
	}
	_ = busyLn.Close()

	// setupClientEnv heartbeat clamp branch.
	ce := setupClientEnv(ctx, &ws.WSConfig{HeartbeatTimeSeconds: 1}, "ws://"+addr+"/", false, nil, nil, testLoadLogger())
	if ce.heartbeat != time.Second {
		t.Fatalf("client heartbeat clamp = %v", ce.heartbeat)
	}
	// dialMany limiter creation and limiter wait error via stateful context.
	ce.dialRate = 1
	ce.connURL = "ws://127.0.0.1:1/"
	ce.ctx = &coverageStepErrCtx{}
	if out, failed := ce.dialMany(5100, 1, 1, nil); failed != 1 || len(out) != 0 {
		t.Fatalf("limiter error dialMany = %d,%d", len(out), failed)
	}
}

func TestCoverageOnAuthAndOnBinaryCallbackBranches(t *testing.T) {
	addr := freeTCPAddr(t)
	wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
	ctx := context.Background()
	e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "server")
	if err != nil {
		t.Fatalf("setupEnv: %v", err)
	}
	defer stopEnvServer(e)
	clients, failed := e.dialMany(5200, 1, 1, nil)
	if failed != 0 || len(clients) != 1 {
		t.Fatalf("dialMany = %d,%d", len(clients), failed)
	}
	if timedOut := e.waitAuth(1, 2*time.Second); timedOut {
		t.Fatal("auth timed out")
	}
	ids := e.srv.GetSpaceClientsId(roomName)
	if len(ids) == 0 {
		t.Fatal("no server client in room")
	}
	raw := e.srv.GetClientWithId(ids[0])
	if raw == nil {
		t.Fatal("raw server client not found")
	}
	validAuth, _ := json.Marshal(ws.ClientAuthMessage{ClientType: ws.PC_WEB, ID: raw.ID, Timestamp: time.Now().Unix(), Token: tokenValue})
	wrongAuth, _ := json.Marshal(ws.ClientAuthMessage{ClientType: ws.PC_WEB, ID: raw.ID, Timestamp: time.Now().Unix(), Token: "wrong"})
	if err := e.srv.OnAuth(raw, nil); err == nil {
		t.Fatal("nil auth data should fail")
	}
	badAuth := []byte("bad")
	if err := e.srv.OnAuth(raw, &badAuth); err == nil {
		t.Fatal("bad auth data should fail")
	}
	if err := e.srv.OnAuth(raw, &wrongAuth); err == nil {
		t.Fatal("wrong token auth should fail")
	}
	fake := &ws.Client{}
	if err := e.srv.OnAuth(fake, &validAuth); err == nil {
		t.Fatal("fake client join should fail")
	}
	_ = raw.ExitSpace(roomName)
	oldSendClient := sendClientFn
	sendClientFn = func(s *ws.Server, space string, id int64, typ ws.ClientMessageType, data any) error {
		return errors.New("send client boom")
	}
	if err := e.srv.OnAuth(raw, &validAuth); err == nil {
		t.Fatal("send auth ack error should be returned")
	}
	message := []byte("hello")
	if err := e.srv.OnBinaryMessage(uint32(echoType), raw, &message); err != nil {
		t.Fatalf("OnBinaryMessage send error returned %v", err)
	}
	sendClientFn = oldSendClient
	if e.ctr.serverAuthErr.Load() == 0 || e.ctr.serverEchoErr.Load() == 0 {
		t.Fatalf("callback error counters auth=%d echo=%d", e.ctr.serverAuthErr.Load(), e.ctr.serverEchoErr.Load())
	}
	if err := e.srv.OnBinaryMessage(0, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := e.srv.OnBinaryMessage(0, raw, nil); err != nil {
		t.Fatal(err)
	}
	nonEcho := []byte("x")
	if err := e.srv.OnBinaryMessage(0, raw, &nonEcho); err != nil {
		t.Fatal(err)
	}
	_ = closeClients(clients, 1)
}

func TestCoverageBroadcastOnceBranches(t *testing.T) {
	baseEnv := func() *env {
		return &env{
			ctx:                  context.Background(),
			role:                 "all",
			cfg:                  &ws.WSConfig{},
			ctr:                  &counters{},
			lat:                  &latencyStore{},
			bcastLat:             &latencyStore{},
			slowGate:             &slowConsumerGate{},
			broadcastPayloadSize: echoPayloadLen,
		}
	}
	oldSync, oldAsync, oldWait := sendAllSpaceFn, sendAllSpaceAsyncFn, waitBroadcastTaskFn
	defer func() {
		sendAllSpaceFn, sendAllSpaceAsyncFn, waitBroadcastTaskFn = oldSync, oldAsync, oldWait
	}()

	// sync success with slow > connected clamp.
	e := baseEnv()
	e.connected.Store(0)
	e.slowConnected.Store(1)
	called := false
	sendAllSpaceFn = func(s *ws.Server, space string, typ ws.ClientMessageType, data any) []error {
		called = true
		return nil
	}
	e.broadcastOnce()
	if !called || e.ctr.bcastSubmitted.Load() != 1 || e.ctr.bcastExpected.Load() != 0 {
		t.Fatalf("sync broadcast state called=%v submitted=%d expected=%d", called, e.ctr.bcastSubmitted.Load(), e.ctr.bcastExpected.Load())
	}
	// sync error branch.
	sendAllSpaceFn = func(s *ws.Server, space string, typ ws.ClientMessageType, data any) []error {
		return []error{errors.New("sync boom")}
	}
	e.broadcastOnce()
	if e.ctr.bcastErrors.Load() != 1 {
		t.Fatalf("sync broadcast errors = %d", e.ctr.bcastErrors.Load())
	}

	// async submit error, wait error, failed result.
	e2 := baseEnv()
	e2.cfg.SpaceBroadcastAsyncEnabled = true
	sendAllSpaceAsyncFn = func(s *ws.Server, ctx context.Context, space string, typ ws.ClientMessageType, data any) (*ws.BroadcastTask, error) {
		return nil, errors.New("async submit boom")
	}
	e2.broadcastOnce()
	if e2.ctr.bcastErrors.Load() != 1 || e2.ctr.bcastSubmitted.Load() != 0 {
		t.Fatalf("async submit error state errors=%d submitted=%d", e2.ctr.bcastErrors.Load(), e2.ctr.bcastSubmitted.Load())
	}
	sendAllSpaceAsyncFn = func(s *ws.Server, ctx context.Context, space string, typ ws.ClientMessageType, data any) (*ws.BroadcastTask, error) {
		return nil, nil
	}
	waitBroadcastTaskFn = func(t *ws.BroadcastTask, ctx context.Context) (*ws.BroadcastResult, error) {
		return nil, errors.New("wait boom")
	}
	e2.broadcastOnce()
	if e2.ctr.bcastErrors.Load() != 2 || e2.ctr.bcastSubmitted.Load() != 1 {
		t.Fatalf("async wait error state errors=%d submitted=%d", e2.ctr.bcastErrors.Load(), e2.ctr.bcastSubmitted.Load())
	}
	waitBroadcastTaskFn = func(t *ws.BroadcastTask, ctx context.Context) (*ws.BroadcastResult, error) {
		return &ws.BroadcastResult{Failed: 2}, nil
	}
	e2.broadcastOnce()
	if e2.ctr.bcastErrors.Load() != 4 {
		t.Fatalf("async failed result errors = %d", e2.ctr.bcastErrors.Load())
	}
}

func TestCoverageStageStatusAndDrainHelper(t *testing.T) {
	cfg := &config{maxGoroutines: 100, slowConsumerMode: "none"}
	cases := []struct {
		name           string
		authIncomplete bool
		settleOK       bool
		newCount       int
		dialErrs       int
		snap           trafficSnapshot
		fastClients    int
		echoComplete   float64
		bcastComplete  float64
		rssPeakKB      uint64
		gorPeak        uint64
		wantStatus     string
		wantReason     string
	}{
		{"auth", true, true, 0, 0, trafficSnapshot{}, 0, 100, 100, 0, 0, "aborted", "connect_or_auth"},
		{"settle", false, false, 0, 0, trafficSnapshot{}, 0, 100, 100, 0, 0, "fail", "broadcast_settle_timeout"},
		{"ramp", false, true, 1, 1, trafficSnapshot{}, 0, 100, 100, 0, 0, "fail", "ramp_errors"},
		{"echoerr", false, true, 0, 0, trafficSnapshot{echoSent: 100, sendErrors: 6}, 0, 100, 100, 0, 0, "fail", "echo_errors"},
		{"echocomp", false, true, 0, 0, trafficSnapshot{echoSent: 100, echoRecv: 90}, 0, 90, 100, 0, 0, "fail", "echo_completeness"},
		{"bcastcomp", false, true, 0, 0, trafficSnapshot{bcastExpected: 100, bcastRecv: 90}, 1, 100, 90, 0, 0, "fail", "broadcast_completeness"},
		{"bcastmissing", false, true, 0, 0, trafficSnapshot{}, 1, 100, 100, 0, 0, "fail", "broadcast_missing"},
		{"bcasterr", false, true, 0, 0, trafficSnapshot{bcastExpected: 1, bcastRecv: 1, bcastErrors: 1}, 0, 100, 100, 0, 0, "fail", "broadcast_errors"},
		{"rss", false, true, 0, 0, trafficSnapshot{}, 0, 100, 100, 12*1024*1024 + 1, 0, "aborted", "rss_limit"},
		{"goroutines", false, true, 0, 0, trafficSnapshot{}, 0, 100, 100, 0, 101, "aborted", "goroutine_limit"},
		{"pass", false, true, 0, 0, trafficSnapshot{}, 0, 100, 100, 0, 50, "pass", ""},
	}
	for _, tc := range cases {
		status, reason := evaluateStageStatus(cfg, tc.authIncomplete, tc.settleOK, tc.newCount, tc.dialErrs, tc.snap, tc.fastClients, tc.echoComplete, tc.bcastComplete, tc.rssPeakKB, tc.gorPeak)
		if status != tc.wantStatus || reason != tc.wantReason {
			t.Errorf("%s: status/reason = %q/%q, want %q/%q", tc.name, status, reason, tc.wantStatus, tc.wantReason)
		}
	}

	e := &env{ctr: &counters{}}
	e.ctr.bcastMinWin.Store(1)
	e.ctr.bcastMaxWin.Store(1)
	start := time.Now()
	e.waitBroadcastDrain(1, 12*time.Millisecond)
	if time.Since(start) < 5*time.Millisecond {
		t.Fatalf("waitBroadcastDrain returned too quickly: %v", time.Since(start))
	}
	e.waitBroadcastDrain(0, time.Second)
}

func TestCoverageRunLoadAndRampOutputErrorsAndEdges(t *testing.T) {
	ctx := context.Background()
	logger := testLoadLogger()
	emptyCfg := &config{
		role: "client", profile: "performance", configPath: "cfg", mode: "load",
		clients: 0, duration: time.Millisecond, rate: 1, broadcastInterval: time.Second,
		rampWorkers: 1, maxGoroutines: 10000,
		echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
	}
	// runLoad flush error with zero clients.
	ce := setupClientEnv(ctx, &ws.WSConfig{}, "ws://127.0.0.1:1/", false, nil, nil, logger)
	cfg := *emptyCfg
	cfg.outPath = filepath.Join(t.TempDir(), "missing", "out.txt")
	if code := runLoad(ctx, &cfg, ce, "addr", "ws"); code != 1 {
		t.Fatalf("runLoad flush error code=%d", code)
	}
	// runLoad JSON error via marshal stub.
	ce2 := setupClientEnv(ctx, &ws.WSConfig{}, "ws://127.0.0.1:1/", false, nil, nil, logger)
	cfg2 := *emptyCfg
	cfg2.outPath = filepath.Join(t.TempDir(), "out.json")
	oldMarshal := marshalIndentJSON
	marshalIndentJSON = func(v any, prefix, indent string) ([]byte, error) { return nil, errors.New("marshal boom") }
	code := runLoad(ctx, &cfg2, ce2, "addr", "ws")
	marshalIndentJSON = oldMarshal
	if code != 1 {
		t.Fatalf("runLoad json error code=%d", code)
	}
	// runLoad canceled context covers ctx.Done select and failed return.
	addr := freeTCPAddr(t)
	wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 11, ProtocolVersion: "v1"}
	envCanceled, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, logger, "all")
	if err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	envCanceled.ctx = cctx
	cfg3 := &config{
		role: "all", profile: "performance", configPath: "cfg", mode: "load",
		clients: 1, duration: time.Hour, rate: 1, broadcastInterval: time.Second,
		rampWorkers: 1, maxGoroutines: 10000, outPath: filepath.Join(t.TempDir(), "out.txt"),
		echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
	}
	if code := runLoad(cctx, cfg3, envCanceled, addr, "ws"); code != 1 {
		t.Fatalf("runLoad canceled code=%d", code)
	}

	// runLoad interval clamp branch.
	clampAddr := freeTCPAddr(t)
	clampEnv, err := setupEnv(ctx, &ws.WSConfig{Addr: clampAddr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}, "ws://"+clampAddr+"/", false, nil, nil, logger, "all")
	if err != nil {
		t.Fatal(err)
	}
	clampCfg := &config{
		role: "all", profile: "performance", configPath: "cfg", mode: "load",
		clients: 1, duration: 2 * time.Millisecond, rate: math.MaxInt64, broadcastInterval: time.Hour,
		rampWorkers: 1, maxGoroutines: 10000, echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		outPath: filepath.Join(t.TempDir(), "clamp.txt"),
	}
	_ = runLoad(ctx, clampCfg, clampEnv, clampAddr, "ws")
}

func TestCoverageRunRampEdges(t *testing.T) {
	ctx := context.Background()
	logger := testLoadLogger()
	// Ramp flush and JSON errors (empty stages).
	for _, tc := range []struct {
		name    string
		outPath func(t *testing.T) string
		stub    bool
	}{
		{"flush-error", func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing", "out.txt") }, false},
		{"json-error", func(t *testing.T) string { return filepath.Join(t.TempDir(), "out.json") }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := freeTCPAddr(t)
			wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
			e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, logger, "all")
			if err != nil {
				t.Fatal(err)
			}
			cfg := &config{role: "all", profile: "performance", configPath: "cfg", mode: "ramp", rampWorkers: 1, maxGoroutines: 10000, broadcastInterval: time.Second, hold: time.Millisecond, sendInterval: time.Millisecond, outPath: tc.outPath(t)}
			var oldMarshal func(any, string, string) ([]byte, error)
			if tc.stub {
				oldMarshal = marshalIndentJSON
				marshalIndentJSON = func(v any, prefix, indent string) ([]byte, error) { return nil, errors.New("marshal boom") }
				defer func() { marshalIndentJSON = oldMarshal }()
			}
			if code := runRamp(ctx, cfg, e, addr, "ws"); code != 1 {
				t.Fatalf("runRamp %s code=%d", tc.name, code)
			}
		})
	}

	// Ramp goroutine_limit abort + STAGE_REASON + failed return + newCount<0 stage.
	addr := freeTCPAddr(t)
	wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
	e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, logger, "all")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config{
		role: "all", profile: "performance", configPath: "cfg", mode: "ramp",
		stages: []int{2, 1}, stagesRaw: "2,1", hold: 30 * time.Millisecond,
		sendInterval: 20 * time.Millisecond, broadcastInterval: 20 * time.Millisecond,
		rampWorkers: 2, maxGoroutines: 1, echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		outPath: filepath.Join(t.TempDir(), "out.txt"),
	}
	if code := runRamp(ctx, cfg, e, addr, "ws"); code != 1 {
		t.Fatalf("runRamp goroutine limit code=%d", code)
	}

	// Ramp ctx.Done during hold and newCount<0 branch.
	addr2 := freeTCPAddr(t)
	wsCfg2 := &ws.WSConfig{Addr: addr2, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
	e2, err := setupEnv(ctx, wsCfg2, "ws://"+addr2+"/", false, nil, nil, logger, "all")
	if err != nil {
		t.Fatal(err)
	}
	holdCtx, cancel := context.WithCancel(ctx)
	go func() {
		time.Sleep(40 * time.Millisecond)
		cancel()
	}()
	cfg2 := &config{
		role: "all", profile: "performance", configPath: "cfg", mode: "ramp",
		stages: []int{1, 1}, stagesRaw: "1,1", hold: time.Second,
		sendInterval: 20 * time.Millisecond, broadcastInterval: 20 * time.Millisecond,
		rampWorkers: 1, maxGoroutines: 10000, echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		outPath: filepath.Join(t.TempDir(), "out.txt"),
	}
	_ = runRamp(holdCtx, cfg2, e2, addr2, "ws")
}

func TestCoverageRunServerOutputAndStopErrors(t *testing.T) {
	ctx := context.Background()
	logger := testLoadLogger()
	// flush error
	addr := freeTCPAddr(t)
	e, err := setupEnv(ctx, &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, ProtocolVersion: "v1"}, "ws://"+addr+"/", false, nil, nil, logger, "server")
	if err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	cfg := &config{role: "server", profile: "performance", configPath: "cfg", broadcastInterval: 10 * time.Millisecond, outPath: filepath.Join(t.TempDir(), "missing", "out.txt")}
	if code := runServer(cctx, cfg, e, addr, "ws"); code != 1 {
		t.Fatalf("runServer flush error code=%d", code)
	}
	// json error
	addr2 := freeTCPAddr(t)
	e2, err := setupEnv(ctx, &ws.WSConfig{Addr: addr2, HeartbeatTimeSeconds: 30, ProtocolVersion: "v1"}, "ws://"+addr2+"/", false, nil, nil, logger, "server")
	if err != nil {
		t.Fatal(err)
	}
	cfg2 := &config{role: "server", profile: "performance", configPath: "cfg", broadcastInterval: 10 * time.Millisecond, outPath: filepath.Join(t.TempDir(), "out.json")}
	oldMarshal := marshalIndentJSON
	marshalIndentJSON = func(v any, prefix, indent string) ([]byte, error) { return nil, errors.New("marshal boom") }
	code := runServer(cctx, cfg2, e2, addr2, "ws")
	marshalIndentJSON = oldMarshal
	if code != 1 {
		t.Fatalf("runServer json error code=%d", code)
	}
	// stop error via hook
	addr3 := freeTCPAddr(t)
	e3, err := setupEnv(ctx, &ws.WSConfig{Addr: addr3, HeartbeatTimeSeconds: 30, ProtocolVersion: "v1"}, "ws://"+addr3+"/", false, nil, nil, logger, "server")
	if err != nil {
		t.Fatal(err)
	}
	oldStop := stopServerFn
	stopServerFn = func(s *ws.Server, ctx context.Context) error { return errors.New("stop boom") }
	cfg3 := &config{role: "server", profile: "performance", configPath: "cfg", broadcastInterval: 10 * time.Millisecond, outPath: filepath.Join(t.TempDir(), "out.txt")}
	code = runServer(cctx, cfg3, e3, addr3, "ws")
	stopServerFn = oldStop
	if code != 1 {
		t.Fatalf("runServer stop error code=%d", code)
	}
}

func TestCoverageRunCommandErrorBranchesAndModes(t *testing.T) {
	ctx := context.Background()
	logger := testLoadLogger()
	// Invalid config address: client resolve error and server dialTarget error.
	badCfg := writeCoverageConfig(t, `{"addr":"bad"}`)
	if code := run(ctx, []string{"-role", "client", "-config", badCfg, "-clients", "1", "-duration", "1ms", "-rate", "1"}); code != 2 {
		t.Fatalf("client resolve error code=%d", code)
	}
	if code := run(ctx, []string{"-role", "server", "-config", badCfg}); code != 2 {
		t.Fatalf("server dialTarget error code=%d", code)
	}
	// require_tls client and server errors.
	requireTLSCfg := writeCoverageConfig(t, `{"addr":"127.0.0.1:18080","require_tls":true}`)
	if code := run(ctx, []string{"-role", "client", "-server-url", "ws://127.0.0.1:18080/", "-config", requireTLSCfg, "-clients", "1", "-duration", "1ms", "-rate", "1"}); code != 2 {
		t.Fatalf("client require_tls code=%d", code)
	}
	noRequireTLSCfg := writeCoverageConfig(t, `{"addr":"127.0.0.1:18080","require_tls":false}`)
	if code := run(ctx, []string{"-role", "client", "-server-url", "wss://127.0.0.1:18080/", "-config", noRequireTLSCfg, "-clients", "1", "-duration", "1ms", "-rate", "1"}); code != 2 {
		t.Fatalf("client wss missing cert code=%d", code)
	}
	if code := run(ctx, []string{"-role", "server", "-config", requireTLSCfg}); code != 2 {
		t.Fatalf("server require_tls code=%d", code)
	}
	// buildClientTLSConfig error and cpuprofile error.
	perfCfg := "../../example/config.performance.json"
	addr := freeTCPAddr(t)
	if code := run(ctx, []string{"-role", "server", "-config", perfCfg, "-listen", addr, "-cert", filepath.Join(t.TempDir(), "missing-cert.pem"), "-key", filepath.Join(t.TempDir(), "missing-key.pem"), "-server-duration", "10ms"}); code != 1 {
		t.Fatalf("missing cert code=%d", code)
	}
	if code := run(ctx, []string{"-role", "server", "-config", perfCfg, "-listen", addr, "-cpuprofile", t.TempDir(), "-server-duration", "10ms"}); code != 1 {
		t.Fatalf("cpuprofile error code=%d", code)
	}
	// setupEnv error via occupied listen address.
	busyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	busyAddr := busyLn.Addr().String()
	if code := run(ctx, []string{"-role", "server", "-config", perfCfg, "-listen", busyAddr, "-server-duration", "10ms"}); code != 1 {
		_ = busyLn.Close()
		t.Fatalf("setup server error code=%d", code)
	}
	_ = busyLn.Close()

	// Security profile with cert/key and role server (TLS wss mode).
	certPEM, keyPEM := makeTestCertKeyPEM(t)
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, certPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	secAddr := freeTCPAddr(t)
	if code := run(ctx, []string{
		"-profile", "security",
		"-config", "../../example/config.security.json",
		"-role", "server",
		"-cert", certPath,
		"-key", keyPath,
		"-listen", secAddr,
		"-server-duration", "20ms",
		"-stats-interval", "0",
		"-broadcast-interval", "10ms",
		"-out", filepath.Join(dir, "sec.txt"),
	}); code != 0 {
		t.Fatalf("security TLS run code=%d", code)
	}

	// Role all load and ramp via run command with minimal config.
	minCfg := writeCoverageConfig(t, `{"addr":"127.0.0.1:0"}`)
	allAddr := freeTCPAddr(t)
	if code := run(ctx, []string{
		"-role", "all",
		"-config", minCfg,
		"-listen", allAddr,
		"-mode", "load",
		"-clients", "1",
		"-duration", "120ms",
		"-rate", "10",
		"-broadcast-interval", "20ms",
		"-stagger-echo=false",
		"-out", filepath.Join(dir, "all-load.txt"),
	}); code != 0 {
		t.Fatalf("all load run code=%d", code)
	}
	allRampAddr := freeTCPAddr(t)
	if code := run(ctx, []string{
		"-role", "all",
		"-config", minCfg,
		"-listen", allRampAddr,
		"-mode", "ramp",
		"-stages", "1",
		"-hold", "60ms",
		"-send-interval", "20ms",
		"-broadcast-interval", "20ms",
		"-stagger-echo=false",
		"-out", filepath.Join(dir, "all-ramp.txt"),
	}); code != 0 {
		t.Fatalf("all ramp run code=%d", code)
	}

	// Client ramp via command against local role=server env with broadcasts.
	srvAddr := freeTCPAddr(t)
	srvEnv, err := setupEnv(ctx, &ws.WSConfig{Addr: srvAddr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto"}, "ws://"+srvAddr+"/", false, nil, nil, logger, "server")
	if err != nil {
		t.Fatal(err)
	}
	bcastStop := make(chan struct{})
	var bwg sync.WaitGroup
	bwg.Add(1)
	go srvEnv.broadcastLoop(bcastStop, &bwg, 20*time.Millisecond)
	defer func() {
		close(bcastStop)
		bwg.Wait()
		stopEnvServer(srvEnv)
	}()
	clientCfg := writeCoverageConfig(t, `{"addr":"127.0.0.1:0"}`)
	if code := run(ctx, []string{
		"-role", "client",
		"-server-url", "ws://" + srvAddr + "/",
		"-config", clientCfg,
		"-mode", "ramp",
		"-stages", "1",
		"-hold", "80ms",
		"-send-interval", "20ms",
		"-broadcast-interval", "20ms",
		"-broadcast-settle-timeout", "200ms",
		"-stagger-echo=false",
		"-out", filepath.Join(dir, "client-ramp.txt"),
	}); code != 0 {
		t.Fatalf("client ramp run code=%d", code)
	}

	// Client ramp all-slow fast=0 branch and settle timeout failure branch.
	slowCtx := ctx
	slowEnv, err := setupClientEnvWithServer(t, ctx, srvAddr, slowCtx)
	if err != nil {
		t.Fatal(err)
	}
	slowEnv.slowMode = "stall"
	slowEnv.slowRatio = 1
	slowCfg := &config{
		role: "client", profile: "performance", configPath: "cfg", mode: "ramp",
		stages: []int{1}, stagesRaw: "1", hold: 50 * time.Millisecond,
		sendInterval: 10 * time.Millisecond, broadcastInterval: 20 * time.Millisecond,
		broadcastSettleTimeout: 50 * time.Millisecond, rampWorkers: 1,
		maxGoroutines: 10000, slowConsumerMode: "stall", slowConsumerRatio: 1, slowConsumerDelay: time.Millisecond,
		echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		outPath: filepath.Join(dir, "client-slow-ramp.txt"),
	}
	if code := runRamp(ctx, slowCfg, slowEnv, srvAddr, "ws"); code != 0 {
		t.Fatalf("client slow ramp code=%d", code)
	}

	// client settle timeout failure.
	timeoutEnv, err := setupClientEnvWithServer(t, ctx, srvAddr, ctx)
	if err != nil {
		t.Fatal(err)
	}
	timeoutCfg := &config{
		role: "client", profile: "performance", configPath: "cfg", mode: "ramp",
		stages: []int{1}, stagesRaw: "1", hold: 30 * time.Millisecond,
		sendInterval: 10 * time.Millisecond, broadcastInterval: 20 * time.Millisecond,
		broadcastSettleTimeout: 20 * time.Millisecond, rampWorkers: 1,
		maxGoroutines: 10000, echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		outPath: filepath.Join(dir, "client-timeout-ramp.txt"),
	}
	// Stop broadcasting for this env by using a server without broadcast loop: cancel settle by timeout.
	// No broadcasts are sent to this client env's counters window because start settles on newer seq only;
	// server loop still sends seq numbers, so force timeout with zero timeout instead.
	timeoutCfg.broadcastSettleTimeout = time.Nanosecond
	if code := runRamp(ctx, timeoutCfg, timeoutEnv, srvAddr, "ws"); code != 1 {
		t.Fatalf("client timeout ramp code=%d", code)
	}
}
