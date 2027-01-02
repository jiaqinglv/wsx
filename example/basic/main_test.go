package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

func basicTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func writeBasicConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"id":1,"addr":"127.0.0.1:0"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBasicHandlers(t *testing.T) {
	h := &basicHandlers{logger: basicTestLogger()}
	c := ws.NewWebSocketClient(1, "n", "/", ws.PC_WEB, nil, nil)
	if err := h.onAuth(c, nil); err == nil {
		t.Fatal("nil auth should error")
	}
	bad := []byte("bad-json")
	if err := h.onAuth(c, &bad); err == nil {
		t.Fatal("invalid auth JSON should error")
	}
	wrong := []byte(`{"token":"bad"}`)
	if err := h.onAuth(c, &wrong); err == nil {
		t.Fatal("wrong token should error")
	}
	good := []byte(`{"token":"demo-token"}`)
	if err := h.onAuth(c, &good); err != nil {
		t.Fatalf("valid auth error = %v", err)
	}
	if !c.IsAuthenticated() {
		t.Fatal("client should be authenticated")
	}
	if c.GetName() != "demo-client" {
		t.Fatalf("client name = %q, want demo-client", c.GetName())
	}
	// 关闭客户端触发 SendData 失败，覆盖 Warn 分支。
	closed := ws.NewWebSocketClient(2, "n2", "/", ws.PC_WEB, nil, nil)
	_ = closed.Close()
	if err := h.onAuth(closed, &good); err != nil {
		t.Fatalf("valid auth on closed client error = %v", err)
	}
	payload := []byte("bin")
	if err := h.onBinary(100, c, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.onBinary(100, c, &payload); err != nil {
		t.Fatal(err)
	}
	if err := h.onText(c, "news", &payload); err != nil {
		t.Fatal(err)
	}
	if err := h.onSystem(c, "news", &payload); err != nil {
		t.Fatal(err)
	}
	if err := h.onClosed(c); err != nil {
		t.Fatal(err)
	}
	if err := h.onConnect(&http.Request{}, c); err != nil {
		t.Fatal(err)
	}
}

func TestBasicRunErrorBranches(t *testing.T) {
	ctx := context.Background()
	if code := runWithDeps(ctx, []string{"-bad-flag"}, defaultBasicDeps()); code != 1 {
		t.Fatalf("parse error code = %d", code)
	}

	deps := defaultBasicDeps()
	deps.loadConfig = func(string) (*ws.WSConfig, error) { return nil, errors.New("load fail") }
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("load error code = %d", code)
	}

	deps = defaultBasicDeps()
	deps.loadConfig = func(string) (*ws.WSConfig, error) { return &ws.WSConfig{}, nil }
	deps.newServer = func(context.Context, *ws.WSConfig, *slog.Logger, ws.ServerOption, ws.OnConnectHandle) (*ws.Server, error) {
		return nil, errors.New("new server fail")
	}
	if code := runWithDeps(ctx, nil, deps); code != 1 {
		t.Fatalf("newServer error code = %d", code)
	}

	// Start 错误：返回一个已经停止的服务器。
	cfgPath := writeBasicConfig(t)
	deps = defaultBasicDeps()
	deps.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		_ = srv.Stop(context.Background())
		return srv, nil
	}
	if code := runWithDeps(ctx, []string{"-config", cfgPath}, deps); code != 1 {
		t.Fatalf("start error code = %d", code)
	}
}

func TestBasicRunSuccessAndStopError(t *testing.T) {
	cfgPath := writeBasicConfig(t)
	// 成功路径：等待 Start 完成（Addr 非空）后取消 ctx。
	srvCh := make(chan *ws.Server, 1)
	deps := defaultBasicDeps()
	deps.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		srvCh <- srv
		return srv, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	codeCh := make(chan int, 1)
	go func() { codeCh <- runWithDeps(ctx, []string{"-config", cfgPath}, deps) }()
	srv := <-srvCh
	waitBasicAddr(t, srv)
	cancel()
	if code := <-codeCh; code != 0 {
		t.Fatalf("success run code = %d", code)
	}

	// Stop 超时错误路径。
	cfgPath2 := writeBasicConfig(t)
	srvCh2 := make(chan *ws.Server, 1)
	deps2 := defaultBasicDeps()
	deps2.stopTimeout = 10 * time.Millisecond
	deps2.newServer = func(ctx context.Context, conf *ws.WSConfig, logger *slog.Logger, start ws.ServerOption, connect ws.OnConnectHandle) (*ws.Server, error) {
		srv, err := ws.NewServer(ctx, conf, logger, start, connect)
		if err != nil {
			return nil, err
		}
		srvCh2 <- srv
		return srv, nil
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	codeCh2 := make(chan int, 1)
	go func() { codeCh2 <- runWithDeps(ctx2, []string{"-config", cfgPath2}, deps2) }()
	srv2 := <-srvCh2
	waitBasicAddr(t, srv2)
	started := make(chan struct{})
	block := make(chan struct{})
	task := srv2.GetTask()
	if task == nil {
		t.Fatal("server task pool is nil")
	}
	if err := task.SubmitGuarded(context.Background(), func(context.Context) {
		close(started)
		<-block
	}); err != nil {
		t.Fatal(err)
	}
	<-started
	cancel2()
	if code := <-codeCh2; code != 1 {
		t.Fatalf("stop error code = %d", code)
	}
	close(block)
	_ = srv2.Stop(context.Background())
}

func waitBasicAddr(t *testing.T, srv *ws.Server) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for srv.Addr() == "" {
		select {
		case <-timer.C:
			return
		default:
			runtime.Gosched()
		}
	}
}

func TestExampleDefaultConfigCurrentDefaults(t *testing.T) {
	cfg, err := ws.LoadConfig("../config.json")
	if err != nil {
		t.Fatalf("load default example config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate default example config: %v", err)
	}
	if cfg.ProtocolVersion != "auto" || cfg.MalformedFramePolicy != "strict" ||
		cfg.SpaceManagerMode != "manager" || cfg.UnauthControlFramePolicy != "reject" {
		t.Fatalf("default example protocol/security defaults mismatch: %+v", cfg)
	}
	if cfg.HeartbeatScanMode != "index" || cfg.ServerClientsShards != 16 ||
		!cfg.SharedPayloadSingleCharge || !cfg.OnConnectCombinedQuota ||
		cfg.ClientErrorReportMode != "sync" {
		t.Fatalf("default example current defaults mismatch: %+v", cfg)
	}
	if cfg.DefaultAcceptAuth || cfg.AllowAllOrigins || cfg.TrustProxy || cfg.RequireTLS {
		t.Fatalf("default example local config should keep secure defaults: %+v", cfg)
	}
}

func TestExampleSecurityAndPerformanceConfigs(t *testing.T) {
	security, err := ws.LoadConfig("../config.security.json")
	if err != nil {
		t.Fatalf("load security config: %v", err)
	}
	if err := security.Validate(); err != nil {
		t.Fatalf("validate security config: %v", err)
	}
	if !security.RequireTLS || security.DefaultAcceptAuth || security.AllowAllOrigins || security.TrustProxy {
		t.Fatalf("security config not fail-closed: %+v", security)
	}
	if security.ProtocolVersion != "auto" || security.MalformedFramePolicy != "strict" ||
		security.UnauthControlFramePolicy != "reject" || security.SpaceManagerMode != "manager" {
		t.Fatalf("security config protocol defaults mismatch: %+v", security)
	}
	if security.HeartbeatScanMode != "index" || security.SpaceBroadcastAsyncEnabled ||
		security.ServerClientsShards != 16 || !security.SharedPayloadSingleCharge ||
		!security.OnConnectCombinedQuota || security.ClientErrorReportMode != "sync" {
		t.Fatalf("security config defaults mismatch: %+v", security)
	}
	if security.AuthTimeoutSeconds != 10 {
		t.Fatalf("security config auth timeout = %d, want default 10", security.AuthTimeoutSeconds)
	}
	if !security.CallbackControlEnabled || security.StopNotifyMode != "async" || !security.LogSampleEnabled {
		t.Fatalf("security config hardening flags mismatch: %+v", security)
	}
	if security.MaxMessageSize <= 0 || security.MaxMessageSize > 4*1024*1024 || security.MaxTotalQueuedBytes <= 0 || security.SlowConsumerMaxDrops <= 0 {
		t.Fatalf("security config limits mismatch: %+v", security)
	}

	performance, err := ws.LoadConfig("../config.performance.json")
	if err != nil {
		t.Fatalf("load performance config: %v", err)
	}
	if err := performance.Validate(); err != nil {
		t.Fatalf("validate performance config: %v", err)
	}
	if performance.HeartbeatScanMode != "index" || performance.HeartbeatScanShards == 0 ||
		performance.ServerClientsShards != 16 || !performance.SpaceBroadcastAsyncEnabled ||
		!performance.SharedPayloadSingleCharge || performance.StopNotifyMode != "async" ||
		!performance.LogSampleEnabled {
		t.Fatalf("performance config opt-in mismatch: %+v", performance)
	}
	if performance.DefaultAcceptAuth || performance.AllowAllOrigins || performance.MalformedFramePolicy != "strict" {
		t.Fatalf("performance config weakened security defaults: %+v", performance)
	}
	if !performance.OnConnectCombinedQuota || performance.ClientErrorReportMode != "sync" {
		t.Fatalf("performance config current defaults mismatch: %+v", performance)
	}
}

func TestExampleSecurityScaleConfig(t *testing.T) {
	scale, err := ws.LoadConfig("../config.security-scale.json")
	if err != nil {
		t.Fatalf("load security-scale config: %v", err)
	}
	if err := scale.Validate(); err != nil {
		t.Fatalf("validate security-scale config: %v", err)
	}
	if !scale.RequireTLS || scale.DefaultAcceptAuth || scale.AllowAllOrigins || scale.TrustProxy {
		t.Fatalf("security-scale config not fail-closed: %+v", scale)
	}
	if scale.ProtocolVersion != "auto" || scale.MalformedFramePolicy != "strict" ||
		scale.UnauthControlFramePolicy != "reject" || scale.SpaceManagerMode != "manager" {
		t.Fatalf("security-scale config protocol defaults mismatch: %+v", scale)
	}
	if scale.HeartbeatScanMode != "index" || scale.HeartbeatScanShards != 64 ||
		scale.ServerClientsShards != 16 || scale.AuthTimeoutSeconds != 30 {
		t.Fatalf("security-scale config scaling options mismatch: %+v", scale)
	}
	if scale.SpaceBroadcastAsyncEnabled {
		t.Fatalf("security-scale config must keep sync broadcast baseline: %+v", scale)
	}
	if !scale.SharedPayloadSingleCharge || !scale.OnConnectCombinedQuota || scale.ClientErrorReportMode != "sync" {
		t.Fatalf("security-scale config current defaults mismatch: %+v", scale)
	}
	if !scale.CallbackControlEnabled || scale.StopNotifyMode != "async" || !scale.LogSampleEnabled {
		t.Fatalf("security-scale config hardening flags mismatch: %+v", scale)
	}
	if len(scale.EventNameWhitelist) == 0 || scale.EventNameWhitelist[0] != "news" {
		t.Fatalf("security-scale config event whitelist mismatch: %+v", scale.EventNameWhitelist)
	}
	if scale.MaxMessageSize <= 0 || scale.MaxMessageSize > 4*1024*1024 ||
		scale.MaxConnections != 10000 || scale.MaxTotalQueuedBytes <= 0 || scale.SlowConsumerMaxDrops <= 0 {
		t.Fatalf("security-scale config limits mismatch: %+v", scale)
	}
	if scale.TLSCertFile != "" || scale.TLSKeyFile != "" {
		t.Fatalf("security-scale config TLS files should stay deployment-injected placeholders: %q/%q", scale.TLSCertFile, scale.TLSKeyFile)
	}
}

func TestBasicMain(t *testing.T) {
	oldArgs := os.Args
	oldExit := exitFunc
	defer func() {
		exitFunc = oldExit
		os.Args = oldArgs
	}()
	os.Args = []string{"basic", "-bad-flag"}
	var got int
	exitFunc = func(code int) { got = code }
	main()
	if got != 1 {
		t.Fatalf("main exit code = %d, want 1", got)
	}
}
