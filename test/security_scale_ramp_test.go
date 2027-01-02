package test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
	"github.com/jiaqinglv/wsx/internal/goleakutil"
	"go.uber.org/goleak"
)

const (
	scaleRampRoomName   = "security-scale-ramp-room"
	scaleRampToken      = "demo-token"
	scaleRampEchoType   = ws.ClientMessageType(100)
	scaleRampBcastType  = ws.ClientMessageType(101)
	scaleRampEchoSample = 16
)

// scaleRampOptions 从环境变量解析爬坡档位：
//   - WS_SCALE_RAMP=1：完整 10k 档位（100→300→1000→2000→5000→10000），推荐 16 拨号 worker；
//   - 默认（未设置）：快速冒烟档（10→30→100），避免拖慢常规单测；
//   - WS_RAMP_STAGES：覆盖档位（逗号分隔严格递增）；
//   - WS_RAMP_WORKERS：覆盖并发拨号 worker 数（默认 16）；
//   - WS_RAMP_HOLD：覆盖每档认证/收发验证后的保持时长（默认冒烟 50ms / 10k 档 500ms）。
type scaleRampOptions struct {
	scale   bool
	stages  []int
	workers int
	hold    time.Duration
}

func parseScaleRampStages(raw string) ([]int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("stages is empty")
	}
	parts := strings.Split(raw, ",")
	stages := make([]int, 0, len(parts))
	prev := 0
	for _, part := range parts {
		token := strings.TrimSpace(part)
		n, err := strconv.Atoi(token)
		if err != nil {
			return nil, fmt.Errorf("invalid stage %q: %w", token, err)
		}
		if n <= 0 || n <= prev {
			return nil, fmt.Errorf("stages must be positive and strictly increasing, got %d after %d", n, prev)
		}
		prev = n
		stages = append(stages, n)
	}
	return stages, nil
}

func loadScaleRampOptions(t *testing.T) scaleRampOptions {
	t.Helper()
	opts := scaleRampOptions{scale: os.Getenv("WS_SCALE_RAMP") == "1", workers: 16}
	rawStages := strings.TrimSpace(os.Getenv("WS_RAMP_STAGES"))
	if rawStages == "" {
		if opts.scale {
			rawStages = "100,300,1000,2000,5000,10000"
		} else {
			rawStages = "10,30,100"
		}
	}
	stages, err := parseScaleRampStages(rawStages)
	if err != nil {
		t.Fatalf("invalid WS_RAMP_STAGES: %v", err)
	}
	opts.stages = stages
	if raw := strings.TrimSpace(os.Getenv("WS_RAMP_WORKERS")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			t.Fatalf("invalid WS_RAMP_WORKERS=%q: must be positive integer", raw)
		}
		opts.workers = n
	}
	opts.hold = 50 * time.Millisecond
	if opts.scale {
		opts.hold = 500 * time.Millisecond
	}
	if raw := strings.TrimSpace(os.Getenv("WS_RAMP_HOLD")); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			t.Fatalf("invalid WS_RAMP_HOLD=%q: %v", raw, err)
		}
		opts.hold = d
	}
	return opts
}

type scaleRampCounters struct {
	authOK        atomic.Int64
	authErr       atomic.Int64
	authSendErr   atomic.Int64
	clientErr     atomic.Int64
	closeErr      atomic.Int64
	echoSent      atomic.Int64
	echoRecv      atomic.Int64
	bcastAttempts atomic.Int64
	bcastErrors   atomic.Int64
	bcastExpected atomic.Int64
	bcastRecv     atomic.Int64
}

type scaleRampHarness struct {
	cfg       *ws.WSConfig
	srv       *ws.Server
	room      *ws.Space
	connURL   string
	tlsConf   *tls.Config
	logger    *slog.Logger
	ctr       *scaleRampCounters
	heartbeat time.Duration
}

func (h *scaleRampHarness) onBinaryMessage(messageType uint32, _ *connect.ClientConnect, message *[]byte) error {
	if message == nil {
		return nil
	}
	switch ws.ClientMessageType(messageType) {
	case scaleRampEchoType:
		h.ctr.echoRecv.Add(1)
	case scaleRampBcastType:
		h.ctr.bcastRecv.Add(1)
	}
	return nil
}

func (h *scaleRampHarness) dial(ctx context.Context, id int64) (*connect.ClientConnect, error) {
	conf := &connect.ClientConfig{
		ID:              id,
		Name:            "security-scale-ramp",
		ConnectUrl:      h.connURL,
		HeartbeatTime:   h.heartbeat,
		WriteTimeout:    10 * time.Second,
		ConnectTimeout:  10 * time.Second,
		ProtocolVersion: h.cfg.ProtocolVersion,
		TLSClientConfig: h.tlsConf,
		RequireTLS:      true,
		Logger:          h.logger,
	}
	c, err := connect.NewWebSocketClientWithContext(ctx, conf, nil)
	if err != nil {
		return nil, err
	}
	c.SetOnBinaryMessage(h.onBinaryMessage)
	c.SetOnError(func(_ ws.EventError, _ error) {
		h.ctr.clientErr.Add(1)
	})
	if err := c.Start(); err != nil {
		_ = c.Close()
		return nil, err
	}
	authData, err := json.Marshal(ws.ClientAuthMessage{
		ClientType: ws.PC_WEB,
		ID:         c.GetID(),
		Timestamp:  time.Now().Unix(),
		Token:      scaleRampToken,
	})
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	if err := c.SendAuthData(&authData); err != nil {
		h.ctr.authSendErr.Add(1)
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (h *scaleRampHarness) dialStage(ctx context.Context, startID int64, count, workers int) ([]*connect.ClientConnect, int, []string) {
	if count <= 0 {
		return nil, 0, nil
	}
	if workers > count {
		workers = count
	}
	if workers < 1 {
		workers = 1
	}
	slots := make([]*connect.ClientConnect, count)
	jobs := make(chan int, count)
	for i := 0; i < count; i++ {
		jobs <- i
	}
	close(jobs)
	var failed atomic.Int64
	var errMu sync.Mutex
	errSamples := make([]string, 0, 4)
	recordErr := func(err error) {
		errMu.Lock()
		if len(errSamples) < 4 {
			errSamples = append(errSamples, err.Error())
		}
		errMu.Unlock()
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if err := ctx.Err(); err != nil {
					failed.Add(1)
					recordErr(err)
					continue
				}
				c, err := h.dial(ctx, startID+int64(idx))
				if err != nil {
					failed.Add(1)
					recordErr(err)
					continue
				}
				slots[idx] = c
			}
		}()
	}
	wg.Wait()
	out := make([]*connect.ClientConnect, 0, count)
	for _, c := range slots {
		if c != nil {
			out = append(out, c)
		}
	}
	return out, int(failed.Load()), errSamples
}

func (h *scaleRampHarness) waitAuth(ctx context.Context, expected int) error {
	deadline := time.Now().Add(time.Duration(h.cfg.AuthTimeoutSeconds+10) * time.Second)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		authOK := int(h.ctr.authOK.Load())
		if authErr := h.ctr.authErr.Load(); authErr > 0 {
			return fmt.Errorf("server auth callback error count=%d after auth_ok=%d/%d", authErr, authOK, expected)
		}
		if authOK >= expected {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("auth wait timeout: auth_ok=%d/%d auth_timeouts=%d client_errors=%d",
				authOK, expected, h.srv.Stats().AuthTimeouts, h.ctr.clientErr.Load())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func waitScaleRampCount(t *testing.T, what string, timeout time.Duration, current func() int64, expected int64) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := current()
		if got >= expected {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s wait timeout: got=%d want>=%d", what, got, expected)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// readScaleRampProcKB 从 /proc/self/status 读取 VmRSS/VmHWM 等内存指标（KB）；非 Linux 返回 0。
func readScaleRampProcKB(key string) int {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, key+":") {
			fields := strings.Fields(strings.TrimPrefix(line, key+":"))
			if len(fields) > 0 {
				n, _ := strconv.Atoi(fields[0])
				return n
			}
		}
	}
	return 0
}

// countScaleRampFDs 统计当前进程打开的文件描述符数量；非 Linux 返回 0。
func countScaleRampFDs() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0
	}
	return len(entries)
}

func closeScaleRampClients(clients []*connect.ClientConnect, workers int) (time.Duration, int) {
	if len(clients) == 0 {
		return 0, 0
	}
	if workers <= 0 {
		workers = 1
	}
	if workers > len(clients) {
		workers = len(clients)
	}
	start := time.Now()
	jobs := make(chan *connect.ClientConnect, len(clients))
	for _, c := range clients {
		jobs <- c
	}
	close(jobs)
	var wg sync.WaitGroup
	var errs atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				if err := c.Close(); err != nil {
					errs.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	return time.Since(start), int(errs.Load())
}

// TestSecurityScaleRamp 使用 example/config.security-scale.json 的严格安全配置
// （仅运行期改写监听地址与临时自签证书）启动真实 TLS 服务端，按推荐并发 worker
// 累计爬坡，验证 100% 连接/认证成功、0 认证超时/0 回调错误，以及收发/广播/关闭/无泄漏。
//
// 默认运行 10→30→100 快速冒烟档；设置 WS_SCALE_RAMP=1 运行完整 100→…→10000 档。
func TestSecurityScaleRamp(t *testing.T) {
	opts := loadScaleRampOptions(t)
	cfg, err := ws.LoadConfig(filepath.Join("..", "example", "config.security-scale.json"))
	if err != nil {
		t.Fatalf("load security-scale config: %v", err)
	}
	if !cfg.RequireTLS || cfg.DefaultAcceptAuth || cfg.AllowAllOrigins || cfg.TrustProxy {
		t.Fatalf("security-scale config not fail-closed: %+v", cfg)
	}
	if cfg.AuthTimeoutSeconds != 30 || cfg.MaxConnections != 10000 ||
		cfg.HeartbeatScanMode != "index" || cfg.HeartbeatScanShards != 64 ||
		cfg.ServerClientsShards != 16 || cfg.SpaceBroadcastAsyncEnabled {
		t.Fatalf("security-scale config drift: %+v", cfg)
	}
	if len(opts.stages) == 0 {
		t.Fatal("no ramp stages configured")
	}

	// 运行期注入临时自签证书与临时监听地址，不修改仓库配置文件。
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	certPEM := writeSelfSignedCert(t, certFile, keyFile)
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(certPEM) {
		t.Fatal("parse test certificate failed")
	}
	cfg.Addr = "127.0.0.1:0"
	cfg.TLSCertFile = certFile
	cfg.TLSKeyFile = keyFile

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctr := &scaleRampCounters{}
	h := &scaleRampHarness{cfg: cfg, ctr: ctr, logger: logger}
	room, err := ws.NewSpace(scaleRampRoomName, func(c *ws.Client) bool {
		return c.IsAuthenticated()
	})
	if err != nil {
		t.Fatalf("create ramp space: %v", err)
	}
	h.room = room
	hb := time.Duration(cfg.HeartbeatTimeSeconds) * time.Second / 2
	if hb < time.Second {
		hb = time.Second
	}
	h.heartbeat = hb

	var srv *ws.Server
	srv, err = ws.NewServer(context.Background(), cfg, logger, func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, authData *[]byte) error {
			if authData == nil {
				ctr.authErr.Add(1)
				return fmt.Errorf("empty auth data")
			}
			auth, err := ws.ParseClientAuthMessage(*authData)
			if err != nil {
				ctr.authErr.Add(1)
				return err
			}
			if auth.Token != scaleRampToken {
				ctr.authErr.Add(1)
				return fmt.Errorf("invalid token")
			}
			c.SetAuth(true)
			if err := c.JoinSpace(room); err != nil {
				ctr.authErr.Add(1)
				return err
			}
			ctr.authOK.Add(1)
			return nil
		}
		s.SetOnBinaryMessage(func(messageType uint32, client *ws.Client, message *[]byte) error {
			if client == nil || message == nil || ws.ClientMessageType(messageType) != scaleRampEchoType {
				return nil
			}
			payload := json.RawMessage(append([]byte(nil), (*message)...))
			if err := srv.SendClient(scaleRampRoomName, client.ID, scaleRampEchoType, payload); err != nil {
				ctr.clientErr.Add(1)
			}
			return nil
		})
	}, nil)
	if err != nil {
		t.Fatalf("create security-scale server: %v", err)
	}
	h.srv = srv
	if err := srv.JoinSpace(room); err != nil {
		t.Fatalf("register ramp space: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start security-scale server: %v", err)
	}
	h.connURL = "wss://" + srv.Addr() + "/"
	h.tlsConf = &tls.Config{RootCAs: certPool, MinVersion: tls.VersionTLS12}

	var allClients []*connect.ClientConnect
	cleaned := false
	t.Cleanup(func() {
		if cleaned {
			return
		}
		_, _ = closeScaleRampClients(allClients, opts.workers)
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer stopCancel()
		_ = srv.Stop(stopCtx)
		cancel()
	})

	t.Logf("SECURITY_SCALE_RAMP_START scale=%t stages=%v workers=%d hold=%s auth_timeout_s=%d max_connections=%d heartbeat_scan_mode=%s shards=%d clients_shards=%d async_broadcast=%t",
		opts.scale, opts.stages, opts.workers, opts.hold, cfg.AuthTimeoutSeconds, cfg.MaxConnections,
		cfg.HeartbeatScanMode, cfg.HeartbeatScanShards, cfg.ServerClientsShards, cfg.SpaceBroadcastAsyncEnabled)

	nextID := int64(1)
	for stageIdx, target := range opts.stages {
		stageStart := time.Now()
		newCount := target - len(allClients)
		if newCount < 0 {
			t.Fatalf("stage %d target %d < existing %d", stageIdx, target, len(allClients))
		}
		batch, dialErrs, dialSamples := h.dialStage(ctx, nextID, newCount, opts.workers)
		nextID += int64(newCount)
		if dialErrs > 0 {
			t.Fatalf("stage %d target=%d dial errors=%d samples=%v auth_ok=%d",
				stageIdx, target, dialErrs, dialSamples, ctr.authOK.Load())
		}
		allClients = append(allClients, batch...)
		if len(allClients) != target {
			t.Fatalf("stage %d connected=%d want=%d", stageIdx, len(allClients), target)
		}
		if err := h.waitAuth(ctx, target); err != nil {
			t.Fatalf("stage %d target=%d: %v", stageIdx, target, err)
		}
		rampMS := time.Since(stageStart).Milliseconds()
		if got := int(ctr.authOK.Load()); got != target {
			t.Fatalf("stage %d auth_ok=%d want=%d", stageIdx, got, target)
		}
		stats := srv.Stats()
		if stats.AuthTimeouts != 0 {
			t.Fatalf("stage %d auth_timeouts=%d want=0", stageIdx, stats.AuthTimeouts)
		}
		if ctr.authErr.Load() != 0 {
			t.Fatalf("stage %d auth callback errors=%d want=0", stageIdx, ctr.authErr.Load())
		}
		if ctr.clientErr.Load() != 0 {
			t.Fatalf("stage %d client errors=%d want=0", stageIdx, ctr.clientErr.Load())
		}
		if stats.Clients != target {
			t.Fatalf("stage %d server clients=%d want=%d", stageIdx, stats.Clients, target)
		}
		if cfg.HeartbeatScanMode == "index" && stats.HeartbeatIndexTracked != target {
			t.Fatalf("stage %d heartbeat index tracked=%d want=%d", stageIdx, stats.HeartbeatIndexTracked, target)
		}

		// 双向收发验证：从本档新增客户端中抽样发送 echo，服务端原样回显。
		sample := len(batch)
		if sample > scaleRampEchoSample {
			sample = scaleRampEchoSample
		}
		echoSentTarget := ctr.echoSent.Load() + int64(sample)
		for i := 0; i < sample; i++ {
			payload, err := json.Marshal(map[string]any{"id": nextID + int64(i), "seq": stageIdx + 1})
			if err != nil {
				t.Fatalf("marshal echo payload: %v", err)
			}
			if err := batch[i].SendData(scaleRampEchoType, json.RawMessage(payload)); err != nil {
				t.Fatalf("stage %d echo send: %v", stageIdx, err)
			}
			ctr.echoSent.Add(1)
		}
		waitScaleRampCount(t, "echo receive", 10*time.Second,
			func() int64 { return ctr.echoRecv.Load() }, echoSentTarget)

		// 同步广播验证：向空间内全部在线客户端广播一条小消息。
		ctr.bcastAttempts.Add(1)
		bcastBefore := ctr.bcastExpected.Load()
		if errs := srv.SendAllSpace(scaleRampRoomName, scaleRampBcastType, map[string]any{"seq": stageIdx + 1}); len(errs) > 0 {
			ctr.bcastErrors.Add(int64(len(errs)))
			t.Fatalf("stage %d broadcast errors=%d sample=%v", stageIdx, len(errs), errs[0])
		}
		ctr.bcastExpected.Add(int64(target))
		bcastTarget := bcastBefore + int64(target)
		waitScaleRampCount(t, "broadcast receive", 15*time.Second,
			func() int64 { return ctr.bcastRecv.Load() }, bcastTarget)

		if opts.hold > 0 {
			timer := time.NewTimer(opts.hold)
			select {
			case <-ctx.Done():
				timer.Stop()
				t.Fatalf("stage %d context canceled during hold: %v", stageIdx, ctx.Err())
			case <-timer.C:
			}
		}
		if ctr.clientErr.Load() != 0 || ctr.authErr.Load() != 0 || srv.Stats().AuthTimeouts != 0 {
			t.Fatalf("stage %d errors after hold: client=%d auth=%d timeouts=%d",
				stageIdx, ctr.clientErr.Load(), ctr.authErr.Load(), srv.Stats().AuthTimeouts)
		}
		t.Logf("SECURITY_SCALE_RAMP_STAGE target=%d connected=%d auth_ok=%d auth_err=%d auth_timeouts=%d dial_err=0 client_err=0 ramp_ms=%d hold_ms=%d echo=%d/%d broadcast=%d/%d goroutines=%d",
			target, len(allClients), ctr.authOK.Load(), ctr.authErr.Load(), srv.Stats().AuthTimeouts,
			rampMS, opts.hold.Milliseconds(), ctr.echoRecv.Load(), ctr.echoSent.Load(),
			ctr.bcastRecv.Load(), bcastTarget, runtime.NumGoroutine())
	}

	finalStats := srv.Stats()
	if finalStats.AuthTimeouts != 0 || ctr.authErr.Load() != 0 || ctr.authSendErr.Load() != 0 || ctr.clientErr.Load() != 0 {
		t.Fatalf("final error counts nonzero: auth_timeouts=%d auth_err=%d auth_send_err=%d client_err=%d",
			finalStats.AuthTimeouts, ctr.authErr.Load(), ctr.authSendErr.Load(), ctr.clientErr.Load())
	}
	if ctr.bcastErrors.Load() != 0 || ctr.echoRecv.Load() < ctr.echoSent.Load() {
		t.Fatalf("traffic errors: bcast_errors=%d echo_recv=%d/%d", ctr.bcastErrors.Load(), ctr.echoRecv.Load(), ctr.echoSent.Load())
	}

	closeDur, closeErrs := closeScaleRampClients(allClients, opts.workers)
	if closeErrs != 0 {
		t.Fatalf("client close errors=%d want=0", closeErrs)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 30*time.Second)
	stopStart := time.Now()
	stopErr := srv.Stop(stopCtx)
	stopDur := time.Since(stopStart)
	stopCancel()
	cleaned = true
	cancel()
	if stopErr != nil {
		t.Fatalf("server stop error: %v", stopErr)
	}
	after := srv.Stats()
	if after.Clients != 0 || after.Spaces != 0 {
		t.Fatalf("after stop clients=%d spaces=%d want 0/0", after.Clients, after.Spaces)
	}
	t.Logf("SECURITY_SCALE_RAMP_FINAL clients_total=%d auth_ok=%d auth_timeouts=%d auth_err=%d auth_send_err=%d client_err=%d bcast_attempts=%d bcast_errors=%d echo=%d/%d close_ms=%d close_err=%d stop_ms=%d goroutines=%d fds=%d rss_peak_kb=%d rss_kb=%d server_clients=%d server_spaces=%d",
		len(allClients), ctr.authOK.Load(), finalStats.AuthTimeouts, ctr.authErr.Load(), ctr.authSendErr.Load(),
		ctr.clientErr.Load(), ctr.bcastAttempts.Load(), ctr.bcastErrors.Load(), ctr.echoRecv.Load(), ctr.echoSent.Load(),
		closeDur.Milliseconds(), closeErrs, stopDur.Milliseconds(), runtime.NumGoroutine(),
		countScaleRampFDs(), readScaleRampProcKB("VmHWM"), readScaleRampProcKB("VmRSS"), after.Clients, after.Spaces)

	goleakutil.VerifyNone(t,
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).purgeStaleWorkers"),
		goleak.IgnoreAnyFunction("github.com/panjf2000/ants/v2.(*poolCommon).ticktock"),
	)
}
