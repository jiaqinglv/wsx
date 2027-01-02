package ws_test

import (
	"net"
	"net/http"
	"testing"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

// TestDefaultizationContractDefaultsOff 锁定 P7 默认化门禁：所有 opt-in 能力保持默认关闭。
func TestDefaultizationContractDefaultsOff(t *testing.T) {
	cfg := &ws.WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
	if cfg.HeartbeatScanMode != "index" {
		t.Fatalf("heartbeat_scan_mode default = %q, want index", cfg.HeartbeatScanMode)
	}
	if cfg.HeartbeatScanShards != 64 {
		t.Fatalf("heartbeat_scan_shards default = %d, want 64", cfg.HeartbeatScanShards)
	}
	if cfg.StopNotifyMode != "sync" {
		t.Fatalf("stop_notify_mode default = %q, want sync", cfg.StopNotifyMode)
	}
	if cfg.StopNotifyWorkers != 4 {
		t.Fatalf("stop_notify_workers default = %d, want 4", cfg.StopNotifyWorkers)
	}
	if cfg.StopNotifyQueueSize != 1024 {
		t.Fatalf("stop_notify_queue_size default = %d, want 1024", cfg.StopNotifyQueueSize)
	}
	if cfg.StopNotifyErrorQueueSize != 256 {
		t.Fatalf("stop_notify_error_queue_size default = %d, want 256", cfg.StopNotifyErrorQueueSize)
	}
	if cfg.StopNotifyTimeoutSeconds != 5 {
		t.Fatalf("stop_notify_timeout_seconds default = %d, want 5", cfg.StopNotifyTimeoutSeconds)
	}
	if cfg.ClientErrorReportWaitTimeoutMs != 500 {
		t.Fatalf("client_error_report_wait_timeout_ms default = %d, want 500", cfg.ClientErrorReportWaitTimeoutMs)
	}
	if cfg.ClientErrorReportMode != "sync" {
		t.Fatalf("client_error_report_mode default = %q, want sync", cfg.ClientErrorReportMode)
	}
	if !cfg.OnConnectCombinedQuota || cfg.OnConnectCombinedQuotaLegacy {
		t.Fatalf("on_connect_combined_quota default = %v/%v, want true/false", cfg.OnConnectCombinedQuota, cfg.OnConnectCombinedQuotaLegacy)
	}
	var defaultSrv ws.Server
	if defaultSrv.StopAdaptiveConcurrency {
		t.Fatal("Server.StopAdaptiveConcurrency must default false")
	}
	if !cfg.SharedPayloadSingleCharge {
		t.Fatal("shared_payload_single_charge must default true")
	}
	if cfg.SharedPayloadLegacyBilling {
		t.Fatal("shared_payload_legacy_billing must default false")
	}
	if cfg.SpaceBroadcastAsyncEnabled {
		t.Fatal("space_broadcast_async_enabled must default false")
	}
	if cfg.SpaceBroadcastWorkers != 4 {
		t.Fatalf("space_broadcast_workers default = %d, want 4", cfg.SpaceBroadcastWorkers)
	}
	if cfg.SpaceBroadcastQueueSize != 1024 {
		t.Fatalf("space_broadcast_queue_size default = %d, want 1024", cfg.SpaceBroadcastQueueSize)
	}
	if cfg.SpaceBroadcastQueueBytes != 64*1024*1024 {
		t.Fatalf("space_broadcast_queue_bytes default = %d, want 64MiB", cfg.SpaceBroadcastQueueBytes)
	}
	if cfg.SpaceBroadcastMaxSpaces != 64 {
		t.Fatalf("space_broadcast_max_spaces default = %d, want 64", cfg.SpaceBroadcastMaxSpaces)
	}
	if cfg.SpaceBroadcastMaxErrorSamples != 64 {
		t.Fatalf("space_broadcast_max_error_samples default = %d, want 64", cfg.SpaceBroadcastMaxErrorSamples)
	}
	if cfg.SpaceBroadcastAuthWorkers != 4 {
		t.Fatalf("space_broadcast_auth_workers default = %d, want 4", cfg.SpaceBroadcastAuthWorkers)
	}
	if cfg.SpaceBroadcastAuthTimeoutSeconds != 2 {
		t.Fatalf("space_broadcast_auth_timeout_seconds default = %d, want 2", cfg.SpaceBroadcastAuthTimeoutSeconds)
	}
	if cfg.RequireTLS {
		t.Fatal("require_tls must default false")
	}
	if cfg.MalformedFramePolicy != "strict" {
		t.Fatalf("malformed_frame_policy default = %q, want strict", cfg.MalformedFramePolicy)
	}
	if cfg.ProtocolVersion != "auto" || cfg.MapLegacyType7ToSYS {
		t.Fatalf("protocol defaults = %q/%v, want auto/false", cfg.ProtocolVersion, cfg.MapLegacyType7ToSYS)
	}
	var connectDefaults connect.ClientConfig
	connectDefaults.ApplyDefaults()
	if connectDefaults.ProtocolVersion != "auto" || connectDefaults.MapLegacyType7ToSYS || connectDefaults.MalformedFramePolicy != "strict" {
		t.Fatalf("connect default protocol/malformed = %q/%v/%q, want auto/false/strict",
			connectDefaults.ProtocolVersion, connectDefaults.MapLegacyType7ToSYS, connectDefaults.MalformedFramePolicy)
	}
	if cfg.ServerClientsShards != 16 {
		t.Fatalf("server_clients_shards default = %d, want 16", cfg.ServerClientsShards)
	}
	if cfg.MaxTotalQueuedBytes != 0 {
		t.Fatalf("max_total_queued_bytes default = %d, want 0", cfg.MaxTotalQueuedBytes)
	}
	if cfg.CallbackControlEnabled {
		t.Fatal("callback_control_enabled must default false")
	}
	if cfg.CallbackTimeoutSeconds != 10 {
		t.Fatalf("callback_timeout_seconds default = %d, want 10", cfg.CallbackTimeoutSeconds)
	}
	if cfg.CallbackMaxConcurrency != 64 {
		t.Fatalf("callback_max_concurrency default = %d, want 64", cfg.CallbackMaxConcurrency)
	}

	// LegacySelfCallDetection 必须默认 false（仅 opt-in）。
	var opts pool.Options
	if opts.LegacySelfCallDetection {
		t.Fatal("pool.Options.LegacySelfCallDetection must default false")
	}
	if opts.ExtendedMetrics {
		t.Fatal("pool.Options.ExtendedMetrics must default false")
	}

	// connect 异步发送队列默认关闭。
	var sq connect.SendQueueConfig
	if sq.Enabled {
		t.Fatal("connect.SendQueueConfig must default disabled")
	}
	assertConnectSendQueueNonZeroDefaults(t)

	// Map 默认分片（16）；显式 NewShardedMap(0/1) 回退单分片。
	if got := ws.NewMap[int, int]().ShardCount(); got != 16 {
		t.Fatalf("NewMap ShardCount = %d, want 16", got)
	}
	if got := ws.NewShardedMap[int, int](0).ShardCount(); got != 1 {
		t.Fatalf("NewShardedMap(0) ShardCount = %d, want 1", got)
	}
}

// TestDefaultizationContractMapRangeOptimizationKeepsOptInDefaults 确认 Map.Range
// 默认路径复用内部缓冲仅是性能实现：不新增配置、不改变默认单分片与 opt-in
// MapBuffer/ShardedMap 边界，且保持快照、提前结束与锁外可重入修改语义。
func TestDefaultizationContractMapRangeOptimizationKeepsOptInDefaults(t *testing.T) {
	m := ws.NewMap[int, int]()
	if got := m.ShardCount(); got != 16 {
		t.Fatalf("NewMap ShardCount = %d, want 16", got)
	}
	var zero ws.Map[int, int]
	if got := zero.ShardCount(); got != 1 {
		t.Fatalf("zero Map ShardCount = %d, want 1", got)
	}
	for i := 0; i < 8; i++ {
		m.Set(i, i)
	}
	seen := 0
	m.Range(func(k, v int) bool {
		if k != v {
			t.Fatalf("range entry %d=%d", k, v)
		}
		seen++
		if seen == 1 {
			m.Del(k) // 回调在锁外执行，允许修改 Map 且不影响本次快照遍历
		}
		return true
	})
	if seen != 8 || m.Len() != 7 {
		t.Fatalf("range snapshot seen=%d len=%d, want 8/7", seen, m.Len())
	}
	earlyStop := 0
	m.Range(func(int, int) bool {
		earlyStop++
		return false
	})
	if earlyStop != 1 {
		t.Fatalf("range early stop count = %d, want 1", earlyStop)
	}

	// MapBuffer 仍为显式 opt-in 复用 API，行为不受 Map.Range 默认路径影响。
	buf := ws.NewMapBuffer[int, int](4)
	m.Set(100, 100)
	if snap := buf.Snapshot(m); len(snap) != m.Len() || buf.Len() != m.Len() {
		t.Fatalf("MapBuffer snapshot len=%d bufLen=%d mapLen=%d", len(snap), buf.Len(), m.Len())
	}
	buf.Range(m, func(k, v int) bool {
		if k != v {
			t.Fatalf("MapBuffer range entry %d=%d", k, v)
		}
		return true
	})
}

// assertConnectSendQueueNonZeroDefaults 验证 SendQueue 启用但其余字段留零时使用 connect 默认值。
func assertConnectSendQueueNonZeroDefaults(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	httpSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})}
	go func() { _ = httpSrv.Serve(ln) }()
	defer func() { _ = httpSrv.Close() }()

	c, err := connect.NewWebSocketClient(&connect.ClientConfig{
		ConnectUrl: "ws://" + ln.Addr().String(),
		NoAuth:     true,
		SendQueue:  connect.SendQueueConfig{Enabled: true},
	}, nil)
	if err != nil {
		t.Fatalf("connect client failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	stats := c.SendQueueStats()
	if !stats.Enabled {
		t.Fatal("enabled SendQueue must report Enabled")
	}
	if stats.Size != 256 {
		t.Fatalf("send_queue.size default = %d, want 256", stats.Size)
	}
	if stats.MaxQueuedBytes != 64*1024*1024 {
		t.Fatalf("send_queue.max_queued_bytes default = %d, want 64MiB", stats.MaxQueuedBytes)
	}
	if stats.MaxWaiters != 64 {
		t.Fatalf("send_queue.max_waiters default = %d, want 64", stats.MaxWaiters)
	}
	if stats.MaxWaiterBytes != 16*1024*1024 {
		t.Fatalf("send_queue.max_waiter_bytes default = %d, want 16MiB", stats.MaxWaiterBytes)
	}
	if stats.FullPolicy != connect.SendFullPolicyReject {
		t.Fatalf("send_queue.full_policy default = %q, want reject", stats.FullPolicy)
	}
}
