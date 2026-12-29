# Kratos HTTP Server 接入指南（可运行示例）

> 验证环境：Go 1.27.5、`github.com/go-kratos/kratos/v3 v3.0.0`、`github.com/jiaqinglv/wsx`（本地工作区，`adapters/kratos`）。
> 本文示例已在本地实际编译运行，并通过 Kratos 路由完成 `GET /ws` WebSocket 升级（`101 Switching Protocols`）。
> 用途：集成测试/联调可运行；正式生产放行仍需关注 [`docs/design/signoff_gap_audit_2026-12-29.md`](design/signoff_gap_audit_2026-12-29.md) 中未关闭的外部项。

## 1. 接入方式概览

v2 起根包已移除 Kratos/gin 公开类型与依赖（V2-10），Kratos 项目通过可选适配包接入：

- 根包升级入口：`ws.Server.UpgradeHTTP(w, r)`（标准库 `http.Handler`）
- 适配包：`github.com/jiaqinglv/wsx/adapters/kratos`
  - `Handler(s *ws.Server) http.Handler`
  - `Register(server Registrar, s *ws.Server) Registrar`（注册到 `/`）
  - `RegisterPath(server Registrar, path string, s *ws.Server) Registrar`（注册到指定路径）
- `Registrar` 仅要求 `Handle(path string, h http.Handler)`，Kratos v3 `*http.Server` 直接满足，适配包不引入 Kratos 依赖。

## 2. 可运行服务端示例

目录结构：

```text
kratos-ws-demo/
├── go.mod
└── main.go
```

`go.mod`（本地联调用 `replace` 指向本仓库；正式接入改为发布版本号）：

```go
module kratoswsdemo

go 1.27.5

require (
	github.com/go-kratos/kratos/v3 v3.0.0
	github.com/jiaqinglv/wsx v2.1.0
)

// 本地联调时使用，正式项目删除本行并用真实版本
replace github.com/jiaqinglv/wsx => /path/to/ws
```

`main.go`：

```go
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	ws "github.com/jiaqinglv/wsx"
	kratosadapter "github.com/jiaqinglv/wsx/adapters/kratos"
)

func main() {
	kratosAddr := flag.String("kratos-addr", "127.0.0.1:18080", "Kratos HTTP 监听地址")
	wsAddr := flag.String("ws-addr", "127.0.0.1:0", "wsx 内部生命周期监听地址（不对外提供服务）")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := &ws.WSConfig{
		Addr:              *wsAddr,
		MaxConnections:    1000,
		DefaultAcceptAuth: true, // 仅示例：开放默认认证；生产请配置 OnAuth 校验
		EnableHeartbeat:   true,
	}

	wsSrv, err := ws.NewServer(ctx, cfg, logger, func(s *ws.Server) {
		s.OnBinaryMessage = func(messageType uint32, c *ws.Client, message *[]byte) error {
			if message == nil {
				return nil
			}
			return c.SendData(ws.ClientMessageType(messageType), string(*message))
		}
	}, nil)
	if err != nil {
		logger.Error("创建 wsx Server 失败", "error", err)
		os.Exit(1)
	}
	// 当前 Start 会同时启动监听与心跳/生命周期；这里用 127.0.0.1:0 绑定一个
	// 不对外暴露的临时端口，公网监听与 TLS 由 Kratos HTTP Server 负责。
	if err := wsSrv.Start(ctx); err != nil {
		logger.Error("启动 wsx Server 失败", "error", err)
		os.Exit(1)
	}

	hs := khttp.NewServer(
		khttp.Address(*kratosAddr),
		khttp.Timeout(0), // 关闭 Kratos 默认 1s 请求超时中间件，避免长连接/慢握手被上下文取消
	)
	kratosadapter.RegisterPath(hs, "/ws", wsSrv)
	hs.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	errCh := make(chan error, 1)
	go func() { errCh <- hs.Start(context.Background()) }()
	logger.Info("Kratos HTTP 已启动", "addr", *kratosAddr, "ws_path", "/ws")

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed {
			logger.Error("Kratos HTTP 退出", "error", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := hs.Stop(shutdownCtx); err != nil {
		logger.Error("停止 Kratos HTTP 失败", "error", err)
	}
	if err := wsSrv.Stop(shutdownCtx); err != nil {
		logger.Error("停止 wsx Server 失败", "error", err)
	}
}
```

## 3. 运行与验证

```bash
# 构建并启动
go mod tidy
go run . -kratos-addr 127.0.0.1:18080 -ws-addr 127.0.0.1:0
```

另开终端验证：

```bash
# 1) 普通 HTTP 路由正常
curl -i http://127.0.0.1:18080/health
# 期望：HTTP/1.1 200 OK，body: ok

# 2) 通过 Kratos 路由完成 WebSocket 升级
python3 - <<'PY'
import socket, base64, os
key = base64.b64encode(os.urandom(16)).decode()
s = socket.create_connection(('127.0.0.1', 18080), timeout=3)
s.sendall((
    "GET /ws HTTP/1.1\r\n"
    "Host: 127.0.0.1:18080\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    f"Sec-WebSocket-Key: {key}\r\n"
    "Sec-WebSocket-Version: 13\r\n\r\n"
).encode())
print(s.recv(4096).decode(errors='replace').split('\r\n')[0])
# 期望：HTTP/1.1 101 Switching Protocols
s.close()
PY
```

也可以使用项目自带的 `connect` 客户端联调（服务端 `DefaultAcceptAuth: true` 时会接受示例 token）：

```bash
# 在 wsx 仓库根目录执行
go run ./example/connect -url ws://127.0.0.1:18080/ws -token demo-token
```

## 4. 关键注意事项

1. **必须注册到实际路由路径**：`RegisterPath(hs, "/ws", wsSrv)` 后客户端连接 `ws://<host>:18080/ws`；若注册 `/` 则连接根路径。不要使用已移除的 `Server.Router` / `Server.Upgrade(*gin.Context)`。
2. **Kratos 超时设置**：Kratos v3 HTTP Server 默认有 1s 请求超时中间件，建议显式 `khttp.Timeout(0)`；升级后的连接由 wsx 自己管理心跳/读超时（`EnableHeartbeat`、`idle_timeout` 等）。
3. **wsx Server 生命周期**：当前 `Server.Start` 会绑定 `addr` 并启动心跳与生命周期；Kratos 场景将 `addr` 设为 `127.0.0.1:0`（临时回环端口，不对外暴露），对外监听、路由、TLS 交给 Kratos；退出时按顺序停止 Kratos 与 wsx。后续版本如提供独立“仅启动生命周期不监听”API 可再替换此写法。
4. **认证与安全**：示例开启了 `DefaultAcceptAuth: true`，仅用于联调；实际测试/生产应按 `example/basic/main.go` 配置 `s.OnAuth` 校验 token。每 IP 限流、`Origin` 白名单、强制 `wss` 属网关/业务职责（见 `docs/design/scope_boundaries.md`），建议在 Kratos 中间件或网关层补充。
5. **协议默认值**：当前默认 `protocol_version="auto"`（优先 v2，兼容 v1）、`malformed_frame_policy="strict"`；客户端需使用兼容协议（可用本仓库 `connect` 包或按协议文档实现）。
6. **慢消费者与大消息**：默认配置下 5–10% 大消息慢消费者隔离不成立，测试大 payload 时建议按场景收紧 `max_queued_bytes` / `slow_consumer_max_drops`（见 `docs/performance/slow_consumer_large_message_eval_2026-12-29.md`）。
7. **TLS/mTLS**：可由 Kratos HTTP Server 终止 TLS；若需要 wsx 侧 `RequireTLS`，需确保 Kratos 传递的请求/TLS 状态满足校验，部署侧证书链/代理/SNI 透传需在集成环境单独验证。
8. **正式生产前**：仍需完成生产长期 shadow、部署侧 mTLS/SNI 长稳、独立 driver/目标硬件复测与正式评审签字等外部项；Kratos 接入示例正确不代表生产放行已签核。

## 5. 独立内部 `/metrics` 端口（配置化 + mTLS + Basic Auth）

`wsx` 库本身不启动 metrics HTTP 服务，也不把 metrics 配置放进 `ws.WSConfig`；在应用/Kratos 进程里增加一个**独立内部端口**的 `http.Server`，通过配置文件控制监听地址与安全选项，不要把 `/metrics` 挂到 Kratos 对外端口。

### 5.1 `metrics.json`

```json
{
  "enabled": true,
  "addr": "10.0.0.5:18081",
  "path": "/metrics",
  "tls_cert_file": "/etc/wsx/metrics/server.crt",
  "tls_key_file": "/etc/wsx/metrics/server.key",
  "client_ca_file": "/etc/wsx/metrics/clients-ca.crt",
  "require_mtls": true,
  "basic_auth_user": "prometheus",
  "basic_auth_password_env": "WS_METRICS_PASSWORD",
  "writer_pool_metrics": true
}
```

- `addr` 只绑定回环或内网地址（如 `127.0.0.1:18081` / 内网卡 IP:18081），不要绑 `0.0.0.0` 或对公网暴露；仍需防火墙/安全组/NetworkPolicy 只允许 Prometheus 访问。
- `require_mtls=true` 强制校验客户端证书（`ClientAuth=RequireAndVerifyClientCert`，CA 为 `client_ca_file`），配置了 `tls_cert_file`/`tls_key_file` 才启用 HTTPS。
- `basic_auth_password_env` 指定保存密码的环境变量名（由 systemd/Secret/K8s Secret 注入），密码不写入配置文件；**启用 Basic Auth 必须同时启用 TLS**，避免明文凭据；mTLS 与 Basic Auth 可同时启用（双重校验）。
- `writer_pool_metrics` 默认 `true`，合并输出默认指标 + `prometheus.WriterPoolMetricsText`（27 个 WriterPool 指标 + SpaceManagerShadowMismatches）；设为 `false` 只输出默认指标。
- 配置解析使用 `DisallowUnknownFields` 严格校验；缺少 TLS 证书/CA/密码环境变量时启动失败而非静默降级。

### 5.2 `metrics.go`（可直接放入应用包）

```go
package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/prometheus"
)

// MetricsConfig 是应用层的独立内部 /metrics 监听配置（不在 ws.WSConfig 内）。
type MetricsConfig struct {
	Enabled           bool   `json:"enabled"`
	Addr              string `json:"addr"`
	Path              string `json:"path"`
	TLSCertFile       string `json:"tls_cert_file"`
	TLSKeyFile        string `json:"tls_key_file"`
	ClientCAFile      string `json:"client_ca_file"`
	RequireMTLS       bool   `json:"require_mtls"`
	BasicAuthUser     string `json:"basic_auth_user"`
	BasicAuthPassEnv  string `json:"basic_auth_password_env"`
	WriterPoolMetrics *bool  `json:"writer_pool_metrics,omitempty"`
}

func loadMetricsConfig(path string) (*MetricsConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg MetricsConfig
	if err := dec.Decode(&cfg); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, errors.New("metrics config has trailing data")
	}
	if cfg.Path == "" {
		cfg.Path = "/metrics"
	}
	return &cfg, nil
}

func (c *MetricsConfig) includeWriterPool() bool {
	return c.WriterPoolMetrics == nil || *c.WriterPoolMetrics
}

// MetricsServer 封装独立内部 metrics HTTP 服务（GET/HEAD 可访问，支持 mTLS 与 Basic Auth）。
type MetricsServer struct {
	cfg    *MetricsConfig
	http   *http.Server
	useTLS bool
	errCh  chan error
}

func StartMetricsServer(cfg *MetricsConfig, source prometheus.StatsSource) (*MetricsServer, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}
	if cfg.Addr == "" {
		return nil, errors.New("metrics.addr is empty")
	}
	if !strings.HasPrefix(cfg.Path, "/") {
		return nil, errors.New("metrics.path must start with /")
	}
	if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" || cfg.ClientCAFile != "" || cfg.RequireMTLS {
		if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" {
			return nil, errors.New("metrics mTLS/TLS requires both tls_cert_file and tls_key_file")
		}
		if cfg.RequireMTLS && cfg.ClientCAFile == "" {
			return nil, errors.New("metrics require_mtls requires client_ca_file")
		}
	}
	if cfg.BasicAuthUser != "" {
		if cfg.TLSCertFile == "" {
			return nil, errors.New("metrics basic auth requires tls_cert_file/tls_key_file (avoid plaintext credentials)")
		}
		if cfg.BasicAuthPassEnv == "" {
			return nil, errors.New("metrics basic_auth_password_env is empty")
		}
		if os.Getenv(cfg.BasicAuthPassEnv) == "" {
			return nil, fmt.Errorf("metrics basic auth password env %s is empty", cfg.BasicAuthPassEnv)
		}
	}

	bodyHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var stats ws.ServerStats
		if source != nil {
			stats = source.Stats()
		}
		body := prometheus.MetricsText(stats)
		if cfg.includeWriterPool() {
			body += prometheus.WriterPoolMetricsText(stats)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, body)
		}
	})

	// Basic Auth 基于环境变量读取密码，常量时间比较；未配置用户名时不启用。
	handler := bodyHandler
	if cfg.BasicAuthUser != "" {
		user := cfg.BasicAuthUser
		pass := os.Getenv(cfg.BasicAuthPassEnv)
		next := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			u, p, ok := r.BasicAuth()
			userOK := subtle.ConstantTimeCompare([]byte(u), []byte(user)) == 1
			passOK := subtle.ConstantTimeCompare([]byte(p), []byte(pass)) == 1
			if !ok || !userOK || !passOK {
				w.Header().Set("WWW-Authenticate", `Basic realm="wsx-metrics", charset="UTF-8"`)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	mux := http.NewServeMux()
	mux.Handle(cfg.Path, handler)
	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	useTLS := false
	if cfg.TLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load metrics server cert: %w", err)
		}
		tlsCfg := &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}
		if cfg.ClientCAFile != "" {
			caPEM, err := os.ReadFile(cfg.ClientCAFile)
			if err != nil {
				return nil, fmt.Errorf("read metrics client CA: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, errors.New("parse metrics client CA failed")
			}
			tlsCfg.ClientCAs = pool
			if cfg.RequireMTLS {
				tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
			} else {
				tlsCfg.ClientAuth = tls.VerifyClientCertIfGiven
			}
		}
		srv.TLSConfig = tlsCfg
		useTLS = true
	}

	m := &MetricsServer{cfg: cfg, http: srv, useTLS: useTLS, errCh: make(chan error, 1)}
	go func() {
		var err error
		if useTLS {
			err = srv.ListenAndServeTLS("", "")
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			m.errCh <- err
		}
	}()
	return m, nil
}

func (m *MetricsServer) Shutdown(ctx context.Context) error {
	if m == nil || m.http == nil {
		return nil
	}
	return m.http.Shutdown(ctx)
}

func (m *MetricsServer) Err() <-chan error {
	if m == nil {
		return nil
	}
	return m.errCh
}
```

### 5.3 启动/停止接入

```go
metricsCfg, err := loadMetricsConfig("metrics.json")
if err != nil {
    logger.Error("加载 metrics 配置失败", "error", err)
    os.Exit(1)
}
metricsSrv, err := StartMetricsServer(metricsCfg, wsSrv)
if err != nil {
    logger.Error("启动 metrics 服务失败", "error", err)
    os.Exit(1)
}

select {
case <-ctx.Done():
case err := <-metricsSrv.Err():
    if err != nil {
        logger.Error("metrics 服务异常退出", "error", err)
    }
}

shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
    logger.Error("停止 metrics 服务失败", "error", err)
}
```

### 5.4 Prometheus 抓取配置示例

```yaml
scrape_configs:
  - job_name: wsx-internal
    scheme: https
    metrics_path: /metrics
    static_configs:
      - targets: ["10.0.0.5:18081"]
    tls_config:
      ca_file: /etc/prometheus/wsx-metrics-ca.crt
      cert_file: /etc/prometheus/wsx-metrics-client.crt
      key_file: /etc/prometheus/wsx-metrics-client.key
      server_name: metrics.internal
    basic_auth:
      username: prometheus
      password_file: /etc/prometheus/wsx-metrics-password
```

### 5.5 本地验证结果（2026-12-29，自签证书/回环）

- 不携带客户端证书访问 `/metrics`：TLS 握手失败（`certificate required`），符合 mTLS 预期。
- 携带客户端证书但 Basic Auth 密码错误：HTTP **401**。
- 携带客户端证书 + 正确 Basic Auth：HTTP **200**，`Content-Type: text/plain; version=0.0.4; charset=utf-8`，包含默认 `ws_server_*` 指标与 `ws_server_writer_pool_workers`、`ws_server_space_manager_shadow_mismatches_total` 等 opt-in 指标。
- `HEAD /metrics`：200，同 Content-Type/Content-Length，无 body；非 GET/HEAD 返回 405 + Allow。
- 依赖仅 stdlib + wsx/prometheus 包；密码来自环境变量，配置文件中无明文密码。
