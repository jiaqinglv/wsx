# Kratos HTTP Server 接入指南（可运行示例）

> 验证环境：Go 1.27.5、`github.com/go-kratos/kratos/v3 v3.0.0`、`github.com/jiaqinglv/wsx`（本地工作区，`adapters/kratos`）。
> 本文旧版 `RegisterPath` + 手动 `Start` 示例已在本地实际编译运行，并通过 Kratos HTTP 路由完成 `GET /ws` WebSocket 升级（`101 Switching Protocols`）；工作树新增的 `StartHandlerOnly`/`MountedServer`/`StandaloneServer` 与 `kratos.App` 示例（`example/kratos-http`、`example/kratos-separate`）已在本工作树完成本地构建/运行验证（不构成外部签核），实际行为以当前示例代码为准。
> 实施与本地验证记录（规范对齐清单、命令与结果、剩余边界）见 [`design/kratos_conformance_2027-01-01.md`](design/kratos_conformance_2027-01-01.md)；用途：集成测试/联调可运行；正式生产放行仍需关注 [`docs/design/signoff_gap_audit_2026-12-29.md`](design/signoff_gap_audit_2026-12-29.md) 中未关闭的外部项。
>
> **2027-01-01 工作树实施（未提交）同步**：根包公开 `Server.OnBinaryMessage` 字段与 `callbackCfgMu` 已移除，示例改用 `s.SetOnBinaryMessage(...)`（`BinaryRouter.BindServer` 同样走原子快照）；默认 `heartbeat_scan_mode=index`（回退显式 `legacy`）、`server_clients_shards=16`（回退 JSON 0/显式 1）、`shared_payload_single_charge=true`（回退 JSON false/Go `SharedPayloadLegacyBilling`）、`on_connect_combined_quota=true`（回退 JSON false/Go `OnConnectCombinedQuotaLegacy`）、`client_error_report_mode=sync`（显式 `async` 可选）、未认证控制帧 `unauth_control_frame_policy=""`（默认值，语义等价 `reject`）；connect 新能力均为 opt-in（默认 legacy/同步）。**同一工作树并行新增（未提交）**：根包 `Server.StartHandlerOnly(ctx context.Context) error`、`adapters/kratos` 的 `MountedServer`/`StandaloneServer`（含 `Handler` Hijacker 检查）与 `example/kratos-http` 混合挂载示例，并更新 `example/kratos-separate` 为 `kratos.App` + `StandaloneServer`。上述为工作树实现，不构成外部签核。

## 1. 接入方式概览

v2 起根包已移除 Kratos/gin 公开类型与依赖（V2-10），Kratos 项目通过可选适配包接入：

- 根包升级入口：`ws.Server.UpgradeHTTP(w, r)`（标准库 `http.Handler`）、`ws.Server.ServeHTTP(w, r)`
- 根包生命周期入口：
  - `Start(ctx context.Context) error`：绑定配置 `addr`、启动内部 HTTP 监听/TLS watcher 与心跳/生命周期；
  - `StartHandlerOnly(ctx context.Context) error`：与 `Start` 相同的状态机/配置校验/心跳/`Stop` 生命周期，但不绑定网络监听、不启动内部 `HttpServer.Serve`/TLS watcher；`Addr()` 保持为空；配置仍须合法（执行与 `Start` 相同配置校验，含 `Addr` 非空、`HttpServer` 非空、TLS 证书文件校验等，但不会绑定 `Addr`）。handler-only 下根包 `Endpoint()` 返回状态错误（无监听端点）。`Start`/`StartHandlerOnly` 为非阻塞返回，运行期监听/Serve 错误通过 `OnError`/日志上报，不会自动让 `kratos.App` 退出（与 Kratos 内置 server Start 阻塞到错误/停止不同）；如需 App 退出需业务侧监控/自定义 wrapper。用于 Kratos HTTP 等宿主负责监听、wsx 只处理升级与协议生命周期的挂载模式。
- 适配包：`github.com/jiaqinglv/wsx/adapters/kratos`（包 `kratosadapter`，不引入 Kratos 依赖，通过结构接口满足 Kratos `transport.Server`/`transport.Endpointer`）
  - `Handler(s *ws.Server) http.Handler`：委托 `ws.Server.UpgradeHTTP`；仅当请求呈现明确 WebSocket 升级意图（GET、`Connection` 含 `upgrade`、`Upgrade: websocket` 且具备 `Sec-WebSocket-Key`/`Sec-WebSocket-Version`）且 `ResponseWriter` 不实现 `http.Hijacker` 时返回清晰的 `500` 错误（正常 Kratos `Handle` 路由保持 hijack 可用；普通带其他 `Upgrade` 头的请求不会误报）；
  - `Register(server Registrar, s *ws.Server) Registrar`（注册到 `/`）与 `RegisterPath(server Registrar, path string, s *ws.Server) Registrar`（注册到指定路径）；保留兼容；
  - `MountedServer` + `NewMountedServer(s *ws.Server) *MountedServer`：实现 `Start(context.Context) error`（调用 `StartHandlerOnly`）/`Stop(context.Context) error`，供混合挂载时交给 `kratos.Server(...)` 管理生命周期；**不实现 `Endpoint()`**，避免向注册中心发布 wsx 内部地址；
  - `StandaloneServer` + `NewStandaloneServer(s *ws.Server) *StandaloneServer`：独立监听场景；`Start`/`Stop` 委托 `ws.Server`，`Endpoint() (*url.URL, error)` 基于 `GetConfig().Addr` 返回 `ws://` 或 `wss://<配置 addr>`（配置 TLS 证书文件或自定义 TLS（`SetTLSConfig`）时为 `wss`）。Kratos App 在 `Start` 前调用 `Endpoint`，因此注册发现需要非 `:0` 的具体可拨号 `host:port`（`0.0.0.0:port` 或 `:port` 会原样成为 Endpoint host）。已 `Start` 的独立实例可通过根包 `Server.Endpoint()` 获取实际监听 `Addr()`；handler-only 下根包 `Endpoint()` 返回状态错误（无监听端点）。
- `Registrar` 仅要求 `Handle(path string, h http.Handler)`，Kratos v3 `*http.Server.Handle` 直接满足，适配包不引入 Kratos 依赖。

## 1.1 不混用路由的独立部署（推荐）

如果要求 HTTP、gRPC、WebSocket 三层完全独立，不要把 WebSocket 注册到 Kratos HTTP 路由，也不要注册为 Kratos gRPC service/method 或 gRPC 路由：

- Kratos HTTP Server：独立端口，仅承载普通 HTTP API（`/health`、`/api/v1/info`）；
- Kratos gRPC Server：独立端口，仅承载 gRPC service/method（示例为 health/reflection），不承载 WebSocket 升级；
- wsx WebSocket Server：独立端口，自己监听并处理 `Upgrade`，二进制/文本消息由 wsx 在 WebSocket 协议层内部路由，**不是 URL path 路由**：
  - 二进制：`SetOnBinaryMessage` / `BinaryRouter`（`Use`/`Handle`/`Merge`，`BindServer` 绑定）按 `ClientMessageType`；
  - 文本：`OnTextMessage` / `TextRouter`（按 `EventMessage` 的 `event_name`，`Use`/`Handle`/`Merge`，`BindServer` 绑定到 `OnTextMessage`；设置 `OnEventMessage` 时其优先级更高）；
  - 统一组合：`MessageRouter` 同时持有 Binary/Text 两侧，底层仍分别接 `SetOnBinaryMessage` 与 `OnTextMessage`；
  - 系统消息：`OnSystemMessage`。
- 不调用 `kratosadapter.Register/RegisterPath`；不使用已移除的 `Server.Router` / `Server.Upgrade(*gin.Context)`。`BinaryRouter`/`TextRouter`/`MessageRouter` 的路由键是消息类型或事件名，与 HTTP URL path 无关。
- 独立部署可用 `kratos.App` 统一生命周期与注册发现：把 `kratosadapter.NewStandaloneServer(wsSrv)` 交给 `kratos.Server(...)`（它满足 Kratos `transport.Server` + `transport.Endpointer`），由 `app.Run()` 统一启动/优雅停止三个服务，无需手工并发调用各 Server 的 `Start`/`Stop`：

```go
app := kratos.New(
	kratos.Name("wsx-kratos-separate"),
	kratos.Server(
		kratosHTTP,
		kratosGRPC,
		kratosadapter.NewStandaloneServer(wsSrv),
	),
)
if err := app.Run(); err != nil {
	logger.Error("Kratos App 退出", "error", err)
}
```

  `StandaloneServer.Endpoint()` 在 Kratos App 启动前被调用，返回 `ws://` 或 `wss://<配置 addr>`（配置 `tls_cert_file`/`tls_key_file` 或自定义 TLS 时为 `wss`）；配置 `Addr` 必须是可用于注册发现的具体可拨号 `host:port`（不能是 `:0` 临时端口，也不要使用 `0.0.0.0:port`/`:port`，否则会原样成为 Endpoint host）。已 `Start` 后（根包 `Server.Endpoint()`）可返回实际监听 `Addr()`；Kratos App 在 `Start` 前调用 `Endpoint` 时仍基于配置 `Addr`，因此配置需固定具体地址。若手工管理生命周期，仍可直接调用 `wsSrv.Start(ctx)`/`wsSrv.Stop(ctx)`（保持既有行为）。

可运行示例见 [`../example/kratos-separate/`](../example/kratos-separate/README.md)（嵌套 module，独立 HTTP `:18080`、gRPC `:19090`、WebSocket `:18081`，使用 `kratos.App` + `kratosadapter.NewStandaloneServer(wsSrv)` 管理三套独立服务，不使用 `Register/RegisterPath` 混用路由，也不把 WS 注册为 gRPC service）；HTTP middleware、gRPC interceptor、wsx `OnAuth`/消息级鉴权可按需分别配置、互不复用；`example/kratos-separate` 未配置 HTTP middleware/gRPC interceptor/OnAuth（`DefaultAcceptAuth=true` 仅演示）。若外部必须统一 443，由 Nginx/Traefik 按路径/端口分流，代码层仍保持三套独立 Server。

## 2. 可运行服务端示例（Kratos HTTP 混合挂载）

完整可运行示例见 [`../example/kratos-http/`](../example/kratos-http/README.md)（使用 `kratosadapter.RegisterPath` + `kratosadapter.NewMountedServer` + `kratos.App` + `khttp.Filter`；wsx 通过 `StartHandlerOnly` 启动，不再自建内部隐藏监听）。下面为与示例等价的最小片段（实际示例另含信号处理、Kratos logger/context/stop timeout 与文本/系统消息回调）。

目录结构：

```text
kratos-http-demo/
├── go.mod
└── main.go
```

`go.mod`（与 `example/kratos-http` 一致：仓库内示例通过 `replace` 指向本仓库；当前仓库根 `go.mod` module path 为 `github.com/jiaqinglv/wsx`（无 `/v2` 后缀），不能直接 `require ... v2.2.1`）：

```go
module github.com/jiaqinglv/wsx/example/kratos-http

go 1.27.5

require (
	github.com/go-kratos/kratos/v3 v3.0.0
	github.com/jiaqinglv/wsx v0.0.0
)

replace github.com/jiaqinglv/wsx => ../..
```

> 若示例目录放在本仓库 `example/kratos-http/` 之外，将 `replace` 改为本地路径（如 `/path/to/ws`）。正式发布接入以实际 module path/版本策略为准（当前仓库 module path 无 `/v2` 后缀）。

`main.go`：

```go
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"

	"github.com/go-kratos/kratos/v3"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	ws "github.com/jiaqinglv/wsx"
	kratosadapter "github.com/jiaqinglv/wsx/adapters/kratos"
)

func main() {
	httpAddr := flag.String("http-addr", "127.0.0.1:18080", "Kratos HTTP 监听地址（对外唯一监听）")
	demoToken := flag.String("demo-token", "demo-token", "示例握手前鉴权请求头 X-Demo-Token 期望值")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := &ws.WSConfig{
		// Addr 仅用于满足配置校验（必须非空合法），StartHandlerOnly 不会绑定该地址；
		// 对外监听与 TLS 由 Kratos HTTP Server 负责。
		Addr:              "127.0.0.1:0",
		MaxConnections:    1000,
		DefaultAcceptAuth: true, // 仅示例：开放默认认证；生产请配置 OnAuth 校验
		EnableHeartbeat:   true,
	}

	wsSrv, err := ws.NewServer(context.Background(), cfg, logger, func(s *ws.Server) {
		s.SetOnBinaryMessage(func(messageType uint32, c *ws.Client, message *[]byte) error {
			if message == nil {
				return nil
			}
			return c.SendData(ws.ClientMessageType(messageType), string(*message))
		})
	}, nil)
	if err != nil {
		logger.Error("创建 wsx Server 失败", "error", err)
		os.Exit(1)
	}

	hs := khttp.NewServer(
		khttp.Address(*httpAddr),
		// 全局关闭该 Kratos HTTP server 所有路由的 1s 请求超时（折中，见 §4）
		khttp.Timeout(0),
		// 握手前鉴权：不包装/替换 ResponseWriter，保留 http.Hijacker 供 WS 升级
		khttp.Filter(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/ws" && r.Header.Get("X-Demo-Token") != *demoToken {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				next.ServeHTTP(w, r) // 原样透传 w，不包装 ResponseWriter
			})
		}),
	)
	// khttp.Server.Handle(path, http.Handler) 是 Kratos HTTP transport 的正式路由入口；
	// RegisterPath 内部通过 Registrar.Handle 注册，绑定到 HTTP 路由而非 gRPC。
	kratosadapter.RegisterPath(hs, "/ws", wsSrv)
	hs.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// MountedServer.Start 调用 wsSrv.StartHandlerOnly：wsx 不启动内部隐藏监听；
	// MountedServer 不实现 Endpoint()，不会把 wsx 内部地址发布到注册中心。
	// 两个组件的启停均由 kratos.App 统一管理。
	app := kratos.New(
		kratos.Name("wsx-kratos-http"),
		kratos.Server(hs, kratosadapter.NewMountedServer(wsSrv)),
	)
	if err := app.Run(); err != nil {
		logger.Error("Kratos App 退出", "error", err)
		os.Exit(1)
	}
}
```

> `khttp.Server.Use(selector, middleware.Middleware)` 只作用于 Kratos 生成式 handler/`Router` Context 链路，**不会**自动包裹通过 `Handle` 注册的 WS handler；握手前鉴权/透传应使用 `khttp.Filter`（或在 adapter 外显式包装 handler）。若 Filter 包装了 `ResponseWriter` 并丢失 `http.Hijacker`，升级会失败（仅实现 `Unwrap()` 不足：gorilla/websocket v1.5.3 与 `kratosadapter.Handler` 都直接断言 `w.(http.Hijacker)`）；`kratosadapter.Handler` 仅在请求呈现明确 WebSocket 升级意图且 `ResponseWriter` 不支持 Hijack 时返回清晰的 `500` 错误，帮助定位这类中间件问题。

## 3. 运行与验证

```bash
# 构建并启动（示例为独立 module 时进入示例目录执行）
go mod tidy
go run . -http-addr 127.0.0.1:18080
```

另开终端验证：

```bash
# 1) 普通 HTTP 路由正常
curl -i http://127.0.0.1:18080/health
# 期望：HTTP/1.1 200 OK，body: ok

# 2) 无 token 访问 /ws：期望 HTTP/1.1 401 Unauthorized（握手前被 Filter 拒绝）
curl -i http://127.0.0.1:18080/ws

# 3) 带 token 通过 Kratos HTTP 路由完成 WebSocket 升级
python3 - <<'PY'
import socket, base64, os
key = base64.b64encode(os.urandom(16)).decode()
s = socket.create_connection(('127.0.0.1', 18080), timeout=3)
s.sendall((
    "GET /ws HTTP/1.1\r\n"
    "Host: 127.0.0.1:18080\r\n"
    "X-Demo-Token: demo-token\r\n"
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

也可以使用项目自带的 `connect` 客户端联调，但当前 `example/connect` CLI 只支持 `-url`/`-token`，未暴露自定义握手头参数，无法直接附加示例 Filter 要求的 `X-Demo-Token`，照抄 CLI 命令会收到 `401`。需要在客户端代码中配置 `connect.ClientConfig.HandshakeHeader`（字段类型为 `http.Header`，每次拨号前深拷贝），例如：

```go
conf := &connect.ClientConfig{
	ConnectUrl:      "ws://127.0.0.1:18080/ws",
	HandshakeHeader: http.Header{"X-Demo-Token": {"demo-token"}},
	// ... 其余配置（ID/Name/HeartbeatTime/WriteTimeout/Logger 等）
}
client, err := connect.NewWebSocketClientWithContext(ctx, conf, nil)
```

或按实际鉴权方式调整示例 Filter（例如移除 Filter 或改为与客户端能力匹配的鉴权头）。服务端 `DefaultAcceptAuth: true` 仅表示接受示例 AUTH token，不能绕过 HTTP Filter 的握手头校验。

## 4. 关键注意事项

1. **Kratos 正式路由入口与路径**（仅适用于本节及 §2 的混合挂载；§1.1 独立部署无此步骤）：`khttp.Server.Handle(path, http.Handler)` 是 Kratos HTTP transport 的正式路由入口（`RegisterPath` 通过 `Registrar.Handle` 调用），绑定到 HTTP 路由而不是 gRPC；`RegisterPath(hs, "/ws", wsSrv)` 后客户端连接 `ws://<host>:18080/ws`；若注册 `/` 则连接根路径。该路径只决定 WebSocket `Upgrade` 的 HTTP 入口，升级后的二进制/文本消息仍按消息类型/`event_name` 由 wsx 内部路由，不是 URL path 路由；不要把 WebSocket 注册到 gRPC service/method 或 gRPC 路由。不要使用已移除的 `Server.Router` / `Server.Upgrade(*gin.Context)`。
2. **`Use` 不作用于 `Handle` 路由，握手前中间件用 `khttp.Filter`**：`khttp.Server.Use(selector, middleware.Middleware)` 只作用于 Kratos 生成式 handler/`Router` Context 链路，**不会**自动包裹通过 `Handle` 注册的 WS handler。握手前鉴权/透传应使用 `khttp.Filter`（在 `khttp.NewServer` 选项传入，或在 adapter 外显式包装 handler）；Filter 中应原样透传原 `ResponseWriter`/`*http.Request`，仅做前置校验与 `next.ServeHTTP(w, r)`。
3. **Hijacker 必须保留**：`gorilla/websocket v1.5.3` 与 `kratosadapter.Handler` 都直接断言 `w.(http.Hijacker)`，仅实现 `Unwrap()` 不足以让升级成功；`khttp.Filter` 若包装 `ResponseWriter`（例如只实现 `Header/Write/WriteHeader` 的自定义 wrapper）必须显式实现或转发 `http.Hijacker`，直接不包装/原样透传 `ResponseWriter` 最安全。`kratosadapter.Handler` 仅在请求呈现明确 WebSocket 升级意图（GET、`Connection` 含 `upgrade`、`Upgrade: websocket` 且具备 `Sec-WebSocket-Key`/`Sec-WebSocket-Version`）且 `ResponseWriter` 不实现 `http.Hijacker` 时返回清晰的 `500` 错误；普通请求仅带其他 `Upgrade` 头不会被该预检查误判，正常未篡改的 Kratos `Handle` 路由保持 hijack 可用。
4. **Kratos 超时设置与影响范围**：Kratos v3 HTTP Server 默认有 1s 请求超时中间件；`khttp.Timeout(0)` 会**全局关闭同一个 Kratos HTTP server 所有路由**的超时，属于折中（会影响同一 server 上普通 HTTP 路由的超时语义）。WS 升级 handler 在 `client.Listen()` 后即返回，超时主要影响慢握手与 `OnHandshake`/`OnConnect` 回调上下文，而不是升级后连接生命周期；升级后的连接由 wsx 自己管理心跳/读超时（`EnableHeartbeat`、`idle_timeout` 等）。更规范的做法是让 WS 使用独立的 Kratos HTTP server（或独立服务/§1.1 形态），或在评估同一 server 其他 HTTP 路由可接受无全局超时后再使用 `Timeout(0)`。
5. **StrictSlash 默认重定向**：`khttp.NewServer` 默认 `StrictSlash=true`；注册 `/ws` 时访问 `/ws/` 会返回 `301` 重定向。WebSocket 客户端对 301 跟随行为不一致，客户端应使用精确路径 `/ws`（注册 `/` 时同理注意尾斜杠），或显式配置 `khttp.StrictSlash(false)` 并按自身路由策略处理。
6. **Endpoint 与注册发现**：独立部署使用 `StandaloneServer`（满足 Kratos `transport.Server` + `transport.Endpointer`）；`Endpoint() (*url.URL, error)` 基于 `GetConfig().Addr` 返回 `ws://` 或 `wss://<配置 addr>`（配置 `tls_cert_file`/`tls_key_file` 或通过 `SetTLSConfig` 配置自定义 TLS 时为 `wss`）。Kratos App 在 `Start` 前调用 `Endpoint`，因此 `StandaloneServer` 基于配置 `Addr` 生成端点，而不是等待监听后的 `Addr()`；配置地址必须是外部可拨号的具体 `host:port`（例如 `127.0.0.1:18081`），不能使用 `:0` 临时端口；`0.0.0.0:port` 或 `:port` 等配置地址会原样成为 Endpoint host，需由部署方确保注册发现使用外部可拨号的具体地址。`StandaloneServer` 已 `Start` 后也可通过根包 `Server.Endpoint()` 获取实际监听 `Addr()`（但 Kratos App 在 `Start` 前调用 `Endpoint`，因此配置仍需固定具体地址）。混合挂载使用 `MountedServer`：它不实现 `Endpoint()`，避免向注册中心发布 wsx 内部地址（对外端点由承载监听的 Kratos HTTP server 提供）；handler-only 启动后根包 `Endpoint()` 返回状态错误（无监听端点），不要用根包 `Endpoint()` 作为注册端点。
7. **wsx 生命周期与 Stop 顺序**：混合挂载用 `MountedServer`（`Start` 调用 `wsSrv.StartHandlerOnly`，`Stop` 调用 `wsSrv.Stop`）并和 Kratos HTTP server 一起交给同一个 `kratos.App` 管理；`StartHandlerOnly` 与 `Start` 执行相同配置校验（含 `Addr` 非空、`HttpServer` 非空、TLS 证书文件校验，但不会绑定 `Addr`），保持相同状态机/心跳/`Stop` 生命周期，但不绑定网络监听、不启动内部 `HttpServer.Serve`/TLS watcher，`Addr()` 保持为空；handler-only 下根包 `Endpoint()` 返回状态错误（无监听端点），混合挂载用 `MountedServer`（不实现 Endpointer）。`wsx` 的 `Start`/`StartHandlerOnly` 为非阻塞返回，运行期监听/Serve 错误通过 `OnError`/日志上报，不会自动让 `kratos.App` 退出（与 Kratos 内置 server Start 阻塞到错误/停止不同）；如需 App 退出需业务侧监控/自定义 wrapper。不要再手工 `wsSrv.Start` 或重复 `Stop`，启停顺序由 `kratos.App` 统一管理（Kratos App 停止时并发调用各 server 的 `Stop`）。独立部署用 `StandaloneServer`（`Start`/`Stop` 委托 `ws.Server`）交给 `kratos.App`；手工管理时仍可按既有方式自行 `Start`/`Stop`。WebSocket 消息仍由 wsx 内部按消息类型/`event_name` 路由。
8. **认证与安全**：`example/kratos-http` 与 `example/kratos-separate` 均开启 `DefaultAcceptAuth: true`，仅用于联调，示例未配置 HTTP middleware/gRPC interceptor/wsx `OnAuth`；实际测试/生产应按 `example/basic/main.go` 配置 `s.OnAuth` 校验 token，并按需分别配置 HTTP middleware、gRPC interceptor 与 wsx 鉴权（互不复用）。每 IP 限流、`Origin` 白名单、强制 `wss` 属网关/业务职责（见 `docs/design/scope_boundaries.md`），建议在 Kratos Filter/网关层补充（Filter 需保留/转发 Hijacker）。
9. **协议默认值**：当前默认 `protocol_version="auto"`（优先 v2，兼容 v1）、`malformed_frame_policy="strict"`；客户端需使用兼容协议（可用本仓库 `connect` 包或按协议文档实现）。
10. **慢消费者与大消息**：默认配置下 5–10% 大消息慢消费者隔离不成立，测试大 payload 时建议按场景收紧 `max_queued_bytes` / `slow_consumer_max_drops`（见 `docs/performance/slow_consumer_large_message_eval_2026-12-29.md`）。
11. **TLS/mTLS**：可由 Kratos HTTP Server 终止 TLS；若需要 wsx 侧 `RequireTLS`，需确保 Kratos 传递的请求/TLS 状态满足校验，部署侧证书链/代理/SNI 透传需在集成环境单独验证。
12. **正式生产前**：仍需完成生产长期 shadow、部署侧 mTLS/SNI 长稳、独立 driver/目标硬件复测与正式评审签字等外部项；Kratos 接入示例正确不代表生产放行已签核。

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
  "writer_pool_metrics": true,
  "broadcast_metrics": true,
  "callback_metrics": false
}
```

- `addr` 只绑定回环或内网地址（如 `127.0.0.1:18081` / 内网卡 IP:18081），不要绑 `0.0.0.0` 或对公网暴露；仍需防火墙/安全组/NetworkPolicy 只允许 Prometheus 访问。
- `require_mtls=true` 强制校验客户端证书（`ClientAuth=RequireAndVerifyClientCert`，CA 为 `client_ca_file`），配置了 `tls_cert_file`/`tls_key_file` 才启用 HTTPS。
- `basic_auth_password_env` 指定保存密码的环境变量名（由 systemd/Secret/K8s Secret 注入），密码不写入配置文件；**启用 Basic Auth 必须同时启用 TLS**，避免明文凭据；mTLS 与 Basic Auth 可同时启用（双重校验）。
- `writer_pool_metrics` 为 `*bool`：缺省/null 默认 `true`，合并输出 `prometheus.WriterPoolMetricsText`（27 个 WriterPool 指标 + `space_manager_shadow_mismatches_total`，共 28 项）；显式 `false` 只移除这部分（仍输出默认指标与广播指标）。
- `broadcast_metrics` 为 `*bool`：缺省/null 默认 `true`，合并输出 `prometheus.BroadcastMetricsText`（同步/异步广播阶段耗时、队列等待/深度、批次/排空等 opt-in 指标）；显式 `false` 只移除这部分。
- `callback_metrics` 为 `*bool`（可选）：缺省/null 或 `false` 时**不合并** `prometheus.CallbackMetricsText`，仅显式 `true` 才追加回调观测指标（`ws_server_callback_*`）；这是有意保持默认关闭的 opt-in，与 `writer_pool_metrics`/`broadcast_metrics`（nil 默认 `true`）不同。
- 默认输出合并顺序为 `prometheus.MetricsText` + `prometheus.WriterPoolMetricsText` + `prometheus.BroadcastMetricsText`（各段均不自动注册、默认 `prometheus.MetricsText`/`Handler` 输出不变）；`callback_metrics=true` 时再追加 `prometheus.CallbackMetricsText`。
- 配置解析使用 `DisallowUnknownFields` 严格校验；缺少 TLS 证书/CA/密码环境变量时启动失败而非静默降级。

### 5.2 使用可选包 `prometheus/metricsadmin`

已提供可直接复用的包 `github.com/jiaqinglv/wsx/prometheus/metricsadmin`（`metricsadmin.go`）：

- `metricsadmin.LoadConfig(path)`：`path` 是**配置文件路径**（读取 `metrics.json`），严格加载 JSON（`DisallowUnknownFields` + 尾随数据校验，文件缺失/尾随数据报错）；配置内 `path` 字段为空时默认 `/metrics`（不是 `LoadConfig` 参数默认值）。
- `metricsadmin.Start(cfg, source)`：`cfg==nil` 或 `Enabled=false` 返回 `(nil, nil)`；同步绑定 listener 并后台服务 HTTP，配置错误/证书错误/监听失败直接返回 error；
- `Server.Addr()` 返回实际监听地址；`Server.Shutdown(ctx)` 优雅关闭；`Server.Err()` 返回运行期 `Serve` 异步错误（缓冲 1）；
- 自动合并输出 `prometheus.MetricsText(stats)` + `prometheus.WriterPoolMetricsText(stats)` + `prometheus.BroadcastMetricsText(stats)`；`writer_pool_metrics=false`/`broadcast_metrics=false` 可分别关闭后两者；`callback_metrics=true` 时追加 `prometheus.CallbackMetricsText(stats)`（nil/缺省默认 false，不合并回调指标）；
- 安全实现：TLS 1.2+、`require_mtls=true` 时 `ClientAuth=RequireAndVerifyClientCert`、Basic Auth 密码从环境变量读取并用 `subtle.ConstantTimeCompare` 比较（失败 401 + `WWW-Authenticate`）；`http.Server` 已配置 `ReadHeaderTimeout=5s`、`ReadTimeout=10s`、`WriteTimeout=10s`、`IdleTimeout=60s`。

单元测试位于 `prometheus/metricsadmin/metricsadmin_test.go`，覆盖配置校验、禁用/错误路径、GET/HEAD/405/404、Basic Auth（无认证/错用户/错密码/正确）、真实 TLS 与 mTLS 握手（无客户端证书拒绝、有效客户端证书 + Basic Auth 200）、可选客户端证书 `VerifyClientCertIfGiven`、Serve 错误通道与优雅关闭；`go test -race -count=1 ./prometheus/metricsadmin` 通过，语句覆盖率 100%（含 `callback_metrics` 默认关闭/显式开启行为测试）。

### 5.3 启动/停止接入

```go
import "github.com/jiaqinglv/wsx/prometheus/metricsadmin"

metricsCfg, err := metricsadmin.LoadConfig("metrics.json")
if err != nil {
	logger.Error("加载 metrics 配置失败", "error", err)
	os.Exit(1)
}
metricsSrv, err := metricsadmin.Start(metricsCfg, wsSrv)
if err != nil {
	logger.Error("启动 metrics 服务失败", "error", err)
	os.Exit(1)
}

var metricsErr <-chan error
if metricsSrv != nil {
	metricsErr = metricsSrv.Err()
	logger.Info("metrics 服务已启动", "addr", metricsSrv.Addr(), "path", metricsCfg.Path)
}

select {
case <-ctx.Done():
case err := <-metricsErr:
	if err != nil {
		logger.Error("metrics 服务异常退出", "error", err)
	}
}

shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if metricsSrv != nil {
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("停止 metrics 服务失败", "error", err)
	}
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
- 自动化验证：`go test -race -count=1 ./prometheus/metricsadmin` 通过（含真实 mTLS 握手与 Basic Auth 测试，语句覆盖率 100%）。
