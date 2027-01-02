# Kratos 设计规范对齐实施与验证记录（2027-01-01）

> **状态：仓库内实现与本地验证记录（工作树未提交）。** 本文记录按 Kratos v3（`github.com/go-kratos/kratos/v3 v3.0.0`）设计规范对 wsx Kratos 接入方式做的收敛与验证；**不构成外部签核、生产放行或 P4 阻断解除**。未伪造外部证据、性能测量或签名。

## 1. 背景与目标

接入检查发现原 `adapters/kratos` + 示例在路由接入层基本可用，但存在与 Kratos 惯用设计不一致之处：

| 项目 | Kratos 设计规范/行为 | 实现前 | 当前实现 |
|---|---|---|---|
| HTTP 路由注册 | `khttp.Server.Handle(path, http.Handler)` 为 HTTP transport 正式入口 | 已通过 `Registrar.Handle` 接入 | 保持；新增 `Handler` 仅对明确 WebSocket 升级意图做 Hijacker 预检查 |
| 生命周期/监听所有权 | transport 应拥有 listener，由 `kratos.App` 统一启停 | 混合挂载仍调用 `wsSrv.Start`，额外绑定 `127.0.0.1:0` 隐藏监听 | 新增根包 `StartHandlerOnly`（不监听）；`MountedServer` 接入 `kratos.App`，无隐藏 listener |
| `transport.Server` 兼容 | `Start(context.Context) error` / `Stop(context.Context) error` | wsx Server 结构兼容但未统一包装 | `MountedServer`（仅 Server，不实现 Endpointer）与 `StandaloneServer`（Server + Endpointer）结构兼容，适配包不引入 Kratos 依赖 |
| 注册发现 Endpoint | App 在 `Start` 前调用 `Endpointer.Endpoint()` | 无独立包装；混合模式无端点语义 | `StandaloneServer.Endpoint()` 复用根包 `Server.Endpoint()`（含 TLS 证书文件与自定义 TLS → `wss://`）；`MountedServer` 不实现 `Endpoint()` |
| HTTP 中间件 | `khttp.Use` 仅作用于生成式 handler/`Router` Context 链路；`Handle` 路由需用 `khttp.Filter` | 文档未明确 | `khttp.Filter` 做非包装式握手前鉴权；`Handle` 注册的 WS handler 不依赖 `Use` |
| Hijacker | WebSocket 升级要求 `ResponseWriter` 直接实现 `http.Hijacker`（gorilla/websocket v1.5.3 直接断言；仅 `Unwrap()` 不足） | 无预检查；包装 writer 失败难以定位 | `Handler` 对“明确 WebSocket 升级意图”且 writer 不支持 Hijacker 返回清晰 500；其余请求保持 wsx 原有 4xx 语义；文档说明 Filter 必须保留/转发 Hijacker |
| Kratos 请求超时 | 默认 1s HTTP 超时；`khttp.Timeout(0)` 全局关闭同一 server 所有路由超时 | 建议直接用 `Timeout(0)` 未说明全局影响 | 文档与示例明确折中与影响范围（主要影响慢握手/`OnHandshake`/`OnConnect` 上下文，升级后连接由 wsx 管理） |
| StrictSlash | 默认 `StrictSlash=true`，`/ws/` 301 重定向 | 未说明 | 文档与示例说明客户端应使用精确 `/ws` |
| 生命周期错误语义 | Kratos 内置 server 的 `Start` 阻塞至停止/错误 | wsx `Start` 非阻塞返回 | 保持 wsx 非阻塞契约；文档明确运行期监听/Serve 错误经 `OnError`/日志上报，不会自动让 `kratos.App` 退出 |

## 2. 实现清单

### 2.1 根包

- `server.go`
  - 新增 `func (ws *Server) StartHandlerOnly(ctx context.Context) error`：与 `Start` 共用 `start(ctx, handlerOnly bool)`，保持相同状态机/配置校验/心跳/`Stop` 生命周期；`handlerOnly=true` 时不调用 `listen`、不启动 `HttpServer.Serve`/TLS watcher、显式清空 `Addr()`。
  - 新增 `handlerOnly` 标记：handler-only 启动成功后 `(*Server).Endpoint()` 返回 `ErrorCategoryServer/ErrorCodeState` 状态错误（无监听端点）；`EndpointForRequest` 有请求 Host 时保持原有按请求生成行为。
  - `isTLSConfigured()` 纳入 `customTLSConfig() != nil`（`SetTLSConfig` 自定义 TLS 也返回 `wss://`）。
  - `lc.Start()` 失败时关闭已创建 listener 并清空 `addr`。
- 测试：`server_handler_only_test.go`、`endpoint_tls_custom_test.go`（根包 `go test -cover .` 100.0%）。

### 2.2 `adapters/kratos`

文件：`adapters/kratos/kratos.go`、`kratos_test.go`、`transport_test.go`。

- `Handler(s)`：保留 nil server→503、无 Upgrade→委托 `UpgradeHTTP` 原语义；仅当请求为明确 WebSocket 升级意图（`GET`、`Connection` 含 `upgrade` token、`Upgrade: websocket`、`Sec-WebSocket-Key`/`Sec-WebSocket-Version` 非空）且 `w` 不实现 `http.Hijacker` 时返回 500 `websocket upgrade requires http.Hijacker`。
- `MountedServer` / `NewMountedServer`：`Start` 调用 `StartHandlerOnly`，`Stop` 委托 `ws.Server.Stop`；不实现 `Endpoint()`（避免向注册中心发布内部地址）。
- `StandaloneServer` / `NewStandaloneServer`：`Start`/`Stop` 委托 `ws.Server`；`Endpoint()` 复用 `ws.Server.Endpoint()`（`ws://`/`wss://`，支持 TLS 证书文件与自定义 TLS；已 Start 后使用实际监听地址，未 Start 时回退配置 `Addr`）。
- 既有 `Registrar`/`Handler`/`Register`/`RegisterPath` 兼容；无新增 Kratos 依赖。

### 2.3 示例

- `example/kratos-separate`：改用 `kratos.App`（`kratos.New(kratos.Name(...), kratos.Server(kratosHTTP, kratosGRPC, kratosadapter.NewStandaloneServer(wsSrv)))` + `app.Run()`）统一三套独立服务生命周期；不再使用 `Start` 手动启停；WS 不注册到 Kratos HTTP/gRPC 路由，也不使用 `Register/RegisterPath` 混挂。
- `example/kratos-http`：新增 Kratos HTTP 混合挂载示例：`RegisterPath` 挂载 `/ws`、`kratosadapter.NewMountedServer(wsSrv)` 提供 handler-only 生命周期、`kratos.App` 统一启停、`khttp.Filter` 非包装式握手前 `X-Demo-Token` 鉴权（不替换 `ResponseWriter`，保留 Hijacker）、`khttp.Timeout(0)` 全局折中说明。
- 示例均为嵌套 module，不在根模块 `go test ./...` 范围。

### 2.4 文档

- `docs/kratos_integration.md`：接入方式、混合/独立示例、Kratos 规范注意点（`Handle`/`Use` vs `Filter`/Hijacker/Timeout/StrictSlash/Endpoint/生命周期/运行期错误）。
- `docs/README.md`、`README.md`、`example/README.md`：API/示例/索引同步。
- `CHANGELOG.md`：记录本轮改动与文档/示例对齐，并修正旧 Kratos 条目与新实现矛盾。
- `docs/design/kratos_deployment_validation_2026-12-29.md`：文首历史说明（旧 `Addr=127.0.0.1:0` 内部监听方式的历史记录；当前复现应使用 `StartHandlerOnly`/`MountedServer`）。
- 本文：设计规范对齐实施与验证记录。

## 3. 验证记录（本地执行）

以下均为本地执行结果（工作树未提交），不替代外部环境验证/正式签核：

- 根包全量测试与覆盖率：
  - `go test -count=1 ./...`：通过
  - `go test -count=1 -cover .`：`coverage: 100.0% of statements`（约 44s）
- 适配包：
  - `go test -count=1 ./adapters/kratos`：通过
  - `go test -count=1 -cover ./adapters/kratos`：`coverage: 100.0% of statements`
  - `go test -race -count=1 ./adapters/kratos`：通过
  - `go test -race -count=1 -run 'TestServerStartHandlerOnly|TestServerEndpointCustomTLSConfig' .`：通过
  - `go vet ./adapters/kratos`、`go vet .`：通过
- 示例（离线 `GOPROXY=off GOSUMDB=off`）：
  - `example/kratos-separate`、`example/kratos-http`：`go build -mod=readonly ./...`、`go vet ./...`、`go test -count=1 ./...` 通过（无测试文件）
  - 本地联调：`kratos-http` `/health` 200、无 token `/ws` 401、带 `X-Demo-Token: demo-token` WebSocket 握手 101、`/ws/` 301；`kratos-separate` `/health` 200、`/api/v1/info` 200、独立 WS 端口握手 101；SIGTERM 后正常退出、无残留进程
- 仓库检查：
  - `go run scripts/releasecheck/main.go`：`releasecheck: OK`
  - `python3 .github/scripts/p0_matrix_check.py`：`P0-MATRIX-CHECK OK`
  - `git diff --check`：通过

## 4. 剩余边界与未改变项

- **非阻塞 Start**：wsx `Start`/`StartHandlerOnly` 在启动 goroutine 后返回；运行期 listener/Serve 错误通过 `OnError`/日志上报，不会自动触发 `kratos.App` 退出。如需严格 Kratos 风格错误退出，需要业务侧监控/自定义 wrapper。
- **Endpoint 时机**：Kratos App 在 `Start` 前调用 `Endpointer.Endpoint()`；`StandaloneServer` 此时基于配置 `Addr` 生成端点，`Addr` 必须是具体可拨号地址（不用 `:0`；`:port`/`0.0.0.0:port` 会原样成为 host，不适合直接用于注册发现）。Start 后根包 `Endpoint()` 使用实际监听地址。
- **handler-only 配置校验**：`StartHandlerOnly` 仍执行与 `Start` 相同校验（`Addr` 合法非空、`HttpServer` 非空、TLS 证书文件校验），只是不绑定 `Addr`；`Addr()` 为空且 `Endpoint()` 返回状态错误。
- **注册发现**：混合挂载 `MountedServer` 不实现 `Endpoint()`；对外端点由承载监听的 Kratos HTTP Server 提供。独立部署可由 `StandaloneServer` 提供、或由调用方通过 `kratos.Endpoint(...)` 显式指定。
- **外部项不变**：生产长期 shadow、部署侧 mTLS/SNI 长稳、独立 driver/目标硬件复测与正式评审签核仍 `NOT EXECUTED`；P4 阻断状态保持不变。

## 5. 参考

- [`docs/kratos_integration.md`](../kratos_integration.md)
- [`docs/design/kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)
- [`example/kratos-separate/README.md`](../../example/kratos-separate/README.md)
- [`example/kratos-http/README.md`](../../example/kratos-http/README.md)
- [`adapters/kratos/kratos.go`](../../adapters/kratos/kratos.go)
- [`server.go`](../../server.go)（`StartHandlerOnly`）
