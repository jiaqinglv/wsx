# Kratos HTTP / gRPC / WebSocket 三套独立服务示例

本示例演示**不混用路由**的接入形态，并使用 `kratos.App` 统一管理三套 `transport.Server` 的生命周期与信号：

- `Kratos HTTP`：独立端口，仅注册普通 HTTP API；
- `Kratos gRPC`：独立端口，仅注册 gRPC 服务（示例使用 Kratos 自动注册的 health/reflection）；
- `wsx WebSocket`：独立端口，由 wsx 自己监听并处理 `Upgrade`，二进制/文本消息由 wsx 内部路由分发；
  wsx Server 通过 `kratosadapter.NewStandaloneServer(wsSrv)` 包装为 Kratos `transport.Server` + `transport.Endpointer`（`Start`/`Stop` 委托 `ws.Server`，不创建额外隐藏监听）。

本示例使用 `adapters/kratos` 的 `NewStandaloneServer` 包装独立监听；**不使用** `adapters/kratos` 的 `Register`/`RegisterPath` 把 WebSocket 挂进 Kratos HTTP/gRPC 路由，也**不注册**到 gRPC service。

`kratos.New(kratos.Name("kratos-separate"), kratos.Server(kratosHTTP, kratosGRPC, kratosadapter.NewStandaloneServer(wsSrv)))` + `app.Run()` 统一启动/停止三套服务，不再手动起 goroutine 调用各 Server 的 `Start`/`Stop`。

> `StandaloneServer.Endpoint()` 基于配置 `ws-addr` 返回 `ws://` 或 `wss://`（配置 `tls_cert_file`/`tls_key_file` 时为 `wss`）；Kratos App 在 `Start` 前调用 `Endpoint`，因此使用动态 `:0` 临时端口不适合注册发现，示例保持固定具体地址。

## 运行

本目录是独立嵌套 module，不在根模块 `go test ./...` 范围内：

```bash
cd example/kratos-separate
go run .
```

默认监听：

| 服务 | 地址 | 用途 |
|---|---|---|
| Kratos HTTP | `127.0.0.1:18080` | `/health`、`/api/v1/info` |
| Kratos gRPC | `127.0.0.1:19090` | gRPC health/reflection |
| wsx WebSocket | `127.0.0.1:18081` | WebSocket 独立入口（路径 `/`） |

可用参数覆盖：

```bash
go run . -http-addr 127.0.0.1:18080 -grpc-addr 127.0.0.1:19090 -ws-addr 127.0.0.1:18081
```

## 验证

```bash
# HTTP API（只走 Kratos HTTP，不涉及 WS）
curl http://127.0.0.1:18080/health
curl http://127.0.0.1:18080/api/v1/info

# WebSocket（只走 wsx 独立端口；在仓库根目录运行客户端示例）
go run ./example/connect -url ws://127.0.0.1:18081/ -token demo-token

# gRPC health（可选，使用 grpcurl）
grpcurl -plaintext 127.0.0.1:19090 grpc.health.v1.Health/Check
```

## 路由边界

```text
Kratos HTTP  :18080   /health、/api/v1/info        普通 HTTP API
Kratos gRPC  :19090   grpc.health.v1.Health/*      gRPC API（不是 WebSocket）
wsx WS       :18081   /                            Upgrade 后：二进制/文本/系统消息
```

- 三者可按需分别配置中间件/拦截器/回调且互不复用：Kratos HTTP middleware 只作用于 HTTP API，gRPC interceptor 只作用于 gRPC，wsx `OnAuth`/`SetOnBinaryMessage`/`OnTextMessage`/`OnSystemMessage` 只处理 WebSocket；
- 本示例实际未配置 HTTP middleware / gRPC interceptor，且 `DefaultAcceptAuth=true` 未配置 `OnAuth`（仅简化演示）；生产需按需为 HTTP/gRPC 补充中间件/拦截器，并为 WebSocket 配置 `OnAuth`；
- 三者各自监听、各自 TLS，由 `kratos.App` 统一启停（退出时并发 `Stop` 各 Server，带 5s 停止超时）；生产若需统一 443，由 Nginx/Traefik 等反向代理按路径/端口分流，代码层仍保持独立。

> 本示例为本地联调用途，`DefaultAcceptAuth=true` 仅用于简化演示；生产必须配置 `OnAuth` 校验 token/签名/过期，并分别配置 HTTP/gRPC/WS 的 TLS、限流与鉴权。本示例不构成外部签核。
