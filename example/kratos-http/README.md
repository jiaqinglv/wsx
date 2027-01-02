# Kratos HTTP 混合挂载 WebSocket 示例

本示例演示 **Kratos HTTP 混合挂载** 形态：wsx WebSocket 只占用 Kratos HTTP Server 的一个路由入口（固定 `/ws`），不单独监听端口。

- 唯一对外监听：`khttp.Server`（默认 `127.0.0.1:18080`），同时提供 `/health` 普通 HTTP API 与 `/ws` 升级入口；
- `kratosadapter.RegisterPath(khttpSrv, "/ws", wsSrv)` 只注册 HTTP 路由；升级后的二进制/文本/系统消息由 wsx 按消息类型/`event_name` 在协议层内部路由，**不是 URL path 路由**；
- `kratosadapter.NewMountedServer(wsSrv)` 满足 Kratos `transport.Server`：`Start` 调用 `ws.Server.StartHandlerOnly`（只启动状态机/心跳，**不绑定监听**），`Stop` 调用 `ws.Server.Stop`；它不实现 `Endpoint()`，不会向注册中心发布 wsx 内部地址；
- 不把 WebSocket 注册到 gRPC，也不混用 gRPC/HTTP 路由；
- 握手前鉴权由 `khttp.Filter` 完成：仅对 `/ws` 检查 `X-Demo-Token` 请求头（其他路径直接放行），不包装/替换 `http.ResponseWriter`，保留 `http.Hijacker` 供 Upgrade 使用；
- 使用 `kratos.App` 统一启动/停止与信号管理（`kratos.New(kratos.Name("kratos-http"), kratos.Server(khttpSrv, kratosadapter.NewMountedServer(wsSrv)))` + `app.Run()`），不再手动调用 `wsSrv.Start` 或另起 goroutine 启停。

`WSConfig.Addr` 设为 `"127.0.0.1:0"` 仅用于满足配置校验；handler-only 模式下 `StartHandlerOnly` 不会绑定该地址，也不会自行开启 `127.0.0.1:0` 监听（`wsSrv.Addr()` 保持为空）。

## 运行

本目录是独立嵌套 module，不在根模块 `go test ./...` 范围内：

```bash
cd example/kratos-http
go run .
```

可用参数：

```bash
go run . -http-addr 127.0.0.1:18080 -demo-token demo-token
```

- `-http-addr`：Kratos HTTP 监听地址，默认 `127.0.0.1:18080`；
- `-demo-token`：握手前鉴权请求头 `X-Demo-Token` 的期望值，默认 `demo-token`（仅本地示例，生产请使用真实鉴权）。

WebSocket 路径固定为 `/ws`；客户端连接 `ws://127.0.0.1:18080/ws` 并在握手请求头携带 `X-Demo-Token: demo-token`。

## 验证

```bash
# 1) 普通 HTTP 路由：期望 200，body 为 ok
curl -i http://127.0.0.1:18080/health

# 2) 无 token 访问 /ws：期望 401 Unauthorized（握手前被 Filter 拒绝）
curl -i http://127.0.0.1:18080/ws

# 3) 带 token 发起 WebSocket 握手：期望 HTTP/1.1 101 Switching Protocols
python3 - <<'PY'
import base64, os, socket
key = base64.b64encode(os.urandom(16)).decode()
s = socket.create_connection(("127.0.0.1", 18080), timeout=3)
s.sendall((
    "GET /ws HTTP/1.1\r\n"
    "Host: 127.0.0.1:18080\r\n"
    "X-Demo-Token: demo-token\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    f"Sec-WebSocket-Key: {key}\r\n"
    "Sec-WebSocket-Version: 13\r\n\r\n"
).encode())
print(s.recv(4096).decode(errors="replace").split("\r\n")[0])
# 期望：HTTP/1.1 101 Switching Protocols
s.close()
PY
```

`example/connect` CLI 当前只暴露 `-url`/`-token`，**不暴露自定义握手头参数**，无法直接附加本示例要求的 `X-Demo-Token` 握手头（直接运行会得到 401 Unauthorized）；如需使用 `connect` 客户端联调，请在客户端代码中通过 `connect.ClientConfig.HandshakeHeader`（类型为 `http.Header`）添加 `X-Demo-Token`，或调整本示例 Filter 的鉴权方式。本示例的验证以 Python 握手脚本（上方）或支持自定义握手头的客户端为准。

在客户端代码中附加握手头的示例（`connect.ClientConfig` 字段，需 `import "net/http"`）：

```go
conf := &connect.ClientConfig{
	ConnectUrl: "ws://127.0.0.1:18080/ws",
	HandshakeHeader: http.Header{
		"X-Demo-Token": []string{"demo-token"},
	},
	// 其余字段（ID/Name/Logger 等）按需填写
}
```

## Kratos 规范注意点

1. **`khttp.Use` 不作用于 `Handle` 路由**：`khttp.Server.Use(selector, middleware.Middleware)` 只作用于 Kratos 生成式 handler/`Router` Context 链路，不会自动包裹通过 `Handle` 注册的 WS handler；握手前鉴权/透传应使用 `khttp.Filter`（或在 adapter 外显式包装 handler）。
2. **Filter 必须保留 Hijacker**：本示例 Filter 直接原样透传 `w`（`next.ServeHTTP(w, r)`），不包装/替换 `ResponseWriter`；若包装后丢失 `http.Hijacker`，WebSocket Upgrade 会失败。
3. **`Timeout(0)` 是全局折中**：Kratos v3 HTTP Server 默认 1s 请求超时；`khttp.Timeout(0)` 会关闭同一 Server 上**所有路由**的超时（普通 HTTP API 同样失去该超时保护），用于避免慢握手/`OnHandshake`/`OnConnect` 被默认超时中断。更严格的做法是为 WS 使用独立 Kratos HTTP Server。
4. **StrictSlash 默认行为**：`khttp.NewServer` 默认 `StrictSlash=true`，注册 `/ws` 时访问 `/ws/` 会返回 `301` 重定向到 `/ws`；Filter 按精确路径 `r.URL.Path == "/ws"` 校验，因此 `/ws/` 不经鉴权直接进入路由层得到 `301`，重定向后的 `/ws` 仍需携带 `X-Demo-Token`。客户端应直接使用精确路径 `/ws`。
5. **`MountedServer` 不注册 `Endpoint()`**：混合挂载对外端点由承载监听的 Kratos HTTP Server 提供，避免把 wsx 内部地址发布到注册中心。
6. **无隐藏 listener**：`MountedServer.Start` 调用 `StartHandlerOnly`，wsx 不绑定网络监听、不启动内部 `HttpServer.Serve`/TLS watcher；监听与 TLS 完全由 Kratos HTTP Server 负责。
7. **不混用路由**：WS 仅通过 HTTP `Handle("/ws", ...)` 挂载升级入口，升级后按消息类型/`event_name` 由 wsx 内部路由，不是 URL path 消息路由；不要注册到 gRPC service/method。

> 本示例为本地联调用途，`DefaultAcceptAuth=true`、明文 `ws://` 与示例 token 仅用于简化演示；生产必须配置 `OnAuth` 校验 token/签名/过期，并在网关/Kratos 层补充 TLS、限流与 `Origin` 白名单。本示例不构成外部签核。
