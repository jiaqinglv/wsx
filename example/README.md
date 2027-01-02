# 示例

本目录提供可直接运行的 WebSocket 示例：

- `kratos-separate/`：Kratos HTTP（`:18080`）、Kratos gRPC（`:19090`）、wsx WebSocket（`:18081`）三套独立入口示例，使用 `kratos.App` 统一启停，wsx 独立服务通过 `kratosadapter.NewStandaloneServer` 包装（满足 Kratos `transport.Server` + `transport.Endpointer`，`Endpoint()` 基于配置 addr 返回 `ws://`/`wss://`，因此需配置固定具体非 `:0` 地址）；使用 `adapters/kratos` 的 `NewStandaloneServer`，不使用其 `Register`/`RegisterPath` 把 WS 挂进 Kratos HTTP/gRPC 路由，也不注册到 gRPC service；二进制/文本由 wsx 内部按消息类型/`event_name` 路由而非 URL path；嵌套 module 见目录 README
- `kratos-http/`：Kratos HTTP 混合挂载示例（唯一 Kratos HTTP 监听，固定 `/ws` 路由入口 + `/health` 普通 API）；使用 `kratosadapter.RegisterPath` 挂载升级入口、`kratosadapter.NewMountedServer`（调用 `StartHandlerOnly`，无隐藏监听，不注册 `Endpoint()`）与 `kratos.App` 管理生命周期，`khttp.Filter` 做非包装式握手前鉴权（保留 `Hijacker`），`khttp.Timeout(0)` 为全局超时折中；升级后的二进制/文本消息仍由 wsx 内部按消息类型/`event_name` 路由而非 URL path；嵌套 module 见目录 README
- `basic/`：加载配置文件创建服务器，演示认证、二进制消息、文本消息、系统消息与生命周期管理；认证成功后会发送一条 `news` 系统事件供客户端示例订阅（认证回调通过 `c.ReName(...)` 更新客户端名称）
- `space/`：创建空间（示例默认房间名为 `"lobby"`：`ws.NewSpace("lobby", ...)`，处理器保存创建时名称快照而非重复硬编码），认证成功后加入空间，并将自定义二进制消息（类型 100）广播给空间内其他客户端（需至少两个客户端才能观察到广播；可用 `-addr` 覆盖默认监听地址）
- `connect/`：使用 `connect` 子包作为客户端连接服务器、认证、订阅事件并发送文本/二进制消息（`NewWebSocketClient*` 构造只拨号、不自动监听；示例先注册事件/回调，再调用 `Start()`，最后发送 AUTH）
- `reconnect/`：使用 `connect.ReconnectClient` 演示断线自动重连、重新认证与事件动态代理重绑定（`NewReconnectClient` 只构造不拨号/认证/监听，示例先注册事件/回调再调用 `Start()`；`AuthProvider` 每次建连/重连动态生成带当前时间戳的认证数据，静态 `AuthData` 会原样重放旧载荷/时间戳；默认抖动 0.3、稳定期 30s；认证帧网络写失败可重试，`AuthProvider` 错误不可重试；显式关闭在存在当前会话时触发一次 `OnClose`；不恢复服务端会话/ID/空间状态与未发送消息）
- `config.json`：`basic` 示例使用的严格 JSON 配置（显式写出 `protocol_version="auto"`、`malformed_frame_policy="strict"`、`space_manager_mode="manager"`、`heartbeat_scan_mode="index"`、`shared_payload_single_charge=true`、`server_clients_shards=16`、`on_connect_combined_quota=true`、`client_error_report_mode="sync"` 等当前默认安全项）
- `config.security.json`：默认安全策略配置基线（失败关闭：`require_tls=true`、`default_accept_auth=false`、`allow_all_origins=false`、`trust_proxy=false`、严格协议/畸形帧/未认证控制帧拒绝、`event_name_whitelist`、每连接/全局队列预算、慢消费者隔离、回调超时/并发控制、异步停止通知与日志采样；当前默认 `heartbeat_scan_mode=index`、`heartbeat_scan_shards=64`、`shared_payload_single_charge=true`、`server_clients_shards=16`、`on_connect_combined_quota=true`、`client_error_report_mode=sync` 显式写出，`space_broadcast_async_enabled` 未开启（默认 false，同步广播基线））
- `config.security-scale.json`：安全大连接规模模板（在 `config.security.json` 严格安全基线上将 `auth_timeout_seconds` 调为 `30`，并显式固定 `heartbeat_scan_shards=64`、`server_clients_shards=16`、`space_broadcast_async_enabled=false`；`heartbeat_scan_mode=index`、`shared_payload_single_charge=true`、`on_connect_combined_quota=true`、`client_error_report_mode=sync` 与严格安全项保持；明确保持同步广播基线，证书字段仍为空需部署注入）
- `config.performance.json`：性能优化配置（心跳分桶索引 `heartbeat_scan_mode=index`、`heartbeat_scan_shards=64`、`server_clients_shards=16`、空间异步广播与认证执行器、共享帧单次计费 `shared_payload_single_charge=true`、`on_connect_combined_quota=true`、`client_error_report_mode=sync`、异步停止通知、较大发送队列/并发参数与日志采样；保持严格协议与认证默认）

## 运行

先启动基础服务端：

```bash
go run ./example/basic -config example/config.json
```

另开终端运行客户端：

```bash
go run ./example/connect -url ws://127.0.0.1:8080/ -token demo-token
```

使用配置文件模板（`security` 基线默认 `require_tls=true` 且未内置证书，需要先填写 `tls_cert_file`/`tls_key_file`，或仅在可信 TLS 终止代理后通过 `trust_proxy` + `trusted_proxies` 使用，否则明文升级会被拒绝）：

```bash
go run ./example/basic -config example/config.security.json
go run ./example/basic -config example/config.security-scale.json
go run ./example/basic -config example/config.performance.json
```

配置选择指引：默认/中小连接数与强合规场景使用 `config.security.json`（当前默认 `auth_timeout_seconds=10`、`heartbeat_scan_mode=index`、`heartbeat_scan_shards=64`、`server_clients_shards=16`、`shared_payload_single_charge=true`、`on_connect_combined_quota=true`、`client_error_report_mode=sync`、`space_broadcast_async_enabled=false`；旧扫描/单分片/旧计费/旧配额/异步错误上报均可用显式配置回退）；目标为 1 万级 TLS 大连接且需保持严格安全基线时使用 `config.security-scale.json`（在上述严格基线基础上将 `auth_timeout_seconds` 调为 `30`，并显式固定 `heartbeat_scan_shards=64`、`server_clients_shards=16`、`space_broadcast_async_enabled=false`，其余安全项与同步广播基线不变，如需异步广播需压测评审后显式 opt-in `space_broadcast_async_enabled=true`）；追求 ws/高扇出吞吐并接受异步广播与较大队列/并发调优时使用 `config.performance.json`。`config.security-scale.json` 的 30s 认证超时用于吸收 TLS 握手爬坡耗时，不降低认证/同源/协议严格性，默认 `config.security.json` 的 10s 仍保持不变。

10k TLS 安全配置爬坡建议：禁止突发大批量建连，应按批次/低并发爬坡（推荐并发拨号 worker=16，累计档位 `100 → 300 → 1000 → 2000 → 5000 → 10000`，每档等待认证完成并保持一小段时间再追加下一档），并同时监控认证超时/失败率与握手耗时；`auth_timeout_seconds` 从连接完成升级/`OnConnect` 后开始计时，必须覆盖目标负载下 TLS 握手排队/回调认证的总耗时长尾（`config.security-scale.json` 的 30s 用于吸收大连接 TLS 握手爬坡长尾，不降低认证/同源/协议严格性；默认 `config.security.json` 的 10s 保持不变）。4 核单机 64 并发 TLS 握手突发时 10s 曾出现认证未完成（`auth_ok=9981`、19 个回调错误），降为 16 并发后 10k 全部认证成功；容量紧张时优先降低每批并发并分批追加，而非继续调大 `auth_timeout_seconds`。如网关/反向代理终止 TLS，保持 `trust_proxy=false` 或仅在可信代理场景显式配置精确 `trusted_proxies`，并配合每 IP/每批速率限制。

### 10k 安全配置自动爬坡测试

`test/security_scale_ramp_test.go` 提供可重复的自动爬坡用例：加载 `example/config.security-scale.json` 原模板（仅运行期改写监听地址并注入临时自签证书，不修改仓库配置），按推荐 16 并发 worker 累计爬坡，校验 100% 连接/认证成功、`AuthTimeouts=0`、0 回调/拨号错误、抽样 echo 与全空间同步广播 100% 接收、客户端/服务端正常关闭以及 `goleakutil` 无 goroutine 泄漏。

```bash
# 默认快速冒烟档：10 → 30 → 100（常规单测可接受耗时）
go test ./test -run TestSecurityScaleRamp -v -count=1

# 完整 10k 档：100 → 300 → 1000 → 2000 → 5000 → 10000，推荐 16 worker
WS_SCALE_RAMP=1 go test ./test -run TestSecurityScaleRamp -v -count=1 -timeout 300s

# race 冒烟档
go test -race ./test -run TestSecurityScaleRamp -v -count=1 -timeout 180s
```

可用环境变量覆盖：`WS_RAMP_STAGES=100,1000,5000`（严格递增累计档位）、`WS_RAMP_WORKERS=16`（并发拨号 worker，建议不超过 16）、`WS_RAMP_HOLD=500ms`（每档认证/收发验证后的保持时长）。本机最近一次 10k 实测输出与资源摘要见 [`../docs/performance/security_scale_ramp_validation_2026-12-27.md`](../docs/performance/security_scale_ramp_validation_2026-12-27.md)（同进程驱动+服务端，RSS/goroutine 为两端合计保守上界）。

`config.performance.json` 中的 `go_routine_size`、队列/并发/分片等数值为示例调优值，部署前请结合压测和容量规划校准；`config.security.json` 的 `event_name_whitelist`（示例为 `["news"]`）需替换为业务实际事件名。

运行空间广播示例（默认监听 `127.0.0.1:8081`，可用 `-addr` 覆盖；示例默认房间名为 `lobby`）：

```bash
go run ./example/space -addr 127.0.0.1:8081
# 先等待服务端启动完成，再在两个终端分别运行以下命令（需至少两个客户端）：
go run ./example/connect -url ws://127.0.0.1:8081/ -token demo-token
go run ./example/connect -url ws://127.0.0.1:8081/ -token demo-token
# 认证成功并加入房间后，任一客户端发送自定义二进制消息（类型 100），另一客户端会收到包含 from/data 的广播 JSON。
```

说明：`example/reconnect` 通过 `NewReconnectClient` 构造客户端（只校验配置，不拨号/认证/监听），先注册 `On("news", ...)` 等事件与回调，再调用 `Start()` 建立初始连接、发送认证并启动监听，因此不存在“构造期已监听而后注册事件”的首条消息时序窗口；`AuthProvider` 在每次建连/重连时生成带当前时间戳的认证数据（静态 `AuthData` 会重放旧载荷/时间戳），初始连接与后续重连的事件均通过动态代理解析生效。当前实现不自动发送服务端 AUTH 确认；认证数据与可选 ACK/DENY 结构由使用方定义（若实现也复用 `AUTH=1`，不新增消息类型），边界见 `docs/design/design_refactor_plan.md` 第 14 节。`OnReconnect` 当前不代表服务端已接受认证；会话恢复由客户端/业务处理。

运行自动重连客户端示例（连接基础服务器）：

```bash
go run ./example/reconnect -url ws://127.0.0.1:8080/ -token demo-token
```

## 说明

- 服务器 `NewServer` 只负责构造与校验，不会自动监听端口；需要显式调用 `Start(ctx)`，退出时调用 `Stop(ctx)` 优雅关闭。`NewServer` 会先克隆配置再应用默认值与校验，不会修改调用方配置。
- 字段访问：`Space.Name`/`Space.Clients`/`Space.SpaceAuth`/`Space.FatherSpace`、`Client.Spaces`、`Server.Spaces`/`Server.Task` 已私有化/移除，分别通过 `GetName/SetName`、`GetClients`、`GetSpaceAuth/SetSpaceAuth`、`GetFatherSpace/SetFatherSpace/SetFatherSpaceChecked`、`GetSpaces`（Client/Server）、`GetTask/SetTaskChecked` 访问；重命名使用事务性 `Rename`/`SetName`。`GetClients()`/`GetSpaces()` 返回独立只读快照 `*ws.Map`（修改不影响内部状态），`SetClients`/`SetSpaces` 为 Deprecated 安全 no-op shim；成员/空间关系必须通过 `Join`/`Exit`/`DeleteClient`/`JoinSpace`/`DeleteSpace` 等事务 API 维护。`Server.SetTask` 运行期换池入口已按 v2/B21b 移除，仅保留仅 `Created` 状态可用的 `SetTaskChecked`。`Space.SpaceMutex`、`Client.Name/Status`、`Server.Config` 等也已按 v2 私有化，读取使用 `GetStatus/IsAuthenticated/GetName/GetHeartbeatTime/GetType/GetRemoteAddr/GetID/Snapshot` 与 `Server.GetConfig/Snapshot/...` 等访问器（详见 [`../README.md`](../README.md) 与 [`../docs/design/v2_breaking_changes.md`](../docs/design/v2_breaking_changes.md)）。
- 默认认证策略为拒绝：需要配置 `OnAuth`（示例中 token 为 `demo-token`），或将配置项 `default_accept_auth` 设为 `true`。
- 二进制消息（使用自定义非零类型，例如 `100`）在根包统一通过 `SetOnBinaryMessage(func(messageType uint32, client *ws.Client, message *[]byte) error)` 注册的处理器接收原始 payload（`BinaryRouter.BindServer` 合并发布，`BinaryRouter.Handle`/`Merge` 为同语义注册/合并 API；公开 `Server.OnBinaryMessage` 字段已移除）；connect 客户端通过 `SetOnBinaryMessage` 设置处理器。文本消息按 `EventMessage` JSON 解析后交给 `OnTextMessage`（`TextRouter` 按 `event_name` 用 `Use`/`Handle`/`Merge` 注册并通过 `BindServer` 接入 `OnTextMessage`；`OnEventMessage` 设置后优先于 `OnTextMessage`）。`MessageRouter` 统一组合 Binary/Text 两侧分发，底层仍分别走 `SetOnBinaryMessage` 与 `OnTextMessage`；二者均按 WebSocket 消息类型/事件名路由，不引入 URL path 路由。
- `max_message_size` 按完整帧限制（含协议头：v1 为 4 字节、v2 为 8 字节），默认 4MB，上限不得超过 4MB；默认 `protocol_version="auto"` 优先 v2，因此 `""`/`auto`/`v2` 都必须 `>= 8`，仅显式 `v1` 允许 `>= 4`。
- 字段访问与连接上限：字段访问同 README（字段/锁已按 v2 私有化，读取使用 `Get*`/`Snapshot`，修改使用事务 API；见上）。连接上限使用已有 `WSConfig.MaxConnections`（JSON `max_connections`，默认 10000，含 pending 预留、升级前 `reserveConn` 原子配额校验/`tryRegisterClient` 注册复核、负数校验失败），生产按容量配置；当前默认 `heartbeat_scan_mode=index`（分桶时间轮索引），显式 `legacy` 回退为 O(n) 全表扫描，显式 `shadow` 可做影子比对。Gate 0 `internal/clock` 最小实例时钟包已扩展并注入心跳索引写/读路径、Pool 重试 timer 与 connect 重连退避/稳定期（真实 I/O/context 时间保持系统时间）；`round8_contract_test.go` 反射校验 `WSConfig` JSON/README 配置说明、`ServerStats`/`ClientStats`、`connect.SendQueueConfig`/`SendQueueStats` 与 `pool.Stats` 契约。当前默认协议 `protocol_version="auto"`（优先 v2；显式 `v1` 回退）、畸形帧 `malformed_frame_policy="strict"`（显式 `default`/`lenient` 回退）、`space_manager_mode="manager"`、`unauth_control_frame_policy=""`（默认值，语义等价 `reject`）、`shared_payload_single_charge=true`、`server_clients_shards=16`、`on_connect_combined_quota=true`、`client_error_report_mode=sync`；`writer_pool_enabled`/`space_broadcast_async_enabled`/`callback_control_enabled`/`log_sample_enabled`/`stop_notify_mode=async`/TLS reload/FramePool 自动接入等保持 opt-in 默认关闭；根包核心已移除 gin/Kratos/`Server.Router` 依赖，标准库 `ServeHTTP`/`UpgradeHTTP` 为默认入口，gin/Kratos 使用 `adapters/gin`、`adapters/kratos`（示例均使用当前标准库入口）。
- 用户回调责任：所有用户回调（`OnAuth`/`OnConnect`/`OnClose`/`OnClosed`/`OnError`/`SetOnBinaryMessage` 处理器/`OnTextMessage`/`OnSystemMessage`/`OnPing`/`OnPong`/`SpaceAuth`/`OnHandshake`/`AuthProvider` 等）必须非阻塞/快速返回；回调内部阻塞、死锁或耗时由使用方负责保证，框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力，不承诺强制终止回调。
- `LoadConfig` 使用严格 JSON 解析，未知字段会报错。
- `connect` 客户端如需无认证模式可设置 `ClientConfig.NoAuth = true` 或以 `nil/空` 数据调用 `SendAuthData`；`ClientConfig.EventNameWhitelist` 可限制入站事件名；`ClientConfig.SendQueue` 默认关闭并保持同步写，可按需 opt-in 启用有界异步发送队列（启用时 `Size` 默认 256、`MaxQueuedBytes` 默认 64MB、`WriteTimeout` 继承或默认 10s、`CloseDrainTimeout` 默认 1s，负值校验返回 `ErrConfigInvalid`；`Send*` 返回 nil 表示已入队；AUTH `Start` 前同步、`Start` 后队首屏障等待真实写结果；心跳单 pending 插入不占队列容量/预算；`Ping`/`Pong` 仍走 `WriteControl` 但 gorilla 内部控制帧与慢写共享控制超时边界；支持 `ErrSendQueueFull`/`ErrQueuedBytesExceeded` 及包装的 `ErrClientClosed`/`ErrNotAuthenticated`/`ErrAlreadyAuthenticated`；每重连会话独立队列不跨重连复用；异步错误经每会话唯一 16 槽有界通知队列派发到 `OnError`，满时淘汰最旧并记日志/递增公开 `AsyncErrorDroppedCount()`（非公开 Stats），慢 `OnError` 不阻塞发送 worker/`Close`/`closeDone`，错误仍经 `OnError`/`Close` 返回/`closeReason` 可见；关闭排空受 `CloseDrainTimeout`/ctx 约束，超时/取消/写错强制关闭后有 50–250ms 有界宽限等待 worker，未退出则唯一收尾协程在 worker 真正退出后完成 `finishClose`/`closeDone`，重试等待 `closeDone` 收敛；Phase 2 已支持 `FullPolicy=wait`（`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`）、`SendContext*`、`OnAsyncSendError`/`SendFailure` 与 `SendQueueStats()`；外部直持 `SendMutex`/直写 `Conn` 不兼容）。2027-01-01 工作树另提供 connect opt-in 能力（`WriteEngineMode=single_writer`、`AuthGateMode=unified_gate`、`WriteBatchMode` 仅 `single_frame`、`CloseOwnerIndexMode=owner_token`、`ReconnectSupervisorMode=supervisor`、`ClientsRegistryMode=rcu`、`SharedWritePool`/`TimerScheduler`/断线 Outbox），默认仍 legacy/同步/关闭。
- `connect.NewWebSocketClient*`、`WebSocketClientServer.NewClientConnect` 与 `connect.NewReconnectClient` 均不再在构造期自动监听，需在注册回调/事件后调用 `Start()` 或 `Listen()`；`ClientConnect.CloseContext(ctx)` 支持上下文/默认 1 秒超时等待首个关闭流程完成；`ClientConfig.ConnectTimeout` 默认 10s 并响应 ctx 取消。
- 仓库根目录 `test/index.html` 协议常量/认证/EventMessage/心跳与服务端一致，并修复重连时旧 socket `onclose` 清理新连接状态的问题；浏览器会携带 `Origin`，默认同源校验下直接 `file://` 或跨端口页面会被拒绝，请使用同源页面或在开发环境显式配置来源白名单。根目录 `test/config` 下遗留的未引用配置已删除，`test/server_test.go` 扩展为认证/消息/心跳/空间/TLS 等集成测试。
- 空间广播错误聚合单次最多返回前 64 条逐收件人错误样本（每条包装为 `*ws.BroadcastRecipientError`，含 `ClientID()/Category()` 并保留原文案与 `errors.Is/As` 链），超出部分合并为一条汇总错误（`space broadcast: N more recipient errors omitted`）；若空间在发送过程中被删除，结果末尾仍追加 `ErrSpaceDeleted`（汇总错误与删除错误不包装）。单播 `Space.Send*` 的目标校验/发送错误同样包装为 `*BroadcastRecipientError`，前置参数/空间已删除错误不包装。无 `RecheckAuthOnSend` 的同步广播在单次客户端锁域内完成状态/成员/预算/入队与精确复核，开启时保持锁外回调+最终精确复核；`sendCh==nil` 锁外写、慢消费者上报锁外；无新增配置开关/旧路径开关（旧同步发送辅助 wrapper 已清理）。旧同步广播仍为 O(n) 遍历；共享帧单次计费默认开启（`shared_payload_single_charge=true`，仅在 `max_total_queued_bytes>0` 且多收件人共享帧时按物理帧单次计费；JSON 显式 `false` 或 Go `SharedPayloadLegacyBilling=true` 回退旧逻辑计费）；空间异步广播/认证执行器仍为 opt-in（7a `SpaceBroadcastAsyncEnabled` 默认关闭，旧同步 API 不变；7b 有界认证执行器固定槽位/超时 fail-closed/`ErrSpaceBroadcastAuthCapacity`/`ErrWouldBlock`）。
- `*ws.Map`（通过 `Space.GetClients()`/`Client.GetSpaces()`/`Server.GetSpaces()` 获取独立只读快照 Map，相关字段已私有化）公开 `SnapshotInto`/`RangeInto`（签名使用导出 `ws.MapEntry[K,V]{Key,Value}`，锁内复制、锁外回调、回调内可重入访问/修改 Map；复用前清理 `buf[:len(buf)]` 可见旧元素，调用方需原样传回上次返回切片，nil Map 同样清理后返回空切片）与 `CompareAndDelete(key, expected)`（类型相同且可比较/值相等才删除，不可比较值返回 false、不 panic、不调用回调）；`Map.Range` 默认路径内部通过所属 Map 的有界 `sync.Pool` 复用快照缓冲（容量上限 16384，公开 API/行为/并发语义不变、可独立回滚，见 `docs/performance/p6_profiling.md` §9），公开 `ws.MapBuffer`/`NewMapBuffer` 仍为 opt-in；`ws.NewMap` 默认 16 分片（显式 `ws.NewShardedMap(0/1)` 或零值 Map 回退单分片，`ShardCount()` 可查询），`Server.clients` 默认 `server_clients_shards=16`（JSON 显式 0 或 1 回退单分片，Go 侧回退用 1）。
- 心跳 `CheckHeartbeat` 内部 `heartbeatScanMu` 单飞、每次扫描单一 `now`、按 owner 身份校验和 `CompareAndDelete` 定向清理，仅 owner 校验通过且本次异步关闭 CAS 成功才计数 `HeartbeatTimeouts`/`HeartbeatCloseDispatch`；默认 `HeartbeatScanMode=index` 使用分桶时间轮索引，显式 `legacy` 回退为 O(n) 全表扫描、显式 `shadow` 为影子比对；连接规模上限使用已有 `max_connections`（默认 10000，含 pending 预留、升级前原子配额校验，<0 校验失败），按容量配置即可。服务端/客户端 `Stats()` 新增 `BudgetAnomalies`、`ForceSettledEntries`，客户端另新增 `ReportQueueDropped`；`ReportQueue` 固定 64 且仅 `CLOSE_ERROR` 可挤出非关键任务，其他满时丢弃新错误并计数。
- `connect.ReconnectConfig` 新增 `TerminalNotifyQueueSize`（默认 64，显式范围 1..4096；负值/超限返回 `ErrConfigInvalid`）：普通通知固定 256 ring O(1) 淘汰并计入 `DroppedNotifyCount()`，终态通知独立有界队列且每会话建连前预留槽位、不合并不同会话 `OnClose`；槽满锁外背压或返回 `ErrReconnectNotifyFull`，`Start()` 槽位耗尽返回该错误、重连循环等待不消耗重试预算，`CloseContext` 可返回聚合错误；背后压次数可用 `TerminalNotifyBackpressureCount()` 观测，停止时先排空通知再退出。默认发送仍同步；可选 `ClientConfig.SendQueue` 已提供 opt-in 有界异步发送队列（默认关闭；每会话独立队列/单写 worker 不跨重连复用；Phase 2 Wait/SendContext/OnAsyncSendError/SendQueueStats 已实现，默认 Reject 不变，外部直持 `SendMutex`/直写 `Conn` 不兼容）。
- `internal/pkg/pool` 每次等待使用全新一次性 waiter/channel（取消 waiter/channel/timer 复用），`stateCh` 条件广播使关闭/`TuneContext`/active 归零 O(1) 唤醒，保留 FIFO O(1) 双向链表移除；`ctx.Done()/Err()` 锁外调用、panic 前先释放名额且隔离 logger panic。B21b 已按 V2-12 移除旧 `Submit`/`SubmitContext`/`Run`/`Release`/`ReleaseTimeout`/`Tune` 与 GID 自调用检测（`LegacySelfCallDetection` 仅为 Deprecated 兼容字段、默认 false 无行为影响）；当前任务提交/执行统一使用 `SubmitGuarded(ctx, task)`/`RunGuarded(ctx, task)` 与 checked API `ReleaseContext(ctx)`/`ReleaseTimeoutContext(ctx, timeout)`/`TuneContext(ctx, size)`：每次 guarded 任务唯一令牌（池指针+原子递增 id+active 标记，任务开始才 active、返回/panic 清理）、包装 ctx 保留 Deadline/Done/Err/Value，任务内调用 checked API 立即返回 `ErrReleaseFromTask`/`ErrTuneFromTask` 不死锁；跨池/逃逸 ctx 按普通外部调用；guarded ctx 不应跨任务/协程逃逸。`Options.ExtendedMetrics` 与 `Options.LockSampleEnabled`（仅 `Pool.mu`）为 opt-in 采样、默认关闭；`IsTaskContext(ctx) bool` 纯查询保留，`Server.Stop(ctx)` 状态机前检测当前任务池/已登记多代租约（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不关 stopCh/不启 goroutine/不累计 Attempts 与阶段指标/不聚合；根包未导出同名公开别名）；`Server.SubmitTask/RunTask` 与仅 Created 可用的 `SetTaskChecked` 已提供，`SetTask` 运行期换池已移除。
- `Server.StopClientConcurrency`（`<=0` 默认 16）控制 Stop 每轮关闭并发；`Server.Stats()` 除原有字段外新增 `HeartbeatScans`/`HeartbeatTimeouts`/`HeartbeatScanNanos`/`HeartbeatCloseDispatch`/`StopCloseDurationNanos`/`StopDurationNanos`/`StopRemainingClients`，以及 Stop 阶段 0 指标 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued`。私有 `closingEntry`（queued/running/done/startedAt）仅在关闭 worker 退出后删除；`StopLastErrorStage` 为最近失败阶段（`precheck`/`heartbeat`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`/`drainCallbacks`/`clearSpaces`），成功清空，未执行的后续阶段不刷新耗时；`StopAttempts` 仅统计实际进入 stopAttempt 的尝试（guarded task ctx 自调用/回调重入前置返回不计数）。`Server.Stop(ctx)` 对当前任务池活跃 guarded ctx 返回 `internal/pkg/pool.ErrReleaseFromTask` 且不改状态/不启 goroutine；默认 Stop/Close 行为不变。心跳使用内部原子 `lastSeenNano` 与快照缓冲复用；默认 `heartbeat_scan_mode=index` 使用分桶索引，显式 `legacy` 才回退 O(n) 全表扫描。
- `connect.WebSocketClientServer.CloseConcurrency`（`<=0` 默认 16）控制 `Stop` 关闭客户端的并发上界；`Clients` 内部通过指针索引与 swap-remove 移除，删除后剩余元素顺序不保证，直接修改公开 `Clients` 时索引会惰性重建。connect 心跳帧为预计算只读共享帧（协议仍为 `HEARTBEAT` + 单字节 `{20}`）；重连通知队列为普通 256 ring + 终态独立有界槽（见上）；发送默认同步，`ClientConfig.SendQueue` 为 opt-in 异步发送队列（默认关闭，Reject 默认/Wait 背压 opt-in；异步错误通知有界单 notifier、`OnAsyncSendError` 聚合 `SendFailure`、慢 `OnError` 不阻塞 worker/Close、关闭有界等待与 50–250ms 强制关闭宽限/延迟收尾 `closeDone` 晚于 worker 退出，公开 `AsyncErrorDroppedCount()` 与 `SendQueueStats()`）。当前代码新增 async send/close/error-notify 基准与 Go 1.27.5 固定基线 `testdata/bench/`。
- 性能热点、优化前后基准数据、已实施/剩余限制与复现命令见 [`docs/performance/performance_optimization_analysis.md`](../docs/performance/performance_optimization_analysis.md)；最新 P6/B19/B22 本地证据见 [`docs/performance/p6_profiling.md`](../docs/performance/p6_profiling.md) §9/§10 与 `testdata/bench/{b22-final-*,b19b-shadow-*,b22-maprange-*,profiles/MANIFEST.txt}`（非固定 CI 门禁值）；仓库基准包含 root 回调/心跳/Map/空间广播、connect 发送/通知/Stop/异步发送/异步关闭与 pool Submit/handoff/ShardedPool/LockSample，CI 执行 benchmark smoke。

## 生产安全默认（示例仅用于本地演示）

- 传输：生产应启用 TLS/wss（配置 `tls_cert_file`/`tls_key_file`，或在可信反向代理/网关终止 TLS 后只在内网使用 `ws`）；示例中的明文 `ws://127.0.0.1` 仅用于本地联调。
- 跨域：保持默认同源校验，生产建议在 `ServerOption` 中显式设置 `Server.CheckOrigin` 精确来源白名单；`example/space` 也保持默认同源校验；演示中如需浏览器跨源请显式配置来源白名单，不要把放开跨域的配置照搬到生产。反向代理场景仅对可信代理开启 `trust_proxy: true` 并配置精确的 `trusted_proxies`。
- 认证：保持 `default_accept_auth: false` 并实现 `OnAuth`（校验签名/过期/重放）；不要为了演示便利开启默认放行，也不要将 `connect.ClientConfig.NoAuth=true` 当作服务端鉴权（它仅表示本地不发送 AUTH 帧；当前无服务端 AUTH ACK）。
- 事件与资源：生产配置非空 `event_name_whitelist`；显式设置 `max_connections`、`max_message_size`、`idle_timeout`、`send_queue_size`、`max_queued_bytes`、`max_total_queued_bytes` 与 `slow_consumer_max_drops`（默认 `0` 表示禁用全局预算/慢消费者自动隔离；三套生产模板已收紧为 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`，用于大消息慢消费者有界隔离。单帧超过该预算时需同步提高 `max_queued_bytes`（建议 ≥2× 最大单帧/消息，预算越大隔离越慢）。
- 限流与日志：库不内置每 IP 限流/WAF，请在网关/反向代理或业务层增加每 IP 限流与滥用防护；`connect` 会脱敏 URL/错误文本中的敏感值，但业务回调/示例日志不会自动脱敏，生产不要记录 token、认证数据或敏感 payload。
- 生命周期与回调：B21b/V2-12 起旧 Pool API（`Submit`/`SubmitContext`/`Run`/`Release`/`ReleaseTimeout`/`Tune`）已移除，任务提交/执行使用 `SubmitGuarded`/`RunGuarded`，关闭/调优使用 `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`；通过活跃 guarded ctx（含派生 ctx）调用 `Server.Stop(taskCtx)` 在状态机前返回 `internal/pkg/pool.ErrReleaseFromTask`（不改变状态/不启 goroutine/不计数）。也不要依赖在任务/回调内调用 `Server.Stop`/`Client.Close` 完成关闭（应在外部带超时/`StopTimeout` 关闭）；所有用户回调必须非阻塞/快速返回，回调内阻塞/死锁/耗时由使用方负责，框架不承诺强制终止回调。启用 `SendQueue` 后异步关闭按门闩→排空（`CloseDrainTimeout`/ctx）→强关→有界宽限等待 worker→`finishClose`/`closeDone`（`closeDone` 晚于 worker 退出；未在宽限内退出由唯一收尾协程收敛）执行，慢 `OnError` 不阻塞 worker/关闭。

## CI 与测试门禁

CI 已拆分并行 job：lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/vulncheck，并新增 nightly（benchstat 时间门禁 α=0.05 回归>10% 失败、fuzz 60s、goleak）；引入 `internal/faultpoint`（正常空实现、`ws_faultinject` 构建 hook，生产热路径已接入状态迁移/入队前后/预算/关闭/worker 唤醒/队列满 hook）、`internal/goleakutil`（goleak v1.3.0）与 `round8_contract_test.go` 扩展 pool/connect 契约覆盖。

状态（2027-01-01 工作树实施已随 v2.3.0 发布，基于 HEAD `e24faca`；当前正式版本 v2.3.0（2027-01-02），正式 tag v2.2.0=`9f0767d`/v2.2.1=`f097286`/v2.3.0=当前发布 tag，v2.1.0/v2.0.0 为历史记录且无正式 tag；lockgraph 当前 119 节点 / 103 边 / 200 未解析（历史顺序：80/42/143（tag 时点）→97/53/157→98/54/157→100/56/157→107/59/158→119/103/200））：Round 2 B16–B23 与第五轮 F1–F9 已完成；2027-01-01 用户授权工作树实施（已随 v2.3.0 发布，不构成外部签核/测量）已完成 PF-01～PF-12、Round6 A1–A7、根包 `write_engine.go` P2、PRF-6c 模板 §4.6，并默认化 `heartbeat_scan_mode=index`、`shared_payload_single_charge=true`、`server_clients_shards=16`/`ws.NewMap` 16 分片、`on_connect_combined_quota=true`、`client_error_report_mode=sync`（均保留显式回退）。当前默认协议 `protocol_version="auto"`（优先 v2，显式 `v1` 回退）、畸形帧 `malformed_frame_policy="strict"`（显式 `default`/`lenient` 回退）、`space_manager_mode="manager"`、`unauth_control_frame_policy=""`（默认值，语义等价 `reject`）、`require_tls=false`、`tls_reload_interval_seconds=0`；`Map.Range` 默认内部有界缓冲复用。仍保持 opt-in/关闭：`writer_pool_enabled`、`space_broadcast_async_enabled`、`log_sample_enabled`、`callback_control_enabled`、`stop_notify_mode=async`、connect `SendQueue`/新 opt-in 模式默认 legacy/同步、FramePool 自动接入/默认 DecodeFrame view；P4 旧路径删除按提案判据未执行。**仍未完成/外部项**：P4 阻断 B12–B14、B17–B19（灰度窗口/外部验证与签核/完整 P0 基线未完成）；生产长期 shadow、部署侧 mTLS/SNI 长稳观测、独立 driver/目标硬件复测与外部正式 release signoff 仍 NOT EXECUTED；范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）按业务/网关边界关闭。本地验证声明与证据边界见 [`../docs/design/evidence_boundaries_2026-12-29.md`](../docs/design/evidence_boundaries_2026-12-29.md)、[`../docs/performance/design_reviews/p4_blocker_progress_summary_2027-01-01.md`](../docs/performance/design_reviews/p4_blocker_progress_summary_2027-01-01.md)；配置与 API 以 [`../README.md`](../README.md) 与 [`../docs/README.md`](../docs/README.md) 为准。
