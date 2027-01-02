# WSServer

一个高性能、可扩展的 WebSocket 服务器实现，支持客户端管理、认证、空间分组、心跳检测、文本/二进制消息处理与连接客户端库。

项目文件与文档总目录见 [`docs/README.md`](docs/README.md)；设计与性能文档索引见下方“文档索引”。

## 功能特性

- **客户端管理**：连接创建、认证、状态查询、心跳检测与幂等关闭
- **空间分组**：通过 `Space` 对客户端进行逻辑分组，支持单播与广播
- **消息处理**：文本消息与二进制消息统一回调，二进制原始 payload 通过 `SetOnBinaryMessage`（唯一设置/更新路径，启动后原子快照即时生效；`BinaryRouter.BindServer` 合并发布）分发
- **消息路由**：`BinaryRouter` 支持按二进制消息类型注册处理器；`TextRouter` 支持按文本 `EventMessage` 的 `event_name` 注册处理器（`Use`/`Handle` 注册；`BindServer` 接入 `Server.OnTextMessage`）；`MessageRouter` 统一组合两侧分发，底层仍分别走 `SetOnBinaryMessage` 与 `OnTextMessage`
- **心跳与超时**：支持 WebSocket Ping/Pong 控制帧保活、业务心跳、认证超时与读空闲超时
- **并发处理**：每连接独立读写协程、有界发送队列、写超时、队列字节上限与总排空超时
- **连接保护**：默认同源 Origin 校验、消息大小限制、连接数上限、认证默认拒绝
- **客户端库**：`connect` 子包提供服务端主动连接、事件订阅、认证、心跳与可选有界异步发送队列（`ClientConfig.SendQueue`，默认关闭；Reject 默认 / Wait 背压 opt-in）
- **可观测性**：Server 级 `*slog.Logger`、结构化日志与可注入组件

## 文档索引

- 项目文件与文档总目录：[`docs/README.md`](docs/README.md)
- 设计与审查：
  - [WebSocket 模块设计修改方案](docs/design/design_refactor_plan.md)
  - [客户端与服务端状态归属重构方案](docs/design/state_ownership_refactor_plan.md)
  - [项目范围边界记录](docs/design/scope_boundaries.md)
  - [剩余实施批次执行规划（Round 2，B16–B23）](docs/design/remaining_batches_execution_plan_round2.md)
  - [首轮设计问题审查报告](docs/design/design_issues_report.md)
  - [第二轮设计问题审查报告](docs/design/design_issues_report_round2.md)
  - [第三轮设计问题审查报告](docs/design/design_issues_report_round3.md)
  - [第四轮设计问题审查报告](docs/design/design_issues_report_round4.md)
  - [第五轮设计问题审查报告](docs/design/design_issues_report_round5.md)
  - [第五轮设计问题修改方案（F1–F9）](docs/design/design_issues_fix_plan_round5.md)
  - [第六轮架构设计审查报告](docs/design/design_issues_report_round6.md)
- 性能优化：
  - [性能优化分析](docs/performance/performance_optimization_analysis.md)
  - [高风险遗留项安全方案](docs/performance/performance_optimization_safety_plan.md)
  - [Batch 3 实施方案](docs/performance/performance_optimization_next_batch_plan.md)
  - [Batch 3 专项评审记录](docs/performance/performance_optimization_next_batch_review.md)
  - [Map/Pool 分片实施方案](docs/performance/map_pool_sharding_plan.md)
  - [剩余未实施方案整合状态](docs/performance/remaining_plans_status.md)
  - [后续性能与容量优化方案（P0/P1/P2）](docs/performance/next_optimization_plan_2026-12-24.md)
  - [独立进程观测与容量估算（2026-12-27）](docs/performance/independent_process_observation_2026-12-27.md)
  - [安全配置 10k 连接爬坡手工入口验证记录（2026-12-27，`WS_SCALE_RAMP=1`）](docs/performance/security_scale_ramp_validation_2026-12-27.md)
  - [v2 发布前本地可落地评估与签核清单（2026-12-27）](docs/design/post_v2_release_readiness_2026-12-27.md)
  - [性能架构审查报告（2026-12-30，只读静态审查，14 项）](docs/performance/performance_architecture_review_2026-12-30.md)
  - [性能架构问题整改方案（PRF-1~PRF-6，含 2026-12-30 首批与 2026-12-31 第二/三批实施进展）](docs/performance/performance_architecture_fix_plan_2026-12-30.md)
  - [性能整改实施评审结论汇总报告（2026-12-31，6 域独立评审；2 High/6 Medium/多项 Low）](docs/performance/performance_implementation_review_2026-12-31.md)
  - [PRF-2 默认化决策表（2026-12-31 草案；2027-01-01 工作树默认化见文档同步说明）](docs/performance/prf2_defaultization_decision_2026-12-31.md)
  - [剩余项处置记录（2026-12-31，含 2027-01-01 工作树实施同步）](docs/performance/remaining_items_disposition_2026-12-31.md)
  - [延后项设计评审汇总（2026-12-31，含 2027-01-01 后续实施备注）](docs/performance/deferred_design_review_2026-12-31.md)
  - [设计评审核对记录（2027-01-01）](docs/performance/design_reviews/deferred_design_reviews_verification_2027-01-01.md)
  - [P0 状态机/非法边与差分/故障注入/线格式测试矩阵（2027-01-01）](docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md)
  - [P0 可复现基线与环境固定说明（2027-01-01）](docs/performance/design_reviews/p0_reproducible_baseline_2027-01-01.md)
  - [PRF-6c 独立签核与证据归档模板（2026-12-31，状态：待外部签核/未完成）](docs/performance/prf6c_signoff_template_2026-12-31.md)

## 安装

```bash
go get github.com/jiaqinglv/wsx
```

## 配置

### 配置文件

`LoadConfig` 使用严格 JSON 解析（`DisallowUnknownFields` 并拒绝尾随内容），文件读取错误保留底层错误；JSON 解析/尾随错误包装为 `category=config` 的 `*ws.Error`（`Code=ConfigErrorCodeJSON=1022`，同时匹配 `errors.Is(err, ErrConfigInvalid)`）。基础最小示例参见 [`example/config.json`](example/config.json)（未列出的可选字段按默认值处理）；完整可配置项示例如下（**示例值，非全部默认值**：如 `heartbeat_time_seconds=10`、`max_connections=1000` 与下表默认值 5、10000 不同，请按需配置）：

```json
{
  "id": 1,
  "addr": "127.0.0.1:8080",
  "go_routine_size": 16,
  "go_routine_block_size": 64,
  "idle_timeout": 60,
  "heartbeat_sleep_time": 1000,
  "heartbeat_time_seconds": 10,
  "heartbeat_scan_mode": "index",
  "heartbeat_scan_shards": 64,
  "enable_heartbeat": true,
  "max_message_size": 4194304,
  "protocol_version": "auto",
  "map_legacy_type7_to_sys": false,
  "malformed_frame_policy": "strict",
  "unauth_control_frame_policy": "reject",
  "allow_all_origins": false,
  "trust_proxy": false,
  "trusted_proxies": [],
  "send_queue_size": 256,
  "write_timeout_seconds": 10,
  "client_error_report_wait_timeout_ms": 500,
  "default_accept_auth": false,
  "auth_timeout_seconds": 10,
  "connect_timeout_seconds": 10,
  "callback_control_enabled": false,
  "callback_timeout_seconds": 10,
  "callback_max_concurrency": 64,
  "max_connections": 1000,
  "max_queued_bytes": 67108864,
  "max_total_queued_bytes": 0,
  "shared_payload_single_charge": true,
  "shared_payload_legacy_billing": false,
  "server_clients_shards": 16,
  "stop_notify_mode": "sync",
  "stop_notify_workers": 4,
  "stop_notify_queue_size": 1024,
  "stop_notify_error_queue_size": 256,
  "stop_notify_timeout_seconds": 5,
  "space_manager_mode": "manager",
  "space_broadcast_async_enabled": false,
  "space_broadcast_workers": 4,
  "space_broadcast_queue_size": 1024,
  "space_broadcast_queue_bytes": 67108864,
  "space_broadcast_max_spaces": 64,
  "space_broadcast_max_error_samples": 64,
  "space_broadcast_auth_workers": 4,
  "space_broadcast_auth_timeout_seconds": 2,
  "tls_cert_file": "",
  "tls_key_file": "",
  "require_tls": false,
  "tls_reload_interval_seconds": 0,
  "event_name_whitelist": [],
  "max_concurrent_on_connect": 0,
  "max_concurrent_upgrades": 0,
  "slow_consumer_max_drops": 0,
  "log_sample_enabled": false,
  "log_sample_first": 1,
  "log_sample_thereafter": 0,
  "log_sample_period_seconds": 1,
  "log_sample_max_keys": 1024,
  "writer_pool_enabled": false,
  "writer_pool_workers": 4,
  "writer_pool_batch_size": 32,
  "writer_pool_overflow_workers": 4
}
```

### 配置参数说明

| 参数 | 类型 | 说明 |
|------|------|------|
| id | int | 服务 ID，Snowflake Node 范围 `[0,1023]` |
| addr | string | 服务器监听地址和端口，必填 |
| go_routine_size | int | 后台短任务池大小，`0` 表示默认 `4*GOMAXPROCS`，`-1` 表示不限制（小于 `-1` 校验失败）；为 `-1` 时要求 `go_routine_block_size` 必须为 `0`（不允许 PreAlloc 阻塞队列）；长连接读写与心跳使用独立 goroutine |
| go_routine_block_size | int | 后台任务池阻塞等待上限，`0` 表示非阻塞，不能为负；`go_routine_size=-1` 时必须为 `0` |
| idle_timeout | int | 读空闲超时（秒）；`0` 使用默认 60 秒，`-1` 表示禁用读空闲超时且同步将 `http.Server.IdleTimeout` 设为 `0`，其他负值校验失败 |
| heartbeat_sleep_time | int | 心跳检测间隔（毫秒），默认 1000 |
| heartbeat_time_seconds | int | 已认证连接心跳超时（秒），默认 5；未认证连接使用 `auth_timeout_seconds` |
| heartbeat_scan_mode | string | 心跳扫描模式：`""` 经 `ApplyDefaults` 归一化为默认 `index`（分桶时间轮索引）；显式 `legacy`（O(n) 单飞扫描回退）与 `shadow`（影子比对）仍可用；非法值校验失败（错误码 1038） |
| heartbeat_scan_shards | int | 心跳索引分片数：`0` 默认 64，合法仅 2 的幂 `1..256`；仅 shadow/index 生效，非法值校验失败（错误码 1039） |
| enable_heartbeat | bool | 是否启用心跳检测（默认 false，需显式开启） |
| max_message_size | int64 | 单帧最大字节数（完整帧，含帧类型头：默认 v2 为 8 字节头、显式 v1 为 4 字节头），默认 4MB；`0` 使用默认值；负数或正数 `< 4` 校验失败（错误码 1006）；正数不得超过 codec 固定上限 4MB（`protocol.MaxFrameSize`，超过返回错误码 1006）；`protocol_version` 为 `""`/`auto`/`v2` 时正数必须 `>= 8`，否则同样返回错误码 1006 |
| protocol_version | string | 协议版本（V2-5，默认 v2 协商）：`""` 经 `ApplyDefaults` 归一化为 `"auto"`（默认协商优先 v2；服务端 `auto` 首帧嗅探兼容 v1/v2，仅首帧解码成功后锁定版本，出站先校验后按 v2 先发先锁；connect 新客户端默认发送 v2 帧/心跳并锁定 v2）；显式 `"v1"` 回退固定 v1 黄金帧/自定义类型 `0x5753` 兼容；`"v2"` 固定 v2 8 字节帧头；`auto` 锁定后拒绝版本混用并交由 `malformed_frame_policy` 处理；非法值校验失败（错误码 1044）；`""`/`auto`/`v2` 为正数 `max_message_size` 要求 `>= 8` |
| map_legacy_type7_to_sys | bool | 默认 false；仅在 v1 解码（显式 `v1` 或 `auto` 首帧/出站锁定 v1）且为 true 时将旧类型 7 映射为 `SYS_MESSAGE`，v2（`v2` 或 `auto` 锁定 v2）不生效；默认旧类型 7 仍进入自定义二进制分支；旧 v1 对端迁移时若仍需类型 7 映射须显式配置 `protocol_version="v1"` + `map_legacy_type7_to_sys=true`，v2 对端请直接使用 `SYS_MESSAGE=6` |
| allow_all_origins | bool | 是否允许所有来源，默认 false（同源校验，无 Origin 头的非浏览器客户端放行） |
| trust_proxy | bool | 是否信任 `X-Forwarded-For`/`X-Forwarded-Proto`，默认 false；仅直连对端为可信代理时采信代理头，配置解析失败时 fail-closed（不信任任何代理） |
| trusted_proxies | []string | 可信反向代理 IP/CIDR 列表；`trust_proxy` 开启且列表为空时仅信任回环代理；项首尾空白会被去除、空白项被忽略，格式非法校验失败（错误同时匹配 `ErrConfigInvalid` 与 `ConfigErrorCodeTrustedProxies`）；IPv4-mapped IPv6 CIDR 要求前缀位数 `>= 96`（`< 96` 校验失败，不再夹为 `/0`），通过后 Unmap 为 IPv4 前缀；XFF 从右向左跳过可信代理取首个不可信地址，全链路均为可信代理时回退真实对端地址 |
| send_queue_size | int | 每连接发送队列最大条数，默认 256 |
| write_timeout_seconds | int | 单次写超时（秒），默认 10 |
| client_error_report_wait_timeout_ms | int | 同步错误上报等待 `OnError` 回调完成的上限（毫秒）；`0` 默认 500，合法范围 `0` 或 `1..60000`，负数/过大校验失败（错误码 1054）；仅 sync 客户端队列路径生效，async 路径不等待 |
| client_error_report_mode | string | 客户端错误上报模式：`""`/`sync`（默认，`ApplyDefaults` 归一化为 `sync`）使用客户端有界队列并最多等待 `client_error_report_wait_timeout_ms`；`async` opt-in 将错误投递到服务端有界异步错误队列（与 `stop_notify_mode=async` 共享同一队列、单客户端串行与 `Server.Stop` 关闭排空协调；`stop_notify_mode=sync` 时按需懒创建通知器，server 不可用/通知器已停止时回退客户端有界队列不等待），队列满策略与既有 async 路径一致并计数；显式回退设为 `sync` 或省略；非法值校验失败（沿用错误码 1023） |
| default_accept_auth | bool | 未配置 `OnAuth` 时是否默认接受认证，默认 false（拒绝） |
| auth_timeout_seconds | int | 未认证连接绝对认证超时（秒），默认 10 |
| connect_timeout_seconds | int | `OnConnect` 回调超时（秒），默认 10 |
| max_connections | int | 最大连接数（含 pending 预留，默认 10000，负数校验失败）；升级前通过 `reserveConn` 原子预留配额（超限返回 `ErrConnectionLimit`，返回 503 并拒绝升级），注册阶段由 `tryRegisterClient` 复核；生产应按容量配置该已有配置项；2027-01-01 工作树起 `heartbeat_scan_mode` 默认 `index`（显式 `legacy` 可回退 O(n) 扫描），无需新增重复连接上限配置 |
| max_queued_bytes | int64 | 每连接发送队列最大字节数，默认 64MB |
| max_total_queued_bytes | int64 | 全局排队字节预算；`0` 表示不启用全局上限（兼容旧行为），负数校验失败 |
| shared_payload_single_charge | bool | v2 默认 true（`ApplyDefaults` 将未配置归一化为 true）；空间共享广播帧对全局排队预算按物理帧只计一次字节（receiver 本地 `MaxQueuedBytes` 仍按条目逻辑字节计费）；仅在 `max_total_queued_bytes>0` 时影响实际预算口径；兼容回退：JSON 显式 `false` 保留旧逻辑计费，Go 构造可设 `shared_payload_legacy_billing=true` |
| shared_payload_legacy_billing | bool | 默认 false；为 true 时显式回退旧逻辑收件字节计费（关闭共享帧单次计费），优先于 `shared_payload_single_charge`；用于 Go 零值 bool 无法表达显式 false 的兼容回退 |
| stop_notify_mode | string | Stop 回调通知模式：`""`/`sync` 默认同步完成边界，`async` opt-in 有界异步通知；非法值错误码 1023 |
| stop_notify_workers | int | async 通知 worker 数：`0` 默认 4，合法 1..64，错误码 1024 |
| stop_notify_queue_size | int | 终端回调队列/槽位容量：`0` 默认 1024，合法 1..65536，错误码 1025 |
| stop_notify_error_queue_size | int | 非终态错误通知队列容量：`0` 默认 256，合法 1..4096，错误码 1026 |
| stop_notify_timeout_seconds | int | async 终端回调等待预算：`0` 默认 5 秒，合法 1..300，错误码 1027 |
| space_manager_mode | string | 空间管理适配层诊断模式：`""`/`manager` 默认且 v2 起 `internal/spacemanager.Manager` 为空间成员/token/版本/墓碑/父子/客户端空间关系的唯一权威数据源（`ApplyDefaults` 将空值规范化为 `manager`）；`shadow`/`off` 仅保留为诊断/兼容标签，仍不得绕过 Manager 改写状态，`shadow` 额外累计 `ServerStats.SpaceManagerShadowChecks`/`SpaceManagerShadowMismatches`；非法值校验失败（错误码 1001）。同一 `*WSConfig` 不支持并发原地修改字段；模式解析缓存按配置指针+原始值失效，替换配置指针或顺序写入后读取可正常失效 |
| space_broadcast_async_enabled | bool | 空间异步广播 opt-in：默认 false；关闭时不创建 dispatcher/worker/队列，旧同步 API 不变 |
| space_broadcast_workers | int | 异步广播固定 worker 数：`0` 默认 4，合法 1..64，错误码 1031 |
| space_broadcast_queue_size | int | 异步广播任务队列条目上限：`0` 默认 1024，合法 1..65536，错误码 1032 |
| space_broadcast_queue_bytes | int64 | 异步广播任务队列字节预算：`0` 默认 64MiB，合法 1..1GiB，错误码 1033 |
| space_broadcast_max_spaces | int | 活跃空间 dispatcher 上限：`0` 默认 64，合法 1..1024，错误码 1034 |
| space_broadcast_max_error_samples | int | 异步广播错误样本上限：`0` 默认 64，合法 1..1024，错误码 1035 |
| space_broadcast_auth_workers | int | 异步认证执行器槽位数：`0` 默认 4，合法 1..64，错误码 1036 |
| space_broadcast_auth_timeout_seconds | int | 异步 SpaceAuth 回调超时：`0` 默认 2 秒，合法 1..60，错误码 1037 |
| tls_cert_file | string | TLS 证书文件；必须与 `tls_key_file` 同时提供，`Validate` 阶段会加载校验证书/私钥并缓存解析结果供 `Start`/监听复用（校验后替换/删除文件不影响已通过校验的服务实例），配置后启用 TLS 1.2+ / wss |
| tls_key_file | string | TLS 私钥文件；必须与 `tls_cert_file` 同时提供 |
| require_tls | bool | 默认 false；为 true 时服务端拒绝未通过 TLS 的升级请求（直连 `r.TLS` 或受信代理 `X-Forwarded-Proto: https` 视为满足），仅 opt-in，不改变严格 wss 默认（范围外项） |
| tls_reload_interval_seconds | int | 证书文件轮询热更新间隔（秒）opt-in：`0`（默认）关闭且不创建 watcher/不启动 goroutine；正数仅在 `tls_cert_file`/`tls_key_file` 文件模式且未设置自定义 `tls.Config` 时按 `stat`（大小/mtime）轮询并在变化时重载；负数校验失败（错误码 1017，沿用 TLS 配置错误码） |
| malformed_frame_policy | string | 畸形事件帧处理策略（V2-6，默认严格断开）：`""` 经 `ApplyDefaults` 归一化为 `"strict"`，`"strict"` 首帧畸形即关闭连接；显式 `"default"` 保留旧连接级阈值 16 兼容；`"lenient"` 仅上报不因阈值断开 |
| unauth_control_frame_policy | string | 未认证阶段二进制控制帧策略（V2-7）：`""`/`reject` 默认严格保持现状（`ApplyDefaults` 保留 `""`，语义等价 `reject`；未认证仅 AUTH 二进制帧放行，其它二进制帧及文本帧拒绝并关闭连接）；`allow_ping_pong` 为 opt-in 兼容放行，仅允许未认证的应用层 `PING`/`PONG`（类型 3/4）通过并触发既有 `OnPing`/`OnPong` 回调、刷新心跳时间与受绝对认证截止约束的读超时，不延长 `authDeadline`；`HEARTBEAT`、`SYS_MESSAGE`、`RES_CONNECT` 及自定义类型仍拒绝并关闭；WebSocket 底层 Ping/Pong 控制帧沿用既有处理；非法值校验失败（错误码 1045）；仅影响未认证连接，认证后行为不变；回退方式为设回 `""` 或 `reject`（默认配置零行为变化） |
| server_clients_shards | int | `Server.clients` 内部分片数：未配置经 `ApplyDefaults` 默认 16，合法值为 1..64 的 2 的幂（等价向上取 2 的幂）；显式 1 或 JSON 显式 0 可回退单分片（Go 零值 0 无法与未配置区分，Go 侧回退请用 1）；`ws.NewMap` 默认 16 分片，`ws.NewShardedMap(0/1)` 回退单分片 |
| event_name_whitelist | []string | 非空时 `SYS_MESSAGE`/文本事件名必须在白名单中；项首尾空白会被去除（匹配白名单项时也按去除首尾空白后的值比较），空白事件名项校验失败 |
| max_concurrent_upgrades | int | 升级并发准入 opt-in：`0`（默认）不限制（不创建信号量，行为与响应不变）；正数合法范围 `1..4096`，限制同时进入升级/未注册流程（握手预校验通过后到注册完成前）的请求数，超限快速返回 `503` 并附 `Retry-After: 1`，不排队、不占用连接配额/`OnHandshake`；负数/超限校验失败（错误码 1020，复用 `ConfigErrorCodeOnConnectLimit`）；不替代 `max_concurrent_on_connect`（后者仅约束 Upgrade 成功后的 `OnConnect` 回调并发） |
| max_concurrent_on_connect | int | `OnConnect` 回调最大并发数；`0`（默认）使用服务端默认值 64（`Server.MaxConcurrentOnConnect` 在构造/`Start` 归一化为 64），负数校验失败；并发或残留回调达到上限时记录日志并关闭已升级连接（见 `ErrOnConnectConcurrency` 说明）；同一上限也用于 `OnAuth` 回调的有界并发保护（槽位满时立即返回认证回调并发错误并关闭连接，高突发认证需相应调高该上限） |
| on_connect_combined_quota_legacy | bool | 默认 false；为 true 时显式回退旧策略（`OnConnect`/`OnAuth` 的 active 与 residual 分别检查，有效准入上限约 `2*limit`），优先于 `on_connect_combined_quota`；用于 Go 零值 bool 无法表达显式关闭场景的兼容回退 |
| on_connect_combined_quota | bool | 默认 true（`ApplyDefaults`/未显式配置归一化为 true）：`OnConnect`/`OnAuth` 的 active 与 residual 按 `max_concurrent_on_connect` 合并为单一配额（总上限 `limit`），超时残留回调退出前继续占用配额，不抢占运行中回调；显式回退旧行为（active/residual 分别检查，有效准入上限约 `2*limit`）：JSON 设 `on_connect_combined_quota=false`，或 Go 构造设 `on_connect_combined_quota_legacy=true`（优先于 `on_connect_combined_quota`）；breaking：默认下超时残留会阻塞新准入直到残留退出 |
| callback_control_enabled | bool | `OnHandshake` 与入站消息回调控制 opt-in：默认 false（不创建 `Controller`/`Sequencer`，保持既有同步执行行为）；开启后共享有界并发与超时控制，入站回调按连接串行保持顺序/背压，超时仅提前返回并计入残留统计，不抢占运行中回调 |
| callback_timeout_seconds | int | 启用回调控制后的单次回调超时（秒）；`0` 默认 10，合法范围 1..300，非法值校验失败（错误码 1013） |
| callback_max_concurrency | int | 启用回调控制后的共享最大并发数；`0` 默认 64，合法范围 1..1024，非法值校验失败（错误码 1020） |
| slow_consumer_max_drops | int | 慢消费者连续丢弃消息阈值；连续丢弃计数达到或超过阈值时通过 CAS 仅触发一次异步关闭并上报 `QUEUE_FULL_ERROR`，成功入队后连续计数清零；`0`（默认）禁用自动隔离，负数校验失败 |
| log_sample_enabled | bool | 日志采样 opt-in，默认 false（关闭时 `internal/logsample.NewLogger` 返回原 logger 指针、零额外包装）；开启后按窗口采样普通日志，Error+ 永不丢弃，支持 `AlwaysKeep` 与保留属性约定（`KeepAttr`/`KeepAttrKey`） |
| log_sample_first | int | 每采样窗口内每个 level+message 键首次放行条数；`0` 默认 1，负数校验失败 |
| log_sample_thereafter | int | 首次配额用尽后同一窗口内额外放行条数；`0`（默认）表示仅放行首次配额，负数校验失败 |
| log_sample_period_seconds | int | 采样固定窗口长度（秒）；`0` 默认 1，负数校验失败 |
| log_sample_max_keys | int | 采样状态最大键数上限；`0` 默认 1024，负数校验失败 |
| writer_pool_enabled | bool | Server 级 writer 池 opt-in：默认 false，保持每连接 `writeLoop`、不创建调度器/worker goroutine；为 true 时入队成功的 client 注册到有界固定 worker 池（`writer_pool_workers`），启用时默认采用 2027-01-01 PF-08 快慢队列/优先级（快队列优先，连续快配额 8 或慢队首老化 200ms 强制慢服务）/慢写驱逐（慢队首等待 400ms 或慢队列容量 64 满时驱逐排队 token，不抢占在途写；内部保留 legacyPolicy 旧 FIFO 回退，公开配置不暴露）；默认关闭语义不变 |
| writer_pool_workers | int | writer 池固定 worker 数：`0` 经 `ApplyDefaults` 归一化为 4，合法范围 `0` 或 `1..64`，非法值校验失败（错误码 1051）；关闭 `writer_pool_enabled` 时不生效 |
| writer_pool_batch_size | int | writer 池每 client 单次 worker 最多消费消息数（另有 100ms 软时间片让出，关闭排空路径同样分块让出）：`0` 经 `ApplyDefaults` 归一化为 32，合法范围 `0` 或 `1..1024`，非法值校验失败（错误码 1052）；未清空队列重新排队尾以保证公平/同 client FIFO；关闭中的 client 每次让出后重新排队，剩余消息仍在排空截止时间内由池继续排空（超时/失败后由关闭流程释放剩余预算/租约）；关闭 `writer_pool_enabled` 时不生效 |
| writer_pool_overflow_workers | int | 慢消费者溢出 worker 上限：`0` 经 `ApplyDefaults` 归一化为 4，`-1` 显式禁用溢出（调度器归一化为 0），合法范围 `-1`（禁用）、`0`（默认 4）或 `1..32`，非法值校验失败（错误码 1053）；仅当基础 worker 全忙且存在 pending client、且任务超过 100ms 软时间片时由单 watchdog 按上限补临时 worker，空闲回收并受 Stop 收敛；不改变 write_timeout/drain 语义 |

0/-1 关键语义：`idle_timeout` 的 `0` 为安全默认 60 秒、`-1` 显式禁用（同时 `http.Server.IdleTimeout=0`）；`go_routine_size` 的 `0` 使用 `4*GOMAXPROCS`、`-1` 不限且要求 `go_routine_block_size=0`；`max_message_size` 的 `0` 默认 4MB、正数必须 `>=4`；`max_total_queued_bytes`、`max_concurrent_on_connect`、`max_concurrent_upgrades`、`slow_consumer_max_drops` 的 `0` 分别表示不启用全局预算、使用默认并发 64、不限制升级并发、禁用自动隔离（`max_concurrent_upgrades` 负数校验失败，不支持 `-1` 禁用）；`writer_pool_enabled` 的 `false` 为默认关闭；`writer_pool_workers` 的 `0` 默认 4（合法范围 `0` 或 `1..64`）；`writer_pool_batch_size` 的 `0` 默认 32（合法范围 `0` 或 `1..1024`）；`writer_pool_overflow_workers` 的 `0` 经 `ApplyDefaults` 默认 4、`-1` 显式禁用溢出（合法范围 `-1`、`0` 或 `1..32`，调度器手工配置 `0` 也表示不启用溢出）；其他超时/限额字段 `0` 使用默认值、负数校验失败。

> `NewServer` 只负责构造与校验，不会自动监听端口；需调用 `Start(ctx)` 启动监听与心跳，调用 `Stop(ctx)` 优雅停止。
> `NewServer` 会先 `Clone` 调用方配置，再对副本执行 `ApplyDefaults`/`Validate`，不会修改调用方配置；`Server.Config` 字段在 v2 已私有化（读取请使用返回独立深拷贝的 `GetConfig()`）；`ServerOption` 仍可设置 `Server` 的公开回调/派生字段（如 `OnAuth`/`OnConnect`/`MaxConcurrentOnConnect`/`TimeOut`），`finishInit` 基于 `NewServer` 传入的配置副本生成内部不可变快照并同步派生字段（`TimeOut`、`MaxConcurrentOnConnect`、`HttpServer.Addr/IdleTimeout`、默认 Origin 校验），任务池基于最终配置创建；`ServerOption` 中直接设置的 `MaxConcurrentOnConnect`/`TimeOut` 正数优先保留；Option panic 会被隔离为返回错误。运行参数请在传入 `*WSConfig` 中配置。`Client` 创建时也会克隆当前配置快照。`WSConfig.ApplyDefaults` 本身会原地修改接收者，直接调用时如需保留原配置请先 `Clone`；`WSConfig.Clone` 会深拷贝 `TrustedProxies` 与 `EventNameWhitelist` 切片。

### 协议 v2 默认与畸形帧严格默认（V2-5 / V2-6 迁移）

- **V2-5 协议默认**：根包 `WSConfig.ProtocolVersion=""` 经 `ApplyDefaults` 归一化为 `"auto"`；服务端 `auto` 首帧嗅探兼容 v1/v2，未收到入站前的出站帧按 v2 先发先锁；`connect.ClientConfig.ProtocolVersion=""` 同样归一化为 `"auto"` 并优先 v2（新客户端默认发送 v2 帧与 v2 心跳）。两端默认配置可直接互通（v2）；显式 `"v1"` 保留 v1 黄金 4 字节帧与 `0x5753` 自定义类型兼容，显式 `"v2"` 固定 8 字节帧头；`auto` 一旦锁定即拒绝混用，协议错误按 `malformed_frame_policy` 上报/关闭；`MapLegacyType7ToSYS` 默认仍为 `false` 且仅在 v1 生效。
- **V2-6 畸形帧默认严格**：根包与 connect 的 `MalformedFramePolicy=""` 经 `ApplyDefaults` 归一化为 `"strict"`（也可显式 `"strict"`），首个畸形/协议错误帧即上报并关闭连接；旧宽松行为需显式配置：根包 `"default"` 保留连接级阈值 16、`"lenient"` 仅上报不因阈值断开；connect `"default"`/`"lenient"` 保留上报后继续读循环的兼容语义。
- **回退配置**：需要旧 v1 wire 兼容时在根包与 connect 对端显式配置 `protocol_version: "v1"`（旧类型 7 映射再配 `map_legacy_type7_to_sys: true`）；需要旧畸形帧宽松行为时根包显式设 `malformed_frame_policy: "default"`/`"lenient"`，connect 显式设 `"default"`/`"lenient"`；`protocol_version: "auto"` 与省略配置即恢复 v2 默认协商语义。
> `Stop(ctx)` 遵守传入的 `ctx` 超时（`ctx == nil` 使用 `context.Background()`；无截止时间的 `ctx` 额外受 `Server.StopTimeout` 约束，`<=0` 使用内置默认 30s），并可重复调用继续清理；`Stop` 每轮按 `Server.StopClientConcurrency`（`<=0` 且未开启 `StopAdaptiveConcurrency` 时使用默认 16；开启自适应且未显式配置时使用 `clamp(GOMAXPROCS*4, 16, 64)`）有界并发关闭客户端。若 `ctx` 携带任一已登记任务池租约（含 retired 旧池）的活跃 guarded 任务令牌（来自 `SubmitGuarded`/`RunGuarded` 或其派生 context），`Stop(ctx)` 在状态机处理前直接返回 `internal/pkg/pool.ErrReleaseFromTask`（不改变状态、不关闭 `stopCh`、不启动 goroutine、不累计 `StopAttempts`/阶段耗时、不聚合错误；根包未导出同名公开别名）。在用户回调（如 `OnConnect`/`OnClosed` 等）内重入调用 `Stop` 会直接返回 `ErrStopFromCallback` 以避免自等待（回调内启动的子 goroutine 无法识别来源，但同样受 ctx/`StopTimeout` 有界约束）。成功清理完成后才会进入 `stopped`，单客户端 `Close`/`OnClosed` 业务错误会在清理完成后通过 `errors.Join` 聚合返回且状态仍进入 `stopped`（后续 `Stop` 返回同一聚合错误）；等待超时/取消时保持 `stopping` 可重试。发送队列满返回 `ErrSendQueueFull`，超过每连接或全局字节上限返回 `ErrQueuedBytesExceeded`，已关闭连接返回 `ErrClientClosed`；丢弃/连续丢弃/被抑制错误计数可通过 `Client.DroppedMessageCount()`/`Client.ConsecutiveDroppedCount()`/`Client.DroppedErrorCount()` 或 `Client.Stats()` 观测，服务级指标可通过 `Server.Stats()` 观测（含 `State`/`Clients`/`PendingConnections`/`Spaces`/`GlobalQueuedBytes`/`OnConnectActive`/`OnConnectResidual`/`OnConnectTimeouts`/`AuthResidual`/`AuthTimeouts`/`ClosingClients`/`Stopping`/`HeartbeatScans`/`HeartbeatTimeouts`/`HeartbeatScanNanos`/`HeartbeatCloseDispatch`/`StopCloseDurationNanos`/`StopDurationNanos`/`StopRemainingClients`/`StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued`/`BudgetAnomalies`/`ForceSettledEntries`，以及 writer 池 opt-in 观测字段：`WriterPoolMode`/`WriterPoolEnabled`/`WriterPoolWorkers`/`WriterPoolBusyWorkers`/`WriterPoolPendingClients`/`WriterPoolActiveClients`/`WriterPoolOverflowWorkers`/`WriterPoolWakes`/`WriterPoolCoalescedWakes`/`WriterPoolWrites`/`WriterPoolWriteNanos`/`WriterPoolWriteMaxNanos`/`WriterPoolWriteP50Nanos`/`WriterPoolWriteP95Nanos`/`WriterPoolWriteP99Nanos`/`WriterPoolWaitNanos`/`WriterPoolWaitMaxNanos`/`WriterPoolWaitP50Nanos`/`WriterPoolWaitP95Nanos`/`WriterPoolWaitP99Nanos`/`WriterPoolWriteErrors`/`WriterPoolWriteCloseErrors`/`WriterPoolWriteTimeouts`/`WriterPoolPanics`/`WriterPoolDrainTimeouts`/`WriterPoolForceClosed`/`WriterPoolBatchRequeues`/`WriterPoolSlowWriters`；默认关闭时全为零/false/空字符串；`WriterPoolWriteErrors` 为池路径写失败总数（含关闭窗口），`WriterPoolWriteCloseErrors` 为其子集，统计非超时且属于收尾/对端关闭的写错误：客户端已处于关闭中/已关闭（`closedCh` 已关闭、`asyncCloseStarted`、状态 `CLOSEING`/`CLOSED` 或 `connForceClosed`），或明确的 peer-close 网络错误（`syscall.EPIPE`/`ECONNRESET`/`ECONNABORTED`、`websocket.ErrCloseSent`、`io.ErrClosedPipe`）；未处于关闭窗口的 `net.ErrClosed`/`io.EOF` 仍计活跃错误；超时计入 `WriterPoolWriteTimeouts` 且不计入 close 子集，活跃阶段写失败门禁应为 `WriterPoolWriteErrors - WriterPoolWriteCloseErrors == 0`；write/wait 的 P50/P95/P99 为固定大小无锁对数近似直方图估算值（0..3ns 精确，4ns..2^40ns 每倍频程 4 个子桶取桶中点，约 12.5% 桶内误差，2^40ns 以上归入溢出桶用观测最大值近似，无样本时为 0））；客户端指标含 `Client.Stats()` 新增的 `ReportQueueDropped`/`BudgetAnomalies`/`ForceSettledEntries`。

## v2 字段/锁私有化与状态 owner（B16c/B20b）

- 根包公开可变字段/锁已按 `docs/design/v2_breaking_changes.md` V2-2/V2-3 私有化：`Client.Status/IsAuth/Conn/Name/HeartbeatTime`、`Client.RWMutex/SendMutex/HeartbeatTimeRWMutex`、`Space.SpaceMutex`、`Server.Config/ServerMutex` 不再导出；`GetClients()`/`GetSpaces()` 返回独立只读快照 Map，`SetClients/SetSpaces` 为 Deprecated 安全 no-op。
- 服务端锁域拆分：原 `ServerMutex` 单锁已真正拆分为 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu`（二进制处理器由 `SetOnBinaryMessage`/`BinaryRouter.BindServer` 通过 `atomic.Pointer` 快照发布，无独立回调配置锁；保留 `serverLock()`/`fallbackServerMutex` 兼容；锁序 `serverMutex -> spacesMu/addrMu/heartbeatIndexMu`，测试见 `server_lock_split_test.go`）。
- TLS 自定义配置：`Server.SetTLSConfig` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`；`tls_mtls_sni_test.go` 覆盖 SNI 多证书/`GetCertificate`/mTLS 真实握手/`RequireTLS`+可信代理/Reload 冲突/过期与错误证书/并发 Start 扩展矩阵。
- 迁移：读取使用 `GetStatus/IsAuthenticated/GetName/GetHeartbeatTime/GetConnectTime/GetType/GetRemoteAddr/GetPath/GetRealRemoteAddr/GetID/Snapshot` 与 `Server.GetConfig/Snapshot/SnapshotClients/SnapshotSpaces/SpaceNames/SpaceCount/HasSpace`；修改使用 `SetAuth/ReName/SetName/Join/Exit/DeleteClient/JoinSpace/DeleteSpace` 等事务 API；空间成员/父子/版本权威在 `internal/spacemanager.Manager`。
- 内部 owner：`internal/clientstate.ConnState/Identity` 承载 Client 连接/认证/心跳/名称/身份；`internal/broadcaststate.Hub` 承载 Server 空间异步广播 coordinator/任务/活跃预算/停止/统计/认证槽位；`internal/serverstate.Metrics` 承载全局预算、共享帧、强关结算与 Stop 统计；根包仅保留薄适配/调度与锁外回调整合。

## 快速开始

完整可运行示例位于 [`example/basic`](example/basic/main.go)：

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

func main() {
	conf, err := ws.LoadConfig("example/config.json")
	if err != nil {
		slog.Error("load config failed", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	srv, err := ws.NewServer(context.Background(), conf, logger, func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, authData *[]byte) error {
			if authData == nil {
				return errors.New("empty auth data")
			}
			auth, err := ws.ParseClientAuthMessage(*authData)
			if err != nil {
				return err
			}
			if auth.Token != "demo-token" {
				return errors.New("invalid token")
			}
			c.SetAuth(true)
			_ = c.ReName("demo-client")
			return nil
		}
	}, func(r *http.Request, c *ws.Client) error {
		logger.Info("new client", "client_id", c.ID, "remote_addr", c.RemoteAddr)
		return nil
	})
	if err != nil {
		slog.Error("new server failed", "error", err)
		os.Exit(1)
	}

	if err := srv.Start(context.Background()); err != nil {
		slog.Error("start server failed", "error", err)
		os.Exit(1)
	}
	logger.Info("server started", "addr", srv.Addr())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Stop(stopCtx)
}
```

### 事件处理

```go
// 设置认证事件处理
server.OnAuth = func(c *ws.Client, authData *[]byte) error {
	if authData == nil {
		return errors.New("empty auth data")
	}
	authMsg, err := ws.ParseClientAuthMessage(*authData)
	if err != nil {
		return err
	}
	if authMsg.Token != "demo-token" {
		return errors.New("invalid token")
	}
	// 认证成功，置为已认证（OnAuth 返回 nil 后框架也会确保 IsAuth=true）
	c.SetAuth(true)
	// 使用 ReName 在锁保护下修改名称，避免直接写 c.Name 产生竞态
	return c.ReName("authenticated-client")
}

// 所有二进制消息（自定义非零类型，如 100）统一在这里接收原始 payload
// SetOnBinaryMessage：唯一设置/更新路径，可在 Start 前/后安全调用，热路径走原子快照，
// 启动后替换/清除立即生效（M1 运行期更新语义）。
server.SetOnBinaryMessage(func(messageType uint32, client *ws.Client, message *[]byte) error {
	logger.Info("收到二进制消息", "message_type", messageType, "client_id", client.ID)
	return nil
})

// 文本消息按严格 EventMessage JSON 解析（拒绝未知字段/尾随内容/非法 base64/空白事件名）
server.OnTextMessage = func(client *ws.Client, eventName string, message *[]byte) error {
	logger.Info("收到文本消息", "event_name", eventName, "client_id", client.ID)
	return nil
}

// 系统消息（SYS_MESSAGE）仍按 EventMessage 解析
server.OnSystemMessage = func(client *ws.Client, eventName string, message *[]byte) error {
	logger.Info("收到系统消息", "event_name", eventName, "client_id", client.ID)
	return nil
}

// 可选：完整 EventMessage 回调（含 MessageID）；设置后用于 SYS_MESSAGE/文本 EventMessage，
// 替代 OnSystemMessage/OnTextMessage（未设置时旧回调保持原行为）
server.OnEventMessage = func(client *ws.Client, message *ws.EventMessage) error {
	logger.Info("收到事件消息", "event_name", message.EventName, "message_id", message.MessageID, "client_id", client.ID)
	return nil
}

// 设置连接关闭处理；返回的 error 会合并到首个 Client.Close 返回值并通过 OnError 上报
server.OnClosed = func(c *ws.Client) error {
	logger.Info("客户端断开连接", "client_id", c.ID)
	return nil
}
```

### 用户回调责任约定

所有用户回调（`OnAuth`、`OnConnect`、`OnClose`、`OnClosed`、`OnError`、`SetOnBinaryMessage` 处理器/`BinaryRouter` 处理器、`OnTextMessage`、`OnSystemMessage`、`OnEventMessage`、`OnPing`、`OnPong`、`SpaceAuth`、`OnHandshake`、`AuthProvider` 及事件回调等）必须**非阻塞且快速返回**。回调内部阻塞、死锁、耗时或阻塞式 I/O 均由使用方自行负责保证；框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力，不承诺强制终止或抢占正在执行的回调。请避免在回调内执行耗时操作或等待自身关闭/停止。

## 核心概念

### 客户端（Client）

客户端是 WebSocket 连接的抽象，包含连接状态、认证信息、心跳时间、所属空间等属性。
状态访问可使用 `GetStatus()`、`IsAuthenticated()`、`SetAuth(bool)`；发送可使用 `Send`/`SendBytes`/`SendText`/`SendData`。

### 空间（Space）

空间是客户端的逻辑分组，支持加入、退出、重命名、删除与广播。`NewSpace(name, auth)` 在 `auth != nil` 时默认要求客户端已认证（`RequireAuth() == true`）并通过 `SpaceAuth` 校验；`auth == nil` 表示显式开放空间（不要求已认证）。加入时的权限回调在无锁状态下执行并隔离 panic；子空间退出不会移除父空间成员，删除父空间也不会级联删除子空间（详见“空间 API”）。`Space.Name` 字段已私有化，读取请用 `GetName()`；运行期修改名称请使用事务性 `Space.Rename`/`SetName`（存在成员时会拒绝；已注册空间同步更新 Server 空间注册表索引）。

### 二进制路由（BinaryRouter）

```go
router := ws.NewBinaryRouter()
const customType uint32 = 100
router.Use(customType, func(c *ws.Client, message *[]byte) error {
	// 处理自定义二进制类型 100 的消息
	return nil
})
// 可选：接入 Server 分发流程（返回 error；必须在 Server.Start 前调用，存在已有 SetOnBinaryMessage 处理器时会合并）
if err := router.BindServer(server); err != nil {
	// nil server / 已启动服务返回状态错误
}
// 或手动赋值：server.SetOnBinaryMessage(router.Handler())（推荐；启动后安全）
// 也可独立触发：err := router.Emit(customType, client, message)
```

- `BinaryFn func(c *Client, message *[]byte) error`
- 内部处理器表已私有化（由 `internal/router.Table` 承载），可通过 `Use/Handle/Get/Range/Snapshot` 受控访问；`Snapshot` 返回浅拷贝，`Range` 遍历只读快照；旧版 `BinaryRouter.Events` 直接读写请迁移到 `Use/Handle/Get/Snapshot/Range`
- `Use(mType, event)` / `Handle(mType, event)` 注册处理器（`Handle` 是同语义别名；`event == nil` 时移除；nil 接收者安全）
- `Emit(mType, c, message)` 触发处理器，未注册类型/ nil 路由器返回包装 `ErrEventNotFound` 的错误；处理器 panic 隔离并返回错误，日志优先使用 `client.WSServer` 的 logger；`Handler()` 返回可用于 `Server.SetOnBinaryMessage` 的处理函数
- `BindServer(s) error`：必须在 Server 启动前（内部创建态）调用，`s == nil` 返回参数错误、已启动返回 `ErrServerAlreadyStarted` 状态错误；通过 `Server.SetOnBinaryMessage` 发布并**合并**已有处理器：优先匹配本路由器已注册类型，未注册（`ErrEventNotFound`）时回退原有处理器，避免静默覆盖；绑定后可通过 `Use` 在运行期更新路由表
- `Merge(other, overwrite bool)`：将另一个 BinaryRouter 的路由合并到当前路由器；`overwrite=true` 时 other 覆盖同类型已有处理器，`false` 时保留当前处理器；nil 接收者/other 安全，other 为空不改变当前路由器；合并基于 `other` 当前快照，运行期并发 `Use` 与 `Merge` 最终遵循后写入者优先
- `BinaryRouter` 是可选的辅助组件；未调用 `BindServer`/`Handler` 时不会自动接入 Server 分发流程

### 文本路由（TextRouter）

```go
textRouter := ws.NewTextRouter()
textRouter.Handle("news", func(c *ws.Client, eventName string, message *[]byte) error {
	// 处理文本 EventMessage 的 news 事件
	return nil
})
textRouter.Handle("chat", func(c *ws.Client, eventName string, message *[]byte) error {
	return nil
})

// 可选：接入 Server 分发流程（必须在 Server.Start 前调用；存在已有 OnTextMessage 时会合并）
if err := textRouter.BindServer(server); err != nil {
	// nil server / 已启动服务返回状态错误
}
// 或手动赋值：server.OnTextMessage = textRouter.Handler()（需自行保证启动前设置）
// 也可独立触发：err := textRouter.Emit("news", client, message)
```

- `TextFn func(c *Client, eventName string, message *[]byte) error`
- `Use(eventName, event)` / `Handle(eventName, event)` 注册/移除（`event == nil` 移除；nil 接收者安全）；绑定后可通过 `Use`/`Handle` 运行期更新路由表
- `Get/Len/Snapshot/Range` 只读访问；`Emit` 触发处理器，未注册事件/ nil 路由器返回包装 `ErrEventNotFound` 的错误，处理器 panic 隔离
- `Handler()` 返回可用于 `Server.OnTextMessage` 的处理函数
- `BindServer(s) error`：必须在 Server 创建态（Start 前）调用，`s == nil` 返回参数错误、已启动返回 `ErrServerAlreadyStarted` 状态错误；已有 `OnTextMessage` 时优先匹配本路由器事件，未注册事件（`ErrEventNotFound`）回退原处理器
- `Merge(other, overwrite bool)`：合并另一个 TextRouter 的事件路由；`overwrite` 决定同 event_name 是否由 other 覆盖；nil 接收者/other 安全，other 为空不改变当前路由器
- **仅适用于 WebSocket 文本帧的 `EventMessage`**；`OnSystemMessage`（SYS_MESSAGE）与二进制消息仍走各自回调/`BinaryRouter`
- `Server.OnEventMessage` 优先级高于 `OnTextMessage`；设置 `OnEventMessage` 后 TextRouter 不会被分发

### 统一消息路由（MessageRouter）

```go
mr := ws.NewMessageRouter()
mr.HandleBinary(100, func(c *ws.Client, message *[]byte) error {
	return nil
}).HandleText("news", func(c *ws.Client, eventName string, message *[]byte) error {
	return nil
})
// 可选：将 Binary/Text 两侧一起绑定；必须在 Server.Start 前调用
if err := mr.BindServer(server); err != nil {
	// nil server / 已启动 / 任一路由器绑定失败；失败后应重建 Server 重新绑定
}
```

- `MessageRouter{Binary *BinaryRouter, Text *TextRouter}`：统一持有两类路由器，底层仍分别接 `SetOnBinaryMessage` 与 `OnTextMessage`，**不是单一消息表**；
- `NewMessageRouter()` 创建双侧空路由器；零值 `MessageRouter{}` 也可用，`HandleBinary/HandleText` 会惰性创建对应路由器；
- `HandleBinary(mType, event)` / `HandleText(eventName, event)` 返回自身支持链式注册；nil 接收者返回 nil；
- `Merge(other *MessageRouter, overwrite bool)` 同时合并两侧路由；nil 接收者/other 安全；`overwrite` 语义与单路由器一致；`other` 某侧为 nil 时不改动当前对应侧，当前对应侧为 nil 且 `other` 该侧非 nil 时会惰性创建后合并；
- `BindServer(s)` 只绑定非 nil 侧（两侧都 nil 为 no-op；按 Binary、Text 顺序绑定）；nil 接收者或 `s == nil` 返回参数错误；必须在创建态调用；若 Binary/Text 任一侧绑定失败会返回错误，已绑定成功的一侧不会自动回滚，调用方应重建 Server 后重新绑定；`OnEventMessage` 仍优先于 TextRouter。
- 不使用 `MessageRouter` 时，`BinaryRouter`/`TextRouter` 可独立使用；`BinaryRouter` 与 `TextRouter` 也支持各自 `Merge`。

### 消息帧结构

本库使用 WebSocket 的 Binary/Text 两种数据帧承载消息。

#### 1. 二进制消息帧（WebSocket BinaryMessage）

线协议默认 `protocol_version="auto"`（经 `ApplyDefaults` 由 `""` 归一化），**新连接/新客户端优先使用 v2（8 字节帧头）**；显式 `protocol_version="v1"` 使用 v1（4 字节帧头）保持黄金帧与自定义类型 `0x5753` 兼容。服务端 `auto` 首帧嗅探兼容 v1/v2，connect 默认发送 v2 帧/心跳并锁定 v2。

**v1 帧（显式 `protocol_version="v1"` 或 `auto` 嗅探到 v1 入站）**：4 字节大端类型头 + 原始 payload：

```text
+---------------------+--------------------------------------+
| Type (4 字节)       | Payload (N 字节，可为空)             |
| uint32, BigEndian   | 原始字节数据                          |
+---------------------+--------------------------------------+
```

**v2 帧（默认 `auto` 优先；8 字节帧头）**：

```text
+--------+---------+-------+---------------------+----------------------------+
| "WS"   | Version | Flags | Type (4 字节大端)   | Payload (N 字节，可为空)   |
| 2 字节 | 1 字节  | 1 字节| uint32              | 原始字节数据               |
+--------+---------+-------+---------------------+----------------------------+
```

```text
byte 0..1 : 魔数 "WS"（0x57, 0x53）
byte 2    : 版本字节 2
byte 3    : 标志位（保留，当前必须为 0）
byte 4..7 : 消息类型，4 字节无符号整数，大端序，非 0
byte 8..  : 原始负载，可为空（仅 8 字节帧头）
```

字段说明：

```text
Type    : 消息类型（v1/v2 均为 4 字节无符号整数，大端序；v2 从 byte 4 开始）
Payload : 原始负载，可为空（v1 空 payload 为 4 字节帧头；v2 为 8 字节帧头）
```

帧大小限制（当前实现口径已统一为完整帧）：

- `max_message_size` 默认 4MB（`0` 使用默认值）；负数或正数 `< 4` 校验失败（错误码 1006）；正数**不得超过 codec 固定上限 4MB**（`protocol.MaxFrameSize`，超过返回错误码 1006）；`protocol_version` 为 `""`/`auto`/`v2` 时正数必须 `>= 8`（容纳 v2 帧头），否则同样返回错误码 1006。
- 服务端升级连接后调用 `wsConn.SetReadLimit` 限制整条 WebSocket 消息（完整帧，含帧头）：`strict` 策略直接使用 `max_message_size`；显式 `default`/`lenient` 策略使用 `max_message_size + 64` 字节余量（`protocol.ReadLimitOverhead`，有界），让略超限帧进入应用层 codec 按 `malformed_frame_policy` 上报/排空，而不是在 gorilla 读层提前断链。
- 服务端 `Client.handleMessageWithScope` 分发二进制帧时按协商版本解码并校验完整帧大小 `<= max_message_size`（v1 含 4 字节头、v2 含 8 字节头）；文本帧同样校验 `len(data) <= max_message_size`。
- `NewClientMessage` / `NewClientMessageWithLimit` 是 **v1 格式**解析辅助：`NewClientMessage` 等价于 `max=0`，不限制大小；`NewClientMessageWithLimit(cmd, max)` 在 `max > 0` 时限制完整帧长度（`len(*cmd)`，含 4 字节帧头），超过返回 `ErrMessageTooLarge`。校验优先级固定为：nil/短于 4 字节帧头（`ErrInvalidMessage`）→ `max` 非法（`max < 0` 返回 `ErrInvalidMessage`；`0 < max < 4` 小于合法最小帧头，同时包装 `ErrInvalidMessage` 与 `ErrMessageTooLarge`）→ 类型 0（`ErrInvalidMessage`）→ 整帧超过 `max`（`ErrMessageTooLarge`）；`max == 0` 不限制，空 payload（仅 4 字节帧头）为合法输入且 `Data` 为空切片。v2 帧解析/编码通过 `internal/protocol.CodecV2`（根包/connect 连接内部按协商版本使用）完成。
- connect 客户端 `ClientConfig.MaxMessageSize` 默认 4MB（`<= 0` 使用默认值，正数须 `>= 8` 且 `<= 4MB`，否则配置错误），构造时调用 `conn.SetReadLimit`（`default`/`lenient` 策略额外 +64 字节余量），并在 `handleMessage` 中对二进制/文本帧按同一上限校验（默认 v2 帧含 8 字节头、显式 v1 含 4 字节头）；读取循环收到的超限二进制/文本帧按 `malformed_frame_policy` 处理（v2 默认 `strict` 断开连接；显式 `default`/`lenient` 保持上报后继续当前连接的兼容语义）。

编码示例（v1，自定义类型 `100`，payload 为 `{}`，十六进制）：

```text
+-------------+---------+
| Type        | Payload |
| 00 00 00 64 | 7B 7D   |
+-------------+---------+
```

构造与解析：

- `NewSendMessage(Type, data)`：构造 v1 `4 字节 Type + payload` 帧；`Type == 0` 始终返回 `ErrInvalidMessage`；普通消息（如 `AUTH`/`SYS_MESSAGE`/自定义类型）`data` 为 nil 或空时返回 `ErrInvalidMessage`；控制类型（`HEARTBEAT`/`PING`/`PONG`/`RES_CONNECT`）允许 nil/空 payload，生成仅含 4 字节帧头的合法帧
- `NewSendMessageWithObject(Type, obj)`：先校验 `Type == 0`（返回 `ErrInvalidMessage`，优先于 JSON 编码错误）再 JSON 序列化 `obj` 并构造帧
- `Client.SendData(Type, data)` / `Space.SendData` / `connect.ClientConnect.SendData` / `connect.ReconnectClient.SendData`：JSON 序列化后按当前连接的协议版本自动加上帧头（默认 `auto` 优先 v2 的 8 字节头；显式 `v1` 为 4 字节头）；`Type == 0` 返回 `ErrInvalidMessage`
- `Client.Send(m)` / `SendBytes` / `Space.Send(id, m)` / `Space.SendBytes`：发送**完整二进制帧**（`m.Message` 或 `data` 原样发送），不会自动添加帧头；`auto` 锁定后需与连接版本匹配，调用方需自行保证帧头格式
- `NewClientMessage` / `NewClientMessageWithLimit`：解析 v1 二进制帧；nil、短于 4 字节或 Type=0 返回 `ErrInvalidMessage`，完整帧长度超过限制返回 `ErrMessageTooLarge`，`Data` 为 payload 切片（空 payload 时为空切片），`Message` 为完整帧

空 payload 约定：

- 接收解析：v1 仅含 4 字节类型头（或 v2 仅含 8 字节帧头）、payload 为空的帧是合法输入，`NewClientMessage`/`NewClientMessageWithLimit` 正常返回，`Data` 为空切片；`HEARTBEAT`/`PING`/`PONG`/`RES_CONNECT` 等类型会以空 payload 回调处理器。
- 发送构造：`NewSendMessage` 对控制类型（`HEARTBEAT`/`PING`/`PONG`/`RES_CONNECT`）允许空 payload；普通消息仍拒绝 nil/空 payload（返回 `ErrInvalidMessage`）。也可通过 `SendBytes`/`Send` 发送自行构造的完整帧（需匹配连接协商版本）。当前 `connect` 心跳固定发送单字节 payload `{20}`：默认 `auto` 发送 v2 帧（`"WS"` 头 + HEARTBEAT + `{20}`），显式 `v1` 发送 4 字节头 v1 帧（等价 `NewSendMessage(HEARTBEAT, &[]byte{20})`）；`AUTH`/`SYS_MESSAGE`/文本 `EventMessage` 等业务消息仍需非空合法 JSON。

二进制消息类型定义（常量仅定义到 `SYS_MESSAGE`；其他非零类型值作为自定义二进制类型直接透传）：

```text
AUTH        = 1
  Payload  : JSON ClientAuthMessage(type/id/timestamp/token)
  分发     : OnAuth(c, data)；未认证时默认仅允许 AUTH，认证失败或重复认证会关闭连接（`unauth_control_frame_policy=allow_ping_pong` 时额外放行应用层 PING/PONG 类型，见下）

HEARTBEAT   = 2
  Payload  : 任意（可为空）
  分发     : 更新心跳时间并调用 OnHeartbeat

PING        = 3
  Payload  : 任意
  分发     : OnPing（应用层 Ping）

PONG        = 4
  Payload  : 任意
  分发     : 更新心跳时间并调用 OnPong（应用层 Pong）

RES_CONNECT = 5
  Payload  : 任意
  分发     : OnReConnect（当前仅回调；会话恢复协议见下方设计约定）

SYS_MESSAGE = 6
  Payload  : JSON EventMessage
  分发     : 解析后调用 OnSystemMessage(client, event_name, data)

自定义类型   > 6 / 非零
  Payload  : 任意原始字节
  分发     : SetOnBinaryMessage(messageType, client, payload) / BinaryRouter 处理器
```

### AUTH 认证数据与确认边界（AUTH=1）

`AUTH=1` 在本项目中仅作为认证消息的传输类型，**不规定认证数据的具体结构**：

- `AUTH` payload 为调用方自定义的原始字节（JSON、Protobuf、二进制等均可）；库不做业务认证字段解析。
- `ClientAuthMessage`/`ParseClientAuthMessage`/`NewClientAuthMessage` 仅为示例与兼容便利类型，**不是强制协议**；后续使用方可定义自己的认证结构。
- 若使用方需要服务端认证确认（ACK/拒绝），仍应复用 `AUTH=1`，由使用方在 payload 中定义 `kind`/`ok`/错误原因等字段并自行实现匹配与状态机；本项目不新增消息类型，也不固定 ACK/DENY 数据结构。
- 当前实现仅把客户端发出的 AUTH 交给服务端 `OnAuth`（或 `default_accept_auth`）处理，不自动发送服务端 ACK；`OnReconnect` 不代表服务端已接受认证。

**会话恢复不在本项目范围内**（见 [`docs/design/scope_boundaries.md`](docs/design/scope_boundaries.md)）：本项目以 Go package 形式提供连接、收发、事件、空间等基础能力，不管理业务身份/会话存储。`ReconnectClient` 只负责重新建连并重新发送认证数据；服务端 ID/UUID、空间成员关系、订阅、服务端数据和未发送消息的恢复由客户端/业务层自行处理。`RES_CONNECT=5` 仅保留为消息常量与 `OnReConnect` 回调入口，框架不执行会话恢复，使用方可自定义其 payload 语义。

> 旧版消息枚举仅保留源码迁移用 Deprecated 别名（不保证 wire 兼容）：`BL_MESSAGE = 6`（已与 `SYS_MESSAGE = 6` 冲突）、`LegacySYSMessage = 7`，以及 `UNKNOWN=8`、`ALARM=9`、`EVENT=10`、`UPFILE=11`、`DOWNFILE=12`、`CLIENT_INFO=13`、`PIC_UPLOAD=14`、`VIDEO_UPLOAD=15`、`CONCEAL_PICUPLOAD=16`、`JOIN_SPACE=17`、`EXIT_SPACE=18`、`LOG_UPLOAD=19`。新代码请使用自定义非零 `ClientMessageType` 并通过 `SetOnBinaryMessage` 处理器（或 `BinaryRouter` 处理器）处理；收到旧类型值 6 会按 `SYS_MESSAGE` 严格解析，值 7..19 会进入自定义二进制分支。

认证 Payload 示例：

```json
{
  "type": 2,
  "id": 1001,
  "timestamp": 1700000000,
  "token": "demo-token"
}
```

> 说明：WebSocket 控制帧（Ping/Pong/Close）由 gorilla/websocket 在底层处理；本库为真实 Ping/Pong 控制帧安装了处理器，同样会更新心跳时间并触发 `OnPing`/`OnPong`。

### 未认证控制帧策略（V2-7）

- 默认严格拒绝（`unauth_control_frame_policy=""`（默认值，`ApplyDefaults` 保留 `""`，语义等价 `reject`）或 `"reject"`）：未认证阶段仅放行 `AUTH` 二进制帧，其它二进制类型（含 `HEARTBEAT`/`PING`/`PONG`）与文本帧都会上报并关闭连接，且不会续期绝对认证截止时间 `authDeadline`。
- opt-in 兼容放行（`"allow_ping_pong"`）：仅额外允许未认证的 `PING`/`PONG` 应用层控制类型通过，调用既有 `OnPing`/`OnPong` 回调并按控制帧刷新心跳更新时间与读截止；读截止仍受绝对认证截止时间 `authDeadline` 约束、不会被控制帧延长，`HEARTBEAT` 及其它非 `AUTH` 帧仍按默认拒绝/关闭。该策略不改变已认证连接行为。
- 回退/安全建议：生产默认保持严格拒绝，要求客户端先完成 `AUTH`；仅在需要兼容既有未认证应用层保活客户端时显式配置 `allow_ping_pong`，回退时将配置设回 `""` 或 `"reject"` 即可恢复严格默认语义。

#### 2. 文本消息帧（WebSocket TextMessage）

文本帧内容为 UTF-8 JSON，结构对应 `EventMessage`：

```text
event_name : string        事件名称，必填且不能为空/空白（同时拒绝超长、非法 UTF-8、控制字符）
message_id : string        可选消息 ID
data       : base64 string 原始 []byte 数据，经 encoding/json 默认编码为 base64
```

```json
{
  "event_name": "news",
  "message_id": "optional-message-id",
  "data": "aGVsbG8="
}
```

- `ParseEventMessage`/`ValidateEventName` 为导出的严格解析与校验 API（根包与 connect 共用同一实现）：拒绝空输入（错误文案为 `invalid message: event message is empty`）、未知字段、尾随多余内容、非法 base64（由 `encoding/json` 校验）与非法事件名（空、纯空白、超过 256 字节、非法 UTF-8、含控制字符）；事件名校验失败或白名单不匹配上报 `DATA_SCHEMA_ERROR`；connect 生产路径已直接复用 `ws.ParseEventMessage`/`ws.EventNameAllowed`，不再保留本地解析副本
- `message_id` 为线路兼容字段：`ParseEventMessage` 会严格解析并保留该字段；`OnSystemMessage`/`OnTextMessage` 旧回调签名仅传递 `event_name` 与 `data`，不传递 `message_id`；设置 `Server.OnEventMessage(func(client,*EventMessage) error)` 后可获取完整 `EventMessage`（含 `MessageID`/`EventName`/`Data`），设置后对 SYS_MESSAGE/文本事件 Message 替代旧回调（未设置时旧回调保持原行为）
- `data` 在 Go 中为 `[]byte`，经 `encoding/json` 默认编码为 base64 字符串；服务端解析后以解码后的原始字节通过 `OnTextMessage(client, event_name, data)` 传入
- `event_name_whitelist` 非空时，`SYS_MESSAGE` 与文本事件名都必须命中白名单；配置项首尾空白会在 `ApplyDefaults` 中去掉，匹配比较时白名单项也按去除首尾空白后的名称进行
- 文本消息需要客户端已认证；未认证连接发送文本消息会被关闭连接
- 非法 JSON 会触发 `DATA_SCHEMA_ERROR`；`SYS_MESSAGE` 与文本消息解析/白名单/大小校验失败时累计畸形帧计数（见 `Client.Stats().MalformedFrames`）。v2 默认 `malformed_frame_policy="strict"` 下首个畸形/协议错误帧即上报并断开连接；显式 `"default"` 保留达到每连接阈值 16 后关闭的旧兼容行为，`"lenient"` 仅上报不因阈值关闭；二进制畸形帧始终立即关闭连接（超限上报 `MESSAGE_TOO_LARGE`）

> 相关 API：`EventMessage`、`ParseEventMessage`、`ValidateEventName`、`SendText`、`Space.SendAllText`、`connect.ClientConnect.SendText`。

### 消息类型

```text
AUTH        = 1   认证消息
HEARTBEAT   = 2   心跳消息
PING        = 3   Ping 消息
PONG        = 4   Pong 消息
RES_CONNECT = 5   重连消息
SYS_MESSAGE = 6   系统消息（走 OnSystemMessage）
```

> 其他非零消息类型值可作为自定义二进制消息，直接透传给 `SetOnBinaryMessage` 处理器（或 `BinaryRouter` 处理器），无需预定义常量。旧枚举（`BL_MESSAGE`、`LegacySYSMessage`、`UNKNOWN`..`LOG_UPLOAD`）仅作为 Deprecated 源码别名保留以辅助迁移，详见上文“二进制消息类型定义”说明。

## API 文档

### 服务器 API

#### `NewServer(ctx context.Context, config *WSConfig, logger *slog.Logger, start ServerOption, connect OnConnectHandle) (*Server, error)`

创建并校验配置，初始化服务器（不启动监听）。内部先克隆配置再应用默认值与校验，不修改调用方配置；随后执行 `ServerOption` 并基于 NewServer 传入配置的独立副本重新规范化/校验生成内部快照（`Server.Config` 字段已私有化，运行期修改不再生效，读取请使用 `GetConfig()`）。

#### `Server.OnConnect` / `Server.MaxConcurrentOnConnect` / `Server.OnClosed` / `Server.OnAuth`

- `OnConnect` 受 `connect_timeout_seconds` 超时和 `MaxConcurrentOnConnect`（默认 64，可由配置 `max_concurrent_on_connect` 设置，`Server` 字段在构造/`Start` 时归一化）并发上限约束。注意 `OnConnect` 在 HTTP Upgrade 成功（101）之后执行，达到并发上限时**不会**作为 HTTP 握手错误返回，而是记录日志并关闭已升级的连接（`ErrOnConnectConcurrency` 会出现在日志/错误路径中）；超时后立即释放在途连接记账与信号量槽位并计入 `OnConnectTimeouts`/`OnConnectResidual`，残留阻塞回调仍计入并发上限，残留数达到上限后拒绝新连接以避免无限积累；回调 panic 被隔离为错误并释放槽位。`OnConnect` 成功返回后才设置绝对认证截止时间，避免合法慢 `OnConnect` 侵蚀认证预算。用户回调阻塞/耗时由使用方负责保证快速返回，框架不承诺强制终止残留回调。
- `OnAuth` 复用同一有界并发上限（默认 64），在连接绝对认证截止时间内执行（超时立即释放槽位并计入 `AuthTimeouts`/`AuthResidual`，残留达到上限后拒绝新认证槽位）；回调 panic/错误/超时会上报 `AUTH_ERROR` 并关闭连接，回调返回后会再次校验连接状态与认证截止时间，关闭或过期连接不会提交 `IsAuth=true`。`SetAuth(true)` 同样拒绝已关闭或超过认证截止时间的连接。
- `OnClosed` 在客户端关闭流程中同步执行；返回的 error/panic 会合并到首个 `Client.Close` 返回值并通过 `OnError` 上报，并发/后续 `Client.Close` 共享该聚合错误；`Server.Stop` 聚合单客户端关闭/OnClosed 错误并在清理完成后返回（仍进入 `stopped`）。在用户回调内重入调用 `Server.Stop` 返回 `ErrStopFromCallback`。

#### `Server.OnHandshake func(r *http.Request, header ws.Header)`

握手前回调（在升级路径中执行，panic 会被隔离）：可在回调中通过 `header.Set(...)`（`ws.Header` 自有接口，提供 `Get/Set/Add/Values/Keys`）设置握手响应头，或结合 `ws.SetOperation(ctx, op)` 设置 `Transport.Operation`；`NewServer` 的默认标准库 handler 会在分发前为请求注入 `*ws.Transport` 上下文（等价原 gin 中间件效果，不再依赖 Kratos），可在回调/中间件使用 `ws.FromServerContext(ctx)` 读取 `Transporter`，并复用同一 `ReplyHeader` 作为升级响应头。默认同步执行；启用 `callback_control_enabled` 后受 `callback_timeout_seconds` 与 `callback_max_concurrency` 约束，超时仅提前返回并计残留（超时后回调若继续修改 `ReplyHeader` 的并发责任由调用方承担）。`Server.OnConnect` 受 `connect_timeout_seconds` 约束，panic 与错误会关闭连接并释放连接配额。

#### HTTP 入口迁移（v2 移除 gin/Kratos 公开类型）

根包已移除 `Server.Router`、`Server.Upgrade(*gin.Context)` 及 gin/Kratos 依赖；`NewServer` 的 `HttpServer.Handler` 默认使用标准库 `ServeHTTP`（`GET /` 升级、其余路径/方法 404，并在分发前注入 `*ws.Transport` 上下文）。使用 gin 的项目迁移到可选适配包 `github.com/jiaqinglv/wsx/adapters/gin`（`Handler`/`Register`），使用 Kratos 的项目迁移到 `github.com/jiaqinglv/wsx/adapters/kratos`（`Handler`/`Register`/`RegisterPath`，以及 `MountedServer`/`NewMountedServer`、`StandaloneServer`/`NewStandaloneServer`：混合挂载用 `MountedServer` 交给 `kratos.App` 管理并由根包 `StartHandlerOnly` 仅启动状态机/心跳/生命周期（不绑定内部监听、不启动内部 HttpServer.Serve/TLS watcher、`Addr()` 保持空，配置 `Addr` 仍须非空合法但不被绑定；执行与 `Start` 相同配置校验，含 `Addr` 非空、`HttpServer` 非空、TLS 证书文件校验；handler-only 下根包 `Server.Endpoint()` 返回状态错误（无监听端点），`MountedServer` 不实现 `Endpoint()`；`Start`/`StartHandlerOnly` 为非阻塞返回，运行期监听/Serve 错误经 `OnError`/日志上报，不会自动让 `kratos.App` 退出，如需 App 退出需业务侧监控/自定义 wrapper）；独立部署用 `StandaloneServer` 的 `Endpoint()` 返回基于配置地址的 `ws://`/`wss://`（配置 TLS 证书文件或自定义 TLS 时为 `wss`）），或直接将 `UpgradeHTTP`/`ServeHTTP` 挂到自定义路由；自定义中间件可在调用入口前通过 `ws.NewServerContext`/`ws.FromServerContext` 传递 Transport 并设置 Operation/ReplyHeader。Kratos 注意事项：`Server.Handle(path, http.Handler)` 是 HTTP transport 正式路由入口（不要使用已移除的 `Server.Router`/`Upgrade(*gin.Context)`）；Kratos `Use` 只作用于生成式 handler/`Router` Context 链路，**不会**自动包裹 `Handle` 注册的 WS handler，握手前中间件应使用 `khttp.Filter`（或在 adapter 外显式包装 handler），且 Filter 必须保留/显式实现或转发 `http.Hijacker`（仅实现 `Unwrap()` 不足：gorilla/websocket v1.5.3 与 adapter `Handler` 都直接断言 `w.(http.Hijacker)`；直接不包装 `ResponseWriter` 最安全，包装后丢失 Hijacker 会导致升级失败；adapter 仅对明确 WebSocket 升级意图（GET、`Connection: Upgrade`、`Upgrade: websocket` 且具备 `Sec-WebSocket-Key`/`Sec-WebSocket-Version`）且 `ResponseWriter` 不支持 Hijack 时返回清晰 500）；混合挂载可运行示例见 `example/kratos-http/`（`khttp.Timeout(0)` 会全局关闭同一 Kratos HTTP server 所有路由的 1s 超时，属折中；`StrictSlash=true` 下 `/ws/` 会 301，客户端应使用精确 `/ws`）。

#### `(s *Server) UpgradeHTTP(w http.ResponseWriter, r *http.Request)` / `ServeHTTP(w, r)`

框架无关的标准库升级入口：`UpgradeHTTP` 复用同一升级核心（来源校验、配额预占/释放、Transport 注入、`OnHandshake`、`OnConnect`、注册），错误响应保持旧版兼容语义（500 `Internal server error`、503 `connection limit reached`/`server stopped`、400 空 body，均 `text/plain; charset=utf-8`）。`ServeHTTP` 实现 `http.Handler`，分发前为请求注入 `*ws.Transport`，仅对 `GET /` 执行升级，其余路径/方法返回 `404 page not found`（`Content-Type: text/plain`，与旧版 gin 默认 404 一致）；不自动注册健康检查/业务路由，自定义路径直接挂 `UpgradeHTTP`。开发监听使用 `ServeHTTP`；gin/Kratos 路由请使用上述可选适配包。

#### `(s *Server) Start(ctx context.Context) error`

同步绑定 `config.Addr` 并启动监听与心跳；绑定失败返回错误。

#### `(s *Server) StartHandlerOnly(ctx context.Context) error`

与 `Start` 相同的状态机/配置校验/心跳/`Stop` 生命周期，但不绑定网络监听、不启动内部 `HttpServer.Serve`/TLS watcher；`Addr()` 保持为空；执行与 `Start` 相同的配置校验（含 `Addr` 非空、`HttpServer` 非空、TLS 证书文件校验，但不会绑定 `Addr`）。handler-only 启动后根包 `Endpoint()` 返回状态错误（无监听端点），混合挂载使用不实现 `Endpoint()` 的 `MountedServer`。`Start`/`StartHandlerOnly` 为非阻塞返回，运行期监听/Serve 错误通过 `OnError`/日志上报，不会自动让 `kratos.App` 退出（与 Kratos 内置 server Start 阻塞到错误/停止不同）；如需 App 退出需业务侧监控/自定义 wrapper。用于 Kratos HTTP 等宿主负责监听的挂载模式（`adapters/kratos.MountedServer.Start` 调用此入口）。

#### `(s *Server) Heartbeat() error` / `CheckHeartbeat() error`

`Heartbeat` 阻塞运行心跳检测循环，直到上下文取消或 `Stop`；`CheckHeartbeat` 执行一次心跳检查，通过幂等异步关闭（`triggerAsyncClose`）关闭已失效/超时/未认证超时的客户端，不阻塞心跳循环等待慢 `OnClosed`，并仅在发现已关闭/无效/超时条目时清理注册表（清理本身仍为全表扫描）。`CheckHeartbeat` 通过内部 `heartbeatScanMu` 全程单飞，每次扫描只捕获一次 `now`；清理注册表与投递异步关闭前校验注册表指针 owner 身份，仅当 owner 校验通过且本次 `triggerAsyncClose()` CAS 成功时才同时计入 `HeartbeatTimeouts` 与 `HeartbeatCloseDispatch`，`cleanupClosedClients` 与关闭路径按指针身份 `CompareAndDelete` 防止误删同 ID 新连接。心跳时间在内部使用原子 `lastSeenNano` 更新与读取（内部字段，不新增公开 API；兼容手工构造客户端回退 `HeartbeatTime`）、扫描复用快照缓冲以减少稳态分配；支持 `heartbeat_scan_mode`=`index`（默认分桶时间轮索引）/`legacy`（O(n) 单飞全表扫描回退）/`shadow`（影子比对），失效回退与重建状态可由 `Server.Stats()` 观测；扫描次数、超时数、最近扫描耗时与关闭投递数可通过 `Server.Stats()` 的 `HeartbeatScans`/`HeartbeatTimeouts`/`HeartbeatScanNanos`/`HeartbeatCloseDispatch` 观测。`enable_heartbeat` 开启时 `Start` 会自动启动心跳循环，通常无需手动调用。

#### `(s *Server) Stop(ctx context.Context) error`

按 ctx 超时优雅停止服务器，支持重复调用；`ctx == nil` 使用 `context.Background()`（不再回退可能已取消的 `BaseContex`），无截止时间的 ctx 受 `Server.StopTimeout` 约束（`<=0` 默认 30s）。每轮按 `Server.StopClientConcurrency`（`<=0` 且未开启 `StopAdaptiveConcurrency` 时默认 16；自适应开启且未显式配置时 `clamp(GOMAXPROCS*4,16,64)`）有界并发关闭客户端。若 `ctx` 携带任一已登记任务池租约（含 retired 旧池）的活跃 guarded 任务令牌（`SubmitGuarded`/`RunGuarded` 的 ctx 或 `WithCancel`/`WithValue`/`WithTimeout` 等派生 ctx；nil/普通外部 ctx、跨池令牌、任务结束/panic/取消跳过/提交失败后的逃逸 ctx 不命中），在状态机处理前直接返回 `internal/pkg/pool.ErrReleaseFromTask`，不修改状态/不关闭 `stopCh`/不启动 goroutine/不累计 `StopAttempts` 与阶段耗时、不聚合；根包未导出同名公开哨兵别名。在用户回调内重入调用返回 `ErrStopFromCallback`。单客户端 `Close`/`OnClosed` 业务错误会被记录日志并在清理完成后聚合返回（`errors.Join`，完成状态仍进入 `stopped`）；等待超时/取消保持可重试状态。首轮超时后重试会继续等待已有在途关闭 worker/`closeDone`（`closingEntry` 仅在 worker 真正退出后删除），成功返回前会确保客户端进入 `CLOSED` 且 `closeDone` 完成。最近一次 Stop 总耗时、客户端关闭阶段耗时及关闭后仍未完成回调的客户端数可通过 `Server.Stats()` 的 `StopDurationNanos`/`StopCloseDurationNanos`/`StopRemainingClients` 观测；各阶段耗时、尝试次数、失败阶段与 closing worker 状态可通过 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued` 观测（`StopAttempts` 仅统计实际进入 stopAttempt 的尝试；`StopLastErrorStage` 为最近失败阶段 `precheck`/`heartbeat`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`/`drainCallbacks`/`clearSpaces`，成功清空，失败后未执行阶段不刷新耗时）。

#### `(s *Server) Stats() ServerStats`

返回服务器轻量运行指标快照（nil 安全）：`State`（内部状态）、`Clients`、`PendingConnections`、`Spaces`、`GlobalQueuedBytes`、`OnConnectActive`、`OnConnectResidual`、`OnConnectTimeouts`、`CallbackActive`（回调控制当前占槽数）、`CallbackResidual`（超时/放弃但仍在运行的残留回调数）、`CallbackTimeouts`（回调超时累计）、`CallbackAcquired`（回调准入累计）、`CallbackRejected`（回调准入拒绝累计，默认关闭时为 0）、`AuthResidual`、`AuthTimeouts`、`ClosingClients`、`Stopping`；性能观测字段 `HeartbeatScans`（扫描次数）、`HeartbeatTimeouts`（心跳/认证超时命中数）、`HeartbeatScanNanos`（最近一次扫描耗时纳秒）、`HeartbeatCloseDispatch`（超时异步关闭投递数）、`StopCloseDurationNanos`（最近一次 Stop 客户端关闭阶段耗时纳秒）、`StopDurationNanos`（最近一次 Stop 流程耗时纳秒）、`StopRemainingClients`（最近一次 Stop 客户端关闭阶段结束仍未完成关闭/回调的客户端数）、`StopAttempts`（实际进入 stopAttempt 的 Stop 尝试次数；任务 guarded ctx 自调用/用户回调重入等前置返回不计数）、`StopLastErrorStage`（最近一次失败 Stop attempt 的阶段名：`precheck`/`heartbeat`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`/`drainCallbacks`/`clearSpaces`；成功 attempt 清空为空串，失败后未执行的后续阶段不刷新其耗时），`StopHeartbeatNanos`（最近一次 Stop 停止心跳阶段耗时纳秒）、`StopInFlightNanos`（最近一次 Stop 等待在途 Upgrade/OnConnect 阶段耗时纳秒）、`StopHTTPShutdownNanos`（最近一次 Stop HTTP Shutdown 阶段耗时纳秒，nil HttpServer 不记录）、`StopWaitGroupNanos`（最近一次 Stop 等待后台 goroutine 阶段耗时纳秒）、`StopReleaseTaskNanos`（最近一次 Stop 释放任务池阶段耗时纳秒）、`StopClearSpacesNanos`（最近一次 Stop 清理空间阶段耗时纳秒）、`ClosingClientsRunning`（当前已开始执行的 Stop 关闭 worker 数；私有 `closingEntry` 仅在 worker 退出后从 closingClients 删除）、`ClosingClientsQueued`（当前已标记但尚未开始执行的 Stop 关闭 worker 数）、`BudgetAnomalies`（全局预算下界不足/重复释放等异常累计）、`ForceSettledEntries`（强关/panic/Close 路径强制结算的在途预算条目累计）、`BudgetMode`（当前预算计费口径：`logical`/`single_charge`，由 `SharedPayloadSingleCharge` 决定）、`SharedFramesActive`（当前活跃共享帧数量）、`SharedFrameBytes`（当前共享帧物理字节占用）、`FrameBudgetReserves`（共享帧全局预算预留累计次数）、`FrameBudgetReleases`（共享帧全局预算释放累计次数）、`HeartbeatScanMode`（当前配置心跳扫描模式：`legacy`/`shadow`/`index`）、`HeartbeatScanShards`（生效分片数）、`HeartbeatIndexTracked`（索引跟踪条目数）、`HeartbeatIndexCompat`（legacy 兼容客户端数）、`HeartbeatIndexBuckets`（活跃桶数）、`HeartbeatIndexDue`（到期候选累计）、`HeartbeatIndexRearms`（rearm 累计）、`HeartbeatIndexRebuilds`（重建累计）、`HeartbeatIndexFallbacks`（自动回退累计）、`HeartbeatIndexStale`（陈旧候选累计）、`HeartbeatShadowChecks`（影子校验累计）、`HeartbeatShadowMismatches`（影子差异累计）、`HeartbeatIndexBlocked`（索引是否被粘滞禁用）、`HeartbeatShadowQualified`（shadow 观察窗口是否合格）、`StopNotifyMode`（有效 Stop 通知模式 `sync`/`async`）、`StopNotifyWorkers`（通知 worker 配置快照值；sync 不创建 worker）、`StopNotifyQueueDepth`（终端通知队列深度 gauge）、`StopNotifyQueueFull`（终端槽/准入满累计）、`StopNotifyDropped`（非终态错误通知淘汰累计）、`StopNotifyPanics`（通知/OnClosed panic 恢复累计）、`StopCallbacksPending`（已准入未 finalize 终态回调 gauge）、`StopCallbackWaitTimeout`（准入+回调完成等待超时累计）、`SpaceBroadcastQueueDepth`（异步广播已接纳未完成任务数）、`SpaceBroadcastQueueBytes`（异步广播任务 payload 预占字节）、`SpaceBroadcastActiveSpaces`（活跃空间 coordinator 数）、`SpaceBroadcastActiveTasks`（当前派发执行中任务数）、`SpaceBroadcastEnqueued`（收件人成功入队累计）、`SpaceBroadcastRejected`（提交拒绝累计）、`SpaceBroadcastQueueFull`（任务数满拒绝累计）、`SpaceBroadcastCanceled`（取消/ctx 取消终态任务累计）、`SpaceBroadcastCompleted`（成功完成终态任务累计）、`SpaceBroadcastFailed`（非取消/删除/完成的失败终态任务累计）、`SpaceBroadcastDeleted`（空间删除终态任务累计）、`SpaceBroadcastAuthActive`（当前占槽认证回调数，含 residual）、`SpaceBroadcastAuthResidual`（已 settled 但回调仍运行的残留，≤AuthWorkers）、`SpaceBroadcastAuthTimeouts`（认证超时 fail-closed 累计）、`SpaceBroadcastAuthCapacityExhausted`（认证槽位耗尽失败累计）、`SpaceBroadcastAuthRejected`（认证拒绝/迟到 true/策略版本变化拒绝累计）、`SpaceBroadcastQueueWaitNanos`（异步广播任务入队到派发等待累计纳秒）、`SpaceBroadcastQueueWaitMaxNanos`（异步广播最大排队等待纳秒）、`SpaceBroadcastSnapshotNanos`（异步广播成员快照累计纳秒）、`SpaceBroadcastSnapshotMaxNanos`（异步广播最大成员快照耗时纳秒）、`SpaceBroadcastFanoutNanos`（异步广播扇出累计纳秒）、`SpaceBroadcastFanoutMaxNanos`（异步广播最大扇出耗时纳秒）、`SpaceBroadcastWorkerQueueDepth`（异步广播 worker 当前队列深度）、`SpaceBroadcastBatches`（异步广播 worker 批次累计）、`SpaceBroadcastWorkerDrains`（异步广播 worker 队列排空操作累计）、`SpaceBroadcastWorkerDrainedJobs`（worker 批量取出的任务累计）、`SpaceBroadcastBatchSize`（worker 批处理大小，1 为关闭）、`SpaceBroadcastSyncCalls`（同步广播有效调用累计）、`SpaceBroadcastSyncNanos`（同步广播快照+扇出累计纳秒）、`SpaceBroadcastSyncMaxNanos`（单次同步广播最大总耗时纳秒）、`SpaceBroadcastSyncSnapshotNanos`（同步广播成员快照累计纳秒）、`SpaceBroadcastSyncSnapshotMaxNanos`（同步广播最大成员快照耗时纳秒）、`SpaceBroadcastSyncFanoutNanos`（同步广播扇出累计纳秒）、`SpaceBroadcastSyncFanoutMaxNanos`（同步广播最大扇出耗时纳秒）、`SpaceManagerMode`（有效空间管理诊断模式 `off`/`shadow`/`manager`，默认 `manager` 且 Manager 始终为权威数据源）、`SpaceManagerShadowChecks`（Manager 不变量校验累计次数）、`SpaceManagerShadowMismatches`（Manager 校验失配累计次数，正常为 0）。

#### `(s *Server) Health() ServerHealth` / `HealthHandler() http.HandlerFunc`

`Health` 仅原子读取 `Server.state`（不获取业务锁/不调用 `Stats`），返回 `ServerHealth{Healthy, State}`：仅 `running` 为 `Healthy=true`，`created`/`stopping`/`stopped`/未知（含 nil Server）为 `false`，`State` 字符串为 `"created"`/`"running"`/`"stopping"`/`"stopped"`/`"unknown"`。`HealthHandler` 返回可自行挂载的 handler（不自动注册 `/healthz`）：`GET`/`HEAD` 返回 JSON（健康 200，否则 503；`HEAD` 不写 body），其他方法返回 405 + `Allow: GET, HEAD`；`Content-Type: application/json`，JSON tag 为 `healthy`/`state`。

#### `Client.TraceID() string` / `SpanID() string` / `TraceFlags() byte`

`Server.EndpointForRequest(r *http.Request) (*url.URL, error)` 使用请求 Host 与现有 `endpointScheme`（TLS/可信代理 X-Forwarded-Proto）生成请求感知端点（v2 推荐的所有请求路径端点入口：`Transport.Endpoint` 为 `scheme://host+path`，`EndpointForRequest` 为无 path 的 `scheme://host`，`Endpoint()` 保留为无请求上下文的配置/监听基地址）；nil/空 Host 回退 `Endpoint()`，非法 Host 返回参数错误，不查询/不清空 query/fragment。`Server.ServeHTTP` 与 `Server.UpgradeHTTP` 共用升级路径会读取入站 `Traceparent` 头并用 `internal/traceparent` 严格解析 v00；有效上下文在客户端暴露/注册前写入不可变字段，可通过 `Client.TraceID()`/`SpanID()`（W3C parent-id）/`TraceFlags()` 读取，并包含在 `Client.Snapshot()`；缺失、非法、全零、大写或未知版本头静默忽略（不影响升级）。nil Client 返回空/0；当前仅入站解析，出站传播待后续。

#### `prometheus` 包（opt-in 文本导出）

新增独立可选包 `github.com/jiaqinglv/wsx/prometheus`（无第三方依赖、不自动注册路由/全局指标）：另有 `prometheus/metricsadmin` 可选包提供配置化独立内部 `/metrics` HTTP 服务（TLS/mTLS + Basic Auth，默认合并 `MetricsText`+`WriterPoolMetricsText`+`BroadcastMetricsText`，`writer_pool_metrics`/`broadcast_metrics` 默认开启、显式 false 关闭；新增可选 `callback_metrics` 开关 `CallbackMetrics *bool`，nil 默认 false、显式 true 才合并 `CallbackMetricsText`；见 `docs/kratos_integration.md` §5）；`StatsSource` 接口（`*ws.Server` 满足）；`Handler(source)` 挂载后 GET 返回 Prometheus 文本格式（`text/plain; version=0.0.4; charset=utf-8`）、HEAD 同头无 body、其他方法 405 + Allow，nil source 视作零值统计；`WriteMetrics(w, ws.ServerStats)`/`MetricsText(ws.ServerStats)` 导出 `ServerStats` 数值/布尔字段（`ws_server_` 前缀、counter/gauge，无高基数标签；字符串/枚举字段暂不导出）；客户端侧新增 `ClientStatsSource`（`*ws.Client` 满足）、`ClientHandler(source)`、`WriteClientMetrics(w, ws.ClientStats)`/`ClientMetricsText(ws.ClientStats)`（`ws_client_` 前缀，无 ID 标签，枚举 `Status` 暂不导出）。

#### `(s *Server) ReloadTLSCert() error`

从当前配置的 `tls_cert_file`/`tls_key_file` 重新加载证书并原子替换证书文件模式监听的证书槽：新连接立即使用新证书，已有连接不中断；读取/坏 PEM/证书私钥不匹配时保留旧证书并返回错误（累计失败计数，watcher 同时记录日志）。`tls_reload_interval_seconds>0` 时 `Start` 会启动一个挂在 `stopCh`/`wg` 上的可选 watcher，按文件大小/mtime 变化触发重载（未变化不重复加载，坏文件保留旧证书且未变化不重复尝试），`Stop` 会等待其退出；默认 `0` 不启动任何 watcher goroutine。若通过 `SetTLSConfig` 设置了自定义 `tls.Config`（优先于证书文件，含 `GetCertificate`/`GetConfigForClient`/mTLS/SNI 等回调与字段），不会覆盖用户回调或启动证书文件 watcher，`ReloadTLSCert` 返回 `ErrorCategoryServer`/`ErrorCodeConflict` 的安全拒绝错误；`SetTLSConfig` 与 `Start` 通过同一启停锁串行化避免启动竞态；`SetTLSConfig` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`，`tls_mtls_sni_test.go` 覆盖 SNI 多证书/`GetCertificate`/mTLS 真实握手/`RequireTLS`+可信代理/Reload 冲突/过期与错误证书/并发 Start 扩展矩阵。

#### `(s *Server) GetConfig() *WSConfig`

返回当前生效配置的独立深拷贝（`Clone`）：优先内部不可变快照 `cfg`，手工构造 `Server` 回退内部私有配置副本；nil Server/未配置返回 nil。修改返回副本不影响 Server；不提供运行期热更新。

#### `Server.StopTimeout time.Duration`

无截止时间 ctx 调用 `Stop` 时的默认超时上界；`<=0` 使用内置默认 30s（带 deadline 的 ctx 以 ctx 为准）。

#### `Server.StopClientConcurrency int`

`Stop` 每轮关闭客户端的最大并发数；`<=0` 默认按 `StopAdaptiveConcurrency` 决定：开启时 `clamp(GOMAXPROCS*4, 16, 64)`，否则默认 16；显式 `>0` 始终优先。仅影响关闭并发度，仍受 `StopTimeout`/传入 `ctx` 总预算约束。

#### `Server.StopAdaptiveConcurrency bool`

默认 false；在 `StopClientConcurrency<=0` 时启用自适应 Stop 关闭并发（`clamp(GOMAXPROCS*4, 16, 64)`）；显式 `StopClientConcurrency>0` 始终优先。不新增每连接 goroutine/等待器。

#### `(s *Server) Addr() string`

返回实际监听地址（`Start` 后有效；`StartHandlerOnly` 不绑定监听，`Addr()` 保持为空）。

#### `(s *Server) Kind() ws.Kind` / `Endpoint() (*url.URL, error)`

返回 transport 适配信息：`Kind` 为自有类型 `ws.Kind` 的 `ws.KindWebsocket`（值 `websocket`，不再依赖 Kratos）；`Endpoint` 在配置 `tls_cert_file`/`tls_key_file` 或自定义 TLS 时返回 `wss://<监听地址>`，否则返回 `ws://<监听地址>`（不含请求 path；请求感知端点用 `EndpointForRequest`）；handler-only 模式无监听端点，`Endpoint()` 返回状态错误。

#### `Transport`（自有 ws transport，仅服务端握手阶段可用）

- 根包公开 `Transport`/`Transporter`/`Kind`/`KindWebsocket`/`Header` 与 `SetOperation`/`NewServerContext`/`FromServerContext`，不暴露第三方 Kratos 类型；`Header` 提供 `Get/Set/Add/Values/Keys`。
- `Kind()` 返回 `websocket`；`Endpoint()` 返回 `scheme://host+path`（含当前请求路径）；`PathTemplate()` 当前直接返回请求 `URL.Path`（未做路由模板替换）。
- `Operation()`/`Request()` 通过内部读写锁保护（可并发读取）；`SetOperation(ctx, op)` 可在中间件/`OnHandshake` 中更新 operation，`FromServerContext(ctx)` 读取 `Transporter`；`RequestHeader()`/`ReplyHeader()` 提供握手请求/响应头，`ReplyHeader` 与升级响应头复用同一 map。
- 复用上下文中的已有 `Transport` 时会按当前请求刷新 `Request`、`RequestHeader`、`Endpoint`、`PathTemplate`，保留自定义 `Operation`（为空时用当前请求方法/路径填充）与 `ReplyHeader`，避免中间件改写请求后字段不一致。
- `Transport` 构造发布后其余字段视为只读，包含同步锁，使用后不要按值复制；仅服务端握手阶段可用，`Server.OnHandshake` 中的 `ReplyHeader` 设置会传入 gorilla Upgrader。

#### `(s *Server) GlobalQueuedBytes() int64`

返回当前全局发送排队字节占用，配合 `max_total_queued_bytes` 观测全局背压。

#### `(s *Server) SetData(key any, value any)` / `GetData(key any) any`

服务器级内存数据存取（key 需为 string）。

#### `(s *Server) GetClientWithId(clientId int64) *Client`

根据客户端 ID 获取客户端；不存在返回 `nil`。

#### `(s *Server) LookupClient(clientId int64) (*Client, error)`

根据客户端 ID 获取客户端；不存在时返回包装 `ErrClientNotFound` 的统一 `*ws.Error`（旧 `GetClientWithId` 保持返回 `nil` 的兼容契约）。

#### `(s *Server) GetClientStatus(clientId int64) string`

获取客户端状态字符串：`NO_CONN`/`CONNECTED`/`CLOSEING`/`CLOSED`/`UNKNOWN`。

#### `(s *Server) JoinSpace(space *Space) error` / `DeleteSpace(spaceName string) error` / `ExitSpace(spaceName string, id int64) error`

注册空间、删除空间、将指定客户端移出空间。`JoinSpace` 校验空间名称非空且唯一、所属 Server 唯一，拒绝已删除空间、正在停止/已停止的 Server（`ErrServerClosed`），以及跨 Server 或未注册的 `FatherSpace`（自引用、成环也拒绝）；`DeleteSpace` 只清理同 Server 注册表中子空间的 `FatherSpace` 引用，不级联删除子空间，空间不存在返回包装 `ErrSpaceNotFound` 的错误；`ExitSpace` 在 Server 停止时返回 `ErrServerClosed`。

#### `(s *Server) SendAllSpace(spaceName string, Type ClientMessageType, data any) []error`

向空间内全部成员广播 JSON 消息（不排除任何成员，包括 ID=0 成员；内部走不排除路径而非 `Space.SendAll(0,...)`）；`Type == 0`、Server 已停止（`ErrServerClosed`）、空间不存在或已删除返回单项错误；已关闭/关闭中/异步关闭中的成员静默跳过（关闭竞态产生的 `ErrClientClosed` 在客户端已进入关闭状态时也静默跳过），其他逐收件人发送/权限错误聚合返回并包装为 `*BroadcastRecipientError`（保留原始文案与 `errors.Is/As` 链）。错误聚合采用有上限契约：单次最多保留前 64 条逐收件人错误样本（内部常量 `maxBroadcastErrorSamples = 64`），超出部分合并为末尾一条汇总错误（文案 `space broadcast: N more recipient errors omitted`）；若空间在发送过程中被删除，仍会在末尾追加 `ErrSpaceDeleted`（汇总错误与删除错误不包装）。同步广播无 `RecheckAuthOnSend` 时在单次锁域内完成状态/成员/预算/入队与精确复核，`RecheckAuthOnSend` 时回调在锁外执行后最终精确复核；广播仍为调用方 goroutine 内同步 O(n) 遍历。

#### `(s *Server) SendAllSpaceAsync(ctx, spaceName, Type, data) (*BroadcastTask, error)` / `SendAllSpaceBytesAsync` / `SendAllSpaceTextAsync`

7a/7b opt-in 空间异步广播与有界认证执行器：提交仅做校验/编码/有界接纳，成员快照在派发点生成，最多 `SpaceBroadcastWorkers` 固定 worker 按 clientID 分片 FIFO 执行最终锁域入队；同一 Space 内同一收件人跨广播保持提交顺序，跨 Space 不保证相对顺序。需先启用 `space_broadcast_async_enabled`；`RecheckAuthOnSend && SpaceAuth != nil` 时由 7b 有界认证执行器调用（固定 `space_broadcast_auth_workers` 槽位、`space_broadcast_auth_timeout_seconds` 超时 fail-closed、槽位只在回调真实返回后释放、残留≤槽位数；容量耗尽 `ErrSpaceBroadcastAuthCapacity`；策略版本变化/迟到 true 不放行），SpaceAuth 仍锁外调用/panic 隔离；`ErrSpaceBroadcastAuthUnsupported` 仅兼容保留，有效 auth 不再返回。`requireAuth` 只读复核不通过记 Failed。队列/字节满分别 `ErrSpaceBroadcastQueueFull`/`ErrQueuedBytesExceeded`，空间 dispatcher 上限 `ErrSpaceBroadcastSpaceLimit`，禁用 `ErrSpaceBroadcastDisabled`，Server/空间删除按 `ErrServerClosed`/`ErrSpaceDeleted`。`BroadcastTask.Wait(ctx)` 完成优先、wait ctx 取消不取消任务、`Cancel()` 幂等仅停止未处理批次；认证回调内同 goroutine 调用本任务 `Wait` 返回 `ErrWouldBlock`（优先于完成/ctx 检查；回调派生子 goroutine 不继承 GID，无法检测、文档禁止并由 ctx/超时约束）；挂死回调不被 Stop 强停，只占用有界认证槽位直到真实返回，任务/Stop/Delete 可 fail-closed 收敛。`BroadcastResult` 计数互斥、`Samples` 上限 `space_broadcast_max_error_samples`、`Omitted` 为未保留样本数；任务完成仅代表入队/跳过/拒绝决策完成，不代表网络写出，不替代 `Client.Close` 排空。错误队列/Stats 见 `Server.Stats()` 的 `SpaceBroadcast*` 字段；DeleteSpace 返回后不再成功入队，Stop 停止接纳并取消未开始/未决策批次，不等待网络写。

#### `(s *Server) SendClient(spaceName string, id int64, Type ClientMessageType, data any) error`

向空间内指定客户端单播 JSON 消息；`Type == 0` 返回 `ErrInvalidMessage`，Server 已停止返回 `ErrServerClosed`，空间/目标不存在（`ErrClientNotFound`/`ErrSpaceNotFound`）、目标未连接（`ErrClientNotConnected`）或已关闭（`ErrClientClosed`）返回错误；目标校验/发送错误包装为 `*BroadcastRecipientError`（保留原文案与 `errors.Is/As` 链）。

#### `(s *Server) GetSpace(spaceName string) *Space` / `LookupSpace(spaceName string) (*Space, error)` / `GetAllSpaceName(spaceName string) []string` / `GetSpaceClientsId(spaceName string) []int64`

查询空间（`GetSpace` 不存在返回 `nil`，`LookupSpace` 不存在返回包装 `ErrSpaceNotFound` 的错误）、空间名称列表与空间成员 ID 列表（`GetAllSpaceName` 的入参为兼容保留，当前未使用）。

#### `(s *Server) GetSpaces() *Map[string, *Space]` / `SetSpaces(*Map[string, *Space])` / `GetTask() *pool.Pool` / `SetTaskChecked(*pool.Pool) error`

`Server.Spaces` 与 `Server.Task` 字段已私有化。`GetSpaces()` 返回注册表的独立只读快照 Map（修改返回 Map 不影响注册表）；空间/成员关系必须通过 `JoinSpace`/`DeleteSpace`/`ExitSpace` 等事务 API 维护；`SetSpaces` 为 Deprecated 安全 no-op 兼容 shim，不再允许替换注册表绕过不变量。`GetTask()` 读取任务池指针（nil 安全）；v2/B21b 起移除公开 `SetTask` 运行期静默换池入口，仅保留带状态校验的 `SetTaskChecked(task)`：只在 `Created`（Start 前）允许设置/清空（`task == nil` 可清空并禁用惰性创建），Running/Stopping/Stopped 返回 `*ws.Error`（`ErrorCategoryServer`/`ErrorCodeState`，分别包装 `ErrServerAlreadyStarted`/`ErrServerClosed`）且不替换当前池，并与 Start/Stop 通过 `startMu` 串行。Start 前多次 `SetTaskChecked` 会安装多代租约（旧代际标记 retired 但仍登记），`SubmitTask`/`RunTask` 绑定当前代际，`Server.Stop` 在状态迁移前冻结全部已登记租约（含 retired）并等待/按池去重恰好释放各池，超时重试只等待既有释放完成；自调用检测覆盖全部已登记租约。`SubmitTask(ctx, func(context.Context)) error` / `RunTask(ctx, func(context.Context) error) error` 使用当前任务池快照并经 `SubmitGuarded`/`RunGuarded` 执行（任务 ctx 携带 TaskGuard，任务内 `Server.Stop(taskCtx)` 返回 `internal/pkg/pool.ErrReleaseFromTask` 且不改变状态/指标；nil Server/task/池/停止后各有明确错误，panic 包装 `pool.ErrTaskPanicked`）。兼容任务池按需惰性创建：`NewServer`/`finishInit` 不无条件创建池；`GetTask` 首次在 Created/Running 状态调用时创建并返回同一指针（`newPoolFn` 失败时记录日志返回 nil，不 panic），`SubmitTask`/`RunTask` 按需确保创建；Stop 只在入口读取现有池快照（不因停止而新建池）并仅释放实际创建/绑定的池；`GetTask` 在 Stopping/Stopped 不创建新池；显式 `SetTaskChecked`（含 nil）仍可覆盖/清空。`Server.Config`/`Server.ServerMutex` 已按 v2 私有化：配置读取使用 `GetConfig()`，外部不再直接持有/替换服务器锁；服务端原单锁已拆为 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容）。

### 客户端 API

#### `NewWebSocketClient(ID int64, Name string, Path string, Type ClientType, Conn *websocket.Conn, Server *Server) *Client`

创建新的客户端实例（通常由 `Server.ServeHTTP`/`UpgradeHTTP` 内部调用）。`Client` 导出字段包含 `RemoteAddr`（开启 `trust_proxy` 且直连对端为可信代理时解析 `X-Forwarded-For` 得到的有效地址；v2 规范：未改写/真实对端统一为规范化 `host:port`（IPv4-mapped IPv6 归一化为 IPv4，IPv6 使用标准压缩形式并加方括号），命中 XFF 时为规范化裸 IP（代理不携带客户端源端口），无法解析的输入保持原值）与 `RealRemoteAddr`（规范化真实对端 `host:port`，未经过代理重写）。nil 安全规范化访问器：`RemoteIP()`/`RealRemoteIP()`（canonical IP，支持裸 IP/`ip:port`/`[IPv6]:port` 并 Unmap）、`RemotePort()`/`RealRemotePort()`（仅有效 host:port 返回端口，裸 IP/无端口返回空）、`RemoteHostPort()`（IP 与端口均有效时返回 canonical `net.JoinHostPort`，否则空）。客户端创建时会克隆 Server 的当前配置快照。真实 WebSocket Ping/Pong 控制帧由 gorilla 消费但已安装处理器：更新心跳时间、刷新已认证连接读空闲截止、触发 `OnPing`/`OnPong`；Ping 处理器在 `OnPing` 未主动回复（同 goroutine 调用 `Pong`）时自动回复 Pong，并使用连接内局部回复标记避免并发 `Pong` 干扰。

#### `(c *Client) DroppedMessageCount() uint64` / `ConsecutiveDroppedCount() uint64` / `DroppedErrorCount() uint64` / `Stats() ClientStats`

`DroppedMessageCount` 返回因发送队列满或每连接/全局排队字节超限而被丢弃的消息总数；`ConsecutiveDroppedCount` 返回当前连续丢弃次数（成功入队后清零）；`DroppedErrorCount` 返回因 `OnError` 同 goroutine 重入而被抑制的错误上报数量。`Stats()` 返回客户端指标快照（nil 安全）：`Status`、`Authenticated`、`QueuedBytes`、`DroppedMessages`、`ConsecutiveDrops`、`DroppedErrors`、`DropErrorReports`、`SuppressedDropReports`、`ReportTimeouts`、`ReportQueueDropped`、`BudgetAnomalies`、`ForceSettledEntries`、`MalformedFrames`、`OnClosedRunning`、`CloseDone`。丢弃错误上报按连接限频（1s 窗口内合并抑制计数，不逐条启动 goroutine），同 goroutine 重入错误上报被抑制；跨 goroutine 错误经单 worker 串行派发且调用方最多等待 500ms（写协程触发时不等，避免自阻塞）。错误上报队列（`internal/clientstate.ReportQueue`，Client 内部字段 `reportQ`）固定上限 64：满时 `CLOSE_ERROR` 可挤出一条非关键任务以保留关键关闭错误，其他新错误直接丢弃并计入 `ReportQueueDropped`（满日志限频）；关闭后/late `reportError` 仍由单 worker 串行处理，保证 `OnError` 不并发且不阻塞 `Close`。队列预算按入队时记录归属释放、不读取当前配置或当前 `WSServer`，下界不足/重复释放计入 `BudgetAnomalies`；Close/强关/panic 结算在途帧预算并计入 `ForceSettledEntries`，但不会清零仍被 writer 使用的 payload。

#### `(c *Client) SetSlowConsumerMaxDrops(maxDrops int)`

运行时设置慢消费者连续丢弃阈值；`<=0` 表示禁用自动隔离。连续丢弃计数 `>=` 阈值时通过 CAS 仅触发一次异步关闭并上报 `QUEUE_FULL_ERROR`（成功入队后连续计数与触发标记清零，因此运行时下调阈值仍可触发）；默认值来自配置 `slow_consumer_max_drops`（默认 `0` 禁用）。

#### `(c *Client) SendData(Type ClientMessageType, data any) error`

将对象序列化为 JSON 后发送二进制帧（按当前连接协议版本自动添加帧头：默认 `auto` 优先 v2 的 8 字节头，显式 `v1` 为 4 字节头）；`Type == 0` 返回 `ErrInvalidMessage`。

#### `(c *Client) Send(m ClientMessage) error` / `SendBytes(m *[]byte) error` / `SendText(m *[]byte) error`

发送原始帧：`Send` 发送 `m.Message` 中的完整二进制帧，`SendBytes` 发送完整二进制帧，`SendText` 发送文本帧；均不会自动添加类型头。`Send` 的 `m.Message == nil`，或 `SendBytes`/`SendText` 的 `m == nil` 返回 `ErrInvalidMessage`。

#### 公开所有权发送（opt-in 零拷贝，默认安全拷贝路径不变）

以下 API 为显式 opt-in 所有权移交入口，默认 `Send*`/`SendAll*`/`SendBytes`/`SendText` 等安全拷贝语义与性能行为保持不变；不调用这些 API 无需迁移。

- **释放契约**：调用成功即表示 `data` 所有权已移交；在 `onRelease` 被调用前，调用方不得修改、复用或释放 `data` 底层内存（`onRelease` 可为 nil）。`onRelease` 恰好调用一次（写完成、写失败、队列满/字节预算超限丢弃、关闭中止、空间删除、目标/权限校验失败等均触发），且总在客户端/Space/队列锁外执行，回调 panic 被隔离。队列/异步广播路径下若 Close/强关发生在 writer 仍持有 payload 期间，释放延迟到 writer 真正退出后；同步直写路径在调用返回前完成写与释放。空/nil slice 兼容并按同一契约释放一次。
- **语义风格**：`Space.SendAllBytesOwned/SendAllTextOwned` 与 `Server.SendAllSpaceBytesOwned/SendAllSpaceTextOwned`、`Client.SendAllSpaceBytesOwned/SendAllSpaceTextOwned` 在广播时所有收件人共享同一只读 payload，通过引用计数聚合各收件人 writer 的退出/失败/丢弃，最后一个 writer 退出且广播处理完成后 `onRelease` 恰好执行一次；任一收件人失败不会提前释放其他 writer 仍使用的 payload。
- **异步空间广播**：`Server.SendAllSpaceBytesOwnedAsync/SendAllSpaceTextOwnedAsync` 将所有权移交 `BroadcastTask`；任务提交失败也在返回前释放一次；任务取消/停止不撤回已入队消息，已入队 writer 退出后才释放。
- **connect 客户端**：`ClientConnect.SendBytesOwned/SendTextOwned` 及 `*Context` 变体同时覆盖默认同步写与 opt-in `SendQueue` 异步队列（入队/等待者/单写 worker/写失败/关闭丢弃/等待取消/未启动/未认证错误路径）；`ReconnectClient` 提供同名包装，重连当前不可用时立即释放并返回重连错误。 在 opt-in `single_writer` 模式下 `onRelease` 运行在唯一 writer worker 上：回调内同步 `Send/SendBytes/SendBytesOwned/Ping/Pong` 会立即返回包装 `ws.ErrWouldBlock` 的错误（避免等待自身），异步 `SendQueue` 入队路径不变；需要在回调内继续发送时应改用异步入队或从其他 goroutine 发送。
- **可选有界帧池**：`FramePool`/`FramePoolConfig`/`FramePoolStats`/`NewFramePool`（内部实现 `internal/framepool`）可在 `onRelease` 中归还/复用缓冲（例如 `pool.Put(buf)`）；等待 writer 退出前不会提前复用或清零，池容量/总字节/单缓冲上限有界。默认发送路径不使用池。
- **测试门禁**：`owned_send_test.go`、`owned_send_space_test.go`、`owned_send_stress_test.go`、`connect/owned_send_test.go`、`connect/owned_send_stress_test.go` 覆盖成功/失败/丢弃/强关/writer-done/共享引用计数/FramePool 复用/并发压力；`ws_faultinject` 覆盖回调恰好一次与故障点触发。

#### `(c *Client) Ping(appData string) error` / `Pong(appData string) error`

发送 WebSocket Ping/Pong 控制帧；连接已关闭返回 `ErrClientClosed`。

#### `(c *Client) SetTimeOut(t time.Duration)`

设置客户端 `TimeOut`（兼容旧接口；写超时优先使用配置的 `write_timeout_seconds`）。

#### `(c *Client) JoinSpace(space *Space) error` / `ExitSpace(spaceName string) error` / `GetSpace(spaceName string) *Space`

空间成员管理。`ExitSpace` 同时清理客户端与服务端空间表。

#### `(c *Client) GetSpaces() *Map[string, *Space]` / `SetSpaces(*Map[string, *Space])`

`Client.spaces` 已移除并由 `spacemanager.Manager` 权威持有客户端成员关系；`GetSpaces()` 返回独立只读快照 Map（反向指针投影同步视图），成员关系通过 `JoinSpace`/`ExitSpace`/`LockExitSpace` 事务 API 维护；`SetSpaces` 为 Deprecated 安全 no-op 兼容 shim。`Client.Name`/`Status`/`IsAuth`/`Conn`/`HeartbeatTime` 与 `Client.RWMutex`/`SendMutex`/`HeartbeatTimeRWMutex` 已按 v2 私有化：名称修改使用 `ReName`/`GetName`，状态/认证/连接/心跳读取使用 `GetStatus`/`IsAuthenticated`/`Snapshot`/`GetHeartbeatTime`/`HasConn`，底层状态由 `internal/clientstate.ConnState` owner 承载；修改请使用 `SetAuth`/`ReName` 等受控 API。原 `Client.Datas` 字段已移除，客户端自定义数据请由业务侧自行维护。

#### `(c *Client) LockExitSpace(spaceName string) error`

调用方需自行串行化对同一客户端的并发空间操作（`Client.RWMutex` 已私有化）；未持锁直接使用 `ExitSpace`。

#### `(c *Client) SendAllSpace(spaceName string, Type ClientMessageType, data any) []error`

向客户端所在空间的其他成员广播消息（排除自己），返回逐收件人错误聚合；错误样本为 `*BroadcastRecipientError` 包装，上限/汇总契约与 `Space.SendAll` 一致（前 64 条 + 汇总错误，汇总与末尾 `ErrSpaceDeleted` 不包装）。

#### `(c *Client) SendAllSpaceBytes(spaceName string, data *[]byte) []error` / `SendAllSpaceText(spaceName string, data *[]byte) []error`

向客户端所在空间的其他成员广播原始二进制/文本帧（排除自己），返回逐收件人错误聚合；错误样本为 `*BroadcastRecipientError` 包装，错误上限/汇总/删除错误契约与 `Space.SendAll` 一致。

#### `(c *Client) SendClient(spaceName string, id int64, Type ClientMessageType, data any) error`

通过客户端所在空间向指定 ID 客户端发送 JSON 消息。

#### `(c *Client) Listen()`

幂等启动客户端读循环（`sync.Once`）；通常由 `Server.Upgrade` 在注册客户端后内部调用，外部通常无需手动调用。

#### `(c *Client) Close() error`

关闭连接并清理空间、队列与回调，首个关闭流程的返回值会聚合底层连接关闭错误、`Server.OnClosed` 返回的 error/panic 等（`errors.Join`；`OnClosed` 错误同时通过 `OnError` 上报）。并发或后续重复调用会等待首个关闭流程（`closeDone` 完成边界包含 `Server.OnClosed` 回调）结束并共享其聚合错误，等待超过 1 秒返回 `ErrCloseTimeout`；在 `OnClosed` 回调内或写协程内重入调用 `Close` 返回 `ErrCloseInProgress`。收到对端真实 WebSocket Close 帧/CloseError（1006 异常断开除外，按读错误上报且不伪造 Close 负载）时会先触发客户端的 `OnClose` 回调，并确保连接最终进入关闭状态（即使自定义 `OnClose` 未调用 `Close`）。`Server.Stop` 也会等待所有客户端的 `closeDone` 完成。

#### `(c *Client) GetStatus() ClientStatus` / `IsAuthenticated() bool` / `SetAuth(bool)` / `ReName(string) error`

状态与认证访问器；`ReName` 在锁保护下修改客户端名称。

#### `(c *Client) GetName() string` / `Snapshot() ClientSnapshot` / `SnapshotSpaces() []*Space`

只读快照访问器（优先使用访问器/快照）：`GetName` 返回 `ConnState` 名称快照，nil Client 返回 `""`。`Client.Snapshot()` 返回 `ClientSnapshot{ID,Name,RemoteAddr,RealRemoteAddr,Type,Path,Status,IsAuth,HasConn,ConnectTime,HeartbeatTime,WSServer,TraceID,SpanID,TraceFlags}`（不包含 `*websocket.Conn`，用 `HasConn` 表示连接存在；Trace 字段来自入站 upgrade `Traceparent` 头，无有效上下文时为空/0）；身份字段来自不可变 `internal/clientstate.Identity` owner，连接/认证/心跳/名称来自 `internal/clientstate.ConnState` owner（心跳与状态分属 owner 内两把叶子锁，不保证跨字段同一原子瞬间）；nil Client 返回 `Status=CLOSED`。`GetPath/GetRealRemoteAddr/GetRemoteAddr/GetType/GetConnectTime/GetID` 提供身份只读访问器；`SnapshotSpaces` 返回空间反向投影快照并过滤 nil 值（nil map/Client 返回 nil，非 nil 空表返回非 nil 空切片）。

### 并发集合（ws.Map）

`ws.Map[K, V]` 是零值可用、并发安全的泛型 map，用于通过 `Space.GetClients()`/`Client.GetSpaces()`/`Server.GetSpaces()` 获取的成员/空间表及内部注册表（对应字段已私有化，见空间 API 说明）。

```go
buf := m.SnapshotInto(nil) // []ws.MapEntry[int,string]；锁内复制快照
buf = m.RangeInto(buf, func(k int, v string) bool {
	// 回调在锁外执行，可重入访问/修改 m；返回 false 提前结束遍历
	return true
})
ok := m.CompareAndDelete(1, "one") // 值比较删除：类型相同、可比较且值相等才删除
```

- 常用方法：`Insert`（仅不存在时插入并返回是否插入）、`Set`、`Get`、`GetOrInsert`（不存在插入返回 `(value,false)`，存在返回 `(existing,true)`）、`Del`、`CompareAndDelete(key, expected)`（仅 key 存在且存储值与 expected 动态类型相同、可比较且值相等时删除并返回 true；不存在/类型不同/不可比较如 slice/map/func 返回 false，不 panic、不调用回调；nil Map 安全返回 false）、`Len`、`String`（快照格式化）。
- `Range(fn)` 每次调用生成锁外独立快照；默认内部通过所属 Map 的有界 `sync.Pool` 缓冲复用减少临时分配（单缓冲容量上限 16384，超限清理丢弃；回调 panic 时锁已释放、panic 原样传播、缓冲由 GC 回收），公开 API/行为/并发/重入语义与默认值不变；回调内可再次访问/修改 Map，适合低频或无需调用方管理缓冲的场景。
- `SnapshotInto(buf)` / `RangeInto(buf, fn)` 使用调用方复用切片做一次性快照，签名使用导出的 `[]MapEntry[K,V]`（`MapEntry{Key,Value}`），先在锁内复制、再在锁外回调（同样可重入访问/修改 Map；`fn == nil` 时 `RangeInto` 只返回快照），返回切片保留可复用容量；包内保留 `type mapEntry = MapEntry` 兼容别名。复用前会清理 `buf[:len(buf)]` 可见旧元素以避免缩容/复用残留引用，因此调用方**应原样传回上次返回的切片**（不要截断或改变 len），不要只传 `buf[:0]` 期望清理旧引用；实现不隐式清理整个 `cap`。nil/零值 `Map` 同样清理传入切片可见旧元素后返回空切片。
- `Map` 自 2027-01-01 工作树（未提交）起 `NewMap` 默认 16 分片（零值 `Map` 仍为单分片兼容路径）；显式单分片回退使用 `NewShardedMap(0)` / `NewShardedMap(1)`（`shards<=1` 等价单分片，其余向上取最近 2 的幂、最大 64），并通过 `ShardCount()` 查询实际分片数。分片 Map 单键操作只锁目标分片，`SnapshotInto`/`RangeInto`/`Range`/`String` 在全部读锁内复制/合并后于锁外回调或格式化，保持与单分片一致的快照与重入语义；`Len` 为计数维护的并发观测值，不保证与随后快照同一时点。`Server.clients` 默认 `server_clients_shards=16`（JSON 显式 0 或显式 1 可回退单分片；Go 零值 0 不可区分，Go 侧回退请用 1）；空间成员权威已迁移至 `internal/spacemanager.Manager`（其内部 32 分片）。

### 空间 API

#### `NewSpace(name string, auth SpaceAuth) (*Space, error)`

创建空间；`name` 不能为空。`auth != nil` 时默认 `RequireAuth() == true`，加入空间要求客户端已认证（`c.IsAuthenticated()`）并通过 `auth` 校验；`auth == nil` 表示显式开放空间（不要求认证）。

#### 空间认证与父子关系配置

- `SetSpaceAuth(auth SpaceAuth)` / `GetSpaceAuth() SpaceAuth`：并发安全设置/读取 `SpaceAuth` 回调（字段已私有化）；回调在锁外执行并隔离 panic。
- `SetRequireAuth(require bool)` / `RequireAuth() bool`：设置/读取加入时是否要求客户端已认证。关闭 `RequireAuth` 只影响 `IsAuthenticated` 前置检查，若设置了 `SpaceAuth` 仍会执行回调。
- `SetRecheckAuthOnSend(recheck bool)`：是否在广播/单播发送前重新执行 `SpaceAuth`（`RequireAuth` 也会在发送前检查 `IsAuthenticated`）；默认仅在加入时校验。同步广播在无 `RecheckAuthOnSend` 时走单次锁域组合校验（私有客户端锁 -> Space 私有锁 -> Map，一次性完成状态/成员/预算/入队并做精确 token/指针/删除复核）；开启 `RecheckAuthOnSend` 时保持在锁外执行认证回调，随后再做最终精确复核入队；无新增配置开关/旧路径开关，旧同步发送辅助 wrapper 已清理，生产路径统一经当前内部实现。
- `GetFatherSpace() *Space` / `SetFatherSpace(parent *Space)`：读取/并发安全设置父空间引用（`FatherSpace` 字段已私有化）。`SetFatherSpace` 对已删除空间静默忽略；已注册空间校验自引用、父空间已删除、成环、跨 Server 及父空间已注册（非法设置被忽略）；未注册空间允许先记录（仍拒自引用/已删除父/成环），`Server.JoinSpace` 注册时会严格校验并拒绝跨 Server/未注册父空间等非法关系。
- `SetFatherSpaceChecked(parent *Space) error`：并发安全设置父空间并返回校验错误（拒绝 nil 空间/已删除空间/自引用/父空间已删除/跨 Server/未注册父空间/成环）。
- `GetName() string` / `SetName(name string) error` / `Rename(newName string) error`：`Space.Name` 字段已私有化；`SetName` 与 `Rename` 具有相同的事务语义（同名重命名在任意成员状态下都是幂等 no-op；nil 空间/空名/已删除空间 `ErrSpaceDeleted`/改名时存在成员/已注册空间重名均返回错误；已注册空间同步更新注册表索引 key，未注册空间仅更新内部名称），并发安全。
- v2 空间单一数据源：`internal/spacemanager.Manager` 是成员、token、成员版本、删除墓碑、父子关系与客户端→空间成员关系的唯一权威；已移除包级 `spaceRelationMu` 与旧字段双写，命名空间/实例级适配器使用 `relMu`（锁序 `relMu -> serverMutex -> client.rwMutex -> spaceMutex -> adapter.mu -> Manager.mu`，Manager 锁为叶锁，回调/快照/预算释放在锁外）。`DeleteSpace` 在事务内标记删除/摘除/清理子空间父引用，成员与反向投影由 Manager 原子清理。
- 字段私有化与访问器：`Space.Name`、`Space.clients/memberTokens/memberSeq/memberVersion`、`Client.spaces`、`Server.spaces`、`Server.Task` 字段已私有化/移除，分别通过 `GetName/SetName`、`GetClients`（只读快照 Map）、`GetSpaceAuth/SetSpaceAuth`、`GetFatherSpace/SetFatherSpace/SetFatherSpaceChecked`、`GetSpaces`（Client/Server 只读快照 Map）、`GetTask/SetTaskChecked` 访问（`SetTask` 已按 v2 移除）；`SetClients`/`SetSpaces` 为 Deprecated 安全 no-op shim，不能绕过 Manager/注册表不变量。成员/空间关系必须通过 `Join/Exit/DeleteClient/JoinSpace/DeleteSpace` 等事务 API 维护。2027-01-01 工作树已移除公开 `Server.OnBinaryMessage` 字段与 `callbackCfgMu`，二进制处理器仅通过 `SetOnBinaryMessage`/`BinaryRouter.BindServer` 发布原子快照（公开 `BinaryRouter.Use/Handle/Merge/Emit/Get/Range/Snapshot` 保持，`TextRouter`/`MessageRouter` 公开注册/合并 API 见上文消息路由说明）。`Space.SpaceMutex`、`Server.ServerMutex`/`Config`、`Client.Name`/`Status`/`IsAuth`/`Conn`/`HeartbeatTime` 与 `Client.RWMutex`/`SendMutex`/`HeartbeatTimeRWMutex` 已按 v2 私有化；`Server.serverMutex` 已拆为 `serverMutex`/`spacesMu`/`heartbeatIndexMu`/`addrMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容）；连接/认证/心跳/名称由 `internal/clientstate.ConnState` owner 承载，身份由 `internal/clientstate.Identity` owner 承载，异步广播 hub 状态由 `internal/broadcaststate.Hub` 承载，异常/预算/Stop 计数由 `internal/serverstate.Metrics` 承载。
- `Space.GetClients()`、`Client.GetSpaces()`、`Server.GetSpaces()` 返回的成员/空间表类型仍为项目自有的并发安全泛型集合 `*ws.Map`，但 v2 起返回独立只读快照副本（修改不影响内部状态）；只读一致快照优先使用 `Snapshot`/`SnapshotMembers`/`SnapshotClients`/`Server.SnapshotSpaces`/`Client.SnapshotSpaces`。`Map` 仍提供 `Insert`/`Set`/`Get`/`GetOrInsert`/`Del`/`CompareAndDelete`/`Len`/`Range`/`RangeInto`/`SnapshotInto`/`String`。

#### `(s *Space) GetClients() *Map[int64, *Client]` / `SetClients(*Map[int64, *Client])`

`Space.clients`/`memberTokens`/`memberSeq`/`memberVersion` 字段已移除，成员/ token /版本/删除墓碑/父子关系由 `spacemanager.Manager` 单一数据源持有。`GetClients()` 返回成员表的独立只读快照 Map（修改返回 Map 不影响成员关系）；成员关系必须通过 `Join`/`Exit`/`DeleteClient`/`Client.JoinSpace`/`Client.ExitSpace` 等事务 API 维护；`SetClients` 为 Deprecated 安全 no-op 兼容 shim。需要一致快照请使用 `Snapshot`/`SnapshotMembers`/`SnapshotClients`/`MemberCount`/`HasClient`。

#### `(s *Space) SnapshotMembers() []MemberSnapshot` / `SnapshotClients() []*Client`

只读成员快照：`MemberSnapshot{ClientID, Client, Token}`（Token 为不透明成员关系版本，不作为授权凭据）；`SnapshotMembers` 在 Space 私有锁读锁内通过 Manager 原子快照成员/版本并解析指针，不获取 Client 锁，因此不会返回客户端可变字段的一致性视图；`SnapshotClients` 等价于 `GetClientsArray`（过滤 nil Client）。nil Space 或零值 Space 返回 nil，非 nil 空空间返回非 nil 空切片；快照不构成成员有效性/授权保证，发送/授权仍走事务 API 的 Manager/ token 复核。`Server.SnapshotSpaces()` 与 `Client.SnapshotSpaces()` 提供对应空间表只读快照（过滤 nil 值）；`GetSpaces()` 同样返回独立快照 Map，不再暴露可外部写的 live 指针。

#### `(s *Space) Join(c *Client) error` / `DeleteClient(id int64) error`

客户端加入空间（在 `spacemanager.Manager` 单一权威中原子登记成员/token/版本并同步客户端反向指针投影，经快照/访问器查询）/ 将客户端移出空间（Manager 原子移除并清理反向指针投影中指向该空间的所有 key）。加入时校验：空间 nil/已删除/名称非空、客户端 nil/锁为 nil/已关闭/已重复加入、`RequireAuth` 与 `SpaceAuth`；相关失败分别包装 `ErrSpaceNotFound`/`ErrSpaceDeleted`/`ErrClientClosed`/`ErrNotAuthenticated` 哨兵，重复加入返回包含 `space already joined` 的 `*SpaceError`。名称通过锁读取快照并在最终插入锁内重读校验（与 `Rename` 并发安全）；`SpaceAuth` 在无锁状态执行并隔离 panic；退出子空间不会移除父空间或其他空间的成员资格。相关表使用 `*ws.Map`（见空间配置小节）。

#### `(s *Space) Send(id int64, m ClientMessage) error`

向空间内指定客户端发送完整 `ClientMessage`；`m.Message == nil` 返回 `ErrInvalidMessage`；空间为 nil 返回包装 `ErrSpaceNotFound` 的 `*SpaceError`（category=space）、空间已删除返回包装 `ErrSpaceDeleted` 的错误；单播不会静默跳过：目标非成员/成员关系过期返回包装 `ErrClientNotFound` 的错误，目标处于 `CLOSED`/`CLOSEING` 返回包装 `ErrClientClosed` 的错误，`NO_CONN` 或其他非 `CONNECTED` 状态返回包装 `ErrClientNotConnected` 的错误；开启发送前权限复核时，`SpaceAuth` 回调后还会复核空间删除/成员关系/客户端状态（含 `NO_CONN` 等）。单播在最终锁域（私有客户端锁 -> Space 私有锁 -> Map/Clients）内复核空间 deleted、成员指针/token、客户端状态、当前 `IsAuth`/requireAuth 并完成入队，回调/其他 goroutine 期间退出、重加入、删除或 `SetAuth(false)` 不会继续向陈旧目标发送；空间已删除优先返回 `ErrSpaceDeleted`。目标解析/状态/权限校验/发送失败返回 `*BroadcastRecipientError` 结构化包装（`Error()` 保留原文案、`Unwrap()` 保留 `errors.Is/As`；空间 nil/已删除/参数无效等前置错误不包装）。

#### `(s *Space) SendBytes(id int64, data *[]byte) error` / `SendText(id int64, data *[]byte) error`

向空间内指定客户端发送原始二进制/文本帧；`data == nil` 返回 `ErrInvalidMessage`，空间 nil/已删除以及目标成员关系/连接状态校验与 `Send` 一致（非成员/过期 `ErrClientNotFound`、关闭 `ErrClientClosed`、`NO_CONN`/非连接 `ErrClientNotConnected`）；目标解析/校验/发送失败同样包装为 `*BroadcastRecipientError`。

#### `(s *Space) SendData(id int64, Type ClientMessageType, data any) error`

向空间内指定客户端发送 JSON 消息（按目标连接协议版本自动加帧头：默认 `auto` 优先 v2 的 8 字节头，显式 `v1` 为 4 字节头）；`Type == 0` 返回 `ErrInvalidMessage`，目标成员关系/连接状态校验与 `Send` 一致；目标解析/校验/发送失败同样包装为 `*BroadcastRecipientError`。

#### `(s *Space) SendAll(id int64, Type ClientMessageType, data any) []error`

向空间内所有客户端（除指定 ID 外的成员）广播 JSON 消息；`Type == 0` 返回单项 `ErrInvalidMessage`，`data` 的 JSON 编码错误也以单项错误返回；编码后 payload 超过 v1 帧上限（`protocol.MaxFrameSize - 4`，即 4MB-4）时在成员快照前返回单项 `ErrMessageTooLarge`（空空间与非空空间一致；v1 成员上限 4MB-4、v2 成员上限 4MB-8，混合成员按 v2 先校验故有效上限 4MB-8，空空间无目标协议时 `(4MB-8, 4MB-4]` 区间仍返回 `nil`；全 v1 广播经 `SealFrame` 强制 `MaxFrameSize` 校验，相对旧无上限路径属有意收紧）；已关闭/关闭中/已触发异步关闭（`asyncCloseStarted`，即使状态仍为 `CONNECTED`）的成员及其他在发送前退出/被替换的成员静默跳过（关闭竞态产生的 `ErrClientClosed` 在客户端已关闭时也静默跳过），权限回调后会再次复核成员关系，逐收件人发送/权限错误聚合返回；错误聚合单次最多保留前 64 条样本（`maxBroadcastErrorSamples = 64`），超出部分追加一条汇总错误 `space broadcast: N more recipient errors omitted`。已删除空间返回单项 `ErrSpaceDeleted` 错误（发送过程中被删除也会在结果末尾追加该错误，位于汇总错误之后）；nil `Space` 返回 `nil`（`Server.SendAllSpace` 会返回空间不存在错误）。注意 `Space.SendAll(0,...)` 仍按 ID 排除 ID=0 成员，`Server.SendAllSpace` 不排除任何成员。广播内部复用成员快照缓冲（每空间最多 4 槽、归还时清零完整 cap，单缓冲容量超过 `maxMemberBufCap=16384` 时清理后丢弃）、合并状态/成员关系复核；无 `RecheckAuthOnSend` 的同步广播在单次客户端锁域内完成状态/成员/预算/入队并精确复核 token/指针/deleted，`RecheckAuthOnSend` 时认证回调仍在锁外执行后再做最终精确复核；`sendCh==nil` 时先释放全部锁再同步网络写，慢消费者上报/错误回调均在锁外执行；无新增配置开关/旧路径开关。逐收件人错误样本包装为 `*BroadcastRecipientError`（含 `ClientID()/Category()`，底层错误链保持不变）；汇总错误与末尾 `ErrSpaceDeleted` 不包装。广播仍为同步 O(n) 遍历，不会异步分发或改变逐成员发送顺序。共享 payload 只复制一次，但本地/全局排队字节预算仍按每个收件人逻辑计费。

#### `(s *Space) SendAllBytes(id int64, data *[]byte) []error` / `SendAllText(id int64, data *[]byte) []error`

广播原始二进制/文本帧（除指定 ID 外）；`data == nil` 前置校验返回单项 `ErrInvalidMessage`；其余语义与 `SendAll` 一致（跳过关闭成员、关闭竞态静默、成员/权限复核、已删除空间返回 `ErrSpaceDeleted`、逐收件人错误聚合上限为前 64 条 + 汇总错误、逐收件人错误为 `*BroadcastRecipientError` 包装、汇总/删除错误不包装）；共享只读 payload 仅复制一次，排队字节预算仍按逻辑收件人计费。

#### 广播/单播收件人结构化错误

- 导出类型 `BroadcastErrorCategory string` 与 `BroadcastRecipientError`：构造 `NewBroadcastRecipientError(clientID int64, err error) *BroadcastRecipientError`；方法 `Error() string`（返回底层错误原文本）、`Unwrap() error`（保留 `errors.Is/As` 错误链）、`ClientID() int64`、`Category() BroadcastErrorCategory`。同时实现旧 `WebsocketError` 接口：`GetType() int32`/`GetInfo() string`/`GetCategory() ErrorCategory` 在内层支持时委托，内层不支持时分别返回 `0`/底层错误原文本/空类别；因此外层包装仍可直接断言 `ws.WebsocketError`。nil 接收者安全：`Error()` 返回 `<nil>`、`Unwrap()` 返回 nil、`ClientID()` 返回 0、`Category()` 返回 other；nil 底层错误 `Error()` 返回空字符串。
- 类别常量（以 `error.go` 当前定义为准）：`BroadcastErrorCategoryOther = "other"`、`BroadcastErrorCategoryAuth = "auth"`、`BroadcastErrorCategoryUnauthorized = "auth"`（别名）、`BroadcastErrorCategoryNotAuthenticated = "not_authenticated"`、`BroadcastErrorCategoryClientClosed = "client_closed"`、`BroadcastErrorCategoryClosed = "client_closed"`（别名）、`BroadcastErrorCategoryClientNotConnected = "client_not_connected"`、`BroadcastErrorCategoryNotConnected = "client_not_connected"`（别名）、`BroadcastErrorCategoryQueueFull = "queue_full"`、`BroadcastErrorCategoryQueuedBytesExceeded = "queued_bytes_exceeded"`、`BroadcastErrorCategoryWrite = "write"`、`BroadcastErrorCategoryWriteError = "write"`（别名）、`BroadcastErrorCategoryPanic = "panic"`、`BroadcastErrorCategoryInternal = "internal"`、`BroadcastErrorCategoryDeleted = "deleted"`、`BroadcastErrorCategorySpaceDeleted = "deleted"`（别名）。
- 包装范围：`Space.Send/SendBytes/SendText/SendData` 的目标校验/发送错误与 `Space.SendAll/SendAllBytes/SendAllText`（含 `Server.SendAllSpace`）的逐收件人错误均包装为 `*BroadcastRecipientError`；前置参数错误（`ErrInvalidMessage`、JSON 编码错误等）、汇总错误与末尾 `ErrSpaceDeleted` 不包装；已关闭/异步关闭成员的静默跳过规则不变。
- 分类限制：类别由哨兵错误匹配与错误文本小写子串启发式综合判定（`deleted`/`not authenticated`/`auth`/`unauthorized`/`not connected`/`client closed`/`queue full`/`queued bytes exceeded`/`write`/`panic`/`internal` 等，按固定优先级判断）；普通错误无匹配特征归 `other`，panic 产生的普通 error 若文本不含上述特征也归 `other`，反之任意文本包含关键字可能被归入对应类别，因此分类应作为辅助信息而非强校验依据。

#### `(s *Space) GetClient(id int64) (*Client, error)` / `LookupClient(id int64) (*Client, error)` / `GetClientsArray() []*Client` / `GetClientsId() []int64`

查询空间成员；`GetClient` 保持未找到时返回 `(nil, nil)` 的兼容契约；`LookupClient` 未找到（含 nil 空间/成员值为 nil）时返回包装 `ErrClientNotFound` 的统一 `*ws.Error`。

> 删除父空间仅标记父空间删除、从注册表移除、清理成员，并清除同一 Server 注册表内子空间的父空间引用（内部 `FatherSpace` 字段，经 `GetFatherSpace()` 查询），不会级联删除子空间；跨 Server 或未注册的子空间引用不受管理。`Server.Stop` 会标记并清空全部空间。

### 错误模型与错误码

- 哨兵错误包括：`ErrServerClosed`、`ErrServerAlreadyStarted`、`ErrClientClosed`、`ErrClientNotFound`、`ErrClientNotConnected`、`ErrSpaceNotFound`、`ErrSpaceDeleted`、`ErrSpaceConflict`、`ErrConfigInvalid`、`ErrNotAuthenticated`、`ErrSendQueueFull`、`ErrInvalidMessage`、`ErrMessageTooLarge`、`ErrEventNotFound`、`ErrAlreadyAuthenticated`、`ErrQueuedBytesExceeded`、`ErrConnectionLimit`、`ErrCloseTimeout`、`ErrCloseInProgress`、`ErrStopFromCallback`、`ErrOnConnectConcurrency`、`ErrSendWaitTimeout`、`ErrStopCallbacksPending`、`ErrSpaceBroadcastDisabled`、`ErrSpaceBroadcastQueueFull`、`ErrSpaceBroadcastSpaceLimit`、`ErrBroadcastCanceled`、`ErrSpaceBroadcastAuthUnsupported`（仅兼容保留，7b 有效 auth 不再返回）、`ErrSpaceBroadcastAuthCapacity`、`ErrWouldBlock`。
- `ErrCloseTimeout`：等待首个关闭流程（含 `Server.OnClosed` 回调）超过 1 秒仍未完成（`connect` 异步 `SendQueue` 模式关闭另有 `CloseDrainTimeout`/强制关闭宽限与延迟收尾语义，见下文）；`ErrCloseInProgress`：在 `OnClosed` 回调内或写协程/异步错误通知回调内重入调用 `Client.Close()`；`ErrStopFromCallback`：在用户回调内重入调用 `Server.Stop`；`ErrOnConnectConcurrency`：`OnConnect` 并发或残留回调达到 `MaxConcurrentOnConnect` 上限（在 Upgrade 成功后记录日志并关闭已升级连接，不改变已返回 101 的握手结果）。在 pool 通过 `SubmitGuarded`/`RunGuarded` 的活跃 guarded ctx（或其派生 ctx）调用 `Server.Stop(taskCtx)` 会在状态机前返回 `internal/pkg/pool.ErrReleaseFromTask`（根包未导出同名公开别名），不改变状态/不启动 goroutine。
- 统一错误类型 `*ws.Error` 包含 `Category`、`Code`、`Message`、`Cause`，提供 `NewError(category, code, message, cause)`、`Error()`、`Unwrap()`，并实现旧 `WebsocketError` 的 `GetType()`（返回 `Code`）/`GetInfo()`（返回 `Message`）；类别常量：`ErrorCategoryEvent`、`ErrorCategoryClient`、`ErrorCategorySpace`、`ErrorCategoryServer`、`ErrorCategoryConfig`、`ErrorCategoryMessage`。通用稳定错误码：`ErrorCodeInvalidArgument=1`、`ErrorCodeNotFound=2`、`ErrorCodeClosed=3`、`ErrorCodeConflict=4`、`ErrorCodeLimit=5`、`ErrorCodeState=6`。
- 配置校验错误均为 `*ws.Error`（`Category=ErrorCategoryConfig`），使用稳定 `ConfigErrorCode*` 区分原因：`Nil=1001`、`Addr=1002`、`ServerID=1003`、`GoRoutineSize=1004`、`GoRoutineBlock=1005`、`MaxMessageSize=1006`、`SendQueueSize=1007`、`WriteTimeout=1008`、`IdleTimeout=1009`、`HeartbeatSleep=1010`、`HeartbeatTime=1011`、`AuthTimeout=1012`、`ConnectTimeout=1013`、`MaxConnections=1014`、`MaxQueuedBytes=1015`、`MaxTotalQueued=1016`、`TLS=1017`、`TrustedProxies=1018`、`EventNameWhitelist=1019`、`OnConnectLimit=1020`、`SlowConsumerDrops=1021`、`JSON=1022`、`StopNotifyMode=1023`、`StopNotifyWorkers=1024`、`StopNotifyQueueSize=1025`、`StopNotifyErrorQueueSize=1026`、`StopNotifyTimeout=1027`、`SendFullPolicy=1028`、`SendWaitTimeout=1029`、`ErrorNotifyQueueSize=1030`、`SpaceBroadcastWorkers=1031`、`SpaceBroadcastQueueSize=1032`、`SpaceBroadcastQueueBytes=1033`、`SpaceBroadcastMaxSpaces=1034`、`SpaceBroadcastMaxErrorSamples=1035`、`SpaceBroadcastAuthWorkers=1036`、`SpaceBroadcastAuthTimeout=1037`、`HeartbeatScanMode=1038`、`HeartbeatScanShards=1039`、`SendMaxWaiters=1040`、`SendMaxWaiterBytes=1041`、`MalformedFramePolicy=1042`、`ServerClientsShards=1043`、`ProtocolVersion=1044`、`UnauthControlFramePolicy=1045`；所有校验错误均匹配 `errors.Is(err, ErrConfigInvalid)`（包括 `trusted_proxies` 与 `LoadConfig` JSON 错误，使用 `errors.Join(ErrConfigInvalid, 底层错误)` 保留底层 cause），并按 Code 区分原因。
- 广播/单播收件人结构化错误：导出 `BroadcastErrorCategory string` 与 `*BroadcastRecipientError`，通过 `NewBroadcastRecipientError(clientID, err)` 构造，提供 `Error()/Unwrap()/ClientID()/Category()` 并兼容旧 `WebsocketError`（`GetType/GetInfo/GetCategory` 委托或安全回退）；`Error()` 返回底层原文、`Unwrap()` 保持 `errors.Is/As`；类别常量为 `other/auth/not_authenticated/client_closed/client_not_connected/queue_full/queued_bytes_exceeded/write/panic/internal/deleted`（另含 `Unauthorized/Closed/NotConnected/WriteError/SpaceDeleted` 同值别名）；分类基于哨兵与文本启发式（普通无特征错误和部分 panic error 归 `other`），详见“广播/单播收件人结构化错误”。
- 旧错误类型 `*WSEventError`、`*ClientError`、`*SpaceError` 保留 `Error()/GetType()/GetInfo()`，并新增 `GetCategory()`、可选 `Cause` 字段与 `Unwrap()`（`New*Error` 创建的 `Cause` 为 nil）、`Is()`（按错误类型及 Info 匹配，并转发 `Cause`，支持 `errors.Is`）与 `As()`（转换为统一 `*ws.Error`，保留 `Cause`，支持 `errors.As`）。`As(*Error)` 使用独立高位错误码基址避免与通用/配置码碰撞：事件 `LegacyEventErrorCodeBase=3000 + Type`、客户端 `LegacyClientErrorCodeBase=4000 + Type`、空间 `LegacySpaceErrorCodeBase=5000 + Type`。
- 错误常量使用独立数值空间，避免跨类别碰撞：
  - `EventError`：保留原有 `0..9`（`NULL`、`WS_READ_MESSAGE_ERROR`、`UNKNOWN_MESSAGE_TYPE`、`DATA_SCHEMA_ERROR`、`UNSUPPORTED_MESSAGE_TYPE`、`CONNECT_INFO_ERROR`、`CLOSE_ERROR`、`RECOVER_ERROR`、`PING_ERROR`、`WRITE_MESSAGE_ERROR`），新增追加在末尾：`AUTH_ERROR=10`、`HEARTBEAT_ERROR=11`、`CALLBACK_ERROR=12`、`QUEUE_FULL_ERROR=13`、`MESSAGE_TOO_LARGE=14`。
  - `ClientErrorType`：独立 `100+` 空间，`CLIENT_ERROR_RED_MESSAGE=100`、`CLIENT_ERROR_SEND_MESSAGE=101`。
  - `SpaceErrorType`：独立 `200+` 空间，`SPACE_ERROR_UNKNOWN=200`、`SPACE_ERROR_JOIN=201`、`SPACE_ERROR_SEND=202`、`SPACE_ERROR_EXIT=203`。

### connect 客户端库

`github.com/jiaqinglv/wsx/connect` 提供服务端主动连接能力。

#### 构造与配置

- `NewWebSocketClient(conf *ClientConfig, task *pool.Pool) (*ClientConnect, error)`
- `NewWebSocketClientWithContext(ctx context.Context, conf *ClientConfig, task *pool.Pool) (*ClientConnect, error)`
- 两个构造器只完成配置校验、WebSocket 拨号（`Dialer`/`DialContext`）、默认回调初始化与初始状态设置；**不再自动启动监听**，也不在构造期启动 `watchContext`、不发送认证。调用方应在返回后设置回调字段与 `On/Off` 事件，再调用 `Start()`/`Listen()` 启动。
- 配置错误统一使用根包错误模型（`Category=ErrorCategoryConfig`、`errors.Is(err, ErrConfigInvalid)`）：`nil` 配置 `ConfigErrorCodeNil`、`MaxMessageSize` `1..3` 使用 `ConfigErrorCodeMaxMessageSize`、`EventNameWhitelist` 空白项使用 `ConfigErrorCodeEventNameWhitelist`、`SendQueue` 任意负值使用 `ConfigErrorCodeSendQueueSize`/`ConfigErrorCodeMaxQueuedBytes`/`ConfigErrorCodeWriteTimeout`（`WriteTimeout` 与 `CloseDrainTimeout` 负值复用 `ConfigErrorCodeWriteTimeout`）；URL/重连数值等参数错误使用 `ErrorCategoryConfig` + `ErrorCodeInvalidArgument`。
- `ClientConfig` 字段：`ID`、`Name`、`ConnectUrl`、`HeartbeatTime`、`WriteTimeout`（`<=0` 时默认 10s）、`ConnectTimeout`（拨号/握手总超时，`<=0` 默认 10s，并取配置的 `Dialer.HandshakeTimeout`（若更小）为上限；ctx 取消会立即中止等待并回收迟到的连接/响应）、`MaxMessageSize`（单帧完整字节上限，含帧类型头；默认 v2 为 8 字节头、显式 v1 为 4 字节头；`<=0` 默认 4MB，正数上限 4MB，且 `auto`/`v2` 须 `>= 8`、显式 `v1` 须 `>= 4`，否则配置错误）、`Dialer`、`Logger`（nil 使用 `slog.Default()`）、`NoAuth`（为 true 时表示无需本地发送 AUTH 帧，构造后即视为认证就绪，心跳可直接启动）、`EventNameWhitelist`（可选入站事件名白名单，为空不限制，项会去除首尾空白并拒绝空白项，匹配时按去除首尾空白后的名称比较，配置会深拷贝）、`HandshakeHeader`（可选握手请求头，`json:"-"`，每次拨号深拷贝，调用方后续修改不影响已配置连接）、`TLSClientConfig`（可选 wss TLS 配置，`json:"-"`，每次拨号独立克隆并优先于 `Dialer.TLSClientConfig`，不修改调用方 `Dialer`/默认 `websocket.DefaultDialer`，支持 RootCAs/ServerName/客户端证书等）、`RequireTLS`（`json:"require_tls,omitempty"`，默认 false；为 true 时连接 URL 必须为 `wss`，否则返回包装 `ws.ErrConfigInvalid` 的配置错误，`NewWebSocketClient*`/`NewClientConnect`/`NewReconnectClient` 均校验）、`Traceparent`（`json:"traceparent,omitempty"`，可选合法 W3C traceparent v00 字符串；非空时每次拨号/重连发送/覆盖握手 `Traceparent` 头，非法值返回包装 `ws.ErrConfigInvalid` 的配置错误；为空时保持 `HandshakeHeader` 原样；`ClientConnect.TraceID()/SpanID()/TraceFlags()` 可读取实际发送上下文）、`ProtocolVersion`（`json:"protocol_version,omitempty"`，默认 `""` 经 `ApplyDefaults` 归一化为 `"auto"` 并优先 v2，新客户端默认发送 v2 帧/心跳并锁定 v2；显式 `"v1"` 回退 v1 黄金帧，`"v2"` 固定 v2，`auto` 锁定后拒绝混用）、`MapLegacyType7ToSYS`（`json:"map_legacy_type7_to_sys,omitempty"`，默认 false，仅 v1 解码生效）、`MalformedFramePolicy`（畸形帧策略：v2 默认严格 `""`/`"strict"` 首帧上报并关闭连接；显式 `"default"`/`"lenient"` 保持上报后继续读循环的兼容行为；非法值返回配置错误）、`SendQueue`（可选有界异步发送队列配置，零值默认关闭并保持同步写行为，详见下文）、`WriteEngineMode`（`json:"write_engine_mode,omitempty"`，`""`/`legacy` 默认保持旧路径；`single_writer` opt-in 统一单写引擎）、`TimerScheduler`（`json:"-"`，opt-in 集中最小堆定时调度器，nil 保持每连接定时器）、`WritePool`（`json:"-"`，opt-in 共享写池，nil 保持每连接写语义）。`task` 参数与 `ClientConnect.Task`/`WebSocketClientServer.Task` 为已废弃兼容字段：当前监听/心跳协程独立运行、不使用任务池，传入时由调用方负责 `Release`。
- `NoAuth` 优先级：`ClientConfig.NoAuth=true` 时 `ReconnectClient` 与 `WebSocketClientServer.NewClientConnect` 会跳过 `AuthData`/`AuthProvider`，不生成也不发送 AUTH 帧；显式调用 `SendAuthData(nil/空)` 也按无认证就绪处理（但先校验连接未关闭，已关闭返回 `ErrClientClosed` 且不会置 `IsAuth`）。
- 认证与心跳：心跳协程在认证就绪、连接关闭或上下文取消前等待，不提前发送心跳。心跳帧为 `HEARTBEAT` 类型 + 固定单字节 payload `{20}`（不是空 payload；内部预计算为只读共享帧并使用单次锁读取状态，协议内容不变）；心跳上报错误使用 `HEARTBEAT_ERROR`（发送失败包装 `send heartbeat failed` 并关闭连接）。启用 `SendQueue` 后心跳通过单个 pending 标志请求单写 worker 在业务帧间插入，不占业务队列容量/字节预算，队列满时不会被拒绝，并等待真实写结果（关闭门闩时未开始的待发心跳被拒绝唤醒等待者）。当前实现尚未启用服务端 AUTH 确认：`SendAuthData` 写入非空 AUTH 帧成功后仅在本地置 `IsAuth=true`，不代表服务端已接受认证；服务端拒绝通常表现为随后关闭连接。服务端 ACK/DENY 复用 `AUTH=1` 的协议约定见上文“AUTH 认证请求与确认”及 `docs/design/design_refactor_plan.md` 第 14 节。`connect` 客户端入站分发不再以本地 `IsAuth` 拒绝服务端消息。
- 真实控制帧：`connect` 为真实 WebSocket 连接安装 Ping/Pong 控制帧处理器，更新 `HeartbeatTime`、触发 `OnPing`/`OnPong`，`OnPing` 未在同 goroutine 主动 `Pong` 时自动回复 Pong；回调 panic 隔离并按 `RECOVER_ERROR` 上报，`OnPing`/`OnPong` 为 nil 仍正常回复 Pong。
- 入站 `SYS_MESSAGE` 与文本消息直接复用根包 `ws.ParseEventMessage`/`ws.EventNameAllowed`（严格拒绝未知字段、尾随内容、非法 base64、空/空白/超长/控制字符事件名，不再保留本地解析副本）并应用 `EventNameWhitelist`；超限/解析/白名单错误上报 `MESSAGE_TOO_LARGE`/`DATA_SCHEMA_ERROR`，默认 `malformed_frame_policy="strict"` 下关闭连接，显式 `"default"`/`"lenient"` 保持继续当前连接的兼容语义；`OnError` 同 goroutine 重入会被抑制并计入 `DroppedErrorCount()`，不同 goroutine 错误串行派发不丢失，所有用户回调、`OnError` 与 `AuthProvider` 的 panic 均被隔离；日志与用户回调错误文本按 URL userinfo/敏感 path 段/query 与 `token=...` 等敏感赋值脱敏，`redactError` 通过脱敏代理 `Unwrap` 与 `Is`/`As` 保留错误分类（`errors.Unwrap` 只返回脱敏文本、不可继续解包出原始底层错误；`errors.Is/As` 可用，但不要把 `errors.As` 取出的底层具体错误原文直接写入日志）；连接已关闭错误统一包装 `ws.ErrClientClosed`。

#### ClientConnect 方法

- `Start() error`：校验客户端已初始化且未关闭/上下文未取消后，在同一锁域内记录监听状态并幂等启动上下文监听、读循环与心跳协程；已启用 `SendQueue` 时同时在此锁域内标记队列已启动并启动唯一单写 worker（未 `Start` 前不会自动启动 worker，业务发送返回包装 `ws.ErrClientClosed` 的未启动状态错误）。已在 `CLOSEING`/`CLOSED` 或 `closed` 通道已关闭时返回连接关闭错误（`errors.Is(err, ws.ErrClientClosed)`），`BaseContext` 已取消时关闭客户端并返回上下文错误。与并发 `Close`/`Stop` 竞态时不会在关闭后启动监听。应在设置完回调字段与事件后调用。
- `Listen()`：等价于忽略错误的 `Start()`，幂等；不再由构造函数自动调用。
- `SendAuthData(data *[]byte) error`：已关闭返回 `ErrClientClosed`；`data == nil` 或空切片时按无认证模式处理（不发送 AUTH 帧，仅本地标记就绪）；非空时发送 AUTH 帧，写入成功后才在本地置 `IsAuth=true` 并通知心跳协程（当前未等待服务端确认）。启用 `SendQueue` 时：`Start` 前仍同步单写并更新认证状态；`Start` 后作为队首屏障入队由单写 worker 发送并等待真实写结果，成功后才置 `IsAuth=true`，正在进行的认证期间再次调用返回包装 `ws.ErrAlreadyAuthenticated` 的错误，写失败按会话致命错误处理。
- `Send(m ws.ClientMessage) error` / `SendBytes(m *[]byte) error` / `SendText(m *[]byte) error` / `SendData(Type, data) error`：发送完整二进制帧、原始二进制/文本帧，或 JSON 序列化后按连接协议版本加帧头（默认 `auto` 优先 v2 8 字节头，显式 `v1` 4 字节头）的二进制帧（`Type == 0` 返回 `ErrInvalidMessage`，`SendData` 类型错误优先于编码错误；`m == nil` 返回包装 `ErrInvalidMessage` 的 `*ws.Error`）。`SendContext(ctx, m)` / `SendBytesContext(ctx, m)` / `SendTextContext(ctx, m)` / `SendDataContext(ctx, Type, data)` 为带 context 取消的版本（同步模式 ctx 不中断网络写，Reject 仅入口检查 ctx，Wait 等待受 ctx/WaitTimeout 约束）。启用 `SendQueue` 时 `Send*`/`SendData`/`SendContext*` 返回 `nil` 仅表示已接受入队（帧拷贝/构造在队列锁外完成），错误语义与限制见下文；`SendQueueStats()` 返回队列与通知统计快照。
- `Ping(appData string) error` / `Pong(appData string) error`（控制帧，不取发送锁）/ `Heartbeat() error`；心跳发送失败会关闭连接并返回包装错误（由心跳协程按 `HEARTBEAT_ERROR` 上报）。异步发送模式下 `Ping`/`Pong` 仍通过 `WriteControl` 绕过队列与 `SendMutex`，但 gorilla 内部控制帧写与慢业务写仍共享控制帧写超时边界。
- `CloseContext(ctx context.Context) error` / `Close() error`：首个调用方执行关闭并聚合底层连接关闭错误、用户 `OnClose` 返回错误/panic、内部关闭 hook 错误（`errors.Join`），并确保 `closeDone` 在 `OnClose` 与 hook 完成后关闭；并发 `CLOSEING`/`CLOSED` 调用会等待首个关闭流程完成，等待受 `ctx` 与默认 1 秒超时约束（`Close()` 使用 `context.Background()`），超时返回 `ws.ErrCloseTimeout`，在关闭清理回调内重入返回 `ws.ErrCloseInProgress`；完成后再调用返回同一聚合错误。首个关闭流程只执行一次。启用 `SendQueue` 时 owner 在关门闩后排空队列（受 `min(CloseDrainTimeout, ctx 未到期 deadline)` 与 ctx 取消约束），超时/取消/致命写错会强制关闭连接打断在途写；强制关闭后仅在有界宽限（`CloseDrainTimeout` 钳制到 50–250ms，ctx 有未到期更近 deadline 时进一步缩短）内等待 worker 退出，若仍未退出则由唯一收尾协程在 worker 真正退出后执行 `finishClose`/关闭 `closeDone`（`closeDone` 始终晚于 worker 退出），本次调用返回聚合错误，后续 `Close`/`CloseContext` 重试等待 `closeDone` 并按 `ctx`/默认 1s 收敛；异步模式下错误经每会话有界通知队列派发，慢 `OnError` 不阻塞发送 worker/`Close`/`closeDone`，错误通知回调/worker 内重入 `Close` 返回 `ws.ErrCloseInProgress`。默认同步模式关闭行为不变。
- `DroppedErrorCount() uint64`：返回因 `OnError` 同 goroutine 重入被抑制的错误回调数量。
- `On(eventName string, event ws.ClientEvent)` / `Off(eventName string)` / `Emit(eventName string, data *[]byte) error`：事件注册、移除与本地触发（未命中返回包装 `ws.ErrEventNotFound` 的错误）；二进制消息处理器推荐通过 `SetOnBinaryMessage` 设置/更新（并发安全）；connect `ClientConnect.OnBinaryMessage` 公开回调字段仍保留用于启动前兼容赋值（根包 `Server` 的公开 `OnBinaryMessage` 字段与 `callbackCfgMu` 已于 2027-01-01 工作树移除，仅 `SetOnBinaryMessage`/`BinaryRouter.BindServer` 为根包唯一路径）；`OnError`、`OnClose` 等回调字段应在 `Start`/`Listen` 前设置。

#### connect 可选异步发送队列（SendQueueConfig，默认关闭）

```go
type SendQueueConfig struct {
	Enabled              bool              `json:"enabled,omitempty"`
	Size                 int               `json:"size,omitempty"`
	MaxQueuedBytes       int64             `json:"max_queued_bytes,omitempty"`
	WriteTimeout         time.Duration     `json:"write_timeout,omitempty"`
	CloseDrainTimeout    time.Duration     `json:"close_drain_timeout,omitempty"`
	FullPolicy           SendFullPolicy    `json:"full_policy,omitempty"`
	WaitTimeout          time.Duration     `json:"wait_timeout,omitempty"`
	ErrorNotifyQueueSize int               `json:"error_notify_queue_size,omitempty"`
	MaxWaiters           int               `json:"max_waiters,omitempty"`
	MaxWaiterBytes       int64             `json:"max_waiter_bytes,omitempty"`
	OnAsyncSendError     func(SendFailure) `json:"-"`
}
```

- 配置与默认值：`ClientConfig.SendQueue` 为零值时 `Enabled=false`，完全保持原有同步写行为，不启动 worker、不增加热路径锁/分配；`Enabled=true` 时 `Size==0` 默认 256 帧、`MaxQueuedBytes==0` 默认 64MB、`WriteTimeout<=0` 继承 `ClientConfig.WriteTimeout`（其默认 10s）、`CloseDrainTimeout<=0` 默认 1s、`FullPolicy` 空/`reject` 默认 Reject、`wait` 为 opt-in Wait 模式、`WaitTimeout` 默认 5s（合法 `1ms..5m`）、`ErrorNotifyQueueSize` 默认 16（`1..4096`）、`MaxWaiters` 默认 64（`1..4096`）、`MaxWaiterBytes` 默认 16MiB（`1..1GiB`）；`OnAsyncSendError` 为 `json:"-"` 可选回调（nil 默认）。任意负值/越界/非法策略（即使 `Enabled=false` 也会校验）返回包装 `ws.ErrConfigInvalid` 的配置错误（`*ws.Error`，`Category=ErrorCategoryConfig`）：`Size`→`ConfigErrorCodeSendQueueSize`、`MaxQueuedBytes`→`ConfigErrorCodeMaxQueuedBytes`、`WriteTimeout`/`CloseDrainTimeout`→`ConfigErrorCodeWriteTimeout`、`FullPolicy`→`ConfigErrorCodeSendFullPolicy`、`WaitTimeout`→`ConfigErrorCodeSendWaitTimeout`、`ErrorNotifyQueueSize`→`ConfigErrorCodeErrorNotifyQueueSize`、`MaxWaiters`→`ConfigErrorCodeSendMaxWaiters`、`MaxWaiterBytes`→`ConfigErrorCodeSendMaxWaiterBytes`。
- 配置快照与重连：配置在 `NewWebSocketClientWithContext` 构造时校验/规范化并快照，`NewReconnectClient` 也会规范化 `ReconnectConfig.Client.SendQueue`；运行期修改配置/结构体不支持热切换。`ReconnectClient` 在构造时深拷贝 `AuthData`、事件名白名单、`HandshakeHeader`、`TLSClientConfig` 与 `Dialer`（含 `Subprotocols` 和其 `TLSClientConfig`），并在首个会话建连时生成作用于后续重连的不可变会话配置快照；**因此首次建连后修改 `ConnectUrl`/`Dialer`/`TLSClientConfig` 或轮换证书不会生效，必须重建 `ReconnectClient`**（构造时即已克隆，构造后修改调用方传入的 `Dialer`/证书同样被忽略）。`ReconnectClient` 每个会话新建独立 `ClientConnect` 与独立队列/worker，队列不跨重连复用、不把旧会话未发送/失败帧重放到新会话；建连时初始 AUTH 在 `Listen`/`Start` 之前发送，因此按 `Start` 前同步单写路径，worker 在 `Listen`/`Start` 后启动。`ReconnectClient` 的 `Send*` 在会话异步模式下同样以 `nil` 表示已入队；断线/关闭映射仍返回 `ErrReconnectNotConnected`/`ErrReconnectClientClosed`。
- 入队语义：异步模式下 `Send*`/`SendBytes`/`SendText`/`SendData` 返回 `nil` 只表示“已接受入队”，不代表已写出或服务端已接收；payload 拷贝/帧构造在队列锁外完成，调用方返回后可安全修改原 slice；队列为预分配环形，按帧数（`Size`，含排队+在途）与字节预算（`MaxQueuedBytes`，含排队+在途）计费，出队/写完/失败/清空时清除引用并释放预算，不使用 `sync.Pool`。未 `Start` 时业务发送返回包装 `ws.ErrClientClosed` 的未启动状态错误（不会自动启动 worker）；未认证返回包装 `ws.ErrNotAuthenticated` 的错误；关闭/关闭中返回包装 `ws.ErrClientClosed` 的错误；队列满返回 `ws.ErrSendQueueFull`；超过字节预算返回 `ws.ErrQueuedBytesExceeded`；认证进行中再次调用 `SendAuthData` 返回包装 `ws.ErrAlreadyAuthenticated` 的错误。
- 单写 worker 与 AUTH/心跳/控制帧：`Start` 启动唯一单写 worker（`SendMutex` 仅包裹真实网络写）。`SendAuthData` 在 `Start` 前仍同步单写；`Start` 后作为队首屏障入队并等待真实写结果，仅成功时置 `IsAuth=true` 并放行业务。心跳采用单个 pending 标志插入相邻业务帧之间，不占队列容量/字节预算，队列满时不会被拒绝，等待真实写结果；关闭门闩时尚未开始的待发心跳被拒绝并唤醒等待者。`Ping`/`Pong` 控制帧仍用 `WriteControl` 绕过队列与 `SendMutex`，但 gorilla 内部控制帧写与慢业务写仍共享控制帧写超时边界。
- 写错误与关闭：真实写错误视为会话致命错误：清空剩余队列与引用、释放排队/在途预算、唤醒 AUTH/心跳等待者、关闭底层连接（错误经有界通知队列派发到 `OnError`，`WRITE_MESSAGE_ERROR`，写协程 panic 上报 `RECOVER_ERROR`），会话进入关闭且 `Close` 聚合该错误；错误同时写入 `closeReason` 并保留在会话状态中可见。关闭门闩（在队列锁域内与入队线性化）后拒绝新入队；owner 保留 `Conn` 供排空，单帧写 deadline 取 `min(WriteTimeout, 关闭排空剩余预算)`，排空受 `min(CloseDrainTimeout, ctx 未到期 deadline)`/ctx 取消约束；排空超时或 ctx 取消/错误归类为排空失败（不写入致命错误、不 poisoning 队列），立即强制关闭连接打断在途写并清空队列；强制关闭后仅在 50–250ms 有界宽限（基于 `CloseDrainTimeout` 钳制，ctx 有未到期更近 deadline 时进一步缩短）内等待 worker 退出。若 worker 在宽限内退出，执行 `finishClose`（状态 `CLOSED`、清理 `Conn`、`OnClose`/hook、聚合错误、关闭 `closeDone`）；若未退出，本次调用返回聚合错误并由唯一收尾协程等待 worker 真正退出后再完成 `finishClose`/关闭 `closeDone`（`closeDone` 始终晚于 worker 退出），后续 `Close`/`CloseContext` 重试等待 `closeDone`（受 ctx/默认 1s 约束）并收敛到同一结果。超时/取消错误会聚合返回（`ws.ErrCloseTimeout`/ctx 错误），重试收敛；worker/关闭清理回调/错误通知回调内重入 `Close` 返回 `ws.ErrCloseInProgress`，并发等待仍受默认 1s/ctx 约束。默认同步模式的关闭行为不变。
- 背压 Wait 模式（opt-in）：`FullPolicy=wait` 时队列满在锁外按 waiter FIFO 等待（无小帧插队），等待者占用受 `MaxWaiters`/`MaxWaiterBytes` 约束，超限立即拒绝（`ErrSendQueueFull`/`ErrQueuedBytesExceeded`）；`WaitTimeout` 到期返回 `ws.ErrSendWaitTimeout`，ctx 取消返回 `ctx.Err()`；`SendContext(ctx, m)`/`SendBytesContext`/`SendTextContext`/`SendDataContext` 支持 ctx 取消等待，同步模式下 ctx 不中断网络写、Reject 仅入口检查 ctx 且队列满仍立即 `ErrSendQueueFull`；grant 在队列锁内一次性转移预算并入队，关闭/致命错误唤醒等待者返回既有错误链；AUTH/心跳不进入 waiter/业务队列优先级不变。`SendQueueStats()` 返回只读快照，字段包括 `Enabled`、`Size`、`MaxQueuedBytes`、`MaxWaiters`、`MaxWaiterBytes`、`Queued`、`InFlight`、`QueuedBytes`、`Waiters`、`WaiterBytes`、`FullPolicy`、`Enqueued`、`Written`、`Rejected`、`WaitTimeouts`、`Closed`、`ErrorNotifyQueueDepth`、`ErrorNotifyDropped`。
- 异步错误通知与慢 `OnError`：启用 `SendQueue` 后异步错误上报经每会话唯一、懒启动的有界通知 worker 串行调用 `OnError`/`OnAsyncSendError`（队列容量 `ErrorNotifyQueueSize` 默认 16 槽环形、懒分配；排空后通知 worker 退出，后续错误按需重启，每会话至多一个）。队列满时淘汰最旧错误，淘汰日志限频（首次及每64次）并递增公开 `AsyncErrorDroppedCount()`（可查询）；`OnError` 与 `OnAsyncSendError` 按入队序号串行派发且不在发送 worker/队列锁内执行，panic 隔离；致命写错/关闭清空批次只生成一个聚合 `SendFailure`（`Cause`/`Enqueued`/`Written`/`Dropped`/`CloseResult`/`SessionClosed`，value receiver `Error`/`Unwrap`）并与 `OnError`/Close 结果去重；异步日志由容量 8 的有界日志队列处理，慢 logger 不阻塞发送 worker/`Close`。最新错误（含致命错误）仍保留并通过 `OnError` 可见；发送 worker 与 `Close`/`closeDone` 不等待慢回调。失败仍可通过 `OnError`、`Close`/`CloseContext` 返回值与 `closeReason` 观测；同步模式（`SendQueue.Enabled=false`）保持原有同步上报行为。
- 限制：`Reject` 仍为默认策略（`FullPolicy` 空/`reject`）；Wait 仅在显式 `FullPolicy=wait` 开启且等待者受 `MaxWaiters`/`MaxWaiterBytes` 有界约束；已接受帧发生致命写失败时会清空剩余队列，但错误通过 `WRITE_MESSAGE_ERROR`/`OnError`/`OnAsyncSendError`、AUTH/心跳等待者和 `Close` 返回值可见，不会静默丢弃；外部代码直接持有公开 `SendMutex` 或直接写 `Conn` 与异步模式不兼容；所有用户回调仍必须非阻塞/快速返回，回调内阻塞由使用方负责。
- 统一单写引擎与 PF-11 剩余 opt-in（2027-01-01）：默认值全部保持旧行为。2027-01-01 后续新增 opt-in：`ClientConfig.AuthGateMode`（`""`/`legacy_compat` 默认；`unified_gate` 在 legacy 同步路径也强制 AUTH 前置门闸）、`WriteBatchMode`（`""`/`single_frame` 默认，`framed_batch` 未启用并返回配置错误）、`ReconnectConfig.SupervisorMode`（`""`/`legacy` 默认；`supervisor` 启用会话代际屏蔽迟到回调并接入集中定时器重连）、`WebSocketClientServer.CloseOwnerIndexMode`（`""`/`legacy_gid` 默认；`owner_token` 启用 token/epoch 索引与陈旧清理）；修复 `ClientsRegistryMode=rcu` 下 `AddClient` 与公开 `Clients` 投影冲突。协议协商状态机已下沉 `internal/protocol/negotiation.go` 并由 `internal/config.ValidateProtocolConfig` 统一校验，connect 协议错误标记/畸形帧阈值/错误码与根包一致，外部配置/行为不变。`ClientConfig.WriteEngineMode`（`""`/`legacy` 默认；`single_writer` opt-in）启用每连接唯一 writer owner，同步 `Send*` 等待真实写结果、AUTH 先于业务数据、Ping/Pong/心跳/owned 写经同一队列与写顺序，写失败关闭连接；ctx 取消在未出队前返回确定未发送错误，已出队等待返回包装 `ErrSendMayHaveBeenWritten` 的错误。`ClientConfig.TimerScheduler`（`NewTimerScheduler()`）可共享集中最小堆定时调度器（心跳/重连退避，支持注入 clock 测试）；`ClientConfig.WritePool`（`NewSharedWritePool(workers, queueSize)`）为 opt-in 共享写池（WebSocketClientServer 同名字段会被未显式配置的新客户端继承）。`ReconnectConfig.Outbox`（默认关闭）显式启用断线期有界内存 FIFO（`Size` 默认 64、`MaxBytes` 默认 1MiB、仅 `reject` 满策略，至少一次语义，Owned 发送不进入 outbox，可用 `ReconnectClient.OutboxLen()` 查询）。`WebSocketClientServer.ClientsRegistryMode`（`""`/`legacy` 默认；`rcu` opt-in）启用内部 16 分片 copy-on-write 不可变快照权威集合，提供 `AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`；公开 `Clients` 保持兼容投影，rcu 模式下外部不应直接修改。所有新能力均 opt-in 且零值默认关闭。

#### WebSocketClientServer

管理多个客户端：`Start(ctx)`、`NewClientConnect(conf, authData, task)`、`Stop(ctx)`、`Kind()`、`Endpoint()`。

- `CloseTimeout time.Duration`：单客户端关闭等待上限，`<=0` 使用默认 10s；超时后保留未完成客户端供后续 `Stop` 重试收敛（`Stop` 的等待同时受 `ctx` 约束）。
- `CloseConcurrency int`：`Stop` 关闭客户端的最大并发数，`<=0` 使用默认 16；超过当前客户端数时按客户端数创建 worker，并在返回前等待本轮全部关闭 worker 退出。
- `NewClientConnect`：新建底层连接、先绑定内部关闭 hook（关闭完成后移除客户端，不覆盖用户 `OnClose`）、发送认证（`NoAuth=true` 跳过发送；`authData` 为 nil/空按无认证模式就绪，不发送空 AUTH 帧）、在锁内校验 Server 状态/ctx/客户端连接状态后登记到 `Clients`；**不再自动启动监听**，调用方可在返回后设置回调/事件再调用 `Start()`/`Listen()`。Server 正在停止/已停止/处于未完成停止流程时拒绝创建；登记前 ctx 取消或连接已关闭返回错误且不登记。
- `Start(ctx)`：设置启动上下文并允许重启已完成 `Stop` 的服务（重置致命/累计错误与 pending 记录）；`stopping` 或存在未完成停止流程（`shutdown`）时返回 `ErrServerClosed` 状态错误。
- `Stop(ctx)`：在 `ctx` 与单客户端 `CloseTimeout` 约束内按 `CloseConcurrency`（默认 16）有界并发关闭并等待跟踪的客户端，跨重试累计并聚合返回单客户端关闭错误；`ctx` 超时或单客户端关闭超时返回等待错误（`ErrCloseTimeout`/ctx 错误）且保留未完成客户端供后续 `Stop` 继续关闭；若已无剩余客户端则以关闭成功为准（即使 ctx 已取消也标记 stopped）；`stopped && !shutdown` 后重复调用返回固化聚合错误；`stopping` 时并发调用等待当前停止流程并在其超时后继续重试。在外部 `ClientConnect.Close` 触发的用户 `OnClose`/`OnError` 回调内重入调用 `Stop` 返回 `ErrStopFromClientCloseCallback`，避免等待自身 `closeDone` 死锁。
- `Clients` 顺序：内部维护 `*ClientConnect` 指针索引 `clientIdx`，正常移除/关闭/Stop 采用 O(1) 定位 + swap-remove，因此删除后 `Clients` 中剩余元素顺序不保证（不要依赖切片顺序）；若调用方直接修改公开字段 `Clients` 导致索引失效，移除路径会惰性重建索引以保持兼容。并发访问 `Clients` 仍需遵守 `RWMutex` 约定。2027-01-01 工作树新增 opt-in `ClientsRegistryMode`（`""`/`legacy` 默认；`rcu` 启用内部 16 分片 copy-on-write 不可变快照权威集合，提供 `AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，公开 `Clients` 仅兼容投影且 rcu 模式下外部不应直接修改；非法值配置错误）。

`Server.CallbackContext(parent)` 可在 Server 用户回调内创建携带回调作用域令牌的派生 context：回调内启动的子 goroutine 将该 ctx 传给 `Server.Stop` 时返回 `ErrStopFromCallback`（不改变状态/指标/不启动 goroutine）；回调返回后令牌自动失效，外部/其他 Server 不命中。

> `connect` 客户端会将 `SYS_MESSAGE` 与文本消息中的 `EventMessage` 按 `event_name` 分发到 `On/Off` 事件表；设置 `ClientConnect.OnEventMessage(func(*ws.EventMessage) error)` 后，对这类事件改用完整 `EventMessage` 回调（含 `MessageID`）并跳过事件表分发，未设置时事件表行为不变；其他二进制消息类型交给 `OnBinaryMessage` 回调字段。

#### ClientConnect 快照与访问器

`ClientConnect.Snapshot()` 返回只读值快照 `ClientConnectSnapshot{ID,Name,Type,Status,IsAuth,HasConn,ConnectTime,HeartbeatTime,TraceID,SpanID,TraceFlags}`（不含 `*websocket.Conn`/锁/内部 URL）；nil Client 返回 `Status=CLOSED` 的零值快照。另提供 nil 安全 `GetName() string`、`GetStatus() ws.ClientStatus`、`IsAuthenticated() bool`；身份/状态在 `RWMutex` 非 nil 时读锁读取，trace 字段为不可变值。

#### 自动重连（ReconnectClient）

```go
rc, err := connect.NewReconnectClient(ctx, connect.ReconnectConfig{
	Client: connect.ClientConfig{
		ID:              1001,
		Name:            "reconnect-demo",
		ConnectUrl:      "ws://127.0.0.1:8080/",
		ConnectTimeout:  10 * time.Second,
		HeartbeatTime:   5 * time.Second,
		WriteTimeout:    5 * time.Second,
	},
	// 每次建连/重连动态生成认证数据（推荐）；返回 error/panic 视为不可重试认证失败。
	// 若使用静态 AuthData，则为每次连接原样重放同一份旧载荷/旧时间戳。
	AuthProvider: func() ([]byte, error) {
		return json.Marshal(ws.ClientAuthMessage{
			ClientType: ws.PC_WEB,
			ID:         1001,
			Timestamp:  time.Now().Unix(),
			Token:      "token",
		})
	},
	MinBackoff:  time.Second,
	MaxBackoff:  30 * time.Second,
	Multiplier:  2,
	Jitter:      0.2,
	MaxRetries:  5, // <=0 表示不限制
	OnReconnect: func(attempt int) {
		logger.Info("重连成功", "attempt", attempt)
	},
	OnReconnectFailed: func(attempt int, err error) {
		logger.Error("重连失败", "attempt", attempt, "error", err)
	},
})
if err != nil {
	return
}
defer rc.Close()

// NewReconnectClient 不拨号；先注册事件与回调，再调用 Start 建立初始连接并启动监听/重连循环
rc.On("news", func(data *[]byte) error {
	logger.Info("收到事件", "data", string(*data))
	return nil
})
rc.SetOnBinaryMessage(func(messageType uint32, client *connect.ClientConnect, message *[]byte) error {
	logger.Info("收到二进制消息", "type", messageType)
	return nil
})
if err := rc.Start(); err != nil {
	logger.Error("启动重连客户端失败", "error", err)
	return
}

if err := rc.SendData(ws.ClientMessageType(100), map[string]string{"hello": "world"}); err != nil {
	logger.Error("发送失败", "error", err)
}

<-ctx.Done()
```

#### ReconnectClient 方法与配置

- `NewReconnectClient(ctx context.Context, conf ReconnectConfig) (*ReconnectClient, error)`：只校验并规范化配置（`Client.ConnectUrl` 非空且为带 host 的 `ws`/`wss` URL，`MaxMessageSize` 为 `1..3` 时报错，`Multiplier`/`Jitter` 拒绝 `NaN`/`Inf`，`EventNameWhitelist` 去除首尾空白并拒绝空白项，`TerminalNotifyQueueSize` 负值或超过 4096 返回包装 `ErrConfigInvalid` 的配置错误，`0` 使用默认 64；`Client.SendQueue` 按 `ClientConfig` 规则校验/填充默认值并写入会话配置，负值返回包装 `ErrConfigInvalid` 的配置错误；深拷贝 `AuthData`、白名单、`HandshakeHeader`、`TLSClientConfig` 与 `Dialer`（含 `Subprotocols` 及 `Dialer.TLSClientConfig`））、构造对象；不拨号、不发送认证、不启动监听。构造时快照/克隆后，首次建连后修改 `ConnectUrl`/`Dialer`/`TLSClientConfig` 或轮换证书需重建 `ReconnectClient`。注册事件/回调后再调用 `Start()`。
- `Start() error`：幂等。状态机区分未启动/启动中/已启动：并发 `Start()` 会等待首个启动尝试完成并返回同一错误；建立初始连接（按 `NoAuth` 优先级决定是否调用 `AuthProvider`/使用 `AuthData`，空认证数据自动按 `NoAuth` 处理；发送认证帧后启动该连接读循环）并启动自动重连循环。`AuthProvider` 返回错误/panic 或认证准备失败属于不可重试错误：停止客户端并返回包装 `ErrReconnectAuthFailed` 的错误（保留底层 cause），不启动重连、不触发 `OnReconnectFailed`，后续 `Start()` 返回 `ErrReconnectClientClosed`；瞬时网络/拨号/建连失败不会永久停止，返回错误后状态回到未启动，调用方可再次 `Start()`；显式 `Close` 中止启动返回 `ErrReconnectClientClosed`，父 ctx 取消返回上下文错误；连接已停止时返回 `ErrReconnectClientClosed`。建连前需要预留一个终态通知槽位，槽位耗尽时 `Start()` 返回 `ErrReconnectNotifyFull`（不丢弃终态事件）。
- `CloseContext(ctx context.Context) error` / `Close() error`：停止自动重连并关闭当前连接，在 `ctx` 与 `ReconnectConfig.CloseTimeout`（默认 5s）约束内等待重连循环与通知协程退出（当前 goroutine 若正位于重连循环/通知回调内则跳过对应自等待，避免回调内 `Close` 死锁）；超时返回 `ws.ErrCloseTimeout`（`Close()` 使用 `context.Background()`），多个等待/停止阶段错误（含终态通知入队错误）通过 `errors.Join` 聚合；等待超时不会阻止后续 `CloseContext` 再次收敛。当前存在已连接会话且尚未通知关闭时，会按与远端关闭一致的语义异步触发一次用户 `SetOnClose` 回调；可在异步派发的用户回调内安全调用 `Close`。
- `Done() <-chan struct{}`：返回客户端关闭通知通道。
- `Wait(ctx context.Context) error`：等待客户端关闭或 `ctx` 取消；`ctx == nil` 时阻塞等待关闭。
- `Current() *ClientConnect`：返回当前可用底层连接；客户端已停止或当前会话处于 `CLOSEING`/`CLOSED` 时返回 `nil`（断线/退避窗口内返回 `nil`）。
- `IsConnected() bool`：`Current() != nil`。
- `DroppedErrorCount() uint64` / `DroppedNotifyCount() uint64`：分别返回因 `OnError` 同 goroutine 重入被抑制的错误回调数量与普通通知队列满时被淘汰的非终态回调数量（终态回调进入独立有界队列，不因普通队列拥塞丢弃）。
- `TerminalNotifyBackpressureCount() uint64`：返回终态通知槽位已满导致背压/拒绝的累计次数（包括 Start/会话预留、终态入队与停止期间槽满路径）；nil 安全返回 0。
- `On(eventName, handler)` / `Off(eventName)`、`SetOnBinaryMessage` / `SetOnError` / `SetOnClose`、`Send(m)` / `SendData` / `SendBytes` / `SendText`。事件与回调通过动态代理解析，`On`/`Off` 在断线期间修改也会对下一次连接立即生效；`SendData` 同样拒绝 `Type == 0`。启用 `Client.SendQueue` 后发送走当前会话的异步队列（`nil` 表示已入队），每会话独立队列不跨重连复用，错误语义见“connect 可选异步发送队列”。`SendBytesOwned`/`SendTextOwned`/`SendBytesOwnedContext`/`SendTextOwnedContext` 为 opt-in 所有权移交版本（默认安全拷贝路径不变）；`ReconnectClient` 提供同名包装。`onRelease` 恰好一次且锁外执行，writer 未退出前不释放（详见“公开所有权发送”）。

`ReconnectConfig` 默认值与行为（以 `connect/reconnect.go` 当前实现为准）：

| 字段 | 默认值/取值 | 说明 |
|------|-------------|------|
| `Client` | 必填 | 底层 `ClientConfig`，`ConnectUrl` 不能为空且须为 `ws`/`wss` URL；`NoAuth`/`ConnectTimeout`/`EventNameWhitelist`/`SendQueue` 同样生效；`SendQueue.Enabled=true` 时每个重连会话独立创建队列与单写 worker，不复用旧会话队列；初始 AUTH 在建连阶段、`Listen`/`Start` 前发送（走 Start 前同步单写），worker 在 `Listen`/`Start` 后启动 |
| `AuthData` | nil | 每次新连接建立时发送的静态认证数据（深拷贝）；为空表示无认证模式（不发送 AUTH 帧，自动置 `NoAuth`）。静态数据会在每次重连原样重放，时间戳/凭据不会刷新，建议需要时效性的场景改用 `AuthProvider` |
| `AuthProvider` | nil | 每次建连动态生成认证数据，优先于 `AuthData`；`NoAuth=true` 时被跳过不调用；返回错误或 panic 属于不可重试错误，立即停止重连并包装 `ErrReconnectAuthFailed`（保留底层 cause，`OnReconnectFailed` 错误同样保留 cause 链） |
| `MinBackoff` | `<=0` → 500ms | 首次重试等待时间（下限） |
| `MaxBackoff` | `<=0` → 30s；若小于 `MinBackoff` 则提升为 `MinBackoff` | 最大重试等待时间（上限） |
| `Multiplier` | `<=1` → 2.0 | 指数退避倍数 |
| `Jitter` | `0` → 默认 `0.3`；`<0` → `0`（显式关闭抖动）；`(0,1]` 使用配置值；`>1` 按 `1` 处理 | 抖动比例。第 `attempt` 次退避基数为 `MinBackoff * Multiplier^(attempt-1)` 并钳制到 `[MinBackoff, MaxBackoff]`；抖动区间为 `[base*(1-Jitter), base*(1+Jitter)]` 与 `[MinBackoff, MaxBackoff]` 求交后均匀采样 |
| `StableDuration` | `<=0` → 30s | 连接建连后至少稳定存活该时长，后续断线才重置重试次数与退避；未达到稳定期即断开的短命连接仍消耗 `MaxRetries` 重试预算 |
| `MaxRetries` | `<=0` 表示不限制 | 单次断线周期的最大重试次数；失败回调中的 `attempt` 为实际失败/消耗的尝试次数，不会出现 `MaxRetries+1` |
| `OnReconnect` | nil | 重连成功（首次建连不触发）并已发送认证帧后异步回调，`attempt` 从 1 开始（稳定期后重置）；当前实现尚未启用 AUTH=1 双向确认，不代表服务端已接受认证 |
| `OnReconnectFailed` | nil | 重试耗尽（达到 `MaxRetries`）或遇到不可重试失败（如 `AuthProvider` 返回错误/panic）时异步回调；`attempt` 为实际失败尝试次数；`err` 为脱敏后的原始错误（`AuthProvider` 错误保留其底层 cause 链）；短命连接反复建连成功后直接关闭导致无底层错误时可能为合成错误 `reconnect failed after N attempts`；主动 `Close` 或 `ctx` 取消不会触发（已入队但尚未执行的终态回调在停止/取消后也会被跳过） |
| `TerminalNotifyQueueSize` | `0` → 默认 64；显式合法范围 `1..4096` | 终态通知（`OnClose`/`OnReconnectFailed`）独立有界槽位容量；普通通知固定容量 256。负值或超过 4096 在构造时返回 `ErrConfigInvalid` 配置错误 |
| `CloseTimeout` | `<=0` → 5s | `Close`/`CloseContext` 等待重连循环与通知协程退出的上限，超时返回 `ws.ErrCloseTimeout` |
| `Outbox` | 默认关闭（`Enabled=false`） | 断线期有界内存 FIFO opt-in：`Size` 默认 64、`MaxBytes` 默认 1MiB、`FullPolicy` 仅空/`reject`；至少一次语义、Owned 发送不进入，`OutboxLen()` 查询；关闭时保持断线不缓存/不补发 |
| `Logger` | nil → `slog.Default()` | 可选日志器；也为底层 `ClientConfig.Logger` 提供默认值 |

重连行为说明：

- 底层连接因读错误、心跳写失败（`HEARTBEAT_ERROR`）或服务端关闭而结束时，自动按 `MinBackoff`/`MaxBackoff`/`Multiplier`/`Jitter` 指数退避重连；每次新连接建立后重新发送认证帧或调用 `AuthProvider` 生成新认证数据。认证帧网络写入失败按可重试网络错误处理，消耗重试尝试但不会立即终止重连；成功建连后会清空旧的拨号错误（`lastErr`），避免耗尽时误报历史原因。
- 启用 `Client.SendQueue` 时：每个重连会话使用新建的独立队列/worker，不跨重连复用、不重放旧会话未发送/失败消息；初始 AUTH 在 `Listen`/`Start` 之前发送（按 `Start` 前同步单写），随后 `Listen`/`Start` 启动该会话 worker，会话内业务发送返回 `nil` 仅表示已入队；异步队列回收/致命错误处理与 `ClientConnect` 一致。
- 已注册的 `On` 事件与 `OnBinaryMessage`/`OnError`/`OnClose` 回调通过动态代理查表，在新连接上自动生效；断线期间调用 `On`/`Off` 或 setter 也会即时反映到后续连接。代理回调 panic 与直接路径一致按 `RECOVER_ERROR` 分类上报。
- 断线/重连期间 `Current()` 返回 `nil`，调用 `Send*` 返回 `ErrReconnectNotConnected`；客户端已 `Close` 或 `ctx` 取消后返回 `ErrReconnectClientClosed`。底层连接已关闭错误（内部 `errConnectionClosed` 或 `ws.ErrClientClosed`）统一映射为 `ErrReconnectNotConnected`，其他底层写错误原样返回；默认（`Outbox.Enabled=false`）断线期间的业务消息不会缓存、补发或重放；显式启用 `Outbox` 时按有界内存 FIFO 在重连后至少一次重放（调用方自行幂等）。
- **重试计数与认证失败分类**：每次失败尝试都会递增 `attempt`；`MaxRetries=2` 时最多发起 2 次重试，耗尽后 `OnReconnectFailed` 收到 `attempt=2`。`AuthProvider` 返回错误或 panic 会立即以实际尝试次数触发 `OnReconnectFailed` 并停止重连；认证帧网络发送失败可重试。主动 `Close`/`ctx` 取消会立即停止并关闭通知入口，不触发 `OnReconnect`/`OnReconnectFailed`。
- **显式关闭触发 OnClose**：显式 `Close()`/`CloseContext` 或 `ctx` 取消在存在已连接会话且尚未通知关闭时，会异步触发一次用户 `SetOnClose`（与远端关闭一致，按 `closeNotified` 去重，与远端关闭/停止竞态下也恰好触发一次）；无当前连接时不触发。
- **回调执行方式**：`OnReconnect`、`OnReconnectFailed`、`OnClose` 均经独立通知协程串行异步派发，不阻塞重连循环。普通通知使用固定容量 256 条 ring，满时 O(1) 淘汰最旧的普通回调（如 `OnReconnect`）并计入 `DroppedNotifyCount()`。终态回调（`OnClose`、`OnReconnectFailed`）进入独立有界队列，容量由 `ReconnectConfig.TerminalNotifyQueueSize` 控制（默认 64，1..4096）：每个会话在建连/创建前预留一个终态槽位，**不合并不同会话的 `OnClose`**；槽位满时在锁外背压等待槽位释放或返回 `ErrReconnectNotifyFull` 并计入 `TerminalNotifyBackpressureCount()`，不静默丢弃也不无限 append；`Start()` 槽位耗尽返回 `ErrReconnectNotifyFull`，重连循环等待槽位不消耗 `MaxRetries` 重试预算。重连通知/失败/停止日志在 `c.mu`/`notifyMu` 锁外输出。回调内可安全调用 `Close()`/`Wait()`，不会自死锁；停止时先排空已入队通知再退出（`notifyDone` 以 `once` 通知），`CloseContext`/`Close` 在 `ctx`/`CloseTimeout` 内等待通知协程退出（超时返回 `ErrCloseTimeout`；停止阶段终态入队错误可通过聚合错误返回），回调 panic 会被隔离并上报错误。
- **不恢复的状态**：当前实现不发送也不依赖 `RES_CONNECT` 协议，不恢复服务端分配的客户端 ID/UUID（`ClientConfig.ID` 仅为本地标识，重连后服务端连接 ID 可能变化）、服务端会话/认证状态、空间成员关系、服务端订阅状态或未发送/发送失败/已丢失的消息；相关状态需业务通过认证/业务协议自行恢复（例如服务端在 `OnAuth` 中重新 `JoinSpace`）。
- **服务端 AUTH 确认暂未启用**：服务端 ACK/DENY 将复用 `AUTH=1`（见前文协议约定），当前实现认证帧发送成功即触发 `OnReconnect`，不代表服务端已接受认证；服务端拒绝通常表现为随后关闭连接，此时只能按短命连接消耗重试预算处理。
- **脱敏与错误模型**：连接 URL 的 userinfo、敏感 path 段（如 `token`/`secret`/`jwt` 等或超长片段）、query 全部值以及错误文本中的敏感 `key=value` 与原始 URL 会被替换为 `REDACTED`；日志与用户 `OnError` 统一使用脱敏后的错误文本，`redactError` 返回包装错误，`Error()/Format` 只输出脱敏文本，`Unwrap()` 返回不可继续解包的脱敏代理并保留 `errors.Is/As` 分类匹配（不要把 `errors.As` 取出的底层具体错误原文直接写日志）。connect 配置/关闭错误已接入根包 `*ws.Error` 与 `ErrConfigInvalid`/`ErrClientClosed` 等错误模型。
- 服务端 `RES_CONNECT` 消息当前只触发 `OnReConnect` 回调，不执行认证/会话/空间恢复；`ReconnectClient` 也不会主动发送 `RES_CONNECT`。

## 示例

示例目录位于 [`example/`](example/)：

```bash
# 1. 启动基础服务器（加载 example/config.json）
go run ./example/basic -config example/config.json

# 2. 启动 connect 客户端连接基础服务器
go run ./example/connect -url ws://127.0.0.1:8080/ -token demo-token

# 3. 运行空间广播示例（默认监听 127.0.0.1:8081，可用 -addr 覆盖；房间名由 NewSpace 动态创建）
go run ./example/space -addr 127.0.0.1:8081
# 时序：先启动 space 服务端等待监听；再各开一个终端启动两个 connect 客户端完成认证并加入同一房间；
# 任一客户端发送自定义二进制消息（类型 100）后，另一客户端会收到包含 from/data 的广播 JSON。
go run ./example/connect -url ws://127.0.0.1:8081/ -token demo-token
go run ./example/connect -url ws://127.0.0.1:8081/ -token demo-token

# 4. 运行自动重连客户端示例（连接基础服务器；AuthProvider 每次建连生成带当前时间戳的认证数据）
go run ./example/reconnect -url ws://127.0.0.1:8080/ -token demo-token

# 5. 运行 Kratos HTTP/gRPC/WebSocket 三套独立入口示例（嵌套 module，需进入示例目录）
(cd example/kratos-separate && go run .)

# 6. 运行 Kratos HTTP 混合挂载 WebSocket 示例（嵌套 module；默认监听 127.0.0.1:18080，握手头 X-Demo-Token: demo-token）
(cd example/kratos-http && go run . -http-addr 127.0.0.1:18080)
```

> `example/kratos-separate/` 与 `example/kratos-http/` 为独立嵌套 module（不在根模块 `go test ./...` 范围内），分别演示 Kratos HTTP/gRPC/WebSocket 三套独立入口与 Kratos HTTP 混合挂载（wsx 走 `StartHandlerOnly`）；详见 [`example/kratos-separate/README.md`](example/kratos-separate/README.md) 与 [`example/kratos-http/README.md`](example/kratos-http/README.md)。
>
> `example/basic` 在客户端认证成功后会发送一条 `SYS_MESSAGE` 类型的 `news` 事件（`EventMessage`），供 `connect`/`reconnect` 示例的 `On("news", ...)` 订阅演示；`example/basic` 与 `example/space` 的认证回调均通过 `c.ReName(...)` 更新客户端名称。`example/connect` 在 `NewWebSocketClientWithContext`（构造只拨号、不监听）返回后先注册 `On("news", ...)` 与回调，再调用 `Start()`，最后发送 AUTH，因此不会因构造期自动监听产生首条消息竞态。`example/reconnect` 的 `NewReconnectClient` 只构造不拨号/认证/监听，示例先注册事件与回调再调用 `Start()` 建立初始连接、发送认证并启动监听；示例使用 `AuthProvider` 在每次建连/重连时生成带当前时间戳的认证数据（静态 `AuthData` 会原样重放旧载荷/时间戳），已注册事件在初始连接与后续重连上均通过动态代理解析生效（当前仅重新发送 AUTH 请求，尚未启用服务端 AUTH=1 ACK/DENY；重连不恢复服务端会话/ID/空间状态）。
>
> `test/index.html` 为浏览器协议示例：协议常量、合法 JSON AUTH、base64 `EventMessage` 与单字节心跳 `{20}` 与服务端一致；点击重连时旧 socket 的 `onclose` 不会清理新连接状态/心跳/按钮。浏览器会携带 `Origin`，默认同源校验下直接以 `file://` 或从不同端口/域名页面打开会被拒绝，请使用与服务端同源的页面访问，或仅在开发环境配置 `allow_all_origins: true`。

### 创建空间并发送消息

```go
space, err := ws.NewSpace("room1", nil)
if err != nil {
	logger.Error("create space failed", "error", err)
	return
}
if err := server.JoinSpace(space); err != nil {
	logger.Error("join space failed", "error", err)
	return
}
if err := client.JoinSpace(space); err != nil {
	logger.Error("client join space failed", "error", err)
	return
}

errs := server.SendAllSpace("room1", ws.ClientMessageType(100), map[string]any{
	"event": "broadcast",
	"data":  "Hello everyone!",
})
for _, err := range errs {
	logger.Error("broadcast failed", "error", err)
}
```

### 心跳与超时

- 服务端在 `Start(ctx)` 时按 `enable_heartbeat` 启动心跳检测；`heartbeat_sleep_time` 为检测间隔（毫秒），`heartbeat_time_seconds` 为已认证连接心跳超时（秒）；超时客户端异步关闭，不阻塞心跳循环
- 支持 WebSocket Ping/Pong 控制帧保活与业务 `HEARTBEAT` 消息；根包与 connect 客户端均安装了真实 Ping/Pong 控制帧处理器，会更新心跳时间、触发回调，根包在已认证阶段刷新读空闲截止时间（未认证阶段仍使用绝对认证截止，不被控制帧续期）；connect 自动回复 Pong 且回调 panic 隔离
- 未认证连接仅受 `auth_timeout_seconds` 绝对认证超时约束（不续期），认证成功会刷新心跳时间并切换为已认证读空闲策略；已认证连接可配置 `idle_timeout` 读空闲断开（`0` 默认 60 秒，`-1` 禁用且 `http.Server.IdleTimeout=0`）
- `connect` 客户端在认证就绪后启动心跳（`NoAuth=true` 或空认证数据视为立即就绪），固定发送 `{20}` payload 的 `HEARTBEAT` 帧，间隔由 `HeartbeatTime` 控制（`<=0` 时默认 1 秒）；心跳写失败关闭连接并通过 `HEARTBEAT_ERROR` 上报

## 注意事项

1. **认证机制**：默认拒绝未配置 `OnAuth` 的连接；自定义 `OnAuth` 返回 nil 后框架会确保认证状态为 true（可在回调内显式 `c.SetAuth(true)`）。如仅用于开发调试可设置 `default_accept_auth: true`。`OnAuth` 受认证截止时间与有界并发（默认 64）约束，超时/并发满会拒绝认证并关闭连接。`connect` 客户端以 `NoAuth`/空认证数据表示无需本地 AUTH 帧，且不会用本地 `IsAuth` 拒绝服务端消息；`NoAuth=true` 优先跳过 `AuthData`/`AuthProvider`；当前实现尚未启用服务端 AUTH 确认（ACK/DENY 复用 `AUTH=1` 的协议约定见二进制消息章节）。
2. **生命周期**：`NewServer` 不启动监听，必须调用 `Start(ctx)`；退出时调用 `Stop(ctx)` 并传入合理超时（`nil` 使用 Background 并受 `StopTimeout`/默认 30s 约束）。若 `ctx` 是任一已登记任务池租约（含 retired 旧池）的活跃 guarded 任务 ctx（`SubmitGuarded`/`RunGuarded` 或其派生 ctx），`Stop(ctx)` 在状态机前直接返回 `internal/pkg/pool.ErrReleaseFromTask`（不改变状态/不关闭 `stopCh`/不启动 goroutine/不累计 `StopAttempts` 或阶段耗时/不聚合）；用户回调内重入 `Stop` 返回 `ErrStopFromCallback`；`Stop` 聚合单客户端关闭错误并支持超时重试，Stop 阶段耗时/失败阶段/closing worker 计数见 `Server.Stats()`。`Client.Close` 等待首个关闭流程（含 `OnClosed`）完成并共享聚合错误，超时返回 `ErrCloseTimeout`，回调/写协程内重入返回 `ErrCloseInProgress`。`connect.NewWebSocketClient*`/`NewClientConnect`/`NewReconnectClient` 均不自动启动监听，需在设置回调/事件后调用 `Start()`/`Listen()`；启用 `ClientConfig.SendQueue` 时单写 worker 仅在 `Start` 启动，关闭按门闩→排空（受 `CloseDrainTimeout`/ctx）→强关→有界宽限等待 worker→`finishClose`/清理/回调→`closeDone` 收敛（worker 未在 50–250ms 宽限内退出时由唯一收尾协程在 worker 退出后完成 `finishClose`，`closeDone` 始终晚于 worker 退出，重试等待 `closeDone` 收敛）；异步模式下错误经每会话 16 槽有界通知 worker 派发，慢 `OnError` 不阻塞发送 worker 与关闭；`WebSocketClientServer.Stop` 支持 `CloseTimeout`（默认 10s）/超时重试并在外部 `Close` 回调内重入返回 `ErrStopFromClientCloseCallback`；`ReconnectClient.Start` 并发等待首个结果、瞬时失败可重试、认证失败永久停止，`CloseContext`/`Close` 受 `CloseTimeout`（默认 5s）有界等待。
3. **错误处理**：内部读/写/心跳协程会 recover panic 并上报错误事件，用户回调应自行保证幂等与必要的错误处理；可使用 `errors.Is/As` 与 `*ws.Error` 统一处理错误；广播/单播收件人错误提供 `*BroadcastRecipientError` 结构化包装（`ClientID()/Category()`，原文案与错误链保留，类别基于启发式）；配置错误可按 `ConfigErrorCode*` 区分（含 `JSON=1022`，`errors.Is(ErrConfigInvalid)` 恒成立）；旧错误 `As(*Error)` 使用高位码 `3000+/4000+/5000+`；connect 配置/关闭错误已接入根包错误模型，URL/日志/OnError 按脱敏规则处理。
4. **资源管理**：客户端关闭会自动退出空间、清理发送队列并触发回调；`Stop` 会并发关闭客户端、等待 `closeDone` 并清理资源；慢消费者连续丢弃达到阈值（`>=`，CAS 触发一次）后异步关闭并上报 `QUEUE_FULL_ERROR`，丢弃错误上报按连接限频合并（1s）避免 goroutine/日志风暴；错误上报队列固定上限 64、关键 `CLOSE_ERROR` 可挤出非关键项、其余丢弃计入 `ReportQueueDropped`，关闭后/late 错误仍由单 worker 串行处理；畸形文本/SYS 帧累计达到 16 关闭连接。`Server.Stats()`/`Client.Stats()` 提供轻量运行指标（含预算异常/强关结算/上报队列丢弃）。
5. **跨域与安全**：默认同源校验；`allow_all_origins: true` 会放开全部来源，生产环境应谨慎使用。`trust_proxy` 仅在受信任反向代理后开启，可信代理列表由 `trusted_proxies` 控制（为空时仅信任回环代理；配置解析失败 fail-closed；IPv4-mapped CIDR 会 Unmap；XFF 从右向左跳过可信代理取首个不可信地址，全可信链回退真实对端；XFP 仅在直连可信代理时采信并取最右非空值）。`tls_cert_file`/`tls_key_file` 同时配置时启用 wss/TLS 1.2+，`Validate` 阶段会加载校验证书/私钥并缓存解析结果供监听复用。
6. **发送限制**：`max_message_size`（完整帧上限，按协商版本含 4/8 字节头，上限 4MB；`""`/auto/v2 需 `>= 8`）、`send_queue_size`、`max_queued_bytes`、`max_total_queued_bytes`、`write_timeout_seconds`、`max_connections` 与 `max_concurrent_on_connect` 均可在配置中调整；丢弃/连续丢弃/被抑制错误计数可用 `Client.DroppedMessageCount()`、`ConsecutiveDroppedCount()`、`DroppedErrorCount()` 或 `Client.Stats()` 观测；`NewClientMessageWithLimit` 对 `max<0` 返回 `ErrInvalidMessage`，`0<max<4` 同时包装 `ErrInvalidMessage` 与 `ErrMessageTooLarge`。

## 安全默认与生产部署建议

以下为生产部署的安全基线建议（示例配置与示例服务端仅用于本地演示，不应直接照搬到生产）：

- **传输与 TLS**：生产环境应启用 TLS/wss（直接配置 `tls_cert_file`/`tls_key_file` 启用内置 TLS 1.2+，或在可信反向代理/网关终止 TLS 后只内网暴露 `ws`）。不要把明文 `ws` 直接暴露到公网；证书文件权限应仅对服务进程可读。
- **Origin / CheckOrigin 白名单**：默认 `allow_all_origins: false` 执行同源校验，但同源校验不等于业务来源白名单。生产建议在 `ServerOption` 中显式设置 `Server.CheckOrigin`，按 scheme/host（必要时端口）精确匹配允许的来源；不要为了调试长期开启 `allow_all_origins: true`。使用反向代理时确保正确转发 `Host`/`Origin`，并按实际链路配置代理头信任。
- **反向代理信任边界**：仅在直连对端确实是受信任代理时开启 `trust_proxy: true`，并通过 `trusted_proxies` 配置精确的代理 IP/CIDR 列表（不要信任任意来源的 `X-Forwarded-For`/`X-Forwarded-Proto`）；直连客户端可伪造这些头，错误配置会影响来源判断与日志/审计地址。
- **认证与 `NoAuth`**：保持 `default_accept_auth: false`，在 `OnAuth` 中校验凭据（签名/过期时间/重放/nonce 等）并返回明确错误；不要通过开启 `default_accept_auth` 或滥用客户端 `NoAuth` 绕过认证。`connect.ClientConfig.NoAuth=true` 仅表示客户端不发送本地 AUTH 帧，不是服务端鉴权能力；当前实现尚未启用服务端 AUTH=1 双向确认（ACK/DENY 由使用方自定义，见上文边界说明）。
- **事件白名单**：配置非空 `event_name_whitelist`，限制 `SYS_MESSAGE`/文本消息允许的事件名，避免业务事件分发面被任意扩展；白名单项会去除首尾空白并拒绝空白项。
- **连接与慢消费者预算**：按业务容量显式配置 `max_connections`、`max_message_size`、`idle_timeout`、`send_queue_size`、`max_queued_bytes`、`write_timeout_seconds` 与 `max_concurrent_on_connect`；默认 `max_total_queued_bytes=0` 表示不启用全局排队预算，`slow_consumer_max_drops=0` 表示禁用慢消费者自动隔离，生产建议评估并设置合理的正数上限/阈值（如每连接 `max_queued_bytes` + 全局 `max_total_queued_bytes` + `slow_consumer_max_drops`），并监控 `Server.Stats()`/`Client.Stats()` 中的排队字节、丢弃、超时与关闭指标。
- **每 IP 限流与网关防护**：本库当前不内置每 IP 连接/消息限流、WAF 或 DDoS 防护；生产应在反向代理/网关或业务层实现每 IP/用户/租户限流、连接频率限制、TLS 终止、请求头/帧大小上限与滥用拦截，并将连接数/发送队列/全局预算作为最后一道资源保护。
- **日志与错误脱敏边界**：`connect` 会对连接 URL 的 userinfo、敏感 path 段、query 值以及错误文本中的敏感 `key=value`（如 `token=...`）做 `REDACTED` 脱敏；但业务回调、认证 payload、自定义日志字段与告警文本不会自动脱敏。请勿在日志/错误上报中直接输出 token、认证数据、完整 URL 查询串或敏感消息 payload，并按需在网关/业务层做日志采样与限频。
- **任务与回调内禁止自等待**：v2/B21b 起 `internal/pkg/pool` 旧公开 API（`Submit`/`SubmitContext`/`Run`/`Release`/`ReleaseTimeout`/`Tune`）已移除，统一迁移到 `SubmitGuarded`/`RunGuarded` + `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`；任务回调内调用关闭/调容 API 应通过任务收到的 guarded ctx 执行（任务内立即返回 `ErrReleaseFromTask`/`ErrTuneFromTask`，不关闭/不调整/不等待；guarded ctx 不应跨任务/跨协程逃逸）。通过活跃 guarded ctx（或其派生 ctx）调用 `Server.Stop(taskCtx)` 已在状态机前检测并返回 `internal/pkg/pool.ErrReleaseFromTask`（不改变状态/不启 goroutine/不累计停止指标）；若在任务内传入普通外部 ctx（如 `context.Background()`）调用 `Server.Stop` 则无法识别令牌，仍受 `StopTimeout` 有界约束。也不要依赖在 pool 任务或用户回调内调用 `Server.Stop`/`Client.Close` 完成关闭（用户回调内 `Stop`/`Close` 重入会返回哨兵错误，其他任务路径可能受 `StopTimeout` 界内阻塞或自等待影响）。应在任务/回调外触发关闭，并为 `Stop` 传入带超时的 `ctx`、合理配置 `Server.StopTimeout`。同时请遵守“用户回调责任约定”：所有用户回调必须非阻塞、快速返回，回调内部阻塞/耗时/死锁由使用方负责，框架不承诺强制终止回调。

## 测试与 CI 门禁

CI 定义见 [`.github/workflows/ci.yml`](.github/workflows/ci.yml)，当前包含：

- 格式/静态/模块一致性：`gofmt -l .`、`go vet ./...`、`go mod verify`、`go mod tidy` 后校验 `go.mod`/`go.sum` 无差异。
- 并发与竞态：全量 `go test -race -count=1 -timeout=5m -shuffle=on ./...`；关键并发包（root、`connect`、`internal/pkg/pool`）额外执行 `-race -count=3 -shuffle=on` 多轮压力回归（带 `timeout`，shuffle seed 会由 `go test` 输出，便于复现）。
- 覆盖率：逐包 100% 覆盖率门禁（新增/拆包自动纳入 `go list ./...`）；无 statements 的包要求至少存在 `Test` 函数，防止删除测试绕过门禁。
- Benchmark smoke：帧解析、root 热路径、connect 与 pool 关键基准均使用 `-benchtime=1x -benchmem`，并解析输出逐个校验预期基准目标确实命中（避免重命名后空跑）。
- Fuzz smoke：自动枚举 root 以及 `connect`/`internal/pkg/pool` 的 `Fuzz` 目标并逐个执行 2s smoke；root 必须存在 fuzz 目标，connect/pool 当前无目标时跳过、后续新增目标自动纳入。
- 契约与时钟/门禁基础（当前代码已实施）：`internal/clock` 最小实例时钟包（`Clock`/`Timer`/`Real`/`Default`/`Or`/`Fake`/`NewFake`/`Advance`；无包级可变时钟、显式实例注入，已注入心跳索引写/读路径、Pool 重试 timer 与 connect 重连退避/稳定期，其余生产 `time.*` 尚未批量替换）；根包 `round8_contract_test.go` 反射校验 `WSConfig`、`ServerStats`/`ClientStats`、`connect.SendQueueConfig`/`SendQueueStats` 与 `internal/pkg/pool.Stats` 的字段/JSON/README 契约；`defaultization_contract_test.go` 锁定全部 opt-in 默认关闭与 `Map.Range` 内部优化边界，`error_constants_contract_test.go` 锁定错误常量/分类别名语义；`internal/faultpoint`（正常构建空实现、`ws_faultinject` 构建 hook，生产热路径已接入状态迁移/入队前后/预算/关闭/worker 唤醒/队列满 hook，由 `faultpoint_hooks_test.go`、`internal/pkg/pool/faultinject_test.go`、`connect/faultinject_test.go` 覆盖）、`internal/goleakutil`（goleak v1.3.0 VerifyNone 基线与失败 pprof）、`ws_faultinject` 独立 CI job、goleak `leak` job、PR benchmark 小集合 allocs/op 硬门禁与 nightly benchstat/pprof 门禁；固定基线产物见 `testdata/bench/`（`BenchmarkCheckHeartbeat10000`/`BenchmarkSpaceSendAll100`/`BenchmarkMapRangeInto1000`/`BenchmarkClientConnectSendData`/`BenchmarkPoolSubmit`）；nightly 另新增固定小规模 `scripts/loadtest` load/ramp smoke 门禁（performance load/ramp 与 security TLS 小档，`.github/scripts/check_loadtest.py` 校验 0 错误、完整率≥99.9%、广播队列满/失败 0、goroutine/RSS/alloc 上界，失败上传 `artifacts/loadtest/nightly-*.json`/`.rc`）；`scripts/loadtest` 支持 `-role all|server|client` 独立进程观测（server-only 与 driver-only 资源/延迟/ServerStats，详见 `scripts/loadtest/README.md` 与 `docs/performance/independent_process_observation_2026-12-27.md`）。
- 基础并发用例与依赖漏洞扫描：`leak` job 运行 `internal/goleakutil` 自检与 `Test.*(Leak|Goroutine|Goleak)` 用例（goleak `VerifyNone` + 基线忽略 ants 空闲 worker/report worker，失败输出 pprof artifact）；独立 `vulncheck` job 固定使用与当前 Go 版本兼容的 `govulncheck`（`go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...`），发现可达漏洞时阻塞，工具/网络异常仅 warning 不破坏主 CI，并校验不修改 `go.mod`/`go.sum`。
- 发布门禁与一致性（B23）：CI 保留 `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`，新增只读离线检查 `go run scripts/releasecheck/main.go`（检查 README/`CHANGELOG.md`/v2 兼容矩阵基线、相对链接、gofmt、`go mod verify`、vet、关键契约测试与 diff；本地可加 `-base <sha>`，不联网/不改文件；lockgraph 语义检查由独立步骤执行）；`lint` job 使用 `fetch-depth: 0` 基于 PR `base.sha`/push `before`（取 merge-base）检查提交范围 whitespace，缺失时回退 `HEAD^..HEAD`/根提交 `git show --check`，并保留工作区/暂存区 `git diff --check`；新增 `faultinject-stress` job 执行 `go test -tags ws_faultinject -race -count=3 -timeout=15m -shuffle=on . ./connect ./internal/pkg/pool`（job 30m 超时隔离）；`.github/workflows/release.yml` 在 `v*` 标签/手动触发复跑发布门禁。v2 兼容矩阵/迁移/回滚与 B23 状态见 [docs/design/v2_breaking_changes.md](docs/design/v2_breaking_changes.md)，变更日志（当前正式版本 v2.3.0，2027-01-02；正式 tag 为 v2.2.0/v2.2.1/v2.3.0，v2.1.0/v2.0.0 为历史记录且无正式 tag；`Unreleased` 记录 v2.3.0 之后变更）见 [CHANGELOG.md](CHANGELOG.md)。

## 任务池（internal/pkg/pool）

`internal/pkg/pool` 为内部短任务池（封装 ants），长连接读写/心跳/connect 监听均使用独立 goroutine，不占用任务池。当前语义：

- `Options.Size`：正数为容量上限，`0` 默认 `4*GOMAXPROCS`，`-1` 无界（`<-1` 返回 `ErrInvalidSize`）。
- `Options.OverloadRetryWindow`：准入后底层 ants 偶发 `ErrPoolOverload` 的瞬态重试总窗口；`0` 默认 `1s`，正数自定义，负数显式关闭总时限并持续重试直到成功/ctx 取消/池关闭（默认有限窗口避免 `SubmitGuarded(context.Background(), task)` 永久阻塞）。
- `Options.Clock`：可选实例级 `clock.Clock`（默认 nil 使用真实时钟）；当前用于 Pool 准入后过载重试 timer/超时窗口，并在 `Options.ExtendedMetrics=true` 时用于等待耗时采样；测试可注入 `clock.Fake` 确定性推进（ShardedPool 各分片沿用 Options）。
- `Options.ExtendedMetrics`：opt-in 扩展指标采集，默认 `false`（关闭时不额外调用 Clock、不更新扩展计数，扩展 Stats 字段均为 0，保持 `BenchmarkPoolSubmit` 默认热路径）；开启后记录准入/重试等待次数与耗时、取消原因与自调用检测次数（`ShardedPool` 各分片沿用同一选项并聚合）。
- `Options.LockSampleEnabled`：opt-in 锁等待/竞争诊断采样，默认 `false`（关闭时复用原 `p.mu.Lock`，不调用 Clock、不更新计数、不分配，Stats 的 `Lock*` 字段恒为 0）；开启后统计 `Pool.mu` 加锁次数与竞争等待（无竞争仅累计 acquire，竞争时使用 `Options.Clock` 计时并饱和累计；仅覆盖 `Pool.mu`；`ShardedPool` 各分片沿用该选项并聚合）。
- `Options.LegacySelfCallDetection`：已废弃（v2/B21b），仅保留字段以兼容既有配置源码，默认 `false`；旧 Pool API 与 GID 自调用检测已移除，设为 `true` 不改变任何行为；自调用保护统一由始终生效的 `SubmitGuarded`/`RunGuarded` 与 `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext` 提供。
- `Options.Nonblocking`：容量满时立即返回 `ants.ErrPoolOverload`；即使准入成功后底层 ants 仍报告过载，也立即释放准入槽位返回 `ants.ErrPoolOverload`（不进入重试，计入 `OverloadReject`）。
- 准入等待使用 FIFO 侵入式双向链表 handoff（`MaxBlockingTasks` 限制阻塞调用方数量），重试等待使用独立队列与代际唤醒；任意等待者取消/移除 O(1)，关闭/`Tune`/active 归零通过共享 `stateCh` 条件广播 O(1) 唤醒全部相关等待者。
- 每次等待创建全新一次性 waiter/channel（**不复用 waiter/channel/timer**，消除陈旧信号 ABA），`ctx.Done()`/`Err()` 仅在锁外调用；任务 panic/logger panic 隔离且 `taskWrapper` defer 先释放名额再恢复日志。该安全取舍会使等待路径分配/延迟较第五轮复用方案上升；公开 API、错误契约与 `Stats` 语义保持不变，默认仍为单池锁；另提供 opt-in `internal/pkg/pool.ShardedPool`（未接入 Server）。
- `Stats()` 字段：`Cap`、`Active`（已获得准入名额，含执行与重试中）、`Waiting`（等待准入名额的调用方，不含重试中）、`RetryWaiting`（准入后因底层过载等待重试的调用方）、`Running`（底层 ants worker 数，含尚未被 `Expiry` 回收的空闲 worker，可能大于 `Active`）、`OverloadRetry`、`OverloadReject`、`Release`、`Closed`；并有 `Active()`/`Waiting()`/`RetryWaiting()`/`Running()`/`Cap()`/`IsClosed()`。扩展指标（仅 `Options.ExtendedMetrics=true` 时累计，默认均为 0）：`AdmitWaitCount`/`AdmitWaitNanos`/`AdmitWaitMaxNanos`（准入阻塞等待完成次数、累计与最大耗时）、`RetryWaitCount`/`RetryWaitNanos`/`RetryWaitMaxNanos`（过载重试等待完成次数、累计与最大耗时）、`AdmitWaitCanceled`/`AdmitWaitTimeout`/`AdmitWaitClosed`（准入等待因 ctx 取消/ctx 超时/池关闭终止）、`RetryWaitCanceled`/`RetryWaitTimeout`/`RetryWaitClosed`（重试等待因 ctx 取消/ctx 超时或重试 timer 到期/池关闭终止）、`SelfCallDetected`（guarded ctx checked API 命中并拒绝的累计次数）；`Release` 统计 `ReleaseContext`/`ReleaseTimeoutContext` 调用累计。锁采样指标（仅 `Options.LockSampleEnabled=true` 时累计，默认均为 0）：`LockAcquireCount`（`Pool.mu` 加锁总次数）、`LockWaitCount`（竞争并阻塞等待次数）、`LockWaitNanos`（竞争等待累计纳秒，饱和累加）、`LockWaitMaxNanos`（单次最大等待纳秒）。`ShardedStats` 同名字段聚合各分片（计数/耗时求和，`AdmitWaitMaxNanos`/`RetryWaitMaxNanos` 取最大值，`SelfCallDetected` 含 ShardedPool 自身检测）。
- v2/B21b API 迁移：旧 `Submit`/`SubmitContext`/`Run`/`Release`/`ReleaseTimeout`/`Tune` 已从 `Pool`/`ShardedPool` 移除（旧 API 与 GID 自调用检测不再可用；`Options.LegacySelfCallDetection` 仅为兼容字段、默认 `false` 且无行为影响）。迁移目标：
  - 错误：`ErrReleaseFromTask`（同池任务内通过自己的 guarded context 调用 `ReleaseContext`/`ReleaseTimeoutContext` 时返回）、`ErrTuneFromTask`（同池任务内调用 `TuneContext` 时返回）。
  - API：`SubmitGuarded(ctx context.Context, task func(context.Context)) error`（替代 `Submit`/`SubmitContext`）、`RunGuarded(ctx context.Context, task func(context.Context) error) error`（替代 `Run`）、`ReleaseContext(ctx context.Context) error`（替代 `Release`）、`ReleaseTimeoutContext(ctx context.Context, timeout time.Duration) error`（替代 `ReleaseTimeout`）、`TuneContext(ctx context.Context, size int) error`（替代 `Tune`）；`ctx == nil` 等价 `context.Background()`。
  - 令牌与上下文：每次 guarded 提交分配唯一令牌（池指针 + 原子递增 ID + active 标记），仅在任务真正开始执行时激活，任务返回或 panic 时清除；提交失败、准入等待取消、重试中止或执行前 ctx 已取消跳过不激活。任务收到的包装 context 保留父 ctx 的 Deadline/Done/Err/Value 语义；任务内用该 ctx 调用 checked API 会立即返回对应错误（不关闭池、不增加 release 计数、不等待自身、不调整容量）。跨池令牌、任务结束后的逃逸令牌/普通外部 ctx 按普通外部调用处理；子协程在任务仍活跃期间继承该 guarded context 仍会被识别并拒绝，任务结束后令牌失效按普通调用处理。guarded context 不应跨任务/跨协程逃逸或作为通用凭据传递（逃逸风险由使用方承担）。
  - 外部调用语义：`ReleaseContext(nil)` 等价 `context.Background()`；外部调用关闭准入并按 ctx 等待已准入任务收敛，ctx 取消且仍有活跃任务时返回 `ctx.Err()`，池保持关闭且可再次调用 `ReleaseContext`/`ReleaseTimeoutContext` 继续收敛。`ReleaseTimeoutContext(ctx, timeout)` 在 `timeout<=0` 为非阻塞关闭尝试（活跃任务未归零返回 `ants.ErrTimeout`）；`timeout>0` 时父 ctx 先取消/超时返回 `ctx.Err()`，仅自身 timeout 到期返回 `ants.ErrTimeout`；外部 `TuneContext` 按运行时调容语义处理（非法 size/无界/PreAlloc/已关闭/容量未变化忽略并返回 nil）。
  - `IsTaskContext(ctx context.Context) bool`（纯查询）：报告 ctx 是否携带属于当前 Pool 且处于活跃任务执行期的 TaskGuard 令牌。nil Pool/nil ctx、普通外部 ctx、跨池令牌、任务结束/panic/取消跳过/提交失败后的逃逸 ctx 返回 false；`context.WithCancel`/`WithValue`/`WithTimeout` 等派生 ctx 保留父令牌，任务仍活跃期间（含继承 ctx 的子协程）返回 true。不修改任何池/任务状态、不关闭或等待池、不启动 goroutine，锁外调用 `ctx.Value`。`Server.Stop(ctx)` 在状态机前通过 `TaskContextPool(ctx)` 与已登记租约表识别全部代际（含 retired 旧池）的活跃任务令牌，命中直接返回 `internal/pkg/pool.ErrReleaseFromTask`，不置 stopping/不关闭 `stopCh`/不启动 goroutine/不累计 `StopAttempts` 或阶段耗时/不聚合（根包未导出同名公开别名）。
  - 旧 `Submit`/`SubmitContext`/`Run` 与旧 `Release`/`ReleaseTimeout`/`Tune` 已按 V2-12/B21b 移除，任务提交/执行仅走 `SubmitGuarded`/`RunGuarded`；`TaskGuard` 已接入 `Server.Stop` 前置检测（识别通过 `SubmitGuarded`/`RunGuarded` 传入或派生的活跃 ctx；任务内传入普通 ctx 调用 `Server.Stop` 仍依赖 `StopTimeout` 有界返回）；`SubmitTask/RunTask` 与 `SetTaskChecked`（仅 Start 前可设置/清空）及 Start 前多代租约/Stop 冻结释放已实现；运行期静默换池入口 `SetTask` 已移除。
- `ReleaseContext(ctx)` 关闭准入并等待全部已准入任务收敛；`ReleaseTimeoutContext(ctx, timeout)` 中 `timeout<=0` 为非阻塞关闭尝试（仍有活动任务返回 `ants.ErrTimeout`），`>0` 最多等待 `timeout`；无论是否超时都会保持关闭并拒绝新任务，已提交任务继续执行，调用方可再次调用 `ReleaseTimeoutContext`/`ReleaseContext` 等待剩余任务收敛。
- `TuneContext(ctx, size)` 仅对已创建、未关闭、有界（`Size != -1`）且非 `PreAlloc` 的池生效；`size<=0`、无界/预分配/已关闭或容量未变化时忽略，调整后唤醒等待者；同池任务内调用返回 `ErrTuneFromTask`。旧 `Tune(size)` 已随 V2-12 移除。

## 性能优化

性能热点、优化前/后基准数据、实施状态（已实施/部分/剩余限制）与复现命令见 [`docs/performance/performance_optimization_analysis.md`](docs/performance/performance_optimization_analysis.md)；高风险遗留项的分阶段安全方案见 [`docs/performance/performance_optimization_safety_plan.md`](docs/performance/performance_optimization_safety_plan.md)；下一批后置项实施方案见 [`docs/performance/performance_optimization_next_batch_plan.md`](docs/performance/performance_optimization_next_batch_plan.md)。

已实施的主要优化（均不改变消息协议/既有公共语义）：
- 根包消息回调使用长期 goroutine 缓存的 goroutine ID 快路径，避免每回调 `runtime.Stack`；回调 goroutine 跟踪集合按 ID 分为 64 个分片锁降低竞争，仍保留嵌套计数与 `Stop`/`Close` 重入检测语义。
- 心跳内部使用原子 `lastSeenNano` 更新/读取，扫描复用快照缓冲，仅在发现关闭/无效/超时条目时清理；`CheckHeartbeat` 通过 `heartbeatScanMu` 单飞、每次扫描单一 `now`、owner 校验通过且 `triggerAsyncClose` CAS 成功才计数超时/关闭投递，清理按指针身份 `CompareAndDelete`；默认 `HeartbeatScanMode=index`（显式 `legacy` 回退仍为 O(n) 全表扫描）；已存在 `WSConfig.MaxConnections`（JSON `max_connections`，默认 10000，含 pending 预留，升级前 `reserveConn` 原子配额校验、`tryRegisterClient` 复核，负数校验失败）用于限制连接数/资源上限，生产应按容量配置，不新增重复配置项；Batch 3 #6 心跳分桶时间轮索引已实施（2027-01-01 工作树起 `HeartbeatScanMode` 空值默认归一化为 `index`，历史 opt-in 默认 legacy；显式 `legacy`/`shadow` 回退仍保留，`HeartbeatScanShards` 1..256/2 的幂；分片轮转仅作备选/基准对照，未单独实现；`internal/clock` 已注入心跳写/读路径；健康检查/fallback 粘滞/校准/预热状态机与 Stats 见 `docs/performance/performance_optimization_next_batch_plan.md` §7.10.4/§7.10.5/§7.12 与 §7.13）。
- 全局排队预算关闭时跳过原子记账；启用时正常释放走原子减、边界钳制才 CAS。发送预算条目记录本地/全局归属与 owner，释放不读取当前配置/当前 `WSServer`；下界不足不吞并发预留并计预算异常；`inFlight` 单槽配合 finalized/busy 防出队到在途窗口泄漏/双扣，Close/强关/panic 结算预算但不清零 payload；`ReportQueue`（`internal/clientstate`）固定 64 且关键关闭错误可挤出非关键项，相关计数见 `ClientStats.ReportQueueDropped`/`BudgetAnomalies`/`ForceSettledEntries` 与 `ServerStats.BudgetAnomalies`/`ForceSettledEntries`。慢消费者相关字段与默认值不变。
- `Server.StopClientConcurrency`（默认 16）可配置，`Server.StopAdaptiveConcurrency`（默认 false）在未显式配置并发时启用 `clamp(GOMAXPROCS*4,16,64)`，`Server.Stats()` 新增心跳与 Stop 耗时/剩余指标；第一批低风险已实现 Stop 阶段 0：`StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`、私有 `closingEntry`（queued/running/done/startedAt，worker 退出后删除）及 `ClosingClientsRunning`/`ClosingClientsQueued`，并在 `Stop(ctx)` 状态机前检查全部已登记任务池租约的活跃任务令牌（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不启动 goroutine/不计数）；默认 Stop/Close 行为不变。`OnClosed` 在 sync 默认模式下仍同步执行；async opt-in 由 `StopNotifyMode` 启用有界异步通知/两阶段等待（用户回调必须非阻塞、快速返回，回调内阻塞由使用方负责，框架不承诺强制终止）。
- `ws.Map` 公开 `SnapshotInto`/`RangeInto`（使用导出 `MapEntry`、复用前清理 `buf[:len(buf)]`、要求原样传回上次返回切片、nil Map 同样清理）与 `CompareAndDelete`（值比较无回调、不可比较返回 false）；`Map.Range` 默认路径内部通过所属 Map 的有界 `sync.Pool` 复用快照缓冲（容量上限 `16384`，超限清理丢弃、回调 panic 不归还由 GC 回收），无新增配置开关、公开 API/行为/并发/重入语义不变，可独立回滚为 `SnapshotInto(nil)` 分配实现；新增 opt-in 公共 `ws.MapBuffer[K,V]`/`ws.NewMapBuffer` 复用 `SnapshotInto` 快照/`RangeInto` 迭代缓冲（返回视图只在下一次 Snapshot/Range/Clear 前有效、单 owner 非并发安全、`Clear` 清零完整 cap；MapBuffer 仍为显式 opt-in API）。空间广播复用成员快照缓冲（每空间最多 4 槽位、归还清零完整 cap、单缓冲容量上限 `maxMemberBufCap=16384` 超限清理丢弃）、内部关键路径在相应锁下本地捕获成员/空间表 Map 指针避免 TOCTOU（对外经 `GetClients()`/`GetSpaces()` 访问）、无 `RecheckAuthOnSend` 时在单次锁域内合并状态/成员/预算/入队并精确复核，有回调时保持锁外回调+最终精确复核；逐收件人错误包装为 `*BroadcastRecipientError`（前 64 条样本 + 汇总错误 + 末尾 `ErrSpaceDeleted`，汇总/删除错误不包装）；旧同步广播仍为 O(n)；共享帧 `SharedPayloadSingleCharge` 物理单次计费默认开启（JSON 显式 `false` 或 `shared_payload_legacy_billing=true` 回退逻辑计费）（`frameBudget`/claim 位图/强关结算/Stats）与 opt-in 异步广播（`SpaceBroadcastAsyncEnabled`、有界 hub/shard worker/7b 有界认证执行器），默认关闭/旧行为不变。2026-12-27 补充：同步/异步广播阶段耗时与队列深度写入 `ServerStats.SpaceBroadcast*` 原子计数；`Server.SetSpaceBroadcastBatchSize(n)` 提供异步 worker 批处理 opt-in（默认 1 关闭、范围 1..64、要求异步广播已启用，仅改变 worker 一次取出任务粒度且保持任务/收件人 FIFO）；`prometheus` 包新增独立 opt-in 导出 `BroadcastMetricsText`/`WriteBroadcastMetrics` 与固定桶 `NewBroadcastLatencyHistograms`，不自动注册、不改变默认 `MetricsText`/`Handler` 输出；`CallbackMetricsText`/`WriteCallbackMetrics` 以同样方式导出 `ServerStats.Callback*`（active/residual/timeouts/acquired/rejected）。
- `connect` 的 `WebSocketClientServer.CloseConcurrency`（默认 16）支持 Stop 有界并发、内部指针索引 O(1) 定位（swap-remove 后顺序不保证）、心跳帧预计算与发送分配优化；`ReconnectClient` 普通通知固定 256 ring O(1) 淘汰、终态通知独立有界槽位（`ReconnectConfig.TerminalNotifyQueueSize` 默认 64，1..4096）、每会话建连前预留终态槽、槽满锁外背压/`ErrReconnectNotifyFull`、暴露 `TerminalNotifyBackpressureCount()`，不合并不同会话 `OnClose`；`ClientConnect` 默认仍为同步写，新增 opt-in `ClientConfig.SendQueue` 有界异步发送队列（默认关闭、预分配 ring、单写 worker、AUTH 队首屏障、心跳单 pending 插入、写错误致命关闭、关闭排空受 `CloseDrainTimeout`/ctx 约束、重连每会话独立队列）；第一批低风险已完成前置修复：锁内 ctx 方法移出、每会话有界错误通知（16 槽环形、单 notifier、队列满淘汰最旧并递增公开 `AsyncErrorDroppedCount()`（可查询），慢 `OnError` 不阻塞 worker/Close，错误仍经 `OnError`/Close 结果/`closeReason` 可见，新增公开 `AsyncErrorDroppedCount()`；未新增 Stats 结构）、`asyncCloseSession` 有界等待（强制关闭后 50–250ms 宽限，未退出则由收尾协程等待 worker 退出后完成 `finishClose`/`closeDone`，重试收敛）及 async send/close/error-notify benchmark；Phase 2 已实现 `FullPolicy=wait` 有界 FIFO 背压、`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`、`OnAsyncSendError` 聚合 `SendFailure` 去重派发与 `SendQueueStats()`，外部直持 `SendMutex`/直写 `Conn` 仍不兼容。
- `internal/pkg/pool` 准入/重试队列改为侵入式双向链表 FIFO（任意移除 O(1)），每次等待使用全新一次性 waiter/channel（取消 waiter/channel/timer free-list 复用），`stateCh` 条件广播使关闭/`TuneContext`/active 归零 O(1) 唤醒全部等待者，移除 drain 等待队列；`ctx.Done()/Err()` 锁外调用，任务 panic/logger panic 隔离且先释放名额再记日志；`taskWrapper` 继续复用。新增 opt-in `SubmitGuarded`/`RunGuarded` 与 checked API `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`（唯一任务令牌 + `ErrReleaseFromTask`/`ErrTuneFromTask`，任务内自调用立即返回错误；跨池/逃逸 ctx 按外部调用；旧 `Submit`/`SubmitContext`/`Run`/`Release`/`ReleaseTimeout`/`Tune` 已移除，不新增 `Stats`）；新增纯查询 `IsTaskContext(ctx)`（不改变状态/不关闭等待/不启 goroutine）并已在 `Server.Stop` 状态机前接入收敛版自调用检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不启动 goroutine/不计数；仅识别同池活跃 guarded ctx，包括派生 ctx；任务内经 `SubmitGuarded`/`RunGuarded` 收到的 ctx 被识别，任务内改用外部普通 ctx 调用 `Server.Stop` 仍依赖 `StopTimeout` 有界返回）。公开 API/错误/`Stats` 语义不变，默认仍为单池锁；另提供 opt-in `internal/pkg/pool.ShardedPool`（round-robin 多池路由、聚合 `ShardedStats`、跨分片 TaskGuard/关闭收敛，未接入 Server）。**基准取舍**：一次性等待对象使等待路径分配/延迟较第五轮复用方案上升，旧 `PoolSubmit`/`SlotHandoffWake` 低分配数字不再代表当前实现；当前代码 smoke 基线（Submit ~836ns/150B/2 alloc、SlotHandoffWake ~2.73µs/656B/9 alloc）见 `docs/performance/performance_optimization_next_batch_plan.md` §1.1，非正式门禁值（未新增本轮 benchstat 数值）。

首期安全加固已实施并提交（`23b1ca8`）：MapEntry/CompareAndDelete/快照清理约定、预算下界与在途结算、`ReportQueue` 有界与关键错误优先、心跳单飞/owner 清理、connect 终态通知有界槽与背压、Pool 一次性等待/`stateCh` 及 CI 门禁更新均已落地；字段私有化与访问器（`Space.Name/Clients/SpaceAuth/FatherSpace`、`Client.Spaces`、`Server.Spaces/Task`）已提交（`a62472f`）。第二批实现、第一批低风险实施与 Batch 3 实施均位于已提交于 `a1ca29e`：第二批为 Space 同步广播统一锁域校验/单播与广播收件人结构化错误、Pool TaskGuard/checked API（opt-in）、Connect opt-in `SendQueue` 异步发送（Phase 1 Reject 模式，默认关闭）；第一批低风险为 Gate 0 `internal/clock` 与 `round8_contract_test.go` 反射契约测试、connect 锁内 ctx 移出/有界错误通知/慢 OnError 不阻塞 worker 与 Close/有界关闭等待与宽限/重试及 async send/close benchmark、Pool `IsTaskContext`、`Server.Stop` guarded task ctx 前置自调用检测、Stop 阶段 0 指标与私有 `closingEntry`；Batch 3 已实施：#1 `SharedPayloadSingleCharge`/`frameBudget` 物理单次计费 opt-in 与预算 Stats；#3 Connect Phase 2（Wait/背压/SendContext/统一 notifier/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`）；#5 `internal/faultpoint`（生产热路径 hook 已接入）/`ws_faultinject`、goleakutil/CI 拆分、benchstat 基线与 PR allocs 门禁、契约测试扩展 pool/connect；#2 Stop 阶段 1/2（`closeOutcome`/终端槽/异步通知/`StopNotifyMode`/`StopAdaptiveConcurrency`/`drainCallbacks` 与阶段重试）；#6 心跳分桶时间轮索引（`HeartbeatScanMode`/`HeartbeatScanShards`、shadow/index/fallback/预热状态机）；#7a 空间无认证异步广播（`SpaceBroadcastAsync*`/`BroadcastTask`/有界 hub/worker/FIFO/Stats）；#7b 空间有界认证执行器（`SpaceBroadcastAuthWorkers`/`SpaceBroadcastAuthTimeoutSeconds`、`policyVersion`、bounded slots、`ErrSpaceBroadcastAuthCapacity`/`ErrWouldBlock`、Auth* Stats）。历史时点仍延后/未实施（2026-12-22 已全部解冻并按 `docs/design/unfrozen_plans_replan.md` 重新规划）：Server 任务提交辅助 API/`SetTask` 运行期池替换治理（历史冻结决策已解冻，改为 P2-1 规划新增 `SubmitTask/RunTask` 与换池/任务租约治理）、每 IP 限流/严格 TLS 默认/Origin 白名单（部署边界，见 `docs/design/scope_boundaries.md`）、统一 trace/Prometheus/通用日志采样（最小 Health API 已实现）、公共字段与导出锁私有化（原主版本候选，已解冻）；生产 `time.*` 仅按可测试逻辑切片替换（心跳/认证截止/读空闲/Pool 重试 timer/connect 重连退避已接入实例 clock，不批量替换真实 I/O/context 时间）；`SpaceManager` 单一数据源（原主版本候选，已解冻）。Map/Pool 分片已实施（`ws.NewShardedMap`/`ws.Map.ShardCount` 与 `internal/pkg/pool.ShardedPool`，均为 opt-in、默认路径不变）；状态归属 Phase 1a 已实施（`internal/clientstate.ReportQueue`）；2026-12-22 追加实施：`frameBudget.waitReadyWithAbort` 封装、`internal/budget.Claims` 纯 claim 位图、`internal/clientstate.CloseResult`、`internal/serverstate` `State`/`StopProgress`、根包成员删除 helper 收敛与 `MemberSnapshot`/`SnapshotMembers`/`SnapshotClients`/`SnapshotSpaces`、`Client.GetName`/`Client.Snapshot`/`Server.GetConfig`、框架无关 `Server.UpgradeHTTP`/`ServeHTTP`、`Server.Health`/`HealthHandler`、限频日志独立 `logNow` 注入（不污染业务 clock）、7b 跨 Space 独立性契约测试；提交 `920be12` 追加 `clientstate.Outbox`/`LocalBudget`、`protocol.EncodeFrame` 与认证读截止时钟边界修正，并修复 `budget.Claims` 溢出、`StopProgress` 越界、`ReportQueue` panic 兜底、限频窗口边界、`deleteClientOnly` 陈旧 token、`WSConfig.Clone` TLS 证书缓存深拷贝与 `HealthHandler` HEAD Content-Length 等缺陷。完整未实施/已解冻重规划/范围外项与代码证据见 `docs/performance/remaining_plans_status.md`；原冻结/暂缓/主版本项已于 2026-12-22 全部解冻，按 `docs/design/unfrozen_plans_replan.md` 的 P0–P8 整体重新规划（其中公开零拷贝/帧池亦已追加解冻并纳入 P6-2）。Batch 3 方案经 8 个专项子代理评审为“方向正确、需修改/分批后实施”，详见 `docs/performance/performance_optimization_next_batch_review.md` 与 `docs/performance/performance_optimization_next_batch_plan.md` §7/§7.10/§7.12（已冻结契约）。当前代码验证记录：全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .` 与 `git diff --check` 均通过（本地未新增/编造 benchmark 数值，新增 async/心跳/7a/7b benchmark 无历史对比数值，固定基线见 `testdata/bench/`）。

2026-12-23 B10–B15 实施摘要（详见 `docs/performance/remaining_plans_status.md` §1 与 `docs/design/v2_breaking_changes.md`、`docs/design/defaultization_evidence.md`、`docs/design/remaining_batches_blockers.md`）：B10 公共字段/锁与 live Map 兼容治理访问器与 v2 迁移清单；B11 协议 v1/v2 Codec 与版本协商/Legacy 解码、服务端自定义 `tls.Config` 与 opt-in `require_tls`、`malformed_frame_policy`（根包/connect）、`adapters/gin` 可选适配包；B12 公开所有权发送 `SendBytesOwned/SendTextOwned`（`PayloadLease` 恰好一次释放）、`server_clients_shards` 分片试点、回调无锁计数与 Space 版本 shadow 预检、P6 profile 记录；B13 默认化证据矩阵与默认关闭契约测试（未切换任何默认值，`LegacySelfCallDetection` 保持 false）；B14 完成 root Client/Space/Server（含异步广播）与 connect 同步/异步/重连全路径所有权 API、公开 `ws.FramePool` 与 `adapters/kratos`；B15 完成 `round9_stop_phase_test.go` 去 sleep/白盒状态注入并改为行为断言与集中 helper。该历史时点所有 opt-in 能力保持默认关闭；2026-12-24 已按 v2 主线目标切换 V2-5/V2-6 默认（`auto` 优先 v2/`strict`，保留显式 `v1`/`default`/`lenient` 回退），其余 opt-in 保持关闭。

2026-12-23 Round 2 首批执行（详见 `docs/design/remaining_batches_execution_plan_round2.md` 与 `docs/performance/remaining_plans_status.md` §1）：完成 B16a 前置 `OutboxQueue.Drain/CloseAndDrain`、B16b `internal/registry` owner/准入/token API 扩展、B16c `internal/lockgraph` 锁图工具与基线（CI 接入于 B23 完成）、B17a 多代任务池租约/旧池释放、B17b `internal/callbackcontrol` Sequencer/统计修复、B18a connect 重连 clock、B19a 基准补充、B20 `internal/spacemanager` 纯数据 API 扩展、B21 协议 v1/v2 互操作/fuzz 测试、B22 默认化契约测试断言补充。后续批次已完成根包接入、默认化评审与发布门禁（见下方 2026-12-24 收尾状态）；各变更包 100% 覆盖，全量测试通过。

2026-12-23 Round 2 第二批执行：B16b `internal/registry` 接入根包预留/注册/token/删除/Stop 准入并保留 live Map 兼容（根包/registry 100% 覆盖）；B16c `internal/serverstate.Metrics` 纯原子统计容器、lockgraph 基线刷新；B18b `log_sample_*` 配置字段与 `internal/logsample.NewLogger`/`KeepAttr` 包装工厂（默认关闭，README 配置表同步）；B17a/B17b 审阅修复（Sequencer.Close 中断共享 Gate 准入等待、Gate 锁外 ctx.Err、Stop 冻结补登记手工任务池/未登记池租约缓存）；B17b 根包 `OnHandshake`/入站消息回调控制接入（`callback_control_enabled` opt-in，默认零行为变化，新增 `ServerStats.Callback*`）；B18b connect 侧 `ClientConfig.LogSample*` 采样包装与关键关闭/重连日志保留及 trace 属性；B21 `internal/protocol.DetectCodec` 首帧识别 helper 与 `protocol_version`/`map_legacy_type7_to_sys` 配置前置；B23 CI 增加 lockgraph 基线与 diff 检查；根包 B18b `LogSample*` 单次包装/关键日志保留/trace 属性、B19b `Options.LockSampleEnabled` 锁采样、B20 S0 只读快照访问器与 B22 默认化证据文档同步已完成；根包 `OnHandshake` 超时/拒绝中止升级（504/503）与入站回调错误上报已修复；上述批次的后续待做项（Outbox/OutboxQueue 单一 owner、Phase 2b、SpaceManager S1/S2、协议 v2 根包/connect 接入、B21b/B21c、B22 评审与 B23 发布门禁）已在 2026-12-24 收尾完成（见下）。

2026-12-24 Round 2 收尾（B16–B23 最终状态，基线 `572fdbd` 已提交并推送；全量测试/契约/`gofmt`/`vet`/`git diff --check`/`releasecheck`/lockgraph 均通过）：
- **B16（历史时点；后续锁域/API 见 2027-01-01 工作树）**：完成 OutboxQueue 根包单一 owner 替换与测试 helper 全量迁移、Phase 2b `Lifecycle/StopState/StopProgress/Metrics`/callbackcontrol/registry 根包接入、lockgraph 工具与 CI、owner 抽取（`internal/broadcaststate.Hub`、`clientstate.ConnState/Identity`、`serverstate.Metrics`）与 Server/Client/Space 锁/字段私有化/兼容访问器/集中 helper；`ServerMutex` 当时拆锁为 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容；2027-01-01 工作树已移除 `callbackCfgMu`），锁序与 `server_lock_split_test.go` 测试完成；当时 lockgraph 基线 `100 节点 / 56 边 / 157 未解析`（历史；当前工作树 `119 节点 / 103 边 / 203 未解析`）。
- **B17**：全部完成（多代任务池租约/旧池恰好一次释放/`TaskContextPool`、回调控制 opt-in 根包接入、`OnHandshake` 超时/拒绝中止升级 504/503）。
- **B18**：全部完成（connect/root 日志采样与 trace 属性、`internal/lograte` 限频迁移、`prometheus.Histogram` 独立 opt-in 包；默认关闭零包装/现有导出文本不变）。
- **B19**：全部完成（基准、shadow 观测证据 `p6_profiling.md` §7、Pool 锁采样 opt-in、TLS 热更新 opt-in；shadow 预检短路保持未启用并文档化理由）。
- **B20**：全部完成（SpaceManager 单一数据源/移除双写与包级 `spaceRelationMu`、live Map 与 `SetClients/SetSpaces` 收紧、根包/connect 字段与锁私有化、`connect.SetOn*`/访问器迁移；`SpaceManagerMode` 默认 `manager`，`off`/`shadow` 仅诊断）。
- **B22**：完成证据矩阵、B19a/B22 本地基准、固定环境 `-count=5` 基准/5 组 pprof/shadow 重复观测（`b22-final-2026-12-24-*`、`b19b-shadow-2026-12-24-*`、`profiles/MANIFEST.txt`）、回滚演练、`Map.Range` 默认路径内部有界缓冲复用优化（默认启用、可独立回滚；公开 `MapBuffer` 仍 opt-in）与逐项评审：V2-5/V2-6 默认已切换，其余 opt-in 保持关闭。
- **B23**：完成 NOTICE 最终定稿（`internal/pkg/pool`/`internal/pkg/idgen` 无公开上游可追溯，按本地项目代码处理，不声称特定上游提交/tag/checksum，保留 MIT/版权文本与归档说明，非阻塞）、P8-1 错误常量治理、P8-2 非根包测试治理、CI `fetch-depth: 0`/提交范围 diff 检查、`scripts/releasecheck`、`release.yml`、`faultinject-stress`、`CHANGELOG.md`/v2 兼容矩阵/README 门禁与索引同步；`CHANGELOG.md`（v2.0.0，2026-12-24 定稿）与 `docs/design/v2_breaking_changes.md`（v2 迁移/回滚矩阵）已同步。
- **真实残余/范围外（2027-01-01 工作树实施已随 v2.3.0 发布，基于 HEAD `e24faca`；lockgraph 当前基线 119 节点 / 103 边 / 203 未解析（历史顺序：80/42/143（tag 时点）→97/53/157→98/54/157→100/56/157→107/59/158→119/103/203））**：**2027-01-01 用户授权实施（已随 v2.3.0 发布，不构成外部签核/测量）**：PF-01 `internal/spacemanager` 32 分片（`Manager.mu` 协调跨空间/反向索引/父子关系，`spaceShard.mu` 读路径）+ `CheckMembers` 批量复核 + `space_adapter.go`/`space.go` 广播批量复核与版本回退精确路径（新增 pf01 测试）；PF-02 `heartbeat_scan_mode` 空值默认归一化为 `index`（显式 `legacy`/`shadow` 仍可用，回退配置显式设 `legacy`），心跳 compat add/remove 不可变快照 + token 耗尽重建 journal/锁外 build/写锁 swap（新增测试）；PF-02 完整 Option C 已实施：`heartbeat_index.go` 新增独立 `heartbeatCompatMu` + compat 不可变 COW 快照、`heartbeatPublished` 原子快照成对发布 idx/compat/generation/epoch，token 耗尽/rebuild/journal/rearm/drop/fallback 保留（新增 `heartbeat_index_split_publication_test.go`）；PF-03/11 connect opt-in `WriteEngineMode=single_writer` 单写引擎、`WritePool`/`NewSharedWritePool`、`TimerScheduler`/`NewTimerScheduler`、`ClientsRegistryMode=rcu` 16 分片 RCU 客户端集合（`AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，公开 `Clients` 兼容投影）与 `ReconnectConfig.Outbox` 有界断线 outbox（默认 legacy/同步语义保持）；PF-03/11 后续新增 connect opt-in `AuthGateMode`（`legacy_compat`/`unified_gate`）、`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）、`CloseOwnerIndexMode=owner_token`（token/epoch 索引与陈旧清理）、`ReconnectSupervisorMode=supervisor`（会话代际屏蔽迟到回调 + 集中定时器重连接入），修复 RCU `AddClient`/公开投影冲突（默认仍 legacy/同步/opt-in）；PF-04 全局预算计数 16 分片 + 64KiB 批量 credit（精确 limit/守恒/异常语义），`shared_payload_single_charge` 默认 true（JSON 显式 false 或 Go `SharedPayloadLegacyBilling=true` 回退旧计费）；PF-05 `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片（显式 JSON 0 或 1 / `NewShardedMap(0/1)` 回退单分片），`internal/registry` `mu -> tokensMu -> resMu` 多锁域与 `TokenInUse` 读快路径；PF-07 auth 队列/结果收敛聚合/最小堆超时轮优化（默认 async 广播仍 false）；PF-08 `writer_pool` 启用时默认新快慢队列/优先级/老化/慢写驱逐策略（保留内部 `legacyPolicy` 旧路径回退），`writer_pool_enabled` 默认仍 false；PF-09/10 `internal/protocol` 新增 `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`，FramePool 来源跟踪/防重复 Put，`internal/logsample` 16 分片锁，新增基准/测试（默认 API 自动接入未启用）；PF-12 移除/私有化 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter` 为唯一路径（全仓 Go 引用已迁移），`on_connect_combined_quota` 默认开启（JSON false 或 Go `OnConnectCombinedQuotaLegacy=true` 回退旧分开检查），`client_error_report_mode` 默认 sync（显式 async 复用服务端有界错误队列）。根包新增 `write_engine.go`（P2 能力矩阵 + `writeDrainRequest`/`drainWriteQueue`/`writeQueuedItem`/`reportWriteFailure`/`discardQueuedMessage`/`convergeWriterExit`/`ensureWriterStarted` 统一 legacy/per-conn 与 writer_pool 排空/结算/关闭/lease/错误核心，`writer_pool_enabled` 默认仍 false；新增 `write_engine_p2_test.go`/`write_engine_p2_faultinject_test.go`）；Round6 A1–A7 收敛：A1 新增 `docs/design/architecture_single_track_decision_2027-01-01.md`；A2 协议协商状态机下沉 `internal/protocol/negotiation.go` 共享 + `internal/config.ValidateProtocolConfig` 校验收敛，修复 connect `protocolErr`/畸形帧阈值/错误码与根包不一致（`connect/client.go`/`connect/protocol.go` 等已接入）；A3 根包测试注入字段收敛为 `serverHooks`/`clientHooks`/`spaceHooks` 结构/访问器；A4 删除 `registrationTokenSeq`、`registryEpoch` 改 `registry.Epoch()`/`legacyRegistryEpoch`、`pendingConns` 改 `registry.Pending()`/`legacyPendingConns`、`stopRunning/stopDone/stopErr` 生产收敛到 `stopState`（测试兼容 `stopCompat` 保留）、`state/lifecycle` 共享原子存储、公开 Client 身份字段只读同步点；A5 `space_adapter.go` 删除 5 张重复表（仅保留 spaces/合并 index/memberClients 并写失效规则）、未注册空间不再走全局 `unreg.relMu`、`internal/spacemanager/shadow_diff.go` 等测试专用代码移至 `_test.go`；A6 lockgraph 扫描器增强（别名/闭包/helper 固定点摘要、Map/MapBuffer/原子摘要表、may-held 边与 unresolved、豁免 reason/owner/deadline、新增 unresolved 默认失败、趋势）且 releasecheck 校验权威文档 lockgraph 数字；A7 新增 `state_ownership_external_test.go` 公共契约测试；PRF-6c 模板补 §4.6 生产/预发长期 shadow 与灰度清单/指标/判定/回滚/归档（外部项仍 NOT EXECUTED）。**本地验证声明（原始日志未归档，不构成外部签核）**：gofmt/go build/go vet 通过；全量 `go test -count=1 ./...`、`go test -race -shuffle=on ./...`、`go test -tags ws_faultinject -race ./...` 全部通过；lockgraph `-check` 通过 119/103/203。**仍未实施/未启用/待评审**：PF-09/10 框架默认 API 自动接入 FramePool/默认 DecodeFrame view（保持显式 opt-in/安全拷贝边界）；connect 新能力默认仍 legacy/同步（默认不开启单写/共享写池/RCU/outbox/新增模式）；`writer_pool_enabled`/`space_broadcast_async_enabled`/`log_sample_enabled`/`callback_control_enabled`/`stop_notify_mode`/SendQueue/默认 Prometheus 扩展导出仍关闭/opt-in；P4 旧路径删除按提案判据未执行；外部独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产长期 shadow/灰度/正式独立评审签字仍 NOT EXECUTED（生产 shadow 模板已补但未执行，`docs/performance/prf6c_signoff_template_2026-12-31.md` 保持待签核）；NOTICE 仅归档说明（非阻塞）；范围外四项（严格 `wss` 默认、AUTH ACK/会话恢复、每 IP 限流、Origin 白名单）按业务/网关边界关闭。**历史注记**：原 P1-2 尾延迟目标（10k p99≤20ms、20k≤100ms）已于 2026-12-29 撤销并按 N100 4 核基线重设（Tier A/C，见 `docs/performance/slo_decision_2026-12-29.md`）；`ubuntu-latest` benchstat 基线已由 `.github/workflows/bench-baseline.yml` 生成（`testdata/bench/1.27.5-linux-amd64-wsx.txt`）；`release.yml` 远端实跑通过（run `52514471246` 5/5 success，仅覆盖历史提交 `8d12b24`，不代表当前工作树）；版本记录为 v2.1.0（2026-12-28，历史记录、无正式 tag，签核见 `docs/design/release_signoff_v2.1.0.md`）、正式 tag v2.2.0（`9f0767d`, 2026-12-30）与 v2.2.1（`f097286`, 2026-12-30），无 v2.0.0/v2.1.0 正式 tag（`release_signoff_v2.0.0.md` 缺口已由 v2.1.0 记录及后续版本取代）。本地验证与证据边界见 `docs/design/evidence_boundaries_2026-12-29.md`。配置新字段（`space_manager_mode`、`unauth_control_frame_policy`、`tls_reload_interval_seconds`、`protocol_version`、`map_legacy_type7_to_sys`、`malformed_frame_policy`、`log_sample_*`、`callback_*`、`shared_payload_single_charge`/`shared_payload_legacy_billing`、`on_connect_combined_quota`/`on_connect_combined_quota_legacy`、`server_clients_shards`、`client_error_report_mode`）均已列入上方配置表并通过 README 契约测试。

2026-12-23 首批实施切片（P0–P8 重规划；详见 `docs/performance/remaining_plans_status.md` §1）：Pool 旧 API 自调用检测 opt-in（`Options.LegacySelfCallDetection` 默认 false，开启时 GID 检测；默认 `BenchmarkPoolSubmit` 保持 ~921ns）、`internal/clock` 新增 `Ticker`/`AfterFunc`（Real/Fake 确定性实现）、`internal/traceparent` W3C v00 解析/格式化、`internal/clientstate.PayloadLease` 所有权状态机基础、`connect.ClientConfig.HandshakeHeader`/`TLSClientConfig`（拨号克隆/优先级/Reconnect 深拷贝）、Map 分片矩阵/GC 回收断言/扩展基准测试；受影响包 100% 覆盖、全量 `go test ./...`/`go vet` 通过。

2026-12-23 第二批实施切片：`Server.SubmitTask`/`RunTask` 与带状态校验的 `SetTaskChecked`（仅 Start 前允许，任务 ctx 携带 TaskGuard 并支持 Stop 自调用检测）；`internal/pkg/pool.Options.Clock` 注入并替换重试 timer（`clock.Fake` 确定性测试）；`connect.ClientConfig.RequireTLS`（opt-in 强制 wss 校验）；`internal/logsample` 通用 `slog.Handler` 采样（Error+ 永不丢弃、可选 AlwaysKeep、有界 key 状态）；`internal/framepool` 有界帧/buffer 池基础（ownership/writer-done 约束、ClearOnPut、上限与统计）。

2026-12-23 第三批实施切片：入站 upgrade `Traceparent` 解析并写入 `Client.TraceID/SpanID/TraceFlags` 与 `ClientSnapshot`（各 HTTP 适配/标准库入口共用；无效头静默忽略）；新增 `prometheus` opt-in 文本导出包（`StatsSource`/`Handler`/`WriteMetrics`/`MetricsText`，`ws_server_` 指标）；`ShardedPool` 倾斜/并行/Release 基准补全；`internal/framepool` 复用/分配基准与 `PayloadLease` 释放后归还集成测试。

2026-12-23 第四批实施切片：新增 `Server.OnEventMessage`/`ClientConnect.OnEventMessage` 完整 `EventMessage`（含 `MessageID`）回调（设置后替代旧 EventMessage 回调/事件表，未设置保持原行为）；`prometheus` 新增 `ClientStats` 导出（`ClientStatsSource`/`ClientHandler`/`WriteClientMetrics`/`ClientMetricsText`，`ws_client_` 指标）；`pool.Options.ExtendedMetrics` opt-in 扩展指标（Admit/Retry 等待次数/耗时/最大耗时、取消/超时/关闭原因计数、`SelfCallDetected`，`ShardedStats` 聚合；默认关闭保持热路径）。

2026-12-23 第五批实施切片：兼容任务池按需惰性创建（`NewServer` 不预建池、`GetTask`/`SubmitTask`/`RunTask` 惰性创建、Stop 仅释放已创建池；显式 `SetTask` 覆盖/清空语义保留）；connect 新增 `ClientConfig.Traceparent` 出站 W3C traceparent 校验/握手与重连传播及 `ClientConnect.TraceID/SpanID/TraceFlags` 访问器（`connect/traceparent.go`）；新增纯数据 `internal/spacemanager` 成员/父子关系基础管理器（无根包依赖，尚未接入 root）。

2026-12-23 第六批实施切片：新增 `Server.CallbackContext` 回调作用域令牌（子 goroutine 携带派生 ctx 调用 `Stop` 返回 `ErrStopFromCallback`，回调返回后失效、跨 Server/外部不命中）；`connect.ClientConnect` 新增 `ClientConnectSnapshot`/`Snapshot`/`GetName`/`GetStatus`/`IsAuthenticated` 只读访问器；`internal/protocol` 新增 opt-in v1 `Codec` 接口/`CodecV1`（wire 不变、黄金帧/独立 payload/边界校验/基准）；`internal/pkg/concurrentmap` 新增 `MapBuffer` 复用快照/迭代缓冲（`Snapshot`/`Range`/`Clear`/`Len`/`Cap`，0 alloc Range 基准；未接入 root 公共 API）。

2026-12-23 第七批实施切片：新增 `Client.RemoteIP/RealRemoteIP/RemotePort/RealRemotePort/RemoteHostPort` 规范化访问器与 `Server.EndpointForRequest`（请求感知 TLS/可信代理 scheme）；根包公开 `MapBuffer`/`NewMapBuffer` 复用快照 API；`internal/traceparent` 新增 `NewRandom`/`TraceContext.Child`（crypto/rand 非零 ID、可注入 Reader 测试）；移除 `EnableTextCustom` 配置字段（严格 JSON 拒绝旧键，README/example 配置同步，迁移需删除该键）。

使用建议：
1. 合理设置 `send_queue_size` 与 `max_queued_bytes`，避免慢消费者占用过多内存。
2. 根据实际连接数/容量调整已有 `max_connections`（默认 10000，含 pending 预留并升级前原子配额校验）、`max_message_size` 与 `idle_timeout`；2027-01-01 工作树实施（未提交，用户授权默认化）后默认 `heartbeat_scan_mode=index`、`server_clients_shards=16`、`ws.NewMap` 默认 16 分片、`shared_payload_single_charge=true`、`on_connect_combined_quota=true`，旧行为可用显式配置回退（`heartbeat_scan_mode=legacy`、JSON `server_clients_shards=0`/Go 1、`NewShardedMap(0/1)`、JSON `shared_payload_single_charge=false`/Go `SharedPayloadLegacyBilling=true`、JSON `on_connect_combined_quota=false`/Go `OnConnectCombinedQuotaLegacy=true`）；writer 池/异步广播等仍默认关闭，默认切换需按固定环境 benchstat、生产 shadow 与正式评审补齐证据（外部签核仍待执行）。
3. 所有用户回调必须非阻塞并快速返回（回调内阻塞/耗时/死锁由使用方负责，框架不承诺强制终止）；耗时消息处理建议在独立 goroutine/业务队列中执行，避免阻塞读协程。
4. 生产环境可直接配置 `tls_cert_file`/`tls_key_file` 启用内置 TLS（`wss://`），或通过反向代理/负载均衡终止 TLS 并配置 `trust_proxy`/`trusted_proxies`。
5. 大房间广播仍在调用方 goroutine 同步遍历成员；对延迟敏感场景请控制单次广播规模或在业务侧拆分广播/限流。

## 贡献

欢迎提交问题和 Pull Request！

## 许可证

MIT License，详见 [`LICENSE`](LICENSE)。
