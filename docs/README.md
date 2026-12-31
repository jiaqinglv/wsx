# 项目文件目录索引

> **当前快照（2026-12-27 后续；基于 `8cc6530` + B 架构优化与 loadtest 相位修正未提交改动，历史代码基线 `572fdbd`/第五轮 F1–F9 修复、v2.0.0 发版定稿（`CHANGELOG.md` 2026-12-24）；当前发布版本 **v2.1.0（2026-12-28）**）**：Round 2 B16–B23 已全部实现并提交推送；第五轮设计问题已按 F1–F9 修复（见 [`design/design_issues_report_round5.md`](design/design_issues_report_round5.md) 顶部状态）；lockgraph `-check` OK（97 节点 / 53 边 / 157 未解析，`unresolved` 为跨函数/泛型调用保守标记）、`releasecheck` OK；协议 v2 默认 `protocol_version="auto"`（优先 v2，8 字节头）、畸形帧默认 `malformed_frame_policy="strict"`、未认证控制帧默认 `""`/reject（1045）、`space_manager_mode` 默认 `manager`；`Map.Range` 默认内部有界缓冲复用（公开 `MapBuffer` 仍 opt-in），其余 opt-in 能力保持默认关闭。2026-12-27 已实施：日志采样并发配额修复、`TestCov100RemainingRootEdges` 死锁修复、`connect` 脱敏安全解包、P1-2 广播观测/opt-in 批处理与热路径优化（space/space_async/client 基准量化改善）、P1-3 独立进程观测与容量文档 + 10k/20k/50k 复测 + connect 正常上下文（含可取消/超时/signal）每连接 goroutine 3→2（AfterFunc）、P1-1 security-scale 10k 自动验证 + `loadtest -dial-rate` + 服务端 `max_concurrent_upgrades` 升级准入（默认 0 不限，超限 503+Retry-After）、P2-1 nightly loadtest smoke 门禁、P2-2 发布就绪评估、**性能配置 50k 上限评估（独立进程 100→50,000 全部通过）**、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，`testdata/bench/profiles/MANIFEST.txt` 2026-12-27 段）。**仍未实施/未闭环**：P1-2 目标评审已完成（`docs/performance/p1_2_target_review_2026-12-27.md`）：原数值目标仍未通过，已拆分为 Server fanout SLO（架构待办）与端到端交付 SLO（独立 driver/目标硬件复核）；迁移说明/回滚复核与正式评审；生产长期 shadow；`ubuntu-latest` 正式 benchstat 基线；mTLS/SNI 部署侧长稳观测；正式 release signoff（缺 `release_signoff_v2.0.0.md`）；`Server.Task`/`LegacySelfCallDetection` 已评估为保持现状/无行为字段；范围外四项不变。详见 [`design/remaining_batches_blockers.md`](design/remaining_batches_blockers.md)、[`design/post_v2_release_readiness_2026-12-27.md`](design/post_v2_release_readiness_2026-12-27.md)、[`performance/next_optimization_plan_2026-12-24.md`](performance/next_optimization_plan_2026-12-24.md)、[`performance/remaining_plans_status.md`](performance/remaining_plans_status.md)、[`performance/performance_config_50k_upper_bound_2026-12-27.md`](performance/performance_config_50k_upper_bound_2026-12-27.md) 与 [`../CHANGELOG.md`](../CHANGELOG.md)。

本项目是 Go WebSocket 服务端与客户端库（module `github.com/jiaqinglv/wsx`），核心根包为 `ws`，客户端库位于 `connect`，内部实现位于 `internal`，示例位于 `example`，集成测试位于 `test`。

## 顶层目录

| 路径 | 说明 |
|---|---|
| [`README.md`](../README.md) | 项目主文档：配置、API、错误模型、安全默认、测试与 CI 门禁 |
| [`release_signoff_v2.1.0.md`](design/release_signoff_v2.1.0.md) | v2.1.0 发布签核记录（2026-12-27 直接发布授权、本地门禁结果与已知残余/豁免清单；§5 追加生产前灰度/长稳本地验证进展，指向 `release_signoff_preprod_gray_soak_2026-12-28.md`；不伪造外部环境签核） |
| [`CHANGELOG.md`](../CHANGELOG.md) | 变更日志（当前正式版本 `v2.1.0`（2026-12-27）；`Unreleased` 用于后续版本；Breaking/Added/Fixed/迁移回滚/门禁摘要；B16–B23 与第五轮 F1–F9 修复摘要已同步） |
| `LICENSE` / `NOTICE` | 许可证与第三方来源/修改声明（NOTICE 已定稿：`internal/pkg/pool`/`internal/pkg/idgen` 按本地项目代码，上游来源无法核实，保留 MIT/版权文本与归档说明） |
| `go.mod` / `go.sum` | Go 模块与依赖锁定（Go 1.27.5） |
| `.github/workflows/` | CI（`ci.yml`、nightly 基准/泄漏门禁 `nightly.yml`、发布标签/手动门禁 `release.yml`） |
| `docs/` | 设计审查报告、重构方案与性能优化文档（见文末文档目录） |
| `scripts/` | 维护脚本：`lockgraph/main.go`（锁节点/锁边基线生成与 `-check` 校验，当前 97 节点/53 边/157 未解析；未解析为跨函数/泛型调用保守标记）、`releasecheck/main.go`（只读离线发布文档/契约/静态门禁，支持 `-base <sha>`）、`loadtest/main.go`（安全/性能配置 load/ramp 压测工具，支持 `-role all\|server\|client` 独立进程观测，详见 `scripts/loadtest/README.md`）；`.github/scripts/check_loadtest.py` 为 nightly loadtest smoke 阈值校验器 |
| `connect/` | WebSocket 客户端库（连接、重连、事件、可选异步发送队列；字段/锁已私有化，`SetOn*`/访问器迁移；脱敏错误 `Unwrap` 返回不可继续解包的脱敏代理） |
| `prometheus/` | 可选独立 Prometheus 文本导出包（无第三方依赖；Server `StatsSource`/`Handler`/`WriteMetrics`/`MetricsText` + Client `ClientStatsSource`/`ClientHandler`/`WriteClientMetrics`/`ClientMetricsText` + 独立固定桶 `Histogram` + 独立 opt-in `BroadcastMetricsText`/`WriteBroadcastMetrics`/`NewBroadcastLatencyHistograms`；`prometheus/metricsadmin/` 提供配置化独立内部 `/metrics` HTTP 服务（mTLS/Basic Auth、GET/HEAD/405、WriterPool 指标合并，`LoadConfig`/`Start`/`Shutdown`/`Err`，100% 覆盖测试）；均未自动注册、不改变默认导出文本） |
| `internal/` | 内部包：协议、配置、错误模型、心跳/Stop/广播辅助、时钟、故障注入、泄漏检测、状态容器、并发 Map、任务池与 ID 生成 |
| `example/` | 可运行示例：基础服务端、连接、重连与空间广播；说明见 [`../example/README.md`](../example/README.md) |
| `test/` | 黑盒集成/协议测试与浏览器协议测试页（`test/index.html`） |
| `testdata/` | 固定基准基线与 B19/B22 本地证据（`testdata/bench/b22-final-*`、`b19b-shadow-*`、`b22-maprange-*`、`b22-local-*` 与 `profiles/MANIFEST.txt` 5 组 pprof sha256 清单） |

## 根包源码（`package ws`）

| 文件 | 职责 |
|---|---|
| `server.go` | `Server` 生命周期（构造/Start/Stop）、Upgrade 升级握手、客户端注册表、空间注册表、配置/统计接口 |
| `client.go` | `Client` 状态、认证、读写类方法、有界发送队列、写超时/排队预算、关闭与回调协调 |
| `space.go` | `Space` 成员关系、父子空间约束、单播/同步广播、成员快照与错误聚合 |
| `space_async.go` | opt-in 空间异步广播（有界 hub/coordinator/shard worker、广播任务与结果、阶段观测统计与 `SetSpaceBroadcastBatchSize` 批处理 opt-in；配置归一化/分片 hash/context 辅助在 `internal/broadcast`） |
| `space_async_auth.go` | 异步广播的有界认证执行器（固定槽位、超时 fail-closed、策略版本绑定） |
| `space_adapter.go` | B20 S2 SpaceManager 命名空间/实例适配器：单一权威 Manager、指针解析表、诊断/shadow 统计与 `relMu` 关系事务锁 |
| `protocol_codec.go` | 根包每连接协议版本锁定与 v1/v2 codec 接入（`auto` 首帧锁定、混用拒绝、广播分组/校验、Legacy 类型 7 开关） |
| `callback_control.go` | opt-in 回调边界控制（`OnHandshake`/入站回调共享 `Controller` 超时/有界并发/统计，per-client `Sequencer` 顺序/背压，默认关闭） |
| `logsample.go` | 根包日志采样单次包装与 trace 上下文 `KeepAttr` 辅助（默认关闭同指针零包装） |
| `heartbeat_index.go` | opt-in 心跳分桶时间轮索引（legacy/shadow/index、健康检查、回退与重建；纯配置/数学辅助在 `internal/heartbeat`） |
| `stop_notify.go` | Stop 异步通知队列、终端槽预准入、关闭结果聚合与阶段协调（配置归一化/槽位等待辅助在 `internal/stopnotify`） |
| `http.go` | 框架无关 HTTP 入口：`Server.UpgradeHTTP`、`Server.ServeHTTP` |
| `health.go` | 最小健康检查：`ServerHealth`、`Server.Health`、`HealthHandler` |
| `accessors.go` | 只读快照与访问器：`MemberSnapshot`、`SnapshotMembers/Clients/Spaces`、`ClientSnapshot`、`Client.GetName/Snapshot`、`Server.GetConfig`、`RemoteIP/Port/HostPort`、trace/身份等访问器 |
| `snapshots.go` | `SpaceSnapshot`/`ServerSnapshot` 等只读一致快照类型与 `Space.Snapshot`/`Server.Snapshot/SnapshotClients` |
| `callback_context.go` | `Server.CallbackContext(parent)` 回调作用域令牌，回调内派生子 goroutine 传 ctx 给 `Stop` 返回 `ErrStopFromCallback` |
| `governance.go` | 字段/锁/live Map 兼容治理访问器：`Client.GetHeartbeatTime/GetConnectTime/GetType/GetRemoteAddr`、`Space.RecheckAuthOnSend/MemberCount/HasClient/MembershipShadowMismatches`、`Server.SpaceNames/SpaceCount/HasSpace/ActiveCallbacks`；字段/锁私有化后的兼容读取面 |
| `tls_server.go` | 服务端自定义 `tls.Config`（`Server.SetTLSConfig`，启动前/深拷贝 ClientCAs/RootCAs/slices/map/Leaf/默认 TLS1.2）、opt-in `RequireTLS` 请求校验与 B21c opt-in 证书热更新（`ReloadTLSCert`/watcher/失败保旧）；mTLS/SNI 扩展矩阵测试见 `tls_mtls_sni_test.go` |
| `log_rate.go` | 限频日志独立时间注入 `logNow`/窗口判断辅助；B18c 起统一委托 `internal/lograte` 的 CAS 时间窗决策（不污染业务 clock） |
| `config.go` | `WSConfig` 类型与 `LoadConfig`/代理前缀解析的公开 API 别名/适配（实现位于 `internal/config`） |
| `error.go` | 统一错误模型、错误码/分类、哨兵错误与 `BroadcastRecipientError` 公开别名/适配（实现位于 `internal/apierror`） |
| `message.go` | 消息类型/帧编解码公共 API 别名与适配（实现位于 `internal/protocol`） |
| `event.go` | 事件消息公共类型与校验 API 别名/适配（实现位于 `internal/protocol`） |
| `router.go` | `BinaryRouter` 二进制消息路由与 `BindServer`（处理器表由 `internal/router` 提供） |
| `transport.go` | `Transport`/`HeaderCarrier` 公共 API 别名/适配（实现位于 `internal/transport`） |
| `safe.go` | 回调辅助函数包装（`internal/safecall`）及 `callbackScope`/`goroutineSet` 包装类型 |
| `map.go` | 公开并发安全泛型集合 `ws.Map`/`MapEntry`/`NewMap`/`NewShardedMap` 别名与适配（实现位于 `internal/pkg/concurrentmap`） |
| `owned_payload.go` | opt-in 所有权发送共享 payload 引用计数 `sharedPayloadOwner`、释放回调辅助与公开 `FramePool`/`FramePoolConfig`/`FramePoolStats`/`NewFramePool` 别名（实现位于 `internal/framepool`） |

### 根包测试文件分组（均为 `package ws` 白盒/契约/性能测试）

| 分组 | 文件 |
|---|---|
| 基础设计与历史轮次 | `design_test.go`、`support_design_test.go`、`phase1_test.go`、`round2_test.go`、`round3_core_test.go`、`round3_space_protocol_test.go`、`round4_core_test.go`、`round4_space_protocol_test.go`、`round6_root_safety_test.go`、`round7_field_privacy_test.go`、`round9_stop_phase_test.go`、`server_lock_split_test.go` |
| Client / Space 行为 | `client_design_test.go`、`space_design_test.go`、`space_round2_test.go`、`space_round6_test.go`、`space_round8_test.go` |
| 心跳 / Stop / 异步广播 | `heartbeat_index_test.go`、`heartbeat_index_more_test.go`、`heartbeat_index_remaining_test.go`、`space_async_test.go`、`space_async_auth_test.go`、`space_async_more_test.go`、`space_async_edge_test.go`、`space_async_cover_test.go`、`space_async_cover2_test.go`、`stop_notify_test.go`、`stop_notify_edge_test.go`、`stop_adaptive_concurrency_test.go`、`shared_frame_budget_test.go`、`faultpoint_hooks_test.go` |
| 覆盖率补齐 | `coverage_100_test.go`、`coverage_client_test.go`、`coverage_server_test.go`、`coverage_support_test.go`、`space_coverage_extra_test.go` |
| 契约 / 性能 / Fuzz / Map | `round5_perf_test.go`、`round8_contract_test.go`、`benchmark_test.go`、`space_perf_test.go`、`space_async_bench_test.go`、`fuzz_test.go`、`map_entry_external_test.go` |
| 所有权发送 | `owned_send_test.go`、`owned_send_space_test.go`、`owned_send_stress_test.go`、`owned_send_faultinject_test.go` |
| 清理回归 | `cleanup_regression_test.go`、`accessors_test.go`、`governance_test.go`、`http_health_test.go`、`log_rate_test.go`、`auth_clock_test.go`、`space_invariant_test.go`、`space_async_contract_add_test.go`、`task_submit_test.go`、`lazy_task_pool_test.go`、`traceparent_wire_test.go`、`event_message_callback_test.go`、`callback_context_test.go`、`remote_endpoint_test.go`、`map_buffer_external_test.go`、`close_outcome_root_test.go`、`b12_test.go`、`tls_server_test.go`、`defaultization_contract_test.go`、`error_constants_contract_test.go`、`root_logsample_test.go`、`root_lograte_migration_test.go`、`root_owner_coverage_test.go`、`client_state_test_helpers_test.go`、`stop_state_integration_test.go`、`protocol_v2_integration_test.go`、`protocol_default_e2e_test.go`、`unauth_control_policy_test.go`、`tls_reload_test.go`、`tls_mtls_sni_test.go`、`shadow_observation_test.go`、`defaultization_evidence_bench_test.go`、`space_manager_shadow_test.go` |

## `connect/` 客户端库

| 文件 | 职责 |
|---|---|
| `client.go` | `ClientConnect` 主动连接、认证、心跳、事件订阅、同步发送（字段/锁已私有化，回调可用 `SetOn*`） |
| `accessors.go` | `ClientConnectSnapshot`/只读访问器（`GetID/GetType/GetConnectTime/GetHeartbeatTime/IsConnected` 等） |
| `client_tls.go` | 客户端 `HandshakeHeader`/`TLSClientConfig`/`RequireTLS` 校验与拨号 TLS 配置组装 |
| `traceparent.go` | 客户端出站 `Traceparent` 校验/传播与 `ClientConnect.TraceID/SpanID/TraceFlags` 访问器 |
| `owned_send.go` | opt-in 所有权发送 `SendBytesOwned`/`SendTextOwned`（同步与 SendQueue 异步队列）及失败/关闭释放契约 |
| `clientServer.go` | `WebSocketClientServer` 客户端连接集合管理、Stop 并发关闭与索引 |
| `reconnect.go` | `ReconnectClient` 会话重连状态机、通知 ring/终态槽位与背压 |
| `async_send.go` | opt-in 有界异步发送队列、单写 worker、Wait/SendContext、错误通知与统计 |
| `protocol.go` | B21a 每连接协议版本锁定、v1/v2 codec 接入、`auto` 首帧锁定、混用拒绝与心跳帧缓存 |
| `lograte.go` | connect 限频日志封装，委托 `internal/lograte` 统一 CAS 时间窗决策 |
| `logsample.go` | connect 客户端 `LogSample*` 单次包装、`KeepAttr` 与 trace 属性辅助（默认关闭同指针零包装） |
| `safe.go` | URL/错误脱敏、panic 转换与回调安全辅助 |
| `*_test.go` | 生命周期/覆盖/设计测试、异步发送 Phase1/2 与加固测试、`benchmark_test.go`、`faultinject_test.go` |

## `internal/` 内部包

| 路径 | 说明 |
|---|---|
| `internal/clock/` | 实例级时间抽象 `Clock`/`Timer`/`Ticker`/`AfterFunc`/`Real`/`Fake` 等，用于确定性时间测试（Fake 无 goroutine、锁外执行回调） |
| `internal/faultpoint/` | 故障注入点；普通构建为空实现，`ws_faultinject` 构建启用 hook |
| `internal/goleakutil/` | `goleak` 封装与失败 pprof 输出 |
| `internal/pkg/idgen/` | 雪花 ID 与 UUID 生成（来源未核实，按本地项目代码维护；文件头与 NOTICE 已撤回 Kratos layout 上游归属） |
| `internal/pkg/pool/` | 基于 ants 的有界任务池：FIFO 准入/重试、TaskGuard/多代租约、`SubmitGuarded/RunGuarded`/checked API、Stats 与关闭收敛（B21b 已移除旧 Submit/Release/Tune API 与 GID 自调用检测，`LegacySelfCallDetection` 仅为 Deprecated 兼容字段）；含 opt-in `ShardedPool`（不接入 Server 默认路径）、`Options.Clock`、`Options.ExtendedMetrics`、`Options.LockSampleEnabled` 锁采样 opt-in（默认 false，仅 `Pool.mu`） |
| `internal/pkg/concurrentmap/` | 并发安全泛型 `Map`/`MapEntry` 实现（读写锁、快照复用、CompareAndDelete；`Map.Range` 默认路径内部有界 `sync.Pool` 缓冲复用（上限 16384，可独立回滚）；含 opt-in `NewShardedMap` 分片锁、全分片一致快照与原子计数；公开 `MapBuffer` opt-in 复用快照/迭代缓冲；根包公开 `MapBuffer` 别名；测试 `map_test.go`/`map_buffer_test.go`/`sharded_test.go`/`sharded_matrix_test.go`/`map_bench_test.go`/`sharded_bench_extra_test.go`） |
| `internal/protocol/` | 事件消息 JSON 解析/校验、帧编解码、认证消息解析与 `ClientType` 定义；含 `Codec`/`CodecV1`/`CodecV2`、版本协商 `NegotiateVersion`、`DetectCodec` 首帧识别与 Legacy 解码 `DecodeLegacyFrame`（B21a 根包/connect 已接入，V2-5/V2-6 默认 `protocol_version="auto"` 优先 v2 / `malformed_frame_policy="strict"`，显式 `v1`/`default`/`lenient` 回退保留；v1/v2 互操作矩阵与解码/降级 fuzz 测试） |
| `internal/safecall/` | panic 隔离回调执行、安全日志、goroutine ID 解析、预算下界扣减与 `FlightTracker` |
| `internal/transport/` | 自有 WebSocket `Transport` 接口、`HeaderCarrier` 与 `SetOperation` 实现（B21b 核心已去除 gin/Kratos 依赖，标准库 `ServeHTTP`/`UpgradeHTTP` 入口） |
| `internal/traceparent/` | W3C traceparent v00 严格解析/校验/格式化、`NewRandom`/`Child` 随机/子 span 生成；已接入入站 upgrade、connect 出站配置与 root/connect 日志 trace 属性 |
| `internal/apierror/` | 统一错误模型、错误类型/错误码/哨兵错误、广播收件人错误与分类 |
| `internal/config/` | `WSConfig` 默认值/校验/JSON 加载、TLS 证书缓存与可信代理前缀解析 |
| `internal/heartbeat/` | 心跳扫描配置派生/指纹、时间换算、整数安全运算与集合差辅助 |
| `internal/stopnotify/` | Stop/Close 异步通知配置归一化、槽位等待与 error 合并辅助 |
| `internal/broadcast/` | 空间异步广播配置归一化、客户端分片 hash 与 context 错误快照辅助 |
| `internal/router/` | 并发安全处理器注册表（BinaryRouter 存储层） |
| `internal/clientstate/` | 客户端内部状态容器：`ReportQueue`、`CloseResult`、`CloseOutcome`（根包关闭流）、`Outbox[M]`、`OutboxQueue[M]`（B16a 起为根包 `Client.sendCh` 单一 owner）、`LocalBudget`、`PayloadLease`；B20 新增 `ConnState`/`Identity` owner（连接/认证/心跳/名称/身份投影）并接入根包 Client |
| `internal/broadcaststate/` | B16c 空间异步广播 owner：`Hub`/`Task` 承载 coordinator、任务/活跃预算、停止、统计与认证槽位，根包 `space_async.go` 薄适配/调度并锁外回调整合 |
| `internal/logsample/` | 通用 `slog.Handler` 采样包装（按 level+message 窗口采样、Error+ 永不丢弃、AlwaysKeep、有界 key 状态；`NewLogger`/`KeepAttr`，root/connect 默认关闭零包装接入） |
| `internal/lograte/` | B18c 无锁/CAS 时间窗限频决策（`NowNano`/`AllowWindow`，epoch 归一化/时钟回拨/溢出/CAS 单胜）；根包 `log_rate.go`/connect `connect/lograte.go` 已迁移复用 |
| `internal/framepool/` | 有界帧/buffer 池（opt-in 配置上限、ClearOnPut、Get/Put/Stats）；通过根包 `ws.FramePool` 别名与所有权发送 `onRelease` 配合使用，默认安全拷贝路径不启用 |
| `internal/budget/` | 共享帧预算纯并发结构 `Claims`（紧凑 claim 位图/容量/释放，无 Server/锁耦合） |
| `internal/serverstate/` | 服务端纯状态容器：`State` 生命周期谓词、`Lifecycle` CAS 状态机（根包接入）、`StopState`/`StopProgress` 阶段/尝试/结果单一 owner、`Metrics` 纯原子全局预算/共享帧/强关/Stop 统计（已接入根包） |
| `internal/spacemanager/` | B20 S2 空间单一数据源管理器：成员/token/成员版本/墓碑/父子/客户端空间关系权威（`JoinAllocated`/`ReplaceMembers`/`ReplaceClientSpaces`/`Snapshot*`/`RenameSpaceIfEmpty`/`Validate`），经 `space_adapter.go` 接入根包 Space/Client/Server；含 shadow 观测/校验辅助 |
| `internal/registry/` | 纯客户端注册表基础（容量/pending 预留、owner token/epoch/`Owner`、`CompareAndDelete`、准入关闭/重开、token 重建、状态快照；已接入根包 Server 预留/注册/token/删除/Stop 准入） |
| `internal/lockgraph/` | 锁节点/锁边 AST 扫描与机械检查库（100% 覆盖）；命令 `scripts/lockgraph/main.go`，基线 `docs/design/lock_graph.json`（当前 97 节点/53 边/157 未解析——`unresolved` 为新增的跨函数/泛型调用保守标记，用于人工复核而非已解析锁边，`-check` 校验反向边/未登记项/未解析，已在 CI 与 release 门禁运行） |
| `internal/callbackcontrol/` | 回调执行控制原语：`Gate` 有界信号量、`Controller` 超时/残留/统计/panic 隔离、`Sequencer` 按连接 FIFO 有序链；B17b 已 opt-in 接入根包 `OnHandshake`/入站回调（默认关闭零行为变化） |

## `adapters/` 可选适配层

| 路径 | 说明 |
|---|---|
| `adapters/gin/` | gin 可选适配包：`Handler(s)`/`Register(engine, s)` 将升级入口委托给标准库 `Server.UpgradeHTTP`；B21b 起根包核心已无 gin 依赖，gin 仅由本适配包使用 |
| `adapters/kratos/` | Kratos 可选适配包：`Handler(s)` 返回标准库 `http.Handler`，`Register(server, s)`/`RegisterPath(server, path, s)` 通过 `Registrar` 接口（Kratos `*http.Server.Handle` 直接满足）注册升级路由；无新增 Kratos HTTP 依赖（根包核心无 Kratos 依赖） |

## `example/`、`test/` 与配置

| 路径 | 说明 |
|---|---|
| `example/basic/` | 基础服务端示例（加载 `example/config.json`） |
| `example/connect/` | 客户端主动连接与事件处理示例 |
| `example/reconnect/` | 自动重连客户端示例（动态 `AuthProvider`） |
| `example/space/` | 空间/房间广播示例 |
| `example/config.json` | 最小严格 JSON 配置示例 |
| `example/config.security.json` | 默认安全策略配置基线（严格认证/TLS/同源/协议/预算/回调与日志加固） |
| `example/config.performance.json` | 性能优化配置示例（心跳索引、客户端分片、异步广播、共享帧单次计费与队列调优） |
| `example/config.security-scale.json` | 安全大连接规模模板（严格安全基线 + index 心跳/客户端分片/auth_timeout=30s，同步广播、证书占位） |
| `example/README.md` | 示例运行说明与当前 API/限制补充 |
| `test/server_test.go` | 黑盒集成测试（认证、消息、心跳、空间等） |
| `test/security_scale_ramp_test.go` | 安全规模爬坡自动验证（默认 10→30→100 冒烟；`WS_SCALE_RAMP=1` 启用 10k 完整档，16 worker、0 认证超时/0 错误、echo/广播完整与 goleak） |
| `test/integration_round5_test.go` | 第五轮集成测试（TLS、代理、重连等） |
| `test/message_test.go` | 帧编解码与消息构造黑盒测试 |
| `test/index.html` | 浏览器端协议测试页 |
| `testdata/bench/` | 固定 Go 版本/平台基准基线文件 |

## 文档目录

| 文档 | 说明 |
|---|---|
| [`docs/kratos_integration.md`](kratos_integration.md) | Kratos HTTP Server 接入可运行指南（`adapters/kratos` + Kratos v3 `Handle` 路由，本地已验证 101 升级；含示例代码、验证命令、接入注意事项，以及 §5 基于 `prometheus/metricsadmin` 的配置化独立内部 `/metrics` 端口 + mTLS/Basic Auth 与 Prometheus 抓取配置） |
| [`docs/design/kratos_deployment_validation_2026-12-29.md`](design/kratos_deployment_validation_2026-12-29.md) | 本地 Kratos 实际部署验证记录（mTLS/SNI 双证书+证书轮换 9m soak、shadow 观测 0 失配、canary 重启/优雅停止；阻塞项逐项验证与边界；证据 `testdata/bench/kratos-deploy-2026-12-29/`） |

### 设计与审查（`docs/design/`）

| 文档 | 内容 |
|---|---|
| [`design_refactor_plan.md`](design/design_refactor_plan.md) | WebSocket 模块目标架构、分阶段重构方案与当前进展 |
| [`state_ownership_refactor_plan.md`](design/state_ownership_refactor_plan.md) | 客户端/服务端状态归属、锁边界与分阶段拆包重构方案 |
| [`unfrozen_plans_replan.md`](design/unfrozen_plans_replan.md) | 整体重规划（原冻结/暂缓/主版本项 + 公开零拷贝/帧池；P0–P8、波次、依赖、里程碑、验收与风险） |
| [`remaining_batches_execution_plan.md`](design/remaining_batches_execution_plan.md) | 剩余实施批次自动执行规划（B8–B13：P1 状态容器/根包集成、SpaceManager、协议 v2、零拷贝/性能、默认化/v2 发布与治理；兼容/opt-in 切片已执行，基线更新至 B15） |
| [`remaining_batches_execution_plan_round2.md`](design/remaining_batches_execution_plan_round2.md) | 剩余实施批次执行规划 Round 2（B16–B23 状态与基线；当前 B16–B23 已完成，残余/范围外见 blockers） |
| [`remaining_batches_blockers.md`](design/remaining_batches_blockers.md) | B16–B23 完成后的真实残余/未决项（范围外四项、生产 shadow/固定环境 benchstat/正式发布签核；NOTICE 仅归档说明；ServerMutex/V2-5/V2-6/mTLS 扩展矩阵已完成） |
| [`v2_breaking_changes.md`](design/v2_breaking_changes.md) | v2 主版本破坏性变更清单、兼容矩阵与迁移指南（V2-1/2/3/4/8/10/12 等已落地；V2-5/V2-6 默认已切换为 `auto` 优先 v2/`strict`，显式 `v1`/`default`/`lenient` 回退保留） |
| [`defaultization_evidence.md`](design/defaultization_evidence.md) | P7 默认化证据矩阵、回滚方式、B22 逐项评审结论（V2-5/V2-6 默认已切换，其余 opt-in 保持关闭；`Map.Range` 内部优化默认启用；证据文件 `b22-final-*`/`b19b-shadow-*`/`profiles/`，原始证据头为 `HEAD=a7528e0 + 工作区并行未提交改动`，与代码基线 `572fdbd` 的差异见文档说明）与 v2 发布门禁 |
| [`lock_graph.json`](design/lock_graph.json) | 锁节点/锁边基线（97 节点/53 边/157 未解析；`unresolved` 为跨函数/泛型调用保守标记，非已解析锁边；含 `serverMutex`/`spacesMu`/`heartbeatIndexMu`/`addrMu`/`callbackCfgMu`；`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`） |
| [`scope_boundaries.md`](design/scope_boundaries.md) | 项目范围边界记录（服务端 AUTH ACK/会话恢复等非框架待办项） |
| [`design_issues_report.md`](design/design_issues_report.md) | 首轮设计问题审查报告 |
| [`design_issues_report_round2.md`](design/design_issues_report_round2.md) | 第二轮设计问题审查报告 |
| [`design_issues_report_round3.md`](design/design_issues_report_round3.md) | 第三轮设计问题审查与后续修复状态 |
| [`design_issues_report_round4.md`](design/design_issues_report_round4.md) | 第四轮设计问题审查与修复记录 |
| [`design_issues_report_round5.md`](design/design_issues_report_round5.md) | 第五轮设计问题审查（2026-12-24，10 个只读子代理并行；P1 9 条/P2 约 25 条/P3 约 30 条；顶部已追加 F1–F9 修复状态，历史正文保留） |
| [`design_issues_fix_plan_round5.md`](design/design_issues_fix_plan_round5.md) | 第五轮问题修改方案（F1–F9 批次：握手安全边界、协议配置契约、关闭/重连、所有权/异步广播/Space、internal 原语、TLS/代理、门禁工具链、测试稳定性、文档证据） |
| [`design_issues_report_round6.md`](design/design_issues_report_round6.md) | 第六轮架构设计审查（2026-12-30，基线 `f097286`/v2.2.1，只读审查；P1 3 项/P2 4 项/P3 2 项：上帝对象与状态投影、双写模型、配置模式矩阵、协议协商重复、测试缝与测试专用生产代码、空间适配层、lockgraph 未解析盲区、白盒测试耦合、文档漂移） |
| [`post_v2_release_readiness_2026-12-27.md`](design/post_v2_release_readiness_2026-12-27.md) | v2 发布前本地可落地评估与签核清单（`Server.Task`/`LegacySelfCallDetection`/脱敏解包/lockgraph unresolved/benchstat 基线兼容性评估；生产 shadow、mTLS-SNI 长稳、专项 profile、正式评审签核清单） |
| [`migration_rollback_review_2026-12-27.md`](design/migration_rollback_review_2026-12-27.md) | v2 迁移/回滚复核清单（汇总 `v2_breaking_changes.md`/`defaultization_evidence.md` §6/`p6_profiling.md` §9/`CHANGELOG.md` 资产；回滚开关、本地核对命令与“本地已核对 vs 正式评审签核待办”清单；不构成批准/签核） |
| [`release_signoff_preprod_gray_soak_2026-12-28.md`](design/release_signoff_preprod_gray_soak_2026-12-28.md) | 生产前灰度/长稳本地验证记录（本地 shadow ramp、TLS/mTLS/SNI 库级 12/12 race、证书热更新 16 次 soak、回滚 §3 复跑、历史 50k 10m soak r3 已 PASS；当前提交 50k soak 已 PASS（修正 `-server-duration 780s` 重跑）；CI run `52328910217` 9/9 全通过（含 `faultinject`/`leak` 修复）；ubuntu-latest 基线/生产 shadow/部署侧 mTLS-SNI 长稳/正式独立评审仍未完成；与 `release_signoff_v2.1.0.md` §5 对应） |
| [`observability_monitoring_2026-12-29.md`](design/observability_monitoring_2026-12-29.md) | 生产监控清单（ServerStats/Prometheus 关键字段、告警建议阈值、采集、排查与回滚动作；标注默认导出不含 WriterPool/SpaceManagerShadow/广播阶段指标；2026-12-31 补充 `metricsadmin` `broadcast_metrics` 开关（nil 默认开启/显式 false 关闭）与默认+WriterPool+广播指标合并说明，默认端点不变） |
| [`profiles_review_2026-12-29.md`](design/profiles_review_2026-12-29.md) | 专项 profile 仓库内评审确认记录（10 组 profile 覆盖项、MANIFEST 字节数/sha256 校验结果、pprof 本体一致与 19 个派生 top.txt 哈希漂移记录豁免；非外部签核） |
| [`lockgraph_unresolved_audit_2026-12-29.md`](design/lockgraph_unresolved_audit_2026-12-29.md) | lockgraph 143 个 unresolved 复核审计（2026-12-29 时点记录；2026-12-31 connect/ 纳入扫描后基线为 97 节点 / 53 边 / 157 未解析，新增 14 项 connect unresolved 见 `internal/lockgraph/README.md`） |
| [`evidence_boundaries_2026-12-29.md`](design/evidence_boundaries_2026-12-29.md) | 证据边界声明（本地 loopback/N100、规模与时长、10m 非 30m、历史 commit/Go 版本、非生产 SLA/非正式签核边界汇总） |
| [`prometheus_writerpool_export_2026-12-29.md`](design/prometheus_writerpool_export_2026-12-29.md) | Prometheus opt-in WriterPool/Shadow 导出（`WriterPoolMetricsText`/`WriteWriterPoolMetrics` 28 项指标，不自动注册/默认输出不变） |
| [`release_gate_local_verification_2026-12-29.md`](design/release_gate_local_verification_2026-12-29.md) | release.yml 本地等价复核记录（releasecheck/lockgraph/coverage/leak/vulncheck/race/faultinject；2026-12-29 后续远端 `Release Gate` run `52514471246` 已实跑 5/5 success，修复 go mod download 预热） |
| [`signoff_gap_audit_2026-12-29.md`](design/signoff_gap_audit_2026-12-29.md) | 生产前未关闭缺口独立核对审计（外部阻塞项/性能 SLO 未闭环项/已关闭项/文档不一致清单与证据） |
| [`ubuntu_baseline_generation_2026-12-29.md`](design/ubuntu_baseline_generation_2026-12-29.md) | ubuntu-latest 固定环境 benchstat 基线自动生成（nightly 失败诊断、`bench-baseline.yml` 设计/触发/取回流程、本地验证与边界） |

### 性能优化（`docs/performance/`）

| 文档 | 内容 |
|---|---|
| [`performance_optimization_analysis.md`](performance/performance_optimization_analysis.md) | 性能优化分析、实施状态、基准对比与剩余限制（历史基准 `920be12`；顶部含 2026-12-24 当前状态） |
| [`performance_optimization_safety_plan.md`](performance/performance_optimization_safety_plan.md) | 高风险遗留性能项的安全方案与实施状态（历史基线 `2df6367`；顶部含当前完成对照） |
| [`performance_optimization_next_batch_plan.md`](performance/performance_optimization_next_batch_plan.md) | Batch 3 实施方案、冻结契约与实施状态（历史基线 `a62472f`/`a1ca29e`/`920be12`；顶部含当前完成对照） |
| [`performance_optimization_next_batch_review.md`](performance/performance_optimization_next_batch_review.md) | Batch 3 专项评审记录与调整路线（历史评审记录；顶部含当前完成对照） |
| [`map_pool_sharding_plan.md`](performance/map_pool_sharding_plan.md) | Map/Pool opt-in 分片设计、profile/基准门禁与分阶段实施路线（当前默认仍单分片/单池；`server_clients_shards` opt-in 试点） |
| [`remaining_plans_status.md`](performance/remaining_plans_status.md) | 剩余未实施方案整合状态（代码基线 `572fdbd`；已实施/opt-in/文档实现差异/已解冻重规划/范围外与推进顺序；待办/发布流程项见顶部状态块与 `design/remaining_batches_blockers.md`） |
| [`config_profiles_load_validation_2026-12-24.md`](performance/config_profiles_load_validation_2026-12-24.md) | 安全/性能配置模板真实压测记录（16 客户端/10s/10k msg/s 广播；结果对比、资源/泄漏观测与原始证据引用） |
| [`config_profiles_connection_ramp_2026-12-24.md`](performance/config_profiles_connection_ramp_2026-12-24.md) | 安全/性能配置模板连接数爬坡压测方案与记录（100→20000 档；容量、延迟、资源、失败定位与原始证据引用） |
| [`next_optimization_plan_2026-12-24.md`](performance/next_optimization_plan_2026-12-24.md) | 基于压测/爬坡证据的后续优化方案（含 P0-1 无排序内部热路径决策、P0 快照/分配/发送路径、P1 TLS 爬坡与广播尾延迟/每连接资源、P2 压测工具与 CI/发布收尾、文档检查与 §7 实施记录、§8 2026-12-27 后续实施） |
| [`independent_process_observation_2026-12-27.md`](performance/independent_process_observation_2026-12-27.md) | P1-3 独立进程观测与容量估算（loadtest `-role server\|client` 拆分方法、每连接 goroutine 来源、容量公式/误差、目标机建议与 2026-12-27 10k/20k 实测结果 §4.3） |
| [`performance_config_50k_upper_bound_2026-12-27.md`](performance/performance_config_50k_upper_bound_2026-12-27.md) | 性能配置 50k 连接上限评估（独立进程 100→50,000 爬坡实测、`-source-ips`/`-max-goroutines` 工具补充、资源/延迟/CPU/内存余量与生产分档建议、证据 `testdata/bench/independent-ramp-performance-50k-2026-12-27-*`） |
| [`writer_pool_architecture_2026-12-27.md`](design/writer_pool_architecture_2026-12-27.md) | P1-2 B-next writer 池架构设计与实施状态（P0/P1/P2 已实现，opt-in 默认关闭：固定 worker + per-client 单写所有权/token 去重 + 批处理/有界溢出 + 池 Stats + loadtest 写模型；10k/20k A/B 未达原 20ms/100ms 目标；P3 50k pool4 复测 WriteErrors=0/WriteCloseErrors=0、pool8 10k/20k、慢消费者矩阵 3/3 + 压力 2/2 已补，长稳 soak 与 pool8/16 50k 待后续） |
| [`writer_pool_p2_measurement_2026-12-27.md`](performance/writer_pool_p2_measurement_2026-12-27.md) | Writer 池 P2 10k/20k 独立进程 A/B 实测（perconn/pool4/pool16 延迟与资源对比、写完成/排队观测、loadtest 广播 drain 修正、原目标未通过与后续项；**2026-12-29 原 20ms/100ms 目标已撤销并按 N100 基线重设**；证据 `testdata/bench/writer-pool-p2-performance-2026-12-27-*`） |
| [`writer_pool_target_redefinition_proposal_2026-12-27.md`](performance/writer_pool_target_redefinition_proposal_2026-12-27.md) | Writer 池目标重定义提案（2026-12-29 已采纳为内部验收基线：N100 基准 Tier A/B/C/D、worker 数权衡、评审清单与后续项） |
| [`writer_pool_p3_50k_2026-12-27.md`](performance/writer_pool_p3_50k_2026-12-27.md) | Writer 池 P3 50k（pool4）容量实测（10 档全部通过、50k 100% echo/广播、资源/写完成分位；复测 `WriteErrors=0/WriteCloseErrors=0`、关闭类写错误分类复核；证据 `testdata/bench/writer-pool-p3-50k-2026-12-27-*`） |
| [`writer_pool_pool8_measurement_2026-12-27.md`](performance/writer_pool_pool8_measurement_2026-12-27.md) | Writer 池 pool8 10k/20k/50k 独立进程实测（10k 43.1/107.8ms、20k 72.2/204.1ms；50k attempt1 因窗口边界残轮 98.61%，r2 修复后 100% 通过、RSS 1.22GiB；证据 `writer-pool-p8-performance/p8-50k-*`） |
| [`writer_pool_workers_ab_2026-12-27.md`](performance/writer_pool_workers_ab_2026-12-27.md) | Writer 池分片调度后 pool4/8/16 × 10k/20k worker 矩阵（pool4 20k 端到端最佳/fanout 最低；最终建议 worker=4、opt-in 默认关闭；证据 `testdata/bench/writer-pool-workers-ab-2026-12-27-*`） |
| [`writer_pool_soak_50k_r2_2026-12-27.md`](performance/writer_pool_soak_50k_r2_2026-12-27.md) | Writer 池 50k（pool4）10 分钟 soak r2（惰性队列内存后 RSS 稳定 1.10–1.32GiB、100% 完整率；11 次关闭窗口写错误分类问题已修复待 r3；证据 `testdata/bench/writer-pool-soak-50k-r2-2026-12-27-*`） |
| [`writer_pool_soak_50k_r3_2026-12-27.md`](performance/writer_pool_soak_50k_r3_2026-12-27.md) | Writer 池 50k（pool4）10 分钟 soak r3（通过：100% echo/广播、`WriteErrors/WriteCloseErrors=0`、RSS 1.07–1.33GiB 稳定无增长；2026-12-27 决策不做 30 分钟测试；证据 `testdata/bench/writer-pool-soak-50k-r3-2026-12-27-*`） |
| [`writer_pool_next_arch_evaluation_2026-12-27.md`](design/writer_pool_next_arch_evaluation_2026-12-27.md) | Writer 池下一阶段架构评估（分片调度/唤醒、共享/延迟扇出、epoll/reactor 不投入理由、worker 4/8/16 取值与 50k 内存/GC 行动方案；提案待评审） |
| [`writer_pool_soak_50k_2026-12-27.md`](performance/writer_pool_soak_50k_2026-12-27.md) | Writer 池 50k（pool4）30 分钟长稳 soak（失败：server 在 50k 运行约 78s 后被 OOM killer SIGKILL，RSS 7.94GiB/GC 目标约 10GiB + driver 2.3GiB 超 15GiB；根因含 send_queue_size=1024 队列预分配约 4.2GiB；证据 `testdata/bench/writer-pool-soak-50k-2026-12-27-*`） |
| [`writer_pool_slow_consumer_validation_2026-12-27.md`](performance/writer_pool_slow_consumer_validation_2026-12-27.md) | Writer 池慢消费者隔离矩阵（3/3 隔离用例 + 2/2 压力用例通过：5% stall pool4/pool16、10% slow 100ms pool4 快速 cohort 100%/0 错误；压力用例已触发有界溢出/强制关闭路径） |
| [`p1_2_target_review_2026-12-27.md`](performance/p1_2_target_review_2026-12-27.md) | P1-2 广播尾延迟目标评审（新测量口径：独立进程 + server-side `server_bcast_*` + `-stagger-echo=true`；2026-12-29 修订：原 10k/20k 20ms/100ms 目标判定不合理并撤销，改按 N100 4 核基线设置 Tier A/Tier C 目标；历史判定、B1/B2/B3 结果与证据 `testdata/bench/p12-target-review-performance-2026-12-27-*` 保留） |
| [`security_scale_ramp_validation_2026-12-27.md`](performance/security_scale_ramp_validation_2026-12-27.md) | P1-1 security-scale 10k 安全爬坡自动验证记录（推荐 16 worker/auth_timeout 30s、实测 10k 100% 认证/0 错误/广播完整与资源边界） |
| [`p6_profiling.md`](performance/p6_profiling.md) | P6 性能与内存深化记录（B19a/B22 本地基准、Server.clients/Map/Pool 分片与锁采样、Map.Range 默认内部缓冲复用 §9、所有权/帧池、回调计数/shadow、B18c lograte/Histogram §6.1、固定环境 `-count=5` 基准/pprof/shadow 重复观测 §10 与 `b22-final-*`/`b19b-shadow-*`/`b22-maprange-*`/`profiles/MANIFEST.txt` 证据引用） |
| [`slo_decision_2026-12-29.md`](performance/slo_decision_2026-12-29.md) | Writer 池 Tier A/B/C/D SLO 内部验收/观测基线定案（**N100 4 核基准**：Tier A 10k p99≤100ms/20k≤300ms+p50≤10ms、Tier C 同机上界 10k echo80/广播150ms、20k echo120/广播300ms）；writer 池默认 opt-in false/候选 workers=4、未达阈值保留项、外部独立 driver 签核边界、验收命令） |
| [`writer_pool_slow_consumer_matrix_2026-12-29.md`](performance/writer_pool_slow_consumer_matrix_2026-12-29.md) | 慢消费者矩阵 0/1/5/10% × workers 1/4/8/16 自动化设计与实测结果（脚本 `.github/scripts/run_slow_consumer_matrix.py`、独立进程门禁、结果表与证据） |
| [`mtls_sni_harness_soak_2026-12-29.md`](performance/mtls_sni_harness_soak_2026-12-29.md) | loadtest mTLS/SNI 扩展能力与本地独立进程 soak（`-mtls`/`-client-ca`/`-client-cert`/`-client-key`/`-server-name`，50/100 两档 wss mTLS+SNI；本地 harness 证据非部署侧签核） |
| [`writer_pool_pool16_50k_2026-12-29.md`](performance/writer_pool_pool16_50k_2026-12-29.md) | Writer 池 pool16 50k 容量实测（10 档全通过、50k echo/广播 100%、0 写错误/溢出/强制关闭、RSS≈1.21GiB；Tier B wait 仍超阈值；证据 `writer-pool-p16-50k-2026-12-29-*`） |
| [`mtls_sni_reload_soak_2026-12-29.md`](performance/mtls_sni_reload_soak_2026-12-29.md) | mTLS+SNI+证书轮换自动化 harness 与本地 soak（`.github/scripts/run_mtls_sni_soak.py`，50/100 两档、3/3 轮换生效 PASS；修复 loadtest mTLS 动态 GetCertificate 热重载；非部署侧签核） |
| [`slow_consumer_large_message_eval_2026-12-29.md`](performance/slow_consumer_large_message_eval_2026-12-29.md) | 5–10% 大消息慢消费者隔离边界评估与处置（16 组实验；三套生产模板已收紧为 `max_queued_bytes=2MiB`/`slow_consumer_max_drops=1`，fast 100%；新模板下 16 组 64B 矩阵复测 16/16 PASS；瞬态 p99 1.8–4.7s 边界披露；含调参/复测 summary 证据） |
| [`broadcast_batch_validation_2026-12-29.md`](performance/broadcast_batch_validation_2026-12-29.md) | 广播/写池批处理收益验证（热点基准：`SetSpaceBroadcastBatchSize` 默认保持 1，writer `writer_pool_batch_size` 默认 32 且 opt-in 关闭；证据 `broadcast-batch-2026-12-29-*`） |
| [`writer_pool_soak_50k_1h_2026-12-29.md`](performance/writer_pool_soak_50k_1h_2026-12-29.md) | Writer 池 50k/pool4 本地 loopback **1 小时 soak PASS（r2，loadtest 延迟直方图修复后）**：50k 连接、60m hold、echo/广播 100%、0 错误、写池/清理硬门禁 0、server RSS 1.100–1.327GiB 稳定、driver heap 峰值约 1.41GiB；首轮 driver 内存问题记录保留；非真实生产网络 |
| [`writer_pool_soak_50k_30m_2026-12-29.md`](performance/writer_pool_soak_50k_30m_2026-12-29.md) | Writer 池 50k（pool4）30 分钟本地 loopback soak（PASS：echo/广播 100%、0 错误、RSS 1.095–1.330GiB 稳定；证据 `writer-pool-soak-50k-30m-2026-12-29-*`；1h/生产未做） |
| [`performance_architecture_review_2026-12-30.md`](performance/performance_architecture_review_2026-12-30.md) | 性能架构审查报告（2026-12-30，基线 `f097286`/v2.2.1，只读静态审查；14 项问题：默认路径广播/心跳/写路径/预算/单分片锁/默认开关落差，异步广播/写池慢消费者/内存拷贝/协议日志/connect/回调 TLS 热点，SLO 验证与观测缺口） |
| [`performance_architecture_fix_plan_2026-12-30.md`](performance/performance_architecture_fix_plan_2026-12-30.md) | 性能架构问题整改方案（PRF-1~PRF-6，含 2026-12-30 首批 PRF-4a/4b 与 2026-12-31 第二/三批 PRF-1/3/4a/4b/5/6a/6b 部分实施进展：性能基线与门禁、默认化/配置治理、默认路径 O(N)/锁热点、写路径/内存/协议/回调 TLS、异步广播与 Writer 池深化、connect/观测导出/签核收尾；规划主体） |
| [`performance_implementation_review_2026-12-31.md`](performance/performance_implementation_review_2026-12-31.md) | 性能整改实施评审结论汇总报告（2026-12-31，6 个只读子代理分域评审 + 主评审交叉核对；2 High/6 Medium/多项 Low，门禁矩阵、测试有效性、文档口径与修复优先级；仓库内评审，非外部签核） |
| [`prf2_defaultization_decision_2026-12-31.md`](performance/prf2_defaultization_decision_2026-12-31.md) | PRF-2 默认化决策表（2026-12-31 草案；writer 池/心跳模式/分片/异步广播/共享单次计费/日志采样/回调控制当前默认、证据、候选默认、兼容灰度回滚与门禁；显式声明无默认翻转获批；profile/启动诊断计划） |
| [`prf6c_signoff_template_2026-12-31.md`](performance/prf6c_signoff_template_2026-12-31.md) | PRF-6c 独立签核与证据归档模板（独立 driver 主机/真实网络/TLS/Nginx/目标硬件清单、硬件指纹、loadtest/soak 命令与产物清单、PF-14/SLO §9 未关闭项；状态：待外部签核/未完成，不伪造 PASS） |
