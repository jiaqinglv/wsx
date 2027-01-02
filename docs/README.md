# 项目文件目录索引

> **2027-01-02 v2.3.0 发布**：当前正式版本 **v2.3.0（2027-01-02）**，包含 2026-12-31 性能架构整改/评审修复、2027-01-01 架构实现/默认化、消息路由 API（`BinaryRouter.Handle/Merge`、`TextRouter`、`MessageRouter`）与 Kratos 规范对齐（`StartHandlerOnly`、`MountedServer`/`StandaloneServer`、`example/kratos-separate`/`example/kratos-http`）；发布记录见 [`design/release_signoff_v2.3.0.md`](design/release_signoff_v2.3.0.md)。下方“2027-01-01 工作树实施（未提交）”为发布前历史快照，其中实现已随 v2.3.0 提交发布；外部验证/正式独立签核/P4 旧路径删除仍按阻断项保持未执行。

> **当前快照（2027-01-01 工作树实施（未提交），HEAD `e24faca` + 未提交实现：PF-01 spacemanager 32 分片/CheckMembers/批量广播复核与版本回退精确路径；PF-02 心跳 compat 不可变快照+token 耗尽重建 journal/锁外 build/写锁 swap 且 `heartbeat_scan_mode` 默认归一化为 `index`；PF-03/11 connect opt-in `single_writer` 写引擎/`WritePool`/`TimerScheduler`/RCU 16 分片客户端集合/有界断线 outbox（默认 legacy/同步语义）；PF-04 全局预算 16 分片+64KiB 批量 credit 且 `shared_payload_single_charge` 默认 true（显式 false/`shared_payload_legacy_billing` 回退）；PF-05 `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片、Registry `mu -> tokensMu -> resMu` 多锁域；PF-07 auth 队列/结果收敛聚合/最小堆超时轮；PF-08 writer_pool 启用时默认快慢队列/优先级/老化/慢写驱逐（池默认仍 false）；PF-09/10 protocol 新增 `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`/FramePool 来源跟踪与防重复 Put、logsample 16 分片锁（默认 API 自动接入未启用）；PF-12 移除 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段、`SetOnBinaryMessage`/`BinaryRouter` 唯一路径、`on_connect_combined_quota` 默认开启、`client_error_report_mode` 默认 sync；`router.go` 新增 `BinaryRouter.Handle`/`Merge`、`TextRouter`、`MessageRouter`（二进制按消息类型、文本按 `EventMessage` event_name 路由，不引入 URL path 路由）；lockgraph 当前 119 节点 / 103 边 / 200 未解析（历史顺序：80/42/143（tag 时点）→97/53/157→98/54/157→100/56/157→107/59/158→119/103/200）；默认化/架构变更均为 2027-01-01 用户授权工作树实施（未提交），不伪造外部签核/测量）**：当前正式版本 **v2.2.1（2026-12-30）**，正式 tag：`v2.2.0`=`9f0767d`、`v2.2.1`=`f097286`；历史代码基线 `572fdbd` 与 v2.0.0/v2.1.0 记录保留，v2.0.0/v2.1.0 无正式 tag。Round 2 B16–B23 已全部实现并提交推送；第五轮设计问题 F1–F9 已修复；协议 v2 默认 `protocol_version="auto"`（优先 v2，8 字节头）、畸形帧默认 `malformed_frame_policy="strict"`、未认证控制帧默认 `""`/reject（1045）、`space_manager_mode` 默认 `manager`；`Map.Range` 默认内部有界缓冲复用；2026-12-27/29/30/31 已完成日志采样并发配额、广播观测/批处理与热路径优化、独立进程观测/容量文档、P1-1/2/3、nightly/周期门禁、N100 SLO 定案、50k 本地 30m/1h soak、metricsadmin、Kratos 本地验证、ubuntu-latest 基线、release.yml 远端实跑（run `52514471246`，仅覆盖历史提交 `8d12b24`）、评审后修复与 2027-01-01 工作树实施（后续补充：PF-02 完整 Option C 独立 `heartbeatCompatMu`/compat COW 快照/`heartbeatPublished` 成对发布；PF-03/11 connect opt-in `AuthGateMode`/`WriteBatchMode`/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor`；根包 `write_engine.go` P2 共享排空/结算/关闭/lease/错误核心；Round6 A1–A7 架构收敛；PRF-6c 模板 §4.6 shadow/灰度清单）。**仍未完成/外部项**：生产长期 shadow、部署侧 mTLS/SNI 长稳、独立 driver/目标硬件复测与对外 SLA、外部正式评审签核（`docs/performance/prf6c_signoff_template_2026-12-31.md` 待签核，保持 NOT EXECUTED）；范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）按业务/网关边界关闭；PF-09/10 FramePool 默认自动接入/默认 DecodeFrame view 仍未启用/待评审；connect 新能力默认仍 legacy/同步；`writer_pool_enabled`/`space_broadcast_async_enabled`/`log_sample_enabled`/`callback_control_enabled`/`stop_notify_mode`/SendQueue/默认 Prometheus 扩展导出仍关闭/opt-in；P4 旧路径删除按提案判据未执行；外部独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字仍 NOT EXECUTED（模板已补 §4.6 但未执行）；范围外四项不变。详见 [`design/remaining_batches_blockers.md`](design/remaining_batches_blockers.md)、[`design/evidence_boundaries_2026-12-29.md`](design/evidence_boundaries_2026-12-29.md)、[`performance/slo_decision_2026-12-29.md`](performance/slo_decision_2026-12-29.md)、[`performance/remaining_items_disposition_2026-12-31.md`](performance/remaining_items_disposition_2026-12-31.md) 与 [`performance/performance_implementation_review_2026-12-31.md`](performance/performance_implementation_review_2026-12-31.md)。

> **2027-01-01 Kratos 设计规范对齐补充（工作树未提交）**：根包新增 `Server.StartHandlerOnly`（handler-only 生命周期：不绑定监听、`Addr()` 为空、`Endpoint()` 返回状态错误；`isTLSConfigured` 纳入自定义 TLS → `wss://`）；`adapters/kratos` 新增 `MountedServer`（仅 `transport.Server`，不实现 Endpointer）/`StandaloneServer`（`transport.Server` + `Endpointer`，`Endpoint()` 复用根包 `Server.Endpoint()`），`Handler` 仅对明确 WebSocket 升级意图做 Hijacker 预检查；`example/kratos-separate` 改为 `kratos.App` + `StandaloneServer`，新增混合挂载示例 `example/kratos-http`（`RegisterPath` + `MountedServer` + `khttp.Filter` 非包装式鉴权，无隐藏 listener）。实施与本地验证记录见 [`design/kratos_conformance_2027-01-01.md`](design/kratos_conformance_2027-01-01.md)；仍为工作树/本地验证，不构成外部签核。

本项目是 Go WebSocket 服务端与客户端库（module `github.com/jiaqinglv/wsx`），核心根包为 `ws`，客户端库位于 `connect`，内部实现位于 `internal`，示例位于 `example`，集成测试位于 `test`。

## 顶层目录

| 路径 | 说明 |
|---|---|
| [`README.md`](../README.md) | 项目主文档：配置、API、错误模型、安全默认、测试与 CI 门禁 |
| [`release_signoff_v2.1.0.md`](design/release_signoff_v2.1.0.md) | v2.1.0 发布签核记录（2026-12-27 直接发布授权、本地门禁结果与已知残余/豁免清单；§5 追加生产前灰度/长稳本地验证进展，指向 `release_signoff_preprod_gray_soak_2026-12-28.md`；不伪造外部环境签核） |
| [`release_signoff_v2.3.0.md`](design/release_signoff_v2.3.0.md) | v2.3.0 发布记录（2027-01-02 用户授权发布）：范围摘要、默认化/回退、本地门禁结果、残余/豁免（外部验证/正式独立签核/P4 旧路径删除未执行）；不伪造外部签核 |
| [`CHANGELOG.md`](../CHANGELOG.md) | 变更日志（当前正式版本 `v2.3.0`（2027-01-02）；`v2.2.0`/`v2.2.1`/`v2.3.0` 正式章节基于 tag 提交范围，`v2.1.0`/`v2.0.0` 为历史记录（无正式 tag），`Unreleased` 为 v2.3.0 之后未发布变更；Breaking/Added/Fixed/迁移回滚/门禁摘要） |
| `LICENSE` / `NOTICE` | 许可证与第三方来源/修改声明（NOTICE 已定稿：`internal/pkg/pool`/`internal/pkg/idgen` 按本地项目代码，上游来源无法核实，保留 MIT/版权文本与归档说明） |
| `go.mod` / `go.sum` | Go 模块与依赖锁定（Go 1.27.5） |
| `.github/workflows/` | CI（`ci.yml`、nightly 基准/泄漏门禁 `nightly.yml`、周期性能门禁 `performance-periodic.yml`、ubuntu 基线生成 `bench-baseline.yml`、发布标签/手动门禁 `release.yml`） |
| `docs/` | 设计审查报告、重构方案与性能优化文档（见文末文档目录） |
| `scripts/` | 维护脚本：`lockgraph/main.go`（锁节点/锁边基线生成与 `-check` 校验，当前 119 节点/103 边/200 未解析（历史顺序：80/42/143（tag 时点）→97/53/157→98/54/157→100/56/157→107/59/158→119/103/200）；未解析为跨函数/泛型调用保守标记）、`releasecheck/main.go`（只读离线发布文档/契约/静态门禁，支持 `-base <sha>`）、`loadtest/main.go`（安全/性能配置 load/ramp 压测工具，支持 `-role all\|server\|client` 独立进程观测，详见 `scripts/loadtest/README.md`）；`.github/scripts/check_loadtest.py` 为 loadtest smoke/ramp 阈值校验器（支持 `--role {all,server,client}`，client-only driver 报告跳过 server_stats/server 清理校验）、`.github/scripts/run_perf_gate.py` 为 PRF-1 周期性能门禁驱动（10k/20k 默认/pool4 对照、慢消费者矩阵、runner/硬件指纹与 artifact）、`.github/scripts/run_slow_consumer_matrix.py` 为慢消费者矩阵脚本（支持 `--write-model {pool,perconn,both}`） |
| `connect/` | WebSocket 客户端库（连接、重连、事件、可选异步发送队列；字段/锁已私有化，`SetOn*`/访问器迁移；脱敏错误 `Unwrap` 返回不可继续解包的脱敏代理） |
| `prometheus/` | 可选独立 Prometheus 文本导出包（无第三方依赖；Server `StatsSource`/`Handler`/`WriteMetrics`/`MetricsText` + Client `ClientStatsSource`/`ClientHandler`/`WriteClientMetrics`/`ClientMetricsText` + 独立固定桶 `Histogram` + 独立 opt-in `BroadcastMetricsText`/`WriteBroadcastMetrics`/`NewBroadcastLatencyHistograms` 与 `CallbackMetricsText`/`WriteCallbackMetrics`；`prometheus/metricsadmin/` 提供配置化独立内部 `/metrics` HTTP 服务（TLS/mTLS/Basic Auth、GET/HEAD/405，默认合并 `MetricsText`+`WriterPoolMetricsText`+`BroadcastMetricsText`，`writer_pool_metrics`/`broadcast_metrics` 默认开启、显式 false 关闭；新增可选 `callback_metrics`（`CallbackMetrics *bool`，nil 默认 false、显式 true 才合并 `CallbackMetricsText`）；`LoadConfig`/`Start`/`Shutdown`/`Err`，100% 覆盖测试）；均未自动注册、默认 `MetricsText`/`Handler` 导出文本不变） |
| `internal/` | 内部包：协议、配置、错误模型、心跳/Stop/广播辅助、时钟、故障注入、泄漏检测、状态容器、并发 Map、任务池与 ID 生成 |
| `example/` | 可运行示例：基础服务端、连接、重连、空间广播，Kratos HTTP/gRPC/WebSocket 三套独立入口，以及 Kratos HTTP 混合挂载 WebSocket 示例；说明见 [`../example/README.md`](../example/README.md) |
| `test/` | 黑盒集成/协议测试与浏览器协议测试页（`test/index.html`） |
| `testdata/` | 固定基准基线与 B19/B22 本地证据（`testdata/bench/b22-final-*`、`b19b-shadow-*`、`b22-maprange-*`、`b22-local-*` 与 `profiles/MANIFEST.txt` 5 组 pprof sha256 清单） |

## 根包源码（`package ws`）

| 文件 | 职责 |
|---|---|
| `server.go` | `Server` 生命周期（构造/Start/Stop）、Upgrade 升级握手、客户端注册表、空间注册表、配置/统计接口；测试注入收敛为 `serverHooks`，`stopState`/共享 `state/lifecycle` 存储、registry epoch/pending 投影收敛 |
| `binary_handler.go` | 二进制处理器原子快照：`Server.SetOnBinaryMessage`/`publishBinaryHandler`/`currentBinaryHandler`，运行期替换/清除即时生效（热路径无锁原子读取，`BinaryRouter.BindServer` 复用发布） |
| `startup_profile.go` | 启动性能形态诊断快照：`Server.startupPerformanceProfile` 从配置派生字段计算 `default`/`custom` 与差异列表、结构化日志参数（空值按运行期语义归一化，不含凭据） |
| `client.go` | `Client` 状态、认证、读写类方法、有界发送队列、写超时/排队预算、关闭与回调协调；测试注入收敛为 `clientHooks`，公开身份字段只读同步点 |
| `write_engine.go` | P2 写路径收敛：能力矩阵与 `writeDrainRequest`/`drainWriteQueue`/`writeQueuedItem`/`reportWriteFailure`/`discardQueuedMessage`/`convergeWriterExit`/`ensureWriterStarted` 统一 legacy/per-conn 与 writer_pool 排空/预算结算/关闭/lease/错误核心（`writer_pool_enabled` 默认仍 false；新增 P2/faultinject 测试） |
| `space.go` | `Space` 成员关系、父子空间约束、单播/同步广播、成员快照与错误聚合 |
| `space_async.go` | opt-in 空间异步广播（有界 hub/coordinator/shard worker、广播任务与结果、阶段观测统计与 `SetSpaceBroadcastBatchSize` 批处理 opt-in；配置归一化/分片 hash/context 辅助在 `internal/broadcast`） |
| `space_async_auth.go` | 异步广播的有界认证执行器（固定槽位、超时 fail-closed、策略版本绑定） |
| `space_adapter.go` | B20 S2 SpaceManager 命名空间/实例适配器：单一权威 Manager、诊断/shadow 统计与 `relMu` 关系事务锁；2027-01-01 后续删除 5 张重复表（仅保留 spaces/合并 index/memberClients 并写失效规则），未注册空间不再走全局 `unreg.relMu` |
| `protocol_codec.go` | 根包每连接协议版本锁定与 v1/v2 codec 接入（`auto` 首帧锁定、混用拒绝、广播分组/校验、Legacy 类型 7 开关） |
| `callback_control.go` | opt-in 回调边界控制（`OnHandshake`/入站回调共享 `Controller` 超时/有界并发/统计，per-client `Sequencer` 顺序/背压，默认关闭） |
| `logsample.go` | 根包日志采样单次包装与 trace 上下文 `KeepAttr` 辅助（默认关闭同指针零包装） |
| `heartbeat_index.go` | opt-in 心跳分桶时间轮索引（legacy/shadow/index、健康检查、回退与重建；纯配置/数学辅助在 `internal/heartbeat`）；2027-01-01 后续完成 PF-02 Option C（独立 `heartbeatCompatMu`、compat 不可变 COW 快照、`heartbeatPublished` 成对发布 idx/compat/generation/epoch、token 耗尽/rebuild/journal/rearm/drop/fallback 保留） |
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
| `router.go` | 消息路由：`BinaryRouter`（二进制按消息类型；`Use`/`Handle`/`Merge`/`Emit`/`BindServer`）、`TextRouter`（文本 `EventMessage` 按 `event_name`；`Use`/`Handle`/`Merge`/`Emit`/`BindServer` 接入 `Server.OnTextMessage`）、`MessageRouter`（统一组合 Binary/Text 两侧；`HandleBinary`/`HandleText`/`Merge`/`BindServer`）；处理器表由 `internal/router` 提供，非 URL path 路由 |
| `transport.go` | `Transport`/`HeaderCarrier` 公共 API 别名/适配（实现位于 `internal/transport`） |
| `safe.go` | 回调辅助函数包装（`internal/safecall`）及 `callbackScope`/`goroutineSet` 包装类型 |
| `map.go` | 公开并发安全泛型集合 `ws.Map`/`MapEntry`/`NewMap`/`NewShardedMap` 别名与适配（实现位于 `internal/pkg/concurrentmap`） |
| `owned_payload.go` | opt-in 所有权发送共享 payload 引用计数 `sharedPayloadOwner`、释放回调辅助与公开 `FramePool`/`FramePoolConfig`/`FramePoolStats`/`NewFramePool` 别名（实现位于 `internal/framepool`） |

### 根包测试文件分组（均为 `package ws` 白盒/契约/性能测试）

| 分组 | 文件 |
|---|---|
| 基础设计与历史轮次 | `design_test.go`、`support_design_test.go`、`phase1_test.go`、`round2_test.go`、`round3_core_test.go`、`round3_space_protocol_test.go`、`round4_core_test.go`、`round4_space_protocol_test.go`、`round6_root_safety_test.go`、`round7_field_privacy_test.go`、`round9_stop_phase_test.go`、`server_lock_split_test.go` |
| 路由 / 二进制处理器 | `binary_handler_test.go`、`text_router_test.go` |
| Client / Space 行为 | `client_design_test.go`、`space_design_test.go`、`space_round2_test.go`、`space_round6_test.go`、`space_round8_test.go` |
| 心跳 / Stop / 异步广播 | `heartbeat_index_test.go`、`heartbeat_index_more_test.go`、`heartbeat_index_remaining_test.go`、`heartbeat_index_split_publication_test.go`、`space_async_test.go`、`space_async_auth_test.go`、`space_async_more_test.go`、`space_async_edge_test.go`、`space_async_cover_test.go`、`space_async_cover2_test.go`、`stop_notify_test.go`、`stop_notify_edge_test.go`、`stop_adaptive_concurrency_test.go`、`shared_frame_budget_test.go`、`faultpoint_hooks_test.go`、`write_engine_p2_test.go`、`write_engine_p2_faultinject_test.go`、`state_ownership_external_test.go` |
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
| `clientServer.go` | `WebSocketClientServer` 客户端连接集合管理、Stop 并发关闭与索引；`CloseOwnerIndexMode`（legacy_gid/owner_token） |
| `reconnect.go` | `ReconnectClient` 会话重连状态机、通知 ring/终态槽位与背压；`SupervisorMode=supervisor`（会话代际屏蔽迟到回调 + 集中定时器重连） |
| `write_engine.go` | connect 写引擎模式校验与统一 AUTH 门闸（`WriteEngineMode`、`AuthGateMode` legacy_compat/unified_gate、`WriteBatchMode` 仅 single_frame） |
| `clients_registry.go` | `ClientsRegistryMode=rcu` 16 分片 copy-on-write 客户端集合（Add/Remove/Snapshot/ForEach，修复 AddClient 与公开投影冲突） |
| `close_owner.go` | `CloseOwnerIndexMode=owner_token` token/epoch 活动关闭 owner 索引与陈旧清理 |
| `timer_scheduler.go` | opt-in 集中最小堆定时调度器（心跳/重连退避） |
| `shared_write_pool.go` | opt-in 共享写池（仅共享执行 worker，保持每连接单写语义） |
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
| `internal/protocol/` | 事件消息 JSON 解析/校验、帧编解码、认证消息解析与 `ClientType` 定义；含 `Codec`/`CodecV1`/`CodecV2`、版本协商 `NegotiateVersion`、共享协商状态机 `negotiation.go`（Round6 A2，根包/connect 共用）、`DetectCodec` 首帧识别与 Legacy 解码 `DecodeLegacyFrame`；`DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`（opt-in）；V2-5/V2-6 默认 `protocol_version="auto"` 优先 v2 / `malformed_frame_policy="strict"`，显式 `v1`/`default`/`lenient` 回退保留 |
| `internal/safecall/` | panic 隔离回调执行、安全日志、goroutine ID 解析、预算下界扣减与 `FlightTracker` |
| `internal/transport/` | 自有 WebSocket `Transport` 接口、`HeaderCarrier` 与 `SetOperation` 实现（B21b 核心已去除 gin/Kratos 依赖，标准库 `ServeHTTP`/`UpgradeHTTP` 入口） |
| `internal/traceparent/` | W3C traceparent v00 严格解析/校验/格式化、`NewRandom`/`Child` 随机/子 span 生成；已接入入站 upgrade、connect 出站配置与 root/connect 日志 trace 属性 |
| `internal/apierror/` | 统一错误模型、错误类型/错误码/哨兵错误、广播收件人错误与分类 |
| `internal/config/` | `WSConfig` 默认值/校验/JSON 加载、TLS 证书缓存与可信代理前缀解析；`ValidateProtocolConfig` 统一根包/connect 协议配置校验（Round6 A2） |
| `internal/heartbeat/` | 心跳扫描配置派生/指纹、时间换算、整数安全运算与集合差辅助 |
| `internal/stopnotify/` | Stop/Close 异步通知配置归一化、槽位等待与 error 合并辅助 |
| `internal/broadcast/` | 空间异步广播配置归一化、客户端分片 hash 与 context 错误快照辅助 |
| `internal/router/` | 并发安全处理器注册表（`BinaryRouter`/`TextRouter` 存储层） |
| `internal/clientstate/` | 客户端内部状态容器：`ReportQueue`、`CloseResult`、`CloseOutcome`（根包关闭流）、`Outbox[M]`、`OutboxQueue[M]`（B16a 起为根包 `Client.sendCh` 单一 owner）、`LocalBudget`、`PayloadLease`；B20 新增 `ConnState`/`Identity` owner（连接/认证/心跳/名称/身份投影）并接入根包 Client |
| `internal/broadcaststate/` | B16c 空间异步广播 owner：`Hub`/`Task` 承载 coordinator、任务/活跃预算、停止、统计与认证槽位，根包 `space_async.go` 薄适配/调度并锁外回调整合 |
| `internal/logsample/` | 通用 `slog.Handler` 采样包装（按 level+message 窗口采样、Error+ 永不丢弃、AlwaysKeep、有界 key 状态；`NewLogger`/`KeepAttr`，root/connect 默认关闭零包装接入） |
| `internal/lograte/` | B18c 无锁/CAS 时间窗限频决策（`NowNano`/`AllowWindow`，epoch 归一化/时钟回拨/溢出/CAS 单胜）；根包 `log_rate.go`/connect `connect/lograte.go` 已迁移复用 |
| `internal/framepool/` | 有界帧/buffer 池（opt-in 配置上限、ClearOnPut、Get/Put/Stats）；通过根包 `ws.FramePool` 别名与所有权发送 `onRelease` 配合使用，默认安全拷贝路径不启用 |
| `internal/budget/` | 共享帧预算纯并发结构 `Claims`（紧凑 claim 位图/容量/释放，无 Server/锁耦合） |
| `internal/serverstate/` | 服务端纯状态容器：`State` 生命周期谓词、`Lifecycle` CAS 状态机（根包接入）、`StopState`/`StopProgress` 阶段/尝试/结果单一 owner、`Metrics` 纯原子全局预算/共享帧/强关/Stop 统计（已接入根包） |
| `internal/spacemanager/` | B20 S2 空间单一数据源管理器：成员/token/成员版本/墓碑/父子/客户端空间关系权威（`JoinAllocated`/`ReplaceMembers`/`ReplaceClientSpaces`/`Snapshot*`/`RenameSpaceIfEmpty`/`Validate`），2027-01-01 后续 32 分片（`Manager.mu` 协调 + `spaceShard.mu` 读路径）、`CheckMembers` 批量复核；经 `space_adapter.go` 接入根包 Space/Client/Server；shadow_diff 测试专用代码已移至 `_test.go` |
| `internal/registry/` | 纯客户端注册表基础（容量/pending 预留、owner token/epoch/`Owner`、`CompareAndDelete`、准入关闭/重开、token 重建、状态快照；已接入根包 Server 预留/注册/token/删除/Stop 准入） |
| `internal/lockgraph/` | 锁节点/锁边 AST 扫描与机械检查库（100% 覆盖）；命令 `scripts/lockgraph/main.go`，基线 `docs/design/lock_graph.json`（当前 119 节点/103 边/200 未解析（历史顺序：80/42/143（tag 时点）→97/53/157→98/54/157→100/56/157→107/59/158→119/103/200）——`unresolved` 为跨函数/泛型/接口/回调调用保守标记，非已解析锁边；A6 增强别名/闭包/helper 固定点摘要、Map/MapBuffer/原子摘要表、may-held 边与 unresolved、豁免 reason/owner/deadline、新增 unresolved 默认失败与趋势；`-check` 已在 CI 与 release 门禁运行，releasecheck 校验 5 份权威文档数字） |
| `internal/callbackcontrol/` | 回调执行控制原语：`Gate` 有界信号量、`Controller` 超时/残留/统计/panic 隔离、`Sequencer` 按连接 FIFO 有序链；B17b 已 opt-in 接入根包 `OnHandshake`/入站回调（默认关闭零行为变化） |

## `adapters/` 可选适配层

| 路径 | 说明 |
|---|---|
| `adapters/gin/` | gin 可选适配包：`Handler(s)`/`Register(engine, s)` 将升级入口委托给标准库 `Server.UpgradeHTTP`；B21b 起根包核心已无 gin 依赖，gin 仅由本适配包使用 |
| `adapters/kratos/` | Kratos 可选适配包：`Handler(s)` 返回标准库 `http.Handler`（仅对明确 WebSocket 升级意图——GET、`Connection: Upgrade`、`Upgrade: websocket` 且具备 `Sec-WebSocket-Key`/`Sec-WebSocket-Version`——且 `ResponseWriter` 不实现 `http.Hijacker` 时返回清晰 500；正常 Kratos `Handle` 路由保留 hijack），`Register(server, s)`/`RegisterPath(server, path, s)` 通过 `Registrar` 接口（Kratos `*http.Server.Handle` 直接满足）注册升级路由；`MountedServer`/`NewMountedServer(s)` 实现 `Start`（委托根包 `StartHandlerOnly`，不监听；handler-only 下根包 `Endpoint()` 返回状态错误）/`Stop` 且不实现 `Endpoint()`（避免发布内部地址），`StandaloneServer`/`NewStandaloneServer(s)` 独立监听并由 `Endpoint()` 复用根包 TLS 判定（配置 TLS 证书文件或自定义 TLS 时为 `wss`）返回基于配置地址的 `ws://`/`wss://`；`StartHandlerOnly` 为根包 handler-only 生命周期入口；无新增 Kratos HTTP 依赖（根包核心无 Kratos 依赖） |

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
| `example/config.security-scale.json` | 安全大连接规模模板（严格安全基线 + `auth_timeout=30s`、`heartbeat_scan_shards=64` 显式固定；当前默认 index 心跳/16 分片/单次计费/combined quota/sync 错误上报，同步广播、证书占位） |
| `example/kratos-separate/` | Kratos HTTP + Kratos gRPC + wsx WebSocket 三套独立服务示例（`kratos.App` + `kratosadapter.NewStandaloneServer(wsSrv)`，WS 不注册到 Kratos HTTP/gRPC 路由（普通 HTTP API 与 gRPC health/reflection 正常注册）；嵌套 module，见 [`../example/kratos-separate/README.md`](../example/kratos-separate/README.md)） |
| `example/kratos-http/` | Kratos HTTP 混合挂载示例（`kratosadapter.RegisterPath` + `kratosadapter.NewMountedServer` + `kratos.App` + `khttp.Filter` 非包装式握手前鉴权，wsx 走 `StartHandlerOnly` 不再自建内部监听；嵌套 module，见 [`../example/kratos-http/README.md`](../example/kratos-http/README.md)） |
| `example/README.md` | 示例运行说明与当前 API/限制补充 |
| `test/server_test.go` | 黑盒集成测试（认证、消息、心跳、空间等） |
| `test/security_scale_ramp_test.go` | 安全规模爬坡测试（默认 10→30→100 冒烟；完整 10k 档需手工设置 `WS_SCALE_RAMP=1`（非默认自动验证），16 worker、0 认证超时/0 错误、echo/广播完整与 goleak） |
| `test/integration_round5_test.go` | 第五轮集成测试（TLS、代理、重连等） |
| `test/message_test.go` | 帧编解码与消息构造黑盒测试 |
| `test/index.html` | 浏览器端协议测试页 |
| `testdata/bench/` | 固定 Go 版本/平台基准基线文件 |

## 文档目录

| 文档 | 说明 |
|---|---|
| [`docs/kratos_integration.md`](kratos_integration.md) | Kratos 接入指南：§1 为新 API 概览（根包 `StartHandlerOnly`（相同配置校验、handler-only `Endpoint()` 返回状态错误、非阻塞返回且运行期错误经 OnError/日志上报不自动退出 App）、适配包 `MountedServer`/`StandaloneServer`/`Handler` 仅对明确 WS 升级意图的 Hijacker 检查，不引入 Kratos 依赖）；§1.1 为不混用路由的独立部署（HTTP/gRPC/wsx WebSocket 三套独立服务，`kratos.App` + `StandaloneServer` 统一生命周期/注册发现，指向 `example/kratos-separate/`，WS 消息按类型/event_name 路由而非 URL path；示例未配置 HTTP middleware/gRPC interceptor/OnAuth）；§2–§4 为混合挂载示例与注意事项（`RegisterPath` + `MountedServer` + `khttp.Filter` 非包装式握手前鉴权，示例使用 `-http-addr` 与 `X-Demo-Token` 请求头，`khttp.Timeout(0)` 全局折中说明，指向 `example/kratos-http/`；`Handle` 正式路由、`Use` 不包裹 `Handle`、Hijacker 必须保留/转发（仅 `Unwrap()` 不足，需保留 `http.Hijacker`）、Timeout 影响范围、StrictSlash 301、`Endpoint` 需具体可拨号 host:port（`0.0.0.0:port`/`:port` 原样成为 host，handler-only `Endpoint()` 返回状态错误）、生命周期由 `kratos.App` 管理）；§5 为基于 `prometheus/metricsadmin` 的配置化独立内部 `/metrics` 端口 + mTLS/Basic Auth、`broadcast_metrics`/`callback_metrics` 与 `CallbackMetrics` 说明、Prometheus 抓取配置 |
| [`docs/design/kratos_deployment_validation_2026-12-29.md`](design/kratos_deployment_validation_2026-12-29.md) | 本地 Kratos 实际部署验证记录（mTLS/SNI 双证书+证书轮换 9m soak、shadow 观测 0 失配、canary 重启/优雅停止；阻塞项逐项验证与边界；证据 `testdata/bench/kratos-deploy-2026-12-29/`） |
| [`docs/design/kratos_conformance_2027-01-01.md`](design/kratos_conformance_2027-01-01.md) | Kratos 设计规范对齐实施与验证记录（2027-01-01 工作树未提交）：`StartHandlerOnly`、`MountedServer`/`StandaloneServer`、`Handler` Hijacker 预检查、自定义 TLS Endpoint、`example/kratos-separate`/`example/kratos-http`、本地验证结果与剩余边界（非外部签核） |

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
| [`defaultization_evidence.md`](design/defaultization_evidence.md) | P7 默认化证据矩阵、回滚方式、B22 逐项评审结论（V2-5/V2-6 默认已切换，其余 opt-in 保持关闭；`Map.Range` 内部优化默认启用；证据文件 `b22-final-*`/`b19b-shadow-*`/`profiles/`，原始证据头为 `HEAD=a7528e0` 加当时并行工作区改动（历史记录），与代码基线 `572fdbd` 的差异见文档说明）与 v2 发布门禁 |
| [`lock_graph.json`](design/lock_graph.json) | 锁节点/锁边基线（当前 119 节点/103 边/200 未解析；历史顺序 80/42/143（tag 时点）→97/53/157→98/54/157→100/56/157→107/59/158→119/103/200；`unresolved` 为跨函数/泛型调用保守标记，非已解析锁边；含 `serverMutex`/`spacesMu`/`heartbeatIndexMu`/`addrMu`，2027-01-01 工作树已移除 `callbackCfgMu` 并含 PF-01/02/03/04/05/12 等新增锁节点；`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`） |
| [`scope_boundaries.md`](design/scope_boundaries.md) | 项目范围边界记录（服务端 AUTH ACK/会话恢复等非框架待办项） |
| [`design_issues_report.md`](design/design_issues_report.md) | 首轮设计问题审查报告 |
| [`design_issues_report_round2.md`](design/design_issues_report_round2.md) | 第二轮设计问题审查报告 |
| [`design_issues_report_round3.md`](design/design_issues_report_round3.md) | 第三轮设计问题审查与后续修复状态 |
| [`design_issues_report_round4.md`](design/design_issues_report_round4.md) | 第四轮设计问题审查与修复记录 |
| [`design_issues_report_round5.md`](design/design_issues_report_round5.md) | 第五轮设计问题审查（2026-12-24，10 个只读子代理并行；P1 9 条/P2 约 25 条/P3 约 30 条；顶部已追加 F1–F9 修复状态，历史正文保留） |
| [`design_issues_fix_plan_round5.md`](design/design_issues_fix_plan_round5.md) | 第五轮问题修改方案（F1–F9 批次：握手安全边界、协议配置契约、关闭/重连、所有权/异步广播/Space、internal 原语、TLS/代理、门禁工具链、测试稳定性、文档证据） |
| [`design_issues_report_round6.md`](design/design_issues_report_round6.md) | 第六轮架构设计审查（2026-12-30，基线 `f097286`/v2.2.1，只读审查；P1 3 项/P2 4 项/P3 2 项：上帝对象与状态投影、双写模型、配置模式矩阵、协议协商重复、测试缝与测试专用生产代码、空间适配层、lockgraph 未解析盲区、白盒测试耦合、文档漂移；顶部含 2027-01-01 后续实施备注：A1–A7 均已实施（A1 决策文档、A2 shared negotiation/配置校验收敛、A3 hooks、A4 状态投影收敛、A5 适配层收敛、A6 lockgraph/文档数字门禁、A7 公共契约测试）；历史审查正文保留） |
| [`architecture_single_track_decision_2027-01-01.md`](design/architecture_single_track_decision_2027-01-01.md) | 架构决策（2027-01-01，A1）：写路径单轨化方向（根包/connect、writer_pool/SendQueue/single_writer 去留），opt-in/诊断模式退场清单与条件（保留/转正/删除/待证据分类）、迁移回滚与责任/评审触发；未定项待评审，不改默认值、不编造测量/签核 |
| [`post_v2_release_readiness_2026-12-27.md`](design/post_v2_release_readiness_2026-12-27.md) | v2 发布前本地可落地评估与签核清单（`Server.Task`/`LegacySelfCallDetection`/脱敏解包/lockgraph unresolved/benchstat 基线兼容性评估；生产 shadow、mTLS-SNI 长稳、专项 profile、正式评审签核清单） |
| [`migration_rollback_review_2026-12-27.md`](design/migration_rollback_review_2026-12-27.md) | v2 迁移/回滚复核清单（汇总 `v2_breaking_changes.md`/`defaultization_evidence.md` §6/`p6_profiling.md` §9/`CHANGELOG.md` 资产；回滚开关、本地核对命令与“本地已核对 vs 正式评审签核待办”清单；不构成批准/签核） |
| [`release_signoff_preprod_gray_soak_2026-12-28.md`](design/release_signoff_preprod_gray_soak_2026-12-28.md) | 生产前灰度/长稳本地验证记录（本地 shadow ramp、TLS/mTLS/SNI 库级 12/12 race、证书热更新 16 次 soak、回滚 §3 复跑、历史 50k 10m soak r3 已 PASS；当前提交 50k soak 已 PASS（修正 `-server-duration 780s` 重跑）；CI run `52328910217` 9/9 全通过（含 `faultinject`/`leak` 修复）；ubuntu-latest 基线已于 2026-12-29 关闭；生产 shadow/部署侧 mTLS-SNI 长稳/正式独立评审仍为外部未完成；与 `release_signoff_v2.1.0.md` §5 对应；ubuntu 基线与后续 50k 30m/1h soak 见 `ubuntu_baseline_generation_2026-12-29.md`、`writer_pool_soak_50k_30m_2026-12-29.md`、`writer_pool_soak_50k_1h_2026-12-29.md`） |
| [`observability_monitoring_2026-12-29.md`](design/observability_monitoring_2026-12-29.md) | 生产监控清单（ServerStats/Prometheus 关键字段、告警建议阈值、采集、排查与回滚动作；标注默认导出不含 WriterPool/SpaceManagerShadow/广播阶段指标；2026-12-31 补充 `metricsadmin` `broadcast_metrics` 开关（nil 默认开启/显式 false 关闭）与默认+WriterPool+广播指标合并说明，及可选 `callback_metrics`（nil 默认 false、显式 true 才合并 `CallbackMetricsText`），默认端点不变） |
| [`profiles_review_2026-12-29.md`](design/profiles_review_2026-12-29.md) | 专项 profile 仓库内评审确认记录（10 组 profile 覆盖项、MANIFEST 字节数/sha256 校验结果、pprof 本体一致与 19 个派生 top.txt 哈希漂移记录豁免；非外部签核） |
| [`lockgraph_unresolved_audit_2026-12-29.md`](design/lockgraph_unresolved_audit_2026-12-29.md) | lockgraph 143 个 unresolved 复核审计（2026-12-29 历史时点；历史顺序 80/42/143（tag 时点）→97/53/157（2026-12-31 L6 纳入 connect/）→98/54/157（closingGID 分片后）→100/56/157→107/59/158→119/103/200；当前工作树经 2027-01-01 实施刷新为 119 节点 / 103 边 / 200 未解析；新增 connect unresolved 见 `internal/lockgraph/README.md`） |
| [`evidence_boundaries_2026-12-29.md`](design/evidence_boundaries_2026-12-29.md) | 证据边界声明（本地 loopback/N100、规模与时长、10m 非 30m、历史 commit/Go 版本、非生产 SLA/非正式签核边界汇总） |
| [`prometheus_writerpool_export_2026-12-29.md`](design/prometheus_writerpool_export_2026-12-29.md) | Prometheus opt-in WriterPool/Shadow 导出（`WriterPoolMetricsText`/`WriteWriterPoolMetrics` 28 项指标，不自动注册/默认输出不变） |
| [`release_gate_local_verification_2026-12-29.md`](design/release_gate_local_verification_2026-12-29.md) | release.yml 本地等价复核记录（releasecheck/lockgraph/coverage/leak/vulncheck/race/faultinject；2026-12-29 后续远端 `Release Gate` run `52514471246` 已实跑 5/5 success，修复 go mod download 预热；仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`） |
| [`signoff_gap_audit_2026-12-29.md`](design/signoff_gap_audit_2026-12-29.md) | 生产前未关闭缺口独立核对审计（外部阻塞项/性能 SLO 未闭环项/已关闭项/文档不一致清单与证据） |
| [`ubuntu_baseline_generation_2026-12-29.md`](design/ubuntu_baseline_generation_2026-12-29.md) | ubuntu-latest 固定环境 benchstat 基线自动生成（nightly 失败诊断、`bench-baseline.yml` 设计/触发/取回流程、本地验证与边界） |

### 性能优化（`docs/performance/`）

| 文档 | 内容 |
|---|---|
| [`performance_optimization_analysis.md`](performance/performance_optimization_analysis.md) | 性能优化分析、实施状态、基准对比与剩余限制（历史基准 `920be12`；顶部含 2026-12-24 当前状态） |
| [`performance_optimization_safety_plan.md`](performance/performance_optimization_safety_plan.md) | 高风险遗留性能项的安全方案与实施状态（历史基线 `2df6367`；顶部含当前完成对照） |
| [`performance_optimization_next_batch_plan.md`](performance/performance_optimization_next_batch_plan.md) | Batch 3 实施方案、冻结契约与实施状态（历史基线 `a62472f`/`a1ca29e`/`920be12`；顶部含当前完成对照） |
| [`performance_optimization_next_batch_review.md`](performance/performance_optimization_next_batch_review.md) | Batch 3 专项评审记录与调整路线（历史评审记录；顶部含当前完成对照） |
| [`map_pool_sharding_plan.md`](performance/map_pool_sharding_plan.md) | Map/Pool 分片设计、profile/基准门禁与分阶段实施路线（2027-01-01 工作树起 `ws.NewMap` 默认 16 分片、`server_clients_shards` 默认 16，显式 0/1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片；Pool 分片仍 opt-in） |
| [`remaining_plans_status.md`](performance/remaining_plans_status.md) | 剩余未实施方案整合状态（代码基线 `572fdbd`；已实施/opt-in/文档实现差异/已解冻重规划/范围外与推进顺序；待办/发布流程项见顶部状态块与 `design/remaining_batches_blockers.md`） |
| [`config_profiles_load_validation_2026-12-24.md`](performance/config_profiles_load_validation_2026-12-24.md) | 安全/性能配置模板真实压测记录（16 客户端/10s/10k msg/s 广播；结果对比、资源/泄漏观测与原始证据引用） |
| [`config_profiles_connection_ramp_2026-12-24.md`](performance/config_profiles_connection_ramp_2026-12-24.md) | 安全/性能配置模板连接数爬坡压测方案与记录（100→20000 档；容量、延迟、资源、失败定位与原始证据引用） |
| [`next_optimization_plan_2026-12-24.md`](performance/next_optimization_plan_2026-12-24.md) | 基于压测/爬坡证据的后续优化方案（含 P0-1 无排序内部热路径决策、P0 快照/分配/发送路径、P1 TLS 爬坡与广播尾延迟/每连接资源、P2 压测工具与 CI/发布收尾、文档检查与 §7 实施记录、§8 2026-12-27 后续实施） |
| [`independent_process_observation_2026-12-27.md`](performance/independent_process_observation_2026-12-27.md) | P1-3 独立进程观测与容量估算（loadtest `-role server\|client` 拆分方法、每连接 goroutine 来源、容量公式/误差、目标机建议与 2026-12-27 10k/20k 实测结果 §4.3） |
| [`performance_config_50k_upper_bound_2026-12-27.md`](performance/performance_config_50k_upper_bound_2026-12-27.md) | 性能配置 50k 连接上限评估（独立进程 100→50,000 爬坡实测、`-source-ips`/`-max-goroutines` 工具补充、资源/延迟/CPU/内存余量与生产分档建议、证据 `testdata/bench/independent-ramp-performance-50k-2026-12-27-*`） |
| [`writer_pool_architecture_2026-12-27.md`](design/writer_pool_architecture_2026-12-27.md) | P1-2 B-next writer 池架构设计与实施状态（P0/P1/P2 已实现，opt-in 默认关闭：固定 worker + per-client 单写所有权/token 去重 + 批处理/有界溢出 + 池 Stats + loadtest 写模型；10k/20k A/B 未达原 20ms/100ms 目标；P3 50k pool4 复测 WriteErrors=0/WriteCloseErrors=0、pool8 10k/20k、慢消费者矩阵 3/3 + 压力 2/2 已补，长稳 soak 与 pool8/16 50k 待后续；2026-12-29 已补 30m/1h r2 soak 与 pool16 50k） |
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
| [`security_scale_ramp_validation_2026-12-27.md`](performance/security_scale_ramp_validation_2026-12-27.md) | P1-1 security-scale 10k 安全爬坡手工入口验证记录（`WS_SCALE_RAMP=1`；推荐 16 worker/auth_timeout 30s、实测 10k 100% 认证/0 错误/广播完整与资源边界） |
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
| [`prf2_defaultization_decision_2026-12-31.md`](performance/prf2_defaultization_decision_2026-12-31.md) | PRF-2 默认化决策表（2026-12-31 草案：当时全部 NO-GO 为历史决策；2027-01-01 用户授权工作树实施已翻转 heartbeat=index、shared single charge=true、server_clients_shards=16/NewMap 16、on_connect_combined_quota=true，writer 池/异步广播等仍关闭；含证据/回退/门禁） |
| [`prf6c_signoff_template_2026-12-31.md`](performance/prf6c_signoff_template_2026-12-31.md) | PRF-6c 独立签核与证据归档模板（独立 driver 主机/真实网络/TLS/Nginx/目标硬件清单、硬件指纹、loadtest/soak 命令与产物清单、PF-14/SLO §9 未关闭项；状态：待外部签核/未完成，不伪造 PASS；2027-01-01 已补齐 §4.2–§4.5 跨主机拆分、perconn/pool4 对照、`-server-duration 0`+显式停止/rc、`check_loadtest --role client/--role server`、证书轮换/Nginx/manifest/指纹等文档与脚本校验；生产 shadow/灰度清单已补至模板 §4.6（2027-01-01）；外部实跑/独立签核仍未完成） |
| [`remaining_items_disposition_2026-12-31.md`](performance/remaining_items_disposition_2026-12-31.md) | 剩余项处置记录（含 2027-01-01 工作树后续实施同步）：PF-01/02/03/04/05/07/08/09/10/11/12 已实施子项、PF-02 完整 Option C、PF-03/11 后续模式与根包 `write_engine.go` P2、Round6 A1–A7、PRF-6c §4.6 模板与默认翻转/回退记录；仍延后/未启用项（FramePool 默认自动接入、P4 旧路径删除等）与外部环境 NOT EXECUTED 清单；仓库内处置，非外部签核 |
| [`deferred_design_review_2026-12-31.md`](performance/deferred_design_review_2026-12-31.md) | 延后项设计评审汇总（历史评审原文 + 2027-01-01 后续实施备注）：PF-01/02/03/04/05/07/08/09/10/11/12 已实施子项（含 PF-02 完整 Option C、PF-03/11 后续模式、根包 write_engine P2）、Round6 A1–A7 状态、仍延后/未启用项、PRF-2 历史 NO-GO 与默认翻转、PRF-6c §4.6 外部模板/外部 NOT EXECUTED；明细见 [`design_reviews/`](performance/design_reviews/) |
| [`pf03_pf11_refactor_proposal_2027-01-01.md`](performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md) | PF-03/PF-11 方案评估与重构提案（2027-01-01，仓库内记录；后续工作树已实现 opt-in 子集：single_writer/WritePool/TimerScheduler/RCU 客户端集合/断线 outbox，并补 `AuthGateMode`/`WriteBatchMode`（仅 single_frame，framed_batch 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复及根包 `write_engine.go` P2；默认仍 legacy/同步）：写引擎/RCU 客户端集合/共享定时器方案、阶段/验证/回退口径 |
| [`p0_state_machine_validation_matrix_2027-01-01.md`](performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md) | P0 状态机/非法边矩阵与差分/故障注入/线格式测试矩阵（2027-01-01，仓库内形式化与测试映射；含 `connect/p0_*_test.go` 专项测试：直接状态/非法边、有界确定性事件穷举、有限状态空间闭包、多连接/共享 Server 交错、紧凑帧/TLS 与 payload 0..64 全字节偏移短写、AUTH 1..16 全偏移、payload 边界尺寸/超时/半关闭、特殊自定义 conn、回调重入/writer 自等待 guard、GID 复用/多 Server 清理、受检 conn 写入并发、原始帧捕获/TCP/TLS 分片与保序丢包模拟；`.github/scripts/p0_matrix_check.py` 校验测试/链接一致性，`.github/scripts/p0_network_fault_harness.py` 生成外部 netem/pcap 命令计划（未执行）；非执行结果/PASS/签核，§4.1 阈值与任意调度交错/所有 payload 尺寸 × 偏移等缺口仍保留） |
| [`p0_threshold_final_approval_2027-01-01.md`](performance/design_reviews/p0_threshold_final_approval_2027-01-01.md) | P0 §4.1 阈值最终批准记录（负责人 2027-01-01 采纳提案全部建议值，覆盖 T-01–T-09/Q-1–Q-7；不构成实测 PASS/外部签核/默认切换/P4 授权） |
| [`p4_readiness_blockers_2027-01-01.md`](performance/design_reviews/p4_readiness_blockers_2027-01-01.md) | P4 就绪阻断清单（由 `p0_p4_readiness.py` 导出；原 22 项经负责人条件签名（B02–B09）、最终阈值批准（B01/B10/B11）、硬门禁证据归档（B15/B16/B21/B22）与基线状态更新（B20）后当前 6 项（B12–B14、B17–B19），含“发布相关”B12–B14/B17–B18；P4/默认切换仍阻断，不构成批准/替代签核） |
| [`p4_blocker_progress_summary_2027-01-01.md`](performance/design_reviews/p4_blocker_progress_summary_2027-01-01.md) | P4 阻断项进展摘要（2027-01-01；当前仍 BLOCKED 6 项，含 full-window 本地摘要、灰度证据框架、rollback drill 与剩余解除条件；非批准/签核） |
| [`p4_round_test_tasks_2027-01-01.md`](performance/design_reviews/p4_round_test_tasks_2027-01-01.md) | 本轮测试/证据实施清单（2027-01-01；仅 T-01..T-07，测试/压测/门禁可推进项；非测试/外部/发布项已移出；不构成 P4 批准/默认切换/PASS/外部签核） |
| [`p4_round_non_test_actions_2027-01-01.md`](performance/design_reviews/p4_round_non_test_actions_2027-01-01.md) | 本轮非测试项（2027-01-01；真实灰度/外部验证/签核/最终删除/发布等 N-01..N-07，不能由本地测试替代，不构成批准/PASS/签核） |
| [`p4_external_validation_evidence_2027-01-01.md`](performance/design_reviews/p4_external_validation_evidence_2027-01-01.md) | B17/B18 外部验证与签核证据说明/模板（2027-01-01；模板与只读校验器 `p0_external_evidence_check.py`；当前 NOT EXECUTED/24 项不完整仍阻断，不伪造签名/哈希） |
| [`p4_external_evidence_template_2027-01-01.json`](performance/design_reviews/p4_external_evidence_template_2027-01-01.json) | B17/B18 外部验证证据 JSON 模板（2027-01-01；`status=NOT_EXECUTED`，供 `p0_external_evidence_check.py` 只读校验，外部执行产物/哈希/签核待填，不伪造） |
| [`p4_gray_window_evidence_2027-01-01.md`](performance/design_reviews/p4_gray_window_evidence_2027-01-01.md) | B14 灰度窗口证据说明与模板（2027-01-01；模板/只读校验器 `p0_gray_window_check.py`；真实 0 窗口/0 天仍阻断，不伪造日期/指标/签核） |
| [`p4_gray_window_evidence_template_2027-01-01.json`](performance/design_reviews/p4_gray_window_evidence_template_2027-01-01.json) | B14 灰度窗口证据 JSON 模板（2027-01-01；`status=NOT_EXECUTED`，供 `p0_gray_window_check.py` 只读校验，真实窗口/指标/签核待填，不伪造） |
| [`p0_threshold_review_packet_2027-01-01.md`](performance/design_reviews/p0_threshold_review_packet_2027-01-01.md) | P0 §4.1 阈值四角色评审包草案（2027-01-01，DRAFT 未批准/未签核；阈值/窗口/签字栏空白 TBD，不覆盖既有 Tier A/B/C/D 冻结 SLO，不构成 PASS 或默认切换） |
| [`p0_reproducible_baseline_2027-01-01.md`](performance/design_reviews/p0_reproducible_baseline_2027-01-01.md) | P0 可复现基线与环境固定说明（2027-01-01，`p0_baseline_manifest.py` 指纹/命令清单与 PRF-1 入口；不含新实测数值或外部签核，§4.1 阈值/P4/外部项仍未完成） |
| [`pf03_pf11_refactor_proposal_review_2027-01-01.md`](performance/design_reviews/pf03_pf11_refactor_proposal_review_2027-01-01.md) | PF-03/PF-11 重构提案多子代理核对记录（2027-01-01，只读，未实施）：核对通过项、高/中优先级待关闭项（兼容映射/写所有权/AUTH/关闭/批量/lease/回调/RCU/重入检测/定时器/重连代际/验证回滚等）与文档修订记录 |
| [`deferred_design_reviews_verification_2027-01-01.md`](performance/design_reviews/deferred_design_reviews_verification_2027-01-01.md) | 其他未实施方案多子代理核对/修订记录（2027-01-01，含后续实施备注）：PF-01/02/03/04/05/07/08/09/10/11/12 已实施子项、默认翻转/回退与仍延后/未启用项、PRF-2/6c 核对与外部仍 NOT EXECUTED |
| [`pf02_heartbeat_lock_split_review_2027-01-01.md`](performance/design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md) | PF-02 心跳索引 `heartbeatIndexMu` 锁拆分独立设计评审（2027-01-01，仓库内；评审原文保留）：常规读锁快照与常规 rebuild 锁外 swap、token 耗尽/compat 例外路径、锁序/快照/token/重连关闭/epoch 不变量、A/B/C 选项、风险/迁移/回滚/验证；顶部后续实施备注：已实施完整 Option C（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 原子快照成对发布 idx/compat/generation/epoch；token 耗尽/rebuild/journal/rearm/drop/fallback 保留；`heartbeat_index_split_publication_test.go`）与 `heartbeat_scan_mode` 默认 index（显式 legacy/shadow 回退） |
| [`callback_lifecycle_review_2026-12-31.md`](performance/design_reviews/callback_lifecycle_review_2026-12-31.md) | PF-12 回调生命周期设计评审（历史原文 + 2027-01-01 后续实施备注：移除 callbackCfgMu/公开 OnBinaryMessage 字段、SetOnBinaryMessage/BinaryRouter 唯一路径、combined quota 默认开启、client_error_report_mode 默认 sync/显式 async） |
| [`connect_write_and_clients_review_2026-12-31.md`](performance/design_reviews/connect_write_and_clients_review_2026-12-31.md) | PF-03/PF-11 connect 写与客户端集合设计评审（历史原文 + 2027-01-01 opt-in 实施备注：single_writer/WritePool/TimerScheduler/RCU 客户端集合/断线 outbox，默认仍 legacy/同步） |
| [`defaultization_review_2026-12-31.md`](performance/design_reviews/defaultization_review_2026-12-31.md) | PRF-2 默认化候选设计评审（历史 NO-GO + 2027-01-01 用户授权默认翻转/回退备注） |
| [`external_validation_review_2026-12-31.md`](performance/design_reviews/external_validation_review_2026-12-31.md) | PRF-6c 外部验证/签核计划设计评审（外部项保持 NOT EXECUTED，不伪造 PASS） |
| [`lock_domain_and_sharding_review_2026-12-31.md`](performance/design_reviews/lock_domain_and_sharding_review_2026-12-31.md) | PF-01/PF-04/PF-05 锁域与分片设计评审（历史原文 + 2027-01-01 实施备注：32 分片/CheckMembers、预算 16 分片+single charge 默认 true、默认分片 16/NewMap 16、Registry 多锁域） |
| [`writer_pool_and_async_review_2026-12-31.md`](performance/design_reviews/writer_pool_and_async_review_2026-12-31.md) | PF-08/PF-07 剩余设计评审（历史原文 + 2027-01-01 实施备注：writer_pool 启用时 PF-08 快慢/优先级/老化/驱逐、auth 队列/结果聚合/最小堆超时轮） |
| [`zero_copy_and_protocol_review_2026-12-31.md`](performance/design_reviews/zero_copy_and_protocol_review_2026-12-31.md) | PF-09/PF-10 零拷贝与协议设计评审（历史原文 + 2027-01-01 实施备注：protocol view/池化 API、FramePool 加固、logsample 16 分片锁；默认自动接入仍未启用） |
| `.github/scripts/p0_baseline_runs.py` | P0 多轮基线运行编排器（默认 dry-run，10 轮/50k/TLS 需显式 --execute；汇总仅本地，不声称完整基线/外部签核） |
| `.github/scripts/p0_p4_readiness.py` | P4/默认切换/四角色签核就绪度检查（只读，输出阻断清单；不删除旧路径、不切默认、不代签） |
| `.github/scripts/p0_hard_gate_archive.py` | P0 pinned 硬门禁执行/归档（默认 dry-run；execute 才运行；输出 summary/logs/manifest；不构成外部签核） |
| `.github/scripts/p0_p4_candidate_manifest.py` | P4 删除/默认切换候选只读清单（当前全 NOT_READY；不删除/不切默认，输出限制在仓库外） |
| `.github/scripts/p0_baseline_archive.py` | P0 本地基线摘要归档/脱敏（仅 summary/report/metrics/hardware；生成 manifest.sha256/archive.json；不执行压测/不构成外部签核） |
| `.github/scripts/p0_threshold_packet_check.py` | P0 阈值评审包 draft-only 一致性检查（DRAFT/未批准/未签核标记、T-01..T-09、四角色空白签核、链接/伴随文档/证据字段/当前 lockgraph 数字；不构成签核） |
| `.github/scripts/p0_matrix_check.py` | P0 矩阵文档一致性检查（校验引用的 Test* 函数存在、相对链接有效、必需章节/命令/P0 测试文件与阈值评审包存在；支持 `--self-test`；接入周期 workflow 与 manifest 固定命令，不执行测试/不构成 PASS） |
| `.github/scripts/p0_scheduler_stress.py` | P0 调度变化压力脚本（GOMAXPROCS×`-cpu` 组合运行 `go test -race -shuffle=on ./connect -run TestP0`；`--self-test`/`--dry-run` 安全，非模型检查/外部签核） |
| `.github/scripts/p0_network_fault_harness.py` | P0 外部网络故障命令计划生成器（netem loss/reorder/duplicate/delay、tcpdump pcap、loadtest/check_loadtest/checksum/cleanup；`--self-test`/`--dry-run`，默认不执行特权网络变更、不构成 PASS/外部签核） |
| `.github/scripts/p0_baseline_manifest.py` | P0 基线/环境指纹清单采集（只读 JSON：HEAD/工作树 diff 哈希、Go/主机/基线输入 sha256、固定命令、环境策略；`--self-test`/`--output`；不执行压测、不产生性能数值或外部签核；周期 workflow 纳入 artifact） |
| `.github/workflows/performance-periodic.yml` / `.github/scripts/run_perf_gate.py` | PRF-1 周期性能门禁（schedule + workflow_dispatch；10k/20k 默认 perconn/legacy/sync/单分片与 pool4 对照、慢消费者矩阵、runner guard 默认 ubuntu-latest/可选自托管、失败也上传 artifact、硬件/runner 指纹与 summary/metrics.csv/report.md；脚本支持 `--dry-run`/`--self-test`） |
| `.github/scripts/check_loadtest.py` / `.github/scripts/run_slow_consumer_matrix.py` | loadtest 报告校验器（`--role {all,server,client}`）与慢消费者矩阵脚本（0/1/5/10% × workers 1/4/8/16；`--write-model {pool,perconn,both}`，默认 pool 16 组/both 32 组对照，summary/report 含 `write_model`） |
