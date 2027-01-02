# 剩余项处置记录：设计评审 / 默认化审批 / 外部环境（2026-12-31）

> **状态：仓库内处置记录（2026-12-31 历史结论 + 2027-01-01 工作树实施同步），不是外部独立评审、性能验收或生产签核。** 2026-12-31 时点剩余架构项进入延后设计评审、默认化候选全部 NO-GO、外部项待执行；**2027-01-01 用户授权工作树实施（未提交）已按下方 §2/§3 同步落地本轮 PF-01/02/03/04/05/07/08/09/10/11/12 实施与默认化（heartbeat=index、shared single charge=true、server_clients_shards=16/NewMap 16、on_connect_combined_quota=true 等），并保留显式回退。** 本文不新增测量数值、不伪造 PASS/签名；外部环境与正式签核项仍为 NOT EXECUTED。
>
> - 当前代码基线：`e24faca` + 本轮未提交工作树实现
> - 当前 lockgraph：119 节点 / 103 边 / 197 未解析（上一轮 100/56/157、98/54/157 为历史）
> - 关联方案：[`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) §10/§11
> - 关联决策表：[`prf2_defaultization_decision_2026-12-31.md`](prf2_defaultization_decision_2026-12-31.md)
> - 关联外部模板：[`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md)
> - 关联 P0 基线说明：[`design_reviews/p0_reproducible_baseline_2027-01-01.md`](design_reviews/p0_reproducible_baseline_2027-01-01.md)
> - 关联 P0 状态机矩阵：[`design_reviews/p0_state_machine_validation_matrix_2027-01-01.md`](design_reviews/p0_state_machine_validation_matrix_2027-01-01.md)
> - 关联 P0 阈值评审包草案：[`design_reviews/p0_threshold_review_packet_2027-01-01.md`](design_reviews/p0_threshold_review_packet_2027-01-01.md)
>
> **2027-01-01 文档同步（未提交；仅状态/索引同步，不新增测量、PASS、签名或外部签核，仍不是完整基线）**：
> - **路由 API**：[`router.go`](../../router.go) 新增 `BinaryRouter.Handle`（`Use` 同语义别名）与 `BinaryRouter.Merge(other, overwrite)`，新增 `TextRouter`（按文本 `EventMessage.event_name` 路由，可 `BindServer` 接入 `OnTextMessage`）与 `MessageRouter`（统一持有 `Binary`/`Text`，底层仍分别接入 `SetOnBinaryMessage`/`OnTextMessage`，不是单一消息表；`OnEventMessage` 优先级高于 `TextRouter`）。旧表述“仅 `SetOnBinaryMessage`/`BinaryRouter.BindServer`”仅适用于二进制入口；不再有“TextRouter/MessageRouter 不存在”的当前状态说法。
> - **Kratos 规范对齐与示例（2027-01-01 工作树补充）**：根包新增 `Server.StartHandlerOnly`（不绑定监听的 handler-only 生命周期；`Addr()` 为空、`Endpoint()` 返回状态错误）；`adapters/kratos` 新增 `MountedServer`（`Start` 委托 `StartHandlerOnly`、不实现 `Endpoint()`）/`StandaloneServer`（`transport.Server` + `Endpointer`，`Endpoint()` 复用根包 `Server.Endpoint()`，自定义 TLS/证书文件为 `wss://`）与 `Handler` 明确 WS 升级意图 Hijacker 预检查；[`example/kratos-separate`](../../example/kratos-separate/README.md) 改为 `kratos.App` + `StandaloneServer`（三套独立入口；WS 不使用 `Register/RegisterPath` 混挂路由）；新增 [`example/kratos-http`](../../example/kratos-http/README.md)（混合挂载：`RegisterPath` + `MountedServer` + `khttp.Filter` 非包装式 `X-Demo-Token` 鉴权，无隐藏 listener）；实施/验证记录见 [`kratos_conformance_2027-01-01.md`](../design/kratos_conformance_2027-01-01.md)。`example/` 当前配置默认已与 2027-01-01 工作树默认同步（`heartbeat_scan_mode=index`、`shared_payload_single_charge=true`、`server_clients_shards=16`、`on_connect_combined_quota=true`、`client_error_report_mode=sync`）。示例/配置不构成生产部署或外部验证。
> - **P4 本轮文档拆分**：测试/证据项见 [`design_reviews/p4_round_test_tasks_2027-01-01.md`](design_reviews/p4_round_test_tasks_2027-01-01.md)（T-01..T-07），非测试/外部/发布项见 [`design_reviews/p4_round_non_test_actions_2027-01-01.md`](design_reviews/p4_round_non_test_actions_2027-01-01.md)（N-01..N-07）；进展与阻断见 [`design_reviews/p4_blocker_progress_summary_2027-01-01.md`](design_reviews/p4_blocker_progress_summary_2027-01-01.md) 与 [`design_reviews/p4_readiness_blockers_2027-01-01.md`](design_reviews/p4_readiness_blockers_2027-01-01.md)。**P4 仍 BLOCKED 6（B12–B14、B17–B19）**，旧路径未删除、默认未切换；本轮 P4 实施文档已按测试/非测试拆分，不再混列外部项。
> - **已有本地证据（仓库内/本地 loopback，不是外部证据、完整基线或外部签核）**：旧开关回退演练 `testdata/bench/p0-rollback-drill-2027-01-01/`、硬门禁 r3 `testdata/bench/p0-hard-gate-2027-01-01-r3/`、default 路径 10k/20k/50k/TLS 10k 各 1 轮 full-window（`testdata/bench/p0-full-window-*-11m-2027-01-01/` 与 `testdata/bench/p0-full-window-analysis-2027-01-01/`）、10k/20k/50k(default)/TLS 10k 短 hold 10 轮（`testdata/bench/p0-baseline-runs-*-10r-2027-01-01/`）、慢矩阵 pool/perconn 16/16（`testdata/bench/p0-slow-consumer-matrix-2027-01-01/`、`testdata/bench/p0-slow-consumer-matrix-perconn-2027-01-01/`）。真实生产灰度（B14）、独立 driver/真实网络/目标硬件/生产 shadow 外部验证（B17）、外部正式签核（B18）仍 NOT EXECUTED；完整基线（B19）仍未完成。
> - **历史时点说明**：下方 2027-01-01 早期段落中“未做 10 轮/50k/TLS/完整统计”“单次 10k/20k 冒烟”等为当时快照，保留原样；当前状态以本同步条与上述 P4 拆分/进展文档为准。

## 0. 结论摘要

1. **2027-01-01 工作树实施范围（未提交，用户授权）**：PF-01 spacemanager 32 分片/CheckMembers/广播批量复核与版本回退精确路径；PF-02 心跳 compat 不可变快照+token 耗尽重建 journal/锁外 build/写锁 swap 且完整 Option C（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）已实施、`heartbeat_scan_mode` 默认 index；PF-03/11 connect opt-in single_writer/WritePool/TimerScheduler/RCU 16 分片客户端集合/有界 outbox 及后续 `AuthGateMode`/`WriteBatchMode`（仅 single_frame，framed_batch 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复（默认 legacy/同步）；根包 `write_engine.go` P2 统一写排空/结算/关闭/lease/错误核心（writer_pool 默认仍 false）；Round6 A1–A7 已落地（协议协商共享、hooks 收敛、状态投影收敛、space_adapter 去重、lockgraph A6、外部契约测试）；PRF-6c 模板 §4.6 已补生产/预发长期 shadow 与灰度清单（外部仍 NOT EXECUTED）；PF-04 全局预算 16 分片+64KiB 批量 credit 且 `shared_payload_single_charge` 默认 true；PF-05 `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片、Registry `mu -> tokensMu -> resMu` 多锁域；PF-07 auth 队列/结果收敛聚合/最小堆超时轮；PF-08 writer_pool 启用时默认快慢队列/优先级/老化/慢写驱逐（池默认仍 false）；PF-09/10 protocol 池化/view API+FramePool 加固+logsample 16 分片锁（默认自动接入未启用）；PF-12 移除 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段、`SetOnBinaryMessage`/`BinaryRouter` 唯一路径、`on_connect_combined_quota` 默认开启、`client_error_report_mode` 默认 sync/显式 async。仍延后/未启用见各表与 §2 备注。
2. **默认化（历史 NO-GO + 2027-01-01 用户授权翻转）**：2026-12-31 全部 NO-GO 为历史决策；2027-01-01 工作树已翻转 `heartbeat_scan_mode` 空值→`index`、`shared_payload_single_charge`→`true`、`server_clients_shards`→`16`、`ws.NewMap`→默认 16 分片、`on_connect_combined_quota`→`true`（均保留显式回退）；`writer_pool_enabled`、`space_broadcast_async_enabled`、`log_sample_enabled`、`callback_control_enabled`、`stop_notify_mode`、connect `SendQueue.Enabled`、FramePool 自动接入、TLS 相关/默认 Prometheus 扩展导出仍保持关闭或 opt-in。
3. **外部环境项：NOT EXECUTED（待外部执行/签核）**。独立 driver、真实网络、TLS/mTLS/SNI/Nginx、目标硬件、生产 shadow、生产灰度、正式独立评审均不在仓库内闭环，仍不得写成 PASS/对外 SLA。
4. **已实施项不回收与验证边界**：PRF-1 周期门禁、PRF-2 启动诊断、PRF-5 矩阵对照、PRF-6b `callback_metrics` opt-in、PRF-6c 模板/脚本、2026-12-31 低风险子集及 2027-01-01 工作树实施保留；工作树为未提交改动，验证均为仓库内本地验证声明（原始日志未归档），不构成外部 PASS/签核。
5. **P0 前置交付进展（2027-01-01，工作树未提交）**：P0 基线/环境固定脚本与说明、P0 状态机/非法边/差分/故障注入/线格式测试矩阵、`connect/p0_*_test.go` 专项测试（`p0_state_machine_edges_test.go`、`p0_state_machine_model_test.go`、`p0_state_space_model_test.go`、`p0_short_write_faultinject_test.go`、`p0_short_write_sweep_faultinject_test.go`、`p0_payload_timeout_faultinject_test.go`、`p0_custom_conn_test.go`、`p0_write_ownership_test.go`、`p0_wire_capture_test.go`、`p0_wire_fragmentation_test.go`、`p0_wire_loss_retransmit_test.go`、`p0_callback_reentry_faultinject_test.go`、`p0_owner_gid_stress_test.go`、`p0_payload_full_sweep_faultinject_test.go`、`p0_multiconn_interleave_test.go`、`p0_writer_callback_guard_test.go`、`p0_payload_tls_full_sweep_faultinject_test.go`、`p0_syscall_conn_test.go`、`p0_multiconn_faultinject_test.go`、`p0_slow_consumer_matrix_test.go`、`p0_payload_large_sweep_faultinject_test.go`、`p0_close_drain_race_test.go`、`p0_payload_all_sizes_sweep_faultinject_test.go`、`p0_reconnect_faultinject_test.go`、`p0_payload_129plus_tls_combo_faultinject_test.go`、`p0_state_space_combined_test.go`、`p0_server_stop_faultinject_test.go`）、`.github/scripts/p0_matrix_check.py` 矩阵一致性校验、P0 阈值评审包草案（[`design_reviews/p0_threshold_review_packet_2027-01-01.md`](design_reviews/p0_threshold_review_packet_2027-01-01.md)，未批准）已落地；CI `performance-periodic.yml` 在 artifact 中生成 `baseline_manifest.json`，但尚无完整有效新实测基线（2027-01-01 初始本地 10k 冒烟因默认 `max_concurrent_on_connect=64` 突发 OnAuth 拒绝失败，已修复 `run_perf_gate.py` 固定 `max_concurrent_on_connect>=1024`；修复后单次 10k/20k default/pool4 冒烟 PASS/0 错误，10k/20k 四场景 gate 与慢矩阵 16/16 本地 PASS（摘要见 `testdata/bench/p0-*2027-01-01/`），但仅单次本机 loopback、5s hold、未做 10 轮/50k/TLS/完整统计，非完整基线/外部签核）。**P0 仍开放**：§4.1 四角色阈值确认（TBD）、固定环境真实基线测量、矩阵 §6 剩余缺口（任意 goroutine 调度/多连接交错模型检查、所有 payload 尺寸 × 偏移组合与 TLS record 长度/超时重试组合、外部特殊 conn、真实 pcap/真实网络丢包乱序重传）、P4 旧路径删除判据未满足；P0/connect 相关默认翻转仍保持未切换，默认行为/公开 API/协议不变，外部项仍 NOT EXECUTED；本轮不新增 PASS/外部签核。详见下方附注与矩阵 §4/§6。（2027-01-01 历史快照说明：上述“单次 10k/20k 冒烟/未做 10 轮/50k/TLS/完整统计”为较早时点；更晚本地证据与 P4 拆分状态见顶部 2027-01-01 文档同步条，外部项仍 NOT EXECUTED。）

## 1. 处置口径

| 处置状态 | 含义 | 是否修改代码/默认 |
|---|---|---|
| 已实施 | 本轮工作树已落地且通过门禁 | 已改，默认不变 |
| 延后设计评审 | 方向成立，但前置设计/不变量/锁域/证据不足 | 不改，保持现状 |
| NO-GO | 本轮明确不批准（通常为默认翻转或高风险语义变化） | 不改，保持现状 |
| 待外部执行 | 必须真实环境、目标硬件或人工签核 | 仓库内不执行 |

## 2. 设计评审结论（剩余架构项）

| 项 | 当前状态 | 处置 | 前置条件/触发条件 | 备注 |
|---|---|---|---|---|
| PF-01 Manager/广播 Manager 分片、跨成员批量复核 | 已实施（2027-01-01 工作树未提交：`internal/spacemanager` 32 分片，`Manager.mu` 协调跨空间/反向索引/父子，`spaceShard.mu` 读路径；`CheckMembers` 批量复核；`space_adapter.go`/`space.go` 广播批量复核与版本回退精确路径；新增 pf01 测试） | **已实施** | 保持跨空间事务不变量/锁序与 race/lockgraph 门禁 | 不再计为延后项；广播批量复核为预检，最终发送仍精确锁内复核 |
| PF-02 心跳索引默认化、全局 `heartbeatIndexMu` 拆分 | 已实施/默认化（2027-01-01 工作树未提交：`heartbeat_scan_mode` 空值默认 `index`；add/remove 常规与 compat 不可变快照 + 目标 shard 锁；token 耗尽重建 journal/锁外 build/写锁 swap；新增 `heartbeat_index_lock_split_test.go` 等） | **默认翻转已实施（用户授权）；完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）；P4 旧路径删除按提案判据未执行** | 显式 `legacy`/`shadow` 回退保留；生产 shadow/外部证据仍待补 | 默认已改 `index`（历史“默认仍 legacy”为 2026-12-31 时点）；完整 Option C 与 Option B 长期方向见 [`design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md`](design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md) |
| PF-03 connect 持锁网络写/慢写策略 | 已实施 opt-in（2027-01-01 工作树未提交：`WriteEngineMode=single_writer` 单写引擎、`WritePool`/`NewSharedWritePool`、`TimerScheduler`/`NewTimerScheduler`，同步 Send 等待真实写结果，AUTH/Ping/Pong/心跳/owned 统一写顺序；默认仍 legacy/同步语义） | **opt-in 实施完成；默认不切换** | 公开同步 Send 契约保持；显式 opt-in 灰度/回退到 legacy | 新增 `connect/pf03_pf11_impl_test.go` 等；后续新增 `AuthGateMode`（`legacy_compat`/`unified_gate`）、`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）、`ReconnectSupervisorMode=supervisor`（会话代际 fencing+集中定时器重连）；默认行为不变 |
| PF-04 全局预算计数分片、共享单次计费默认化 | 已实施/默认化（2027-01-01 工作树未提交：全局预算 16 分片 + 64KiB 批量 credit，精确 limit/守恒/异常语义；`shared_payload_single_charge` 默认 true，新增 `shared_payload_legacy_billing` 默认 false 显式回退） | **分片已实施；默认翻转已实施（用户授权），保留回退** | 仅在 `max_total_queued_bytes>0` 时有预算口径变化；预算/内存联测与迁移说明已同步 | JSON false / Go `SharedPayloadLegacyBilling=true` 回退旧逻辑；breaking/迁移见 `v2_breaking_changes.md` |
| PF-05 默认分片/注册表多锁域拆分 | 已实施/默认化（2027-01-01 工作树未提交：`server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片；JSON 显式 0/显式 1 与 `NewShardedMap(0/1)`/零值 Map 可回退单分片；Registry 固定锁序 `mu -> tokensMu -> resMu` 多锁域、`TokenInUse` 读快路径；新增测试） | **默认翻转已实施（用户授权）；显式单分片回退保留** | 混合读写长采样/pprof/外部证据仍待补 | Go 零值 0 不可与未配置区分，Go 侧回退用 1；默认分片/Map 分片已实施 |
| PF-07 异步认证深化（批处理/结果聚合/分片唤醒） | 已实施（2027-01-01 工作树未提交：固定 auth worker 池 FIFO + 结果收敛聚合/单次 settle + 按 deadline 最小堆集中超时轮/单共享 timer；保留槽位/残留/容量拒绝/fail-closed） | **本轮实施完成；默认 async 广播仍 false** | 默认 opt-in 边界保持；进一步实测/深化仍需证据 | 新增 `space_async_auth_pool_test.go` 等；不改变默认关闭 |
| PF-08 writer 池快慢隔离/慢写驱逐 | 已实施（2027-01-01 工作树未提交：启用 writer_pool 时默认新快慢队列/优先级（快配额 8 或慢老化 200ms）/慢写驱逐（老化 400ms 或慢队列容量 64 满驱逐排队 token，不抢占在途写）；内部 `legacyPolicy` 旧 FIFO 回退，公开配置不暴露） | **已实施；`writer_pool_enabled` 默认仍 false** | 仅显式启用池时生效；慢消费者/公平性/驱逐边界测试与回退保留 | 新增 pf08/fairness/faultinject/activeMu 测试；默认关闭不变，历史“无驱逐/优先级”为 2026-12-31 时点 |
| PF-09/PF-10 零拷贝、FramePool 自动接入、日志采样锁深化 | 部分实施（2027-01-01 工作树未提交：protocol 新增 `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`；FramePool 来源跟踪/防重复 Put；`internal/logsample` 16 分片锁；新增基准/测试；**默认 API 自动接入未启用**） | **协议池化 API/日志分片已实施；FramePool 默认自动接入/默认 DecodeFrame view NO-GO/未启用** | 先 profile/租约/ABA/UAF/内存安全评审；默认安全拷贝边界保持 | 剩余未启用子项不得写成默认已接入 |
| PF-11 `Clients` 切片分片、共享写池、集中时间轮、断线 outbox | 已实施 opt-in（2027-01-01 工作树未提交：`closingGID` 16 分片 + `clientIdx` O(1) 快路径；`ClientsRegistryMode=rcu` 16 分片 RCU 不可变快照集合与 Add/Remove/Snapshot/ForEach，公开 `Clients` 兼容投影；`SharedWritePool`/`TimerScheduler`/`disconnectOutbox`（默认关闭，Size 64/MaxBytes 1MiB/reject/至少一次）；后续新增 `CloseOwnerIndexMode=owner_token`（token/epoch 索引与陈旧清理）及 RCU `AddClient`/公开投影冲突修复） | **opt-in 子项已实施；默认仍 legacy/同步** | 保持公开 `Clients` 兼容与 GID/owner 语义；outbox 为显式 opt-in 至少一次语义 | 历史“共享写池/时间轮/outbox 未实施”为 2026-12-31 时点；新增 connect 测试；默认仍 legacy/同步 |
| PF-12 `callbackCfgMu` 全量原子化、OnConnect/OnAuth 残留隔离、reportError 异步策略 | 已实施/breaking（2027-01-01 工作树未提交：移除/私有化 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter.BindServer` 二进制唯一路径；文本路由另有 `TextRouter.BindServer`/`MessageRouter`，见顶部文档同步条；`on_connect_combined_quota` 默认开启；`client_error_report_mode` 默认 sync、显式 async 复用服务端有界错误队列；`client_error_report_wait_timeout_ms` 默认 500；`joinSpace` relMu 细化保留） | **已实施（用户授权）；外部签核仍 NOT EXECUTED** | 全仓 Go 引用已迁移；回退：combined 旧分开检查 JSON false/`on_connect_combined_quota_legacy`；错误上报回退 sync/省略 | 混用旧语义已不存在（公开字段已移除）；新增 binary/on_connect/report_error/text_router 测试 |
| 默认 Prometheus 端点导出 WriterPool/扩展指标 | 默认 `MetricsText`/`Handler` 已含 `ws_server_space_broadcast_*` 与 `ws_server_heartbeat_shadow_*`（`prometheus/prometheus.go:193-196,204-219`）；待评审为 WriterPool/广播阶段耗时/SpaceManagerShadow/Callback 等扩展段 | **默认导出扩展段 NO-GO；保持 opt-in/metricsadmin** | 按 PRF-2 决策评审；默认导出兼容/开销/关闭开关证据（metricsadmin 已有显式 false 关闭） | `CallbackMetrics` 仅 metricsadmin `callback_metrics` 显式 true opt-in |

## 3. 默认化审批记录（仓库内）

> **详细设计评审产物**：7 个并行子代理已完成分领域评审，汇总见 [`deferred_design_review_2026-12-31.md`](deferred_design_review_2026-12-31.md)；各领域评审文件位于 [`design_reviews/`](design_reviews/)（锁域/分片、connect、writer/async、零拷贝、回调生命周期、默认化、外部验证）。

**2026-12-31 审批结论（历史）：全部 NO-GO（当时不批准任何默认值翻转）；2027-01-01 用户授权工作树实施（未提交）已按 §2/§3 翻转 heartbeat=index、shared single charge=true、server_clients_shards=16/NewMap 16、on_connect_combined_quota=true，并保留显式回退。** 本记录不构成外部评审或生产签核；默认值以 `internal/config/config.go` 及相关默认契约测试为准（`defaultization_contract_test.go` 已同步 2027-01-01 默认断言）。

| 能力/开关 | 当前默认 | 审批结论 | 重新评审前置 |
|---|---|---|---|
| `writer_pool_enabled` | `false` | **保持关闭（不翻转）**；启用时默认 PF-08 快慢/驱逐策略，内部 legacyPolicy 回退 | PRF-1 双基线归档、慢消费者/公平性评审、Tier 口径达标、回滚演练 |
| `heartbeat_scan_mode` | 2027-01-01 起 `index`（空值归一化） | **已翻转（用户授权）**；历史 NO-GO | 显式 `legacy`/`shadow` 回退保留；生产 shadow/外部证据仍待补 |
| `server_clients_shards` / Map 分片默认 | 2027-01-01 起 `16` / `NewMap` 16 分片 | **已翻转（用户授权）**；历史 NO-GO | JSON 显式 0/显式 1、`NewShardedMap(0/1)`/零值 Map 回退单分片 |
| `space_broadcast_async_enabled` | `false` | **保持关闭（不翻转）** | 顺序/失败/可见性迁移说明、认证槽饱和证据、生产 shadow |
| `shared_payload_single_charge` | 2027-01-01 起 `true`；`shared_payload_legacy_billing` 默认 false | **已翻转（用户授权）**；历史 NO-GO | JSON 显式 false 或 Go `shared_payload_legacy_billing=true` 回退旧逻辑 |
| `log_sample_enabled` | `false` | **保持关闭（不翻转）** | 生产日志量/丢弃观察、profile、回调上下文覆盖评审 |
| `callback_control_enabled` | `false` | **保持关闭（不翻转）** | 超时残留长尾/高并发饱和证据、行为评估/迁移说明 |
| `stop_notify_mode` | `""`/有效 `sync` | **保持关闭（不翻转）** | 异步通知语义/泄漏/关闭等待证据 |
| connect `SendQueue.Enabled` | `false` | **保持关闭（不翻转）** | Wait/慢网络 profile、兼容迁移说明、回滚演练 |
| 所有权发送 / `FramePool` 自动接入 | API-only opt-in | **不批准默认接入（保持未启用）** | 租约/ABA/UAF、内存/GC profile、Release 安全评审；协议池化 API 仅显式 opt-in |
| `RequireTLS` / TLS 热更新 | `false`/`0` | **保持关闭（不翻转）** | 部署侧证书链/代理/过期窗口外部验证 |
| 默认 `prometheus.MetricsText/Handler` 扩展 | 不含 WriterPool/Shadow/广播/回调 | **保持不翻转（opt-in/metricsadmin）** | PRF-2 导出决策、兼容/开销/关闭开关评审 |

## 4. 外部环境执行清单（NOT EXECUTED）

> 执行入口、命令与归档格式见 [`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md)；生产/预发长期 shadow 与灰度放量的执行清单、指标字段、窗口、零失配/可解释失配判定、回滚步骤与归档格式见模板 §4.6（2027-01-01 文档补齐；外部执行/证据/签核仍为 NOT EXECUTED，不得填写 PASS 或代签）。以下状态均为“未执行/待外部”，不得填写 PASS 或代签。

| 场景 | 状态 | 必需产物/证据 | 签核/责任 |
|---|---|---|---|
| 10k/20k 默认 vs pool4 独立 driver/真实网络 | 待外部执行 | 硬件/网络指纹、server/driver JSON/CSV、check_loadtest 结果、失败 artifact | 性能执行方 + 发布负责人 |
| 慢消费者矩阵 0/1/5/10% × workers 1/4/8/16（独立环境） | 待外部执行 | `summary.json`/`report.md`、fast/slow p99、队列满/强关/清理归零 | 性能执行方 + 评审 |
| 50k 容量/30m/1h 长稳（独立 driver/真实网络） | 待外部执行 | echo/广播完整率、错误/强关/清理、RSS/goroutine/FD 趋势、硬件指纹 | 性能执行方 + 发布负责人 |
| TLS / wss / mTLS+SNI / 证书轮换 / Nginx 代理 | 待外部执行 | 握手/认证错误、reload 失败保旧/回滚、过期窗口、重启恢复 | 部署方 + 安全/评审 |
| 生产/预发长期 shadow | 待外部执行 | checks/mismatches、版本 shadow、流量窗口、环境指纹；零失配或可解释失配 | 运维/发布负责人 |
| 目标硬件基线登记 + 对外 SLA | 待外部执行 | CPU/核数/网卡/内核/内存/ulimit/Go/配置 hash；目标环境复测 | 发布负责人 + 独立评审 |
| 生产部署、灰度放量、线上指标/告警/回滚演练 | 待外部执行 | 线上指标/告警记录、灰度窗口、回滚/降级演练 | 运维 + 发布负责人 |
| 正式独立评审/签字 | 待外部执行 | 签核表、风险接受范围、go/no-go、豁免/残余 | 独立评审人 + 发布负责人 |

**当前明确未归档/未执行**：生产 shadow 原始记录、真实部署 mTLS/SNI 长稳、独立 driver/目标硬件报告、外部评审签名、生产灰度记录。仓库内本地 loopback、Kratos 本地部署、`/tmp` 临时报告均不能替代上述外部证据。

## 5. 重新评审触发条件

1. PRF-1 周期门禁在目标/自托管 runner 上连续运行并归档成功/失败 artifact 与硬件指纹。
2. 默认化候选完成对应兼容/灰度/回滚演练，且 `defaultization_contract_test` 与公开 API/协议契约不变。
3. 架构项完成专项设计（锁域/不变量/迁移/回滚）并通过 race/faultinject/lockgraph/100% 覆盖。
4. 外部环境项取得真实执行证据并由独立评审人/发布负责人签字；未签核前不得写成 PASS 或对外 SLA。

## 6. 参考

- [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) §6/§10/§11
- [`design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md`](design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md)（2027-01-01 方案记录；后续工作树已实现 opt-in single_writer/WritePool/TimerScheduler/RCU 客户端集合/断线 outbox，默认仍 legacy/同步）
- [`design_reviews/deferred_design_reviews_verification_2027-01-01.md`](design_reviews/deferred_design_reviews_verification_2027-01-01.md)（多子代理核对记录 + 2027-01-01 后续实施备注：PF-01/02/03/04/05/07/08/09/10/11/12、PRF-2/6c 口径与文档同步）
- [`prf2_defaultization_decision_2026-12-31.md`](prf2_defaultization_decision_2026-12-31.md) §1–§6（2027-01-01 默认翻转/回退见 §6）
- [`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md)
- [`../design/evidence_boundaries_2026-12-29.md`](../design/evidence_boundaries_2026-12-29.md)
- [`../design/defaultization_evidence.md`](../design/defaultization_evidence.md)
- [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)
- [`performance_implementation_review_2026-12-31.md`](performance_implementation_review_2026-12-31.md)

## 附：2027-01-01 后续实施核对备注（未提交；不伪造外部签核）

- **已完成/已关闭**：PF-02 完整 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布，新增 `heartbeat_index_split_publication_test.go`）；PF-03/PF-11 connect 新 opt-in 模式与 RCU 冲突修复；根包 `write_engine.go` P2（统一 legacy/per-conn/writer_pool 排空/结算/关闭/lease/错误核心，`writer_pool_enabled` 默认仍 false，新增 P2 测试）；Round6 A1–A7（单轨决策文档、`protocol/negotiation.go`+`ValidateProtocolConfig`、hooks 收敛、状态投影/stopState/lifecycle 共享、space_adapter 去重与 `shadow_diff` 移测试、lockgraph A6 与 releasecheck 数字校验、外部契约测试）；PRF-6c 模板 §4.6 生产/预发长期 shadow 与灰度清单。
- **仍保留未实施/未启用/外部**：FramePool 默认自动接入/默认 DecodeFrame view；P4 旧路径删除按提案判据未执行；connect 新能力默认 legacy/同步；`writer_pool_enabled`/`space_broadcast_async_enabled`/`log_sample_enabled`/`callback_control_enabled`/`stop_notify_mode`/`SendQueue.Enabled`/默认 Prometheus 扩展导出仍关闭/opt-in；独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字 NOT EXECUTED；范围外四项不变。
- lockgraph 当前 119 节点 / 103 边 / 197 未解析（107/59/158、100/56/157、98/54/157、97/53/157 等为历史）；本地验证声明（gofmt/build/vet、全量 test/race/faultinject、`-check` 通过，原始日志未归档）不构成外部签核。

## 附2：2027-01-01 P0 前置交付同步（未提交；不伪造 PASS/测量/外部签核）

- **基线与环境固定**：新增 `.github/scripts/p0_baseline_manifest.py`（只读采集 git/Go/host/基线输入指纹，不运行压测、不产生性能测量值，支持 `--self-test`/`--output`），说明见 [`design_reviews/p0_reproducible_baseline_2027-01-01.md`](design_reviews/p0_reproducible_baseline_2027-01-01.md)；`.github/workflows/performance-periodic.yml` 在压测前生成 `baseline_manifest.json` 并纳入同一 artifact。**当前无新的实测基线数值**，历史基线文件与外部 CI artifact 不得冒充新基线。
- **P0 状态机/差分/故障注入/线格式矩阵**：新增 [`design_reviews/p0_state_machine_validation_matrix_2027-01-01.md`](design_reviews/p0_state_machine_validation_matrix_2027-01-01.md)，映射状态机合法/非法边、必须一致不变量、有意差异、故障注入与抓包断言。P0 专项测试新增 `connect/p0_state_machine_edges_test.go`、`connect/p0_state_machine_model_test.go`、`connect/p0_state_space_model_test.go`、`connect/p0_short_write_faultinject_test.go`、`connect/p0_short_write_sweep_faultinject_test.go`、`connect/p0_payload_timeout_faultinject_test.go`、`connect/p0_custom_conn_test.go`、`connect/p0_write_ownership_test.go`、`connect/p0_wire_capture_test.go`、`connect/p0_wire_fragmentation_test.go`、`connect/p0_wire_loss_retransmit_test.go`，覆盖直接状态/非法边、有界确定性事件穷举、有限状态空间闭包、多连接/共享 Server 交错、紧凑帧/TLS 全字节偏移短写扫、payload 0..64 全偏移与 AUTH 1..16 全偏移、payload 边界尺寸/超时/半关闭、特殊自定义 conn、回调重入与 writer 自等待 guard、GID 复用/多 Server 清理、受检 conn 并发写、原始帧捕获/TCP/TLS 分片与保序丢包模拟；`.github/scripts/p0_matrix_check.py` 接入 CI，`.github/scripts/p0_network_fault_harness.py` 提供外部 netem/pcap 命令计划（未执行）。
- **P0 阈值评审包草案**：已创建 [`design_reviews/p0_threshold_review_packet_2027-01-01.md`](design_reviews/p0_threshold_review_packet_2027-01-01.md)（DRAFT，未批准/未签核；阈值、窗口、四角色签字栏均空白/TBD，不能由测试或矩阵替代）。
- **P0 仍开放项**：① §4.1 四角色阈值确认（TBD，评审包草案已备）；② 完整固定环境真实基线实测与原始样本/汇总表归档（修复 `run_perf_gate.py` 的 `max_concurrent_on_connect>=1024` 后单次 10k/20k default/pool4 冒烟 PASS/0 错误，但仅单次 10k/20k/5s hold/跳过慢矩阵，未完成 10 轮/20k/50k/TLS/慢矩阵完整统计归档，非完整基线）；③ 矩阵 §6 剩余缺口：无界任意 goroutine 调度器模型检查、全部 payload 尺寸 × TLS record 长度/超时重试组合、全部外部特殊 conn（syscall.Conn/代理等）、真实 pcap/真实网络丢包乱序重传；已有有限状态空间闭包、多连接场景交错、payload 0..64/AUTH 1..16 全偏移、回调重入/writer guard、GID 清理、原始帧捕获/TCP/TLS 分片与保序丢包模拟，但外部 netem 脚本仅生成命令计划未执行，不写成全量验证通过；④ P4 旧路径删除判据未满足（灰度窗口/实跑证据/删除评审/四角色确认均缺）；⑤ P0/connect 相关默认翻转仍保持未切换（默认行为/公开 API/协议不变）；⑥ 外部真实环境验证/独立签核仍 NOT EXECUTED。
- **口径**：以上均为仓库内脚本/文档/测试交付与本地验证声明（原始日志未归档），不新增 PASS、测量数值或外部签名。
