# 延后项设计评审汇总（2026-12-31）

> **状态：仓库内设计评审汇总（2026-12-31 历史评审原文保留）+ 2027-01-01 工作树实施备注（未提交，用户授权），不是外部独立评审、性能验收或签核。** 本汇总由 7 个并行只读子代理按领域完成并保留当时设计选项/风险/决策建议；2027-01-01 用户授权工作树已实施 PF-01/02/03/04/05/07/08/09/10/11/12 的本轮子项与默认化（heartbeat=index、shared single charge=true、server_clients_shards=16/NewMap 16、on_connect_combined_quota=true 等），并保留显式回退；仍延后/未启用项与外部 NOT EXECUTED 见 §5。评审期间未修改的原始事实保留，不伪造 PASS/签名。
>
> - 代码基线：`e24faca` + 本轮未提交工作树实现
> - lockgraph：119 节点 / 103 边 / 197 未解析（上一轮 100/56/157、98/54/157 为历史）
> - 处置总表：[`remaining_items_disposition_2026-12-31.md`](remaining_items_disposition_2026-12-31.md)
> - 外部模板：[`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md)

## 0. 总体结论

1. **2027-01-01 工作树实施状态（未提交，用户授权）**：PF-01/02/03/04/05/07/08/09/10/11/12 本轮实施与默认化已落地（详见 §5 与 fix_plan §11.2）；**2027-01-01 后续已实施**：PF-02 完整 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布）、connect `AuthGateMode`/`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复、根包 `write_engine.go` P2（writer_pool 默认仍 false）、Round6 A1–A7、PRF-6c 模板 §4.6 清单；**仍延后/未启用**：PF-09/10 FramePool 默认自动接入/默认 DecodeFrame view、P4 旧路径删除按提案判据未执行、connect 新能力默认仍 legacy/同步、writer 池/异步广播/日志采样/回调控制/Stop 异步/connect SendQueue/默认 Prometheus 扩展导出仍默认关闭/opt-in；外部项仍 NOT EXECUTED（模板 §4.6 未执行）。
2. **默认化（历史 NO-GO + 2027-01-01 用户授权翻转）**：2026-12-31 的 12 项候选全部 NO-GO 为历史决策；2027-01-01 工作树已翻转 `heartbeat_scan_mode=index`、`shared_payload_single_charge=true`、`server_clients_shards=16`/`NewMap` 16、`on_connect_combined_quota=true`（均保留显式回退）；`writer_pool_enabled`、异步广播、日志采样、回调控制、Stop 异步、connect SendQueue、FramePool 自动接入、TLS 相关、默认 Prometheus 扩展导出仍默认关闭/opt-in。`RequireTLS` 仍属范围外安全项。
3. **外部验证保持 NOT EXECUTED**：独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/独立签字均未执行；模板/脚本已补齐可执行项（见历史评审与 PRF-6c 模板），但不得写成 PASS/对外 SLA。
4. **仍保留的评审/约束**：FramePool 默认自动接入/默认 view、PF-02 Option B 完全移除全局锁（仅长期方向；Option C 已实施）、connect 新能力默认切换、P4 旧路径删除（按判据未执行）、外部签核等仍按设计/产品/外部流程处理；本轮工作树实施不等于外部批准。

## 1. 分领域评审产物

| 领域 | 评审文档 | 覆盖项 | 结论 |
|---|---|---|---|
| 锁域与分片 | [`design_reviews/lock_domain_and_sharding_review_2026-12-31.md`](design_reviews/lock_domain_and_sharding_review_2026-12-31.md) | PF-01、PF-04、PF-05 | 历史评审：延后/NO-GO；**2027-01-01 已实施**：PF-01 32 分片/CheckMembers/批量复核、PF-04 16 分片/64KiB+single charge 默认 true、PF-05 shards 默认 16/NewMap 16+Registry 多锁域（保留回退） |
| 心跳索引默认化/锁拆分 | [`design_reviews/defaultization_review_2026-12-31.md`](design_reviews/defaultization_review_2026-12-31.md)（默认化）、[`design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md`](design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md)（锁拆分独立设计评审） | PF-02 | 历史 NO-GO；**2027-01-01 已实施** compat 不可变快照/常规快照/token 耗尽 journal 锁外 build+swap，且 `heartbeat_scan_mode` 默认 index（显式 legacy/shadow 回退）；完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）；P4 旧路径删除按提案判据未执行 |
| connect 写与 Clients | [`design_reviews/connect_write_and_clients_review_2026-12-31.md`](design_reviews/connect_write_and_clients_review_2026-12-31.md) | PF-03、PF-11 | 历史评审：延后/兼容风险；**2027-01-01 已实施 opt-in** single_writer 单写引擎/WritePool/TimerScheduler/RCU 16 分片客户端集合/有界 outbox，并后续新增 `AuthGateMode`/`WriteBatchMode`（仅 single_frame，framed_batch 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复；默认仍 legacy/同步 |
| Writer 池与异步 | [`design_reviews/writer_pool_and_async_review_2026-12-31.md`](design_reviews/writer_pool_and_async_review_2026-12-31.md) | PF-08、PF-07 剩余 | 历史评审：opt-in/驱逐待评审；**2027-01-01 已实施** PF-08 快慢/优先级/老化/慢写驱逐（池默认仍 false，内部 legacyPolicy 回退）与 PF-07 auth 队列/结果聚合/最小堆超时轮（async 默认仍 false） |
| 零拷贝与协议 | [`design_reviews/zero_copy_and_protocol_review_2026-12-31.md`](design_reviews/zero_copy_and_protocol_review_2026-12-31.md) | PF-09、PF-10 | 历史评审：NO-GO 自动接入；**2027-01-01 已实施** protocol view/池化 API、FramePool 加固与 logsample 16 分片锁（新增基准/测试）；**默认 API 自动接入仍未启用**，安全拷贝边界保持 |
| 回调生命周期 | [`design_reviews/callback_lifecycle_review_2026-12-31.md`](design_reviews/callback_lifecycle_review_2026-12-31.md) | PF-12 剩余 | 历史评审：全量移除 NO-GO；**2027-01-01 已实施** 移除 `Server.callbackCfgMu`/公开 `OnBinaryMessage` 字段、`SetOnBinaryMessage`/`BinaryRouter` 唯一路径、`on_connect_combined_quota` 默认开启、`client_error_report_mode` 默认 sync/显式 async |
| 默认化审批 | [`design_reviews/defaultization_review_2026-12-31.md`](design_reviews/defaultization_review_2026-12-31.md) | PRF-2 全部候选 | 历史全部 NO-GO；**2027-01-01 用户授权翻转** heartbeat=index/shared single charge=true/shards=16/NewMap 16/combined quota=true（详见 `prf2_defaultization_decision_2026-12-31.md` §6 与 `defaultization_evidence.md` §7） |
| 外部验证 | [`design_reviews/external_validation_review_2026-12-31.md`](design_reviews/external_validation_review_2026-12-31.md) | PRF-6c | NOT EXECUTED（模板/脚本可执行性缺口与生产 shadow/灰度清单 §4.6 已补齐；外部实跑/签字仍未完成） |

## 2. 关键设计评审发现

### 2.1 PF-01/PF-04/PF-05

- PF-01 Manager/广播分片必须先解决跨空间父子/成员迁移与全局协调锁域；直接分片会破坏 Manager 单一权威。
- PF-04 预算分片仅在 `max_total_queued_bytes>0` 条件成立；分片计数需跨 shard 聚合，收益需 bench/pprof 证明；共享单次计费默认翻转仍归 PRF-2 NO-GO。
- PF-05 工作树已按固定锁序 `mu -> tokensMu -> resMu` 拆分 Registry 多锁域（entries/容量/epoch/closed 归 `mu`、tokens/nextToken 归 `tokensMu`、reservations/nextResSeq 归 `resMu`，`TokenInUse` 等单锁读快路径，零值初始化/写事务持完整锁，新增 `registry_multilock_test.go`）；**2027-01-01 工作树已将 `server_clients_shards` 默认翻转为 16、`ws.NewMap` 默认 16 分片（显式 0/1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片），历史默认分片 0/单分片仅为 2026-12-31 时点**。

### 2.2 PF-03/PF-11

- connect 同步 `Send` 的持锁网络写是公开契约边界；改异步/共享写池必须 opt-in 并保留同步语义。
- 公开 `Clients []*ClientConnect` 允许外部直接修改，完整分片需双视图/快照/签名回退，兼容风险高；2027-01-01 后续已实施 opt-in `ClientsRegistryMode=rcu` 16 分片 RCU 客户端集合与公开投影，并修复 `AddClient`/公开投影冲突（默认仍 legacy，公开 `Clients` 兼容投影保持）。
- 共享时间轮/断线 outbox 涉及幂等、重复、上限、持久化与重连语义，需产品决策与独立 opt-in 设计。（2027-01-01 后续状态见 §5：`SharedWritePool`/`TimerScheduler`/有界 `Outbox` 已作为 opt-in 落地，默认仍 legacy/同步且 outbox 默认关闭。）

### 2.3 PF-08/PF-07

- writer 池快慢隔离/驱逐会改变公平性/饥饿/关闭语义；当前 `writer_pool_enabled=false`，2027-01-01 仅新增 Option A 只读公平性统计（快/慢写次数与累计耗时，`writer_pool_fairness_test.go`），无驱逐/优先级；驱逐/独立慢池仍延后评审（避免 worker 翻倍）。（历史评审时点；2027-01-01 后续状态见 §5：`writer_pool_enabled` 默认仍 false，启用池时已实现 PF-08 快慢队列/优先级配额/老化/慢写驱逐，并保留内部 `legacyPolicy` 回退；独立慢池仍延后。）
- 固定 auth worker 池与集中超时队列（按 deadline 有序切片 + 单一共享 timer，非时间轮）已落地，仓库内本地验证声明（原始日志未归档）；剩余指 PF-07 异步认证的批处理/结果聚合/分片唤醒深化（PF-08 writer 池分片独立 wake 已实施，快慢隔离/驱逐仍延后），收益需实测，不作为当前优先级。（2027-01-01 后续状态见 §5：PF-07 auth 队列/结果收敛聚合/最小堆超时轮已实施，默认 async 仍 false；PF-08 快慢隔离/驱逐已在池启用时实现。）

### 2.4 PF-09/PF-10

- 入站 `DecodeFrame` 仍复制；内部只读 view 必须保证所有回调/队列边界复制，否则 UAF/数据竞争；FramePool 自动接入需租约/ABA/释放语义证明。2027-01-01 无生产代码改动：评估后 `internal/logsample` 保持单锁，不实施零拷贝/FramePool 自动接入，既有 NO-GO 不变。（2027-01-01 后续状态见 §5：`internal/protocol` 已新增 view/池化 API、`internal/framepool` 来源跟踪/防重复 Put、`internal/logsample` 16 分片锁；**默认 API 自动接入 FramePool 与默认 DecodeFrame view 仍未启用**，默认安全拷贝边界保持。）
- 日志采样锁深化需 profile 证明争用；无稳定收益则明确关闭不改。

### 2.5 PF-12

- 2026-12-31 时点备注（历史；2027-01-01 工作树最新状态见 §5）：当时新增 opt-in 配置 `on_connect_combined_quota`（默认 false）；2027-01-01 工作树已将 `on_connect_combined_quota` 默认翻转为 true（JSON false 或 Go `on_connect_combined_quota_legacy=true` 回退），并移除 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段、全仓迁移到 `SetOnBinaryMessage`/`BinaryRouter`、新增 `client_error_report_mode` 默认 sync/显式 async；历史 NO-GO/未移除结论仅作评审追溯。
- 混用语义：一旦通过 `SetOnBinaryMessage`/`BindServer` 发布非 nil 快照，之后直接改公开字段会被静默忽略；须统一用 Setter 或先 `SetOnBinaryMessage(nil)` 清快照才能回退字段读取（详见 [`deferred_design_reviews_verification_2027-01-01.md`](design_reviews/deferred_design_reviews_verification_2027-01-01.md) §1.4）。
- `callbackCfgMu` 全量原子化不可行：公开字段直接赋值无法被拦截，原子快照会重演 M1 的“启动后更新失效”；如要做必须先设计受支持的 setter/API 迁移。混用语义：`SetOnBinaryMessage`/`BindServer` 发布非 nil 快照后直接改公开字段会被静默忽略，`SetOnBinaryMessage(nil)` 会同时清空快照与公开字段，之后需重新赋字段才回退旧路径。
- OnConnect/OnAuth 残留隔离只能做有界配额/可观测的最小改进；可取消/抢占回调会改变语义，需产品评审。
- `reportError` 异步策略会改变错误上报顺序/时延，NO-GO；当前可配置等待已完成且默认 500ms 不变。（2027-01-01 后续状态见 §5：`client_error_report_mode` 默认 `sync`，显式 `async` 已实现并复用服务端有界错误队列；`client_error_report_wait_timeout_ms` 默认 500，默认契约不变。）
- `JoinSpace relMu` 保留已实现的分锁域；`DeleteSpace` 与更细分片延后。

### 2.6 默认化与外部

- 12 项默认化候选证据不足以翻转（`RequireTLS` 属范围外安全项）：PRF-1 周期门禁需外部/自托管 runner 归档、生产 shadow/目标硬件/独立签核缺失；ubuntu-latest benchstat 基线与本地 TLS reload 回滚演练已归档，但切换前仍需对新实现复测并归档。
- PRF-6c 外部评审文档/模板缺口已按 2027-01-01 实施补齐：默认/pool4 两套独立对照、慢矩阵逐例循环与 perconn 去重说明、证书轮换/过期窗口/Nginx 步骤、`manifest.sha256` 与指纹采集、§4.3/§4.5 跨主机拆分与 `SERVER_PID`/rc、`check_loadtest.py --role server` 校验均已落地到文档/脚本（本地脚本测试通过）；**2027-01-01 已补模板 §4.6 生产长期 shadow/灰度执行清单（字段/判定/回滚/归档）；仍未完成**：外部真实环境实跑、独立评审与签核（保持 NOT EXECUTED）。

## 3. 统一决策与后续

| 项 | 决策 | 后续最小动作 |
|---|---|---|
| PF-01/03/04/05/08/09/10/11/12 | 历史延后/NO-GO；**2027-01-01 已实施本轮子项与默认化（见 §5）** | 仍保留项：PF-09/10 FramePool 默认自动接入/默认 view；connect 新能力默认 legacy/同步；writer 池/异步广播默认关闭；外部证据待补 |
| PF-02 心跳索引默认化/锁拆分 | **2027-01-01 已实施默认翻转（index）+ 快照/journal 重建**；完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布） | 显式 legacy/shadow 回退保留；生产 shadow/profile 证据与外部签核待补 |
| PF-07 剩余（异步认证深化） | **2027-01-01 已实施 auth 队列/结果收敛聚合/最小堆超时轮**；默认 async 仍 false | 默认 opt-in 边界保持；进一步实测/深化按需评审 |
| PRF-2 默认化 | 2026-12-31 历史全部 NO-GO；**2027-01-01 用户授权翻转 heartbeat=index/shared single charge=true/shards=16/NewMap 16/combined quota=true（见 §5）** | 显式回退保留；其余仍关闭/opt-in；外部周期证据/签核待补 |
| PRF-6c 外部环境 | NOT EXECUTED | 外部执行方按模板补齐命令/证据/签核；仓库内仅本地预演 |
| 已实施低风险子集 | 保留 | 继续由现有门禁守护（race/faultinject/覆盖率/lockgraph/releasecheck） |

**重新评审触发**：目标/自托管 runner 周期门禁归档、生产 shadow 与目标硬件证据、兼容/灰度/回滚演练完成、设计不变量评审通过、外部独立签核取得。未满足前不得写成 PASS、默认翻转或对外 SLA。

## 4. 后续方案记录（2027-01-01）

- [`design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md`](design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md)：PF-02 心跳索引 `heartbeatIndexMu` 锁拆分独立设计评审（仓库内、不改默认/API/协议）：评审时核对常规读锁快照与 rebuild 锁外 swap、token 耗尽/compat 例外路径、锁序/快照/token/重连关闭/epoch 不变量、A/B/C 选项与风险/回滚/验证；2027-01-01 后续已实施 compat 不可变快照与 token 耗尽重建 journal/锁外 build/写锁 swap，并将 `heartbeat_scan_mode` 默认归一化为 `index`（显式 legacy/shadow 回退），完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）。

- [`design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md`](design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md)：PF-03/PF-11 方案评估与放宽底线后的重构提案（统一写引擎、权威客户端集合 RCU、状态归位、共享定时器等，分阶段/可回滚；未修改代码、默认、公开 API 或协议，不改变本文既有 NO-GO/延后结论，仅作为后续设计评审输入）。
- [`design_reviews/pf03_pf11_refactor_proposal_review_2027-01-01.md`](design_reviews/pf03_pf11_refactor_proposal_review_2027-01-01.md)：上述提案多子代理核对记录（H1–H8 前置阻塞，原稿需补齐后才可实施）。
- [`design_reviews/deferred_design_reviews_verification_2027-01-01.md`](design_reviews/deferred_design_reviews_verification_2027-01-01.md)：其余未实施方案多子代理核对记录与文档修订（PF-01/02/04/05/07/08/09/10/12、PRF-2/6c 口径）。

## 5. 2027-01-01 工作树后续实施同步（未提交；用户授权，不伪造外部签核/测量）

> 本节覆盖 §0–§4 中 2026-12-31 的“未实施/NO-GO/默认不变”时点结论；历史评审原文保留为审计记录。完整实现清单见 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) §11.2 与 [`remaining_items_disposition_2026-12-31.md`](remaining_items_disposition_2026-12-31.md)。

- **默认翻转（工作树未提交）**：`heartbeat_scan_mode` 空值→`index`；`shared_payload_single_charge`→`true`（JSON 显式 false / Go `shared_payload_legacy_billing=true` 回退）；`server_clients_shards`→`16`、`ws.NewMap`→默认 16 分片（JSON 显式 0/显式 1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片）；`on_connect_combined_quota`→`true`（JSON false / Go `on_connect_combined_quota_legacy=true` 回退）。`client_error_report_mode` 新增默认 `sync`（显式 `async` 复用服务端有界错误队列）；`client_error_report_wait_timeout_ms` 默认 500。`writer_pool_enabled`、`space_broadcast_async_enabled`、`log_sample_enabled`、`callback_control_enabled`、`stop_notify_mode`、connect `SendQueue.Enabled` 仍默认关闭/opt-in。
- **已实施子项**：PF-01 32 分片/CheckMembers/广播批量复核与版本回退精确路径；PF-02 compat 不可变快照+token 耗尽重建 journal/锁外 build/写锁 swap；PF-03/11 connect opt-in single_writer/WritePool/TimerScheduler/RCU 16 分片客户端集合/有界 outbox（默认 legacy/同步）；PF-04 全局预算 16 分片+64KiB 批量 credit；PF-05 Server clients/Map 默认分片 16 + Registry `mu -> tokensMu -> resMu` 多锁域；PF-07 auth 队列/结果收敛聚合/最小堆超时轮；PF-08 writer_pool 启用时默认快慢队列/优先级/老化/慢写驱逐（内部 legacyPolicy 回退）；PF-09/10 protocol `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer` + FramePool 来源跟踪/防重复 Put + logsample 16 分片（默认 API 自动接入未启用）；PF-12 移除 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter` 唯一路径，combined quota 默认开启与错误上报模式。lockgraph 当前 **119 节点 / 103 边 / 197 未解析**（100/56/157、98/54/157 为历史）。
- **仍延后/未启用**：PF-09/10 FramePool 默认自动接入与默认 DecodeFrame view；P4 旧路径删除按提案判据未执行；connect 新能力默认仍 legacy/同步；`writer_pool_enabled`/`space_broadcast_async_enabled`/`log_sample_enabled`/`callback_control_enabled`/`stop_notify_mode`/`SendQueue.Enabled`/默认 Prometheus 端点扩展导出仍关闭/opt-in；PRF-1 周期门禁固定证据/归档；外部 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字 NOT EXECUTED（PRF-6c §4.6 清单已补未执行）。
- **2027-01-01 后续已实施**：PF-02 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布）；connect 新 opt-in 模式（`AuthGateMode`/`WriteBatchMode`/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor`）与 RCU 冲突修复；根包 `write_engine.go` P2；Round6 A1–A7；PRF-6c 模板 §4.6。
- **外部项（NOT EXECUTED）**：独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产长期 shadow/生产灰度/正式独立评审签字均未执行；`prf6c_signoff_template_2026-12-31.md` 保持待签核，不伪造 PASS/对外 SLA。上述本地验证均为本地验证声明（原始日志未归档）。
