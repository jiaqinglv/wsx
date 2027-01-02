# PF-03 / PF-11 仓库内设计评审（2026-12-31）

> **2027-01-01 后续实施备注（未提交；历史评审原文保留）**：PF-03/PF-11 本轮已实现 opt-in 子集：`WriteEngineMode=single_writer` 单写引擎、`WritePool`/`NewSharedWritePool`、`TimerScheduler`/`NewTimerScheduler`、`ClientsRegistryMode=rcu` 16 分片 RCU 不可变快照客户端集合（`AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，公开 `Clients` 保持兼容投影）与 `ReconnectConfig.Outbox` 有界断线 outbox（默认关闭，Size 64/MaxBytes 1MiB/reject/至少一次，Owned 不进入，`OutboxLen()`）；**默认仍 legacy/同步 `Send` 语义**，所有新能力 opt-in；新增 connect 文件/测试。仍保留的风险/未启用项：默认切换、完整慢写策略与外部验证；不伪造 PASS。**2027-01-01 后续补充**：新增 `AuthGateMode`（`legacy_compat`/`unified_gate`）、`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）、`CloseOwnerIndexMode=owner_token`、`ReconnectSupervisorMode=supervisor`（会话代际 fencing+集中定时器重连），修复 RCU `AddClient`/公开投影冲突；根包新增 `write_engine.go` P2（`writer_pool_enabled` 默认仍 false）；Round6 A1–A7 已落地、PRF-6c 模板 §4.6 已补清单但外部未执行；默认仍 legacy/同步/opt-in。

> **状态**：仓库内设计评审，不改变默认配置、公开 API/协议/同步 `Send` 契约，不是外部独立评审或签核。基线 `e24faca` + 工作树未提交实现。

## 1. 当前实现核对

- `connect/clientServer.go:30-31`：公开 `Clients []*ClientConnect` 与 `RWMutex *sync.RWMutex`；锁序 `mu -> RWMutex`（`:40`）。
- `connect/clientServer.go:47-51,467-504,603-686`：`pendingClients`/`pendingSet`、`clientIdx` 惰性索引与切片签名（len/cap/首尾指针）检测；直接修改公开切片时重建并回退扫描，保持兼容（`:563-601`）。
- `connect/clientServer.go:55-67,428-465`：`closingGID` 已按客户端指针分层 16 个 shard，`closingGIDMu` 为重建屏障；仅为内部索引，不改公开 `Clients`。
- `connect/client.go:794-809`：同步写仍在 `sendMutex` 内执行 `SetWriteDeadline`+`WriteMessage`；`Send` 默认同步语义见 `:1017-1033`，同步 `SendContext` 仅入队前检查 ctx（`:1080-1093`）。
- 默认每连接读/心跳协程见 `connect/client.go:535-570`；`SendQueue.Enabled=false` 时不建队列/worker（`connect/session_config.go:251-252`）。
- 断线不缓存：`connect/reconnect.go:153-158` 明确不缓存/补发消息，`connect/reconnect.go:660-748` 每次重连新建会话。

## 2. 不变量

公开同步 `Send` 返回值即写结果；GID/owner/关闭回调重入 `Stop` 语义与 `Stop` 锁序不变（`clientServer.go:192-215`）；默认每连接 2 协程；`SendQueue` 保持 opt-in；不得静默改变顺序、错误、超时或丢弃语义。

## 3. 设计选项

**A. 维持单锁 `Clients`，仅做 opt-in 共享写池/时间轮**：收益改动小、兼容最好；成本高并发分片收益缺失；风险低；锁序不变（`RWMutex -> sendMutex` 不跨连接）；迁移仅新增配置默认关；回滚删开关即回默认路径。共享写池按 Server 级有界队列、opt-in；集中时间轮仅调度心跳/重连计时器，保留每连接协程；outbox 不做。

**B. 内部索引分片 + 公开切片双视图/签名回退；共享写池/时间轮/内存 outbox 均 opt-in**：收益查询/关闭并发提升；成本需维护双视图一致性；风险外部直接改切片、GID 复用、锁序扩大；`Clients` 外部读写仍由 `RWMutex` 串行，内部 shard 仅服务内部查询，保持 `mu -> RWMutex -> closingGIDMu -> shard.mu`，网络写不得持索引锁；迁移先加开关和兼容测试；回滚关闭开关并重建单锁索引。outbox 仅会话断线期有界内存队列，需业务键幂等（重复投递去重）、上限/满策略（拒绝或报错）、无内置持久化，关闭/重连后默认不重放。

**C. 公开切片快照只读视图 + 全量分片 + 持久化 outbox**：收益读写隔离与断线恢复最强；成本公开字段语义破坏、存储/幂等/配额复杂；风险高（外部直接 append 失效、重复/乱序、磁盘状态泄漏）；锁序新增存储锁并可能持锁 I/O；迁移需破坏性版本与双写期；回滚需清空 outbox 并恢复单锁，建议不做。

## 4. 验证方案

慢写/阻塞写基准（写超时边界、队列满/等待）；重连风暴、断线发送与 outbox 重复/上限；`-race`+faultinject；goleak；lockgraph 基线与新增边复核；受影响包 100% 覆盖；开关关/开回滚演练并对照默认行为。

## 5. 决策建议

**本轮维持延后/NO-GO 改默认**：不翻 `SendQueue.Enabled`，不改同步写与 `Clients` 公开形态。理由：缺乏慢写基准/SLO 边界与外部网络证据，双视图和 outbox 兼容/幂等成本高。可独立立项的最小下一步：先补 PF-03 慢写/阻塞写基准与 `SendQueue Wait` profile；前置为不变量测试、锁序确认、默认契约测试。达到证据后再评审 B 的 opt-in 共享写池；outbox 另需产品幂等/存储决策。

## 6. 关联

- [`performance_architecture_fix_plan_2026-12-30.md`](../performance_architecture_fix_plan_2026-12-30.md) §6/§10/§11.1
- [`performance_implementation_review_2026-12-31.md`](../performance_implementation_review_2026-12-31.md)
- [`remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)
- [`prf2_defaultization_decision_2026-12-31.md`](../prf2_defaultization_decision_2026-12-31.md)
- [`evidence_boundaries_2026-12-29.md`](../../design/evidence_boundaries_2026-12-29.md)、[`lock_graph.json`](../../design/lock_graph.json)
- 后续方案记录：[`pf03_pf11_refactor_proposal_2027-01-01.md`](pf03_pf11_refactor_proposal_2027-01-01.md)、[`pf03_pf11_refactor_proposal_review_2027-01-01.md`](pf03_pf11_refactor_proposal_review_2027-01-01.md)（未实施，不改变本评审结论）
