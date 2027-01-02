# PF-01 / PF-04 / PF-05 锁域与分片延后项设计评审（2026-12-31）

> **2027-01-01 后续实施备注（未提交；历史评审原文保留）**：PF-01 已实施 spacemanager 32 分片（`Manager.mu` 协调跨空间/反向索引/父子，`spaceShard.mu` 读路径）、`CheckMembers` 批量复核及 `space_adapter.go`/`space.go` 广播批量复核与版本回退精确路径；PF-04 已实施全局预算 16 分片+64KiB 批量 credit，且 `shared_payload_single_charge` 默认 true（JSON 显式 false/Go `shared_payload_legacy_billing=true` 回退）；PF-05 已实施 `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片、Registry `mu -> tokensMu -> resMu` 多锁域（显式 0/1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片）。新增 pf01/pf04/pf05/默认契约测试；lockgraph 当前 119/103/197（107/59/158、100/56/157、98/54/157 为历史）。**2027-01-01 后续补充**：Round6 A5 `space_adapter.go` 删除 5 张重复表（仅留 spaces/合并 index/memberClients 与失效规则），未注册空间不再取全局 `unreg.relMu`，`shadow_diff.go` 移测试文件；A6 lockgraph 扫描器增强（别名/闭包/helper 摘要、Map/MapBuffer/原子摘要表、may-held 边/unresolved、豁免 reason/owner/deadline、unresolved 默认失败与趋势）及 releasecheck 校验 5 份权威文档数字；A7 `state_ownership_external_test.go` 公共契约测试。

> **状态**：仓库内设计评审，基于 `e24faca` + 当前未提交工作树，**不改变默认/API/协议/锁域，不是外部签核，不编造测量数值或 PASS**。

## 1. 当前实现核对与瓶颈缺口

- **PF-01**：`Manager` 单 `RWMutex` 保护空间/反向索引/父子/版本（`internal/spacemanager/spacemanager.go:77`，写入口约 `:164-940`，含 `ReplaceMembers`/`ReplaceClientSpaces` 事务方法）。广播先经 `snapshotMembersPolicyInto`（`space.go:719,1259`），再逐成员循环（`:1395`）进入 `broadcastMemberState`（`:1159`）与 `memberStateFor`（`space_adapter.go:1027`），每收件人重复 `Client.rwMutex -> SpaceMutex -> adapter.mu -> Manager.mu`（锁序 `space_adapter.go:7-8`）。**已有部分实施**：v1/v2 分流单次封帧、成员/策略同锁快照、adapter 复核合并、远端尾收缩。**缺口**：全局 Manager/adapter 锁跨空间共享，复核为 O(N) 锁链；缺锁等待/p99/pprof 归档证据。
- **PF-04**：`globalQueued` 单原子计数 CAS 预留/归还（`internal/serverstate/metrics.go:14,59-85,193-204`）；`Claims` 位图 `Acquire/Release`（`internal/budget/claims.go:39,52`）。**已有部分实施**：CAS 边界外提、`Release` 单原子 `Or` 判旧值、`Acquire` 零容量快返、强关/异常计数。共享计费仍受 `SharedPayloadSingleCharge` + `MaxTotalQueuedBytes>0` 限制（`space.go:1442,1463,1474`），默认 `shared_payload_single_charge=false` 且 `max_total_queued_bytes=0`（`internal/config/config.go:93-98`；默认全局预算关闭，单次计费标志无实际计费语义）。**缺口**：单缓存行 CAS 竞争；逻辑计费按收件人重复；跨 shard 求和/近似上界未设计。
- **PF-05**：`concurrentmap` 默认单分片单锁（`internal/pkg/concurrentmap/map.go:32,56`），显式 `NewShardedMap` 才分片（`:78`），全分片锁升序（`:117-130`，调用点 `:215/:382/:422`）；`Server.clients` 仅 `ServerClientsShards>1` 分片（`server.go:3389-3392`），默认 `0`（`config.go:128`）。**已有部分实施**：`cleanupClosedClients` 读锁扫描 + 64 条批写锁（`server.go:2111-2140`）；Registry `TokenInUse` 读锁快路径（`internal/registry/registry.go:543-559`）、`Snapshot/SnapshotState` 锁内复制/锁外排序（`:482,516`）、`RegisteredAt` 锁外时钟。**缺口**：Registry 所有写事务仍由单 `RWMutex`（`:89`）串行，多锁域事务/默认分片缺设计与混合负载证据。

## 2. 设计选项（每项：收益/成本/风险/锁序/兼容/内存GC/失败回滚）

### PF-01（不得直接分片破坏跨空间事务）
- **A 全局协调锁 + 只读代次快照**：批量复核替代逐成员锁；成本/风险为快照失效回退与版本回绕；锁序保持协调锁最外层、既有链不变；API 兼容；快照池化限长；失配回退精确复核或关开关。
- **B 按空间分片 + 跨空间协调器**：空间读写并行；成本/风险是两级锁、迁移非原子、token/版本与死锁；锁序协调器先于分片、分片按序取锁且禁回调；API 兼容；映射/墓碑内存增加；保留单锁回退开关。
- **C 分层锁（结构锁 + 每空间读代次）**：读扩展且迁移复杂度低于 B；结构锁仍可能写热点、双路径一致性；锁序结构锁恒外层；API 兼容；快照限额；可回退单锁。

### PF-04（预算守恒优先；分片需跨 shard 求和/近似语义）
- **A 固定 shard 计数 + 跨 shard 汇总/配额**：降低 CAS 竞争；成本/风险为求和偏差、瞬时超限/误拒、跨 shard 释放不溢出；纯原子无业务锁序，须保证 reserve/release 次序；默认口径不变；填充防伪共享；异常排空 shard 回写全局并回退单计数器。
- **B 批量记账 + 全局上限**：摊薄 CAS；批量延迟、峰值与强关 flush 复杂；未提交缓冲可能超限或漏计；无新业务锁；需回归拒绝边界；有界缓冲；关批量并强制 flush 回退。
- **C 维持单计数器 + 单次计费默认化另评**：风险最低；热点仍在；默认翻转改变 `GlobalQueuedBytes`/阈值口径；无锁序/API 变化；内存不变；开关回滚 `false`。本轮默认化 NO-GO。

### PF-05（Registry 事务拆锁保持原子快照/epoch/token 唯一）
- **A Registry 按 ID 分片 + 事务协调器**：注册/删除并行；成本/风险为 `SnapshotState` 跨片一致性、epoch 跳号、token 唯一与死锁；锁序协调器/按 ID 升序取片锁、禁持片锁回调；API 兼容；分片表+token 索引双开销；回退前校验重建索引。
- **B 不可变 COW 快照 + 单写锁**：读与快照无锁、epoch 同代原子；写 O(N) 复制、GC 压力/写流量退化风险；仅叶级写锁不增反向边；API 兼容；写放大需池化评估；回退可变单锁。
- **C 保留 Registry 单锁，仅收窄热路径**：零语义风险；写热点不解决；默认分片翻转仍缺兼容评审；锁序/API/内存不变；无需迁移。本轮默认分片 NO-GO。

## 3. 必须保持的不变量

Manager 仍为成员/父子/反向索引/版本唯一权威，锁内不回调/发送；跨空间成员迁移、父子设环、重命名/删除原子；预算每次 charge 配平 release（含 panic/强关/重复释放），计数非负、异常 0；Registry `SnapshotState` 同 epoch 原子快照，每次成功变更递增 epoch，token 全局唯一；公开 API/协议与默认值（`shared_payload_single_charge=false`、`max_total_queued_bytes=0`、`server_clients_shards=0`、`NewMap` 单分片）不变。

## 4. 验证方案

固定环境 bench/pprof（广播锁等待/p99、注册清理吞吐、Map 混合读写）；`-race` 与 faultinject（panic/强关/重复释放/并发迁移/回退）；`lockgraph -check` 对表 `docs/design/lock_graph.json`（评审时点 100 节点/56 边/157 未解析，历史；当前 119 节点/103 边/197 未解析）；逐包 100% 覆盖与默认化契约测试；预算异常 0；分片/默认回滚演练（一致、无泄漏/残留 goroutine/索引）。

## 5. 决策建议与未决问题

**维持“延后设计评审/NO-GO 默认翻转”**：关键不变量尚无完整设计/故障注入，缺归档的锁等待与混合负载证据，默认翻转改变公开或计费口径。**进入实现前置**：选定单方案并明确锁序/回退；补齐目标硬件 bench/pprof 与长采样；PF-04 仅在 `max_total_queued_bytes>0` 给出跨 shard 上界与异常归零协议；PF-05 先证 Registry 事务原子/epoch；完成迁移回滚与 API 兼容评审。**最小下一步**：仅做非默认开关的基准/pprof 与只读快照原型（PF-01 A 或 PF-05 B），不翻默认；PF-04 先补预算/内存联测与计费口径文档。

**未决问题**：代次快照失效频率与回退成本；跨 shard 预算误差/拒绝策略；Registry 分片全局容量与 `SnapshotState` 线性化点；`server_clients_shards`/`NewMap` 默认分片取舍；单次计费 v2 迁移与签名。

## 6. 关联文档

[`performance_architecture_review_2026-12-30.md`](../performance_architecture_review_2026-12-30.md)、[`performance_architecture_fix_plan_2026-12-30.md`](../performance_architecture_fix_plan_2026-12-30.md)、[`remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)、[`prf2_defaultization_decision_2026-12-31.md`](../prf2_defaultization_decision_2026-12-31.md)、[`performance_implementation_review_2026-12-31.md`](../performance_implementation_review_2026-12-31.md)、[`map_pool_sharding_plan.md`](../map_pool_sharding_plan.md)、[`remaining_plans_status.md`](../remaining_plans_status.md)、[`defaultization_evidence.md`](../../design/defaultization_evidence.md)、[`lock_graph.json`](../../design/lock_graph.json)

## 7. 核对修订（2027-01-01）

- 引文校正：PF-01 Manager `mu` 在 `internal/spacemanager/spacemanager.go:77`（`:95` 为 `memberVersion` 初始化），写入口约 `:164-537`；PF-05 分片锁锚点 `internal/pkg/concurrentmap/map.go:117-130`（调用点 `:215/:382/:422`），`cleanupClosedClients` 覆盖 `server.go:2111-2140`、分片字段 `:3389-3392`；PF-01 回调路径才经 `broadcastMemberState`，非回调直接 `sendTo` 并仍做最终复核。
- 设计前置补充：PF-01 选项 A 需明确批量版本快照与最终锁内成员/token/关闭复核的线性化关系（防 TOCTOU）；PF-04 需定义预留句柄的 shard/代次绑定与回退释放路由，并注明默认 `max_total_queued_bytes=0` 会关闭全局预算（`shared_payload_single_charge=false` 时更无实际计费差异）；PF-05 需补 `TokenInUse(token)` 分片路由/线性化与回退重建协议（`internal/registry/registry.go:539-557`）。详见 [`deferred_design_reviews_verification_2027-01-01.md`](deferred_design_reviews_verification_2027-01-01.md) §1.1。
