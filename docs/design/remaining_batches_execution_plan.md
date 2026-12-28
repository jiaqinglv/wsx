# 剩余实施批次自动执行规划（B8–B13）

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：本文 B1–B15 历史规划保留作规划记录；B16–B23 已由 [`remaining_batches_execution_plan_round2.md`](remaining_batches_execution_plan_round2.md) 收尾完成（v2 破坏性变更、SpaceManager 单一数据源、字段/锁私有化与拆锁、协议 v2 默认/畸形帧严格默认、TLS 热更新 opt-in、根包 gin/Kratos 移除、旧 Pool API/`SetTask` 移除、NOTICE 定稿等均已完成）。当前残余见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)（仅范围外四项与发布流程项），v2 迁移/回滚见 [`v2_breaking_changes.md`](v2_breaking_changes.md)，默认化证据见 [`defaultization_evidence.md`](defaultization_evidence.md)。
>
> 下表“当前基线/执行状态”为 2026-12-23 规划时点记录（历史基线 `2df6367`）；当前基线为 `572fdbd`。

- 日期：2026-12-23（2026-12-24 收尾状态同步）
- 历史规划基线：`2df6367`（历史基线；B1–B15 已推送；B13 默认化证据/P8 收尾、B14 P6-2c 全路径所有权/`adapters/kratos`、B15 测试治理已实施）；当前基线：`572fdbd`
- 后续执行计划：本规划 B8–B13 已完成，B16 起重规划见 [`remaining_batches_execution_plan_round2.md`](remaining_batches_execution_plan_round2.md)（B16–B23 已完成收尾）。
- 执行状态（历史时点，截至 2026-12-23）：本规划 B8–B13 的兼容/opt-in 可实施切片已按批完成；其中原“未完成/延后项”（v2 破坏性变更、根包接入、默认化切换、NOTICE 人工核实等）截至 2026-12-24 已在 B16–B23 全部收尾完成，当前残余见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md) 与 [`v2_breaking_changes.md`](v2_breaking_changes.md)。
- 本规划用于后续“规划→分批实施→回归→提交→推送”的自动执行；每批可独立提交/回滚，`LegacySelfCallDetection` 始终保持默认关闭（仅 opt-in）。
- 范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）不在本批自动执行范围。

## B8：P1 内部状态容器基础（不接根包）

- `internal/clientstate`：严格结构体 `OutboxQueue[M]`（与现有 channel `Outbox[M]` 并存，不替换生产路径）、`CloseOutcome` 纯状态基础（resourceDone/closeDone/错误聚合边界，后续根包适配）
- `internal/serverstate`：`Lifecycle` 纯状态机（Created/Running/Stopping/Stopped 迁移与并发 CAS，替代后续根包 state 字段的 foundation）
- `internal/registry`：纯客户端注册表（ID/owner token/epoch/配额预留/原子删除语义，无根类型）
- `internal/lockorder`（或 `tools/lockorder`）：锁节点/锁边清单生成与机械检查基础（AST/接口标记，后续接入 CI）
- 验收：各包 100% 覆盖、race、基准/文档注释；不改根包默认行为。

## B9：P1 根包状态归属集成 + P2 回调边界

- 根包 `client.go`/`space.go`/`space_async.go`/`stop_notify.go`：`OutboxQueue` 严格化迁移、`CloseOutcome`/`CloseState` 与 Stop 通知器联合、Phase 2b `Lifecycle`/`StopState`/`CallbackControl` 接入
- `internal/registry` 接入 `Server.clients`/pendingConns/token/epoch（保留 `ServerMutex` 兼容薄包装）
- P2-5 `OnHandshake`/入站回调可配置超时、有界并发/残留统计（默认关闭、轮询/顺序语义保持）
- 验收：全量 test/race/faultinject/100% 覆盖、Stop/Close/回调/锁边回归；根文件单 owner 串行。

## B10：P3 SpaceManager 根包接入与 API/锁治理

- `internal/spacemanager` 接入 `Space`/`Client`/`Server.spaces`，移除成员双写与包级 `spaceRelationMu` 共享路径（未注册空间/无 Server 客户端归属契约先冻结）
- 公共字段/锁迁移层：缺失访问器/快照、deprecated、v2 私有化清单；live `*Map` 读写视图/收紧方案；`connect.ClientConnect` 字段治理
- 验收：成员不变量/并发 Join-Exit-Delete-Close/Rename/父子环路、100% 覆盖/race/基准；兼容轨道默认行为不变。

## B11：P4 协议 v2/API/依赖适配

- 协议版本标识/协商/Legacy 解码、v1/v2 互操作矩阵、旧类型 6/7 处理、Codec 接口接入（基准通过后启用）
- 畸形帧统一策略、未认证控制帧策略、服务端自定义 `tls.Config`/证书/opt-in `RequireTLS`（默认严格 `wss` 不变）
- gin/Kratos 适配移入独立包/模块，根包公开类型 v2 迁移 shim；`EnableTextCustom` 已移除保持严格 JSON
- 验收：黄金帧/fuzz/互操作/依赖审计/100% 覆盖；v2 破坏清单与迁移文档。

## B12：P6 零拷贝/内存与性能深化

- 公开零拷贝/帧池：P6-2a 所有权/Release 契约、内部帧池接入 Outbox/发送、公开零拷贝 API（opt-in，默认安全拷贝）
- P6-1 Map/Pool profile、`Server.clients` 内部试点/默认化评估；回调无锁计数、`RecheckAuthOnSend` 版本 shadow 预检、`Map.Range`/MapBuffer 默认路径评估
- 验收：UAF/race/faultinject/泄漏、benchmark/benchstat、回滚开关与契约测试。

## B13：P7 默认化/v2 发布 + P8 治理收尾

- P7-1 证据矩阵、P7-2 默认切换批次（心跳 index/共享帧/Stop async/SendQueue/异步广播/Map-Pool 分片/零拷贝默认/OnClosed 等，逐项评审）、P7-3 v2 破坏性变更/迁移/发布门禁
- P8 错误常量清理、测试治理（白盒/sleep/round9）、NOTICE pool 上游 tag/checksum、README/示例/迁移文档
- 验收：全量回归（gofmt/vet/test/race/faultinject/coverage/基准/README 契约）、v2 兼容矩阵；默认变更具备证据与回滚。

## 执行规则

1. 每批用 3–5 个只读/实施子代理，按文件所有权切分；根包共享文件单 owner 串行。
2. 每批结束：全量/关键包测试 → 修复 → 更新状态文档 → `git add -A` → 提交 → 推送 `origin/main`。
3. 任一批失败：记录阻塞原因、保留已完成切片，不强行提交半成品；先修复或回退该批改动。
4. 批间保持默认行为兼容；破坏性变更集中 P4/P7 v2 轨道并保留迁移 shim。
