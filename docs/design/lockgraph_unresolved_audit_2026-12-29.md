# lockgraph unresolved 复核记录（2026-12-29）

> **2026-12-31 更新（L6）**：`connect/` 已纳入默认扫描，基线刷新为 100 节点 / 56 边 / 157 未解析（新增 connect/ 17 节点 / 11 边 / 14 项 unresolved，均为跨函数/接口方法/回调保守标记）；本文以下 80 节点 / 42 边 / 143 项 unresolved 为 2026-12-29 当时基线审计记录（历史快照），保持不变；当前 2027-01-01 工作树基线为 119 节点 / 103 边 / 197 未解析（上一轮 100 节点 / 56 边 / 157 未解析为历史）。

> 状态：**仓库内自动复核记录（只读源码核查），非正式独立评审签核**。本文对 `docs/design/lock_graph.json` 中 2026-12-29 当时基线（80 节点 / 42 边）的 143 项 `unresolved` 按文件/函数/原因聚合后逐类核实锁路径，确认是否属于保守标记、是否存在真实锁风险或需要豁免。**不修改锁图基线 JSON**，不伪造签名或 PASS 结论；正式独立评审仍待外部。

- 复核日期：2026-12-29
- 代码基线：`HEAD = c5980c4`（主工作区另有并行未提交改动，本次复核未修改任何 Go 代码或 `docs/design/lock_graph.json`）
- 工具与命令：`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`
- 实测输出（2026-12-29 当时基线，退出码 0）：

```text
lockgraph: OK (80 nodes, 42 edges, 143 unresolved)
```

- 基线文件：[`lock_graph.json`](lock_graph.json)（2026-12-29 当时基线 `version=1`，80 节点 / 42 边 / 143 unresolved；无 `exemptions` 字段；当前 2027-01-01 工作树为 119 节点 / 103 边 / 197 unresolved（上一轮 100/56/157 为历史））
- 扫描/检查语义依据：`internal/lockgraph/scan.go`（无法静态求锁摘要的跨函数/接口/泛型/闭包调用写入 `unresolved`，同时不产生锁边）、`internal/lockgraph/check.go`（`unregistered_unresolved` 与 `stale_unresolved` 均导致 `-check` 失败）。
- 历史评估参见 [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §4（同口径：`unresolved` 为保守标记，不是已解析锁边，也不代表 0 未解析）。

## 1. 总数与原因分布

143 项 unresolved 按扫描器 `reason` 归类为 4 大类（合计 143）：

| 原因类别 | 数量 | 占比 | 典型 reason 明细（数量） | 初步性质 |
|---|---:|---:|---|---|
| `unknown lock summary` | 54 | 37.8% | `Map.Get` 19、`Map.Len` 9、`Map.Range` 8、`Map.Del` 4、`BroadcastTask.addOutcomeLocked` 4、`Map.Set` 3、`Map.Insert` 2、`Snowflake.nowMillis` 1、`WSConfig.Validate` 1、`Server.Serve` 1、`BroadcastTask.abortedOutcome` 1、`WSConfig.TLSCert` 1 | 泛型/本地类型方法或本地函数未建模锁摘要；需确认是否为叶子锁/只读/短临界区 |
| `unknown receiver type` | 52 | 36.4% | 接口/外部类型方法（`Clock.Now/Sub`、`time.Time.After`、`error.Error`、`tls.Config.Clone`、`PayloadLease.Enqueue`、registry/lifecycle/stopState/connState/space 内部方法、`atomic.Pointer` 等）；另含 2 项局部新建对象（`ctrl.Close`、`created.ReleaseContext`） | 扫描器未解析 receiver 具体类型；多为原子/纯内存/内部状态原语，无用户回调 |
| `unknown callee` | 36 | 25.2% | `fail` 14、`addErr` 12、`unlock` 2、`hook` 2、`convert` 1、`fn` 1、`handler` 1、`prev` 1、`releaseLocks` 1、`releaseLocal` 1 | 局部闭包/回调/辅助函数；需逐一确认是否在持锁时获取新锁或回调用户代码 |
| `unknown lock identifier` | 1 | 0.7% | `heldSpaceMu` 1 | 局部锁变量别名，扫描器无法关联到节点 |
| **合计** | **143** | **100%** | — | — |

## 2. 按文件分布

| 文件 | 数量 | 占比 | 主要函数（未解析项数） |
|---|---:|---:|---|
| `server.go` | 49 | 34.3% | `Start` 5、`Stop` 8、`exitSpace` 5、`tryRegisterClientReserved` 5、`DeleteSpace` 3、`reserveConnLocked` 3、`Stats` 2、`GetClientStatus` 2、`clearSpaces` 2、`joinSpace` 2、其余查询/治理函数各 1 |
| `space_async.go` | 33 | 23.1% | `Client.sendPreparedForSpaceAsync` 19、`spaceBroadcastHub.finishClaimed` 6、`finishClaimed.funcLit` 2、其余 6 个函数各 1 |
| `client.go` | 22 | 15.4% | `finishCloseAfterPanicLocked` 6、`finishCloseResource` 3、`sendPreparedForSpaceFrameWithLease` 3、`finishCloseAfterPanicLocked.funcLit.funcLit` 2、`sendPreparedForSpaceFinalWithLease` 2、其余 6 个函数各 1 |
| `internal/broadcaststate/hub.go` | 8 | 5.6% | `finalizeLocked` 6、`finalizeLocked.funcLit` 2 |
| `heartbeat_index.go` | 7 | 4.9% | `heartbeatHealthCheck` 3、`heartbeatNow` 2、`heartbeatAttachInfo` 1、`putEntryIfOwned` 1 |
| `space.go` | 5 | 3.5% | `renameInternal` 3、`Join` 1、`joinMembershipLocked` 1 |
| `space_adapter.go` | 5 | 3.5% | `unregisteredSpaceAdapterForShadow` 2、`registerSpaceWithMembers` 1、`seedMember` 1、`Server.spaceAdapter` 1 |
| `governance.go` | 4 | 2.8% | `SpaceNames` 2、`SpaceCount` 1、`HasSpace` 1 |
| `router.go` | 2 | 1.4% | `BinaryRouter.BindServer.funcLit` 2 |
| `tls_server.go` | 2 | 1.4% | `SetTLSConfig` 1、`fileTLSConfig` 1 |
| `callback_control.go` | 1 | 0.7% | `callbackController` 1 |
| `internal/clock/fake.go` | 1 | 0.7% | `Fake.Advance` 1 |
| `internal/pkg/concurrentmap/map.go` | 1 | 0.7% | `SnapshotTransform` 1 |
| `internal/pkg/idgen/snowflake.go` | 1 | 0.7% | `Snowflake.NextIDWithError` 1 |
| `internal/spacemanager/spacemanager.go` | 1 | 0.7% | `WalkSpaceMembers` 1 |
| `protocol_codec.go` | 1 | 0.7% | `connProtocol.lockAutoInbound` 1 |
| **合计** | **143** | **100%** | — | — |

## 3. 分类口径与核实结论

分类代码（下节逐函数标注）：

- **K1 内部数据/叶子锁方法**：`Map.Get/Len/Range/Del/Set/Insert`、`BroadcastTask.addOutcomeLocked/abortedOutcome`、`WSConfig.Validate/TLSCert`、`Server.Serve`、`Space`/`Server` 内部短临界区加密/查询辅助。`Map` 为独立泛型叶子锁，所有 `Map.*` 不调用用户代码（`Map.Range` 回调在内部快照锁释放后执行）；`BroadcastTask.addOutcomeLocked` 只写任务结构体计数/样本切片；其余为配置读取或短查询。**保守标记，未发现重入/逆序风险。**
- **K2 接口/标准库/原子/状态原语方法**：`Clock.Now/Sub`、`time.Time.After`、`error.Error`、`tls.Config.Clone`、`PayloadLease.Enqueue`、`clientstate`/`serverstate`/`registry`/`stopState`/`StopAttempt`/`Lifecycle`/`connState`/`Space` 内部方法、`atomic.Pointer`/`atomic.Int64` 等。逐个核实实现为原子操作、纯内存计算或自有叶子状态锁，不调用用户回调、不反向获取业务锁。**保守标记，未发现真实锁风险。**
- **K3 回调/闭包/辅助函数**：`addErr`/`Error()` 仅局部误差去重与文本比较（纯内存）；`unlock`/`releaseLocks`/`releaseLocal`/`fail` 仅释放当前已持有的锁、归还本地字节预算并返回结果（不获取新业务锁）；`hook` 为 `frame.beforeReserveCAS`，仅测试故障注入，生产为 `nil`；`Router.BindServer` 中的 `handler`/`prev` 在 `BindServer` 锁内仅**构造闭包**，实际在消息分发阶段无锁执行；`SnapshotTransform` 的 `convert` 有包内“纯 O(1)、不得重入 Map/获取其他锁”契约（`map.go:369-370`）；`Manager.WalkSpaceMembers` 的 `fn` 唯一生产调用点（`space_adapter.go:897-910`）只追加成员快照切片，不回调 Manager。**保守标记，未发现真实死锁/锁序风险。**
- **K4 局部锁别名**：`heldSpaceMu` 是 `Client.sendPreparedForSpaceAsync` 中 `spaceMu := space.spaceLock()` 的局部变量（`space_async.go:2031-2054`），`releaseLocks` 先 `heldSpaceMu.RUnlock()` 再 `c.rwMutex.RUnlock()`，与获取顺序（`Client.rwMutex.RLock` -> `Space.spaceMutex.RLock`）逆序，符合全局锁序。**扫描器无法跟踪局部别名导致的保守标记，无真实风险。**
- **K5 局部新建未发布对象方法**：`callback_control.go:57` 的 `ctrl.Close()` 作用于刚创建、尚未发布到 `ws.callbackCtrl` 的局部 `Controller`；`server.go:506` 的 `created.ReleaseContext(...)` 作用于刚创建、尚未绑定到 `ws.task` 的局部任务池。**无共享锁竞争/逆序风险，保守标记。**

**总体结论**：143 项 unresolved 均为扫描器对跨函数/接口方法/泛型/闭包/局部别名/未发布对象的保守标记；逐类只读核实后**未发现真实锁风险**，**无需新增或修改 `exemptions`**，**不修改** [`lock_graph.json`](lock_graph.json)。`-check` 已确认基线一致；任何后续新增/消失的 unresolved 都会触发人工复核。

## 4. 逐函数聚合与分类（67 组，合计 143）

> 原因缩写：S=`unknown lock summary`，R=`unknown receiver type`，C=`unknown callee`，L=`unknown lock identifier`。分类见 §3。

| 文件 / 函数 | 数量 | 原因分布 | 分类 |
|---|---:|---|---|
| `callback_control.go` `Server.callbackController` | 1 | R=1 | K5 |
| `client.go` `Client.finishCloseAfterPanicLocked` | 6 | R=2, S=4 | K1/K2 |
| `client.go` `Client.finishCloseResource` | 3 | R=3 | K2 |
| `client.go` `Client.sendPreparedForSpaceFrameWithLease` | 3 | C=2, R=1 | K2/K3 |
| `client.go` `Client.finishCloseAfterPanicLocked.funcLit.funcLit` | 2 | R=2 | K2 |
| `client.go` `Client.sendPreparedForSpaceFinalWithLease` | 2 | C=1, R=1 | K2/K3 |
| `client.go` `Client.GetSpace` | 1 | S=1 | K1 |
| `client.go` `Client.GetSpaces` | 1 | S=1 | K1 |
| `client.go` `Client.GetSpaces.funcLit` | 1 | R=1 | K1 |
| `client.go` `Client.exitSpaceWithLock` | 1 | S=1 | K1 |
| `client.go` `Client.finalizeCloseOutcome` | 1 | R=1 | K2 |
| `client.go` `Client.sendOwned` | 1 | R=1 | K2 |
| `governance.go` `Server.SpaceNames` | 2 | S=2 | K1 |
| `governance.go` `Server.HasSpace` | 1 | S=1 | K1 |
| `governance.go` `Server.SpaceCount` | 1 | S=1 | K1 |
| `heartbeat_index.go` `Server.heartbeatHealthCheck` | 3 | S=3 | K1 |
| `heartbeat_index.go` `Server.heartbeatNow` | 2 | R=2 | K2 |
| `heartbeat_index.go` `Server.heartbeatAttachInfo` | 1 | R=1 | K2 |
| `heartbeat_index.go` `Server.putEntryIfOwned` | 1 | S=1 | K1 |
| `internal/broadcaststate/hub.go` `finalizeLocked` | 6 | C=6 | K3 |
| `internal/broadcaststate/hub.go` `finalizeLocked.funcLit` | 2 | R=2 | K2/K3 |
| `internal/clock/fake.go` `Fake.Advance` | 1 | R=1 | K2 |
| `internal/pkg/concurrentmap/map.go` `SnapshotTransform` | 1 | C=1 | K3 |
| `internal/pkg/idgen/snowflake.go` `Snowflake.NextIDWithError` | 1 | S=1 | K2 |
| `internal/spacemanager/spacemanager.go` `Manager.WalkSpaceMembers` | 1 | C=1 | K3 |
| `protocol_codec.go` `connProtocol.lockAutoInbound` | 1 | R=1 | K2 |
| `router.go` `BinaryRouter.BindServer.funcLit` | 2 | C=2 | K3 |
| `server.go` `Server.Stop` | 8 | R=8 | K2 |
| `server.go` `Server.Start` | 5 | R=4, S=1 | K1/K2 |
| `server.go` `Server.exitSpace` | 5 | R=4, S=1 | K1/K2 |
| `server.go` `Server.tryRegisterClientReserved` | 5 | R=3, S=2 | K1/K2 |
| `server.go` `Server.DeleteSpace` | 3 | R=1, S=2 | K1/K2 |
| `server.go` `Server.reserveConnLocked` | 3 | R=2, S=1 | K1/K2 |
| `server.go` `Server.GetClientStatus` | 2 | R=1, S=1 | K1/K2 |
| `server.go` `Server.Stats` | 2 | S=2 | K1 |
| `server.go` `Server.clearSpaces` | 2 | S=2 | K1 |
| `server.go` `Server.joinSpace` | 2 | S=2 | K1 |
| `server.go` `Server.GetAllSpaceName` | 1 | S=1 | K1 |
| `server.go` `Server.GetSpace` | 1 | S=1 | K1 |
| `server.go` `Server.GetSpaceClientsId` | 1 | S=1 | K1 |
| `server.go` `Server.GetSpaces` | 1 | S=1 | K1 |
| `server.go` `Server.GetSpaces.funcLit` | 1 | R=1 | K1 |
| `server.go` `Server.LookupSpace` | 1 | S=1 | K1 |
| `server.go` `Server.Start.funcLit` | 1 | S=1 | K1 |
| `server.go` `Server.cleanupClosedClients` | 1 | S=1 | K1 |
| `server.go` `Server.ensureTaskPool` | 1 | R=1 | K5 |
| `server.go` `Server.registeredSpace` | 1 | S=1 | K1 |
| `server.go` `Server.snapshotClients` | 1 | S=1 | K1 |
| `server.go` `Server.upgradeAdmissionPrecheck` | 1 | S=1 | K1 |
| `space.go` `Space.renameInternal` | 3 | S=3 | K1 |
| `space.go` `Space.Join` | 1 | S=1 | K1 |
| `space.go` `Space.joinMembershipLocked` | 1 | S=1 | K1 |
| `space_adapter.go` `unregisteredSpaceAdapterForShadow` | 2 | R=2 | K2 |
| `space_adapter.go` `Server.spaceAdapter` | 1 | R=1 | K2 |
| `space_adapter.go` `spaceManagerAdapter.registerSpaceWithMembers` | 1 | S=1 | K1 |
| `space_adapter.go` `spaceManagerAdapter.seedMember` | 1 | S=1 | K1 |
| `space_async.go` `Client.sendPreparedForSpaceAsync` | 19 | C=17, R=1, S=1 | K2/K3 |
| `space_async.go` `spaceBroadcastHub.finishClaimed` | 6 | C=6 | K3 |
| `space_async.go` `spaceBroadcastHub.finishClaimed.funcLit` | 2 | R=2 | K2/K3 |
| `space_async.go` `BroadcastTask.recordOutcome` | 1 | S=1 | K1 |
| `space_async.go` `Client.sendPreparedForSpaceAsync.funcLit` | 1 | L=1 | K4 |
| `space_async.go` `Server.submitSpaceBroadcast` | 1 | S=1 | K1 |
| `space_async.go` `spaceBroadcastHub.failSnapshotMembers` | 1 | S=1 | K1 |
| `space_async.go` `spaceBroadcastHub.finalizeSnapshotDirect` | 1 | S=1 | K1 |
| `space_async.go` `spaceBroadcastHub.handleDispatchPanic` | 1 | S=1 | K1 |
| `tls_server.go` `Server.SetTLSConfig` | 1 | R=1 | K2 |
| `tls_server.go` `Server.fileTLSConfig` | 1 | S=1 | K1 |

## 5. 重点路径复核备注（只读源码依据）

| 路径/组 | 源码位置 | 核实结论 |
|---|---|---|
| `Client.sendPreparedForSpaceAsync`（19 项） | `space_async.go:2031-2298` | 锁域为 `Client.rwMutex.RLock` -> `Space.spaceMutex.RLock`；`releaseLocks`（先 `heldSpaceMu` 后 `rwMutex`）、`fail`、`releaseLocal` 只释放锁/归还本地预算或记录丢弃；`hook` 为测试故障注入（生产 `nil`）；`lease.Enqueue()` 仅获取租约自身状态锁；`task.abortedOutcome()` 只读原子/ctx；`heldSpaceMu.RUnlock()` 为局部别名（K4）。无新增业务锁边或逆序。 |
| `spaceBroadcastHub.finishClaimed`（8 项） | `space_async.go:1724-1790` | 仅持有 `task.mu`；`addErr` 为局部闭包，仅去重追加错误与 `Error()` 文本比较；解锁后再执行 Hub/释放缓冲等操作。无外部回调在 `task.mu` 下执行。 |
| `hub.finalizeLocked`（8 项） | `internal/broadcaststate/hub.go:508-566` | 文档化锁序 `Hub.mu -> Task.mu`；`addErr`/`Error()` 仅局部错误去重与文本比较，无锁获取；`task.mu` 在函数内释放后再操作 Hub 字段。 |
| `Client.finishCloseAfterPanicLocked`（6 项） | `client.go:2987-3033` | 调用方持有 `Client.rwMutex`；`spaces.Range/Get/Del/Len` 为叶子 Map 操作；`space.getMember/removeMemberIfMatch/removeClientSpaceKeys/shadowEnabled` 内部遵循 `Client.rwMutex -> Space.spaceMutex -> adapter.mu` 顺序，且调用处未持 Space 锁；`shadowEnabled` 读锁快照后释放。无逆序。 |
| `Router.BinaryRouter.BindServer`（2 项） | `router.go:155-185` | `handler(messageType, client, message)` / `prev(...)` 位于 `BindServer` 持锁期间**构造的闭包体内**；`BindServer` 执行时只赋值 `s.OnBinaryMessage`，真正分发在消息到达时、无 `serverLock/callbackCfgMu` 持有。扫描器保守标记。 |
| `Manager.WalkSpaceMembers`（1 项） | `internal/spacemanager/spacemanager.go:641-660`、`space_adapter.go:897-910` | `fn` 在 `m.mu.RLock` 下调用；唯一生产调用方只读取 `memberClients` map 并追加 `spaceMember` 切片，不回调 Manager/不获取写锁。保守标记。 |
| `SnapshotTransform.convert`（1 项） | `internal/pkg/concurrentmap/map.go:369-370,395-405` | 注释明确 `convert` 仅供包内纯 O(1) 转换、不得重入 Map 或获取其他锁；所有调用点为 `MapEntry`/`SnapshotTransform` 纯构造。 |
| `space_async.go:2050 heldSpaceMu`（1 项） | `space_async.go:2031-2054` | 局部变量别名指向 `space.spaceLock()`；释放顺序先 Space 后 Client，与获取逆序。 |
| `server.go:1957 Server.Serve`（1 项，位于 `Server.Start.funcLit`） | `server.go:1966-1982` | `lock.Unlock()` 在启动 goroutine 之前已执行；`HttpServer.Serve` 在子 goroutine 中无 `serverLock` 运行，扫描器对闭包上下文保守标记。 |
| `server.go:506 created.ReleaseContext`、`callback_control.go:57 ctrl.Close`（2 项） | `server.go:498-508`、`callback_control.go:48-60` | 均作用于刚创建、尚未发布到共享字段的局部对象，不存在与共享状态相反的锁序。 |
| `Server.Stop` / `Server.Start` 生命周期方法（13 项） | `server.go:1890-1990,3070-3175` | `lc`/`reg`/`stopState`/`attempt` 为 `internal/serverstate`、`internal/registry` 的原子/CAS/叶子状态实现；`startMu`/`serverLock` 保护下不调用用户回调。无真实风险。 |
| `Space.renameInternal`（3 项） | `space.go:425-472` | 持 `relMu`、`spacesMu`、`Space.spaceMutex`；对 `owner.spaces` 的 `Get/Del/Set` 是叶子 Map 操作；顺序 `relMu -> spacesMu -> Space.spaceMutex` 与注释一致。 |
| `Map` 通用读写/遍历（`Get/Len/Range/Del/Set/Insert`）与 `space_adapter`/`heartbeat_index` 查询 | `client.go:1239-1274,1336,3002-3010`、`server.go:413-414,440,2109,2178,2682-2692,3219,3695-3698,3795-3852,3932-4020`、`governance.go:99-135`、`heartbeat_index.go:909,1229-1276`、`space.go:450-465,625,674`、`space_adapter.go:502,571` | `Map.*` 为独立叶子锁；`Range` 在锁外执行回调，且回调仅向新 Map/本地切片追加，不获取外层锁；`Del/Set/Insert` 仅更新 Map 自身。无重入或锁逆序。 |

## 6. 是否需要豁免 / 基线是否变更

- **真实风险**：未发现。所有 143 项均为保守标记或已知局部别名/未发布对象/无锁回调构造。
- **豁免**：不需要。`docs/design/lock_graph.json` 未包含 `exemptions`，本次复核**未修改**该基线 JSON（避免锁图门禁漂移）。
- **门禁结果**：`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` → `lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`，退出码 0。
- **后续约束**：新增锁/跨函数调用改动必须重新运行 `-check`；若确有合法新增 unresolved，需运行基线生成命令并人工 diff 复核节点/边/未解析差异，且豁免仅可写入 `exemptions` 并附 `reason`，不得批量绕过人工复核。
- **声明**：本文为**仓库内自动复核记录**，不是外部/独立评审结论，不构成发布签核；正式独立评审仍待外部。
