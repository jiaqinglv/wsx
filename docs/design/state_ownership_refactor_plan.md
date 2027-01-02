# 客户端与服务端状态归属重构方案

> **2027-01-01 工作树后续实施备注（未提交）**：Round6 A4 状态归属/投影收敛已落地——删除 `registrationTokenSeq`，`registryEpoch` 改 `registry.Epoch()`/`legacyRegistryEpoch`，`pendingConns` 改 `registry.Pending()`/`legacyPendingConns`，生产 `stopRunning/stopDone/stopErr` 收敛到 `stopState`（测试兼容 `stopCompat` 保留），`state/lifecycle` 共享原子存储（`ws.lifecycle.BindState(&ws.state)`），公开 `Client` 身份字段改为只读同步点；A5 `space_adapter.go` 删除 5 张重复表（仅留 spaces/合并 index/memberClients 与失效规则），未注册空间不再取全局 `unreg.relMu`，`internal/spacemanager/shadow_diff.go` 等测试专用代码移至 `_test.go`；PF-02 完整 Option C（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）；根包新增 `write_engine.go` P2（writer_pool 默认仍 false）；Round6 A1–A7 与 PRF-6c 模板 §4.6 已同步。lockgraph 当前 119 节点 / 103 边 / 203 未解析（107/59/158、100/56/157、98/54/157 为历史）；本地验证声明（原始日志未归档），外部项仍 NOT EXECUTED。

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：目标 owner 抽取与根包接入已全部完成：`internal/clientstate.OutboxQueue` 单一 owner（发送队列/在途/强关结算）、`internal/clientstate.ReportQueue/ConnState/Identity/CloseOutcome/CloseResult/LocalBudget/PayloadLease`、`internal/serverstate.Lifecycle/StopState/StopProgress/Metrics`、`internal/registry`、`internal/broadcaststate.Hub`、`internal/spacemanager.Manager` 单一数据源、`internal/lograte`/`internal/logsample` 已接入根包/connect（默认关闭零包装），Pool 锁采样为 opt-in，`prometheus.Histogram` 为独立 opt-in 包（未接入根包/connect 埋点、未自动注册）；根包/connect 字段与锁已私有化，live Map 收紧、`SetClients/SetSpaces` 收紧；`ServerMutex` 已拆为 `serverMutex`+`spacesMu`+`heartbeatIndexMu`+`addrMu`+`callbackCfgMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容）；lockgraph 当时基线 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 203 未解析，且已移除 callbackCfgMu；`unresolved` 为跨函数/泛型调用保守标记，用于人工复核而非已解析锁边）、`scripts/releasecheck` OK；第五轮 F1–F9 已修复（见 `design_issues_report_round5.md` 顶部状态）。待办/发布流程项见 `remaining_batches_blockers.md`（不限于范围外四项）；本文第 1/3/4 节保留历史现状/锁边记录，最新状态以本块与 `v2_breaking_changes.md`、`remaining_batches_blockers.md` 为准。

- 日期：2026-12-22（经子代理审查后修订；2026-12-24 收尾状态同步）
- 范围：根包 `ws` 中 `Server`/`Client`/`Space` 及 `space_async.go`、`stop_notify.go`、`heartbeat_index.go` 的状态归属与锁边界规划
- 当前实施/剩余汇总：B16–B23 已完成内部 owner 抽取与根包全部接入（`OutboxQueue` 单一 owner、Phase 2b `Lifecycle`/`StopState`/`StopProgress`/`Metrics`、`registry`、`broadcaststate.Hub`、`clientstate.ConnState`/`Identity`、`ServerMutex` 拆锁、SpaceManager 单一数据源、字段/锁/live Map 收紧、gin/Kratos 根包移除等）；当前仅余范围外四项与发布流程项，见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md) 与 [`v2_breaking_changes.md`](v2_breaking_changes.md)；历史复核记录（基线 `2df6367`，历史基线）与证据见 [`../performance/remaining_plans_status.md`](../performance/remaining_plans_status.md) §4 与 [`unfrozen_plans_replan.md`](unfrozen_plans_replan.md)；本文保留字段/锁边/阶段方案细节。
- 前置进展：已拆分 `internal/pkg/concurrentmap`、`internal/protocol`、`internal/safecall`、`internal/transport`、`internal/apierror`、`internal/config`、`internal/router`、`internal/heartbeat`、`internal/stopnotify`、`internal/broadcast`、`internal/spacemanager`、`internal/registry`、`internal/broadcaststate`、`internal/clientstate`、`internal/serverstate`、`internal/lockgraph`、`internal/lograte`、`internal/logsample`、`internal/framepool` 等；根包保留公开 API 别名/适配；**2026-12-22 已实施：Phase 1a `internal/clientstate.ReportQueue`、1b-1 `waitReadyWithAbort`、1b-2 `internal/budget.Claims`、1d-1 `CloseResult`、1d-2 `Outbox[M]`、1d-3 `LocalBudget`、2a `internal/serverstate.State/StopProgress`、Phase 4 删除 helper 收敛/只读快照/成员不变量测试、Phase 5 访问器/快照、`UpgradeHTTP/ServeHTTP`、`Health/HealthHandler`、`logNow` 与认证读截止时钟边界修正**；2026-12-24 收尾完整落地见顶部状态块及第 5 节各 Phase 标注。
- 约束：保持协议、公共 API/错误契约、关闭/回调语义兼容；不因重构改变并发安全门禁；现有白盒测试需伴随迁移而非删除覆盖

## 1. 现状与问题

### 1.1 当前状态分布（2026-12-22 历史现状；B16–B23 收尾后已迁移，见顶部状态块与第 3 节）

- `Server`（`server.go`）：同时承载公开回调/配置字段与：
  - 生命周期：`state`、`startMu`、`stopCh/stopDone/stopErr`、`stopRunning`、Stop 阶段标记/耗时/`closingClients`/`closedClientErrs`
  - 注册表：`clients`、`spaces`、`pendingConns`、`ServerMutex`
  - 心跳：`clock`、`monoOrigin*`、`heartbeatActiveCfg`、`heartbeatIdx`、`heartbeatCompat`、shadow/rearm 状态与大量原子计数（`heartbeatStateMu`/`heartbeatScanMu`/`heartbeatRearmMu`）
  - 关闭/通知：`stopNotify`、`stopNotifyMu`、`closingMu`、`outcome` 关联状态
  - 回调/限流：`callbackGoroutines`、`onConnectSem`/`authSem`、`inFlight`/`closeTracker`
  - 异步广播：`spaceBroadcast`、`spaceBroadcastInitMu`、`spaceRelMu`
  - 配置/统计：`cfg`、`Config`、`configGeneration` 相关缓存、全局预算原子变量
- `Client`（`client.go`）：同时承载公开字段（`Status`、`IsAuth`、`Conn`、`Name`、`WSServer` 等）与：
  - 连接/认证/心跳投影：`lastSeen*`、`authDeadline*`、`authEpoch`、`registrationToken`
  - 发送队列/预算：`sendCh`、`outboundMessage`、`queuedBytes`、`inFlight*`、`frameBudget`
  - 关闭/回调：`closedCh`、`closeDone`、`closeOutcome`、`closeErr`、`onClosedGID`、`closeNotified`
  - 错误上报：`reportQ *clientstate.ReportQueue[EventError]`（`reportQOnce` 惰性初始化）、`reportCallbackGID`、上报统计（原 `reportQueue/reportWorkerActive/reportWake/reportMu` 已迁入 `internal/clientstate`）
  - 空间索引：`spaces *Map[string,*Space]`（与 `Space.clients` 双写）
- `Space`（`space.go`）：`name`、`clients`、`fatherRef`、`spaceAuth`、`deleted`、`requireAuth`、`recheckAuthOnSend`、`policyVersion`、`owner`、`memberSeq`、`memberTokens`、广播快照缓冲；与 `Server.spaces`、`Client.spaces` 形成多份注册/成员关系状态。
- 锁现状：`ServerMutex`（同时保护 `clients`/`pendingConns`/`spaces`/`addr`/`heartbeatIdx`/`heartbeatCompat`/`OnBinaryMessage` 发布）、`spaceRelMu`、`closingMu`、`closedErrMu`、`taskMu`、`heartbeatStateMu`、`heartbeatScanMu`、`heartbeatRearmMu`、`stopNotifyMu`、`onConnectMu`、`authMu`、`spaceBroadcastInitMu`、`internal/serverstate.StopProgress.mu`；`Client.RWMutex`、`Client.SendMutex`、`HeartbeatTimeRWMutex`、`inFlightMu`、`outcomeMu`；`internal/clientstate.ReportQueue.mu`；`Space.SpaceMutex` 与包级 `spaceRelationMu`；`goroutineSet.shard.mu`、`FlightTracker.mu/waiters`、`stopNotifier.mu`、`cfgGenMu` 等叶子锁。
- 注意 `Server.clients` 部分读路径（`GetClientWithId`/心跳扫描等）不持 `ServerMutex` 而直接走 `Map` 内部并发；`GetClients()` 返回 live `*Map`；`Server.Config` 是导出副本而内部生效配置为 `cfg`（`configSnapshot()` 回退 `Config`）。

### 1.2 主要风险

1. **单一数据源缺失**：空间成员关系在 `Server.spaces`、`Space.clients`、`Client.spaces`、`memberTokens` 多份存储并手工同步；任何一次部分失败/回调交错都可能导致不一致。
2. **锁与状态耦合**：同一结构体内混合多域状态与多把锁，锁序分散在注释中，新增路径容易持锁调用回调、跨状态嵌套锁或产生锁序反转。
3. **状态机边界不清**：`Close`、`Stop`、空间发送、心跳回退、异步广播互相读取/写入私有字段，难以独立验证生命周期不变量。
4. **测试强耦合私有字段**（2026-12-22 复核统计，按根包 `*_test.go` 口径）：`Client.RWMutex` 约 324 次/36 文件、`srv.clients` 约 107 次/20 文件（广义 `.clients` 187/24）、`.sendCh` 约 89 行/13 文件（`c.sendCh` 35/10）、`srv.state` 直接字段约 15 处/4 文件、`Client{...}` 字面量约 167 处/32 文件（全仓含 connect/example 223/41）、`outboundMessage` 49 行/15 文件、`.queuedBytes` 68/7、`frameBudget`/`newFrameBudget` 82/3、`closeOutcome`/`.outcome` 17/1、`.closeDone` 37/10、`.drainDeadline` 6/4；导出字段/锁契约（`Client.RWMutex`、`Space.SpaceMutex`、`Server.Config/Router/ServerMutex`）被测试/示例直接依赖。直接移动字段会破坏编译与外部兼容，必须按状态域配套迁移测试与访问器。

## 2. 目标与非目标

### 目标

1. 每个可变状态有唯一 owner 结构/锁，其他模块只能通过明确方法或只读快照访问。
2. 固化并机械化验证锁顺序，回调与阻塞 I/O 一律在无锁状态执行。
3. 空间成员关系收敛为单一数据源（`SpaceManager`/空间注册表），消除兼容双写。
4. 保持公开 API/错误码/回调语义与协议兼容；逐步将公开可变字段改为受控访问器或快照。
5. 按阶段可独立合并、可回滚、每阶段保持 100% 覆盖率、race/faultinject/benchmark 门禁。

### 非目标

- 不改消息协议、认证策略、重连/广播模型和配置语义。
- 不引入集群/分布式会话、持久化或新的任务调度模型。
- 不在本轮重写网络读写模型或更换底层依赖。

## 3. 目标状态模型与归属矩阵

### 3.1 Server 状态分区

| 状态分区 | 内容 | 建议 owner（内部包/类型） | 锁/同步 | 关键不变量 |
|---|---|---|---|---|
| 生命周期 | `state`、`startMu`、`stopRunning`、`stopOnce`、`stopCh/stopDone/stopErr`、`wg *sync.WaitGroup`、`wgWait*`、任务池租约 `taskLease/taskLeases/taskLeaseByPool/taskGen/taskFrozen*`（B17a 已实现多代租约）、`stop*` 指标（`stopStagesDone/stopLastErrorStage/stopStageMu` 已迁入 `internal/serverstate.StopProgress`） | `internal/serverstate.Lifecycle`/`StopState`/`StopProgress`（已抽包并由 B16a 接入根包；`internal/serverstate.Metrics` 已抽包接入） | `startMu` + 原子状态；`StopProgress.mu`/`StopState.mu` | 正常 `Created -> Running -> Stopping -> Stopped`，但允许零值/`Created` 的 `Stop` 直接 `Stopping -> Stopped`；Stop 幂等；阶段完成标记跨重试持久 |
| 客户端注册表 | `clients`、`pendingConns`、`registrationTokenSeq`、`registryEpoch` | `internal/registry.Clients`（B16b 已接入根包，保留只读投影） | `serverMutex`（clients/registry/pending 域，公开 `ServerMutex` 已私有化/拆分） | ID 唯一；配额原子预留/复核；owner token 身份删除；`Len` 与索引一致；`Stop` 准入关闭与 `reserveConn/tryRegisterClient` 同锁事务 |
| 空间注册表/成员 | Server 命名空间、父子关系、成员关系（见 3.3） | `internal/spacemanager.Manager` 单一数据源（B20 S2 已接入根包，移除双写与包级 `spaceRelationMu`；`SpaceManagerMode` 默认 `manager`） | 适配器 `relMu -> serverMutex -> client.rwMutex -> spaceMutex -> adapter.mu -> Manager.mu`（lockgraph 已登记） | 名称唯一；父子无环/同 Server；成员与 token 由 Manager 统一维护；删除原子摘除+锁外清理 |
| 配置快照 | 私有化 `cfg`、`GetConfig()` 副本、配置代次缓存（`cfgGenMu` 仅保护手工配置代次） | 根包私有化配置快照 + 访问器（B20 已私有化 `Server.Config` 等字段） | `configSnapshot()` 返回内部快照副本 | 运行期持内部快照；配置代次单调；对外修改 `Config` 不再影响内部活动快照 |
| Stop/关闭协调 | `closingClients`、`closingEntry`（持有 `*Client`/`*closeOutcome`）、`closeOutcome`、`closedClientErrs`、`stop*` 指标（阶段状态已迁入 `StopProgress`） | `internal/serverstate.StopState`/`StopProgress` + `internal/clientstate.CloseOutcome`/`CloseResult` + 通知器联合（B16a 已接入完成）；`OutboxQueue` 负责发送/在途/强关结算 | `closingMu`/`StopProgress.mu`/`closedErrMu`/`stopNotifyMu` + 通知器 `notify.mu`（`closingMu -> notify.mu`、`stopNotifyMu -> stopNotifier.mu`；`serverLock -> callbackCfgMu`；真实边已登记 lockgraph） | 终端槽预准入只占一次；资源完成与回调完成两阶段分离；`closeDone` 完成边界不变；跨包 `CloseOutcome` 契约已定义并落地 |
| 心跳协调 | `clock`、`monoOrigin*`、`heartbeatActiveCfg`、`heartbeatIdx`/`heartbeatCompat`（由 `heartbeatIndexMu` 保护）、shadow/rearm 队列与计数 | 心跳纯索引/协调器已抽取并接入根包（B16b/B16c；`heartbeatIndexMu` 独立拆锁） | `heartbeatStateMu`、`heartbeatScanMu`、`heartbeatRearmMu`、`heartbeatIndexMu`；扫描校准字段仅靠 `heartbeatScanMu` 串行 | 单飞扫描；owner/token 校验后动作；fallback 向量与 stats 一致；索引与注册表 epoch 一致；`ServerMutex -> heartbeatStateMu` 历史嵌套边已随拆锁/锁外预取消除并登记 lockgraph |
| 回调执行控制 | `callbackGoroutines`（`goroutineSet.shard.mu`）、`onConnectSem`/`authSem` + residual/timeouts、`inFlight`/`closeTracker`（`FlightTracker.mu/waiters`） | `internal/callbackcontrol`（B17b 已接入根包，默认关闭零行为变化）；回调执行留在根包 | 各自小锁/原子；回调无锁执行 | 回调可重入检测正确；超时残留受上限约束；不持状态锁执行用户回调 |
| 异步广播 | `spaceBroadcastHub`、每 Space coordinator/队列/worker、`SpaceBroadcast*` stats | `internal/broadcaststate.Hub`（B16c 已抽包并接入根包 `space_async.go` 适配；配置/hash/context 辅助在 `internal/broadcast`） | `spaceBroadcastInitMu` + hub/coordinator 锁（lockgraph 已登记） | 同 Space 整任务串行 FIFO（`coord.active`/`pending`，同收件人跨任务保序，无细粒度 auth sequence gate）；队列/任务/认证槽有界；Delete/Stop/Close 生命周期收敛 |
| 全局预算/统计 | `globalQueued`、共享帧原子、异常/超时/丢弃等计数 | `internal/serverstate.Metrics`（B16c 已抽包接入根包，原子字段） | 原子操作/CAS 下界 | 收支平衡；异常单调；仅观测不反向驱动业务状态 |

### 3.2 Client 状态分区

| 状态分区 | 内容 | 建议 owner | 锁/同步 | 关键不变量 |
|---|---|---|---|---|
| 身份与快照 | `ID/Type/Path/RemoteAddr/RealRemoteAddr`、`ConnectTime`、`WSServer`、`config` 快照 | `internal/clientstate.Identity`（B16c 已抽包接入根包；只读访问器/快照；公开可变字段已私有化） | 构造后只读（可变展示名走 `Name` owner） | 注册后身份不可变；配置为创建期不可变快照 |
| 连接/认证/心跳状态 | `Status`、`IsAuth`、`Conn`、`Name`、`HeartbeatTime`、`lastSeen*`、`authDeadline*`、`authEpoch`、`registrationToken`、monotonic 投影 | `internal/clientstate.ConnState`（B16c 已抽包接入根包；公开字段/锁私有化，经访问器/快照/受控迁移读写） | ConnState 内部锁 + 热路径原子（`Client.rwMutex` 已私有化，兼容访问契约保留） | 状态单向迁移（关闭不可逆）；认证/心跳投影单调；关闭后拒绝写入连接/认证 |
| 发送队列与预算 | `sendCh`、`outboundMessage`、`queuedBytes`、`inFlight*`、写协程生命周期/丢弃统计 | `internal/clientstate.OutboxQueue` 单一 owner（B16a 已接入根包，含 `inFlight*`/强关结算/预算边界）；`Outbox[M]`/`LocalBudget`/`frameBudget`/`budget.Claims` 为组成与边界类型 | `OutboxQueue` owner 锁 + 队列 channel + 原子预算；入队锁序受控 | 本地/全局预算入队预留、出队/强关恰好结算一次；payload 不被提前清零/复用。`frameBudget` 是跨客户端/空间异步广播共享的计费原语（持有 `*Server` 并更新全局统计），由 OutboxQueue/预算边界协作而非混入队列队列字段 |
| 关闭流程 | `closedCh`、`closeDone`、`closeOutcome`、`closeErr`、`closedChOnce/closeDoneOnce/writerDoneOnce`、`drainDeadline`、`connForceClosed`、`onClosedGID`、`closeNotified` | `internal/clientstate.CloseOutcome`/`CloseResult` + `internal/serverstate.StopState`/通知器联合（B16a 已接入完成） | `outcomeMu`/内部 once + 关闭 worker（lockgraph 已登记 `outcome.errOnce -> ...` 真实链） | 资源清理与回调完成分离；所有并发调用共享同一 outcome；回调在锁外执行。真实链包含 `outcome.errOnce -> stopNotifyMu/notify.mu`、`outcome.errOnce -> closingMu -> notify.mu`、`outcome.errOnce -> closeErrMu`，按已登记锁边约束 |
| 错误上报 | `reportQ *clientstate.ReportQueue[EventError]`、`reportQOnce`、`reportCallbackGID`、上报统计 | `internal/clientstate.ReportQueue`（1a 已实施并接入；`reportCallbackGID`/丢弃统计留根包；限频日志由 `internal/lograte`/`internal/logsample` 统一，B18b/B18c） | `ReportQueue.mu` + 有界队列 | 同客户端 `OnError` 串行；关键关闭错误优先；队列满可观测且有界；回调经注入的 Execute 在锁外执行。`reportDropLast/Suppressed/Count` 属丢弃上报限频器，不迁入 |
| 空间成员引用 | `spaces`（只读快照/受控视图；内部双写已移除） | `spacemanager.Manager` 单一来源（B20 S2 已接入；Client `spaces` 仅受控视图） | 通过 Manager 查询/快照 | Client 不再手工同步第二份成员表；成员版本 token 由 Manager 统一分配 |

### 3.3 Space 与成员关系（现状修正与可实施切片）

> **2026-12-24 收尾**：以下“现状”“不可按原草案实施的原因”与“最小切片”为 2026-12-22 时点记录；截至 B20 S2，上述限制已通过“纯数据 `internal/spacemanager.Manager` + 根包薄适配 + 公共字段/锁私有化 + live Map/`SetClients`/`SetSpaces` 收紧”解决：Manager 成为成员/token/版本/墓碑/父子/客户端空间关系单一数据源，旧字段双写与包级 `spaceRelationMu` 已移除，`GetClients()/GetSpaces()` 返回独立只读快照、`SetClients/SetSpaces` 为 Deprecated 安全 no-op，`SpaceManagerMode` 默认 `manager`（`off`/`shadow` 仅诊断标签）。下列内容保留作历史依据。

**历史现状（2026-12-22）**：成员关系并非“多份存储完全未同步”。`Space.Join` 在 `Client.RWMutex -> Space.SpaceMutex` 双锁内一次性写入 `Space.clients`、`memberTokens`、`Client.spaces`（无失败中间步骤）；`DeleteClient`/`cleanupSpaceMembersLocked`/panic 回退按指针+token 复核，`exitSpaceLocked`/`removeClientLocked` 仅按指针/ID 复核后清理客户端 key（行为需保留）；`DeleteSpace`/`clearSpaces` 先在关系锁/`ServerMutex` 下 `markDeleted` + 移除注册表，再锁外清理成员。真正的缺口是：
- 公开低层 `SetClients/SetSpaces` 与 `GetClients()` 返回裸 `*Map` 可绕过不变量；
- 未注册空间（`NewSpace` 后直接 `Join`）与无 `WSServer` 客户端不受 `Server` 统一管理；
- 已有 `Space.GetClientsArray/GetClientsId` 与部分并发测试，但缺少含 token 的成员快照、Server/Client 级只读空间快照、删除 helper 收敛和系统化不变量断言（Rename 有成员时异名拒绝/同名幂等已由 `round4_space_protocol_test.go` 覆盖）。

**不可按原草案实施的原因**：
- `internal/spacemanager.Manager` 直接返回/接收根包 `*Space/*Client/*Server` 会造成 `ws -> internal/spacemanager -> ws` 循环依赖；把根包类型搬入 internal 等于公开 API 大改。
- `GetClients()/GetSpaces()` 的签名是 live `*Map` 指针（测试固定指针身份），无法无破坏改为快照/代理。
- `Client.RWMutex`/`Space.SpaceMutex` 是公开锁契约（`LockExitSpace` 要求调用方持锁），Manager 自持锁无法与外部持锁者互斥。

**可实施最小切片（非破坏）**：
1. 删除侧 helper 收敛：抽取 `deleteMemberSpaceLocked`（调用方持 `SpaceMutex`）与 `removeMember`（按 `Client.RWMutex -> SpaceMutex` 加锁），保留 `removeMemberIfMatch`（token 复核后清理双 key）与 `removeClientLocked`（即使空间侧不匹配也清理客户端 key）的现有差异；`exitAllSpacesLocked`/`finishCloseAfterPanicLocked` 共享空间目标快照，但不合并 panic recover 控制流。`markDeleted` 等逻辑删除线性化点保持不变。
2. 新增只读快照 API：`Space.MemberSnapshot`（`ClientID/Client/Token`）+ `SnapshotMembers()`（`SpaceMutex -> Map`，不获取 Client 锁）、`Space.SnapshotClients()`（复用 `snapshotClients`/`GetClientsArray` 语义）、`Server.SnapshotSpaces() []*Space`（`serverLock -> Map`，不调用 Space 锁）、`Client.SnapshotSpaces() []*Space`（`Client.RWMutex -> Map`，`RWMutex==nil` 兼容直接读取）；nil/空/nil 条目语义与现有内部 helper 一致。保留 `GetClients/GetSpaces` 现有 live `*Map` 语义。
3. 补成员不变量测试（`_test.go`）：`Space.clients` keys 与 `memberTokens` keys 一致、成员在 `Client.spaces` 指向同一 Space 且 token 一致、存在成员时异名 Rename 拒绝/同名幂等/无成员 Rename key 同步、Delete/Stop 后无残留、token 复核拒绝旧成员、并发 Join/Exit/Delete/Close 压力。
4. `internal/spacemanager` 正式抽包与移除双写/最终复核改查询已按 B20 S2 完成（历史主版本候选项已落地）：Manager 持有 ID/key/token/version/parent 纯数据，根包通过适配器薄接入，公共字段/锁已私有化，live Map 契约已收紧；详见顶部状态块与 `v2_breaking_changes.md` V2-1/V2-2/V2-3。

## 4. 锁与并发规则

### 4.1 固定锁层级（现状登记与目标约束）

> **2026-12-24 收尾**：以下 1–3 为 2026-12-22 历史锁边登记；B16c 已完成 `ServerMutex` 真正拆锁（`serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`，保留 `serverLock()`/`fallbackServerMutex` 兼容），B20 S2 已移除包级 `spaceRelationMu`（改由 `spacemanager` 适配器 `relMu` 串行化），`Client/Space/Server` 公开字段与锁已私有化；机械锁序检查已由 `internal/lockgraph` + `scripts/lockgraph/main.go` 接入 CI，基线 `docs/design/lock_graph.json` 当时为 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/203）（`server_lock_split_test.go` 覆盖拆锁）。历史边（`spaceRelationMu`、`ServerMutex -> heartbeatStateMu` 等）保留作迁移依据，新增/调整锁仍不得引入反向边。

历史主要锁边（2026-12-22 登记）：

1. 空间关系锁：`Server.JoinSpace` 实际依次持有包级 `spaceRelationMu -> Server.spaceRelMu` 再 `ServerMutex -> SpaceMutex`；`lockRelation()` 在未注册/已注册场景按 owner 二选一（不是所有路径都同时嵌套）。`Space.Rename` 走关系锁 -> `ServerMutex -> SpaceMutex`。（历史；当前为适配器 `relMu -> serverMutex -> client.rwMutex -> spaceMutex -> adapter.mu -> Manager.mu`）
2. 主要外→内路径（历史）：
   - `spaceRelationMu -> server.spaceRelMu -> ServerMutex -> SpaceMutex`（`JoinSpace`/`Rename`/`DeleteSpace`/`clearSpaces`；后者锁外清理成员）；
   - `ServerMutex -> Client.RWMutex -> SpaceMutex`（`ExitSpace`、`tryRegisterClient` 读状态、`cleanupClosedClients`、`heartbeatEvaluate`）；`ServerMutex -> SpaceMutex`（`JoinSpace` 等）；
   - `Client.RWMutex -> SpaceMutex -> Map`（`Space.Join`/`DeleteClient`/发送最终锁域）；
   - `heartbeatScanMu -> heartbeatRearmMu / heartbeatStateMu / ServerMutex / Client.RWMutex / heartbeat shard.mu`（心跳扫描，单飞）；
   - `ServerMutex -> heartbeatStateMu`（`heartbeatNow`/`heartbeatActiveConfigSnapshot` 在注册/token 重建/rearm 路径中调用）、`ServerMutex -> heartbeat shard.mu`；
   - `Client.RWMutex -> outcomeMu`（`closeInternalSync` 调 `ensureCloseOutcome`）；
   - `closingMu -> stopNotify.mu`；`outcome.errOnce -> reportQ.mu/stopNotifyMu/notify.mu/closeErrMu/closedErrMu/closingMu/signalCloseDone`（`finalizeCloseOutcome` 内会同步等待上报回调、释放 stop 槽位）；`stopNotifyMu -> stopNotifier.mu`（已登记）；`serverLock -> callbackCfgMu`（`callbackCfgMu` 保持叶子锁）。
   - `SetAuth` 刻意先释放 `Client.RWMutex` 再用 `TryLock` 取 `serverLock`，失败进入 `heartbeatRearmPending`，不得引入 `Client.RWMutex -> ServerMutex` 反向边。
3. 其它需登记的小锁/锁域（当前）：`SendMutex`（按现有设计在阻塞网络写期间持有，属于明确例外，不得扩大持锁范围）、`HeartbeatTimeRWMutex`、`Client.rwMutex`、`Space.spaceMutex`、`inFlightMu`、`ReportQueue.mu`、`closedErrMu`、`StopProgress.mu`、`stopNotifyMu`、`heartbeatStateMu`、`heartbeatRearmMu`、`heartbeatIndexMu`、`addrMu`、`callbackCfgMu`、`spaceBroadcastInitMu`、hub/coordinator `mu`、`tlsConfigMu`、`tlsReloadMu`、`connProtocol.mu`、`cfgGenMu`、`taskMu`、`onConnectMu/authMu`、`memberBufMu`、`goroutineSet.shard.mu`、`FlightTracker.mu/waiters`、`stopNotifier.mu`、`serverstate.StopState.mu`、`spaceManagerAdapter.mu/relMu`、`broadcaststate.Hub.mu`、`Task.mu`、`clientstate.ConnState.mu/hbMu`、Map 内部锁、包级 fallback 锁；完整清单以 `docs/design/lock_graph.json` 与 lockgraph `-check` 为准。
4. 锁节点/边清单已由脚本生成并在 CI 以 `scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` 机械约束（当前 119 节点 / 103 边 / 203 未解析；100/56/157 为历史），后续新增/修改锁仍需通过该门禁并同步基线。

规则：
- 禁止持任何上层状态锁调用用户回调 `OnAuth/OnConnect/OnClosed/OnError/SpaceAuth` 等；回调前后使用快照/状态机方法完成校验。
- 禁止持锁阻塞等待 channel 发送或网络写（`SendMutex` 现有行为作为明确例外保留）；使用非阻塞入队或锁外等待。
- 需要跨域读取时优先“锁内复制快照 → 解锁 → 基于快照与 owner/token 最终复核”；已实现的空间广播/心跳/关闭路径保持该模式。
- 任何新增锁必须在本文/相关包注释中登记层级并通过 lockgraph 检查；机械锁序检查已接入 CI（不再是后续项）。

### 4.2 所有权与访问规则

- 只有 owner 类型的方法可修改状态字段；跨包模块通过导出的窄接口/快照访问，禁止直接写内部 map/切片。
- 状态结构内的 `sync.Mutex/RWMutex` 不导出；根包公开字段/锁已按 v2（B16c/B20 S2）私有化，经由只读访问器/快照与受控迁移方法访问（迁移见 `v2_breaking_changes.md` V2-2/V2-3/V2-4）。
- 状态迁移方法返回明确结果（是否 owner/是否已迁移/冲突），不在状态方法内触发回调。
- 统计计数与状态更新若需一致，在同一 owner 临界区或原子 CAS 内完成；仅观测计数允许原子独立更新，但需保证单调。

## 5. 分阶段实施路线

### Phase 0：基线、不变量与测试解耦准备

- 产出状态字段→owner→锁→不变量的完整清单（以本文为起点，逐字段标注，包含 `Client` 85 个字段、缺失锁节点/边与实际白盒测试统计脚本）。
- 补齐行为特征测试：Stop/Close 两阶段、关闭重试、终端槽背压、回调 panic、预算结算、心跳 shadow/fallback、异步广播整任务串行/同收件人 FIFO 契约（含认证、同 Space 前序阻塞、跨 Space 不保序，明确无细粒度 sequence gate）、空间成员并发 Join/Exit/Delete/Close、配置热切换。
- 建立锁序/重入/无锁回调审计清单；对现有白盒测试依赖建立辅助访问器清单（按字段统计，含结构体字面量与 channel/锁直接操作）。
- 验收：行为无变化，全量 test/race/faultinject/覆盖率基准通过。

### Phase 1：Client 状态容器化（拆分为 1a–1d，1a 先实施）

- **1a `internal/clientstate.ReportQueue`（已实施）**：
  - 原 `reportMu/reportClosed/reportWorkerActive/reportQueue/reportWake` 与 `wakeErrorReporterLocked/enqueueErrorTask/errorReportLoop/stopErrorReporter` 队列/worker 逻辑迁入 `internal/clientstate.ReportQueue`。
  - 实际根包适配：`reportQOnce sync.Once` + `reportQ *clientstate.ReportQueue[EventError]`（`getReportQueue()` 惰性初始化，兼容零值/手工构造 Client），`executeReportTask` 注入 GID 重入/panic 隔离；无 `errorReportTask` 别名、无根包 `reportQueue` 字段。
  - 留在根包：`reportCallbackGID`、`reportTimeouts/reportQueueDropped/reportQueueDropLogAt`、`droppedErrors/dropReport*`、`OnError`、async Stop 通知分支、`reportError`/`reportAsyncNotifyError`。
  - 验收：新包独立 100% 覆盖 + 根包 100% 覆盖；goleak 基线已更新到 `clientstate.(*ReportQueue[...]).loop`。
- **1b 预算 helper（`frameBudget` 保留根包，归属 Server 预算域）**：
  - 当前可实施：1b-1 抽 `frameBudget.waitReadyWithAbort(ctx, abort, abortErr, timeout)`，`space_async.waitFrameBudgetReadyAsync` 改为薄 wrapper，删除对 `f.mu/f.readyClosed/f.state/f.ready` 的直接读取；1b-2 抽 `internal/budget.Claims` 纯 claim 位图（`NewClaims/Acquire/Release/Capacity/WordCount`），`frameBudget` 只组合该纯结构，保留 `refs`/状态机/`*Server` 统计/测试 hook 在根包；同步调整 `shared_frame_budget_test.go` 对 `claims` 字段的断言。**（1b-1/1b-2 已于 2026-12-22 实施）**
  - 2026-12-22 历史说明：完整 `internal/budget.Frame` 需先冻结 `Accounting` 回调（Reserve/Release/RecordReserved/RecordReleased/RecordAnomaly）、错误别名与测试 hook 迁移，当时暂不搬移 `sendCh/queuedBytes/inFlight/outboundMessage`；截至 2026-12-24，这些发送队列/在途/结算字段已由 `OutboxQueue` 单一 owner 承载（B16a），`frameBudget` 作为跨客户端/空间共享计费原语保留边界。
- **1c 白盒测试解耦（B16a 已完成全量迁移）**：
  - 根包 `_test.go` 操作级 helper（`testSendRecv/Len/Cap/Enqueue/Dequeue/SetCapacity/Clear`、`testQueuedBytes/testSetQueuedBytes`、`testDrainDeadline/testSetDrainDeadline`、`testCloseDone/testSetCloseDone`、`testInFlightBusy`）已集中并由 B16a 全量迁移；按 `drainDeadline -> queuedBytes -> closeDone(读取/替换) -> sendCh -> inFlightBusy` 顺序迁移；保留 `sendCh==nil` 作为同步直写语义开关，不得把 nil 变成空缓冲 channel。当前根包仅保留集中 helper 辅助注入，非根包测试治理 B23 已收尾。
- **1d 字段 owner 迁移（B16a/B16c 已完成叶切片与完整 owner 迁移）**：
  - 叶切片可实施：
    - `internal/clientstate.CloseResult`（`SetFirst/Get`，迁移 `Client.closeErrMu/closeErr`；`finalizeCloseOutcome` 的 `errOnce -> CloseResult.mu` 边）。**（2026-12-22 已实施）**
    - `internal/clientstate.Outbox[M]` 纯 channel 封装（定义通道类型 `Outbox[M] chan M`：`NewOutbox/Enabled/Recv/Len/Cap/TryEnqueue/TryDequeue`，仅迁 `sendCh`；`outboundMessage/queuedBytes/inFlight*/drainDeadline` 留根包；`NewOutbox(0)` 保持非 nil 容量 0 语义，nil 保持同步直写）。**（2026-12-22 已实施；生产 `sendCh` 改为该类型，测试字面量/直接 channel 操作保持兼容）**
    - `internal/clientstate.LocalBudget`（`SetLimit/Limit/Reserve/Release/RecordAnomaly/Used/Anomalies`，迁移 `maxQueuedBytes/queuedBytes/Client.budgetAnomalies`；`forceSettledEntries`/`inFlight*` 仍留根包）。**（2026-12-22 已实施；根包测试已迁移访问）**
  - 2026-12-24 收尾（原“暂不搬”项已随 B16a/B16c/B20 落地）：
    - 完整 `OutboxQueue`（含 `inFlight*`/预算结算/强关）已成为根包发送队列单一 owner，原 `Outbox[M]`/`LocalBudget` 组合边界与 `frameBudget` 协作保留；测试已迁移到集中 helper。
    - `CloseOutcome`/`CloseResult` 与 `serverstate.StopState`/`stopNotifier` 联合契约已定义并接入根包（`clientstate/close_outcome.go`、`close_result.go`、`serverstate/stop_state.go`）；`closeDone` 完成边界与真实锁链保持不变。
    - `ConnState`/`Identity` 已在 B16c 抽包并接入根包；公开字段 `Status/IsAuth/Conn/Name/HeartbeatTime` 与锁契约已按 v2 私有化并提供只读访问器/快照/受控迁移（迁移见 `v2_breaking_changes.md` V2-2/V2-4）。

### Phase 2：Server 生命周期与 Stop 状态容器化

- **Phase 2a（可立即实施，2026-12-22 已实施）`internal/serverstate` 纯状态与 StopProgress**：
  - 新包 `internal/serverstate`：`State`（Created/Running/Stopping/Stopped + `IsRunning/IsStopped/IsStoppingOrStopped/CanStart`）与 `Stage`（Precheck/Heartbeat/WaitInFlight/CloseClients/HTTPShutdown/WaitGroup/ReleaseTask/DrainCallbacks/ClearSpaces/Count，`String()` 返回现有阶段名）。
  - `StopProgress`（内部 `sync.Mutex`，零值可用）：`StageDone/MarkStageDone/SetLastErrorStage/ClearLastErrorStage/LastErrorStage`；替代 `Server.stopStageMu/stopLastErrorStage/stopStagesDone`，根包保留 `Server.state int32`、`stopAttempts`/耗时指标与阶段调用顺序、`faultpoint` 触发点不变。
  - 根包常量保留兼容别名（`serverState*`/`stopStage*`）；测试无直接访问被移除的三个字段，行为无变化。
- **Phase 2b（B16a 已完成根包接入）完整 `Lifecycle`/`StopState`/`CallbackControl`**：
  - `Lifecycle`、`StopState`、`StopProgress`、`Metrics` 已抽入 `internal/serverstate` 并接入根包 `Stop` 阶段编排；`internal/callbackcontrol` 已接入 `OnHandshake`/入站回调，保留 sync 默认、`faultpoint` 状态点、锁外执行/panic 隔离与 Stop 行为契约。
  - `StopState` 与 `stopNotifier`、`closingEntry`、`CloseOutcome` 的跨包契约已定义并完成联合接入（B16a）；真实 `outcome.errOnce -> ...` 锁链已登记 lockgraph。
  - `CallbackControl` 已抽取并以 `callback_control_enabled`/`callback_timeout_seconds`/`callback_max_concurrency` 默认关闭 opt-in 接入；`OnConnect`/`OnAuth` 执行逻辑留根包，`ServerStats.Callback*` 提供活跃/残留/超时等观测。
- 验收：`internal/serverstate`/`internal/callbackcontrol` 独立 100% 覆盖 + 根包 100%；Stop 阶段重试/超时/并发 Stop/关闭回调重入/终端槽压力/faultinject 全部通过（B16a/B17b/B23 已完成）。

### Phase 3：注册表与心跳状态分离（B16b/B16c 已完成）

- **历史阻塞（已解除）**：2026-12-22 时 `ServerMutex` 为公开字段且同时保护多域；B16c 已完成真正拆锁：`ServerMutex` 私有化并拆为 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`，保留 `serverLock()`/`fallbackServerMutex` 兼容；`server_lock_split_test.go` 与当时 lockgraph 100 节点 / 56 边 / 157 未解析确认锁序（历史；当前 119/103/203，且已移除 callbackCfgMu），`ServerMutex -> heartbeatStateMu` 历史嵌套边已消除（时钟/配置锁外预取）。
- **已落地**：
  - `internal/registry.Clients` 已接入根包 `Server.clients`/`pendingConns`/token/epoch 与删除/心跳清理/Stop 准入，提供测试快照与只读投影；`clientsSnapshot` 等 helper 已补。
  - 心跳纯索引/协调器已抽取并接入根包，锁域独立（`heartbeatIndexMu`/`heartbeatStateMu`/`heartbeatScanMu`/`heartbeatRearmMu`）；保留 `heartbeatCompat`/rearm/fallback/shadow 逻辑与 `heartbeatScanMu` 单飞，`BenchmarkCheckHeartbeat10000` 等基准/分配门禁保持。
- 验收：锁边清单已由 `scripts/lockgraph/main.go -check` 机械校验（历史基线 `2df6367` 为历史记录；当前 119 节点 / 103 边 / 203 未解析（100/56/157 为历史））；心跳索引/兼容/回退/影子/rearm/停止清理与 10k 扫描基准不退化（B23 门禁覆盖）。

### Phase 4：根包成员事务收敛与只读快照（非破坏，先于正式 SpaceManager；2026-12-22 已实施）

- 按 §3.3 实施：删除侧 helper 收敛（保留 `removeMemberIfMatch`/`removeClientLocked` 的 token/清理差异；不合并 `exitAllSpacesLocked`/`finishCloseAfterPanicLocked` 的 panic recover 控制流）、新增 `MemberSnapshot`/`Space.SnapshotMembers`/`Space.SnapshotClients`/`Server.SnapshotSpaces`/`Client.SnapshotSpaces`、补系统化成员不变量与并发压力测试（`space_invariant_test.go` 已补双侧一致/token 陈旧清理/并发 Join-Exit；`deleteClientOnly` 同步清理陈旧 `memberTokens`）。
- 快照锁边：`SpaceMutex -> Map`（不碰 Client 锁）、`serverLock -> Map`（不调用 Space 方法）、`Client.RWMutex -> Map`（`RWMutex==nil` 兼容直读）；nil/空表返回 `nil` 与非 nil 空切片的约定与现有内部 helper 一致；广播/心跳内部快照缓冲路径不改为公开快照 API（避免分配回归）。
- `GetClients/GetSpaces` 保持 live `*Map` 指针兼容语义（`round7_field_privacy_test.go` 指针身份断言）；`SetClients/SetSpaces` 保留低层 setter。
- 验收：空间并发 Join/Exit/Delete/Close、广播/异步认证执行器全量测试与 race 通过；广播/心跳基准不回归。
- 正式 `internal/spacemanager` 单一数据源（移除双写/最终复核改查询）已按 B20 S2 完成（不再属于待办/主版本候选）：Manager 仅持有纯 ID/key/token/version/parent 数据，根包提供薄适配；同时完成公共字段/锁私有化、live Map 收紧、`SetClients/SetSpaces` Deprecated no-op 与未注册空间/无 Server 客户端契约落地；详见 `v2_breaking_changes.md` V2-1/V2-2/V2-3。

### Phase 5：公共字段访问器/快照与私有化（访问器/快照 2026-12-22 已实施；私有化 B20 S2 已完成）

- 2026-12-22 可先实施（不删字段）：
  - `Client.GetName() string`（`RWMutex` 非 nil 时 RLock；nil 兼容直读）；
  - `ClientSnapshot`（值类型，含 `ID/Name/RemoteAddr/RealRemoteAddr/Type/Path/Status/IsAuth/HasConn/ConnectTime/HeartbeatTime/WSServer`，**不含 `*websocket.Conn`**）+ `Client.Snapshot()`：先 `Client.RWMutex` 读取身份/状态并释放，再独立用 `HeartbeatTimeRWMutex` 读取心跳时间，避免新增嵌套锁边；nil Client 返回 `Status=CLOSED`；
  - `Server.GetConfig() *WSConfig`：`configSnapshot()`（`cfg` 优先、手工 Server 回退 `Config`）的 `Clone()`，nil Server/未配置返回 nil，修改副本不影响 Server；
  - 既有 `GetStatus/IsAuthenticated/ReName/GetClientsArray/GetClientsId` 保持；示例测试可迁移 `GetName()`。
- 2026-12-24 收尾：`Server.Config`/`Server.Router`/`Client.RWMutex`/`Client.SendMutex`/`Client.HeartbeatTimeRWMutex`/`Client.Status/IsAuth/Conn/Name`/`Space.SpaceMutex`/`Server.ServerMutex` 已在 B20 S2 私有化/移除，配套只读访问器/快照/受控迁移方法、`connect.ClientConnect` 字段/锁私有化与 `SetOn*` 迁移及 `v2_breaking_changes.md` 迁移文档已完成；live `*Map` 收紧与 `SetClients/SetSpaces` Deprecated no-op 已完成；原“标记 deprecated/文档化不破坏”为兼容阶段记录，当前 v2 破坏性变更按 `v2_breaking_changes.md` 执行（编译期破坏需整体回退 v2 提交/v1 标签）。

## 6. 测试与门禁策略

- 每阶段必须通过：`go test ./...`、`go test -race -count=1 -shuffle=on ./...`、根包/关键包 `-race -count=3 -shuffle=on`、`go test -tags ws_faultinject -race ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .`、`git diff --check`。
- 迁移 Whitebox 测试时遵循：
  - 优先新增状态包单元测试覆盖状态机分支，根包测试保留公开 API/行为验证；
  - 根包测试需要的内部观察通过测试专用辅助（`_test.go`）或状态快照接口，不导出到公共 API；
  - 不删除关键并发/故障注入测试；对临时兼容包装补充覆盖。
- 增加不变量断言（测试构建/故障注入构建）：注册表 owner/token 一致、成员快照 token 有效、预算非负且结算一次、关闭 done 仅关闭一次、stats 单调等。
- 基准门禁：心跳 10k 扫描、空间广播、发送入队/写出、Pool/connect 关键基准 allocs/op 不回归。

## 7. 风险与缓解

| 风险 | 缓解 |
|---|---|
| 锁序反转/死锁 | 固化锁层级；回调/阻塞 I/O 无锁；最终锁域快照模式；race + 压力 + faultinject 测试 |
| Close/Stop 边界行为漂移 | 两阶段 resourceDone/closeDone 契约只移动 owner 不改语义；先建 characterization 测试；保留故障注入点 |
| 空间成员并发一致性 | 根包 helper 收敛 + 成员版本 token + 最终复核 + 快照/不变量测试；正式 Manager 单一数据源已按 B20 S2 落地（`SpaceManagerMode=manager`） |
| 公共 API/字段兼容 | 别名/适配层/deprecated 过渡；分阶段迁移测试；README/变更记录明确 |
| 覆盖率门禁 | 状态方法随包迁入对应单元测试；兼容包装保持薄且被现有测试覆盖 |
| 性能回退 | 状态方法内联/避免额外分配；快照缓冲复用；每阶段跑固定基准对比 |
| 白盒测试迁移成本 | 先统计字段访问清单，按状态域批量替换为测试辅助/内部包测试；禁止一次性大爆炸改动 |

## 8. 建议 PR 拆分

1. `docs + test/state inventory`：本文档修订、字段/锁边/白盒依赖清单与脚本化统计（无行为变化）。
2. `internal/clientstate.ReportQueue`（Phase 1a）：单提交、独立 100% 覆盖 + 根包适配覆盖。
3. Phase 1b：`frameBudget.waitReadyWithAbort` 封装 → `internal/budget.Claims`（两小步可分别提交/回滚）。
4. Phase 1d 叶切片：`internal/clientstate.CloseResult`、channel-only `Outbox[M]`（配合 Phase 1c 测试 helper 迁移）。
5. Phase 2a：`internal/serverstate` 纯 `State`/`StopProgress`。
6. Phase 4/5 非破坏切片：删除 helper 收敛 + 只读快照 + `GetName/Snapshot/GetConfig` + HTTP `UpgradeHTTP/ServeHTTP`。
7. 后续（需契约/主版本候选）已全部完成（2026-12-24 收尾）：`OutboxQueue` 完整预算/在途、`CloseOutcome`+`StopState`/通知器联合（B16a）、`internal/registry`/`ServerMutex` 拆锁与心跳协调器（B16b/B16c）、公开字段/锁私有化与 `SpaceManager` 单一数据源（B20 S2）；对应迁移与回滚见 `v2_breaking_changes.md`。

每项 PR 保持可独立 review/回滚，禁止把多个高风险状态域合并为单次大改。
