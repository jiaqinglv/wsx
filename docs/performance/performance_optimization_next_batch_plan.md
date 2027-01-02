# 下一批后置优化实施方案（Batch 3）

> **历史时点快照（2026-12-27，HEAD `c14d6bf` + 专项 profile/限速爬坡未提交改动；历史代码基线 `572fdbd`，B16–B23 已完成；以下未闭环项为当时记录）**：Round 2 B16–B23 已全部实现并提交推送；lockgraph `-check` OK（当时 100 节点 / 56 边 / 157 未解析，历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。**当前完成对照**：本文 Batch 3 可实施项（#1/#2/#3/#4 收敛版/#5/#6/#7a/#7b 与 faultpoint 热路径 hook）均已实现；后续 B8–B23 已完成 `SubmitTask/RunTask`/`SetTaskChecked` 与多代租约、SpaceManager 单一数据源/字段锁私有化/live Map 收紧、`ServerMutex` 拆锁（`serverMutex`+`spacesMu`+`heartbeatIndexMu`+`addrMu`+`callbackCfgMu`）、协议 v2 默认 `auto` 优先 v2、畸形帧 `strict` 默认、unauth policy 默认 1045、gin/Kratos 根包移除、旧 Pool API/`SetTask` 移除、RemoteAddr/Endpoint 规范化、lograte/logsample/trace/Prometheus Histogram、Pool 锁采样 opt-in、TLS reload+mTLS/SNI 矩阵、`Map.Range` 默认内部缓冲复用（公开 `MapBuffer` 仍 opt-in）、NOTICE 定稿；其余 opt-in 保持关闭。2026-12-27 已完成独立进程 10k/20k/50k 复测（含性能配置 50k 上限评估通过）、P1-1 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证）与 `loadtest -dial-rate`、P1-2 广播观测/opt-in 批处理与批处理基准、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，`profiles/MANIFEST.txt` 2026-12-27 段）、P2-1 nightly smoke 门禁与 P2-2 本地评估（`Server.Task`/`LegacySelfCallDetection` 已评估无需代码改动）；**仍未实施/未闭环**：P1-2 原始尾延迟目标与默认扇出隔离/架构级取舍评审、迁移/回滚复核与正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式 release signoff（缺 `release_signoff_v2.0.0.md`）；证据见 `testdata/bench/{b22-final-*,b19b-shadow-*,b22-maprange-*,profiles/MANIFEST.txt}`。**2026-12-29/31 更新**：原 P1-2 20ms/100ms 目标已撤销并改按 N100 4 核基线；`ubuntu-latest` 正式基线已由 run `52446986163` 生成（Nightly `52459486644` success）；已有 `release_signoff_v2.1.0.md`；`Map.Range` 回滚演练与迁移复核完成；本地 30m/1h 50k loopback soak、pool16 50k 与 16 组慢消费者矩阵 PASS；5–10% 大消息慢消费者已评估且模板收紧；`release.yml` 实跑 run `52514471246` 5/5 success。**仍待外部**：独立 driver/真实网络/目标硬件、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审。
> **历史记录说明**：本文为 2026-12-20 Batch 3 方案/冻结契约与当时实施状态记录；以下历史基线 `a62472f`/`a1ca29e`/`920be12` 均为当时代码快照，各节“当前状态（2026-12-20）”与“未实施/后置”描述保留历史时点，最新状态以顶部状态块、[`remaining_plans_status.md`](remaining_plans_status.md) 与 [`../design/remaining_batches_blockers.md`](../design/remaining_batches_blockers.md) 为准。

- 日期：2026-12-20（2026-12-24 当前状态同步）
- 历史代码基线：`HEAD = a62472f` + 已提交于 `a1ca29e` 的第二批实现（Space 统一最终校验/结构化错误、Pool TaskGuard/checked API、connect opt-in 异步发送 Phase 1 Reject 模式）、第一批低风险实施（Gate 0 `internal/clock`/`round8_contract_test.go`、connect 前置修复/有界错误通知/关闭硬化、Pool `IsTaskContext`、`Server.Stop` guarded ctx 检测、Stop 阶段 0 指标/closingEntry）及 Batch 3 实施（#1/#2/#3/#4 收敛版/#5/#6/#7a/#7b 与生产热路径 faultpoint hook；详细状态见 §7.13）；2026-12-22 历史基线 `920be12`（追加 Map/Pool opt-in 分片、状态归属切片、HTTP/Health、Outbox/LocalBudget/EncodeFrame 与时钟边界修正）；**当前基线 `572fdbd`（2026-12-24，B16–B23 已完成，汇总见 `remaining_plans_status.md`）**
- 依据：`docs/performance/performance_optimization_safety_plan.md`（含 0.4 红队安全修正）、`docs/performance/performance_optimization_analysis.md`
- 本批范围更新：按最新要求将“心跳分片索引（分桶时间轮/桶级最小堆）/分片轮转（#6）”和“空间 opt-in 异步广播/分片 worker/有界认证执行器（#7）”纳入 Batch 3；此前摘要中的“暂不纳入/Batch 4”以本文件为准
- 约束：**安全第一**；默认行为/协议/公共 API 兼容；结构性能力默认保持原行为并 opt-in；所有后置项必须先解决对应安全风险并通过 shadow/opt-in/回滚、故障注入、race/stress、逐包 100% 覆盖率与 benchmark 门禁
- 责任边界：用户回调（`OnAuth/OnConnect/OnClosed/OnError/OnBinary/OnText/OnPing/OnPong/SpaceAuth/OnHandshake/AuthProvider` 等）必须非阻塞、快速返回，回调内阻塞/死锁/耗时由使用方负责；框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力
- 说明：本文件为下一批实施方案；评审修订后的批次路线已当前代码实施完成（#1/#2/#3/#4 收敛版/#5/#6/#7a/#7b 与 faultpoint 热路径 hook，已提交），后续 B8–B15 已补充实施 `SubmitTask/RunTask`/`SetTaskChecked`、`LegacySelfCallDetection` opt-in、traceparent/Prometheus/logsample、`MapBuffer`、全路径所有权发送/`FramePool` 等；Map/Pool 分片已按修订方案实施 opt-in（默认路径不变），每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界；B16–B23 已收尾完成，待办/发布流程项（不限于范围外四项：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff），最新以 `remaining_plans_status.md`/`remaining_batches_blockers.md` 为准（上述待办为历史时点，关闭/更新见顶部 2026-12-29/31 注记）
- 冻结决策更新（2026-12-22）：原冻结/延后/主版本项已全部解冻并统一重新规划，见 [`docs/design/unfrozen_plans_replan.md`](../design/unfrozen_plans_replan.md)（P0–P8；公开零拷贝/帧池亦追加解冻纳入 P6-2）；本文 §7.10/§7.12 中的“冻结”仅指 Batch 3 当时的契约冻结，不再表示这些项长期不做；最新汇总仍见 `docs/performance/remaining_plans_status.md`
- **评审状态（2026-12-20）：8 个专项子代理评审结论为“方向正确、需修改/分批后实施”，不建议按当前 7 项作为单批直接实施；完整评审、阻塞问题与调整路线见 [`docs/performance/performance_optimization_next_batch_review.md`](performance_optimization_next_batch_review.md)。实施前以评审调整版路线与冻结契约清单为准。**

## 0. 建议下一批范围（决策摘要）

按“依赖少、默认不改变、可独立回滚、收益明确”优先，候选范围包含以下 7 项。**注意：8 个专项子代理评审结论为需修改/分批实施，本表为候选范围，实施以 §7 评审修订后的分批路线与冻结契约清单为准（§7 优先于 §3 原排期）。**

| 序号 | 项目 | 归属 | 默认行为 | 依赖 | 优先级 |
|---|---|---|---|---|---|
| 1 | 共享帧预算物理单次计费 opt-in（`frameBudget` 引用计数） | 根包 `config.go/client.go/space.go/server.go` | 关闭，保持逻辑收件字节计费 | 已完成的预算条目 owner/下界/在途结算；按 §7.1 修正（惰性预留/owner/每条目防重复释放） | 高 |
| 2 | Stop 阶段指标/closingEntry（阶段0）+ 异步通知 opt-in/自适应并发（分阶段） | 根包 `client.go/server.go/config.go` | 阶段0 不改行为；异步默认 sync；自适应默认 false | 阶段0 可先做；Close/Stop 等待/自适应配置已按 §7.10.2/§7.10.3 冻结；按 §7.2 | 高 |
| 3 | Connect 异步发送 Phase 2：拆分为有界错误通知/Stats/关闭硬化 + Wait/SendContext | `connect/*` | 默认同步/Reject 不变 | 已完成的 Phase 1 `SendQueue`；先修现有锁内 ctx/worker 内回调/无界等待；按 §7.3 | 中高 |
| 4 | Pool `IsTaskContext` + `Server.Stop` 前置自调用检测（提交辅助 API/换池治理后置） | `internal/pkg/pool` + 根包 `server.go` | 旧 API/行为不变 | Pool TaskGuard 已实现；按 §7.4 缩减，根包串行 | 中 |
| 5 | 观测与安全门禁基础（收敛最小集）：实例 clock、契约测试、faultpoint/goleak/benchstat 分项评审 | `internal/*`、`.github/workflows/ci.yml`、docs | 无运行时行为变化（默认 clock=真实时钟，faultpoint 空实现） | 独立并行；按 §7.5 收敛 | 门禁前置 |
| 6 | 心跳分片索引（分桶时间轮/桶级最小堆）/ 分片轮转 opt-in（`legacy`/`shadow`/`index`） | 根包 `server.go/config.go/client.go` + 新增 `heartbeat_index.go` | 默认 `legacy` O(n) 单飞扫描不变；`shadow` 先比对、`index` 后置 opt-in | **硬依赖 #5 clock/基线**（非可选）；根包 owner 串行；按 §7.6 拆 PR | 中高 |
| 7 | 空间 opt-in 异步广播/分片 worker/有界认证执行器（拆 7a 无认证核心 / 7b 认证执行器） | 根包 `space.go/client.go/server.go/config.go/error.go` + 新增 `space_async.go` | 旧同步 API/返回不变；异步 API/config 默认关闭 | 7a 可用现有逻辑预算/同步 Stop 契约解耦；7b 后置；根包 owner 串行；按 §7.7 | 高 |

### 暂不纳入本批（及原因）

- 原暂不纳入的 **心跳分桶索引（分桶时间轮/桶级最小堆；分片轮转仅备选）** 与 **空间 opt-in 异步广播/认证执行器** 已按本次要求纳入 Batch 3（见 #6/#7），评审要求拆分的 7a 无认证核心与 7b 有界认证执行器均已在当前代码实施（默认关闭/opt-in，见 §7.13）；#6 按 `legacy` 默认、`shadow` 先比对、`index` opt-in 实施。
- **Map/Pool 分片、Pool 原子快路径、回调 tracker 去锁**：公共 `Map` 已提供 opt-in `NewShardedMap`（默认 `NewMap`/内部表仍单分片）；内部 `Server.clients` 分片已提供 `server_clients_shards` opt-in 试点（默认 0/1 单分片），等待队列分片与 `ShardedPool` 接入 Server 默认路径未做（`internal/pkg/pool.ShardedPool` 为独立 opt-in 能力，B19a/B22 本地证据见 `p6_profiling.md`）。
- **公开 `SendBytes/SendText` 零拷贝、共享帧/用户缓冲 `sync.Pool`**：生命周期/写超时/强关 UAF 风险高，本批不做；**2026-12-22 已追加解冻并纳入 [`docs/design/unfrozen_plans_replan.md`](../design/unfrozen_plans_replan.md) P6-2**（先所有权移交/release 契约、opt-in 实现与安全门禁，默认切换另行评审）。
- **服务端 AUTH ACK/会话恢复**：范围外事项，详见 [`docs/design/scope_boundaries.md`](../design/scope_boundaries.md)，不计入本批或未实施项。
- **每 IP 限流、严格 wss 默认化、默认全局预算/慢消费者策略变更**：属部署安全默认与兼容策略，需单独兼容性评审；本批仅在文档/配置建议中提示，不改变默认。

## 1. 方案支撑：现状证据与基线

### 1.1 当前实测基线（本机 N100，4 逻辑 CPU，微基准 smoke 用途）

| 路径/基准 | 当前测量 | 说明 |
|---|---|---|
| `BenchmarkCheckHeartbeat10000` | ~1.42 ms/op，1761 B/op，0 alloc | 单飞 + `RangeInto` 复用缓冲；仍 O(n) 全表扫描 |
| `BenchmarkSpaceSendAll100 / 1000 / 10000` | ~4.8 µs / 50.4 µs / 1.61 ms，16 B/op，1 alloc | 关闭成员跳过路径；共享 payload 仍按收件人逻辑计费 |
| `BenchmarkNewClientMessageWithLimit` | ~69 ns/op，48 B/op，2 alloc | 帧构造/限制基准 |
| `BenchmarkClientConnectSendData` | ~6.65 µs/op，618 B/op，7 alloc | 同步写路径 |
| `BenchmarkReconnectNotifyRingFullEvict` | ~48.7 ns/op，0 B/op，0 alloc | 普通通知 ring 满淘汰 |
| `BenchmarkPoolSubmit` | ~836 ns/op，150 B/op，2 alloc | 一次性 waiter/channel 安全取舍 |
| `BenchmarkPoolSlotHandoffWake` | ~2.73 µs/op，656 B/op，9 alloc | 同上 |

> 测量口径：上表为 `a62472f` + 第二批已提交实现时期在本机 N100 `go test -bench ... -benchmem -benchtime=100ms` 的 smoke 测量；仅用于趋势参考，**不作为性能门禁**。第一批低风险新增 connect async send/close/error-notify benchmark（`BenchmarkClientConnectAsyncSendRejectEnqueueWorker`/`BenchmarkClientConnectAsyncSendRejectQueueFull`/`BenchmarkClientConnectAsyncClose`/`BenchmarkClientConnectAsyncErrorNotifyQueueFull`），但本轮未采集/未记录新数值、未建立 benchstat 基线。实施前必须保存同机 `-count=6` 原始输出与 benchstat 基线文件（PR 仅小基准集 allocs 硬门禁，时间/统计显著性放稳定 runner/nightly）。共享帧单次计费、Stop 异步通知、connect Wait/错误回调、心跳索引空转/到期、空间异步提交/队列满需继续补充对应基准并先建立基线。

### 1.2 现状代码证据与缺口（方案编写时基线）

> 以下为方案编写时的代码证据与缺口，作为设计依据保留；当前代码实施结果见 §7.13（#1/#2/#3/#5/#6/#7a/#7b 与 faultpoint 热路径 hook 均已实施）。

- **共享帧预算**：`space.go` 的 `sendAll`/`broadcastMembers` 共享只读 payload，但 `client.go` `sendPreparedForSpaceFinal`/`enqueueWithGuard` 对每个收件人分别按 `len(data)` 预留本地/全局字节；`client.go` 的 `outboundMessage` 已记录 `localBytes/globalBytes/globalCharged/globalServer`（预算 owner/配置独立），`safe.go` 已有 `subtractLowerBound` 下界保护，`server.go` 已有 `reserveGlobalQueuedBytesCharged`/`releaseGlobalChargedBytes`；缺口是帧级共享引用计数/全局单次物理计费（`config.go` 无对应 opt-in 字段）。
- **Stop/关闭**：`client.go` `closeInternal`/`finishCloseAfterPanicNotify` 同步执行 `runOnClosed`，`closeDone` 必须等回调返回；`server.go` `stopAttempt` 顺序执行停心跳/`inFlight.wait`/`closeClientsDetailed`/`HttpServer.Shutdown`/`waitGroup`/`releaseTask`/`clearSpaces`；第一批低风险已实施阶段 0：`closingClients` 升级为私有 `map[int64]*closingEntry`（queued/running/done/startedAt，worker 退出后删除）、`ServerStats` 增加阶段耗时/`StopAttempts`/`StopLastErrorStage`/`ClosingClientsRunning`/`ClosingClientsQueued`、`Stop` guarded task ctx 前置检测；仍未实现 `closeOutcome` 资源/回调拆分、异步通知队列/终端槽预准入、自适应并发。
- **Connect 异步发送**：`connect/async_send.go` 已实现 `SendQueueConfig{Enabled, Size, MaxQueuedBytes, WriteTimeout, CloseDrainTimeout}`、预分配 ring、单写 worker、AUTH 屏障、心跳 pending 插入、Close 门闩/排空/强关/`prepareAsyncSend`；当前为 Reject 模式，无 `Wait`/背压等待、无逐帧异步错误回调（`OnAsyncSendError`）；`connect/reconnect.go` 每会话隔离队列已实现。第一批低风险已实施前置硬化：锁内 ctx 移出、每会话唯一懒启动有界 16 槽错误通知（慢 `OnError` 不阻塞 worker/Close/`closeDone`，满淘汰最旧并记日志/递增公开 `AsyncErrorDroppedCount()`，未新增 Stats 结构，错误仍经 `OnError`/Close 结果/`closeReason` 可见）、`asyncCloseSession` 有界等待/50–250ms 强制关闭宽限/延迟收尾（`closeDone` 晚于 worker 退出）与 async benchmark；当时仍无公开 Stats（后续 Phase 2/§7.13 已补 `SendQueueStats()`/`OnAsyncSendError`/`SendFailure`）。
- **Pool TaskGuard**：`internal/pkg/pool/pool.go` 已提供 `SubmitGuarded/RunGuarded/ReleaseContext/ReleaseTimeoutContext/TuneContext` 与 `ErrReleaseFromTask/ErrTuneFromTask`；第一批已新增公开纯查询 `IsTaskContext(ctx)` 并在 `Server.Stop` 状态机前检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不关 stopCh/不启 goroutine/不累计指标/不聚合），`releaseTask` 沿用既有一次性释放；`Server.Task` 任务提交辅助 API（`SubmitTask`/`RunTask`）与 `SetTask` 池替换治理仍后置；旧 `Submit`/`SubmitContext`/`Run` 任务无令牌，任务内 `Server.Stop` 仍无保护并依赖 `StopTimeout`。
- **心跳**：`server.go` `CheckHeartbeat` 已单飞（`heartbeatScanMu` 覆盖全流程）、每次扫描只捕获一次 `now`、`Map.RangeInto` 复用缓冲、`cleanupClosedClients`/Close 使用 owner 身份 `CompareAndDelete`、`triggerAsyncClose` 返回 bool 且仅 CAS 成功计数；仍未实现分片分桶索引/轮转，每 tick 对全表快照并逐客户端 `RWMutex` 读取（10k 约 1.42ms/1761B/0 alloc）。连接规模由已有 `WSConfig.MaxConnections`/`max_connections` 限制。
- **空间异步广播**：`space.go`/`client.go` 已完成同步广播/单播统一最终锁域校验与结构化 `*BroadcastRecipientError`、快照缓冲复用；仍为调用方 goroutine 同步 O(n) 遍历，`RecheckAuthOnSend` 的 `SpaceAuth` 仍在调用方逐成员同步执行（锁外但无超时/有界执行器）；尚无 Server 级异步任务 API、固定 worker/队列、任务结果/取消/等待、认证执行器、Delete/Stop 异步生命周期契约。
- **可观测/门禁（方案编写时基线；Batch 3 #5 已实施后状态见 §7.13）**：CI 已有逐包 100% 覆盖率、关键包多轮 race、benchmark 目标命中 smoke、fuzz 枚举、`Test.*Leak|Test.*Goroutine`（非真实泄漏门禁）、`govulncheck@v1.1.4`；方案编写时新增了 `internal/clock` 最小实例时钟包与 `round8_contract_test.go`（现均已在 Batch 3 扩展：clock 已注入心跳索引路径、契约覆盖 WSConfig/ServerStats/ClientStats/connect.SendQueueConfig/SendQueueStats/pool.Stats）；当时尚无 `ws_faultinject` 构建、真实 goleak/pprof 门禁、benchstat 阈值/nightly，现均已在 #5 实施。

### 1.3 为什么选这 7 项（方案支撑）

1. **风险可控且默认可回滚**：#1/#2/#3/#6/#7 均以 opt-in 或默认不变为约束，关闭开关即回旧路径；#4 仅新增 opt-in API/辅助入口；#5 只加观测与门禁，不改变业务路径。
2. **依赖链自然**：预算 owner/在途结算（已完成）→ 共享帧引用计数（#1）→ Stop closeOutcome/通知边界（#2）→ Space 异步广播/认证执行器（#7）；心跳索引（#6）依赖 #5 clock 与既有单飞/owner 清理；connect Phase 2 独立并行；TaskGuard 已就绪但需 Server 提交入口配合（#4）。
3. **补齐高价值与用户指定缺口**：共享帧单次计费解决逻辑字节重复计费；Stop 异步通知/阶段指标为高连接停机提供隔离/可观测；connect Wait/错误通知补全异步发送闭环；Pool/Server 自调用保护降低任务内 Stop 死锁；心跳索引/分片轮转降低高连接扫描成本；空间异步广播/认证执行器降低调用方同步阻塞风险并补齐结构化结果；#5 为全部项提供 shadow/故障注入/泄漏/bench 门禁支撑。
4. **安全优先的分阶段审批**：#6 先 shadow 比对零差异再 opt-in，默认保留 legacy 回退；#7 新 API 默认禁用，先做有界队列/整任务准入与无认证阶段，认证执行器固定槽位失败关闭，必须在 #1/#2 契约稳定后实施；高风险项不以性能为目标绕过安全门禁。

### 1.4 已确认的总体约束与前置事实

- **后置项实施门禁**：性能/架构改造后置项必须先解决对应安全风险并通过 shadow/opt-in/回滚、故障注入、race/覆盖率/基准门禁，方可实施；不因性能目标牺牲安全。本批可实施项已在当前代码按门禁落地（已提交，状态见 §7.13）；Map/Pool 分片已实施 opt-in；后续已补充实现 `SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段等，B16–B23 已完成多代池租约、P7 默认化证据与 V2-5/V2-6 默认切换及 v2 项（待办/发布流程项（不限于范围外四项：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff））；每 IP 限流/严格 TLS 默认属部署边界（历史待办详见顶部 2026-12-29/31 注记）。
- **用户回调责任**：所有用户回调必须非阻塞且快速返回；回调内阻塞、死锁、耗时或阻塞式 I/O 由使用方负责保证。框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列，不承诺强制终止回调。
- **字段私有化现状**：`Space.Name`/`Clients`/`SpaceAuth`/`FatherSpace`、`Client.Spaces`、`Server.Spaces`/`Task` 已私有化并提供 `GetName/SetName`、`GetClients/SetClients`、`GetSpaceAuth/SetSpaceAuth`、`GetFatherSpace/SetFatherSpace*`、`GetSpaces/SetSpaces`、`GetTask/SetTask` 访问器（见第 17/18 节与 README）；getter 返回内部并发安全 `*Map` 仅用于兼容/查询，成员/空间关系仍须通过 Join/Exit/DeleteClient/JoinSpace/DeleteSpace 等事务 API 维护，setter 为锁内替换字段的低层设置器。`Space.SpaceMutex`、`Client.Name/Status`、`Server.Config` 等未在本次私有化范围，不纳入本批变更。
- **高连接数心跳与连接限制**：高连接数下 O(n) 心跳扫描 CPU 属预期现象；已有 `WSConfig.MaxConnections`（JSON `max_connections`，默认 10000，含 pending 预留，升级前 `reserveConn` 原子预留配额超限返回 `ErrConnectionLimit`、`tryRegisterClient` 复核，负数校验失败）用于限制连接规模，不新增重复配置项；心跳索引/分片轮转已纳入 Batch 3 #6，但仍保持 opt-in（`legacy` 默认 / `shadow` 先比对），按 0.4.A 方案与门禁推进，不在未验证前默认启用。
- **Batch 2 与第一批低风险基线**：当前代码已包含第二批实现（Space 同步统一校验/结构化错误、Pool TaskGuard/checked API、Connect opt-in `SendQueue` Phase 1 Reject）及第一批低风险实施（Gate 0 clock/契约、connect 前置修复/有界错误通知/关闭硬化、Pool `IsTaskContext`、Server.Stop guarded ctx 检测、Stop 阶段 0 指标/closingEntry，均已提交），本批方案在其上规划，避免重复/冲突；首期 `23b1ca8`/字段私有化 `a62472f` 已提交。

## 2. 逐项设计方案

> 说明：以下 §2.1–2.7 为初始详细设计，已由 8 个子代理评审出需修订项；**实施时以 §7 评审修订与 `docs/performance/performance_optimization_next_batch_review.md` 为准，冲突处以 §7 为准**。关键修订（惰性预留/所有权/拆阶段/7a-7b/时钟前置等）已在 §7 逐项列明。

### 2.1 共享帧预算物理单次计费 opt-in（#1）

**目标**：当 `WSConfig.SharedPayloadSingleCharge = true`（JSON `shared_payload_single_charge`，默认 `false`）时，`Space.SendAll/SendAllBytes/SendAllText` 的共享 payload 对全局排队预算只计一次物理帧字节（`len(frame)`）；每收件人本地 `MaxQueuedBytes` 仍按条目 `len(data)` 计费，保持慢消费者背压；默认 `false` 时完全保持现有逻辑收件字节口径与 `GlobalQueuedBytes` 数值。

**安全设计（按 0.4.B.1 红队修正）**：

- 不按收件人数分配 `[]frameClaim`；使用轻量 `frameBudget`（每广播共享帧一个）：`refs atomic.Int64`（初始 1 为广播协调者基准引用）、全局预留状态/字节/`*Server` 只读字段、可选 `frame` 生命周期 owner。
- **（评审修订 §7.1）** 广播准备阶段构造共享只读帧；若启用单次计费，**不在循环前**无条件全局预留，而是在首个通过最终锁域校验的队列条目处惰性 CAS 预留一次（失败映射为既有 `ErrQueuedBytesExceeded`，保留认证/跳过/样本/顺序/删除尾项优先级；全员跳过/`sendCh==nil` 直写不误报）；仅同 Server owner/同配置成员共享一次物理计费，混合 owner/不同配置/nil owner 在构造 frameBudget 前判定并**整场回退逐条逻辑计费（不按 owner 分组、不混用物理/逻辑）**；每成功入队一个收件人条目须在 `sendCh<-` 可见前增加 `refs`，失败/队列满/panic/循环结束严格回滚或 `defer releaseBase()`；最后一个引用 CAS 归零释放一次全局预算。
- 每收件人条目记录 `localBytes/globalBytes/globalCharged/globalServer` 与 `frame *frameBudget` + 条目所有权信息；`refs>1` 时需紧凑 claim 位图/唯一所有权机制防同一条目重复释放（不能只靠 refs），opt-in 才分配；`releaseMessageBudget`/`settleInFlightBudget` 区分 frame 条目、本地先释/frame ref 后释、禁止按 `globalCharged` 二次释放；N=1/全局禁用/无 owner 预算/`sendCh==nil` 走旧逻辑零额外分配；预算释放不代表 payload 可清理（writer 退出前禁止池化/清零）。
- **payload 生命周期**：预算结算不代表 payload 可清零/池化；payload 必须存活到 writer 真正退出，禁止清零/复用/池化共享帧（`frameBudget` 不复用，释放后由 GC 回收）。
- 配置构造时快照不可热切换；不改变错误哨兵/聚合/样本上限/关闭跳过/成员 token 最终复核；全局预留失败时所有符合发送条件的成员均按帧级失败（行为差异仅在显式 opt-in 后生效，文档必须明确）。
- **替代方案取舍**：按收件人 `frameClaim` 槽位数组会增加 N 元数据并放大慢 writer 持有成本（拒绝）；默认切换物理计费会改变 `GlobalQueuedBytes` 语义与拒绝阈值（仅 opt-in，需未来大版本评审）；`sync.Pool` 帧缓冲/单播零拷贝（生命周期风险，本批不做；已追加解冻纳入 P6-2）。

**实施/回滚**：Phase 0 增加内部预算调试计数/断言（可复用 Stats 异常计数），验证默认路径零变化；Phase 1 实现 opt-in 开关 + 引用计数 + 配置校验/文档/测试；开关默认 false，关闭即回到现有逻辑计费，无需数据迁移。

**测试/验收**：
并发广播 N=1/2/100/1000、默认口径 `GlobalQueuedBytes` 精确值保持不变；opt-in 峰值全局计数=1 帧字节、所有收件人释放后归零；单收件人本地预算仍按每连接计费；预占失败不部分发送；写出失败/队列满/panic/Close/强关/重复 Close/排空后 refs 与预算归零；异常计数为 0；共享 payload 内容不可变；race/stress；100% 覆盖率；新增/扩展 `BenchmarkSpaceSendAll100/1000/10000`（默认与 opt-in）并做 benchstat。

### 2.2 Stop 异步通知 opt-in + 阶段指标/状态机 + 自适应并发（#2）

> 当前状态（2026-12-20，已提交于 `a1ca29e`）：**阶段 0/1/2 均已实施**（阶段 0 指标/`closingEntry`/guarded task ctx 检测；阶段 1 `closeOutcome`/终端槽预准入/异步通知/错误队列/两阶段等待/`ErrStopCallbacksPending`/`drainCallbacks`；阶段 2 `StopAdaptiveConcurrency`/clamp 并发；默认 sync 行为不变，配置/等待边界按 §7.10.2/§7.10.3/§7.10.8），详见 §7.13。

**目标**：新增 opt-in 通知模式（默认同步，保留现有 `OnClosed`/`OnError` 同步完成边界与 `Close`/`Stop` 返回契约），并提供 Stop 阶段耗时、closing 状态、残留/丢弃指标；默认配置下行为与当前完全一致。

**拟定配置/API（实施前确认命名；评审修订 §7.2 要求最小集与拆阶段）**：
- **评审修订**：本项拆阶段 0（只读阶段耗时/closingEntry/Stats，默认 sync 不变，可先合入）→ 阶段 1（closeOutcome+异步通知/终端槽预准入/错误队列；Close/Stop 等待契约已按 §7.10.3 冻结）→ 阶段 2（自适应并发 + connect jobs ctx 响应，独立评审）；删除旧 `NotifyInlineFallback/MaxResidualCallbacks` 内联降级设计；GID 仅辅助；异步 pending 不得提前 stopped/clearSpaces；`Client.Close()` 无 ctx 的终端槽等待按 §7.10.3 复用 `StopNotifyTimeoutSeconds`，不再新增 `CloseCallbackWait` 字段。
- `WSConfig` 新增字段与校验已按 §7.10.3/§7.10.8 冻结：`StopNotifyMode`（默认 `sync`）、`StopNotifyWorkers`（0 默认 4，1..64）、`StopNotifyQueueSize`（0 默认 1024，1..65536）、`StopNotifyErrorQueueSize`（0 默认 256，1..4096）、`StopNotifyTimeoutSeconds`（0 默认 5s，1..300s）；JSON 字段名/错误码/统一校验范围见 §7.10.8。`Server.StopAdaptiveConcurrency bool`（Server 字段、非 WSConfig JSON；默认 false；不新增 `StopMaxClientConcurrency`；启用且 `StopClientConcurrency <= 0` 时 `clamp(GOMAXPROCS*4, 16, 64)`，显式 `StopClientConcurrency > 0` 始终优先）。
- 新错误：`ErrStopCallbacksPending`（仅表示回调阶段超时/背压，不覆盖 ctx 错误；统一 `errors.Join` 保留链）；`ServerStats/ClientStats` 新增字段按评审裁剪为最小集（阶段耗时/失败阶段/剩余资源/回调 pending/worker/队列深度/满/丢弃/合并/panic/duration），`StopResourceRemainingClients` 等命名与现有字段区分；具体字段以实施评审冻结为准。

**安全设计（按 0.4.C.4/0.4.C.5 红队修正）**：

- 拆分单客户端关闭结果：`closeOutcome` 包含 `resourceDone`（内部资源清理/预算/注册表/连接关闭完成）与既有 `closeDone`（完整关闭边界）；默认 sync 模式 `closeDone` 仍等待 OnClosed/错误聚合返回，行为不变；async opt-in 模式下资源阶段完成关闭 `resourceDone`，OnClosed 完成后唯一 finalize 计算稳定顺序聚合错误、更新共享 `closeResult`、关闭 `closeDone` 并通过错误上报一次。
- **删除内联降级**：严格使用固定有界通知 worker + 关闭前**终端槽位预准入**；进入关闭流程前预留一个终端回调槽（等待受 `StopNotifyTimeoutSeconds`/Stop ctx 预算约束），槽位不足不丢弃已提交终态，返回 `ErrStopCallbacksPending`/超时错误；回调执行结束释放槽位；不允许无界终态队列、不允许合并不同客户端事件、不允许在队列锁/Client 锁内执行回调或等待。槽位所有权记录在 `closingEntry`，准入成功后跨重试/并发 Close 复用且仅释放一次；准入失败不改变关闭状态，重试可重新准入（见 §7.10.3）。
- 错误通知队列有界：保留首位关键/致命错误 + 有界样本 + 丢弃/合并计数，不按 `(id,event)` 合并丢失错误链；同客户端错误串行、跨客户端由固定 worker 隔离，panic recover 计数。
- `Stop` 阶段状态机持久化：每个阶段记录 started/done/last duration/last error；ctx 超时/取消不重跑已完成阶段、不提前置 `stopped` 或 `clearSpaces`；回调阶段 pending 返回 `ErrStopCallbacksPending` 并保持可重试；`closingClients` 升级为 `closingEntry`（状态/workerDone/resourceDone/firstErr/startedAt），仅 worker 真正退出后删除且 defer recover；并发 Stop 等待当前 attempt，失败且 ctx 有效可进入下一 attempt；错误按稳定顺序聚合保留原始链；`Stop(nil)`/StopTimeout/`StopFromCallback` 保持。
- 自适应并发默认关闭；冻结公式 `clamp(GOMAXPROCS*4, 16, 64)`（不新增可变上限字段；显式 `Server.StopClientConcurrency > 0` 始终优先）；不新增每连接 goroutine/等待器；connect `CloseConcurrency` 对齐（若本批不修改 connect 则仅文档说明；如修改须保持 Stop/CloseContext/ErrStopFromClientCloseCallback 契约）。
- GID/重入跟踪：异步 worker 使用 `callbackScope` 缓存 GID，按分片集合登记/注销；每客户端 OnClosed 恰一次；回调内 Close/Stop 返回既有哨兵，等待自身不阻塞。
- 用户回调必须非阻塞；async 模式只隔离框架自身关闭流程与回调等待/错误队列，不承诺强制终止回调；文档明确异步模式 `Close/Stop` 等待边界与 `closeDone`/`resourceDone` 语义变化（opt-in 才生效）。

**实施/回滚**：Phase 0 仅增加阶段耗时/closingEntry 状态/Stats（默认 sync 行为不变，可独立合入）；Phase 1 添加 `closeOutcome` 拆分 + async opt-in 通知队列/终端槽位预准入/错误队列（默认 sync 仍走原边界）；Phase 2 自适应并发默认 false + metrics/文档；关闭开关回到 sync 即恢复原行为。因为 `client.go` 与 #1 共享所有权，#1 与 #2 必须由同一 owner 串行合并。

**测试/验收**：默认全量回归零变化；async opt-in 阻塞回调+槽位满/超时/重试/取消不丢已提交终态、不提前 stopped/clearSpaces、错误链完整；并发 Close/Stop/retry/panic/OnClosed 恰一次；阶段耗时/失败阶段在成功/错误/超时均记录；`Stop(nil)`、StopTimeout、`ErrStopFromCallback`、回调内重入；自适应并发边界；race/stress/泄漏；100% 覆盖率；新增 Stop 多客户端/阻塞回调基准。

### 2.3 Connect 异步发送 Phase 2：Wait/背压与异步错误通知（#3）

> 当前状态（2026-12-20，已提交于 `a1ca29e`）：**第一批低风险与 Phase 2 均已实施**（锁内 ctx 移出、统一有界错误通知/慢 `OnError` 不阻塞、关闭硬化/强制关闭宽限/延迟收尾、`AsyncErrorDroppedCount()`；`FullPolicy=wait`/有界 FIFO 等待/拒绝/取消/关闭唤醒、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、公开 `SendQueueStats()`；默认 Reject/同步语义不变），详见 §7.13。

**目标**：在 Phase 1 opt-in `SendQueue`（默认关闭/Reject）基础上增强，默认行为/语义不变，新增 opt-in 有界等待和异步发送错误通知，完善 Close/Stop/Reconnect 预算整合。

**拟定配置/API（实施前确认；评审修订 §7.3 要求拆项并先修现有隐患）**：
- **评审修订**：先独立修复现有隐患（`beginClose` 等锁内调用 ctx 方法改锁外、`asyncWorkerFail` worker 内同步 `reportError` 外移/有界通知、`asyncCloseSession` 的 `<-done` 有界化、补 async benchmark 基线）；拆为“有界错误通知+Stats+worker 回调外移/关闭硬化”与“Wait/SendContext”两个 PR；Wait 需冻结 FIFO/一次性 waiter/授权-取消-关闭竞态/唤醒点（出队、`finishInFlight`、失败、关门闩）、单帧超限立即拒绝、AUTH/心跳优先级、SendContext 同步模式/重连/线性化；错误通知有界 ring+终态槽、回调不在 worker、与 OnError/OnClose/Close 结果去重。
- `SendQueueConfig` 增加：`FullPolicy SendFullPolicy`（`reject` 默认、`wait` opt-in；非法值校验失败）、`WaitTimeout time.Duration`（wait 模式上限；0 使用有界默认）、`ErrorNotifyQueueSize int`（0 默认 16，范围 1..4096；非法值配置错误 `ConfigErrorCodeErrorNotifyQueueSize`；扩展现有统一 notifier 队列容量而非新增第二 notifier）、`OnAsyncSendError func(SendFailure)`（可选回调；回调必须非阻塞/快速返回，panic 隔离）；新增 `SendContext(ctx, ...)`/`SendBytesContext`/`SendDataContext`（或明确 context 版本，保持原 Send 签名）；`SendFailure` 包含触发错误、已入队/已写/丢弃数、会话关闭结果等摘要。
- 默认 `FullPolicy=reject`、`OnAsyncSendError=nil`、`ErrorNotifyQueueSize` 不影响现有 Phase 1 行为；所有新能力需显式开启。

**安全设计（按 0.4.C.2/0.4.C.6）**：

- Wait 模式：队列锁内不阻塞；使用等待者一次性 channel/FIFO 队列与条件广播（不复用 channel 防 ABA），锁外等待受 `WaitTimeout`/调用 ctx 约束；关闭/致命错误唤醒所有等待者并返回对应错误；取消/超时移出队列且不遗留引用；不提供已接受消息 DropOldest/Newest；错误返回优先级与 Reject 一致。
- 异步错误通知：**复用每会话唯一通知 notifier/有界 ring（不新增第二通知 goroutine）**，`ErrorNotifyQueueSize` 扩展现有容量（默认 16）+ 终态保留槽（致命错误/最终关闭摘要不静默丢）；队列满按合并/丢弃非关键 + 计数 + 限频日志，保留首个关键错误+样本+计数；`OnError` 与 `OnAsyncSendError` 按入队序号串行派发，绝不在发送 worker / 队列锁内调用回调；致命写错/关闭清空批次只生成一个聚合 `SendFailure`（触发错误/已入队/已写/丢弃/会话关闭结果），按事件与 `OnError`/`OnClose`/Close 结果去重；回调 panic 隔离、超时/失败不影响发送 worker；`Close/Stop` 有界等待/排空或返回明确错误，不无界阻塞；未配置 `OnAsyncSendError` 时保持 Phase 1 16 槽与公开 `AsyncErrorDroppedCount()` 行为。
- Close/Stop 深度整合：关闭门闩继续与 Send/等待者线性化；排空 deadline、`CloseDrainTimeout`、ctx 优先级；致命写错误清空队列/释放预算/唤醒 AUTH/心跳/Wait 等待者并汇总到 Close 结果/错误通知；`closeDone` 仍晚于 worker 退出；Reconnect 新会话独立队列，不重放旧会话消息；AUTH 屏障/心跳 pending/Ping-Pong 语义保持。
- 与根包一致性：复用 `ws` 错误哨兵/配置错误模型；新增字段/文档同步；不改变 `SendMutex` 公开字段兼容声明（外部直持/直写 Conn 与异步不兼容）。
- 替代方案取舍：不默认改异步/不做无界队列/不做每消息 goroutine/不做跨重连共享队列（已在安全方案拒绝）。

**测试/验收**：Reject 默认回归；Wait FIFO/公平/ctx 取消/超时/关闭唤醒/无丢失唤醒/无陈旧 channel；错误通知满/合并/终态不丢/回调 panic/阻塞（由用户保证快速返回但框架不阻塞发送）/关闭不迭代；并发 Send/SendContext/Close/Stop/Reconnect/AUTH/心跳；预算/队列/worker/goroutine 清理；race/stress/100% 覆盖；新增慢网络+队列满+Wait 唤醒基准。

### 2.4 Pool TaskGuard 接入 Server 与任务提交辅助（#4）

> 历史时点状态（2026-12-20，已提交于 `a1ca29e`）：**收敛版已实施**（`(*Pool).IsTaskContext(ctx)` 纯查询 + `Server.Stop(ctx)` 状态机前检测，命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不关 stopCh/不启 goroutine/不累计指标/不聚合；旧 API/限制不变）；`SubmitTask`/`RunTask` 辅助 API 与 `SetTask` 池替换治理当时后置（**当前状态**：B16–B23 已完成 `SubmitTask/RunTask`/`SetTaskChecked` 与 B17a 多代租约，B21b 已移除旧 Pool API 与运行期 `SetTask`，见顶部状态块）。

**目标**：让 Server 自身拥有明确的任务提交/任务内 Stop 检测入口，降低用户在任务内调用 `Stop` / `Release` 导致等待自身或死锁的风险；不改变旧 `GetTask()` 直接提交的兼容行为与限制。

**方案（评审修订 §7.4 收敛）**：
- **本批仅新增纯探测 `Pool.IsTaskContext(ctx) bool` 与 `Server.Stop` 前置检测**：Stop 在状态机前置（`server.go` 状态检查前）检查传入 ctx 是否携带当前 `GetTask()` 所属池的活跃任务 token，命中直接返回 `ErrReleaseFromTask`（不置 stopping/不启 goroutine/不聚合并发），避免任务内 `Stop(guardedCtx)` 自等待；`ReleaseContext` 会关闭池不能用于探测。
- **删除/后置 `Server.SubmitTask/RunTask` 与换池治理**：`GetTask()+SubmitGuarded` 与 `SetTask` 存在 TOCTOU/multi-pool `taskReleaseOnce` 问题；已有 `GetTask().SubmitGuarded` 可满足 guarded 提交（文档说明），本批不新增提交辅助 API，明确不鼓励运行期换池（或后续单独禁止/加锁）。
- `releaseTask` 保留单次捕获 `GetTask()`、单 release goroutine、`taskReleaseOnce` 与有界 `StopTimeout` 重试；旧 `GetTask().Submit`/Background 任务无 token 仍受限制（文档不变）。
- 不改变旧 `Submit/SubmitContext/Run` 与旧 `Release` 行为；不引入 goroutine ID/unsafe 检测；不新增 Stats。
- 测试：`IsTaskContext` 激活/结束/panic/跨池/逃逸分支；Stop(guardedCtx) 任务内立即返回错误且不置 stopping/不启动 goroutine；旧路径/池替换限制/StopTimeout 回归；race/stress/100% 覆盖率。

### 2.5 观测与安全门禁基础（#5）

> 当前状态（2026-12-20，已提交于 `a1ca29e`）：**已实施**（`internal/clock` 包并注入心跳索引写/读路径与相关状态机（当时其余生产 `time.*` 尚未批量替换；后续已补 Pool 重试 timer 与 connect 重连退避/稳定期，真实 I/O/context 时间保持系统时间）；`round8_contract_test.go` 扩展覆盖 `WSConfig`/`ServerStats`/`ClientStats`/`connect.SendQueueConfig`/`SendQueueStats`/`pool.Stats`；`internal/faultpoint` 正常空实现/`ws_faultinject` hook 构建且生产热路径已接入状态迁移/入队前后/预算/关闭/worker 唤醒/队列满；`internal/goleakutil`（goleak v1.3.0 VerifyNone/pprof）、CI 8 Job 拆分、`nightly.yml` benchstat 固定伪版本/时间门禁/fuzz/goleak/pprof 与 `testdata/bench/` 固定基线均已落地；`ws_faultinject` 独立 Job 可豁免 100% 覆盖率、不做跨构建合并），详见 §7.13。

> 评审修订 §7.5：clock 只注入心跳/认证/退避/Stop 计时等必要路径（nil=真实时钟、实例注入，不 fake context/conn deadline；是 #6 硬前置）；faultpoint 正常构建空实现保 100%，`ws_faultinject` 独立 Job 可豁免 100% 不跨构建合并；goleak 需许可证/依赖评审、VerifyNone 于 Stop/Close 新用例并排除 ants 空闲 worker；benchstat PR 仅小基准 alloc 硬门禁、时间/nightly 另置；契约测试反射白名单；CI 拆并行 Job；先落最小集。
- **实例级 clock**：新增内部 `internal/clock`（`Now/Since/NewTimer/NewTicker` 或等价最小接口），默认真实时钟；仅注入需要确定性的路径（心跳、退避、超时、预算/关闭超时、Stop 阶段），禁止包级可变全局时钟污染并行测试；保留真实默认零开销。若要改现有 `time.Now` 调用点需逐项评估覆盖/性能；可先用于新增/待改路径，避免一次性大改。
- **faultpoint 构建标签**：内部 `faultpoint` 默认空内联实现；`//go:build ws_faultinject` 才注册 hook（状态迁移/入队前后/预算/关闭/worker 唤醒/队列满）；CI 单独 job 运行故障注入/race；`ws_faultinject` 独立 Job 可豁免 100% 覆盖率，**不做跨构建覆盖率合并**；正常构建依靠空实现内联保持逐包 100% 门禁（与 §7.5 统一）。
- **泄漏与基准门禁**：评估引入 goleak（含许可证/依赖评审）或等价测试辅助；覆盖 Stop/Close/广播/重连/Pool Release 后无 goroutine 泄漏，基线排除 ants 空闲 worker；pprof 输出失败诊断；`benchstat` 阈值/前后对比（PR alloc 硬门禁、时间/统计显著性放稳定 runner/nightly）；benchmark 正则无匹配必须失败；fuzz 扩展目标/时长（按 CI 预算）。
- **文档契约测试**：轻量反射/字段表测试校验 `ServerStats/ClientStats/connect/pool Stats`、`WSConfig` JSON 字段与 README 配置/指标表一致（白名单显式管理，不伪造）；更新文档状态时同步。
- **验收**：CI YAML 语法/shell 健壮、稳定耗时在预算内；新增门禁在本地可执行；不引入无必要模块依赖。

### 2.6 心跳分片索引（分桶时间轮/桶级最小堆）/ 分片轮转 opt-in（#6）

**目标**：在默认 `legacy` O(n) 单飞扫描不变的前提下，提供 opt-in `shadow`/`index` 模式，将心跳超时发现从每 tick 全表快照 + 每客户端锁读降为分片分桶候选，保持认证绝对截止、心跳/空闲超时、关闭/清理、Stats 与 Stop 语义完全兼容。

**拟定配置/API（实施前确认命名）**：
- `WSConfig.HeartbeatScanMode string`（JSON `heartbeat_scan_mode`）：`""`/`legacy` 默认、`shadow`（影子比对）、`index`（opt-in 索引）；非法值配置校验失败；构造快照不可热切换。
- `WSConfig.HeartbeatScanShards int`（JSON `heartbeat_scan_shards`）：0 使用默认 64，范围 1..256，仅对 `shadow/index` 生效；分片数为 2 的幂以便位运算（非 2 的幂校验或内部下取整需固定语义，建议校验为 2 的幂或 1..256 允许任意并只决定分片数）。`ServerStats` 追加只读字段：`HeartbeatScanMode`、`HeartbeatIndexDue/Rearms/Rebuilds/Fallbacks`、`HeartbeatShadowChecks/Mismatches`（具体命名实施确认）。

**安全设计（按 0.4.A 红队修正）**：
- 引入内部 `heartbeatIndex`（新文件 `heartbeat_index.go`）：按连接 ID 哈希分 shard，每 shard 独立锁 + **分桶时间轮（deadline bucket）+ 桶级最小堆** + `map[id]entry`；桶宽、桶容量与触发/shadow 语义按 §7.10.4（`HeartbeatSleepTime`/超时；无固定桶硬上限，占用桶数≤跟踪条目数/`MaxConnections`；单调相对基准 signed key），桶内条目侵入式 O(1) 增删，堆只保存桶 deadline（规模≤桶数，不按连接数做 log n 堆操作）；条目保存 `(id, registrationToken, kind, authEpoch)`，**不长期持有 `*Client`**；条目容量硬上限、删除 O(1)/桶内移除、定期 compact；rearm/replace 不产生重复项。
- **注册/删除/认证**：`ServerMutex` 下注册/删除同步维护索引（与 Map 事务一致，并递增 `registryEpoch`）；`Client.SetAuth` 在 `Client.RWMutex` 下**不得**获取索引锁，只更新状态并原子递增 `authEpoch`，释放 Client 锁后由 owner helper/有界 dirty 队列用共享谓词复核并立即 rearm 新候选 deadline（认证后新截止更早时必须降低 deadline，不等待旧候选；遵循 `ServerMutex -> shard.mu` 锁序，`authEpoch`/token 校验丢弃迟到操作）；registrationToken 非零单调，溢出拒绝/全量重建，候选校验同时验证 token+当前指针身份，防同 ID 复用/stale heap；手工构造/无 token 客户端走兼容通道，不进入自动循环 fallback。
- **时间源统一（硬前置）**：所有读写路径（`reciveData/updateHartBeat`、`ConnectTime`/`authDeadline` 的 `setAuthDeadline`/`ensureAuthDeadline`/`SetAuth`/扫描判定）必须使用同一实例级 clock（#5，nil=真实时钟；手工客户端回退真钟）；legacy/shadow/index/SetAuth 复用共享纯谓词 `heartbeatDeadlineRel(c, nowRel)`（正常客户端以内部单调投影字段为准：未认证 `authDeadlineMonoRel`/`ConnectTimeMonoRel+AuthTimeout`，已认证 `lastSeenMonoRel`/`HeartbeatTime`+timeout；手工兼容通道用公开 `ConnectTime`/`HeartbeatTime`/`lastSeenNano` 字段 + 注入 clock）；不能仅让扫描端使用 fake clock；写入端 `time.Now` 与扫描端必须统一，禁止混用；优先单调时钟相对基准防 NTP 回拨；正常 NTP wall-clock 回拨不改变单调读数，自定义 Clock 违反只前进契约按 §7.10.4/§7.10.5 走 sticky legacy fallback（不执行关闭/重排/重建），超时仍按源字段精确谓词重算。
- **`CheckHeartbeat` 流程**：全程单飞；`legacy` 保持当前路径；`shadow` 以 legacy 为权威，同一 now 按 §7.10.4 精确谓词集合比对（due 桶内条目经共享谓词筛选）与 legacy 集合做差，记录 mismatch/样本限频，不修改关闭/计数/Stats；`index` 检查各 shard `bucketKey <= cutoffKey` 桶并批量取出，在 shard 锁外按当前 `Client` 精确复核：未到期按新 deadline O(1) 移入对应桶、到期则 owner 校验通过且 `triggerAsyncClose()` CAS 成功后才计 `heartbeatTimeouts`/`heartbeatCloseDispatch`；`CLOSEING` 跳过、`CLOSED`/nil 走 owner `CompareAndDelete` 定向清理；扫描前后做 `registryEpoch` 代际健康检查（稳定 epoch 下 `clients.Len()`/索引计数/token 不一致/重建失败才本次 legacy 全表扫描并 epoch++ 后重建，禁止重复关闭/计数；epoch 变化不误判 fallback）。
- **锁序/回调**：严格 `ServerMutex -> heartbeat shard.mu`（`heartbeatScanMu` 仅单飞串行）；不得持 shard 锁/Scanner 锁调用 `Client.Close`、用户回调、阻塞操作或反向取 Client/Map/ServerMutex；`triggerAsyncClose` 异步触发；Stop 停止心跳后清理/失效索引，无新增每连接 goroutine/timer。
- **分片轮转备选**：分片轮转 legacy 快照仍需全量 `RangeInto`/逐客户端读取，不能降低 O(n) 快照成本，除非引入额外分片视图（双写一致性风险更高）；因此主方案为分片分桶时间轮/桶级最小堆，轮转仅作为未来内部优化/基准对照，不单独默认启用。

**分阶段/回滚**：Gate 0 补基准并接入 clock（#6 硬前置，写入/扫描统一时间源）；Phase 1 shadow（默认 `shadow` 需显式开启或先默认 legacy，只比对不生效）；Phase 2 opt-in `index`；Phase 3 经过多轮压力/影子零差异后可单独评审是否默认 `index`（本批不默认）。回滚：配置设回 `legacy` 即完整旧路径；影子/索引异常自动/手动回退 legacy，不改变客户端字段/协议。

**测试/验收**：未认证绝对截止（任意帧/控制帧/Ping/Pong 不续期）、已认证 `lastSeen` 优先/手工构造回退、**认证后新截止早于旧截止时立即 rearm（如 AuthTimeout>HeartbeatTime）**、`CLOSEING/CLOSED/nil/RWMutex==nil`、配置变化重建、单调时钟前跳/边界相等/NTP wall 回拨无影响/自定义 Clock 违约 fallback、同 ID 快速复用/token 溢出/陈旧条目、注册/删除/SetAuth/Close/Stop/CheckHeartbeat 并发、影子零伪差/无 Stats 副作用、索引失配 fallback 不重复关闭/计数、阻塞回调不影响心跳、race/stress/100% 覆盖率；新增基准：10k 空转 index（空转仅 peek 桶堆 O(shards)、0/固定分配）、混合活跃（不得宣称 O(1)，最坏约 O(n*bucketWidth/timeout)，不劣于 legacy）、全到期/SetAuth 重排，legacy 基线不退化、消息路径无新增索引原子/锁。

### 2.7 空间 opt-in 异步广播 / 分片 worker / 认证执行器（#7）

**目标**：在旧同步 `Space.SendAll*/SendAllBytes/SendAllText`（含 `Server.SendAllSpace`）返回契约不变的前提下，提供显式 opt-in 的异步广播 API：调用方只做校验/编码/有界接纳，不在调用方 goroutine 执行 O(n) 成员遍历；提供有界队列、固定 worker/分片 FIFO、结果/取消/等待、生命周期整合与有界认证执行器。

**拟定 API/配置（实施前确认命名）**：
- 新 API（示例，最终以评审为准）：`Server.SendAllSpaceAsync(ctx, spaceName, typ, data) (*BroadcastTask, error)`、`SendAllSpaceBytesAsync`、`SendAllSpaceTextAsync`；`BroadcastTask.Wait(ctx) (*BroadcastResult, error)`、`Cancel()`；`BroadcastResult{Recipients, Enqueued, Skipped, Failed, Deleted, Canceled int; Samples []*BroadcastRecipientError; Omitted int}`；可复用 `BroadcastRecipientError` 结构化封装。旧同步 API 保持原签名/`[]error` 契约不变。
- `WSConfig` 新增（默认关闭/opt-in，构造快照）：7a 字段 `SpaceBroadcastAsyncEnabled bool`（默认 false；未启用时新 API 返回明确错误/禁用错误，不创建任何 goroutine）、`SpaceBroadcastWorkers int`、`SpaceBroadcastQueueSize int`、`SpaceBroadcastQueueBytes int64`、`SpaceBroadcastMaxSpaces int`、`SpaceBroadcastMaxErrorSamples int`（默认 64，硬上限 1024）；默认/范围/JSON/错误码按 §7.12.2 冻结。认证执行器相关配置与错误（`SpaceBroadcastAuthWorkers`/`SpaceBroadcastAuthTimeoutSeconds`/`ErrSpaceBroadcastAuthUnsupported`/`ErrSpaceBroadcastAuthCapacity`）仅属于 7b 并按 §7.12.2 冻结，7a 不提供。新错误：`ErrSpaceBroadcastDisabled`、`ErrSpaceBroadcastQueueFull`、`ErrSpaceBroadcastSpaceLimit`、`ErrBroadcastCanceled` 等按 §7.12.2，复用的 `ErrSpaceDeleted`/`ErrServerClosed`/`ErrClientClosed`/`ErrNotAuthenticated` 等保持原链。
- 生命周期/观测：`ServerStats` 追加异步队列深度/字节、接纳/拒绝/取消/队列满、任务完成/失败/删除、认证超时/槽位残留/失败关闭、worker 数等只读指标；旧同步 `Space.SendAll` 路径不产生这些异步 goroutine/队列。

**安全设计（按 0.4.B.3 红队修正）**：
- **提交/整任务准入**：提交时校验参数/空间/类型、payload 一次复制（共享只读，任务拥有副本，不复用同步 4 槽成员缓冲）、编码/JSON 在锁外；以条目+字节双上限整任务预占队列/预算，队列满立即拒绝（不部分派发、不静默丢弃已接纳任务）；不遍历成员；`ctx` 仅控制任务生命周期（取消未处理分片，已入队/已接受消息不撤回，业务可用 `WithoutCancel` 分离等待 ctx）。
- **分发/顺序/分片 worker**：Server 级固定 worker/有界队列 + `SpaceBroadcastMaxSpaces` 限制空间 dispatcher 数量；每空间 coordinator 以 `coord.pending` FIFO 切片（按提交线性化顺序，不保存显式 seq 编号）串行选择一个 active 任务，在派发点生成成员快照并派发批次；同一 Space 同一时刻仅一个 active 任务，保证同一收件人跨广播按提交顺序；按 clientID 固定 hash 到分片 FIFO，**同一 Space 内同一收件人跨广播保持提交顺序**；跨 Space 由不同 coordinator 并发派发，不保证跨空间相对顺序（需要跨空间顺序须由调用方串行提交或等待前序任务完成，测试不得断言跨空间提交顺序）；worker 只执行最终锁域校验+入队（复用 `sendPreparedForSpaceFinal`/既有预算），不写网络；分片/批次边界 recover panic 记错误，不杀整个 worker。
- **最终一致与生命周期**：每个批次最终入队仍需空间未 deleted、成员指针/token 匹配、客户端状态/`requireAuth` 精确复核；`DeleteSpace` 在原有关系/Server 锁事务中标记删除并在锁外 detach/cancel dispatcher，保证 `DeleteSpace` 返回后不再成功入队、任务结果标记 `Deleted`，不等待挂死回调；`Server.Stop` 停止接收新任务、锁外通知取消/排空，队列中未开始任务以停止错误完成，等待内部 worker 受既有停止预算/可重试语义约束（异步取消不阻塞已挂起认证回调）；`Rename` 使用 `*Space` 身份指针+token，不按名称查找；`Client.Close` 任务按关闭成员规则跳过/失败，任务完成只代表入队/拒绝决策完成，不代表网络写出，也不替代 `Client.Close` 排空。
- **认证执行器（`RecheckAuthOnSend`）**：阶段 1 默认禁止带认证回调的异步广播（提交返回明确 `ErrSpaceBroadcastAuthUnsupported`，`requireAuth` 只读状态仍支持），先稳定无认证核心；阶段 2 引入固定并发槽位执行器：每次回调受信号量槽位约束，结果 channel 容量 1；超时/取消按拒绝（fail-closed）且**槽位只在回调真实返回后释放**并计入有界残留，槽位耗尽新回调失败关闭（`auth_capacity_exhausted`），绝不无限起 goroutine；panic recover；回调仅接收 `*Client`/策略快照，不传锁/队列/任务完成锁；回调内可 Exit/Delete/Close/Stop（无内部锁）；禁止回调内捕获任务并调用 `Wait`（内/外部重入检测返回明确错误）；`SetSpaceAuth` 替换后新任务使用当前策略，已进入旧回调的迟到结果仍受最终精确复核。
- **完成/取消语义**：`Wait(ctx)` 多个调用方可并发等待；完成表示快照/分片入队决策全部结束，不等待网络写出；`Cancel()` 停止未处理批次并计数，不撤回已入队消息；`Wait` ctx 只等待，不隐式 Cancel；任务对象无全局 waiter 表/回调后无泄漏；队列完整/任务对象/快照/错误样本全有界；共享 `frame` 预算若开启 #1 则按帧只计一次全局物理字节，否则维持每收件人逻辑计费（与 #1 契约一致）。
- **接口兼容/回滚**：旧同步 API 行为/错误/顺序/64 样本契约完全不变；异步功能只通过新 API+显式配置启用；回滚：关闭 `SpaceBroadcastAsyncEnabled` 后拒绝新任务并按有界 drain/cancel 策略结束已接纳任务；不迁移协议/存储；文档明确“提交点 vs 派发快照点”“入队完成 ≠ 写出成功”。

**依赖与分阶段（按评审修订）**：
- **拆为 7a 无认证核心（本批候选，若范围允许）与 7b 有界认证执行器（独立后置批次）**；7a 移除所有认证配置/测试/执行器，可先用现有逻辑预算与同步 Stop 契约解耦 #1/#2（若 #1/#2 已就绪则可选复用共享帧预算/关闭阶段），7b 待 7a 稳定并通过门禁后再独立立项；由根包单 owner 按评审冻结顺序串行实施，避免与 `client.go/space.go/server.go` 并发修改。
- Phase 0 观测/基准/契约测试与 API 设计冻结；Phase 1 无认证异步核心（Server 固定 worker/队列/整任务准入/分片 FIFO/结果取消/Delete/Stop/Close 生命周期；专用异步最终入队/原因枚举，不复用同步 `sendCh==nil` 写网络/`reportError` 等待路径）；Phase 2（7b 独立）有界认证执行器（opt-in，槽位只在真实返回释放、残留上界、策略版本校验、`Wait` 重入机制/错误冻结）；Phase 3 压测/故障注入/bench 稳定后再评估是否扩大可用面（不默认修改同步 API）。

**测试/验收**：队列满/字节满/单帧超限/拒绝无部分派发、成员快照时点/共享 payload 不可变、同空间同一收件人 FIFO（跨空间不假定相对顺序，并发结果线性化无重复计数/无丢任务）、并发 Join/Exit/Delete/Rename/Close/Stop/Wait/Cancel、DeleteSpace 返回后无成功入队、Stop 取消/超时收敛不等待挂死回调、认证拒绝/panic/超时/槽位耗尽/迟到 true 不放行/回调重入、结果样本上限/结构化错误/兼容旧同步测试、worker/队列/goroutine/内存无泄漏、race/stress/100% 覆盖率；新增基准：异步提交延迟、吞吐/队列满、与同步广播对比、认证槽位饱和；安全门禁（shadow/opt-in/faultinject/benchstat）通过后才可开放。

## 3. 实施顺序、依赖与所有权

| 阶段 | 工作项 | 文件所有权（建议单 owner/子项） | 依赖/并行 |
|---|---|---|---|
| Gate 0 | 采集当前基线（含 Batch 2 后）、补基准；确认命名/配置；新增 `internal/clock`/`faultpoint`/契约测试骨架 | 独立/文档 owner；不碰业务 | 可与 #1/#3 设计并行 |
| Wave A1 | #1 共享帧预算 opt-in（root） | `client.go/space.go/server.go/config.go/error.go` 等根包 owner | 根包主干先做；#2/#6/#7 必须等待 #1 完成后由同一 owner 串行/按批准顺序合并 |
| Wave A2 | #3 connect Phase 2 + #5 CI/观测/clock/faultpoint 补齐 | `connect/*`；`.github`/内部工具/文档独立 | 与 #1 可并行；#6 硬依赖 #5 clock 就绪且写入/扫描统一时间源 |
| Wave C | #6 心跳分片分桶索引/轮转 opt-in（root） | 根包 owner（新增 `heartbeat_index.go`；改 `server.go/config.go/client.go`） | 依赖 #5 clock/基线、#1 后按根包单 owner 串行（可与 #2 按 owner 排序） |
| Wave D | #2 Stop 异步通知/阶段状态机/自适应并发（root） | 根包 owner（同 #1） | 依赖 #1；与 #6 共享 root owner 串行 |
| Wave E | #7 空间异步广播/认证执行器（root） | 根包 owner（新增 `space_async.go`；改 `space.go/client.go/server.go/config.go/error.go`） | 依赖 #1 帧预算与 #2 Stop/关闭契约；在 #2 后串行 |
| Wave F | #4 Pool/Server TaskGuard 接入 | `internal/pkg/pool` + 根包 `server.go` 单 owner | 与 #2/#7 的 `server.go` 修改串行；可与 #3 并行 |
| 收尾 | 文档同步、benchstat、故障注入/泄漏/contract 门禁、全量 race/100% 覆盖 | 文档/CI owner + 集成 | 每项完成后增量同步，最终统一复核 |

- **文件所有权冲突规则**：`client.go/space.go/server.go/config.go/error.go` 同一时刻仅一个 owner；`README.md`/`docs/performance/performance_optimization_*`/`docs/design/design_refactor_plan.md`/`.github/workflows/ci.yml` 由文档/集成 owner 汇总；connect/`internal/pkg/pool` 可独立并行；不改旧 API 契约。
- **每项 PR 拆分**：不变量/设计说明 → 内部数据结构/开关/回退 → 行为测试/并发/故障注入 → 文档/基准；默认关闭项可先合入而不改变业务路径。

## 4. 统一门禁与验收清单

每个合并项必须满足：

- `gofmt`、`go vet ./...`、`git diff --check`；`go mod verify`/`go mod tidy` 无差异（若新增依赖需单独评审）
- `go test -count=1 ./...` 全包通过；逐包覆盖率 100%（含 example/connect/pool）；新增分支均有行为断言
- 全量 `go test -race -count=1 -shuffle=on ./...`；关键并发包多轮 `-race -count=3 -shuffle=on`；故障注入/泄漏/pprof Job（#5）
- Benchmark smoke 目标命中校验 + 同机 benchstat（新增功能默认路径无回退；opt-in 收益与分配变化有数据；时间回归阈值/Nightly 明确）
- 回滚开关/默认关闭验证：关闭 opt-in 后旧路径测试全通过；无协议/存储迁移；文档明确默认/opt-in 差异；心跳 `shadow` mismatch 零差异后才可用 `index`，空间异步默认禁用旧 API 不变
- 兼容性：公共 API 签名/错误文案/错误链/`Stats` 既有字段含义/消息协议/关闭边界默认行为不变；新增错误/配置/字段只追加并文档同步
- 禁止项：锁内用户回调/ctx 方法/日志 I/O/阻塞等待；无界队列/每事件 goroutine；删除/弱化安全检查或测试；用 `runtime.Stack`/goroutine ID 做正确性依据

## 5. 风险与回滚摘要

| 项 | 主要风险 | 回滚开关/策略 | 关键验收 |
|---|---|---|---|
| #1 共享帧单次计费 | 帧引用提前归零/UAF、全局预算泄漏/下溢、错误覆盖语义变化 | `SharedPayloadSingleCharge=false`；frame 不复用/不清 payload | 预算守恒/强关/panic/并发广播/错误聚合/benchmark |
| #2 Stop 异步通知 | 终态丢失/重复、提前 stopped/clearSpaces、错误链丢失、回调槽耗尽 | `StopNotifyMode=sync`（默认）；自适应并发默认 false | 阻塞回调+槽满+超时重试+并发 Stop+关闭边界 |
| #3 Connect Wait/错误通知 | 等待者丢唤醒/关闭卡死、错误丢失、回调阻塞发送 worker | `FullPolicy=reject`（默认）；关闭异步配置 | 并发 Send/Close/Stop/ctx/队列满/worker 泄漏 |
| #4 TaskGuard Server | 旧路径语义变化/池替换竞态/误判自调用 | 新 API opt-in；旧 API/Release 行为不变 | 任务内 Stop/Release/取消/panic/池替换 |
| #5 观测门禁 | CI 超时、全局钩子污染并行测试、依赖/许可证 | 按实例注入/默认关闭；goleak 依赖需评审；分级 Job | 本地可复现、覆盖率合并、无业务运行时开销 |
| #6 心跳索引/轮转 | 索引与 Map 失配/漏超时/误杀、token 复用、SetAuth 反向锁序、影子伪差/Stats 重复计数 | `HeartbeatScanMode=legacy`（默认）/`shadow`/`index` 回退；失配自动一次性 legacy+重建；token 溢出重建 | 影子零差异、10k 空转/到期基准、所有未认证/认证/Ping-only/时钟边界/并发关闭/Stop/race/100% |
| #7 空间异步广播/认证执行器 | 部分派发/无界队列、顺序破坏、Delete/Stop 挂死、认证超时误放行/槽位泄漏、Worker 泄漏 | `SpaceBroadcastAsyncEnabled=false` 默认；旧同步 API 不变；阶段1禁认证回调；回滚关闭配置/取消未开始任务 | 队列/整任务预占/FIFO/生命周期/认证故障注入/结构错误/泄漏/race/100%/benchmark |

## 6. 实施前决策项（除第 6 项外均已冻结）

1. 配置/字段精确命名与 JSON 兼容风格已按 §7.10/§7.12 冻结（`SharedPayloadSingleCharge`、`StopNotify*`、`HeartbeatScan*`、`SpaceBroadcast*` 等）；不新增 `Server.CloseContext`/`Client.CloseContext` API 或独立等待字段，既有 `Close/CloseContext` 等待预算复用冻结契约。
2. #2 异步模式 `Close`/`Stop`/两阶段等待/自适应/Stop 通知配置校验/阶段状态机/Stats/回滚语义已冻结（§7.10.2/§7.10.3/§7.10.8/§7.12.5），不再新增 `CloseCallbackWait`/`StopCallbackWait` 或 `StopMaxClientConcurrency` 字段。
3. #3 `FullPolicy=wait` 等待状态机/错误通知/`OnAsyncSendError`/`SendContext*`/`SendFailure`/Stats 已冻结（§7.12.1）。
4. #4 不新增 `SubmitTask/RunTask`；`SetTask` 仅文档冻结为 Start/首次提交/Stop 前低层配置，既有 `GetTask().Submit` 限制保留（§7.12.5）。
5. #5 goleak v1.3.0/benchstat 固定版本与阈值/CI Job 拆分/时长已冻结（§7.12.3）；faultpoint 覆盖率口径见 §7.10.7。
6. 是否将 #1/#2/#4/#6/#7 的根包修改拆成独立提交/PR，并在每项后更新 status/实测数据（此过程项仍需实施排期决定；禁止把未实施写成已完成）。
7. #6 `HeartbeatScan*` 命名/校验码/索引 Stats 与 #7 异步 API/配置/错误/Stats/认证执行器/Wait 重入已冻结（§7.10.6/§7.12.2/§7.12.4）；`HeartbeatScanShards` 范围 1..256 仅 2 的幂、默认 64。

## 7. 评审修订结论与调整后实施路线（优先于 §3 原排期）

> 8 个专项子代理评审结论完整记录见 [`docs/performance/performance_optimization_next_batch_review.md`](performance_optimization_next_batch_review.md)。本节修正原方案中阻塞/过度设计/遗漏点；实施前以本节与冻结契约清单为准。

### 7.1 #1 共享帧预算修正

- 全局预留改为**首个通过最终锁域校验的队列条目**惰性 CAS 预留（避免全员跳过/`sendCh==nil` 直写/认证错误优先级变化）；失败映射为既有 `ErrQueuedBytesExceeded` 且保留样本/顺序/64 上限/deleted 尾项/逐收件人 dropped 计数，0 字节帧不建 frameBudget。
- 明确 owner/config 归属：仅同 Server owner/同配置成员共享一次全局计费；混合 owner/不同配置/nil/无预算在构造 frameBudget 前判定，**整场回退逐条逻辑计费（不按 owner 分组）**；flag 来自构造快照。
- **冻结预留状态机（§7.10.1）**：`frameBudget` 全局预留状态为原子 `unreserved -> reserving -> reserved | failed(err)`；仅首个通过最终锁域校验且本地预算预留成功的条目 CAS `unreserved -> reserving`，由 owner 仅执行全局 CAS（不阻塞/不调用用户回调）：成功写 bytes/owner/config 快照并进入 `reserved`；失败写终端 `failed(ErrQueuedBytesExceeded)`（owner panic/提前返回由 defer/recover 写 `failed(err)` 并关闭 `ready`）；条目本地预算失败不触碰全局状态、不毒化 frame；看到 `reserving` 的并发条目锁外等待 `ready`（受 ctx/预算约束，取消回滚本地预留），唤醒后重新最终锁域复核再按 `reserved`/`failed` 处理；`failed` 对后续通过最终校验的条目一致返回同一终端错误（不重复预留/不部分入队）；`reserved` 下条目仅增加 refs 后入队，`failed` 下不增加 refs；首个检查到 `failed` 的条目以后所有符合发送条目保持样本/顺序/64 上限/删除尾项/逐收件人 dropped 计数；释放仅 `reserved` 且 refs 1→0 时执行一次全局释放，`failed/unreserved` 无计费。
- 释放幂等需要每条目所有权机制（如紧凑 claim 位图/唯一所有权约束，不能只靠 refs）；`releaseMessageBudget`/`settleInFlightBudget` 区分 frame 条目并禁止按 `globalCharged` 二次释放；本地先释、frame ref 后释；refs 在 `sendCh<-` 可见前递增，失败/panic/循环结束严格回滚/`defer releaseBase`；与 #7 共享 `acquireBase/addEntry/release` 原语生命周期（任务持有 base 到所有入队结束）。
- N=1/全局预算禁用/无 owner 预算保持旧逻辑零额外分配；默认分支 benchstat 无回归；`GlobalQueuedBytes`/`ClientStats.QueuedBytes` 单次物理模式语义差异文档化。

### 7.2 #2 Stop 异步通知修正

- 拆为：阶段 0 只读阶段耗时/closingEntry/Stats（默认 sync 行为完全不变）→ 阶段 1 closeOutcome+异步通知/终端槽预准入/错误队列（等待预算、槽位所有权与配置校验按 §7.10.3/§7.10.8 已冻结）→ 阶段 2 自适应并发 + connect jobs 对齐（独立评审）。
- 默认 sync `Close` 返回值共享/`closeDone`/错误聚合顺序/panic/重试回归；async pending 必须返回 `ErrStopCallbacksPending` 且不得提前置 stopped/clearSpaces；**可见性契约冻结为**：async 模式下 `OnClosed` 可能与 HTTP Shutdown/空间清理并行执行，回调不得假设 Spaces/成员表仍存在或被提前清理完，只能依赖回调入参与自身状态。
- `Client.Close()` 无 ctx，**冻结**终端槽预准入/回调完成两阶段预算使用 `StopNotifyTimeoutSeconds` 有效值（0 默认 5s，1..300s；Stop 每客户端取与 StopTimeout/ctx 剩余预算更小值），准入等待超时返回 `ErrStopCallbacksPending`（必要时 `errors.Join`）且不改变关闭状态；准入成功与 `closeCommit`/终态事件所有权同一原子迁移，资源完成但回调未 finalize 超预算同样返回 `ErrStopCallbacksPending`、资源不重跑、后续只等同一 `closeDone/outcome`（见 §7.10.3）；`Stop` 重试/并发 Close 复用同一槽位与 outcome，不重复预占；`OnClosed` 返回/finalize 时释放恰好一次；准入失败释放预留可重试（见 §7.10.3）。**冻结自适应并发**：不新增 `StopMaxClientConcurrency`，`StopAdaptiveConcurrency=true` 且 `StopClientConcurrency<=0` 时 `clamp(GOMAXPROCS*4,16,64)`，显式 `StopClientConcurrency>0` 始终优先（§7.10.2）。不采用“队列满内联降级”（会耗尽 Stop worker）；错误队列不按 `(id,event)` 合并丢链、保留首个关键+样本+计数、late 错误不无界重启 worker；GID 仅辅助，worker 需 callbackScope/分片登记避免 OnClosed 内 Stop 自等；阶段 done 必须成功才记、once 幂等、并发 Stop ctx 分离；connect jobs ctx 响应单独在阶段 2 冻结。精简配置/Stats（删除 `NotifyInlineFallback/MaxResidualCallbacks` 旧设计，统一 `StopNotifyMode=sync/async` 与终端槽指标）。

### 7.3 #3 Connect Phase 2 修正

- 先独立修复现有前置隐患：`beginClose`/异步关闭路径锁内调用 ctx 方法改为锁外；`asyncWorkerFail` 不在 worker 内同步 `reportError`；`asyncCloseSession` 等待 `<-done` 有界化；补 async benchmark 基线。
- 拆分提交：先做“有界异步错误通知+Stats+worker 回调外移/关闭硬化”（Reject 模式补全），再单独做 Wait/`SendContext`；不要三项同 PR。
- Wait 需定义 FIFO/一次性 waiter/授权-取消-关闭竞态/唤醒点（出队、`finishInFlight`、失败、关门闩）、单帧超限立即拒绝、AUTH/心跳优先级、无丢失唤醒、ctx 语义（同步模式/重连/线性化）；错误通知有界 ring+终态槽**复用每会话唯一 notifier（不新增第二 notifier）**、回调不在 worker、与 OnError/OnClose/Close 结果去重、致命清空批只发一个聚合 `SendFailure`；明确 `FullPolicy/WaitTimeout/ErrorNotifyQueueSize`（默认 16，1..4096，校验码 `ConfigErrorCodeErrorNotifyQueueSize`）与 `SendFailure`/Stats 最小结构。

### 7.4 #4 Pool 修正

- `ReleaseContext` 会关闭池不能用于探测；新增纯 `Pool.IsTaskContext(ctx)`；`Server.Stop` 在状态机前检测命中返回 `ErrReleaseFromTask`（不置 stopping/不启 goroutine/不聚合）。
- `GetTask()+SubmitGuarded` 与 `SetTask` 存在 TOCTOU/multi-pool `taskReleaseOnce` 错误；本批删除或后置 `Server.SubmitTask/RunTask`（已有 `GetTask().SubmitGuarded`），先禁止/明确换池限制；旧 `GetTask().Submit`/Background 限制保留文档与 StopTimeout 测试；releaseTask once/goroutine 超时重试保持。

### 7.5 #5 观测门禁修正

- clock 仅注入需要确定性路径（心跳/认证/退避/Stop 计时），nil=真实时钟、实例注入，不 fake context/conn deadline；clock 是 #6 硬前置；不批量替换所有 `time.*`。
- faultpoint 正常构建空实现内联保 100%；`ws_faultinject` 独立 Job 跑 race 可豁免 100% 覆盖率，不做跨构建覆盖率合并误导。
- goleak 评估 MIT 许可证/依赖/NOTICE；勿全局 VerifyTestMain 导致 ants 空闲 worker/心跳/report worker 误报，使用 VerifyNone 于相关 Stop/Close 新用例并排除基线；pprof 仅失败转储。
- benchstat 基线固定产物/命令；PR 仅小基准 allocs 硬门禁，时间阈值放稳定 runner/nightly；契约测试用反射+白名单校验 JSON tag/字段并核对 README，不解析表格；CI 拆并行 Job，保留 govulncheck。

### 7.6 #6 心跳索引修正

- clock 为硬前置（写入/扫描/`authDeadline`/`lastSeen` 统一同一实例 clock）；legacy/shadow/index/SetAuth 复用同一共享谓词 `heartbeatDeadlineRel(c, nowRel)`：正常客户端以内部单调投影字段为准（未认证 `authDeadlineMonoRel`/`ConnectTimeMonoRel+authTimeout`，已认证 `lastSeenMonoRel`/`HeartbeatTime`+timeout），手工兼容通道使用公开字段 + 注入 clock；`SetAuth` 在 Client 锁内仅更新状态并递增 `authEpoch`，释放 Client 锁后由 owner helper/有界 dirty 队列按共享谓词复核并**立即 rearm 新候选 deadline**（认证后新截止更早时必须降低 deadline，不等待旧候选；遵守 `ServerMutex -> shard.mu` 锁序，禁止持 Client 锁取索引锁，`authEpoch`/token 丢弃迟到操作）。
- 注册/删除统一 owner helper（关注 `Insert`/`CompareAndDelete` 返回值、所有删除点、Stop 清理时机，仅在 Client 删除完成后清索引，并在 `ServerMutex` 下递增 `registryEpoch`）；`Client.registrationToken` 非零单调/溢出拒绝重建，按 id+token 删除防同 ID 复用；手工构造/基准无 token 走兼容扫描或显式兼容通道，避免持续 fallback/基准失真。
- 活跃 rearm 冻结为**分片分桶时间轮 + 桶级最小堆**（替代按连接最小堆逐条 rearm），细节见 §7.10.4：桶宽按 `HeartbeatSleepTime`/认证与心跳超时计算，**无固定桶数硬上限**（占用桶数≤跟踪条目数/`MaxConnections`），桶按统一注入 clock 的固定 `monoOrigin` 单调相对偏移的 signed key 分组（内部 `lastSeenMonoRel`/`authDeadlineMonoRel` 投影，不使用 wall-clock `UnixNano`，正常 NTP 回拨无影响；自定义 Clock 违约按 §7.10.5 ③ sticky legacy fallback、不执行关闭/重排/重建）；扫描所有 `bucketKey <= floor(nowRel/bucketWidth)` 的桶并批量执行共享精确谓词；未到期条目按新 deadline O(1) 移入对应桶；shadow 对同一 `now` 下“due 桶内条目经精确谓词筛选后的集合”与 legacy 到期集合做差。单次扫描不逐连接堆操作、不重复关闭/计数；复杂度和验收按 §7.10.4 分空转/混合活跃/全到期记录。健康检查用 `registryEpoch` 代际计数（Map 变更在 `ServerMutex` 下递增）；扫描前后 epoch 变化不误判，稳定 epoch 下 `clients.Len()`/索引计数/token/范围不一致才 legacy 扫描+epoch+++重建。回退阈值冻结：shadow 任一 mismatch、稳定 epoch 健康失配/重建失败、自定义 Clock 违约/索引重排异常、配置代次重建失败、或连续 3 次 index 扫描耗时 `> 2 ×` 最近 legacy 基线（先执行限频只读 legacy 校准扫描，仅当仍 `> 2 ×` 新鲜 legacy 耗时且确认后才回退，见 §7.10.5 ④）→ 本次 legacy 校正+重建并递增 `HeartbeatIndexFallbacks`；**fallback 后粘滞 legacy，不自动切回**，恢复严格按 §7.10.5 状态机（含 shadow 观察窗口/配置指纹校验/直接重载 index 无效）。shadow 仅纯谓词集合、不改 Stats/关闭；`HeartbeatScanShards` 固定范围 1..256/2 的幂校验与 compact 阈值随实施冻结；拆 clock+谓词重构 → shadow → index opt-in 三个 PR；默认 `legacy`，本批不默认 `index`；标题中的“分片轮转”仅作备选/基准对照，不单独实现。

### 7.7 #7 空间异步广播/认证执行器修正

- 拆为 **7a 无认证异步核心**与 **7b 有界认证执行器**（7a 与 7b 均已在当前代码实施，配置默认关闭/opt-in，状态见 §7.13；以下为实施冻结设计）。
- 7a 需专用异步最终入队/原因枚举，不复用同步 helper 的 `sendCh==nil` 网络写/`reportError` 等待；阶段 1 禁认证在提交+派发双检 `recheck && auth != nil`；冻结 Wait/Cancel/Result/样本/失败优先级/取消哨兵/ctx 已取消语义；**仅保证同一 Space 内同一收件人按提交顺序 FIFO（实现为每 Space 整任务串行 `coord.active`/`coord.pending` + clientID 分片 FIFO，无按任务/收件人的细粒度 sequence gate，也不保证同一任务内不同收件人的发布顺序）；跨 Space 不保证相对顺序（调用方需跨空间顺序须串行提交或等待前序任务完成，测试不得断言跨空间顺序）**；补分片队列字节上限/最大空间数/快照在途内存预算/MaxSpaces 错误/部分投递说明（整任务准入≠原子全投）。
- 7b 认证执行器：独立信号量槽位、槽位只在回调真实返回释放、残留上界=槽位数、worker 不阻塞等待回调（否则饥饿非认证任务）、超时 fail-closed 不放行、SetSpaceAuth 策略版本校验；**`Wait` 重入检测冻结为 `callbackScope` 同 goroutine GID 辅助检测并返回 `ws.ErrWouldBlock`**（不改变现有 `SpaceAuth func(*Client) bool` 签名、不传任务锁；子协程捕获任务调用 `Wait` 无法可靠检测，文档禁止并由 ctx/timeout 约束，见 §7.10.6）；不等待挂死回调；`DeleteSpace/Stop/Rename` 生命周期与锁序（pointer/token、Stop 取消/等待预算）。
- 配置/错误/Stats 最小集冻结；先补真实入队夹具/基准（现有 space_perf 全是 CLOSED 成员跳过路径）；高风险，需独立 owner/PR，不与无认证核心混批。

### 7.8 调整后批次路线（覆盖 §3 原 Wave 排期）

- **准备（先决；已实施）**：当前代码包含第二批/第一批低风险/本批实现（均已提交）；已保存固定基线 `testdata/bench/1.25.0-linux-amd64-410ee6f.txt`（Go 1.25.0 实测，含心跳/广播/connect/pool 基准）与 nightly benchstat 脚本；已冻结命名/配置/错误/Stats 最小集与 §7.10/§7.12 契约；**Gate 0 已实施**：`internal/clock`（已注入心跳写/读路径，其余 `time.*` 未批量替换）、`round8_contract_test.go` 扩展契约、connect 前置硬化、`internal/faultpoint`/`internal/goleakutil`/CI 8 Job/nightly/`testdata/bench` 基线。
- **第一批（低风险；已实施，已提交于 `a1ca29e`）**：#2 阶段 0（Stop 阶段耗时/closingEntry/只读指标与 `Stop` guarded task ctx 检测，默认 sync 不变）；#4 收敛版（`Pool.IsTaskContext`+Stop 前置检测，不新增 SubmitTask/RunTask）；#5（`internal/clock`/契约测试/`internal/faultpoint` 热路径 hook/`internal/goleakutil`/CI 拆分/nightly benchstat/`testdata/bench` 基线）；connect 前置修复与 Phase 2。
- **第二批（opt-in 核心；已实施，已提交于 `a1ca29e`）**：#1 共享帧单次计费 opt-in（按 §7.1/§7.10.1，`SharedPayloadSingleCharge`/`frameBudget`/claim 位图/强关结算/Stats）；#3 Wait/SendContext/统一 notifier/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`/更深关闭整合（按 §7.3/§7.12.1）。
- **第三批（高风险独立项目；已实施，已提交于 `a1ca29e`）**：#6 心跳分桶时间轮索引（clock 注入/共享谓词/shadow/index/fallback/预热状态机与 Stats）；#2 阶段 1 `closeOutcome`+异步通知（等待/槽位/配置按 §7.10.3/§7.10.8）/自适应按 §7.10.2；#7a 无认证异步核心；#7b 有界认证执行器（按 §7.10.6/§7.12.2）。
- **延后/不做**：内部默认启用 Map/Pool 分片（需 profile/基准；opt-in 能力已提供）、公开零拷贝/帧池（已追加解冻纳入 P6-2）、大而全的 #2 自适应/配置集合、#7 认证与无认证混批；每项必须按 §4 门禁与 PR 拆分执行。

### 7.9 冻结契约与文档同步要求

1. 所有新增配置/错误/Stats 最小集：精确命名、JSON 字段、默认值、0/负值校验码、文档/示例/契约测试；删除旧设计冲突（内联降级/`NotifyInlineFallback`/旧 `frameClaim` 槽数组/旧 `NotifyMode`）。
2. 每项：默认差异/回滚矩阵、锁序/状态机时序图、行为断言/无 sleep 测试、100% 覆盖率分支、race/stress/故障注入、可复现基准命令/基线/阈值。
3. 状态记录以实际提交为准：首期安全加固（`23b1ca8`）、字段私有化（`a62472f`）已提交；第二批实现、第一批低风险实施与 Batch 3（#1/#2/#3/#4 收敛版/#5/#6/#7a/#7b 与生产热路径 faultpoint hook）均位于已提交于 `a1ca29e` （状态明细见 §7.13）；Map/Pool 分片已实施 opt-in；后续已补充实现 `SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段等（B17a 多代租约/旧池释放与 B21b 旧 Pool API/`SetTask` 移除已完成）；每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界。`round8_contract_test` 已扩展覆盖 `pool.Stats`/`SendQueueConfig`/`SendQueueStats`；`round9_stop_phase_test.go` 的固定 sleep 与白盒状态注入已在 B15 移除并改行为断言。
4. 文档同步状态（2026-12-20）：README/`example/README.md`/`docs/performance/performance_optimization_analysis.md`/`docs/performance/performance_optimization_safety_plan.md`/`docs/design/design_refactor_plan.md`/`docs/performance/performance_optimization_next_batch_plan.md`/`docs/performance/performance_optimization_next_batch_review.md` 已同步“首期与私有化已提交、第二批/第一批低风险/Batch 3 已实施项已提交于 `a1ca29e`、仅明确延后项未实施”的状态、验证记录（全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .`、`git diff --check` 通过，并执行过期/矛盾描述检查）与不编造新 benchmark 数值的约束。
5. 已冻结契约决定见 §7.10 与 §7.12（§7.10：frameBudget 状态机、自适应并发、终端槽、Stop 通知配置、心跳分桶/shadow/fallback、7b `ErrWouldBlock`、faultpoint 口径；§7.12：#3 Wait/SendContext、#7 7a/7b、#5 门禁、#6 命名、#1/#2/#4 发布项）；实施不得偏离，若后续需变更须单独记录评审结论并更新本节；§7.11 仅保留评审历史清单（对应项已冻结）。

### 7.10 已冻结契约决定（2026-12-20 增补，优先于前文未决描述）

以下为评审后冻结的契约决定；与 §2/§6/§7.1–§7.9 中“待冻结/需定义”表述冲突时以本节为准，实施与测试按本节断言。

#### 7.10.1 #1 `frameBudget` 全局预留状态机

- 状态原子枚举：`unreserved -> reserving -> reserved | failed(err)`。仅首个通过最终锁域校验**且本地预算预留成功**的条目 CAS `unreserved -> reserving` 并成为 owner；owner 仅执行全局字节 CAS（不调用用户回调/不阻塞），成功写入 `reserved`（记录 bytes/owner/config 代次），失败写入终态 `failed(ErrQueuedBytesExceeded)`；条目自身本地预算失败不触碰全局状态。
- 并发等待与异常收敛：条目看到 `reserving` 时**不得持 Client/Space 锁自旋**：释放最终锁域后在帧内惰性创建的 `ready` channel 上锁外等待（受调用/任务内部 ctx 或协调者预算约束；取消返回 ctx 错误并回滚本地预留），唤醒后重新进入最终锁域复核成员/token/deleted 与本地预算，再按 `reserved`/`failed` 处理；owner 使用 `defer/recover` 保证任何 panic/提前返回都将 `reserving` 一次性 CAS 为 `failed(err)` 并关闭 `ready`（`sync.Once`），等待者必然被唤醒、不得永久阻塞；`failed` 对后续通过最终校验的条目一致返回同一终端错误（预算失败为既有 `ErrQueuedBytesExceeded`，owner 异常为转换后的内部错误），不重试预留、不部分入队；`reserved` 条目增加 refs 后入队，`failed` 条目不增加 refs；既有跳过/关闭/deleted 尾项/样本 64+汇总/顺序与逐收件人 dropped 计数保持原优先级。
- **强制绕过分支**：`N=1`、全局预算禁用（`MaxTotalQueuedBytes<=0`）、无 owner/混合 owner 回退逐条逻辑计费、`sendCh==nil` 直写、0 字节帧**完全绕过 `frameBudget` 状态机**：不创建 `frameBudget`/claim 位图/`ready` channel、不执行 `reserving` CAS、不产生额外分配，按既有逻辑计费或直写路径执行；仅“opt-in 开启 + 同 owner/同配置 + N>1 + 走 `sendCh` 入队的共享帧条目”进入本状态机。
- 引用与释放：`refs` 基准引用=1（广播协调者或 #7 异步任务持有到所有入队决策结束），条目引用在 `sendCh<-` 可见前递增、失败/panic/回滚递减；每条目仅允许唯一所有权释放一次（紧凑 claim 位图/唯一释放状态，opt-in 分配）；仅 `reserved` 且 `refs` CAS 1→0 时释放一次全局字节；`reserved` 下全局释放与本地释放、inFlight 强关结算及 #7 `acquireBase/addEntry/release` 契约按 §7.1 执行；`failed/unreserved` 无全局计费；0 字节帧不建 frameBudget。

#### 7.10.2 #2 自适应并发配置

- 不新增 `StopMaxClientConcurrency` 字段；`Server.StopAdaptiveConcurrency bool` 默认 false（默认路径行为不变）。
- 有效并发优先级冻结：① `Server.StopClientConcurrency > 0` 时始终使用该显式值；② 否则若 `StopAdaptiveConcurrency=true`，使用 `clamp(GOMAXPROCS*4, 16, 64)`；③ 否则沿用现有默认值（16）。非法负值不改变既有校验语义；不新增每连接 goroutine/等待器。
- connect `CloseConcurrency`/jobs ctx 响应修复归入阶段 2 独立评审/PR，不阻塞阶段 0/1。

#### 7.10.3 #2 终端槽预准入所有权与等待

- 配置冻结（**仅 async 模式适用**）：`StopNotifyTimeoutSeconds` 为 WSConfig int 秒风格，0 默认 5s，合法范围 1..300s，越界/负值返回包装 `ws.ErrConfigInvalid` 的配置错误（错误码冻结为 `ConfigErrorCodeStopNotifyTimeout=1027`；Server 内部 duration 字段用同值）；`sync` 默认模式完全不套用该超时/终端槽/通知 worker，保持现有同步完成边界与返回语义；async 模式下该值冻结为**单次客户端关闭流程的终端回调等待预算**：`Client.Close()` 自调用开始起（含队列/槽位等待与回调完成等待）至 `closeDone` 最多等待该值；`Stop(ctx)` 每个客户端准入/完成等待使用 `min(StopNotifyTimeoutSeconds, Stop attempt 剩余有效预算)`，Stop 有效预算取 ctx deadline（若存在）否则 `Server.StopTimeout`（<=0 使用内置默认 30s，同现有 `server.go` 语义）；独立/无 Server 配置的 Client 使用默认 5s。
- 准入时机与状态：每个客户端在进入 `CLOSEING`/资源清理前执行终端槽预准入；`closingEntry` 记录 `slotState(none|admitted)` 与准入 attempt 标识。仅首次 CAS `none -> admitted` 的尝试持有槽位；准入等待超时/ctx 取消返回 `ErrStopCallbacksPending`（有 ctx 错误时用 `errors.Join` 保留链），不改变客户端关闭状态/不置 stopped/不 clearSpaces/不提交终态，释放等待用临时预留，重试可重新准入。
- **提交不变量（原子性）**：`none -> admitted` 的 CAS 与 `closeCommit`/`OnClosed` 事件所有权**合并为同一原子状态迁移（或同一互斥临界区内一次提交）**，不存在“已占槽但未标记提交”的中间窗口；成功后该客户端的关闭生命周期不可回滚，无论资源清理成功、失败还是 Stop ctx 超时，都必须由该 `closingEntry` 的 finalize 完成恰好一次 `OnClosed` 并释放槽位；不存在“已占槽但永不提交回调”路径。准入成功前失败才允许回滚 `slotState` 并重试。
- 两阶段等待与返回语义：① 准入等待超时：返回 `ErrStopCallbacksPending`（必要时 `errors.Join` ctx 错误），资源已提交、状态不变、可重试，计入 `StopCallbackWaitTimeout`；② 准入成功后资源清理完成但 `OnClosed` 尚未 finalize 超过有效预算：`Client.Close()`/`Stop(ctx)` 均返回 `ErrStopCallbacksPending`（保留链），资源已完成不重跑，终态事件已提交且由 notifier/finalize 继续完成，`Stop` 不置 stopped/不 clearSpaces；后续 Close/Stop 重试只等待同一 `closingEntry` 的 `closeDone/outcome`（新调用/新 attempt 各自获得新的等待预算），回调完成且错误稳定聚合后返回/标记成功；两阶段超时均累计 `StopCallbackWaitTimeout`。
- 复用与释放：准入成功后该 `closingEntry` 的槽位归属随条目保留；并发 Close/Stop 重试等待同一 `resourceDone/closeDone/outcome`，不得重复预占第二槽；资源清理失败或 Stop ctx 超时后重试仍复用该已准入槽位并仅补投递/收敛，不重跑资源；`OnClosed` 返回（含 panic recover）后由唯一 finalize 释放槽位恰好一次；`resourceDone`（资源清理完成）与 `closeDone`（回调+错误聚合完成）边界不变，async pending 不提前 stopped/clearSpaces。无 Server 通知 worker 的手工/独立 `Client`（含 `WSConfig.StopNotifyMode=async` 但无 owner Server notifier）**不支持 async 通知，Close 回退同步契约**（锁外同步执行 `OnClosed` 并完成后再返回/关闭 `closeDone`），不创建隐式 notifier、不等待不存在的槽位。

#### 7.10.4 #6 分桶时间轮、触发与 shadow 语义

- 参数来源冻结：`effectiveTick = WSConfig.HeartbeatSleepTime`（归一化毫秒，0 默认 1000ms）；`hbTimeout = HeartbeatTimeSeconds` 秒（`<=0` 回退 5s）；`authTimeout = AuthTimeoutSeconds` 秒（`<=0` 回退 10s）；`minTimeout = min(hbTimeout, authTimeout)`，`maxTimeout = max(hbTimeout, authTimeout)`。
- 兼容客户端通道冻结：Server 在注册 owner helper 中维护 `heartbeatCompat` 集合（无单调投影/无 registrationToken 的手工/测试客户端，容量受 `MaxConnections` 约束，随注册/删除/Stop 同步维护并在 `ServerMutex` 下计入 `registryEpoch`）；这类客户端**不进入分桶索引**，每次 `CheckHeartbeat` 通过显式 legacy 兼容通道以共享精确谓词复核并执行相同的 owner/token/关闭/计数逻辑，与索引跟踪条目集合互斥、超时计数只由命中路径累计一次。索引健康检查改为 `clients.Len() == indexTracked + compatTracked`（稳定 `registryEpoch` 下另校验 token/指针身份与 `桶计数<=indexTracked`），不能直接拿 `clients.Len()` 与 `indexTracked` 比较；`shadow` 集合比对只比较 index-eligible 的 legacy 到期集合与索引到期集合（compat 客户端不参与索引比对，由兼容通道自身按 legacy 精确谓词处理）；失配/重建时 legacy 全表扫描统一校正全部客户端并重建 index+compat 集合，不重复关闭/计数。生产中 compat 数量应为 0（非 0 仅耗用 O(compat) 扫描与兼容语义，不触发 fallback）。
- 时间基准冻结：Server 构造时用同一注入 clock 捕获一次**固定** `monoOrigin`（索引重建/配置代次变化不改变该基准），所有关键比较使用相对 `monoOrigin` 的单调时间纳秒偏移：`nowRel = clock.Now().Sub(monoOrigin)`，内部投影字段（`lastSeenMonoRel`/`authDeadlineMonoRel`/`connectMonoRel`）直接原子存储相对 `monoOrigin` 的纳秒偏移，`deadlineRel = authDeadlineMonoRel` 或（无 authDeadlineMonoRel 的正常客户端）`connectMonoRel + authTimeoutNs`，已认证为 `lastSeenMonoRel + timeoutNs`；写入使用同一 clock 单调读数，**不得**从 wall-clock `lastSeenNano`/`UnixNano` 重建单调时间或把单调读数转成 `time.Unix`；公开 `ConnectTime`/`HeartbeatTime` 保留兼容语义，缺少单调投影的手工/测试客户端**不进入索引，走显式 legacy 兼容扫描通道**（legacy 谓词用公开字段 + clock 墙钟），不参与本桶索引与回拨保证。桶 key 为有符号 `int64` 有序键（`key = floorDiv(relNs, bucketWidthNs)`），不使用 wall-clock `UnixNano`；`internal/clock.Real` 沿用 `time.Now` 单调读数，`Fake` 只前进不后退；正常 NTP wall-clock 回拨不改变 Go 单调读数，**不触发重排/校正/重建**；若自定义 Clock 违反“只前进”契约（`nowRel < lastObservedRel`），本次不执行 index 关闭决策也不触发重排，按 §7.10.5 ③ 走一次 sticky legacy fallback（不重复关闭/计数），且该时钟异常路径跳过 deadline 范围回退检查避免重复 fallback。
- 桶宽与容量：`base = min(effectiveTick, max(minTimeout/4, 1ms))`；`bucketWidth = max(1ms, base, ceil(maxTimeout / 256))`（纳秒向上取整）；**不设固定 512 桶硬上限**：每个非空桶必有至少一条目，占用桶数天然受在册条目数/`MaxConnections` 约束；桶级最小堆仅按桶 key 排序（并非按连接堆），桶内条目用侵入式链表/数组 O(1) 增删与迁移，不按连接数做 heap O(log n) 操作；结构健康只以“桶计数 > 跟踪条目数/条目计数/token 健康不一致”检测，不因稀疏扫描产生多个历史到期桶而误判回退；范围检查仅对**非时钟异常路径**上 `deadlineRel > maxTimeout+bucketWidth`（非法未来 deadline）生效并触发 fallback；已到期/过期 deadline（`deadlineRel<=nowRel` 任意负值）属正常 overdue，不入范围异常。
- 分桶与扫描触发：条目桶 `bucketKey = floorDiv(deadlineRelNs, bucketWidthNs)`；`CheckHeartbeat` 用同一 `now` 计算 `cutoffKey = floorDiv(nowRelNs, bucketWidthNs)`，按 key 升序处理所有 `bucketKey <= cutoffKey` 的桶：批量取出后释放 shard 锁执行共享精确谓词 `heartbeatDeadlineRel(c, nowRel)`；到期（含 `CLOSEING` 跳过、`CLOSED`/nil 定向清理语义）按 §7.6 计数/关闭；未到期按新 deadline 计算新 `bucketKey` 并 O(1) 移入对应桶（允许留在当前桶，下次扫描继续按精确谓词复核）；外部直接调用 `CheckHeartbeat` 与后台 ticker 使用同一规则，不依赖 ticker 才触发；空桶从桶堆移除。
- 复杂度/验收口径：空转（无到期桶/无条目前桶）仅 peek 桶堆 O(shards)；活跃负载每次扫描复核当前/到期桶内条目为 `O(k_due)`，最坏约 `O(n * bucketWidth / timeout)`，不得宣称活跃路径 O(1)；基准必须分别记录空转、混合活跃、全到期三类，混合活跃不劣于 legacy 且扫描成本随 `effectiveTick/timeout` 下降。
- shadow 语义：同一 `now` 下 legacy 权威到期集合中**仅 index-eligible 客户端**部分（排除 `heartbeatCompat` 集合）vs 索引集合（仅统计 `bucketKey <= cutoffKey` 的桶内条目且共享精确谓词判定到期者；`bucketKey > cutoffKey` 的 deadline 必晚于 `now` 不参与）做集合并比对；compat 客户端由兼容通道独立精确处理，不参与 mismatch；任一 mismatch 按 §7.10.5 回退。
- 配置代次：`HeartbeatSleepTime`/`HeartbeatTimeSeconds`/`AuthTimeoutSeconds`/`HeartbeatScanShards` 变化或计算出的 `bucketWidth`/`maxTimeout` 变化时检测配置代次变化：当次扫描先走 legacy 校正并按新参数与**固定 `monoOrigin`** 重建索引（`HeartbeatIndexRebuilds++`，不计 mismatch/fallback），旧 `bucketEpoch` 在途操作全部失效丢弃；若重建前有效模式为 `index`，重建后 `shadowQualified` 因配置指纹变化清零，按 §7.10.5 进入新指纹的 shadow 预热窗口（legacy 权威，不执行 index 关闭），窗口完整满足后自动恢复 `index`，预热期间异常按 shadow mismatch/健康事件计 fallback 并重置窗口。

#### 7.10.5 #6 fallback 粘滞与恢复条件

- 自动回退条件冻结为：① shadow 任一 mismatch；② 稳定 `registryEpoch` 下 `clients.Len()`/索引条目计数与桶计数/token/范围一致性失配或重建失败；③ 自定义 Clock 违反单调契约（`nowRel` 回退）或检测到索引重排异常；④ 连续 3 次 index 扫描耗时 `> 2 ×` 最近 legacy 基线（legacy 样本>0，取最近 64 次 EWMA；**陈旧基线校准规则**：命中疑似回归时先执行一次**只读 legacy 校准扫描**（同一 now、不执行关闭/计数、限频 ≥60s 一次、不累计连续次数），用新鲜 legacy 耗时更新基线；仅当 index 耗时仍 `> 2 ×` 新鲜 legacy 耗时且连续计数达到 3 才回退，若 index 更快/相当则清除计数并继续 index）；⑤ 配置代次重建失败。①②④⑤ 确认命中后本次执行一次性 legacy 全表扫描+epoch++（使在途操作失效）+重建，递增 `HeartbeatIndexFallbacks` 并限频日志，不重复关闭/计数；③ 路径仅切换 sticky legacy 并做只读校正/重建（epoch++），**本次不执行超时关闭决策**且跳过 deadline 范围检查避免二次 fallback，后续按 legacy 正常规则；配置代次正常变化仅重建（`HeartbeatIndexRebuilds++`），不计 fallback。
- 回退后粘滞与 shadow 自身重置（状态机冻结）：Server 实例维护 `indexBlocked`、`shadowObsWindow`、`shadowQualified`、`shadowQualFingerprint` 四项状态。**index 模式** fallback 置 `indexBlocked=true`、`shadowQualified=false`、清零窗口；之后生效模式固定 `legacy`，不自动切回 index、不后台探测，直接重载/保持 `index` 不清除 `indexBlocked`（仍按 legacy 并记录限频日志）。**shadow 模式**自身发生 mismatch/健康事件时仍以 legacy 为权威、不关闭客户端，执行一次 legacy 校正+重建（计 fallback），无需配置重载即可清零观察窗口并自动重启 shadow 观察，`shadowQualified` 重新计算；配置重载显式切为 `shadow` 时清除 `indexBlocked`、置 `shadowQualified=false` 并开始新观察窗口。**配置指纹绑定**：`shadowQualFingerprint` 记录生成合格窗口时的 `HeartbeatSleepTime/HeartbeatTimeSeconds/AuthTimeoutSeconds/HeartbeatScanShards` 及派生 `bucketWidth`；任一参数变化立即清零 `shadowQualified`/窗口并按新参数重新观察，防止用旧参数下的合格结果启用新配置 `index`。**观察窗口**必须同时满足：至少 3 次 `CheckHeartbeat` 扫描、单调时间跨度 ≥ `max(3×effectiveTick, maxTimeout+bucketWidth)`、期间至少一次扫描存在 `index 跟踪条目>0`（仅 legacy 兼容通道的手工客户端不计，无跟踪条目期间窗口暂停/不计入）、`HeartbeatShadowChecks` 新增≥3、期间零 mismatch/零健康失配/零重建失败/零时钟异常；任一事件立即重置窗口与 `shadowQualified=false`。**启用/启动/配置变化统一规则**：① shadow 模式满足完整窗口后置 `shadowQualified=true` 并记录指纹，此后显式重载配置为 `index` 且指纹一致才直接启用索引；② **任何有效配置代次进入/保持 `index` 且 `indexBlocked=false` 时，若 `shadowQualified=false` 或指纹不匹配**（含 legacy→index 重载、index 运行中 Heartbeat 参数变化、进程以 `index` 启动），均先以 shadow 预热窗口运行（legacy 权威、不执行 index 关闭、不重复计 fallback；配置变化已计 Rebuilds），完整窗口满足并记录指纹后**自动切换 `index`**（无需重载），窗口期间/异常重置则继续按 legacy/shadow运行且不自动切换；③ `indexBlocked=true` 时即使显式重载/保持 `index` 也保持 legacy，不进入自动预热切换，必须先经配置重载为 `shadow` 完成窗口获得 `shadowQualified=true` 后再重载 `index`（指纹需一致）。统计 `HeartbeatIndexFallbacks` 累计，恢复/预热过程可观测 `HeartbeatShadowChecks/Mismatches`。

#### 7.10.6 #7 7b `Wait` 重入检测与错误哨兵

- 保持现有 `SpaceAuth func(c *Client) bool` 签名不变，不向回调传任务锁/任务对象；7b 认证执行器在进入用户回调前把当前执行 goroutine 的 GID（使用 `callbackScope` 缓存）与任务身份登记到该任务的活动认证回调集合，回调返回/panic recover 时注销。
- `BroadcastTask.Wait(ctx)` 在等待/完成判断前用当前 goroutine GID 检查是否正在执行本任务的活动认证回调；命中**优先于已完成/wait ctx 检查**直接返回公开哨兵 `ws.ErrWouldBlock`（`errors.Is(err, ws.ErrWouldBlock)` 为真，不阻塞、不取消任务；即使任务因 auth 超时已 settled 但回调残留运行同样命中）；外部其他 goroutine 并发 `Wait` 正常允许；回调内派生子 goroutine 捕获任务再调用 `Wait` 不继承 GID，无法可靠检测，属于文档明确禁止用法并受任务 ctx/超时约束；不得等待挂死回调。
- `Wait` 返回 `ErrWouldBlock` 不计入任务失败/不改变任务结果，`Cancel` 仍按原取消语义执行。

#### 7.10.7 #5 faultpoint 覆盖率口径

- 正常构建 `internal/faultpoint` 为空实现内联，保持逐包 100% 覆盖率门禁；`ws_faultinject` 作为独立 CI Job 运行故障注入/race，可豁免 100% 覆盖率要求，**不做跨构建覆盖率合并**，不得通过合并/排除文件掩盖生产代码未覆盖分支；其余 goleak/pprof/benchstat/nightly/CI 分 Job 契约按 §7.5 执行。

#### 7.10.8 #2 Stop 通知配置、默认值与校验冻结

| 字段 | JSON | 0/空值默认 | 合法范围 | 非法配置错误码 |
|---|---|---|---|---|
| `StopNotifyMode` | `stop_notify_mode` | `""`/`sync` = 同步（默认） | `sync`/`async` | `ConfigErrorCodeStopNotifyMode=1023` |
| `StopNotifyWorkers` | `stop_notify_workers` | 4 | 1..64 | `ConfigErrorCodeStopNotifyWorkers=1024` |
| `StopNotifyQueueSize` | `stop_notify_queue_size` | 1024 | 1..65536 | `ConfigErrorCodeStopNotifyQueueSize=1025` |
| `StopNotifyErrorQueueSize` | `stop_notify_error_queue_size` | 256 | 1..4096 | `ConfigErrorCodeStopNotifyErrorQueueSize=1026` |
| `StopNotifyTimeoutSeconds` | `stop_notify_timeout_seconds` | 5s（int 秒） | 1..300s | `ConfigErrorCodeStopNotifyTimeout=1027` |

- 校验语义冻结：上述字段在 `WSConfig.Validate` **无论 `sync`/`async` 模式均校验**（0/空归一为默认，非法值/越界返回包装 `ws.ErrConfigInvalid` 的对应配置错误）；校验顺序与报错优先级按上表自上而下，首错即返回；错误文案统一为 `<json 字段> must be ...` 风格（如 `stop_notify_mode must be "sync" or "async"`、`stop_notify_workers must be in [1,64]`、`stop_notify_queue_size must be in [1,65536]`、`stop_notify_error_queue_size must be in [1,4096]`、`stop_notify_timeout_seconds must be in [1,300]`）。`sync` 模式虽校验但**不创建通知 worker/槽位/队列、不分配预算、不套用 `StopNotifyTimeoutSeconds`/两阶段等待**，运行时行为完全不变（合法但非默认数值仅保存/校验、不生效）；`async` 模式才启用 worker/队列/槽位/超时预算。
- 快照语义：归一化后的配置在 Server 创建/config 应用时快照；进行中的 Stop attempt 固定使用开始时的快照，不在活动 attempt 中热切换 mode/workers/queue/timeout，后续 Stop attempt/新 Client 使用更新后的快照；`StopAdaptiveConcurrency` 为 Server 字段（非 WSConfig JSON），默认 false，不新增 `StopMaxClientConcurrency`。
- 错误/Stats：`ErrStopCallbacksPending` 为回调阶段准入/等待超时/背压哨兵，不覆盖资源清理错误；与 ctx 错误同时发生时 `errors.Join` 保留链；Stats 最小只读字段类型/口径按此冻结：
  - `StopNotifyMode string`：当前有效模式（`sync`/`async`，配置快照值）。
  - `StopNotifyWorkers int`：当前有效 worker 数（按配置快照值；`sync` 模式不创建 worker）。
  - `StopNotifyQueueDepth int`：当前终端通知队列深度（gauge，`sync` 为 0）。
  - `StopNotifyQueueFull uint64`：终端队列满/准入失败累计次数（`sync` 恒 0）。
  - `StopNotifyDropped uint64`：非终态错误通知淘汰累计数（终态回调不丢，不计入）。
  - `StopNotifyPanics uint64`：通知回调 panic recover 累计次数（`sync` 若同步执行也计数）。
  - `StopCallbacksPending int`：已准入但尚未 finalize 的终态回调数（gauge，`sync` 为 0）。
  - `StopCallbackWaitTimeout uint64`：准入等待与回调完成等待两阶段超时累计次数（共用同一计数，`sync` 恒 0）。
  既有 `StopAttempts/StopLastErrorStage/*Nanos/ClosingClients*` 字段语义不变。

### 7.11 未冻结项（2026-12-20 已推进）

原 §7.11 列出的 #3/#7/#5/#6 命名与 #1/#2/#4 发布项已按 **§7.12** 冻结；本节保留清单作为评审历史，不再作为编码阻塞项（实施以 §7.12 为准）：

- **#3 Connect Phase 2（Wait/SendContext）**：`FullPolicy=wait` 状态机、`WaitTimeout`/错误码、`SendContext` 签名、`SendFailure`/Stats。
- **#7 7a/7b**：`Wait/Cancel/Result`、样本/失败优先级/取消语义、`SpaceBroadcast*` 配置/错误/Stats、7b 认证槽位/策略版本。
- **#5 观测门禁**：goleak/benchstat/NOTICE/CI Job。
- **#6 其余命名**：`HeartbeatScanMode/Shards` JSON/错误码/Stats。
- **#1/#2/#4 其余发布项**：`SharedPayloadSingleCharge` Stats、#2 阶段状态/回滚文档、#4 `SetTask`/旧 API 限制。

### 7.12 §7.11 未冻结项冻结决定（2026-12-20，优先于 §7.11）

#### 7.12.1 #3 Connect Phase 2（Wait/SendContext）

| 字段 | JSON | 0/空默认 | 合法范围 | 非法配置错误码 |
|---|---|---|---|---|
| `FullPolicy SendFullPolicy`（string 类型） | `full_policy` | `""`/`reject` = Reject | `reject`/`wait` | `ConfigErrorCodeSendFullPolicy=1028` |
| `WaitTimeout time.Duration` | `wait_timeout` | 5s | 1ms..5m | `ConfigErrorCodeSendWaitTimeout=1029` |
| `ErrorNotifyQueueSize int` | `error_notify_queue_size` | 16 | 1..4096 | `ConfigErrorCodeErrorNotifyQueueSize=1030` |
| `MaxWaiters int` | `max_waiters` | 64 | 1..4096 | `ConfigErrorCodeSendMaxWaiters=1040` |
| `MaxWaiterBytes int64` | `max_waiter_bytes` | 16MiB | 1..1GiB | `ConfigErrorCodeSendMaxWaiterBytes=1041` |
| `OnAsyncSendError func(SendFailure)` | `-` | nil | 可选回调 | 无（非 JSON 字段） |

- 校验：`SendQueue.Enabled=false` 时也校验非零/非法字段（与现有负值校验一致）；合法值不生效、不启动 worker/通知队列。只有 `Enabled=true` 且 `FullPolicy=wait` 才启用 Wait 模式；其余保持 Phase 1 Reject/同步行为。`MaxWaiters/MaxWaiterBytes` 是等待者自身的独立上限（防止满队列等待者持有帧导致无界内存），仅 Wait 模式使用。
- 等待者资源有界冻结：`FullPolicy=wait` 时每个等待者必须先在 `queue.mu` 下占用 1 个 waiter 名额与 `len(payload)` 的 waiter 字节预算（等待者持有的已构造/复制帧计入），超过 `MaxWaiters` 立即返回 `ErrSendQueueFull`，超过 `MaxWaiterBytes` 返回 `ErrQueuedBytesExceeded`（不进入等待）；取消/超时/关闭/grant 均精确释放 waiter 名额与字节。`WaitTimeout` 超时返回公开哨兵 `ws.ErrSendWaitTimeout`，ctx 先取消返回 `ctx.Err()`（非 Reject 模式不改成队列错误）。
- Wait 状态机冻结：队列满时在 `queue.mu` 下校验 started/auth/closed/单帧限制（单帧字节 `>MaxQueuedBytes` 直接 `ErrQueuedBytesExceeded`）与 waiter 名额/字节后插入一次性 waiter（状态 `waiting`），锁外等待 `granted`/`WaitTimeout`/ctx；授权、取消、关闭在同一 `queue.mu` 线性化；FIFO 严格按 waiter 入队顺序、无小帧插队（队首 waiter 的帧放不下时后续 waiter 等待）；等待者唤醒点覆盖出队、写完成/预算释放、清空/致命错误/关门闩；waiter 状态 `waiting -> granted | canceled | closed`。**grant 定义为队列锁内一次完成**：在该临界区消耗队列表/字节预算、插入已构造 frame 条目到发送 ring、同时把 waiter 名额/字节转为队列计费并标记 `granted`；因此不存在“已授权但尚未入队”窗口，close/fatal 若在 grant 前获胜 waiter 被取消/关闭唤醒，若在 grant 后发生则新条目已在队列中按既有 drain/清空/强关路径处理；已 granted 的帧视为已接受，之后调用方 ctx 取消不回滚；取消/超时未 granted 时 O(1) 从链表移除并释放 waiter 名额/字节。**关闭/致命错误唤醒返回既有错误链**（与 Reject/Send 一致：包装 `ErrClientClosed`/致命写错/关闭结果，不新增 Wait 专用错误）；`SendAuthData` 不受 `FullPolicy=wait`/`MaxWaiters/MaxWaiterBytes` 影响（保持既有队列/同步 AUTH 屏障优先逻辑），心跳 pending 不入 waiter/队列预算，Wait 仅作用于业务 `Send*`，未认证/认证中按既有错误立即拒绝。
- API 签名冻结：`SendContext(ctx context.Context, m ws.ClientMessage) error`、`SendBytesContext(ctx, m *[]byte) error`、`SendTextContext(ctx, m *[]byte) error`、`SendDataContext(ctx, Type ws.ClientMessageType, data any) error`；同步模式（`Enabled=false`）先锁外检查 ctx，随后保持既有同步写（ctx 不中断网络写，写返回后以写结果为准，取消不撤回已写出帧）；Reject 模式仅在进入前检查 ctx 已取消，队列满仍立即返回 `ErrSendQueueFull`；重连每会话独立队列/waiter，旧会话关闭唤醒其 waiter 并返回旧会话错误，不迁移新会话。
- `SendFailure` 冻结：
  ```go
  type SendFailure struct {
      Cause         error
      Enqueued      int
      Written       int
      Dropped       int
      CloseResult   error
      SessionClosed bool
  }
  func (f SendFailure) Error() string   // Cause 非空时返回其 Error，否则摘要
  func (f SendFailure) Unwrap() error   // 返回 Cause，支持 errors.Is/As
  ```
  致命写错/关闭清空批次只生成一个聚合 `SendFailure`；`OnAsyncSendError` 在该会话唯一 notifier 上与 `OnError` 串行派发，按事件去重；回调必须非阻塞/快速返回。
- `SendQueueStats` 冻结（新增 `func (c *ClientConnect) SendQueueStats() SendQueueStats`）：`Enabled bool`、`Size int`、`MaxQueuedBytes int64`、`MaxWaiters int`、`MaxWaiterBytes int64`、`Queued int`、`InFlight int`、`QueuedBytes int64`、`Waiters int`、`WaiterBytes int64`、`FullPolicy SendFullPolicy`、`Enqueued uint64`、`Written uint64`、`Rejected uint64`、`WaitTimeouts uint64`、`Closed uint64`、`ErrorNotifyQueueDepth int`、`ErrorNotifyDropped uint64`；`Enabled=false` 时队列/wait/错误队列指标为 0，`AsyncErrorDroppedCount()` 保持 Phase 1 语义。

#### 7.12.2 #7 7a/7b 空间异步广播/认证执行器

| 字段 | JSON | 0/空默认 | 合法范围 | 非法配置错误码 |
|---|---|---|---|---|
| `SpaceBroadcastAsyncEnabled bool` | `space_broadcast_async_enabled` | false | bool | 无 |
| `SpaceBroadcastWorkers int` | `space_broadcast_workers` | 4 | 1..64 | `ConfigErrorCodeSpaceBroadcastWorkers=1031` |
| `SpaceBroadcastQueueSize int` | `space_broadcast_queue_size` | 1024 | 1..65536 | `ConfigErrorCodeSpaceBroadcastQueueSize=1032` |
| `SpaceBroadcastQueueBytes int64` | `space_broadcast_queue_bytes` | 64MiB | 1..1GiB | `ConfigErrorCodeSpaceBroadcastQueueBytes=1033` |
| `SpaceBroadcastMaxSpaces int` | `space_broadcast_max_spaces` | 64 | 1..1024 | `ConfigErrorCodeSpaceBroadcastMaxSpaces=1034` |
| `SpaceBroadcastMaxErrorSamples int` | `space_broadcast_max_error_samples` | 64 | 1..1024 | `ConfigErrorCodeSpaceBroadcastMaxErrorSamples=1035` |
| `SpaceBroadcastAuthWorkers int`（7b） | `space_broadcast_auth_workers` | 4 | 1..64 | `ConfigErrorCodeSpaceBroadcastAuthWorkers=1036` |
| `SpaceBroadcastAuthTimeoutSeconds int`（7b） | `space_broadcast_auth_timeout_seconds` | 2s | 1..60s | `ConfigErrorCodeSpaceBroadcastAuthTimeout=1037` |

- 配置字段在 `WSConfig.Validate` 无论 `SpaceBroadcastAsyncEnabled` 是否开启均校验（0/空归一，非法值首错返回）；关闭时合法值不生效、不创建 dispatcher/worker/队列、不增加异步 Stats。**7a 阶段只落地 7a 字段（`SpaceBroadcastAsyncEnabled/Workers/QueueSize/QueueBytes/MaxSpaces/MaxErrorSamples`），7b 字段（`SpaceBroadcastAuthWorkers=1036`/`SpaceBroadcastAuthTimeoutSeconds=1037`）与认证执行器仅在 7b 落地时加入/校验（错误码预留给 7b）**。
- 7a API 冻结（仅 Server 级入口，不新增 Space 级异步入口）：`Server.SendAllSpaceAsync(ctx context.Context, spaceName string, typ ClientMessageType, data any) (*BroadcastTask, error)`、`SendAllSpaceBytesAsync(ctx, spaceName, data *[]byte)`、`SendAllSpaceTextAsync(ctx, spaceName, data *[]byte)`；`BroadcastTask.Wait(ctx context.Context) (*BroadcastResult, error)`、`BroadcastTask.Cancel()`（幂等无返回值）。旧同步 `SendAllSpace/Space.SendAll*` 签名/返回/错误/顺序/64 样本契约完全不变。
- `BroadcastResult` 冻结：
  ```go
  type BroadcastResult struct {
      Recipients int
      Enqueued   int
      Skipped    int
      Failed     int
      Deleted    int
      Canceled   int
      Samples    []*BroadcastRecipientError
      Omitted    int
  }
  ```
  `Samples` 上限 `MaxErrorSamples`；`Omitted = max(0, Failed+Deleted+Canceled - len(Samples))`（样本仅来自失败/删除/取消类别，Skipped 不计样本）；完成任务的 Recipients 决策桶互斥求和=Recipients；取消发生在快照前则 Recipients/Canceled 均为 0，仅 Wait 错误表示取消，不伪造计数。
- 提交/失败优先级冻结：提交校验顺序 `ErrServerClosed` → `ErrSpaceDeleted` → `ErrSpaceBroadcastDisabled` → 参数/类型错误 → `ErrSpaceBroadcastAuthUnsupported`（7a 且 `RecheckAuthOnSend && auth != nil`）→ `ErrSpaceBroadcastSpaceLimit` → `ErrSpaceBroadcastQueueFull`（任务数满）→ `ErrQueuedBytesExceeded`（任务字节/单任务超预算）；已接受任务不做部分提交回滚；派发阶段按收件人独立结果，`Enqueued/Skipped/Failed/Deleted/Canceled` 互斥计数。
- 任务状态/等待冻结：`Wait` 可多调用方并发/重复调用；任务完成后的结果不可变，已完成时即使 wait ctx 已取消也优先返回结果；**例外：若当前 goroutine 正在执行本任务的活动认证回调，`Wait` 先按 §7.10.6 做 GID 重入检查并优先返回 `ErrWouldBlock`（优先于已完成/wait ctx 检查，即使任务因 auth 超时已 settled 但回调残留运行）**；wait ctx 到期/取消仅返回 `(nil, ctx.Err())`，**不取消任务**；`Cancel()` 只停止未处理批次，不清除已入队消息，对已完成任务为无操作（幂等且不改变结果/错误）；`Cancel` 使未完成任务 Wait 返回结果+`ErrBroadcastCanceled`（若 task ctx 也取消，`errors.Join(ErrBroadcastCanceled, ctx.Err())`，前者优先）；**任务提交 ctx 自身取消（未调用 Cancel）同样停止未处理批次并计入 Canceled（已快照未处理部分），Wait 返回结果+ctx.Err()，不额外附加 ErrBroadcastCanceled**；任务最终错误按 `ErrServerClosed → ErrSpaceDeleted → ErrBroadcastCanceled → ctx.Err()` 顺序去重合并；收件人级失败只进结果样本，不进入 Wait 顶层 error。
- 队列/内存/生命周期冻结：任务接纳以“1 任务条目 + payload 字节（一次复制）”预占 `QueueSize/QueueBytes`，单任务超预算立即 `ErrQueuedBytesExceeded`；队列满 `ErrSpaceBroadcastQueueFull`；**任务预占条目/字节仅在任务所有收件人决策结束（含 7b 认证请求全部 settled/超时）后释放**，任务等待认证请求 settled/超时，或后续任务等待同 Space 前序任务收敛期间，继续持有预占，防止挂死回调/堵塞导致无界接纳；成员快照在派发点生成，内存上界受 `MaxSpaces × MaxConnections × 固定 entry` 约束（不额外扩队列预算，测试断言不无界增长）；**每空间 dispatcher/协调状态按需创建，在该空间无未完成任务（队列/派发/auth pending 全空）或 DeleteSpace/Stop/禁用配置时回收并释放 `MaxSpaces` 名额；空闲回收不影响已完成任务结果**；DeleteSpace 返回后不再成功入队并标记 Deleted；Stop 停止接纳/取消未开始批次；任务完成仅表示入队/跳过/拒绝决策完成，不代表网络写出，不替代 `Client.Close` 排空。
- 7b 认证执行器冻结：保持 `SpaceAuth func(*Client) bool`；每个 Space 维护原子 `policyVersion`，`SetSpaceAuth` 成功替换时递增；任务在派发时绑定 `(authFunc, policyVersion)`。认证回调仅在 `RecheckAuthOnSend && auth != nil` 时进入独立有界执行器：固定 `AuthWorkers` 槽位，每请求 cap1 结果 channel，回调 panic/超时/拒绝均 fail-closed；槽位只在回调真实返回后释放，超时/挂死占用槽位但残留≤AuthWorkers；槽位耗尽新请求返回 `ErrSpaceBroadcastAuthCapacity`，不无限起 goroutine。派发 worker 不阻塞等待回调：提交认证请求后继续处理其他收件人/其他空间，认证执行器在回调返回 true 后执行最终锁域成员/token/requireAuth/policyVersion 复核并入队；为了**保持同一 Space 内同一收件人 FIFO 顺序**，当前实现由每 Space coordinator 的整任务串行保证：每个 Space 同一时刻仅有一个 `coord.active` 活动任务，后续任务整体进入 `coord.pending` FIFO 队列，在前序任务所有收件人决策（含全部认证请求 settled/超时）完成前不快照、不派发、不跳过顺序；不存在按任务/批次/收件人的细粒度 sequence gate、seq 比对或认证按序发布。任务级 `pendingAuth` 仅用于任务收敛计数。认证请求各自占用有界槽位并在 unsettled 时独立并发执行，settled 后直接做最终复核并入队；同一任务内不同收件人/分片不保证按提交顺序发布（每个收件人在同一任务中只出现一次，不影响同收件人跨广播 FIFO）。挂死回调只占用一个认证槽位直到真实返回，其请求在超时后 fail-closed 结算并使当前任务及同 Space 后续任务在超时后推进；其他 Space 不受影响，但同一 Space 的后续非认证任务同样等待前序任务收敛。超时/迟到 true/版本变化一律拒绝并计入 Failed/auth 样本；任务完成等到所有认证请求 settled/超时（不等待已放弃的挂死回调）；`Wait` 同 goroutine 重入返回 `ws.ErrWouldBlock`（§7.10.6）。新增错误哨兵：`ErrSpaceBroadcastDisabled`、`ErrSpaceBroadcastQueueFull`、`ErrSpaceBroadcastSpaceLimit`、`ErrBroadcastCanceled`、`ErrSpaceBroadcastAuthUnsupported`（7a/无认证能力路径）、`ErrSpaceBroadcastAuthCapacity`（7b）；复用 `ErrSpaceDeleted/ErrServerClosed/ErrClientClosed/ErrNotAuthenticated/ErrQueuedBytesExceeded`。
- ServerStats 追加只读字段及类型冻结：`SpaceBroadcastQueueDepth int`、`SpaceBroadcastQueueBytes int64`、`SpaceBroadcastActiveSpaces int`、`SpaceBroadcastActiveTasks int`、`SpaceBroadcastEnqueued uint64`、`SpaceBroadcastRejected uint64`、`SpaceBroadcastQueueFull uint64`、`SpaceBroadcastCanceled uint64`、`SpaceBroadcastCompleted uint64`、`SpaceBroadcastFailed uint64`、`SpaceBroadcastDeleted uint64`、`SpaceBroadcastAuthActive int`、`SpaceBroadcastAuthResidual int`、`SpaceBroadcastAuthTimeouts uint64`、`SpaceBroadcastAuthCapacityExhausted uint64`、`SpaceBroadcastAuthRejected uint64`；异步关闭/禁用时全部为 0，旧同步路径不受影响。

#### 7.12.3 #5 观测门禁

- goleak：冻结使用 `go.uber.org/goleak v1.3.0`（MIT；加入 NOTICE 与依赖评审），只在 `TestMain`/目标用例以 `VerifyNone` 使用，不全局 VerifyTestMain；统一忽略基线仅限 ants 空闲 worker 与既有 report worker 顶层函数，新增 Stop/Close/广播/重连/Pool Release 用例覆盖泄漏；失败时额外输出 goroutine pprof/heap 到 CI artifact。
- benchstat：CI 固定 `golang.org/x/perf/cmd/benchstat` 的**已校验固定伪版本**（首次接入 PR 锁定并写入 workflow 注释与文档，禁止 `@latest`；不修改仓库 go.mod）；基线产物固定 `testdata/bench/<go-version>-linux-amd64-<commit>.txt`（同 runner 同 Go 版本）；PR 仅对固定小基准集 `BenchmarkCheckHeartbeat10000/BenchmarkSpaceSendAll100/BenchmarkClientConnectSendData/BenchmarkPoolSubmit/BenchmarkMapRangeInto1000` 校验 `allocs/op` **任何增加即失败**；时间/统计显著性仅 nightly：`-count=6` + benchstat（α=0.05），热路径 geomean 回归 >10% 失败，allocs 同 PR 门禁；runner 固定 `ubuntu-latest` + go.mod Go 版本，阈值/命令写入文档。
- CI Job/时长冻结：`lint`(10m)、`test-race`(25m，count=1 shuffle+关键包 count=3)、`coverage`(20m，逐包100%)、`fuzz-smoke`(10m，root必须目标/2s)、`bench-smoke-pr`(15m，目标命中+allocs门禁)、`leak`(10m，goleak VerifyNone)、`faultinject`(15m，`ws_faultinject` 独立 Job 豁免100%覆盖率、不做跨构建合并)、`vulncheck`(10m，现有 govulncheck v1.1.4)；nightly cron 60m 跑 benchstat 时间门禁/fuzz 60s/goleak；pprof 仅失败生成 `artifacts/pprof/<job>/...`，保留 7 天。

#### 7.12.4 #6 配置命名/Stats

- `HeartbeatScanMode string` JSON `heartbeat_scan_mode`：`""`/`legacy` 默认、`shadow`、`index`；非法值 `ConfigErrorCodeHeartbeatScanMode=1038`；`HeartbeatScanShards int` JSON `heartbeat_scan_shards`：0->64，合法仅 2 的幂 1..256（1/2/4/8/16/32/64/128/256），非法 `ConfigErrorCodeHeartbeatScanShards=1039`；两字段无论模式均校验（shadow/index 才生效），构造快照不热切换（运行期变化按配置代次重建/预热规则）。
- ServerStats 追加只读字段/类型冻结：`HeartbeatScanMode string`、`HeartbeatScanShards int`、`HeartbeatIndexTracked int`、`HeartbeatIndexCompat int`、`HeartbeatIndexBuckets int`、`HeartbeatIndexDue uint64`、`HeartbeatIndexRearms uint64`、`HeartbeatIndexRebuilds uint64`、`HeartbeatIndexFallbacks uint64`、`HeartbeatIndexStale uint64`、`HeartbeatShadowChecks uint64`、`HeartbeatShadowMismatches uint64`、`HeartbeatIndexBlocked bool`、`HeartbeatShadowQualified bool`；既有 HeartbeatStats 字段语义不变，legacy/disabled 时索引相关计数为 0/`legacy`。

#### 7.12.5 #1/#2/#4 其余发布项

- #1 `WSConfig.SharedPayloadSingleCharge bool` JSON `shared_payload_single_charge` 默认 false、构造快照；ServerStats 追加 `BudgetMode string`（`logical`/`single_charge`）、`SharedFramesActive int`、`SharedFrameBytes int64`、`FrameBudgetReserves uint64`、`FrameBudgetReleases uint64`；`ClientStats` 既有 `BudgetAnomalies/ForceSettledEntries` 语义不变，不新增计费口径字段。
- #2 `StopLastErrorStage` 允许值冻结为 `precheck`/`heartbeat`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`/`clearSpaces`/`drainCallbacks`（成功为空；阶段 0 已实施的既有 stage 名称保持兼容，新增 heartbeat/clearSpaces/drainCallbacks 仅阶段 1+ 产生）；内部 `closeOutcome` 字段冻结为 `resourceDone`/`closeDone`/`baseErr`/`callbackErr`/`panicErr`/`errOnce`（不导出）；`StopNotifyMode=async` 回滚：配置重载回到 `sync` 只影响后续 Stop attempt/新 Client，已准入的 `closingEntry` 仍由现有 notifier 完成并释放槽位、不取消已提交终态、不丢错误；活动 Stop 使用旧快照收敛，sync 模式不创建 worker/队列/槽位。
- #4 历史冻结契约（2026-12-20）：`Server.SetTask` 保留现有无返回值低层 setter，不新增 `SubmitTask/RunTask`；文档冻结为“仅允许在 Start/首次任务提交/Stop 前设置，运行期换池不支持”，`taskReleaseOnce` 仍首次绑定释放池；推荐 `GetTask().SubmitGuarded`；旧 `GetTask().Submit`/`SubmitContext`/`Run` 的既有任务内 Stop 限制与 `StopTimeout` 行为不变。（**当前状态（2026-12-24）**：`SubmitTask/RunTask` 与仅 Created 可用的 `SetTaskChecked` 已实现，B17a 多代租约/`TaskContextPool`/旧池恰好一次释放已完成；B21b 已移除旧 Pool API 与运行期 `SetTask`（V2-12）。）

### 7.13 本轮子代理实施状态（2026-12-20，已提交于 `a1ca29e`）

- **#1 共享帧单次计费（已实施）**：`WSConfig.SharedPayloadSingleCharge`、`frameBudget` 状态机/claim 位图/强关结算、空间广播资格预判整场回退、ServerStats 预算字段与测试/基准；默认 logical 路径保持不变。
- **#3 Connect Phase 2（已实施）**：`SendQueueConfig` 新字段与校验错误码、Wait 有界 FIFO/拒绝/取消/关闭、`SendContext*`（含 ReconnectClient 透传）、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、`SendQueueStats()`、测试/基准。
- **#5 观测门禁与测试治理（已实施）**：`internal/faultpoint`（正常空实现/`ws_faultinject` 构建，生产热路径已接入状态迁移/入队前后/预算/关闭/worker 唤醒/队列满 hook，`faultpoint_hooks_test.go`/`internal/pkg/pool/faultinject_test.go`/`connect/faultinject_test.go` 覆盖）、`internal/goleakutil`（goleak v1.3.0 `VerifyNone`/失败 pprof）、CI 8 Job 拆分、`nightly.yml`（benchstat 固定伪版本/时间门禁/fuzz/goleak/pprof）、`testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 基线（Go1.25.0 实测）、`round8_contract_test` 扩展 pool/connect 契约。
- **#2 Stop 阶段 1/2（已实施）**：`StopNotifyMode/Workers/QueueSize/ErrorQueueSize/TimeoutSeconds`、`closeOutcome`、终端槽预准入、固定 notifier/错误队列、两阶段等待/`ErrStopCallbacksPending`、Stop 阶段持久化/`drainCallbacks` 前置 `clearSpaces`、`StopAdaptiveConcurrency`/clamp 并发；默认 sync 行为不变。
- **#6 心跳分桶时间轮索引（已实施）**：`HeartbeatScanMode/HeartbeatScanShards`、单调投影/固定 monoOrigin、分桶时间轮/shadow/index、compat 通道、健康检查/fallback 校准/预热状态机与 Stats。
- **#7a 空间无认证异步广播（已实施）**：6 个 `SpaceBroadcast*` 配置、`SendAllSpace*Async`/`BroadcastTask`/`BroadcastResult`、有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（同收件人跨广播保序）、Delete/Stop/Close 生命周期、16 个 `SpaceBroadcast*` Stats；`RecheckAuthOnSend && SpaceAuth != nil` 路径由 #7b 执行器处理。
- **#7b 空间有界认证执行器（已实施）**：`SpaceBroadcastAuthWorkers`/`SpaceBroadcastAuthTimeoutSeconds`（配置校验码 1036/1037）、每 Space 原子 `policyVersion`（`SetSpaceAuth` 递增）与任务绑定 `(authFunc, policyVersion)`、独立有界槽位（只在真实回调返回后释放、残留≤槽位数）、超时/panic/拒绝 fail-closed、槽位耗尽 `ErrSpaceBroadcastAuthCapacity`、无细粒度 sequence gate；同 Space 同一收件人跨广播 FIFO 由每 Space 整任务串行（`coord.active`/`pending`）与分片 FIFO 保证，任务级 `pendingAuth` 仅计数收敛、`BroadcastTask.Wait` 同 goroutine 重入返回 `ErrWouldBlock`、挂死回调不阻塞 worker/Stop 收敛、Auth* Stats 与 `space_async_auth_test.go` 覆盖。
- **验证记录**：全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 语句覆盖率（`test` 包无 statements 按 CI 规则存在 Test 函数）、`go vet ./...`、`gofmt -l .`、`git diff --check` 均通过。
- **已实施（2026-12-22 修订）**：Map/Pool opt-in 分片（`ws.NewShardedMap`/`ws.Map.ShardCount`、`internal/pkg/pool.ShardedPool`）、`internal/clientstate.ReportQueue` 抽取（Phase 1a），均保持默认路径不变。
- **历史时点状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成；关闭/更新见顶部 2026-12-29/31 注记）**：§7.13 原“历史时点仍未实施/冻结”项均已收尾：`SubmitTask/RunTask`/`SetTaskChecked`、traceparent/Prometheus/logsample、`internal/lograte`、`prometheus.Histogram`、Map/Pool opt-in 分片与 `server_clients_shards` 试点、`MapBuffer`、全路径所有权发送/`FramePool` 已实施；v2 破坏性变更（SpaceManager 根包接入、公共字段/锁私有化、live Map 收紧、`ServerMutex` 拆锁、协议 v2 默认 `auto` 优先 v2、畸形帧 `strict` 默认、gin/Kratos 依赖移除、旧 Pool API/`SetTask` 移除、RemoteAddr/Endpoint 规范化）与 P7 默认化证据（B22/`defaultization_evidence.md`）已完成；`Map.Range` 默认内部缓冲复用、公开 `MapBuffer` 仍 opt-in；其余 opt-in 保持关闭；每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界；connect 重连退避 clock 已接入；待办/发布流程项（不限于范围外四项）：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff。
