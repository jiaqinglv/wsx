# 性能优化分析报告

> **2026-12-29 目标修订**：原 P1-2 10k≤20ms/20k≤100ms 目标判定不合理并撤销，改按 N100 4 核基线设置内部验收目标（[`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §4）；下方 2026-12-27 快照保留历史时点记录。

> **历史时点快照（2026-12-27，HEAD `c14d6bf` + 专项 profile/限速爬坡未提交改动；历史代码基线 `572fdbd`，B16–B23 已完成；以下“仍未实施/未闭环”为当时记录）**：Round 2 B16–B23 已全部实现并提交推送；lockgraph `-check` OK（当时 100 节点 / 56 边 / 157 未解析，历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。当前完成对照：OutboxQueue 单一 owner/Phase 2b/registry/lockgraph/owner 抽取/`ServerMutex` 拆锁；callbackcontrol；lograte/logsample/trace/Prometheus Histogram；shadow 证据/Pool 锁采样/TLS reload+mTLS-SNI 矩阵；SpaceManager 单一数据源/字段锁私有化/live Map 收紧/connect 私有化；协议 v2 默认 `auto` 优先 v2、畸形帧 `strict` 默认、unauth policy 默认 1045、RemoteAddr/Endpoint 规范化、gin/Kratos 根包移除、旧 Pool API/`SetTask` 移除；`Map.Range` 默认内部缓冲复用（公开 `MapBuffer` 仍 opt-in）、其余 opt-in 保持关闭；NOTICE 定稿。2026-12-27 已完成独立进程 10k/20k/50k 复测（含性能配置 50k 上限评估通过）、P1-1 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证）与 `loadtest -dial-rate`、P1-2 广播观测/opt-in 批处理与批处理基准、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，`profiles/MANIFEST.txt` 2026-12-27 段）、P2-1 nightly smoke 门禁与 P2-2 本地评估（`Server.Task`/`LegacySelfCallDetection` 已评估无需代码改动）。**仍未实施/未闭环**：P1-2 原始尾延迟目标（10k p99≤20ms、20k≤100ms 实测约 116ms/195ms；batchSize 基准无稳定收益，默认保持 1）与默认扇出隔离/架构级取舍评审、迁移说明/回滚演练复核与正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式 release signoff（缺 `release_signoff_v2.0.0.md`）；范围外四项不变。**2026-12-29/31 更新**：原 P1-2 20ms/100ms 目标已撤销并改按 N100 4 核基线（`slo_decision_2026-12-29.md` §4）；`ubuntu-latest` 正式基线已由 run `52446986163` 生成（Nightly `52459486644` success）；已有 `release_signoff_v2.1.0.md`；`Map.Range` 回滚演练与迁移复核完成；本地 30m/1h 50k loopback soak 已 PASS；pool16 50k 与 16 组慢消费者矩阵 PASS，5–10% 大消息慢消费者已评估且模板收紧；`release.yml` 实跑 run `52514471246` 5/5 success；范围外四项按 `scope_boundaries.md` 关闭。**仍待外部**：独立 driver/真实网络/目标硬件签核、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审、生产灰度/外部部署。
> **历史时点说明**：本文原编写/基准快照为 `a62472f`→`920be12`（2026-12-20/22 历史基线），以下各节“实施状态（2026-12-20）”与基准表保留历史记录；当前进展与未决项以本状态块、[`remaining_plans_status.md`](remaining_plans_status.md) 与 [`../design/remaining_batches_blockers.md`](../design/remaining_batches_blockers.md) 为准。

- 日期：2026-12-20（含实施状态更新；2026-12-24 当前状态同步）
- 历史代码快照：`HEAD = 920be12`（2026-12-22 历史基线；**当前基线 `572fdbd`（2026-12-24，B16–B23 已完成）**；报告编写时为 `a62472f`，后续依次提交 `23b1ca8`/`a62472f`/`a1ca29e`/`920be12`）；首期安全加固已提交（`23b1ca8`）、字段私有化与访问器已提交（`a62472f`）；当时代码包含**第二批实现**（Space 同步广播统一校验/结构化错误、Pool TaskGuard/checked API、Connect opt-in `SendQueue` Phase 1 Reject）、**第一批低风险实施**（Gate 0 `internal/clock`/`round8_contract_test.go`、connect 前置修复/有界错误通知/关闭硬化、Pool `IsTaskContext`、`Server.Stop` guarded ctx 自调用检测、Stop 阶段 0 指标/closingEntry）及 **Batch 3 实施**（#1 共享帧单次计费、#2 Stop 阶段 1/2、#3 Connect Phase 2、#5 faultpoint（含热路径 hook）/goleak/benchstat/nightly/CI、#6 心跳分桶时间轮索引、#7a 异步广播、#7b 有界认证执行器，均已提交）。当前代码另含 B8–B23 收尾项（见顶部状态块），最终以提交内容为准；安全方案见 [`docs/performance/performance_optimization_safety_plan.md`](performance_optimization_safety_plan.md)。本报告收录的性能优化包括：根包回调 GID 快路径与分片回调 goroutine 集合、心跳原子 `lastSeenNano`/快照复用、全局预算快路径与安全硬化、`StopClientConcurrency`/Stats、`Map` `RangeInto`/`SnapshotInto`（导出 `MapEntry`/`CompareAndDelete`）、空间广播多槽快照复用/错误上限/统一锁域校验/结构化错误、connect Stop 并发/索引/心跳帧/通知有界队列优化/opt-in 异步发送/有界错误通知与关闭硬化、pool O(1) 等待队列移除/条件广播/一次性等待/TaskGuard 与 checked API/`IsTaskContext` 等
- 分析方式：静态热路径审查 + 现有基准 + 微基准；优化前数据来自本报告原始基线，优化后数据来自本次各专项代理报告（N100 上复测趋势一致）
- 环境：Linux amd64，Intel N100（4 逻辑 CPU），Go 1.27.5
- 说明：本报告前半部分保留优化前分析与方案作为背景；**已实施项、实际前后基准数据与剩余限制以本节“实施状态（2026-12-20）”为准**。所有数据为微基准，不代表真实网络端到端性能

## 1. 结论摘要

以下为**优化前**基线结论（已实施/未实施状态见下节）：

当前主要性能瓶颈不在消息编解码微操作，而在：

1. **每个用户回调的 goroutine ID 获取**：`currentGoroutineID()` 使用 `runtime.Stack`，单次约 **3.5µs / 64B / 1 alloc**；它被放到了每条消息的回调包装热路径，可能成为高 QPS 下的主要 CPU/分配开销。
2. **心跳全表扫描与清理**：10,000 连接单次 `CheckHeartbeat` 约 **2.7–3.1ms / 327KB alloc**；每秒一次心跳会持续扫描全表并在客户端锁/全局 ServerMutex 上竞争，且每 tick 还执行 `cleanupClosedClients` 全表清理。
3. **空间广播 O(n) 串行 + 重复锁/快照**：`Map.Range` 1000 项约 **21–23µs / 16KB alloc**；广播每成员重复成员复核、客户端锁与错误分配，房间越大延迟线性增长。
4. **关闭/停机固定并发与串行成本**：`Stop` 关闭并发固定 16、单客户端关闭可等待排空/OnClosed，万级连接关闭耗时不可控；心跳超时关闭已改异步，但 Stop 仍有固定预算问题。
5. **排队/预算/拷贝**：全局排队预算关闭时仍执行原子记账；广播共享 payload 按收件人数重复计费；单播/入队仍有额外分配；Pool handoff 每次约 **2.4µs / 11 alloc**。

优先优化顺序建议：**先移除回调热路径 runtime.Stack → 心跳原子时间戳/分片扫描 → 空间广播分发与快照 → 队列预算/共享 payload 计费 → Stop/连接关闭并发**。初步估算：完成后消息回调 CPU 可显著下降，10k 心跳扫描 CPU/分配数量级下降，广播大房间的 P99 延迟和 GC 压力可明显降低。

## 实施状态（2026-12-20）

> 状态口径：**已实施** = 已落地并有基准/测试验证；**部分实施** = 落地了低风险路径优化或指标，但原方案中的结构性能力未做；**未实施** = 仍为后续项。保留原分析章节编号，便于对照原始方案。

### 已实施

1. **根包回调 goroutine ID 快路径**：长期 goroutine（读协程、写协程、心跳、onAuth 子协程等）通过内部 `callbackScope` 缓存 goroutine ID，消息/控制帧/错误/关闭回调走 `*WithGID` 路径，不再每回调 `runtime.Stack`；`nil` scope/通用 wrapper 保留实时解析兜底。`goroutineSet` 已按 goroutine ID 分为 64 个分片锁降低高并发回调登记竞争，仍保留嵌套计数与 `ErrStopFromCallback`/`ErrCloseInProgress` 重入语义（分片不改变集合语义）。
2. **心跳原子 `lastSeenNano` + 快照复用 + 按需清理**：`Client` 新增内部 `lastSeenNano atomic.Int64`（无公开 API），读取循环/更新心跳/Ping/Pong 时原子写入；`CheckHeartbeat` 用 `Map.RangeInto` 复用 `heartbeatBuf`；仅发现 nil/CLOSED/超时条目时才调用 `cleanupClosedClients`；首期安全加固新增 `CheckHeartbeat` 单飞（`heartbeatScanMu`）、每次扫描单一 `now`、owner 校验/指针身份 `CompareAndDelete` 定向清理与仅在 CAS 成功时计数；新增 `ServerStats.HeartbeatScans`/`HeartbeatTimeouts`/`HeartbeatScanNanos`/`HeartbeatCloseDispatch`；Batch 3 #6 已实现 opt-in `heartbeat_scan_mode=legacy/shadow/index` 分桶时间轮索引（默认 `legacy` 仍为 O(n) 全表扫描，`internal/clock` 已注入心跳写/读路径，fallback 粘滞/校准/预热状态机与 Stats 见 `next_batch_plan.md` §7.10.4/§7.10.5/§7.13）。高连接数下 O(n) 扫描 CPU 属于预期/正常现象，连接规模由已有 `WSConfig.MaxConnections`（JSON `max_connections`，默认 10000）限制。
3. **全局排队预算快路径**：`MaxTotalQueuedBytes <= 0` 时预留/释放不执行全局原子操作；启用预算时正常释放走 `atomic.Add(-size)`，仅钳制边界（`cur <= size` 或并发越界）走 CAS；本连接 `queuedBytes` 释放同样走正常 Add/边界 CAS。慢消费者既有字段（`DroppedMessageCount`/`ConsecutiveDroppedCount`/`DroppedErrorCount` 等）与语义不变。
4. **Stop 并发可配与指标**：`Server.StopClientConcurrency`（`<=0` 使用默认 16）替代固定常量，`closeClientsDetailed` 按配置有界并发；`ServerStats` 新增 `StopCloseDurationNanos`/`StopDurationNanos`/`StopRemainingClients`。第一批低风险进一步实现阶段 0：新增 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`、私有 `closingEntry`（queued/running/done/startedAt，worker 退出后删除）及 `ClosingClientsRunning`/`ClosingClientsQueued`；`Stop(ctx)` 在状态机前用当前 `GetTask().IsTaskContext(ctx)` 检测活跃 guarded 任务 ctx，命中返回 `internal/pkg/pool.ErrReleaseFromTask`（不置 stopping/不关闭 stopCh/不启动 goroutine/不累计指标/不聚合）；默认 Stop/Close 行为（sync）不变；Batch 3 #2 已实现 opt-in `StopNotifyMode=async`/`closeOutcome`/终端槽预准入/两阶段等待/`StopAdaptiveConcurrency` 与 `drainCallbacks`（默认 sync 边界保持，见 `next_batch_plan.md` §7.10.2/§7.10.3/§7.13）。
5. **`ws.Map` 快照与安全 API**：公开 `SnapshotInto(buf []MapEntry[K,V])` / `RangeInto(buf []MapEntry[K,V], fn)`，锁内复制快照后于锁外回调，回调允许重入访问/修改 Map；`MapEntry[K,V]{Key,Value}` 已导出（包内保留 `mapEntry` 别名），返回值保留可复用容量。复用前清理 `buf[:len(buf)]` 可见旧元素以避免残留引用，调用方需原样传回上次返回切片（不要截断/改 len）；nil Map 同样清理后返回空切片，不隐式清整个 cap。新增 `CompareAndDelete(key, expected) bool`（动态类型相同、可比较且值相等才删除，不可比较返回 false、不 panic、不调用回调，nil 安全）。`Map.Range` 默认路径自 B22 起内部通过所属 Map 的 `sync.Pool` 有界复用快照缓冲（公开 API/并发语义不变、可独立回滚，见 `p6_profiling.md` §9）；公开 `MapBuffer` 仍为 opt-in API；Map 默认单分片，并提供 opt-in `NewShardedMap`（内部表默认仍单分片，`Server.clients` 可用 `server_clients_shards` opt-in 试点）。
6. **空间广播快照复用/发送前复核/错误上限**：`Space` 复用成员快照缓冲（每空间最多缓存 4 个槽位，归还时清零完整 `cap`，单缓冲容量超过 `maxMemberBufCap=16384` 时清理后丢弃，避免长期保留客户端指针或超大数组），广播合并关闭/认证/成员关系复核；发送前在客户端锁内按成员版本复核（退出/重加入/空间删除则静默跳过）；`snapshotMembersInto` 在空间锁内本地捕获 `Clients` 后经 Map 包内快照 helper 遍历，不再直接访问 Map 内部锁/字段，空间/客户端/服务端成员表字段已私有化（对外经 `Space.GetClients()`/`Client.GetSpaces()`/`Server.GetSpaces()` 访问内部并发安全 *Map 指针），关键路径在 owner 锁下本地捕获 Map 指针消除 TOCTOU；`maxBroadcastErrorSamples = 64`，单次超过 64 条逐收件人错误时返回“前 64 条样本 + 1 条汇总错误 `space broadcast: N more recipient errors omitted`”（若空间发送中被删除，末尾再追加 `ErrSpaceDeleted`）。第二批补齐同步广播统一校验/结构化错误：无 `RecheckAuthOnSend` 时单次锁域合并状态/成员/预算/入队并精确复核 token/指针/deleted（新增已持锁 helper `isCurrentMemberSpaceLocked`），有回调时保持锁外回调+最终精确复核；`sendCh==nil` 锁外写、慢消费者上报锁外；无新增配置开关/旧路径开关（旧同步发送辅助 wrapper 已清理）；逐收件人与单播收件人错误包装为 `*BroadcastRecipientError`（类别基于哨兵/文本启发式，存在误分类限制；汇总/删除错误不包装）。旧同步默认共享 payload 只复制一次且本地/全局排队预算仍按逻辑收件人计费；Batch 3 已实现 opt-in `SharedPayloadSingleCharge`/`frameBudget` 单次计费、opt-in 异步广播（7a）与有界认证执行器（7b）（默认关闭，见 `next_batch_plan.md` §7.10.1/§7.12.2/§7.13）。
7. **connect 优化**：`WebSocketClientServer.CloseConcurrency`（`<=0` 默认 16）有界并发关闭；`clientIdx` 指针索引实现 O(1) 定位 + swap-remove（删除后 `Clients` 顺序不保证，外部直接修改公开切片时会惰性重建索引）；关闭 worker 以 goroutine ID 集合登记；心跳帧预计算为只读共享帧（协议仍 `HEARTBEAT` + 单字节 `{20}`）；`SendData`/`SendAuthData` 直接构造帧减少分配；`ReconnectClient` 普通通知使用固定 256 ring O(1) 出队/淘汰并计入 `DroppedNotifyCount()`，终态通知（`OnClose`/`OnReconnectFailed`）使用独立有界队列 `ReconnectConfig.TerminalNotifyQueueSize`（默认 64，合法 1..4096，非法配置返回 `ErrConfigInvalid`），每会话建连/创建前预留槽位、不合并不同会话 `OnClose`，槽满在锁外背压等待或返回 `ErrReconnectNotifyFull`，`Start` 槽位耗尽返回该错误、重连循环等待不消耗重试预算，`CloseContext` 可返回聚合错误，新增 `TerminalNotifyBackpressureCount()`，停止先排空且 `notifyDone` once，通知/失败/停止日志均移出 `c.mu`/`notifyMu`。第二批新增 opt-in `ClientConfig.SendQueue` 有界异步发送队列（默认关闭保持同步写；预分配 ring、单写 worker 在 `Start` 启动、AUTH 队首屏障、心跳单 pending 插入不占容量/预算、`Ping/Pong` 保持 `WriteControl`、写错致命关闭清队列并上报、关闭排空受 `CloseDrainTimeout`/ctx 约束、每重连会话独立队列；Phase 1 Reject 模式（后续 Batch 3 #3 已补齐 Phase 2 Wait/背压等待/`OnAsyncSendError`/`SendQueueStats`，见 `next_batch_plan.md` §7.13/§22；默认仍 Reject/同步）外部直持 `SendMutex`/直写 `Conn` 不兼容）。第一批低风险完成 connect 前置修复：`Start`/`beginClose`/异步关闭路径的 ctx 方法移出锁内；异步错误改为每会话唯一懒启动有界 16 槽环形通知队列（队列满淘汰最旧、记录日志/公开 `AsyncErrorDroppedCount()`，不阻塞发送 worker/`Close`/`closeDone`，错误仍经 `OnError`/Close 结果/`closeReason` 可见，公开 `AsyncErrorDroppedCount()` 可查询）；`asyncCloseSession` 有界等待 worker 退出（排空受 `CloseDrainTimeout`/ctx 约束，强制关闭后 50–250ms 宽限；宽限内未退出则由唯一收尾协程等待 worker 真正退出后完成 `finishClose`/`closeDone`，重试等待 `closeDone` 收敛）；新增 async send/close/error-notify benchmark；同步模式行为不变；Batch 3 #3 已补齐 Phase 2（`FullPolicy=wait` 有界 FIFO 等待、`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、`SendQueueStats()`），默认仍 Reject/同步。
8. **pool 等待队列与安全唤醒**：任务闭包包装使用 `taskWrapper` + `sync.Pool`，`notifyGen` 为 `atomic.Uint64`；准入/重试等待队列为侵入式双向链表 FIFO，任意等待者 ctx 取消/移除 O(1)。**首期安全加固已取消 waiter/channel/timer 的 free-list 复用**：每次等待创建全新一次性 waiter/channel，使用 `stateCh` 条件广播（关闭/`Tune`/active 归零时锁内 close 并替换新 channel，O(1) 唤醒全部相关等待者），移除 drain 等待队列，`ctx.Done()/Err()` 仅在锁外调用，`taskWrapper` defer 先释放名额再隔离日志/任务 panic。`Stats` 字段与公开 API/错误语义不变；默认 `Pool` 仍为单池锁，另提供 opt-in `internal/pkg/pool.ShardedPool`（未接入 Server）。安全取舍：一次性等待对象使等待路径分配/延迟较第五轮复用方案上升（不再复用旧复用基准数字表示当前实现）。第二批新增 opt-in `SubmitGuarded`/`RunGuarded` + `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext` 与 `ErrReleaseFromTask`/`ErrTuneFromTask`（任务令牌池指针+原子 id+active，任务内自调用立即返回错误不死锁；跨池/逃逸 ctx 按外部调用；旧 API 限制不变、不新增 Stats）。第一批低风险新增纯查询 `(*Pool).IsTaskContext(ctx context.Context) bool`（nil/普通外部/跨池/结束/panic/取消跳过/提交失败 ctx 为 false；派生 ctx 保留父令牌、任务活跃期间含子协程返回 true；不改变状态、不关闭/等待池、不启动 goroutine、锁外调用 `ctx.Value`），并在 `Server.Stop(ctx)` 状态机前接入收敛版检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不启动 goroutine/不计数；旧 `Submit`/`SubmitContext`/`Run` 无令牌，任务内 Stop 仍依赖 `StopTimeout`；`SubmitTask/RunTask`/`SetTaskChecked` 已实现，B17a 多代池租约/`TaskContextPool`/旧池恰好一次释放已完成，B21b 旧 Pool API 与运行期 `SetTask` 已移除（V2-12），`LegacySelfCallDetection` 仅为 Deprecated 兼容字段）。
9. **Gate 0 时钟与契约测试**：新增 `internal/clock` 最小实例时钟包（`Clock`/`Timer`/`Real`/`Default`/`Or`/`Fake`/`NewFake`/`Advance`；无包级可变时钟，显式实例注入，`Fake` 并发安全、时间仅在 `Advance` 前进、按 deadline/seq 触发 timer，`Advance` 负值 panic；已注入心跳索引写/读路径、Pool 重试 timer 与 connect 重连退避/稳定期，其余真实 I/O/context 时间保持系统时间）。新增根包 `round8_contract_test.go` 反射校验 `WSConfig`、`ServerStats`/`ClientStats`、`connect.SendQueueConfig`/`SendQueueStats` 与 `pool.Stats` 契约。Batch 3 #5 已实施 `internal/faultpoint`（正常空实现、`ws_faultinject` 构建与生产热路径 hook）、`internal/goleakutil`（goleak v1.3.0 VerifyNone/pprof）、CI 8 Job 拆分、nightly benchstat/pprof 与 `testdata/bench` 固定基线。

### 实际前后基准数据（N100，微基准；第五轮优化前后基线，首期安全加固前；当前代码最新 smoke 基线见 `docs/performance/performance_optimization_next_batch_plan.md` §1.1）

> 说明：下表及复测说明为第五轮性能优化阶段的实测基线，用于保留前后对照；**2026-12-20 首期安全加固后未重新采集基准数值**。安全加固对 Map 快照清理/`MapEntry`、预算归属/在途结算、connect 终态有界槽与 Pool 一次性 waiter/channel 等路径有改动，尤其 Pool 分配/延迟相较复用方案上升，下表 Pool 的低分配数字不再代表当前实现；Map `RangeInto` 也未宣称当前仍为 0 alloc 或固定数值。CI benchmark smoke 仅校验预期基准目标在输出中逐个命中，不把旧数值作为当前契约。

| 基准/路径 | 优化前 | 优化后 | 说明 |
|-----------|--------|--------|------|
| 回调 dispatch（`BenchmarkCallbackDispatch`） | 5.4–6.6 µs/op，`runtime.Stack` 每回调 | **60–65 ns/op，0 alloc** | 缓存 goroutine ID；仍保留 `goroutineSet` 分片锁/登记 |
| 心跳 10k（`BenchmarkCheckHeartbeat10000`） | 2.7–2.85 ms/op，327 KB/op | **1.95–2.16 ms/op，819 B/op，0 alloc** | 原子 `lastSeenNano` + `RangeInto` 复用缓冲；仍 O(n) 全表扫描 |
| Map 1000（`BenchmarkMapRange1000` → `BenchmarkMapRangeInto1000`） | 21–23 µs/op，16 KB/op（1 alloc） | **~13.8–14.1 µs/op，8 B/op，0 alloc（第五轮基线，首期安全加固前）** | `RangeInto` 复用切片；`Map.Range` 当时仍全量快照分配（B22 起默认内部有界缓冲复用，见 `p6_profiling.md` §9）；首期加固增加导出 `MapEntry`/旧元素清理，未重测不宣称新数值 |
| 空间广播（`BenchmarkSpaceSendAll100/1000/10000`，关闭成员跳过路径） | 无优化前基准（同步快照+逐成员复核） | **~4 µs / 44 µs / 0.86 ms；16 B/op** | 成员快照复用 + 合并复核；16B 为单次共享 payload 拷贝；仍同步 O(n) |
| Pool Submit（`BenchmarkPoolSubmit`） | ~780 ns/op，4 alloc/op | **~664–711 ns/op，1 alloc/op（第五轮复用基线，已非当前实现）** | 第五轮为 waiter/timer/wrapper 复用；首期安全加固改为一次性 waiter/channel 后分配/延迟上升，默认单池锁；opt-in ShardedPool 独立提供 |
| Pool SlotHandoff（`BenchmarkPoolSlotHandoffWake`） | 11 alloc/op | **6 alloc/op（第五轮复用基线，已非当前实现）** | 首期安全加固不复用 waiter/channel/timer，当前未重测 |
| connect SendData（`BenchmarkClientConnectSendData`） | 11 alloc/op | **8 alloc/op** | 直接构造帧；默认仍同步写（第二批 opt-in 异步队列未重测） |
| connect SendBytes（`BenchmarkClientConnectSendBytes`） | 3 alloc/op | **2 alloc/op** | 分配减少；协议/同步写语义不变 |
| connect 通知 drain（`BenchmarkReconnectNotifyDrain`） | 5 alloc/op | **3 alloc/op（第五轮基线，首期安全加固前）** | 第五轮为按值出队 + 队列容量复用；首期安全加固改为普通通知 256 ring + 终态独立有界队列，未重测 |
| connect Stop（`BenchmarkWebSocketClientServerStop`） | 串行关闭 + `removeClient` 线性平移 | 有界并发（默认 16）+ `clientIdx` O(1) 定位/swap-remove | 该基准包含每轮重建客户端与 goroutine 调度噪声，时间波动大，**不承诺固定加速比**；顺序不保证 |

> 复测说明：上表为第五轮优化阶段在 N100 上的微基准结果（绝对数字受调度/GC 抖动影响），仅用于历史微基准对比，不代表生产网络端到端性能；首期安全加固未重新采集数值，当前口径以 `docs/performance/performance_optimization_safety_plan.md` 的实现说明与限制为准。

### 部分实施 / 未实施与剩余限制（未夸大）

- **心跳**：默认 `legacy` 仍为 O(n) 全表扫描（每 tick `RangeInto` + 每客户端 `RWMutex` 读取）；Batch 3 #6 已提供 opt-in `shadow`/`index` 分桶时间轮索引（默认 legacy、先 shadow 比对零差异后 index；分片轮转仅备选；健康检查/fallback 粘滞/校准/预热状态机与 Stats 已实现，见 `next_batch_plan.md` §7.10.4/§7.10.5/§7.13），无 `index` 默认化；首期安全加固的 `CheckHeartbeat` 单飞/单一 `now`/owner 校验/`CompareAndDelete` 清理保持。高连接数下 O(n) 心跳扫描 CPU 属于预期/正常现象；`WSConfig.MaxConnections`（JSON `max_connections`，默认 10000）继续限制连接数/资源上限。
- **回调**：不再每回调 `runtime.Stack`，每次回调仍需对所在分片加锁并做 map 计数登记/注销（64 分片已显著降低并发竞争，但同分片高频回调仍有锁/map 开销）；已新增 `Server.ActiveCallbacks()` 无锁活跃计数观测（B12），但未替换 GID 精确判定/作用域 token 方案（`CallbackContext` 已提供回调作用域令牌首切片）。
- **空间广播**：旧同步广播仍为调用方 goroutine O(n) 遍历与逐成员入队且默认按逻辑收件人计费；已实现同步统一锁域校验与收件人结构化错误（`*BroadcastRecipientError`，类别启发式限制）；Batch 3 已实现 opt-in 共享帧单次计费（#1 `SharedPayloadSingleCharge`/`frameBudget`）、opt-in 异步广播（#7a 有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（同收件人跨广播保序；无细粒度 sequence gate）、BroadcastTask/Result、Delete/Stop/Close 生命周期、16 Stats）与有界认证执行器（#7b 固定槽位/超时 fail-closed/策略版本/`ErrSpaceBroadcastAuthCapacity`/`ErrWouldBlock`/Auth* Stats），默认关闭旧同步路径不变。成员快照缓冲每空间最多 4 槽、归还清零完整 cap、单缓冲容量上限 `maxMemberBufCap=16384`（超限清理丢弃）。
- **Stop**：`StopClientConcurrency` 可配（默认 16）并有阶段耗时/失败阶段/尝试次数/`closingEntry` 与 `Stop` guarded task ctx 前置检测；Batch 3 #2 已实现 opt-in `StopNotifyMode=async`/`StopNotifyWorkers/QueueSize/ErrorQueueSize/TimeoutSeconds`、`closeOutcome` 资源/回调拆分、终端槽预准入、两阶段等待/`ErrStopCallbacksPending`、错误队列、`drainCallbacks` 前置 `clearSpaces`、阶段持久化与 `StopAdaptiveConcurrency`（`clamp(GOMAXPROCS*4,16,64)`，显式 `StopClientConcurrency>0` 优先），默认 sync 的同步 `OnClosed` 边界不变；用户回调必须非阻塞/快速返回，回调内阻塞/耗时由使用方负责保证，框架不承诺强制终止。
- **Map**：默认单锁/单分片，已提供 opt-in `NewShardedMap`（`ws.Map.ShardCount()`，默认 `NewMap`/内部表仍单分片，`Server.clients` 可用 `server_clients_shards` opt-in 试点）；`Map.Range` 默认路径自 B22 起内部有界复用快照缓冲（容量上限 16384、可独立回滚），公开 API/行为/并发语义不变；`SnapshotInto`/`RangeInto` 已使用导出 `MapEntry` 并清理 `buf[:len(buf)]`，调用方需原样传回上次返回切片；`CompareAndDelete` 为值比较且对不可比较动态值返回 false（无回调）；公开 `ws.MapBuffer`/`NewMapBuffer` 为 opt-in 池化接口，默认不启用分片。
- **发送帧/拷贝**：已按 `docs/design/unfrozen_plans_replan.md` P6-2 实现 opt-in `internal/framepool`/`PayloadLease`/公开 `ws.FramePool` 与 Client/Space/Server/connect 同步与异步全路径所有权发送 API（B12/B14），默认路径仍保持安全拷贝、不默认池化；connect 默认仍为同步写（`WriteTimeout` 约束），已提供 opt-in `SendQueue` 异步发送队列（默认关闭；预分配 ring + 单写 worker，并使用 `asyncFrame.lease` 释放契约）；Phase 2 已补齐有界 FIFO 等待/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、公开 `SendQueueStats()` 与有界关闭/强制关闭宽限/延迟收尾（`closeDone` 晚于 worker 退出，重试收敛）。
- **Pool**：等待队列任意移除已为 O(1)；首期安全加固改为每次等待全新一次性 waiter/channel（不复用 waiter/channel/timer）、`stateCh` 条件广播（关闭/`Tune`/active 归零 O(1) 唤醒，移除 drain 队列）、`ctx.Done()/Err()` 锁外调用、先释放名额再隔离 panic/日志。默认仍为单池互斥锁；opt-in `ShardedPool` 独立提供且未接入 Server；第二批提供 opt-in `SubmitGuarded`/`RunGuarded` 与 `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`（任务内自调用返回 `ErrReleaseFromTask`/`ErrTuneFromTask`，令牌含池指针+原子 id+active，任务开始才激活、结束/panic 清理，跨池/逃逸 ctx 按普通调用，子协程继承 token 属逃逸风险）；第一批新增纯查询 `IsTaskContext(ctx)` 并接入 `Server.Stop` 状态机前检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不启动 goroutine/不计数）；旧 `Release`/`ReleaseTimeout`/`Tune` 与旧 `Submit/SubmitContext/Run` 已按 V2-12/B21b 移除（`LegacySelfCallDetection` 仅为 Deprecated 兼容字段、默认 false 无行为影响）；`Server.SubmitTask/RunTask`/`SetTaskChecked` 已实现，B17a 多代任务池租约/旧池恰好一次释放/`TaskContextPool` 已完成，B21b `SetTask` 运行期换池已移除；`Options.ExtendedMetrics` 与 `Options.LockSampleEnabled` 提供 opt-in 扩展/锁采样指标；一次性等待对象使等待路径分配/延迟较此前复用方案上升（安全取舍）。
- **可观测性**：已提供最小 Health API（`ServerHealth`/`Health()`/`HealthHandler()`，GET/HEAD 200/503、其他 405，不自动注册路由）、`internal/traceparent` 入站/出站解析传播、`prometheus` 独立导出包（Server/Client Stats 与独立 `Histogram`）与 `internal/logsample` 采样 handler；B18b 已完成 root/connect `LogSample*` 单次包装/关键日志 `KeepAttr`/trace 属性、`internal/lograte` 统一限频迁移（默认关闭零包装，现有导出文本不变）；日志量/生产观察仍属发布流程项；已新增 `Stop`/心跳/广播/预算/connect/广播异步 Stats（Stop 阶段 0/1/2、`HeartbeatScanMode`/index/shadow、`BudgetMode`/`FrameBudget*`、16 个 `SpaceBroadcast*` + Auth*、`SendQueueStats`/`AsyncErrorDroppedCount` 等，具体见 README），`ReportQueue` 固定 64 且仅 `CLOSE_ERROR` 可挤出非关键任务；CI 已拆分 lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/vulncheck 并行 job 并新增 nightly（benchstat 固定伪版本/时间门禁/fuzz 60s/goleak/pprof），引入 `internal/faultpoint`（正常空实现/`ws_faultinject` 构建及生产热路径 hook）、`internal/goleakutil`（goleak v1.3.0）、`testdata/bench` 固定基线与 `round8_contract_test` 扩展 pool/connect 契约；`govulncheck@v1.1.4` 保留。

### 安全优先实施约束（后续高风险项前置门禁）

后续结构性优化按“先可回滚、后默认启用”推进，任何一项不得以牺牲现有语义为代价；**所有后置结构性优化项必须在对应安全风险已解决并通过安全门禁（shadow/opt-in/回滚/race/覆盖率/基准）后才可实施，不因性能目标牺牲安全**。

1. **心跳分片/时间轮/最小堆**：已按 #6 实施为 opt-in `legacy/shadow/index` 分桶时间轮索引（默认 legacy、shadow 先比对零差异后 index、`internal/clock` 已注入心跳写/读路径、fallback 粘滞/校准/预热状态机与 Stats）；未默认化 index，分片轮转仅作备选/基准对照。
2. **共享 payload 帧预算/引用计数**：新增内部帧预算对象前先明确 `GlobalQueuedBytes`/本地 `queuedBytes` 语义（逻辑字节 vs 物理字节），默认保持现有计费口径；提供按帧单次计费的兼容开关并覆盖 `reserve/release` 平衡、panic/强关/排空清理测试，禁止出现负值或泄漏。
3. **connect 有界异步发送队列/写 worker**：已实施 opt-in `SendQueue` Phase 1 Reject 与 Phase 2（默认关闭保持同步写；有界 ring/字节预算、单写 worker/AUTH 队首屏障/心跳单 pending、关闭门闩/排空/强关/宽限/延迟收尾、每重连会话独立队列）；Phase 2 已补齐 `FullPolicy=wait` 有界 FIFO 等待/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、`SendQueueStats()`；默认仍 Reject/同步，不默认开放。
4. **Stop 异步通知队列/阶段指标**（阶段 0/1/2 已实施，默认 sync 边界不变）：已实现 Stop 阶段 0 指标/`closingEntry`/guarded task ctx 检测；阶段 1 `closeOutcome`/终端槽预准入/有界错误队列/两阶段等待/`ErrStopCallbacksPending`/`drainCallbacks` 与 `StopNotifyMode=async`（opt-in）；阶段 2 `StopAdaptiveConcurrency`（默认 false，`clamp(GOMAXPROCS*4,16,64)`，显式 `StopClientConcurrency>0` 优先）；用户回调阻塞仍由使用方负责保证非阻塞/快速返回，框架不承诺强制终止回调。
5. **Map 分片/条目导出**：出现可复现热点后先加基准与真实压测；公共 `Map`/`Range`/`SnapshotInto` 语义保持兼容，内部热路径优化不得要求调用方改变锁或重入约定。
6. **所有批次门禁**：`gofmt`、`go vet ./...`、`go mod verify`/`go mod tidy` 差异检查、全量 `go test -race -count=1 -timeout=5m -shuffle=on ./...`（保留全量 race 至少一次）、关键并发包（root/`connect`/`internal/pkg/pool`）多轮 `-race -count=3 -shuffle=on` 压力回归（带 timeout）、逐包 100% 覆盖率、benchmark smoke（`-benchmem -benchtime=1x` 并解析输出校验目标存在）、自动枚举 fuzz smoke（2s/目标、带 timeout）、`govulncheck` 独立 job 与关键并发/竞态回归必须通过；不通过则回退该项，不做弱化断言或删除测试。

### 首期安全加固实施状态（2026-12-20，已实施并提交 `23b1ca8`）

> 状态说明：安全方案 0.4.E 首期最小安全子集已实施并提交（`23b1ca8`），全量测试/race/benchmark smoke 通过；字段私有化与访问器已提交（`a62472f`）；第二批实现与第一批低风险实施位于已提交于 `a1ca29e`。上表为第五轮历史优化基线，最新 smoke 基线见 `docs/performance/performance_optimization_next_batch_plan.md` §1.1（当前代码 N100 微基准，非正式 benchstat 门禁值）。

- 已实施（按 0.4.E 六项）：
  - **Map/Space**：导出 `MapEntry[K,V]{Key,Value}`（保留包内 `mapEntry` 别名）；`SnapshotInto`/`RangeInto` 签名使用 `[]MapEntry`，复用前清理 `buf[:len(buf)]` 可见旧元素（要求原样传回上次返回切片，nil Map 同样清理）；新增 `CompareAndDelete`（值比较、无回调、不可比较返回 false、nil 安全）；包内 `snapshotMapInto` helper；`Space.snapshotMembersInto` 不再直接访问 `clients.mu/m`，空间/客户端/服务端成员表字段已私有化（对外经 `Space.GetClients()`/`Client.GetSpaces()`/`Server.GetSpaces()` 访问），内部关键路径本地捕获成员/空间表 Map 指针；成员缓冲归还清零完整 cap、最多 4 槽、`maxMemberBufCap=16384` 超限清理丢弃。
  - **预算/心跳/错误队列**：预算条目记录 `localBytes`/`globalBytes`/`globalCharged`/`globalServer`（释放按记录 owner/不读当前配置，`WSServer` 改变不泄漏）；`subtractLowerBound` 下界 CAS 不吞并发预留、下溢保持 0、重复释放幂等计异常；`inFlight` 单槽所有权 + `finalized`/claim busy 防出队→在途窗口泄漏与双扣，Close/强关/panic 结算预算但不清零 payload；`ReportQueue` 固定 64、满时仅 `CLOSE_ERROR` 可挤出一条非关键、其他丢新并计数，`ReportQueueDropped`，late/关闭后单 worker 串行处理；`CheckHeartbeat` 单飞（`heartbeatScanMu`）、每次扫描单一 `now`、owner 校验通过且 `triggerAsyncClose` CAS 成功才计 `HeartbeatTimeouts`/`HeartbeatCloseDispatch`；`cleanupClosedClients`/Close 删除使用 `CompareAndDelete` 指针身份；新增 Stats 字段（Client: `ReportQueueDropped`/`BudgetAnomalies`/`ForceSettledEntries`；Server: `BudgetAnomalies`/`ForceSettledEntries`），nil 安全。
  - **Pool**：每次等待一次性 waiter/channel（取消 waiter/channel/timer free-list 复用），保留 O(1) 双向链表 FIFO 移除；`stateCh` 条件广播（关闭/`Tune`/active 归零 O(1) 广播），移除 drainQ/drainWaiter；`ctx.Done()/Err()` 锁外调用；`taskWrapper` defer 先释放名额再 panic/日志恢复并隔离 logger panic；公开 API/错误/Stats 语义保持。**取舍**：基准分配/延迟较复用方案上升；任务内 Release/Stop 自死锁仍为文档限制，未用 goroutine ID 检测。
  - **Connect**：普通通知固定 256 ring O(1) 出队/满淘汰计数；终态通知独立可配置 `ReconnectConfig.TerminalNotifyQueueSize`（默认 64，合法 1..4096，非法配置返回 `ErrConfigInvalid`）；每会话拨号/创建前预留终态槽位，不合并不同会话 `OnClose`；槽满锁外背压等待/返回 `ErrReconnectNotifyFull`，`Start` 槽位耗尽返回该错误、重连循环锁外等待不消耗重试预算，`CloseContext` 可返回聚合错误；新增 `TerminalNotifyBackpressureCount()`；停止先排空、`notifyDone` once；通知/失败/停止日志移出 `c.mu`/`notifyMu`；Start/失败/adopt 失败先 Close 消费槽位再幂等释放，修复槽位丢失/重复释放。
  - **CI/门禁**：root/`connect`/`internal/pkg/pool` 关键并发包 `-race -count=3 -shuffle=on` 多轮；benchmark smoke 校验预期目标命中数量；fuzz 自动枚举 root/`connect`/`internal/pkg/pool`（root 必须有目标，connect/pool 无目标跳过、新目标自动纳入）；新增 `Test.*Leak|Test.*Goroutine` 回归（明确非 goleak）；独立 `vulncheck` job 使用 `govulncheck@v1.1.4`（退出码 3 阻塞，工具/网络错误 warning，检查不改 `go.mod`/`go.sum`）。
  - **字段私有化与访问器**：`Space.Name`、`Space.Clients`、`Space.SpaceAuth`、`Space.FatherSpace`、`Client.Spaces`、`Server.Spaces`、`Server.Task` 已私有化并提交（`a62472f`），新增 `GetName/SetName`（`SetName` 与 `Rename` 同事务语义）、`GetClients/SetClients`、`GetSpaceAuth`、`GetFatherSpace`、`Client.GetSpaces/SetSpaces`、`Server.GetSpaces/SetSpaces`、`Server.GetTask/SetTask`；getter 返回内部并发安全 Map 指针用于兼容/查询，成员/空间关系仍必须通过 `Join`/`Exit`/`DeleteClient`/`JoinSpace`/`DeleteSpace` 等事务 API 维护，直接改 Map 元素可能绕过成员不变量；setter 在相应锁内替换字段（nil 安全）属低层设置器。`Space.SpaceMutex`、`Client.Name/Status`、`Server.Config` 等不在本轮私有化范围。
  - **文档/默认真实性**：README/`example/README.md`/本报告/设计文档/安全方案已同步最终状态；生产安全默认建议（全局预算默认关闭、慢消费者默认禁用）已文档化，不伪造 Stats/README 字段反射契约测试或 goleak 门禁。
- **历史时点残余（2026-12-24，基线 `572fdbd`，B16–B23 已完成；关闭/更新见顶部 2026-12-29/31 注记）**：B16–B23 已全部实现并提交推送（SpaceManager 单一数据源/字段锁私有化/live Map 收紧、gin/Kratos 根包移除、协议 v2 默认 `auto` 优先 v2/畸形帧 `strict` 默认、旧 Pool API/`SetTask` 移除、connect 重连退避 clock、日志采样/lograte/Prometheus Histogram、Pool 锁采样 opt-in、shadow 证据、TLS 热更新+mTLS/SNI 矩阵与 `Map.Range` 内部缓冲复用默认优化均已完成）；待办/发布流程项（不限于范围外四项：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff；范围外四项为 AUTH ACK/会话恢复、每 IP 限流、严格 wss 默认、Origin 白名单）；本地证据见 `testdata/bench/{b22-final-*,b19b-shadow-*,b22-maprange-*,profiles/MANIFEST.txt}` 与 `p6_profiling.md` §9/§10。已实现：`SubmitTask/RunTask`、`SetTaskChecked`、Map/Pool opt-in 分片（`server_clients_shards` 试点已接入、默认单分片）、ReportQueue、Health、traceparent/Prometheus/logsample、`MapBuffer` 与全路径所有权发送/`FramePool`（默认拷贝）。Batch 3 可实施项（#1/#2/#3/#5/#6/#7a/#7b 与 faultpoint 热路径 hook）均已在代码实施（状态见 `next_batch_plan.md` §7.13 与顶部当前状态）。

### 第二批实现状态（2026-12-20，已落地；已提交于 `a1ca29e`，已提交）

> 口径：以下为当前代码第二批实现，未改动 `NOTICE` 且已提交；首期 `23b1ca8`/字段私有化 `a62472f` 已提交；第一批低风险实施见下节；最新 smoke 基线见 `docs/performance/performance_optimization_next_batch_plan.md` §1.1（非正式门禁值）。

1. **Space 同步广播统一校验与收件人结构化错误（已实施）**：
   - 根包新增导出 `BroadcastErrorCategory string` 与 `BroadcastRecipientError`，构造 `NewBroadcastRecipientError(clientID int64, err error)`，方法 `Error() string`（返回底层原文）、`Unwrap() error`（保留 `errors.Is/As`）、`ClientID() int64`、`Category() BroadcastErrorCategory`，并兼容旧 `WebsocketError`（`GetType/GetInfo/GetCategory` 委托内层或安全回退）；单播在最终锁域复核 deleted/成员/token/状态/当前 `requireAuth`，空间删除优先 `ErrSpaceDeleted`，Recheck 广播最终也复核 `requireAuth`；类别常量为 `other/auth/not_authenticated/client_closed/client_not_connected/queue_full/queued_bytes_exceeded/write/panic/internal/deleted` 及同值别名 `Unauthorized/Closed/NotConnected/WriteError/SpaceDeleted`。分类基于哨兵与错误文本启发式（普通无特征错误与部分 panic error 归 `other`，文本含关键字可能被归类，属于限制）。
   - 广播逐收件人错误与单播 `Space.Send/SendBytes/SendText/SendData` 的目标校验/发送错误包装为 `*BroadcastRecipientError`；参数前置错误、汇总错误 `space broadcast: N more recipient errors omitted` 与末尾 `ErrSpaceDeleted` 不包装；关闭/异步关闭静默跳过规则、64 样本上限与顺序不变。
   - 同步广播无 `RecheckAuthOnSend` 时在单次 `Client.RWMutex -> SpaceMutex -> Map` 锁域内合并状态/成员/预算/入队并做最终精确 token/指针/deleted 复核（新增已持锁成员复核 helper `isCurrentMemberSpaceLocked`）；开启 `RecheckAuthOnSend` 时保持锁外认证回调+最终精确复核；`sendCh==nil` 释放全部锁后再同步写，慢消费者上报/错误回调锁外执行；无新增配置开关/旧路径开关，旧同步发送辅助 wrapper 已清理（生产路径统一经当前内部实现）。
2. **Pool TaskGuard / checked API（已实施，opt-in）**：
   - 新错误 `ErrReleaseFromTask`、`ErrTuneFromTask`；新 API `SubmitGuarded(ctx, task func(context.Context)) error`、`RunGuarded(ctx, task func(context.Context) error) error`、`ReleaseContext(ctx) error`、`ReleaseTimeoutContext(ctx, timeout) error`、`TuneContext(ctx, size) error`。
   - 每任务唯一令牌（池指针 + 原子递增 id + active 标记），任务开始才 active、返回/panic 清理；包装 ctx 保留 Deadline/Done/Err/Value；任务内 checked `Release/Tune` 立即返回对应错误不自死锁；跨池/任务结束后逃逸 ctx 按普通外部调用；子协程继承 token 属逃逸风险（任务仍活跃期间仍会被识别并拒绝，任务结束后令牌失效）；旧 API 语义/限制不变（旧 `Release/ReleaseTimeout/Tune` 任务内仍禁止且不检测）；不新增 `Stats`；`IsTaskContext` 与 `Server.Stop` 前置检测见下节第一批低风险实施。
3. **Connect opt-in 异步发送队列（已实施 Phase 1 Reject 模式，默认关闭）**：
   - `SendQueueConfig{Enabled bool; Size int; MaxQueuedBytes int64; WriteTimeout time.Duration; CloseDrainTimeout time.Duration}` 与 `ClientConfig.SendQueue`；默认 `Enabled=false` 完全同步旧行为、不启动 worker。启用时 `Size=256`、`MaxQueuedBytes=64MB`、`WriteTimeout` 继承 `ClientConfig.WriteTimeout`（默认 10s）、`CloseDrainTimeout=1s`；任意负值返回包装 `ErrConfigInvalid` 配置错误；构造时快照不支持热切换；`ReconnectClient` 每会话独立队列不跨重连复用（初始 AUTH 在建连阶段、`Listen/Start` 前走同步单写）。
   - 异步模式 `Send*`/`SendData` 返回 `nil` 表示已入队（锁外拷贝/构造）；错误哨兵/包装：`ErrSendQueueFull`、`ErrQueuedBytesExceeded`、包装 `ErrClientClosed`（未 Start/关闭/关闭中）、包装 `ErrNotAuthenticated`（未认证）、包装 `ErrAlreadyAuthenticated`（认证进行中重入）；帧/字节预算含排队+在途，出队/失败清引用释预算，不用 `sync.Pool`。
   - 单写 worker 在 `Start` 启动（未 Start 不自动启动并拒绝发送）；`SendAuthData` Start 前同步单写，Start 后作为队首屏障等待真实写结果；心跳单 pending 标志插入不占队列容量/预算、不被满队列拒绝；`Ping/Pong` 仍走 `WriteControl` 绕过队列（但 gorilla 内部控制帧与慢写共享控制超时边界）；写错误致命关闭清队列/预算/引用、唤醒等待者、关闭连接并上报 `WRITE_MESSAGE_ERROR`；排空超时/ctx 取消归类排空失败不 poisoning；关闭按门闩→排空（受 `CloseDrainTimeout`/ctx）→强关→worker 退出→`finishClose`→`closeDone` 收敛，重试收敛、重入 `ErrCloseInProgress`；默认同步 Close 行为不变。
   - 限制（第二批 Phase 1 时点；后续 Batch 3 #3 Phase 2 已补齐 `FullPolicy=wait`/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`、`OnAsyncSendError`/`SendFailure`/`SendQueueStats`，见 `next_batch_plan.md` §7.13）：已接受帧致命失败清空剩余队列但错误通过 `WRITE_MESSAGE_ERROR`、AUTH/心跳等待者与 `Close` 返回可见；外部直持 `SendMutex`/直写 `Conn` 不兼容。第一批低风险完成锁外 ctx、有界错误通知、关闭有界等待/宽限/延迟收尾，详见下节。
4. **本批状态（2026-12-20 时点；原冻结项已解冻见 `docs/design/unfrozen_plans_replan.md`）**：Batch 3 可实施项（#1/#2/#3/#5/#6/#7a/#7b 与 faultpoint 热路径 hook）已在当前代码实施（已提交，见 `next_batch_plan.md` §7.13）；后续 B8–B23 已完成 `SubmitTask/RunTask`/`SetTaskChecked`、多代租约、Map/Pool opt-in 分片、ReportQueue 与全路径所有权发送/`FramePool`、v2 默认切换等（当前状态见顶部状态块）；每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界。

### 第一批低风险实施状态（2026-12-20，已提交于 `a1ca29e`）

> 口径：以下为通过 Batch 3 评审修订 §7.8 后安排的第一批低风险实施，已提交于 `a1ca29e` （与第二批实现已随 `a1ca29e` 提交；首期 `23b1ca8`/字段私有化 `a62472f` 已提交）；本轮仅文档同步，未改 Go/测试/CI/NOTICE，未 commit/push；文档更新后已执行 `git diff --check`、`go test ./...`、`go test -race -count=1 -shuffle=on ./...` 与 round8 契约测试通过。

1. **Gate 0 时钟与契约测试（已实施最小集）**：
   - 新增 `internal/clock` 包：接口 `Clock{Now() time.Time; Since(t time.Time) time.Duration; NewTimer(d time.Duration) Timer}`、`Timer{C() <-chan time.Time; Stop() bool; Reset(d time.Duration) bool}`；`Real`（零值可用）、`Default() Clock`（返回值而非包级可变变量）、`Or(c Clock) Clock`（nil 回退真实时钟）；`Fake`（零值从 `time.Time{}` 开始、并发安全、仅 `Advance` 推进时间；`NewFake(start)`；timer 到点按 deadline 升序/创建或 reset 序号 tie-break 在 `Advance` 中触发；`d<=0` 的 timer 在下次 `Advance`（含 `0`）触发；`Advance` 负值 panic；`Stop`/`Reset` 返回原 active 状态）。该包当时仅作 Gate 0 基础设施/测试可用，尚未批量替换生产 `time.*`，也未接入心跳/认证/退避/Stop 路径（历史时点；后续已接入心跳写/读路径、Pool 重试 timer 与 connect 重连退避/稳定期，见顶部当前状态）。
   - 新增根包 `round8_contract_test.go`：反射检查 `WSConfig` 导出字段具有非空、不重复的 json tag，且 README “### 配置参数说明”章节以反引号或表格单元格提及每个 json 字段名；检查 `ServerStats`/`ClientStats` 所有导出字段名以反引号形式出现在 README 中。
   - **#5 已实施**：`internal/faultpoint`（正常空实现、`ws_faultinject` 构建及生产热路径 hook）、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job 拆分、nightly benchstat 阈值/pprof、固定基线 `testdata/bench/` 与 `round8_contract_test` 扩展 pool/connect 契约。
2. **Connect 前置修复与异步关闭/错误通知硬化（已实施）**：
   - `connect/client.go`：`Start`、`beginCloseContext`、`CloseContext` 等路径在取 `sendQueue.mu`/`RWMutex` 前锁外捕获 `ctx`/Deadline/Err（避免持锁调用自定义 ctx 方法）；`connect/clientServer.go` `NewClientConnect`/校验 helper 同样锁外捕获 ctx 错误。
   - 异步错误通知：新增每会话唯一、懒启动的有界通知 worker 与 16 槽环形队列（固定常量 `defaultAsyncErrorNotifyQueueSize=16`，懒分配）；异步模式错误上报（发送 worker 致命写错/panic、读写/心跳/回调错误等）经该队列串行调用 `OnError`；队列满时淘汰最旧项、记录限频日志（首次及每64次）并递增公开 `AsyncErrorDroppedCount()`（可查询，未新增 Stats 结构）；异步日志由容量 8 的有界队列处理，慢 logger 不阻塞 worker/Close）；最新错误（含致命错误）仍保留并经 `OnError` 可见，错误仍通过 `Close`/`CloseContext` 结果与 `closeReason` 可见；慢 `OnError` 不阻塞发送 worker、`Close` 或 `closeDone`；回调执行期间标记 `asyncNotifyGID`，同 goroutine 重入 `Close` 返回 `ws.ErrCloseInProgress`；队列排空后通知 worker 退出，后续错误按需重启（每会话至多一个）。同步模式（`SendQueue.Enabled=false`）保持原有同步 `reportError` 行为。
   - 关闭硬化：`asyncCloseSession` 排空等待受 `min(CloseDrainTimeout, ctx 未到期 deadline)` 与 ctx 取消约束；超时/取消/致命写错立即 `forceAsyncDrain` + 关闭连接打断写并唤醒等待者；强制关闭后仅在 50–250ms 有界宽限（`CloseDrainTimeout` 钳制到 `[50ms,250ms]`，ctx 尚未到期且更近的 deadline 可进一步缩短）内等待 `workerDone`；若宽限内未退出，本次 owner 返回聚合错误并由唯一收尾协程 `scheduleAsyncFinish` 在 worker 真正退出后执行 `finishClose`/关闭 `closeDone`（`closeDone` 始终晚于 worker 退出，`OnClose` 恰一次），后续 `Close`/`CloseContext` 重试在 ctx/默认 1s 内等待 `closeDone` 并收敛到同一结果；默认同步模式关闭路径保持不变。
   - 新增 benchmark：`BenchmarkClientConnectAsyncSendRejectEnqueueWorker`、`BenchmarkClientConnectAsyncSendRejectQueueFull`、`BenchmarkClientConnectAsyncClose`、`BenchmarkClientConnectAsyncErrorNotifyQueueFull`（仅新增基准，不宣称/不编造新数值或相对提升）；hardening 测试覆盖慢 OnError 不阻塞、关闭有界等待/重试/延迟 finish（含 `closeDone` 晚于 worker）、ctx 锁外捕获、错误队列满淘汰/重启与压力。
3. **Pool `IsTaskContext`（已实施）**：新增公开 `(*Pool).IsTaskContext(ctx context.Context) bool`（内部池包 API，纯查询）：报告 ctx 是否携带属于当前 Pool 且处于活跃执行期的 TaskGuard 令牌；nil Pool/nil ctx、普通外部 ctx、跨池令牌、任务结束/panic/取消跳过/提交失败后的逃逸 ctx 返回 false；`context.WithCancel`/`WithValue`/`WithTimeout` 等派生 ctx 保留父令牌，任务活跃期间（含继承 ctx 的子协程）返回 true；不修改池/任务状态、不关闭或等待池、不启动 goroutine、锁外调用 `ctx.Value`。旧 `Submit/SubmitContext/Run` 与 `Release/ReleaseTimeout/Tune` 的语义/限制不变，不新增 Stats。
4. **`Server.Stop` 自调用检测（已实施收敛版）**：`Stop(ctx)` 在 `ctx` nil 归一化为 Background 后、deadline 包装/回调检查/状态机处理前，检查 `task := ws.GetTask(); task != nil && task.IsTaskContext(ctx)`；命中直接返回 `internal/pkg/pool.ErrReleaseFromTask`（根包未导出同名公开哨兵别名），不修改 server state、不关闭 `stopCh`、不启动 goroutine、不累计 `StopAttempts`/stage 耗时、不聚合错误。活跃 guarded ctx 的派生 ctx 同样命中；nil/普通外部/跨池/任务结束后的逃逸 ctx 按正常 Stop 路径；旧 `Submit`/`SubmitContext`/`Run` 任务未携带令牌，任务内 Stop 仍无保护并依赖 `StopTimeout` 有界返回；用户回调内重入仍返回 `ErrStopFromCallback`。`round9_stop_phase_test.go` 覆盖 SubmitGuarded/RunGuarded、派生 ctx、逃逸 ctx、普通外部/跨池/旧 API 等矩阵及不产生指标/goroutine/状态变化断言。
5. **Stop 阶段 0 指标与 `closingEntry`（已实施，默认行为不变）**：
   - `ServerStats` 新增 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued`；`StopAttempts` 仅在实际进入 `stopAttempt` 时递增（guarded task 自调用/用户回调重入等前置返回不计数），`StopLastErrorStage` 记录最近失败阶段（`precheck`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`），成功 attempt 清空为空串；已执行阶段记录本次耗时，失败后未执行的后续阶段不刷新其耗时；`HttpServer==nil` 不执行/不刷新 HTTP Shutdown 耗时。
   - `closingClients` 从 `map[int64]chan struct{}` 升级为私有 `map[int64]*closingEntry`（`done chan struct{}`、`state` queued/running、`startedAt time.Time`），仅在关闭 worker 真正退出（含 defer）后删除并关闭 `done`；`ClosingClientsRunning`/`ClosingClientsQueued` 按状态统计，`ClosingClients` 仍为当前条目总数。默认 Stop/Close 状态机、错误聚合与重试语义不变；`round9_stop_phase_test.go` 覆盖成功/预检查/各阶段失败与重试清空、closingEntry 状态、并发指标无竞态。
6. **测试/覆盖/benchmark 状态**：新增 `internal/clock/clock_test.go`、`round8_contract_test.go`、`internal/pkg/pool/safety_isctx_test.go`、`round9_stop_phase_test.go`、`connect/async_send_hardening_test.go` 及 async 基准。当前代码既有验证记录为全量 `go test ./...` 所有包 100% 覆盖率、`go test -race -count=1 -shuffle=on ./...`、benchmark smoke 通过；本轮文档更新后已复跑全量 `go test ./...` 与 `go test -race -count=1 -shuffle=on ./...`、契约测试及 `git diff --check` 通过（未重新收集覆盖率 profile/benchmark 数值；未采集/编造新 benchmark 数值，尚无 benchstat 基线/阈值）。已知测试治理遗留 P2 已由后续 B15/P8-2 完成：`round8_contract_test.go` 已覆盖 `pool.Stats`/`SendQueueConfig`/`SendQueueStats` 等契约；`round9_stop_phase_test.go` 的固定 sleep 与白盒状态注入已移除并迁移为行为断言/同步条件；固定 `ubuntu-latest` benchstat 基线/阈值已由 run `52446986163` 生成并关闭（Nightly `52459486644` success）。

### 下一批实施方案（Batch 3，已按冻结契约实施；延后项已解冻并重新规划见 `docs/design/unfrozen_plans_replan.md`；评审结论：需修改/分批）

详见 [`docs/performance/performance_optimization_next_batch_plan.md`](performance_optimization_next_batch_plan.md)。当前代码已实施：#1 共享帧单次计费 opt-in（`SharedPayloadSingleCharge`/`frameBudget`）、#2 Stop 阶段 0/1/2（`StopNotifyMode`/`closeOutcome`/`StopAdaptiveConcurrency`/`drainCallbacks`）、#3 Connect Phase 1+2（Reject+Wait/SendContext/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`）、#4 收敛版（`IsTaskContext`+Stop 检测）、#5 faultpoint（含热路径 hook）/goleak/benchstat nightly/CI 拆分/固定基线、#6 心跳分桶时间轮索引、#7a 异步广播与 #7b 有界认证执行器；已实现 `SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` opt-in；Map/Pool 分片已 opt-in 实施；每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界；全运行期多代池租约与 v2 项已于 B16–B23 完成（详见顶部当前状态）。

8 个专项子代理评审结论：方向正确、需修改/分批后实施（见 [`docs/performance/performance_optimization_next_batch_review.md`](performance_optimization_next_batch_review.md) 与 `next_batch_plan.md` §7/§7.10/§7.12）；可实施项（#1/#2/#3/#4 收敛版/#5/#6/#7a/#7b 与 faultpoint 热路径 hook）已在当前代码实施（已提交，见 `next_batch_plan.md` §7.13）；已实现 `SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段（B17a 多代租约/旧池释放、B21b 旧 Pool API/`SetTask` 移除已完成）；公开零拷贝/帧池已按 P6-2 全路径 opt-in 实现（默认安全拷贝）；Map/Pool 分片已按修订方案实施 opt-in；每 IP 限流/默认安全策略变更属部署边界。用户回调必须非阻塞、快速返回，回调阻塞/耗时由使用方负责。

## 2. 基准数据

### 2.1 现有根包基准（优化前，1024 字节 payload）

> 以下 2.1–2.3 为优化前基线数据，保留用于对照；优化后实测数据见顶部“实施状态（2026-12-20）”。

运行：`go test -run '^$' -bench . -benchmem -count=3 .`

| 基准 | 时间/op | 内存/op | allocs/op | 吞吐 |
|------|---------|---------|-----------|------|
| `BenchmarkNewSendMessage` | 581–629 ns | 1200 B | 3 | 1629–1761 MB/s |
| `BenchmarkNewClientMessageWithLimit` | 65.9–66.7 ns | 48 B | 2 | 15423–15595 MB/s |
| `BenchmarkParseClientAuthMessage` | 630–642 ns | 48 B | 1 | 103–105 MB/s |

结论：编解码本身的单次开销较低；但发送构造每次 3 次分配、1.2KB（1KB payload 时）说明存在可复用/缓冲优化空间，需结合真实发送队列评估。

### 2.2 热路径微基准（优化前基线）

以下基准最初为本次分析临时编写；现已固化为仓库基准（`benchmark_test.go`、`space_perf_test.go`），可复现代码见第 7 节：

| 基准 | 时间/op | 内存/op | allocs/op | 说明 |
|------|---------|---------|-----------|------|
| `BenchmarkMapRange1` | 88–107 ns | 0 B | 0 | 1 项 |
| `BenchmarkMapRange100` | 1.53–1.69 µs | 1792 B | 1 | 100 项；每次全量快照分配 |
| `BenchmarkMapRange1000` | 21.4–23.1 µs | 16384 B | 1 | 1000 项；快照分配 |
| `BenchmarkMapGet` | 35.7–52.7 ns | 0 B | 0 | 单 key 查询 |
| `BenchmarkCurrentGoroutineID` | 3.50–3.63 µs | 64 B | 1 | 每次 runtime.Stack 解析 |
| `BenchmarkCheckHeartbeat100` | 9.9–11.0 µs | 3584 B | 2 | 100 连接 |
| `BenchmarkCheckHeartbeat1000` | 117.8–129.3 µs | 32768 B | 2 | 1000 连接 |
| `BenchmarkCheckHeartbeat10000` | 2.68–3.11 ms | 327680 B | 2 | 10k 连接 |

估算：
- 10k 连接、1s 心跳：单次扫描约占一个核 0.3% CPU，约 327KB/s 分配（约 28MB/天），且存在每客户端两级 RLock 与全局清理锁竞争。
- `currentGoroutineID` 若每消息回调一次，100k 消息/s 理论约 350ms CPU/s（约 0.35 核）与 6.4MB/s 分配，随消息量线性放大。

### 2.3 Pool 基准

运行：`go test -run '^$' -bench 'BenchmarkPool' -benchmem -count=3 ./internal/pkg/pool`

| 基准 | 时间/op | 内存/op | allocs/op |
|------|---------|---------|-----------|
| `BenchmarkPoolSubmit` | 779–800 ns | 169–172 B | 4 |
| `BenchmarkPoolSlotHandoffWake` | 2.43–2.47 µs | 584 B | 11 |

结论：池不再是 `sync.Cond` 全量广播后已有改善；但等待者 channel/timer 分配仍偏多，若外部短任务提交频率高，仍需优化。长连接读写/心跳自身不使用该池。

## 3. 热路径分析

### 3.1 用户回调 goroutine ID 获取（最高优先级）

> **实施状态（2026-12-20）：已实施（快路径），部分保留**。长期 goroutine 缓存 goroutine ID，消息回调不再 `runtime.Stack`（实测 5.4–6.6µs → 60–65ns/0 alloc）；`goroutineSet` 已按 ID 分为 64 个分片锁并仍保留登记/注销计数，未改为无锁活动计数。

- **证据**：`safe.go:74-97`（`parseGoroutineID` + `currentGoroutineID`）、`safe.go:99-129`（`goroutineSet.enter/leave`）、`server.go:716-732`（所有 Server 用户回调包装进入/离开均调用）、`client.go:291-304`（Client 回调转发到 Server 包装）、`client.go:842-870`（enqueue/错误回调路径）、`connect/client.go` 的关闭重入检测。
- **问题**：
  - `runtime.Stack(buf[:64], false)` + 解析 goroutine ID 在每条用户消息回调/错误上报/部分发送路径都会执行；基准单次约 3.5µs、64B alloc。
  - `goroutineSet.enter/leave` 每次还要持 `sync.Mutex` 更新 map；高并发读协程形成全局锁竞争点。
  - 这套机制目的仅是：`Server.Stop` 在用户回调内重入时返回 `ErrStopFromCallback`、`Client.Close` 在回调/写协程内避免自等待。为极少数 Stop/Close 场景付出每条消息成本。
- **优化建议**：
  1. **快速路径跳过**：引入 `stopInProgress`/`closeInProgress` 原子标志；没有 Stop/Close 进行时，普通回调包装不调用 `currentGoroutineID`/`goroutineSet`。但需解决“回调在标志置位前进入、之后调用 Stop”的窗口。
  2. **按长期 goroutine 缓存 ID**：读/心跳/写/连接回调 goroutine 启动时只获取一次 goroutine ID，存为局部上下文/goroutine 归属字段，回调包装使用已缓存 ID（校验当前 goroutine 身份需要额外机制；可通过每连接/每协程一个 `callbackScope` 传递）。
  3. **只在 Stop/Close 检测点解析**：普通消息热路径完全不跟踪；`Stop`/`Close` 入口解析一次当前 goroutine（低频），结合“活动回调计数/回调作用域 token”判断重入；活动计数本身可用原子 inc/dec，无需 runtime.Stack。
  4. **无分配解析**已实现（`parseGoroutineID`），但 runtime.Stack 本身无法避免；若保留，应使用更大缓冲、解析失败安全跳过，并只在低频路径使用。
- **预期**：若从每消息热路径移除，可省去约 3.5µs/消息 + 64B/消息 + 全局 mutex 竞争；具体收益取决于 OnBinary/OnText/OnError 触发频率。建议先做基准 A/B 验证。

### 3.2 心跳扫描与清理

> **实施状态（2026-12-20）：已实施（含 Batch 3 #6 opt-in 索引）**。已落地内部 `lastSeenNano` 原子时间戳、`RangeInto` 复用快照缓冲、按需清理、异步关闭与心跳 Stats；首期安全加固新增 `CheckHeartbeat` 单飞、同一 `now`、owner 校验/指针身份 `CompareAndDelete` 定向清理与 CAS 成功才计数；Batch 3 #6 已实现 opt-in `shadow`/`index` 分桶时间轮索引（默认 `legacy` 仍 O(n) 全表扫描、无默认 index；分片轮转仅备选；`internal/clock` 已注入心跳写/读路径）。

- **证据**：`server.go:1104-1182`（`CheckHeartbeat` 全表 `clients.Range` + 每客户端 `Client.RWMutex.RLock`/`HeartbeatTimeRWMutex.RLock`）、`server.go:1183-1210`（`cleanupClosedClients` 每次全局 `serverLock` 下全表 Range + 逐项 Del）、`server.go:1335+`（关闭 worker）、`map.go:122-143`（Range 每次分配快照）。
- **测量**：100/1000/10000 连接分别约 10µs/120µs/2.8ms；10k 时 327KB/op。实际包含 heartbeat ticker + cleanup 的全量快照。
- **问题**：
  - 每 tick 对全部连接扫描，即使没有超时客户端也分配 Map 快照并持锁；`cleanupClosedClients` 每 tick 获取全局 ServerMutex 写锁全表扫描/删除。
  - 每客户端访问 `Client.RWMutex` + `HeartbeatTimeRWMutex` 两把锁，心跳写锁更新会与扫描竞争。
  - 上万连接时，单个慢 `OnClosed` 虽已异步关闭，但扫描/清理仍线性成本与 GC 抖动。
- **优化建议**：
  1. 将每连接最后活动时间改为 `atomic.Int64`（UnixNano），心跳更新/data/control 帧直接 `Store`，扫描无需 `HeartbeatTimeRWMutex`。
  2. 心跳扫描按分片（如 64/256 个 shard）；每个 tick 只扫一个/全部 shard，锁定粒度按 shard；或维护最小堆/时间轮只处理到期连接。
  3. `cleanupClosedClients` 不每 tick 执行：关闭注册项直接在 `Client.Close` 的注销路径处理；心跳仅收集超时 ID，异步关闭，不做全表写锁清理。至少仅在发现 `CLOSED` 时才进入清理，且只处理命中项。
  4. 心跳 ticker 与扫描解耦：固定 ticker 只做投递，扫描 worker 有界并发；心跳扫描/关闭耗时、超时连接数、GC 指标纳入 Stats。
- **预期**：10k 连接从每 tick 全表 O(n) 双重锁 + 327KB 分配，降为 O(到期数)/分片 O(n/shards)，CPU/分配按分片数下降；空间/注册表写锁竞争显著减少。

### 3.3 空间广播

> **实施状态（2026-12-20）：已实施（含 Batch 3 #1/#7a/#7b opt-in）**。已落地成员快照缓冲复用、合并复核、错误样本上限 64 + 汇总、同步统一锁域组合校验、`*BroadcastRecipientError` 结构化错误与单播包装、`sendCh==nil` 锁外写、慢消费者上报锁外；Batch 3 已实现 opt-in 共享帧单次计费（`SharedPayloadSingleCharge`/`frameBudget`）、opt-in 异步广播 7a（有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（同收件人跨广播保序；无细粒度 sequence gate）、BroadcastTask/Result、Delete/Stop/Close 生命周期、16 Stats）与有界认证执行器 7b（固定槽位/超时 fail-closed/策略版本/`ErrSpaceBroadcastAuthCapacity`/`ErrWouldBlock`/Auth* Stats）；默认关闭旧同步 API 仍 O(n)、按逻辑收件人计字节。

- **证据**：`space.go:511-535`（`snapshotMembers` 已避免 Map.Range 二次快照，但仍分配 `[]spaceMember` 并在 SpaceMutex + Map 内锁下遍历）、`space.go:743-815`（`sendAll` 每成员两次 `isCurrentMember`、`isClosingOrClosed`、`policy.verify`、`sendPreparedBinary`；错误 `append` 逐成员增长）、`map.go:122-143`（Range 快照）；`client.go:842-940`（enqueue 每消息预算/锁）。相关成员表字段已私有化，经 `GetClients()`/`GetSpaces()` 访问。
- **测量**：Map.Range 1000 项约 21–23µs/16KB；空间广播还没有 N 规模基准，但算法包含 O(n) 串行循环 + 每成员多次锁/复核，实际大房间会更慢。
- **问题**：
  - 广播在调用方 goroutine 串行完成所有收件人入队，发送延迟随成员数线性增长；高并发广播会阻塞业务协程。
  - 每成员至少两次成员复核（一次 policy 前、一次 policy 后）+ 多次客户端锁；`RecheckAuthOnSend` 时用户 `SpaceAuth` 逐成员同步回调，慢回调会拖长整场广播（用户回调必须非阻塞/快速返回，回调内耗时由使用方负责，框架只保证锁外调用与 panic 隔离）。
  - 共享 payload 只复制一份，但每个收件人仍按完整 payload 计入本地/全局排队字节，导致全局预算过早耗尽且观测值虚高（见 3.5）。
  - 错误 `[]error` 按失败数线性分配且无成员 ID，慢消费者多时错误聚合本身成为开销。
- **优化建议**：
  1. 提供 `snapshotMembers` 的结构化快照（id/client/token/状态）一次读取；发送循环每成员只执行一次必要校验，策略回调与发送解耦（如批量获取 policy/认证快照）。
  2. 大房间引入空间级广播队列/分片 worker（例如按成员 hash 分片并发入队），调用方只负责构造帧与提交，不在调用协程 O(n) 串行。
  3. 错误聚合改为计数 + 前 K 个样本（含 client ID），避免 N 个错误对象长期累积。
  4. 广播共享 payload 采用“引用计数/帧预算只计一次”或明确逻辑计费口径（见 3.5）。
  5. 为 N=100/1000/10000 增加 broadcast 基准，记录 P50/P99 与分配，作为回归门禁。

### 3.4 关闭/停机

> **实施状态（2026-12-20）：已实施（Batch 3 #2 阶段 0/1/2）**。已落地 `Server.StopClientConcurrency`（`<=0` 默认 16）可配并发、Stop 阶段耗时/失败阶段/尝试次数/剩余客户端 Stats；connect `WebSocketClientServer` 新增 `CloseConcurrency`（默认 16）、`clientIdx` O(1) 定位/swap-remove；Stop 阶段 0 指标/closingEntry/guarded task ctx 检测、阶段 1 `closeOutcome`/opt-in async 通知/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`/`drainCallbacks` 与阶段 2 `StopAdaptiveConcurrency` 均已实现；默认 sync 的同步 `OnClosed` 边界不变，用户回调必须非阻塞/快速返回，回调内阻塞由使用方负责保证，框架不承诺强制终止回调。

- **证据**：`server.go:1335-1414`（`closeClientsDetailed`）、`server.go:1415-1448`（`closeClients`）、`client.go` 的 `Close`/`waitWriterDrain`/`OnClosed`、`connect/clientServer.go` 关闭循环、`internal/pkg/pool` Release。
- **问题**：
  - `stopClientCloseConcurrency=16` 固定；单客户端 `Close` 可能等待排空/写协程/用户 OnClosed，万级连接关闭时间线性放大。
  - Stop 阶段串行：`inFlight` → `closeClients` → `HttpServer.Shutdown` → `waitGroup` → `releaseTask` → `clearSpaces`；没有阶段耗时/剩余数量指标。
  - `closingClients` 标记在 worker 阻塞时可能长期保留，导致 Stop 重试等待/失败；OnClosed 同步回调未快速返回会让关闭完成边界延迟（回调阻塞/耗时由使用方负责保证，框架不承诺强制终止；异步通知为后置方案）。
- **优化建议**：
  1. 关闭并发可配置或按连接数/GOMAXPROCS 自适应；单客户端关闭使用统一总预算（当前已有 `StopTimeout`/`CloseTimeout`，需在 Stop 层做全局预算）。
  2. `closingClients` 改为状态机（pending/worker/closed），超时/放弃时明确回收策略；Stop 重试只等待真实 worker，不再固定 16。
  3. 用户 OnClosed/OnError 建议异步通知队列（参考 connect 通知队列），与内部资源关闭完成解耦；Batch 3 评审修订为默认 sync 不变、opt-in 终端槽预准入/固定有界 worker、槽满/超时返回 `ErrStopCallbacksPending` 且不丢弃已提交终态/不内联降级（允许有界放弃的旧表述删除），先做阶段耗时/closingEntry。
  4. 增加 Stop 阶段耗时、剩余客户端、关闭丢弃/超时计数，纳入 `Server.Stats()`。
  5. connect `WebSocketClientServer.Stop` 的客户端切片线性 `removeClient` O(n²) 改为 map/索引或批量重建，关闭并发可配。

### 3.5 发送队列、预算与拷贝

> **实施状态（2026-12-20；2026-12-23 更新）**。已落地全局预算关闭时零原子操作、正常释放走 `atomic.Add`（边界 CAS）、本地队列预算释放快路径；首批安全加固预算条目归属/下界/在途结算与 `ReportQueue` 有界化；Batch 3 #1 已实现 opt-in `SharedPayloadSingleCharge`/`frameBudget` 状态机/claim 位图/强关结算/Stats（默认 logical 不变）；P6-2 已实现 opt-in `framepool`/`PayloadLease`/全路径所有权发送 API 与公开 `ws.FramePool`，默认路径仍保持安全拷贝。

- **证据**：`client.go:767-775`（`reserveGlobalQueuedBytes`）、`client.go:842-940`（enqueue 锁内预算/入队）、`server.go:1896-1945`（全局预算 CAS）、`space.go` 共享 payload、`client.go:1180+`（writeLoop/drain）、`connect/client.go` 同步 `writeMessage`。
- **问题**：
  - 全局预算关闭时仍每条消息 `globalQueued.Add/CAS`；高并发下同一 atomic 热点。
  - 释放侧使用 Load+CAS 循环，正常配平可直接 `Add(-size)`；预算关闭时应完全跳过全局记账。
  - 广播共享 payload 每个收件人重复按 len 计入本地/全局预算，物理内存仅一份；大房间过早 `ErrQueuedBytesExceeded`。
  - `SendData` 构造 frame 后再入队复制（已有优化：拷贝移出锁外，但仍有二次内存）；`NewSendMessage` 每次 3 alloc/1.2KB（1KB payload）。
  - `Map.Range` 每调用分配快照，心跳/广播等热路径反复触发 GC。
- **优化建议**：
  1. 全局预算 `limit<=0` 时跳过所有计数/原子操作；释放正常路径使用 `atomic.Add(-size)`，仅极端钳制时才 CAS。
  2. 明确共享 payload 计费：按帧计一次（引用计数/帧预算对象），或文档明确“逻辑字节”口径；避免大广播过早上限。
  3. 发送构造采用可选 `sync.Pool`/预分配帧缓冲（需处理逃逸和生命周期），或内部已有 frame 直接 untracked enqueue；先以基准验证 ROI。
  4. 对 `Map.Range` 增加不分配快照的受控遍历（例如 `RangeRead` 持有 RLock 且回调禁止改 Map）用于心跳/广播快照；或提供一次性收集 API 复用切片。

### 3.6 Pool

> **实施状态（2026-12-20，安全加固后口径，第二批+第一批低风险更新）**。第五轮曾实现 waiter/timer 复用、`taskWrapper` `sync.Pool`、`notifyGen` 原子化与队列容量复用（Submit ~780ns/4 alloc → ~664–711ns/1 alloc；SlotHandoffWake 11→6 alloc，仅为第五轮基线）；**首期安全加固已取消 waiter/channel/timer 复用**，改为每次等待全新一次性 waiter/channel、`stateCh` 条件广播（关闭/`Tune`/active 归零 O(1) 唤醒，移除 drain 队列）、`ctx.Done()/Err()` 锁外调用、先释放名额再隔离 panic/日志；准入/重试队列保留侵入式双向链表 FIFO，任意移除 O(1)。`Stats`/公开 API 语义不变；一次性等待对象使等待路径分配/延迟较复用方案上升（未重测，不编造新数值）。仍托底为默认单池互斥锁；opt-in `ShardedPool` 独立提供且未接入 Server；第二批新增 opt-in `SubmitGuarded`/`RunGuarded` + checked API `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext` 与 `ErrReleaseFromTask`/`ErrTuneFromTask`（唯一任务令牌，任务内自调用立即返回错误不死锁；跨池/逃逸 ctx 按普通调用；旧 API 任务内仍禁止且不检测；无新增 Stats）；第一批新增纯查询 `IsTaskContext` 并接入 `Server.Stop` 状态机前检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不关闭 stopCh/不启 goroutine/不累计指标/不聚合；旧 `Submit`/`SubmitContext`/`Run` 无令牌，任务内 Stop 仍依赖 `StopTimeout`；`SubmitTask/RunTask`/`SetTaskChecked` 已实现，B17a 多代池租约/旧池释放与 B21b 旧 API/`SetTask` 移除已完成）。

- **证据/测量**：`internal/pkg/pool/pool.go`（FIFO channel handoff；首期安全加固改为一次性 waiter/channel + `stateCh` 条件广播）、第五轮基准 Submit 779–800ns/4 alloc、SlotHandoffWake 2.43–2.47µs/11 alloc（历史基线）。
- **问题**：等待者每次分配 channel/timer；高并发短任务提交时仍有等待唤醒成本。但长连接核心路径不使用任务池，实际收益取决于外部短任务使用频率。
- **优化建议**：若外部使用频繁，复用等待 channel/timer（per-pool/等待池）、按 shard 等待队列、避免每次 handoff 分配；暴露池指标（已新增 Stats）并监控。

### 3.7 Connect 同步写与重连

> **实施状态（2026-12-20）：部分实施（第二批更新；Batch 3 #2/#3 后续补齐见下）**。已落地 `WebSocketClientServer.CloseConcurrency`（默认 16）有界并发 Stop、`clientIdx` 指针索引 + swap-remove O(1) 定位（`Clients` 顺序不保证，外部修改公开切片时惰性重建索引）、心跳帧预计算只读共享、发送帧/通知队列分配优化；首期安全加固落地重连普通通知固定 256 ring O(1) 淘汰、终态通知独立有界队列（`TerminalNotifyQueueSize` 默认 64、1..4096，非法配置 `ErrConfigInvalid`）、每会话预留终态槽、锁外背压/`ErrReconnectNotifyFull`、`TerminalNotifyBackpressureCount()` 与停止排空/日志锁外化。第二批按 0.4.C.1/C.2 新增 opt-in `ClientConfig.SendQueue` 异步发送队列（默认关闭保持同步写；`SendQueueConfig` 字段/默认值/负值校验、预分配 ring、单写 worker 在 `Start` 启动、锁外拷贝/构造、排队+在途预算、`ErrSendQueueFull`/`ErrQueuedBytesExceeded`/包装 `ErrClientClosed`/`ErrNotAuthenticated`/`ErrAlreadyAuthenticated`、AUTH Start 前同步/Start 后队首屏障等待真实写结果、心跳单 pending 不占容量/预算、`Ping/Pong` 仍 `WriteControl` 但 gorilla 控制帧与慢写共享超时边界、写错致命关闭清队列并上报、排空超时/ctx 不 poisoning、关闭门闩/排空/强关/worker 退出/`finishClose`/`closeDone` 顺序、重试收敛、重入 `ErrCloseInProgress`、每重连会话独立队列）；默认同步 Close 不变。第一批低风险已补锁内 ctx 外捕获、每会话有界 16 槽错误通知/慢 OnError 不阻塞 worker/Close、`asyncCloseSession` 有界等待与 50–250ms 强制关闭宽限/延迟收尾（`closeDone` 晚于 worker 退出）、async benchmark；Batch 3 已完成 Stop 阶段 0/1/2 与 #3 Phase 2（opt-in `StopNotifyMode=async`/`closeOutcome`/`StopAdaptiveConcurrency`/`drainCallbacks`，connect Wait/背压等待/`SendContext*`/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`，见 `next_batch_plan.md` §7.13）；外部直持 `SendMutex`/直写 `Conn` 不兼容。

- **证据**：`connect/client.go:516-534`（同步 `writeMessage`）、`connect/reconnect.go` 重连退避/通知队列、`connect/clientServer.go` 串行关闭。
- **问题**：connect 发送是同步写（WriteTimeout 10s），无根包式有界发送队列/背压；慢写会阻塞调用方/回调；`WebSocketClientServer.Stop` 串行关闭客户端。
- **优化建议**：按实际业务需要提供可选异步发送队列（与根包队列语义统一）或有界写 worker；Stop 关闭并发化/索引化；通知队列 Stats/丢弃计数已可观测。

## 4. 优化优先级矩阵

| 优先级 | 优化项 | 预计收益 | 复杂度 | 风险/注意 |
|--------|--------|----------|--------|-----------|
| P0 | 移除/缓存回调 goroutine ID，避免每消息 `runtime.Stack` | 每消息约省 3.5µs + 64B + 全局锁竞争；高 QPS 显著 | 中 | Stop/Close 回调重入语义需保留；需设计低频检测/作用域标记，补回归测试 |
| P0 | 心跳 atomic lastSeen + 分片/最小堆 + 取消每 tick 全表 cleanup | 10k 连接扫描从 ~3ms 降至分片/到期量级，分配显著下降 | 中 | 超时语义/关闭清理/Stats需一致；需真实连接回归 |
| P0 | 全局排队预算关闭时跳过原子记账；释放走 Add | 高吞吐下 atomic 热点/自旋降低 | 低 | 观测语义与启用预算保持一致 |
| P1 | 空间广播分片发送/会话级队列、错误摘要、成员快照一次化 | 大房间广播延迟/锁/错误分配下降 | 高 | 顺序/错误聚合/慢消费者语义需明确 |
| P1 | Stop 关闭并发可配 + 阶段预算/指标 + closing 状态机 | 万级连接停机时间/重试稳定性提升 | 高 | 用户回调阻塞由使用方保证非阻塞/快速返回，框架不强制终止；Stop 契约需文档化；后置项须过安全门禁 |
| P1 | 共享 payload 单次计费/引用计数 | 大广播预算不过早拒绝、GlobalQueuedBytes 更准确 | 中 | 预算口径变更需文档/测试 |
| P2 | Map.Range 无快照热路径/复用切片 | 心跳/广播 GC 与分配下降 | 中 | 禁止回调内改 Map；API 兼容 |
| P2 | 发送帧缓冲复用/零拷贝单播 | 大 payload 分配下降 | 中 | 生命周期/并发安全风险，需基准 |
| P2 | Pool 等待 channel/timer 复用、分片等待队列 | 高短任务提交延迟下降 | 中 | 公平性/取消语义保持 |
| P2 | connect 有界发送队列/Stop 并发索引化 | 慢写阻塞/关闭 O(n²) 改善 | 高 | 与根包发送契约统一 |
| P3 | 统一 Stats/health/trace/Prometheus、日志采样 | 可观测性/定位效率 | 中 | 需要 API 设计/依赖选择 |

## 5. 建议实施路线

> **实施状态（2026-12-20，历史时点；待办/关闭项见顶部 2026-12-29/31 注记）：Phase 0/1/2 核心项与 Batch 3 已实施**：回调 GID 快路径、心跳原子时间戳/快照复用/按需清理/单飞 + opt-in 分桶时间轮索引、全局预算快路径与 opt-in `frameBudget` 共享帧单次计费、`Map` `MapEntry`/`CompareAndDelete`/快照清理 API、空间同步组合校验/结构化错误 + opt-in 异步广播 7a/认证执行器 7b、Stop 阶段 0/1/2、connect Phase 1+2、Pool 一次性等待/`stateCh`/TaskGuard/`IsTaskContext`+Stop 检测、Gate 0 `internal/clock`/`round8_contract_test.go`、`internal/faultpoint`（含热路径 hook）/goleak/benchstat nightly/CI 拆分与固定基线均已落地；`SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段、Map/Pool opt-in 分片、ReportQueue、Health、traceparent/Prometheus/logsample、`MapBuffer` 与全路径所有权发送/`FramePool` 已实施；全运行期多代池租约、P7 默认化、v2 破坏性变更与文档/NOTICE 已于 B16–B23 收尾（NOTICE 定稿为归档说明，非阻塞）；待办/发布流程项（历史时点；已关闭：Server.Task/LegacySelfCallDetection 已评估、专项 profile 已补、Map.Range 回滚演练完成、`ubuntu-latest` 基线已生成、已有 `release_signoff_v2.1.0.md`；仍待外部：生产长期 shadow/部署侧 mTLS/SNI 长稳/正式独立评审））：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff。逐项状态见顶部“实施状态（2026-12-20）”“Batch 3 实施状态（见 next_batch_plan.md §7.13）”“第二批实现状态”“第一批低风险实施状态”与第 9 节任务清单；首期安全加固已提交（`23b1ca8`）。

### Phase 0：建立可信基线（1 个迭代）
- 增加基准：心跳 100/1000/10000、空间广播 100/1000/10000、enqueue/预算、写协程/drain、Stop、Reconnect、Map.Range、Pool handoff。
- 采集 CPU/heap profile（`pprof`）；CI 加入 benchmark smoke（已有 `BenchmarkNewClientMessageWithLimit`，可扩展）。
- 记录 `Server.Stats()`/`Client.Stats()`/Pool Stats 基线与真实压测。

### Phase 1：低风险高收益（优先）
1. **回调 goroutine ID 快速路径**：普通消息回调不每消息 `runtime.Stack`；仅 Stop/Close 低频检测或每长期 goroutine 缓存一次 ID。A/B 基准验证，保留 `ErrStopFromCallback`/`ErrCloseInProgress` 测试。
2. **心跳结构重构**：`atomic.Int64 lastSeen`、分片扫描/最小堆、`cleanupClosedClients` 改为关闭注销/按需清理、异步关闭 worker；对比 10k 扫描/分配/CPU。
3. **全局预算关闭时跳过原子记账**：低风险，直接减少高吞吐入队出队开销；释放走 `Add`，保留启用预算路径 CAS。
4. **Map 热路径**：为心跳/广播提供无快照只读遍历（明确回调不能修改 Map）或复用收集切片；先只改内部路径，不动公开字段类型。

### Phase 2：结构性优化
1. 空间广播分发队列/分片 worker，错误摘要（结构化错误、异步广播 7a/7b 与共享帧单次计费均已在当前代码实施，opt-in/默认关闭）。
2. Stop 并发可配 + 阶段预算/指标 + closing 状态机；用户 OnClosed/OnError 异步通知队列（阶段 0/1/2 与 opt-in async 通知已实施）。
3. connect 有界发送队列/写 worker（Phase 1+2 已实施，默认关闭）、Stop 关闭并发/索引化。
4. Pool 等待 channel/timer 复用与分片等待队列（按外部短任务负载验证）。

### Phase 3：观测与持续治理
- 统一 `Stats/health/trace/Prometheus`、慢消费者/心跳/Stop/重连指标；日志限速/结构化字段。
- 建立基准回归阈值（benchstat）、长连接负载测试（1k/10k/100k 连接）、goroutine/内存泄漏检测（goleak 或计数断言）。
- 大 payload/共享帧采用引用计数或帧预算对象；按真实流量评估 buffer pool ROI。

## 6. 验证与验收标准
- **微基准**：Phase 1 前后对比：`BenchmarkCurrentGoroutineID` 热路径调用次数归零（或大幅下降）、`CheckHeartbeat10000` 时间/分配显著下降、`MapRange` 热路径无新增分配；`benchstat` 相对基线无回归。
- **端到端压力**：1k/10k 连接，消息 QPS、P50/P99 发送延迟、CPU、RSS、GC pause、goroutine 数；广播 N=100/1000/10000 延迟；Stop 10k 连接耗时/超时率。
- **正确性**：`go test -race ./...`、100% 覆盖率（若新增分支需补测试）、回调内 Stop/Close、慢消费者阈值、心跳/认证超时、空间成员一致性回归通过。
- **可观测性**：新增指标覆盖队列字节/丢弃、心跳扫描/关闭、Stop 阶段、重连尝试/通知丢弃、Pool 等待/重试；与基线对比趋势。
- **优化不改变协议/公共 API**（除已记录的 `ws.Map`/Stats 等既有变更）；任何口径变更同步 README/设计文档。

## 7. 附：基准复现命令

```bash
# 现有根包基准（含回调/心跳/Map/空间广播基准）
go test -run '^$' -bench . -benchmem -count=5 .

# 根包热点基准（原临时基准已固化为仓库基准；可按上述基准名运行）
go test -run '^$' -bench 'BenchmarkMapRange|BenchmarkCurrentGoroutineID|BenchmarkCheckHeartbeat|BenchmarkCallbackDispatch' -benchmem -benchtime=50x -count=3 .
go test -run '^$' -bench 'BenchmarkMapRangeInto1000' -benchmem -benchtime=50x -count=3 .
go test -run '^$' -bench 'BenchmarkSpaceSnapshotMembers|BenchmarkSpaceSendAll' -benchmem -benchtime=50x -count=3 .

# Connect 基准
go test -run '^$' -bench 'BenchmarkClientConnect|BenchmarkReconnect|BenchmarkWebSocketClientServerStop' -benchmem -count=3 ./connect

# Pool 基准
go test -run '^$' -bench 'BenchmarkPool' -benchmem -count=3 ./internal/pkg/pool

# CI benchmark smoke（快速校验基准可编译运行）
go test -run '^$' -bench 'BenchmarkCallbackDispatch|BenchmarkCheckHeartbeat10000|BenchmarkMapRangeInto1000' -benchtime=1x .
go test -run '^$' -bench '^BenchmarkClientConnectSendData$' -benchtime=1x ./connect
go test -run '^$' -bench '^BenchmarkPoolSubmit$' -benchtime=1x ./internal/pkg/pool

# profile（示例，实现基准后执行）
go test -run '^$' -bench 'BenchmarkCheckHeartbeat10000' -cpuprofile cpu.out -memprofile mem.out .
go tool pprof -top cpu.out
```

> 备注：本报告中的绝对数字来自 N100 微基准与临时基准，不能直接代表生产；建议在真实目标机型、真实连接/消息分布下复测后再确定优化收益与默认值。

---

## 8. 优化方案（可实施方案）

以下方案按“先低成本移除热路径开销，再做结构性改造”设计；每条包含改动点、预期收益、约束与验收。**原始方案编写时尚未实施；截至 2026-12-20 的实施状态见顶部“实施状态（2026-12-20）”及下列各小节注记（已实施/部分实施/未实施）。**

### 8.1 总体目标与约束

目标：
- 消息回调路径不因 Stop/Close 重入检测执行 `runtime.Stack`。
- 10k 连接心跳扫描从“全表 + 全局清锁 + 多级锁”降为“原子时间戳 + 到期集合/分片”，分配显著下降。
- 大空间广播不再在调用协程串行 O(n)，共享 payload 不按收件人数重复计物理内存预算。
- Stop 万级连接关闭并发可配、阶段可观测、重试可收敛。
- 保持公共 API/协议兼容；所有新增分支补测试，100% 覆盖率门禁不降。

约束：
- 不改变消息帧格式、认证 payload 由使用方定义、不做会话恢复。
- 用户回调 panic/重入 Stop/Close 语义必须保持现有测试契约；不能以快路径为由弱化。
- 配置/API 变更需同步 README/设计文档；性能优化不得引入新的无界 goroutine/内存队列。

### 8.2 回调 goroutine 跟踪快路径（P0）

> **实施状态：部分实施**。已用每长期 goroutine 的 `callbackScope` 缓存 gid 并接入读/写/心跳/OnAuth 回调，`goroutineSet` 分片锁与重入检测保留；B12 已新增 `Server.ActiveCallbacks()` 无锁活跃计数观测，但未替换 GID 精确判定/作用域 token 语义（`CallbackContext` 已提供回调作用域令牌），`nil` scope 仍回退实时解析。

**问题回顾**：`runServerCallback*` 每条回调 `currentGoroutineID()`（runtime.Stack≈3.5µs/64B）+ `goroutineSet` 全局 mutex。

**方案（推荐主方案）**：
1. 为每个长期 goroutine 建立一次 `callbackScope`（保存 gid，初始化只执行一次）：
   - `Client.reciveData` 启动时创建读协程 scope；
   - 心跳协程、写协程、连接 Upgrade/OnConnect 受控协程各自创建 scope；
   - `runServerCallback*`/`Client.runCallback*` 增加可选 scope 参数；热路径回调传入已缓存 scope，不再 runtime.Stack。
2. 保持 `Server.callbackGoroutines` 集合语义：进入时用 scope.gid 登记/嵌套计数，离开释放；`Stop` 只在自己的入口执行一次 `currentGoroutineID()`（低频）判断重入。
3. 对无法获得 scope 的内部防御路径，保留 runtime.Stack 兜底；但消息热路径必须走 scope。
4. `Client.recover...`/`writeLoop`/`heartbeat` 等长期协程在 go routine 启动点设立 scope；隐藏字段不改变公共 API。

**备选低风险方案**：引入 `Stop/Close` 活跃标志，仅当有 Stop/Close 正在执行时才启用完整 goroutine 跟踪；需处理“回调早于 Stop 标志进入”窗口（可用连接级 active callback 计数 + StopTimeout 兜底，但语义弱于主方案），不推荐作为最终方案。

**验收**：
- 新增 `BenchmarkCallbackDispatch`（无 Stop 场景）目标 `allocs/op=0`、无 `runtime.Stack` 调用；相较当前回调路径显著下降（用 benchstat 对比）。
- 保持 `ErrStopFromCallback`/`ErrCloseInProgress`/`OnConnect` 回调内 Stop 回归测试通过。
- 负载压测：高消息 QPS 下 CPU profile 不再出现 `runtime.Stack` 占比热点。

### 8.3 心跳扫描与清理（P0）

> **实施状态：已实施（含 Batch 3 #6 opt-in 索引）**。已实现内部 `lastSeenNano` 原子更新/读取、`RangeInto` 复用缓冲、按需清理、异步关闭与 Stats；首期安全加固新增 `CheckHeartbeat` 单飞、同一 `now`、owner 校验/指针身份 `CompareAndDelete` 定向清理与 CAS 成功才计数；Batch 3 #6 已实现 opt-in `shadow`/`index` 分桶时间轮索引（默认 `legacy` 仍为 O(n) 全表扫描、无默认 index，分片轮转仅备选；`internal/clock` 已注入心跳写/读路径）。

**方案**：
1. `Client` 增加内部 `lastSeenNano atomic.Int64`：
   - `reciveData` 每次成功读取、`updateHartBeat`、已认证 Ping/Pong/Heartbeat 处理时 `Store(now)`；
   - `CheckHeartbeat` 读取该原子值，不再对每个客户端取 `HeartbeatTimeRWMutex`。公共 `HeartbeatTime` 保留兼容，必要时继续在写锁下更新。
2. 扫描结构分两阶段：
   - **快速阶段（低复杂度）**：每 tick 只 `clients.Range` 一次，使用 `lastSeenNano` 判超时，不再每 tick `cleanupClosedClients()`；关闭注册项直接在 `Client.Close` 注销路径删除，或仅在超时列表非空时清理。
   - **结构阶段**：按连接 ID 分片扫描（例如 64 shards）或接时间轮/最小堆，ticker 只处理到期桶；`lastSeen` 更新时迁移桶/更新堆。
3. 超时客户端统一投递到有界异步关闭队列（现有 `triggerAsyncClose`/关闭 worker），心跳 ticker 不执行 `Close`。
4. 新增心跳指标：扫描耗时、到期数、关闭投递/完成数、shard 扫描耗时。

**验收**：
- `BenchmarkCheckHeartbeat10000` 目标时间相对当前 2.7–3.1ms 至少下降 3×（分片/到期路径），allocs/op 从 327KB/op 降至 <64KB/op（按实现目标可调整）。
- 10k 连接空转心跳 CPU profile 不出现 `cleanupClosedClients`/Map.Range 主导。
- 超时/半开/未认证连接清理语义与现有测试一致。

### 8.4 空间广播（P1）

> **实施状态（2026-12-20）：已实施（含 Batch 3 #1/#7a/#7b opt-in）**。已实现成员快照缓冲复用、广播循环合并状态/成员关系复核、客户端锁内入队前成员版本复核、错误样本上限 64 + 汇总错误与 `BenchmarkSpaceSnapshotMembers*`/`BenchmarkSpaceSendAll*` 基准；同步统一锁域组合校验、`*BroadcastRecipientError` 结构化收件人错误与单播包装、`sendCh==nil` 锁外写、慢消费者上报锁外；Batch 3 已实现 opt-in 异步广播 7a（有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（同收件人跨广播保序；无细粒度 sequence gate）、BroadcastTask/Result、Delete/Stop/Close 生命周期、16 Stats）、有界认证执行器 7b（固定槽位/超时 fail-closed/策略版本/`ErrSpaceBroadcastAuthCapacity`/`ErrWouldBlock`/Auth* Stats）与 opt-in 共享帧单次计费（`SharedPayloadSingleCharge`/`frameBudget`）；旧同步默认仍为 O(n)、按逻辑收件人计字节（共享 payload顏只复制一次）。

**方案**：
1. 每次广播只计算一次 policy/共享帧；`snapshotMembers` 已避免 Map.Range 双快照，可进一步把成员状态/认证快照合并到一次遍历。
2. 发送循环减少重复成员复核：
   - 一次 `isCurrentMember`（在 policy 前）+ 发送前仅做必要的关闭状态/版本复核；
   - `RecheckAuthOnSend` 的回调与发送解耦或仅对需复核成员执行，减少框架自身同步开销（用户回调仍需非阻塞/快速返回，回调阻塞由使用方负责）。
3. 大空间采用空间级分发队列/分片 worker：
   - 构造一次共享只读帧，提交 `(frame, memberBatch)` 到有界 worker；
   - 广播调用方只等待提交/可选完成信号；错误按计数 + 前 K 样本（含 client ID）聚合，旧 `[]error` 保留兼容但限制长度。
4. 共享 payload 计费：逻辑字节和物理内存分开；每个共享帧按一次物理预算/引用计数，收件人只计队列条目；`GlobalQueuedBytes` 文档明确口径。
5. 增加 `BenchmarkSpaceBroadcastN`（100/1000/10000 成员）与 `BenchmarkMapRange` 作为回归。

**验收**：N=1000 广播 P99 延迟不随成员数线性恶化到不可接受；allocs/op 随 N 增速低于线性错误对象增长；无成员收到关闭后消息。

### 8.5 排队预算与拷贝（P0/P1）

> **实施状态：已实施（含 Batch 3 #1 opt-in；2026-12-23 更新）**。已实现预算关闭零原子操作、正常释放 `Add`/边界 CAS、connect 帧构造/发送分配优化；首期安全加固预算条目归属/下界 CAS/在途结算与 `ReportQueue` 有界化；Batch 3 #1 已实现 opt-in 共享帧 `frameBudget`/claim 位图/强关结算/Stats；P6-2 已实现 opt-in `framepool`/`PayloadLease`/全路径所有权发送 API 与 `ws.FramePool`，默认路径仍保持安全拷贝。

**方案**：
1. `MaxTotalQueuedBytes<=0` 时 `reserveGlobalQueuedBytes`/`releaseGlobalQueuedBytes` 不执行任何原子操作；入队只保留本地每连接预算。
2. 正常释放路径使用 `atomic.Add(-size)`；仅异常钳制（cur-size<0）时用 CAS，减少自旋。
3. `SendData` 内部已有 frame 的内存直接走无拷贝入队内部方法；用户传入 slice 的拷贝继续在锁外完成（已有）。
4. 共享广播帧的预算记一次；可新增内部 `frameBudget`/引用计数对象，`sendPrepared*` 共享一次预算，避免 N 倍计费。
5. `NewSendMessage` 若基准显示分配占比高，可评估 `sync.Pool` 帧缓冲；仅在明确生命周期与并发安全后启用。

**验收**：预算关闭时的入队基准没有全局 atomic 热点；共享广播大 N 不再提前触发 `ErrQueuedBytesExceeded`；GlobalQueuedBytes 语义与文档一致。

### 8.6 Stop / 关闭（P1）

> **实施状态（2026-12-20）：已实施（Batch 3 #2 阶段 0/1/2）**。已新增 `Server.StopClientConcurrency`、connect `CloseConcurrency`/`clientIdx`、`ReportQueue` 有界、Stop 阶段 0 指标/`closingEntry`/guarded task ctx 检测；Batch 3 #2 已实现 `closeOutcome`/opt-in `StopNotifyMode=async`/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`/`drainCallbacks` 与 `StopAdaptiveConcurrency`；默认 sync 的 `OnClosed` 同步边界不变，用户回调须非阻塞/快速返回，回调阻塞由使用方负责。

**方案**：
1. 增加 `Server.StopClientConcurrency`（或 ServerOption/字段）默认 16→可配，按连接数/GOMAXPROCS 自适应；保留 `StopTimeout` 总预算。
2. `closingClients` 升级为状态（queued/running/closed），worker 退出后才删除标记；Stop 重试等待在途 worker/closeDone，超时返回 ctx 错误而非“not closed”。
3. 用户 `OnClosed`/`OnError` 通知迁移到有界通知队列（类似 connect notifyLoop，已按 Batch 3 #2 实施为 opt-in `StopNotifyMode=async` 有界 notifier/终端槽预准入/两阶段等待，默认 sync 不变）：内部关闭完成与用户回调完成分阶段；Stop 可选择等待/超时；用户回调阻塞本身由使用方负责保证非阻塞/快速返回，框架不承诺强制终止回调，此处仅隔离框架自身关闭流程。
4. 阶段指标：inFlight/closeClients/Shutdown/waitGroup/releaseTask/clearSpaces 耗时与剩余数；Stop 超时记录剩余客户端 ID/数量。
5. connect `WebSocketClientServer.Clients` 改 map/索引或批量重建，Close 并发有界化；减少 O(n²) removeClient。

**验收**：10k 连接 Stop 在配置预算内完成或明确返回剩余数；Stop 重试不因 closing marker 卡死；回调快速返回时用户回调不导致无限 Stop（回调阻塞由使用方负责，框架不承诺强制终止）。

### 8.7 Map 与快照（P2）

> **实施状态：已实施（B22 默认内部优化；公开 `MapBuffer` opt-in）**。已公开 `SnapshotInto`/`RangeInto`（锁内快照、锁外可重入回调、复用调用方切片；首期安全加固导出 `MapEntry`、保留 `mapEntry` 别名、复用前清理 `buf[:len(buf)]` 并新增 `CompareAndDelete`）并接入心跳/空间广播热路径；`Map.Range` 默认路径自 B22 起内部通过所属 Map 的 `sync.Pool` 有界复用快照缓冲（容量上限 16384、可独立回滚，见 `p6_profiling.md` §9），公开 `MapBuffer` 仍 opt-in；已提供 opt-in `NewShardedMap`（默认仍单分片，`Server.clients` 可用 `server_clients_shards` opt-in 试点），opt-in `ShardedPool` 独立提供且未接入 Server。

**方案**：
1. 保留公共 `Map.Range` 的全量快照语义（安全、可重入），新增内部 `RangeInto(buf []entry)` 或 `SnapshotPool` 复用切片，供心跳/空间广播等热路径使用。
2. 热点路径避免 `Len()+Range` 双重锁和二次 `[]spaceMember` 分配；一次遍历收集所需字段。
3. 若需要大的键空间，可引入分片 Map（按 key hash 分 N 个 RWMutex/map），但保持 `ws.Map` 公共 API；先评估 `BenchmarkMapRange1000` 和真实广播收益，不盲目重构。

**验收**：热路径 Range allocs 降至 0（使用复用切片）或每个 tick 单次固定分配；10k 心跳/广播 GC 压力下降。

### 8.8 Pool 与 connect 发送（P2）

> **实施状态（2026-12-20，第二批+第一批低风险更新）**。Pool 保留 `taskWrapper` 复用与 O(1) 双向链表等待队列，首期安全加固改为一次性 waiter/channel、`stateCh` 条件广播并移除 waiter/channel/timer free-list 复用（`ctx` 锁外、先释放名额再隔离 panic/日志；Stats/API 不变，分配/延迟取舍见安全方案）；第二批新增 opt-in TaskGuard/checked API（`SubmitGuarded`/`RunGuarded`/`ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`，`ErrReleaseFromTask`/`ErrTuneFromTask`，旧 API 限制不变）；第一批新增 `IsTaskContext` 并接入 `Server.Stop` 状态机前检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不启 goroutine/不计数；旧任务无令牌）。connect 已实现 Stop 有界并发/索引化、心跳帧预计算、发送帧与重连有界通知（普通 256 ring + 终态独立槽位/背压），第二批新增 opt-in `ClientConfig.SendQueue` 异步发送队列（默认关闭，Phase 1 Reject 模式；Batch 3 #3 已补齐 Phase 2 Wait/背压/`SendContext*`/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`，默认仍 Reject/同步；外部直持 `SendMutex`/直写 `Conn` 不兼容），第一批完成锁内 ctx 移出/有界错误通知/慢 OnError 不阻塞/关闭有界等待与宽限/延迟收尾/async benchmark。默认 Pool 仍单锁；opt-in `ShardedPool` 独立提供且未接入 Server。

**Pool**：
- 等待者 channel/timer 复用（per-pool sync.Pool 或预分配 slot）；FIFO 等待队列按分片降低锁竞争；保持 ctx 取消/关闭唤醒语义；以 `BenchmarkPoolSubmit`/`SlotHandoffWake` 对比 11 allocs/op 目标下降。（注：按首期安全方案 0.4.D.2，最终实现**禁止复用 waiter channel**，采用一次性 waiter/channel，因此此项复用未采用、等待分配/延迟较复用方案上升。）
**connect**：
- 评估有界发送队列/写 worker 与根包语义统一（已按 connect Phase 1+2 实施 opt-in `SendQueue`，默认关闭）：至少提供可选异步发送 API，减少回调内同步写对读循环的影响（用户回调本身必须非阻塞/快速返回，回调内阻塞/耗时由使用方负责）。
- `WebSocketClientServer.Stop` 并发关闭 + 索引化 `Clients`，复用 `CloseTimeout` 总预算。

### 8.9 可观测性与持续优化（P2/P3）

> **实施状态（2026-12-20）：已实施（Batch 3 #5 补齐门禁）**。已补充 ServerStats 心跳/Stop/预算/异步广播/索引字段，`ClientStats` 追加对应字段与 connect `SendQueueStats`/`AsyncErrorDroppedCount`，`round8_contract_test` 反射校验 `WSConfig`/`ServerStats`/`ClientStats`/`connect.SendQueueConfig`/`SendQueueStats`/`pool.Stats` 契约；CI 拆分为 lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/vulncheck 并行 job 并新增 nightly（benchstat 固定伪版本/时间门禁/fuzz 60s/goleak/pprof）；`internal/faultpoint`（含热路径 hook）/`internal/goleakutil`（goleak v1.3.0）/`testdata/bench` 固定基线已落地；已提供最小 Health API（`ServerHealth`/`Health`/`HealthHandler`）、`internal/traceparent`、`prometheus` 导出包（含独立 `Histogram`）与 `internal/logsample`；B18b 已完成 root/connect 日志采样单次包装/关键日志 `KeepAttr`/trace 属性与 `internal/lograte` 限频迁移（默认关闭零包装、既有导出文本不变）；日志量/生产观察仍属发布流程项。

- 补充 `Stats` 字段：心跳扫描耗时/到期、广播耗时/失败、Stop 阶段、队列深度/丢弃、重连/通知丢弃、Pool retry。
- 增加 CPU/heap profile + `benchstat` 基线；CI 保留 benchmark smoke（已加 `BenchmarkNewClientMessageWithLimit`），逐步加入心跳/广播/enqueue。
- 日志对高频客户端路径采样/降级，避免日志 I/O 掩盖性能收益。

## 9. 实施任务清单

| 阶段 | 任务 | 文件/模块 | 验收 | 实施状态（2026-12-20） |
|------|------|-----------|------|------------------------|
| Phase 0 | 补齐心跳/广播/enqueue/Stop/Reconnect/Pool 基准与 profile | `benchmark_test.go`、`space_perf_test.go`、`connect/benchmark_test.go`、`internal/pkg/pool/round5_test.go` | benchstat 基线可复现 | 部分实施：root 回调/心跳/Map/空间广播、connect 发送/通知/Stop/异步发送、pool Submit/handoff/ShardedPool/LockSample 与 B19a/B22 基准已入库，CI 已加 smoke；本地 N100 固定环境 `-count=5` 基准/5 组 pprof 已归档（`testdata/bench/b22-final-*`、`profiles/MANIFEST.txt`）；固定 `ubuntu-latest` benchstat 已于 2026-12-29 由 run `52446986163` 生成并由 Nightly run `52459486644` success 关闭（历史待办注记）；真实压测基线/独立 driver/外部签核仍属发布流程项 |
| Phase 1 | callbackScope/goroutine ID 缓存，移除消息回调 runtime.Stack | `safe.go`、`server.go`、`client.go`、`connect/client.go` | 回调基准无 alloc；Stop/Close 语义测试通过 | 部分实施：长期 goroutine 缓存 gid，实测 60–65ns/0 alloc；仍保留 `goroutineSet` 全局锁与 nil scope 回退 |
| Phase 1 | 心跳 `lastSeenNano`、取消每 tick cleanup、异步关闭 | `client.go`、`server.go` | 10k heartbeat 时间/alloc 下降≥3×/≥5×（目标值按实测定） | 部分实施：原子 lastSeen + `RangeInto` 复用缓冲 + 按需清理 + Stats，10k 1.95–2.16ms/819B/0 alloc；默认仍 O(n) 全表扫描，已提供 opt-in `shadow`/`index` 分桶时间轮索引（未默认切换） |
| Phase 1 | 全局预算关闭跳过原子记账、释放走 Add | `client.go`、`server.go` | 入队高并发基准热点消除 | 已实施：预算关闭零原子操作，释放正常路径 Add、边界 CAS；慢消费者字段不变 |
| Phase 1 | Map 热路径复用快照/内部 RangeInto | `map.go`、`server.go`、`space.go` | 热路径 allocs/op=0 或固定 | 已实施（API 公开）：`SnapshotInto`/`RangeInto` 复用切片（首期导出 `MapEntry`、清理旧元素、`CompareAndDelete`）；`Map.Range` 默认路径自 B22 起内部有界缓冲复用（容量上限 16384、可独立回滚，公开 `MapBuffer` 仍 opt-in）；默认单分片，已提供 opt-in `NewShardedMap` 与 `server_clients_shards` 试点 |
| Phase 2 | 空间广播分片队列/错误摘要/共享帧单次计费 | `space.go`、`client.go` | N=1000 广播延迟/分配基线改善 | 已实施：成员快照复用/合并复核/错误上限/同步统一锁域校验/结构化 `*BroadcastRecipientError`；Batch 3 已实现 opt-in 异步广播 7a/认证执行器 7b 与 opt-in 共享帧单次计费（`SharedPayloadSingleCharge`/`frameBudget`）；默认仍同步 O(n)/逻辑计费 |
| Phase 2 | Stop 并发可配/阶段指标/closing 状态机/OnClosed 通知队列 | `server.go`、`client.go` | 10k Stop 有界、重试收敛 | 已实施（Batch 3 #2 阶段 0/1/2）：`StopClientConcurrency`/阶段指标/closingEntry/guarded task ctx 检测、`closeOutcome`/opt-in `StopNotifyMode=async`/终端槽预准入/两阶段等待/`drainCallbacks`、`StopAdaptiveConcurrency`；默认 sync 不变 |
| Phase 2 | connect 有界发送/Stop 索引化；Pool 等待资源与唤醒 | `connect/*`、`internal/pkg/pool` | connect/pool 基准改善，语义不回归 | connect 已实施：`CloseConcurrency`/`clientIdx`/心跳帧/发送分配优化、普通通知 256 ring/终态有界槽、opt-in `SendQueue` Phase 1+2（默认关闭；`FullPolicy=wait`、`SendContext*`、统一 notifier/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`）、关闭有界等待/宽限/延迟收尾；Pool 已实施：O(1) 链表移除、一次性 waiter/channel、`stateCh` 广播、TaskGuard/checked API、`IsTaskContext`+`Server.Stop` 前置检测；仍单锁不分片，一次性等待基准分配/延迟较复用方案上升 |
| Phase 3 | Stats/health/trace/Prometheus、日志采样、泄漏检测 | 公共 API/观测模块 | 可观测性与压测门禁建立 | 部分实施：Stats 已扩展（Stop/心跳索引/预算/异步广播/connect 等）、`internal/clock`/`round8_contract_test`、`internal/faultpoint`（含热路径 hook）、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job 拆分/nightly benchstat/pprof、`testdata/bench` 固定基线、`govulncheck`；最小 Health API、`internal/traceparent`、`prometheus` 导出包（含独立 `Histogram`）与 `internal/logsample` 已实施；B18b root/connect 日志采样/关键日志 `KeepAttr`/trace 属性与 `internal/lograte` 限频迁移已完成（默认关闭零包装） |

## 10. 风险与回滚

- **回调 goroutine ID 缓存**：错误识别重入可能改变 Stop/Close 自等待行为。必须保留 `ErrStopFromCallback`/`ErrCloseInProgress` 回归；若 scope 不可得，保留低频 runtime.Stack 兜底；提供开关逐步上线。
- **心跳结构改造**：时间轮/分片若漏更新 `lastSeen` 会误杀连接；先用双写（旧字段+新原子字段）灰度，测试未认证/已认证/空闲/Ping-only 场景。
- **广播队列**：改变发送顺序/错误聚合可能影响业务；保留旧同步 API 默认行为，新增 opt-in 分发模式；明确慢消费者策略。
- **共享帧预算口径**：`GlobalQueuedBytes`/拒绝阈值会变化；提供文档与兼容开关，避免线上预算误判。
- **Stop 并发**：提高并发可能放大回调/资源竞争；当前保留默认 16 并提供 `StopClientConcurrency` 配置（connect 提供 `CloseConcurrency`），分阶段指标验证（当前仅总耗时/关闭阶段耗时/剩余客户端）。

## 11. 验收指标建议

| 指标 | 优化前基线 | 目标（建议） | 测量方式 | 实施结果（2026-12-20） |
|------|------------|--------------|----------|------------------------|
| 回调热路径 runtime.Stack 调用 | 每消息/回调一次 | 0（无 Stop/Close 活跃） | `BenchmarkCallbackDispatch` + profile | 部分达成：长期 goroutine 缓存 gid，5.4–6.6µs→60–65ns/0 alloc；仍走 `goroutineSet` 分片锁/登记 |
| CheckHeartbeat 10k | 2.7–3.1ms/327KB | 时间/分配显著下降，目标 ≥3×/≥5× | `BenchmarkCheckHeartbeat10000` | 时间 1.95–2.16ms（约 1.3–1.4×），分配 327KB→819B/0 alloc；仍 O(n) 未分片 |
| Map.Range 1000 | 21–23µs/16KB | 热路径复用后 allocs/op=0/固定 | `BenchmarkMapRange1000` / `BenchmarkMapRangeInto1000` | 第五轮历史基线 `RangeInto` ~13.8–14.1µs/8B/0 alloc；B22 起 `Map.Range` 默认内部有界缓冲复用（稳态 0 alloc，见 `p6_profiling.md` §9/§10 与 `b22-final-*`）；公开 `MapBuffer` 仍 opt-in |
| Pool Submit | ~780ns/4 alloc | 不高于当前；等待 wake 的 11 alloc 下降 | `BenchmarkPoolSubmit`/SlotHandoff | 第五轮复用基线 Submit ~664–711ns/1 alloc、SlotHandoff 11→6 alloc；首期安全加固改为一次性 waiter/channel 后分配/延迟上升，当前代码 smoke 基线见 `next_batch_plan.md` §1.1（非正式门禁值）；仍单锁 |
| 广播 N=1000 P99 | 无基线 | 通过新增基准建立，目标不劣于同步版本且随 N 增长更平缓 | `BenchmarkSpaceSendAllN` + 压测 | 基准已入库（关闭成员跳过路径 100/1000/10000≈4µs/44µs/0.86ms，16B）；真实网络 P99 未测，仍同步 O(n) |
| Stop 10k | 固定 16 并发 | 可在 `StopTimeout`/配置预算内完成 | 压力测试 + Stats | 已实现：`StopClientConcurrency`（默认 16）可配 + 阶段指标/closingEntry/guarded ctx 检测、`StopAdaptiveConcurrency`（默认 false）、opt-in async 通知与 `closeOutcome`/两阶段等待；真实 10k 连接压测未作为门禁数据采集 |
