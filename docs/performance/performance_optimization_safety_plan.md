# 高风险遗留性能优化安全方案

> **历史时点快照（2026-12-27，HEAD `c14d6bf` + 专项 profile/限速爬坡未提交改动；历史代码基线 `572fdbd`，B16–B23 已完成；以下未闭环项为当时记录）**：Round 2 B16–B23 已全部实现并提交推送；lockgraph `-check` OK（当时 100 节点 / 56 边 / 157 未解析，历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。当前完成对照：OutboxQueue 单一 owner/Phase 2b、callbackcontrol、lograte/logsample/trace/Prometheus Histogram、Pool 锁采样 opt-in、TLS reload+mTLS-SNI 矩阵、SpaceManager 单一数据源、字段/锁私有化与 live Map 收紧、`ServerMutex` 拆锁（`serverMutex`+`spacesMu`+`heartbeatIndexMu`+`addrMu`+`callbackCfgMu`）、协议 v2 默认 `auto` 优先 v2、畸形帧 `strict` 默认、unauth policy 默认 1045、RemoteAddr/Endpoint 规范化、gin/Kratos 根包移除、旧 Pool API/`SetTask` 移除、`Map.Range` 默认内部缓冲复用（公开 `MapBuffer` 仍 opt-in）、其余 opt-in 保持关闭、NOTICE 定稿；证据见 `testdata/bench/{b22-final-*,b19b-shadow-*,b22-maprange-*,profiles/MANIFEST.txt}`。2026-12-27 已完成独立进程 10k/20k/50k 复测（含性能配置 50k 上限评估通过）、P1-1 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证）与 `loadtest -dial-rate`、P1-2 广播观测/opt-in 批处理与批处理基准、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，`profiles/MANIFEST.txt` 2026-12-27 段）、P2-1 nightly smoke 门禁与 P2-2 本地评估（`Server.Task`/`LegacySelfCallDetection` 已评估无需代码改动）。**仍未实施/未闭环**：P1-2 原始尾延迟目标与默认扇出隔离/架构级取舍评审、迁移说明/回滚演练复核与正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式 release signoff（缺 `release_signoff_v2.0.0.md`）。**2026-12-29/31 更新**：原 P1-2 20ms/100ms 目标已撤销并改按 N100 4 核基线；`ubuntu-latest` 正式基线已由 run `52446986163` 生成（Nightly `52459486644` success）；已有 `release_signoff_v2.1.0.md`；`Map.Range` 回滚演练与迁移复核完成；本地 30m/1h 50k loopback soak、pool16 50k 与 16 组慢消费者矩阵 PASS；5–10% 大消息慢消费者已评估且模板收紧；`release.yml` 实跑 run `52514471246` 5/5 success；**仍待外部**：独立 driver/真实网络/目标硬件、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审。
> **历史时点说明**：本文编写于 2026-12-20（历史基线 `a62472f`/`a1ca29e`，后续 `2df6367` 为 2026-12-23 B8–B15 历史基线）；文中“首期/第二批/第一批低风险/Batch 3 实施状态”及“仍后置/未实施”保留时点记录，最新状态以本状态块、[`remaining_plans_status.md`](remaining_plans_status.md) 与 [`../design/remaining_batches_blockers.md`](../design/remaining_batches_blockers.md) 为准。

- 日期：2026-12-20（2026-12-24 当前状态同步）
- 代码基线：`2df6367`（2026-12-23 历史基线，B8–B15 完成后）；历史基线 `a62472f`/`a1ca29e` 仅用于追溯首期/第二批/Batch 3 提交；**当前基线 `572fdbd`（2026-12-24，B16–B23 已完成）**；代码包含**第二批实现**（Space 同步广播统一校验/收件人结构化错误、Pool TaskGuard/checked API、Connect opt-in `SendQueue` Phase 1 Reject）、**第一批低风险实施**（Gate 0 `internal/clock`/`round8_contract_test.go`、connect 前置修复/有界错误通知/关闭硬化、Pool `IsTaskContext`、`Server.Stop` guarded ctx 检测、Stop 阶段 0 指标/closingEntry）与 **Batch 3 实施**（#1 共享帧单次计费、#2 Stop 阶段 1/2、#3 Connect Phase 2、#5 faultpoint（含热路径 hook）/goleak/benchstat/nightly/CI、#6 心跳分桶时间轮索引、#7a 异步广播与 #7b 有界认证执行器，均已提交），最终以提交内容为准
- 范围：`docs/performance/performance_optimization_analysis.md` 中仍保留的高风险优化项：心跳全表扫描、共享帧预算/引用计数、空间广播同步 O(n)、connect 异步发送、Stop/关闭异步通知、`ws.Map` 分片/快照、Pool 剩余锁与生命周期问题
- 下一批实施方案评审（8 个专项子代理，结论：方向正确、需修改/分批后实施；已按评审修订方案 §7 调整分批路线与契约，已冻结决定见 §7.10/§7.12，§7.11 仅保留原清单历史）见 [`docs/performance/performance_optimization_next_batch_review.md`](performance_optimization_next_batch_review.md)；实施方案见 [`docs/performance/performance_optimization_next_batch_plan.md`](performance_optimization_next_batch_plan.md)（含范围选择、现状证据/基线、API/配置、安全设计、依赖顺序与门禁；可实施批次均已在当前代码落地，Map/Pool 分片已按修订方案实施 opt-in；后续 B8–B15 已实施 `SubmitTask/RunTask`/`SetTaskChecked`、`LegacySelfCallDetection` opt-in、traceparent/Prometheus/logsample、`MapBuffer`、全路径所有权发送/`FramePool` 等；剩余 v2 项/默认化/根包接入见 `remaining_plans_status.md` 与 `remaining_batches_blockers.md`）
- 方式：8 个专项只读子代理并行分析（心跳、空间广播、帧预算、connect 发送、Stop/回调通知、Map、Pool、全局安全门禁），本文件为汇总方案；**0.4.E 首期最小安全子集已提交（`23b1ca8`）；第二批、第一批低风险与 Batch 3（#1/#2 阶段 0-2/#3 Phase 2/#4 收敛版/#5 完整门禁与 faultpoint 热路径 hook/#6 心跳索引/#7a/#7b）均已在当前代码实施（已提交，状态见下方各实施状态与 `next_batch_plan.md` §7.13）；Map/Pool 分片已实施 opt-in（默认路径不变），ReportQueue 已抽取至 `internal/clientstate`；`SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段已实现；B16–B23 已完成多代池租约/旧池释放、字段锁私有化、SpaceManager、协议 v2 默认 `auto` 优先 v2/畸形帧 `strict`、旧 Pool API/`SetTask` 移除与 NOTICE 定稿**
- 冻结决策更新（2026-12-22）：原冻结/延后/主版本项已全部解冻并统一重新规划，见 [`docs/design/unfrozen_plans_replan.md`](../design/unfrozen_plans_replan.md)（P0–P8；公开零拷贝/帧池亦追加解冻纳入 P6-2）；本文中“冻结/后置/延后”表述仅保留为历史方案上下文，当前状态汇总见 `remaining_plans_status.md`
- 总原则：**安全第一**。默认行为、协议、公共 API、错误契约、发送顺序、关闭完成边界保持不变；结构性改动必须经过 `shadow -> opt-in -> 默认` 三阶段，并具备回滚开关、故障注入、race/stress、逐包 100% 覆盖率、benchmark 对比与文档同步。**所有后置结构性优化项必须在对应安全风险已解决并通过安全门禁（shadow/opt-in/回滚/race/覆盖率/基准）后才可实施，不因性能目标牺牲安全。**
- 修订：2026-12-20 红队审查后加入“0.4 红队安全修正”，**后续章节原始方案如与 0.4 冲突，以 0.4 为准**；首期范围收敛为低风险安全硬化并已提交，第二批实施 0.4 允许的 opt-in Phase 1，第一批低风险按 Batch 3 §7.8 实施 Gate 0/前置修复/Stop 阶段 0，Batch 3 其余项已按冻结契约在当前代码实施（#1/#2/#3/#5/#6/#7a/#7b，opt-in/默认不变）；Map/Pool 分片已 opt-in 实施（默认化按 B22 评审保持 opt-in）、`SubmitTask/RunTask`/`SetTaskChecked` 已实现，B17a 多代池租约/旧池释放与 B21b 旧 API/`SetTask` 移除已完成（旧 `LegacySelfCallDetection` 仅为 Deprecated 兼容字段）

## 首期安全加固实施状态（2026-12-20，已实施并提交 `23b1ca8`）

> 口径：本节记录 0.4.E 首期最小安全子集实现状态（**已提交 `23b1ca8`**）；字段私有化已提交（`a62472f`）；第二批、第一批低风险与 Batch 3 实施位于已提交于 `a1ca29e` （见下方“Batch 3 实施状态”及 `next_batch_plan.md` §7.13）。仅明确延后项列在“仍后置/未纳入”与“实际限制”中；历史固定基线见 `testdata/bench/1.25.0-linux-amd64-410ee6f.txt`；当前 2026-12-24 证据见 `testdata/bench/{b22-final-*,b19b-shadow-*,b22-maprange-*,profiles/MANIFEST.txt}` 与 `p6_profiling.md` §10。

### 0.4.E 六项实施结果（与 0.4.E 编号对应）

1. **Map 缓冲/比较删除/helper 封装与 `MapEntry` 导出（已实施）**
   - 导出 `MapEntry[K comparable, V any] struct { Key K; Value V }`；`SnapshotInto(buf []MapEntry[K,V])`/`RangeInto(buf []MapEntry[K,V], fn)` 使用 `[]MapEntry`，包内保留 `type mapEntry = MapEntry` 兼容别名。
   - `SnapshotInto`/`RangeInto` 复用前清理 `buf[:len(buf)]` 可见旧元素（避免缩容/复用残留引用），文档要求调用方下次**原样传回上次返回的切片**（不要截断或改变 len）；nil/零值 Map 同样清理旧元素后返回空切片；不隐式清理整个 `cap`（避免大 cap 小 len 的 O(cap) 开销）。公共 API 保持锁内复制、锁外回调、可重入。
   - 新增 `CompareAndDelete(key K, expected V) bool`：仅 key 存在且存储值与 expected 动态类型相同、可比较且值相等时删除；不存在/类型不同/不可比较（slice/map/func 等）返回 false 且不 panic、不调用任何回调，仅持有 `Map.mu`，nil Map 返回 false。
   - 包内 `snapshotMapInto` 快照 helper；`Space.snapshotMembersInto` 在 `SpaceMutex.RLock` 下本地捕获私有成员表 `s.clients` 后经 helper 获取条目并组装 memberTokens，不再直接访问 `clients.mu/m`；成员/空间表字段已私有化（对外经 `Space.GetClients()`、`Client.GetSpaces()`、`Server.GetSpaces()` 访问），内部关键路径使用局部捕获以消除 TOCTOU。
   - 空间成员缓冲归还时清零完整 `cap`、最多保留 4 个槽位；新增 `maxMemberBufCap = 16384`，超过上限的缓冲清理后直接丢弃。

2. **预算条目状态/下界/重复释放幂等/配置代际记录/强关在途结算（已实施）**
   - 发送预算条目记录 `localBytes`/`globalBytes`/`globalCharged`/`globalServer`，释放按入队时记录归属执行、不读取当前配置或当前 `c.WSServer`（运行期修改 `WSServer` 不泄漏预算）。
   - `subtractLowerBound` 使用下界 CAS：计数不足时不修改计数并计异常，不吞并发合法预留（不下溢为负）；重复释放幂等并计入异常计数。
   - `inFlight` 单槽所有权配合 `finalized`/`claim busy` 状态，覆盖出队到在途窗口，防止该窗口泄漏与双扣；Close/强关/panic 通过 CAS 二选一结算在途帧预算，**不清零/池化仍被 writer 使用的 payload**。
   - 默认逻辑计费保持不变，不默认迁移 `frameBudget`；新增 Stats 字段（nil 安全）：`ClientStats.BudgetAnomalies`/`ForceSettledEntries`，`ServerStats.BudgetAnomalies`/`ForceSettledEntries`。

3. **心跳 `CheckHeartbeat` 单飞 + 同一 `now` 纯谓词 + 定向 owner 删除（已实施）**
   - `CheckHeartbeat` 通过 `heartbeatScanMu` 全程单飞，每次扫描只捕获一个 `now`；判定仍基于同一 `now` 与客户端源时间字段。
   - 仅当注册表 owner 校验通过且本次 `triggerAsyncClose()` CAS 成功时同时递增 `HeartbeatTimeouts` 与 `HeartbeatCloseDispatch`。
   - `cleanupClosedClients` 与 Close 注册表删除使用 `CompareAndDelete` 指针身份校验，防止同 ID 新连接被旧清理误删。
   - 该首期阶段仍为 O(n) 全表扫描；Batch 3 #6 已在后续批次实施 opt-in `shadow`/`index` 分桶时间轮索引（默认 `legacy` 不变，分片轮转仅备选），见下方 Batch 3 实施状态。

4. **重连通知普通 ring + 每会话终态有界槽/背压（已实施）**
   - 普通通知使用固定容量 256 ring，入队/出队/满时淘汰最旧项 O(1)，满淘汰计数为 `DroppedNotifyCount()`。
   - 终态通知使用独立有界队列，由 `ReconnectConfig.TerminalNotifyQueueSize` 配置（默认 64，合法显式范围 1..4096；0 使用默认；负值或 >4096 返回 `ErrConfigInvalid` 配置错误）。
   - 每个会话在建连/创建前预留一个终态槽位（`closeSessionAndReleaseSlot` 先 Close 让真实 OnClose 消费槽位再幂等释放，修复槽位丢失/重复释放）；不合并不同会话 `OnClose`。
   - 槽满时在锁外背压等待释放（`waitForTerminalSlot`）或返回 `ErrReconnectNotifyFull`；`Start` 槽位耗尽返回该错误；重连循环在锁外等待槽位且不消耗重试预算（回退本次 `attempt`）；`CloseContext` 可返回聚合错误（含停止阶段终态入队错误）。
   - 新增 `TerminalNotifyBackpressureCount()`；停止时先排空已入队通知再退出，`notifyDone` 使用 `once`；所有通知/失败/停止日志均移出 `c.mu`/`notifyMu` 锁外输出。

5. **Pool `stateCh+gen`/一次性等待 channel/锁外 ctx/panic 顺序/关闭广播（已实施）**
   - 每次等待创建全新一次性 waiter/channel，取消 waiter/channel/timer 的 free-list 复用；保留 O(1) 侵入式双向链表 FIFO 移除（准入/重试队列）。
   - 使用 `stateCh` 条件广播：关闭、`Tune`、`active` 归零时在锁内关闭并替换新 channel，O(1) 广播唤醒全部等待者；移除 `drainQ`/`drainWaiter`，`waitActive` 直接基于 `stateCh` 重查 `active==0`。
   - `ctx.Done()`/`Err()` 全部在锁外捕获/读取，锁内只做状态裁决与计数/队列操作；`taskWrapper` defer 先释放名额/归还 wrapper，再 recover 任务 panic 并记录日志，logger panic 独立隔离。
   - 公开 API/错误契约/`Stats` 语义保持不变；不做队列分片。**安全取舍**：一次性 waiter/channel 使等待路径分配与延迟相较第五轮复用方案上升，不再声称旧复用基准值适用于当前实现。

6. **生产安全默认与可观测（`ReportQueue` 有界化、默认策略文档、`govulncheck`/泄漏检测 CI）（已实施/文档化）**
   - `ReportQueue` 固定上限 64：满时 `CLOSE_ERROR` 可挤出一条非关键任务保留关键关闭错误；其他错误丢弃新任务并计数（`ReportQueueDropped`）；满日志限频。关闭后/late `reportError` 由单 worker 串行处理，保证 `OnError` 不并发且不阻塞 `Close`。新增 `ClientStats.ReportQueueDropped`。
   - 慢消费者/全局预算默认策略评估结论已同步到 README 生产安全默认与 `docs/performance/performance_optimization_analysis.md`（默认 `max_total_queued_bytes=0` 不启用全局预算、`slow_consumer_max_drops=0` 禁用自动隔离，生产按容量显式配置并监控 Stats）。
   - `.github/workflows/ci.yml` 保留 gofmt/vet/go mod verify/tidy diff/逐包 100% 覆盖率/benchmark smoke/fuzz smoke；root/`connect`/`internal/pkg/pool` 关键并发包执行 `-race -count=3 -shuffle=on`（带 timeout，保留全量 race `-count=1` 一次）。
   - benchmark smoke 解析输出并逐个校验预期基准目标命中（避免重命名后空跑），保留 `-benchmem`；fuzz 自动枚举 root/`connect`/`internal/pkg/pool` 的 `Fuzz` 目标（2s/目标、带 timeout），root 必须存在目标，connect/pool 当前无目标时按跳过处理、新增目标自动纳入。
   - 新增 `Test.*Leak|Test.*Goroutine` 相关用例回归（带 timeout）；该首期阶段尚未引入 goleak；Batch 3 #5 已在后续批次引入 `internal/goleakutil`（goleak v1.3.0 `VerifyNone`/失败 pprof）独立 `leak` CI job。
   - 独立 `vulncheck` job 固定 `govulncheck@v1.1.4`（兼容 go.mod 的 Go 版本）：退出码 3（发现漏洞）阻塞，工具/网络等非 3 错误 warning 不阻塞，并校验不修改 `go.mod`/`go.sum`。
   - README、`example/README.md`、`docs/performance/performance_optimization_analysis.md`、`docs/design/design_refactor_plan.md` 与本文件已同步最终状态/限制（字段私有化与访问器已提交 `a62472f`、首期安全加固已提交 `23b1ca8`、用户回调非阻塞责任、既有 `max_connections` 连接上限与后置项安全门禁）；Stats/README 字段契约测试已在第一批低风险补实现，`internal/faultpoint`/goleak/pprof/benchstat/nightly 已在 Batch 3 #5 实施。

### Batch 3 实施状态（2026-12-20，已提交于 `a1ca29e`；详见 `next_batch_plan.md` §7.13）

- **#1 共享帧单次计费**：`WSConfig.SharedPayloadSingleCharge` 默认 false；`frameBudget` 状态机/claim 位图/强关结算/空间广播资格整场回退、ServerStats 预算字段与测试/基准；默认 logical 路径不变。
- **#2 Stop 阶段 0/1/2**：`StopNotifyMode/Workers/QueueSize/ErrorQueueSize/TimeoutSeconds`、`closeOutcome`、终端槽预准入、固定 notifier/错误队列、两阶段等待/`ErrStopCallbacksPending`、阶段持久化/`drainCallbacks` 前置 `clearSpaces`、`StopAdaptiveConcurrency`/`clamp(GOMAXPROCS*4,16,64)`；默认 sync 行为不变。
- **#3 Connect Phase 2**：`FullPolicy=wait` 有界 FIFO/拒绝/取消/关闭唤醒、`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、`SendQueueStats()`；默认 Reject/同步不变。
- **#5 观测门禁**：`internal/faultpoint`（正常空实现/`ws_faultinject` 构建，生产热路径 hook 已接入状态迁移/入队前后/预算/关闭/worker 唤醒/队列满）、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job 拆分、`nightly.yml`（benchstat 固定伪版本/时间门禁/fuzz/goleak/pprof）、`testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 基线、`round8_contract_test` 扩展 pool/connect 契约。
- **#6 心跳分桶时间轮索引**：`HeartbeatScanMode=legacy/shadow/index`/`HeartbeatScanShards`、单调投影/固定 monoOrigin、分桶时间轮/shadow/index/compat 通道、健康检查/fallback 粘滞/校准/预热状态机与 Stats；默认 legacy 不变。
- **#7a 空间无认证异步广播**：6 个 `SpaceBroadcast*` 配置、`SendAllSpace*Async`/`BroadcastTask`/`BroadcastResult`、有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（同收件人跨广播保序）、Delete/Stop/Close 生命周期、16 个 `SpaceBroadcast*` Stats。
- **#7b 空间有界认证执行器**：`SpaceBroadcastAuthWorkers`/`SpaceBroadcastAuthTimeoutSeconds`（配置错误码 1036/1037）、每 Space 原子 `policyVersion` 与任务绑定 `(authFunc,policyVersion)`、独立有界槽位（只在真实回调返回后释放、残留≤槽位数）、超时/panic/拒绝 fail-closed、槽位耗尽 `ErrSpaceBroadcastAuthCapacity`、无细粒度 sequence gate；同 Space 同一收件人跨广播 FIFO 由每 Space 整任务串行 + 分片 FIFO 保证，任务级 `pendingAuth` 仅计数收敛、`BroadcastTask.Wait` 同 goroutine 重入 `ErrWouldBlock`、挂死回调不阻塞 worker/Stop 收敛、Auth* Stats。
- **验证**：全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .`、`git diff --check` 均通过。
- **已实施 opt-in/内部化**：Map/Pool 分片（`ws.NewShardedMap`/`ws.Map.ShardCount`、`internal/pkg/pool.ShardedPool`）、`internal/clientstate.ReportQueue`；**已补充实施**：`SubmitTask/RunTask`/`SetTaskChecked`、`LegacySelfCallDetection` opt-in、traceparent/Prometheus/logsample、`MapBuffer`、全路径所有权发送/`FramePool`、`Server.clients` 分片 opt-in 试点；B16–B23 已完成多代池租约/旧池释放、P7 默认化证据与 V2-5/V2-6 默认切换（`auto`/`strict`）、v2 破坏性变更（SpaceManager/字段锁私有化/live Map 收紧/gin-Kratos 移除/旧 Pool API 与 `SetTask` 移除）、connect 重连退避 clock、root/connect 日志采样+`internal/lograte`+`prometheus.Histogram`、Pool 锁采样 opt-in、TLS reload+mTLS/SNI 矩阵与 NOTICE 定稿；其余 opt-in 保持关闭；历史时点待办/发布流程项（2026-12-24；2026-12-29 后续：前五项评估/专项 profile 本地补证/回滚演练/ubuntu-latest 基线已关闭或完成，生产长期 shadow/部署侧长稳/正式独立评审仍待）：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff；详见 `remaining_plans_status.md` §2/§4 与顶部当前状态。

### 第二批实现状态（2026-12-20，已落地；已提交于 `a1ca29e`，已提交）

> 口径：本批实现位于已提交于 `a1ca29e` （首期安全加固 `23b1ca8` 与字段私有化 `a62472f` 已提交）；未改 CI/NOTICE；最新 smoke 基线见 [`docs/performance/performance_optimization_next_batch_plan.md`](performance_optimization_next_batch_plan.md) §1.1（当前代码 N100 微基准，非正式 benchstat 门禁值）。默认行为保持兼容（connect 异步发送默认关闭，Pool checked API 仅 opt-in，Space 同步校验保持旧错误文案/上限/跳过语义）。

1. **Space 同步广播统一校验与收件人结构化错误（已实施，按 0.4.B.2 修正）**
   - 根包新增 `BroadcastErrorCategory string`、`BroadcastRecipientError`、`NewBroadcastRecipientError(clientID int64, err error)`、`Error()/Unwrap()/ClientID()/Category()`；类别常量为 `other/auth/not_authenticated/client_closed/client_not_connected/queue_full/queued_bytes_exceeded/write/panic/internal/deleted` 及同值别名 `Unauthorized/Closed/NotConnected/WriteError/SpaceDeleted`。`Error()` 返回底层原文、`Unwrap()` 保留 `errors.Is/As`，并兼容旧 `WebsocketError`（`GetType/GetInfo/GetCategory` 委托内层或安全回退）；单播走统一最终锁域复核（空间 deleted 优先 `ErrSpaceDeleted`，最终复核 token/指针/状态/当前 `requireAuth`，Recheck 广播同样在最终复核 `requireAuth`）；nil 接收者安全。分类基于哨兵/文本启发式（普通无特征错误与部分 panic error 归 `other`，文本含关键字可能被归类，属限制）。
   - 广播逐收件人与单播 `Space.Send/SendBytes/SendText/SendData` 目标校验/发送错误包装为 `*BroadcastRecipientError`；样本上限仍 64 + 汇总文案 `space broadcast: N more recipient errors omitted` + 末尾 `ErrSpaceDeleted`，汇总/删除错误不包装；参数前置错误不包装；关闭/异步关闭静默跳过与顺序不变。
   - 无 `RecheckAuthOnSend` 同步广播在单次锁域 `Client.RWMutex -> SpaceMutex -> Map` 内合并状态/成员/预算/入队并精确复核 token/指针/deleted（新增已持锁 member helper `isCurrentMemberSpaceLocked`）；有 `RecheckAuthOnSend` 保持锁外回调+最终精确复核；`sendCh==nil` 释放全部锁后再同步写；慢消费者上报/错误回调锁外；无新增配置开关/旧路径开关，旧同步发送辅助 wrapper 已清理。
2. **Pool TaskGuard / checked API（已实施 opt-in，按 0.4.D.3 修正）**
   - 新错误 `ErrReleaseFromTask`、`ErrTuneFromTask`；新 API `SubmitGuarded(ctx, task func(context.Context)) error`、`RunGuarded(ctx, task func(context.Context) error) error`、`ReleaseContext(ctx) error`、`ReleaseTimeoutContext(ctx, timeout) error`、`TuneContext(ctx, size) error`（`ctx == nil` 等价 `context.Background()`）。
   - 每任务唯一令牌（池指针 + 原子递增 id + active 标记），任务开始才 active、返回/panic 清理；包装 ctx 保留 Deadline/Done/Err/Value；任务内 checked Release/Tune 立即返回对应错误不自死锁；跨池/逃逸 ctx 按普通外部调用；子协程继承 token 属逃逸风险（任务仍活跃时仍识别拒绝，任务结束后令牌失效）；旧 API 语义/限制不变（旧 Release/ReleaseTimeout/Tune 任务内仍禁止且不检测）；不新增 `Stats`；第一批收敛版 `IsTaskContext` 与 `Server.Stop` 前置检测见下节（未新增 SubmitTask/RunTask、未做池替换治理）。
3. **Connect opt-in 异步发送（已实施 Phase 1 Reject 模式，按 0.4.C.1/C.2 修正）**
   - `SendQueueConfig{Enabled bool; Size int; MaxQueuedBytes int64; WriteTimeout time.Duration; CloseDrainTimeout time.Duration}` 与 `ClientConfig.SendQueue`；`Enabled=false` 默认完全同步旧行为、不启动 worker；启用时默认 `Size=256`、`MaxQueuedBytes=64MB`、`WriteTimeout` 继承/10s、`CloseDrainTimeout=1s`；负值返回包装 `ErrConfigInvalid` 配置错误（`CloseDrainTimeout` 负值复用 `ConfigErrorCodeWriteTimeout`）；构造快照不支持热切换；`ReconnectClient` 每会话独立队列不跨重连复用（初始 AUTH 在 `Listen/Start` 前走同步单写）。
   - `Send*`/`SendData` 返回 nil 表示已入队（帧锁外拷贝/构造）；错误 `ErrSendQueueFull`/`ErrQueuedBytesExceeded`/包装 `ErrClientClosed`（未 Start/关闭/关闭中）/`ErrNotAuthenticated`（未认证）/`ErrAlreadyAuthenticated`（认证进行中重入）；预算含排队+在途，出队/失败清引用释预算，不用 `sync.Pool`。
   - 单写 worker 在 `Start` 启动（未 Start 拒绝且不自动启动）；`SendAuthData` Start 前同步单写，Start 后作为队首屏障等待真实写结果；心跳单 pending 插入不占队列容量/预算、不被满队列拒绝；`Ping/Pong` 保持 `WriteControl` 绕过队列（但 gorilla 内部控制帧与慢写共享控制超时边界）；写错致命关闭清队列/预算/引用、唤醒等待者、关闭连接；排空超时/ctx 取消不 poisoning；关闭门闩→排空（受 `CloseDrainTimeout`/ctx）→强关→worker 退出→`finishClose`→`closeDone` 顺序、重试收敛、重入 `ErrCloseInProgress`；默认同步 Close 行为不变。第一批低风险已完成锁外 ctx、每会话有界 16 槽错误通知（慢 `OnError` 不阻塞 worker/Close，公开 `AsyncErrorDroppedCount()` 可查询，未新增 Stats 结构）、`asyncCloseSession` 有界等待/50–250ms 强制关闭宽限/延迟收尾（`closeDone` 仍晚于 worker 退出）与 async benchmark，详见下节。
   - 原 Phase 1 限制已在 Batch 3 #3 Phase 2 补齐：`FullPolicy=wait`/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes` 有界 FIFO 等待、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、公开 `SendQueueStats()`；默认仍为 Reject/同步语义，外部直持 `SendMutex`/直写 `Conn` 不兼容。
4. **第二批原后置项已在 Batch 3 实施**：Stop 阶段 1/2 异步通知/`closeOutcome`/自适应并发、共享帧 `frameBudget`/物理单次计费、心跳分桶时间轮索引（轮转仅备选）、空间 opt-in 异步广播/认证执行器（7a/7b）、faultpoint（含热路径 hook）/goleak/pprof/benchstat/nightly；**已实施 opt-in/内部化**：Map/Pool 分片、`internal/clientstate.ReportQueue`；**已补充实施**：`SubmitTask/RunTask`/`SetTaskChecked`、`LegacySelfCallDetection` opt-in、traceparent/Prometheus/logsample、`MapBuffer`、全路径所有权发送/`FramePool`；B16–B23 已完成多代池租约/旧池释放、P7 默认化证据与 V2-5/V2-6 默认切换、v2 破坏性变更、connect 重连退避 clock、日志采样/`internal/lograte` 接入与 NOTICE 定稿；每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界；残余仅发布流程项，其余见 `remaining_plans_status.md` §4。

### 第一批低风险实施状态（2026-12-20，已提交于 `a1ca29e`，已提交）

> 口径：以下为 Batch 3 评审修订 §7.8 第一批低风险实施，已提交于 `a1ca29e` （首期安全加固 `23b1ca8` 与字段私有化 `a62472f` 已提交）；未改 CI/NOTICE；默认行为保持兼容（connect 默认同步、Stop 默认 sync、Pool 旧 API/行为不变）。

1. **Gate 0 clock 与契约测试及 #5 门禁（已实施）**：新增 `internal/clock` 包（`Clock`/`Timer`/`Real`/`Default`/`Or`/`Fake`/`NewFake`/`Advance`；无包级可变时钟、显式实例注入；`Fake` 并发安全、`Advance` 负值 panic、timer 按 deadline/seq 触发；`d<=0` timer 下次 `Advance` 触发；已注入心跳索引写/读路径，当时其余生产 `time.*` 尚未批量替换（当前已补 Pool 重试 timer 与 connect 重连退避/稳定期，真实 I/O/context 时间保持系统时间））；新增根包 `round8_contract_test.go` 反射校验 `WSConfig` JSON 字段与 README 配置章节、`ServerStats`/`ClientStats`/`connect.SendQueueConfig`/`SendQueueStats`/`pool.Stats` 契约；Batch 3 #5 已实施 `internal/faultpoint`（正常空实现/`ws_faultinject` 构建及生产热路径 hook）、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job 拆分、`nightly.yml`（benchstat 固定伪版本/时间门禁/fuzz/goleak/pprof）与 `testdata/bench` 基线。
2. **Connect 前置修复（已实施）**：`connect/client.go`/`async_send.go`/`clientServer.go` 的锁内 ctx 方法移出（`Start`、`beginCloseContext`、`CloseContext`、`NewClientConnect`/校验 helper 等锁外捕获）；异步错误改为每会话唯一懒启动有界 16 槽环形通知队列（公开 `AsyncErrorDroppedCount()` 可查询，未新增 Stats 结构；满时淘汰最旧、日志限频（首次及每64次），异步日志由容量8有界队列处理，最新错误仍保留；慢 `OnError` 不阻塞发送 worker/`Close`/`closeDone`；错误仍经 `OnError`/Close 结果/`closeReason` 可见；通知回调内重入 Close 返回 `ErrCloseInProgress`；同步模式保持同步上报）；`asyncCloseSession` 有界等待 worker 退出（排空受 `CloseDrainTimeout`/ctx 约束；强制关闭后 50–250ms 宽限且受未到期 ctx deadline 进一步收紧；宽限内未退出由唯一收尾协程等待 worker 真正退出后完成 `finishClose`/`closeDone`，`closeDone` 仍晚于 worker 退出；重试等待 `closeDone` 收敛）；新增 async send/close/error-notify benchmark（不编造数值）。
3. **Pool `IsTaskContext`（已实施）**：公开纯查询 `(*Pool).IsTaskContext(ctx context.Context) bool`：nil Pool/ctx、普通外部 ctx、跨池令牌、任务结束/panic/取消跳过/提交失败逃逸 ctx 返回 false；派生 ctx 在任务活跃期保留父令牌（含继承 ctx 的子协程）返回 true；不改变状态、不关闭/等待池、不启动 goroutine、锁外调用 `ctx.Value`。旧 API/限制不变、不新增 Stats。
4. **`Server.Stop` 自调用检测（已实施收敛版）**：`Stop(ctx)` 在状态机前检查当前 `GetTask().IsTaskContext(ctx)`，命中返回 `internal/pkg/pool.ErrReleaseFromTask`（根包未导出同名公开别名），不置 stopping/不关闭 `stopCh`/不启动 goroutine/不累计 `StopAttempts` 或阶段指标/不聚合；派生 guarded ctx 同命中，逃逸/跨池/普通/旧任务 ctx 走正常 Stop；用户回调重入仍 `ErrStopFromCallback`；旧 `Submit`/`SubmitContext`/`Run` 无令牌，任务内 Stop 仍依赖 `StopTimeout`。
5. **Stop 阶段 0 指标与 `closingEntry`（已实施，默认行为不变）**：`ServerStats` 新增 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued`；`StopAttempts` 仅实际进入 `stopAttempt` 时累计，`StopLastErrorStage` 记录最近失败阶段（`precheck`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`）成功清空，失败后未执行阶段不刷新耗时；`closingClients` 升级为私有 `map[int64]*closingEntry`（done/state queued|running/startedAt），仅 worker 退出后删除并关闭 done；默认 Stop/Close 状态机/错误聚合/重试不变。
6. **测试/验证**：新增 `internal/clock/clock_test.go`、`round8_contract_test.go`、`internal/pkg/pool/safety_isctx_test.go`、`round9_stop_phase_test.go`、`connect/async_send_hardening_test.go`、`connect/async_send_phase2_test.go`、`connect/close_batch_test.go`、`shared_frame_budget_test.go`、`heartbeat_index*_test.go`、`stop_notify*_test.go`、`space_async*_test.go`、`space_async_auth_test.go`、`faultpoint_hooks_test.go`、`internal/pkg/pool/faultinject_test.go`、`connect/faultinject_test.go` 与相关基准。当前代码验证记录：全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .`、`git diff --check` 均通过。`round8_contract_test.go` 已覆盖 `pool.Stats`/`SendQueueConfig`/`SendQueueStats`；`round9_stop_phase_test.go` 固定 sleep/白盒状态注入已在 B15 移除并改行为断言，P8-2 非根包测试治理已完成。

### 字段私有化与访问器（已完成并提交 `a62472f`）

- `Space`：`Name` -> 私有；新增 `GetName() string`、`SetName(name string) error`（等同 `Rename` 事务语义）；`Clients` -> 私有；新增 `GetClients() *Map[int64, *Client]`、`SetClients(*Map[int64, *Client])`；`SpaceAuth` -> 私有；已有 `SetSpaceAuth`，新增 `GetSpaceAuth() SpaceAuth`；`FatherSpace` -> 私有；已有 `SetFatherSpace`/`SetFatherSpaceChecked`，新增 `GetFatherSpace() *Space`。
- `Client`：`Spaces` -> 私有；新增 `GetSpaces() *Map[string, *Space]`、`SetSpaces(*Map[string, *Space])`。
- `Server`：`Spaces` -> 私有；新增 `GetSpaces() *Map[string, *Space]`、`SetSpaces(*Map[string, *Space])`；`Task` -> 私有；新增 `GetTask() *pool.Pool`、`SetTask(*pool.Pool)`。
- 语义边界：getter 返回内部并发安全 `*ws.Map` 指针用于兼容/查询，但成员/空间关系仍必须通过 `Join`/`Exit`/`DeleteClient`/`JoinSpace`/`DeleteSpace` 等事务 API 维护，直接修改 Map 元素仍可能绕过成员不变量；setter 在相应内部锁下替换字段（nil 安全），属于低层设置器。`Space.SpaceMutex`、`Client.Name`/`Status`、`Server.Config` 等不在本轮私有化范围，仍为导出字段。
- 字段私有化与访问器已随 `a62472f` 提交；首期安全加固已随 `23b1ca8` 提交；第二批实现与第一批低风险实施位于已提交于 `a1ca29e`。

### 工作树验证

- 首期安全加固批次（已提交 `23b1ca8`）：`gofmt`/`go vet` 通过；全量 `go test ./...` 所有包覆盖率 100%；全量 `go test -race -count=1 -shuffle=on ./...` 通过；CI benchmark smoke 通过。
- 第二批与第一批低风险（已提交于 `a1ca29e`）：新增/更新测试覆盖 Space 同步统一校验与结构化错误、Pool TaskGuard/`IsTaskContext`、Connect `SendQueue` 及错误通知/关闭硬化、Stop 阶段 0/closingEntry/自调用检测、Gate 0 clock/契约；既有验证记录为 `gofmt`/`go vet`、全量 `go test ./...`（所有包 100% 覆盖率）、全量 `go test -race -count=1 -shuffle=on ./...` 与 benchmark smoke 通过；本轮文档更新后已复跑全量 `go test ./...`、`go test -race -count=1 -shuffle=on ./...`、契约测试与 `git diff --check` 通过（未改代码/CI/NOTICE；未采集/编造新 benchmark 数值）。
- 第二批文档同步（2026-12-20）：当前代码改动包含第二批与第一批低风险 Go/测试（已提交于 `a1ca29e`）及本轮文档；已按最新评审更新范围、基线引用与一致性措辞并执行过期/矛盾描述 grep 检查；首期/字段私有化提交见上。

### 仍后置 / 未纳入本批（按 0.4 红队修正；Batch 3 评审修订后的范围以 `next_batch_plan.md` §7 为准）

- 心跳分桶时间轮索引（#6）已实施（opt-in：默认 `legacy`、`shadow` 先比对、`index` opt-in；`internal/clock` 已注入心跳写/读路径，健康检查/fallback 粘滞/校准/预热状态机与 Stats 按 `next_batch_plan.md` §7.10.4/§7.10.5/§7.13；分片轮转仅备选/基准对照未单独实现）；高连接数下 `legacy` O(n) 扫描 CPU 属预期/正常现象，连接规模由已有 `WSConfig.MaxConnections`（JSON `max_connections`，默认 10000，含 pending 预留，升级前 `reserveConn` 原子配额校验、`tryRegisterClient` 复核，负数校验失败）限制。
- 共享帧 `frameBudget` 引用计数/物理单次计费（#1）已实施：opt-in `SharedPayloadSingleCharge`（默认 false 保持逻辑计费）、状态机/claim 位图/强关结算/Stats，见 `next_batch_plan.md` §7.10.1/§7.13。
- 空间 opt-in 异步广播/认证执行器（#7a/#7b）已实施：Server 级 `SendAllSpace*Async`/`BroadcastTask`/`BroadcastResult`、有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（同收件人跨广播保序，无细粒度 sequence gate）、Delete/Stop/Close 生命周期、16 个 `SpaceBroadcast*` Stats；7b 有界认证执行器固定槽位/超时 fail-closed/`policyVersion`/`ErrSpaceBroadcastAuthCapacity`/`ErrWouldBlock`/Auth* Stats；默认关闭旧同步 API 不变，见 `next_batch_plan.md` §7.12.2/§7.13。
- Stop 异步通知队列/`closeOutcome` 阶段拆分/自适应关闭并发（#2 阶段 0/1/2）已实施：默认 sync 保持原边界，opt-in `StopNotifyMode=async`/有界 notifier/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`/`StopAdaptiveConcurrency`；配置与语义见 `next_batch_plan.md` §7.10.2/§7.10.3/§7.13。
- Map/Pool 默认路径仍单锁/单池；opt-in 分片能力已提供（`ws.NewShardedMap`/`internal/pkg/pool.ShardedPool`），默认启用需 profile/基准证明。
- Pool TaskGuard 后续生态：Server `SubmitTask`/`RunTask`/`SetTaskChecked` 已实现，B17a 多代池租约/旧池释放、B21b 旧 Pool API 与 `SetTask` 移除已完成（`LegacySelfCallDetection` 仅为 Deprecated 兼容字段）；`IsTaskContext` + `Server.Stop` 前置检测已实施；当前任务内自调用保护统一由 `SubmitGuarded/RunGuarded` + `ReleaseContext/ReleaseTimeoutContext/TuneContext`/`TaskContextPool` 提供。
- connect Wait/背压等待/逐帧异步错误回调与 Close/Stop 整合（#3 Phase 2）已实施：`FullPolicy=wait` + `WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes` 有界 FIFO 等待/拒绝/取消/关闭唤醒、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、公开 `SendQueueStats()`；默认 Reject/同步不变，外部直持 `SendMutex`/直写 `Conn` 不兼容，见 `next_batch_plan.md` §7.12.1/§7.13。
- `faultpoint`（含生产热路径 hook）/goleak/pprof/benchstat nightly/CI 拆分已在 #5 实施；**仍未实施/延后**：`govulncheck` 之外的依赖/安全扫描扩展、每 IP 限流（按第 14 节由使用方定义/不属框架实现）；`internal/clock` 已注入心跳索引路径、Pool 重试 timer 与 connect 重连退避/稳定期（其余真实 I/O/context 时间保持系统时间）；B16–B23 其余可选/默认化项已完成，待办/发布流程项（不限于范围外四项）见 `remaining_plans_status.md` §4/§5。

### 实际限制（避免误读为已实现能力）

- 心跳默认 `legacy` 仍为 O(n) 全表扫描；`shadow`/`index` 为 opt-in 分桶时间轮索引（默认保持 legacy），无 `index` 默认化；高连接数下 O(n) 心跳扫描 CPU 属于预期/正常现象；使用已有 `WSConfig.MaxConnections`（默认 10000，含 pending 预留、升级前原子配额校验、<0 校验失败）限制连接规模，生产按容量配置，无需新增重复配置项。
- 已提供 opt-in `frameBudget`/共享帧单次计费（`SharedPayloadSingleCharge=false` 默认逻辑计费未迁移）；预算结算不等于 payload 生命周期结束（writer 未退出前不清零/池化）；connect 异步队列同样不使用 `sync.Pool`。
- 旧同步广播仍在调用方 goroutine O(n) 执行且默认按逻辑收件人计费；已实现同步单锁域组合校验与结构化 `*BroadcastRecipientError`（类别依赖哨兵/文本启发式、汇总与删除错误不包装）；Batch 3 已提供默认关闭的异步广播（7a）与有界认证执行器（7b）、opt-in 共享帧单次计费（`SharedPayloadSingleCharge`/`frameBudget`/claim 位图/强关结算/Stats）。
- connect 默认仍为同步写；opt-in `ClientConfig.SendQueue`（默认关闭，`Enabled=false` 零热路径开销不启动 worker）已实现 Phase 1 Reject 与 Phase 2：预算含排队+在途、单写 worker 在 `Start` 启动、AUTH 队首屏障、心跳单 pending、`Ping/Pong` 保持 `WriteControl`；有界 16 槽错误通知（`ErrorNotifyQueueSize` 可扩展）串行承载 `OnError`/`OnAsyncSendError`/聚合 `SendFailure`、关闭有界等待/50–250ms 强制关闭宽限/延迟收尾（`closeDone` 晚于 worker 退出）；`FullPolicy=wait` 有界 FIFO 等待/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`、`SendQueueStats()`；外部直持 `SendMutex`/直写 `Conn` 不兼容，每重连会话独立队列不跨重连复用。
- 默认 sync 模式下 `OnClosed` 仍按当前契约同步执行；已实现 opt-in `StopNotifyMode=async` 有界通知/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`、`closeOutcome`/`drainCallbacks` 与 `StopAdaptiveConcurrency`（默认 false），Stop 阶段 0 指标/closingEntry/guarded task ctx 检测保留；所有用户回调必须非阻塞/快速返回，回调内阻塞/死锁/耗时由使用方负责保证，框架不承诺强制终止回调。
- 默认路径无 Map/Pool 分片（opt-in 分片能力已提供）；Pool 默认仍为单池锁，关闭/Tune 通过 `stateCh` O(1) 广播但单槽释放等仍按设计唤醒。
- Pool 旧 `Release`/`ReleaseTimeout`/`Tune` 已于 V2-12/B21b 移除（`LegacySelfCallDetection` 仅为 Deprecated 兼容字段、默认 false 无行为影响）；当前任务提交/执行仅 `SubmitGuarded`/`RunGuarded` + checked API `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`（任务令牌池指针+原子 id+active，任务开始才激活、结束/panic 清理，任务内自调用立即返回 `ErrReleaseFromTask`/`ErrTuneFromTask`；跨池/逃逸 ctx 按外部调用；子协程继承 token 属逃逸风险，任务仍活跃时仍识别拒绝，结束后失效）；`IsTaskContext` 接入 `Server.Stop` 状态机前检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不关闭 stopCh/不启动 goroutine/不累计指标/不聚合）。
- `ReportQueue` 固定容量 64，仅 `CLOSE_ERROR` 属于可挤出非关键任务的关键错误；队列满时其他新错误被丢弃并计数（不是无损队列）。
- Pool 安全加固采用一次性 waiter/channel，基准分配/延迟相较第五轮复用方案上升，这是消除陈旧信号 ABA 的安全取舍；本文件不提供未实测的新基准数值，旧复用基准不再代表当前代码。
- CI 已拆分 lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/vulncheck 并行 job 并新增 nightly（benchstat 时间门禁/fuzz 60s/goleak/pprof）；`internal/goleakutil` 提供 goleak v1.3.0 `VerifyNone` 与失败 pprof，fuzz 自动枚举 root/connect/pool；`internal/faultpoint` 提供正常空实现与 `ws_faultinject` hook 构建（生产热路径 hook 已接入）；`testdata/bench` 保存固定基线。

## 0. 总则与统一门禁

### 0.1 强制锁序与锁域

只允许以下嵌套方向，同一类锁（多个 Client/Space/Map shard）禁止互相嵌套：

```text
spaceRelationMu / Server.spaceRelMu
  -> Server.startMu? (仅 startMu -> ServerMutex，禁止反向)
  -> ServerMutex -> Map.mu
  -> Client.RWMutex -> SpaceMutex -> Map/Clients.mu
```

- Map 内部锁、`closingMu`、`closedErrMu`、`onConnectMu`、`authMu`、Notify 队列锁、`reportMu`、`notifyMu` 均为叶子锁：持锁期间禁止用户回调、网络写、日志 I/O、阻塞 channel、`ctx.Done()/Err()`（自定义 Context 可能阻塞/重入）和等待其他 stage。
- `goroutineSet` 分片锁只做短暂 `add/leave/contains`，不得持锁执行任何业务逻辑。
- Connect 包：`s.mu -> s.RWMutex`、`s.mu -> closeWorkerMu`；`reportMu -> SendMutex -> RWMutex`；`reportMu -> c.mu -> notifyMu`。`SendMutex` 仅保护网络写。
- Pool：`p.mu` 为叶锁；禁止持锁执行任务、调用 logger、`ctx.Err` 或阻塞操作。
- 复用缓冲（心跳缓冲、空间成员缓冲、同步快照缓冲）只允许在 `defer` 中 `clear` 后归还；不得把池中切片暴露给外部或跨越同步调用生命周期。

### 0.2 统一的不变量与防御原则

1. **用户回调锁外执行 + panic 隔离 + 非阻塞责任**：`OnAuth/OnConnect/OnClose/OnClosed/OnError/OnBinary/OnText/OnPing/OnPong/SpaceAuth/OnHandshake/AuthProvider/异步错误回调` 一律不持内部锁；panic 经统一 recover 转错误/计数；回调内重入 `Close/Stop/Join/Exit/Send` 返回既有哨兵（`ErrStopFromCallback`、`ErrCloseInProgress`、`ErrStopFromClientCloseCallback` 等）且不自等待。**所有用户回调必须非阻塞且快速返回，回调内部阻塞、死锁或耗时由使用方负责保证；框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力，不承诺强制终止回调。**
2. **关闭与超时**：状态只前进（`* -> CLOSEING -> CLOSED`）；清理 exactly-once；完成通道在最终清理和约定回调边界后关闭；超时只约束“等待”，不取消后台清理；重试必须能等待/收敛在途 worker。任何超时路径必须配“超时后继续完成/重试成功”的测试。
3. **有界性**：所有新增队列同时限制条目数与字节数；禁止每消息/每收件人/每通知 `go func()`；禁止无界切片，包括终态通知（终端槽预准入；槽位耗尽/超时返回明确背压错误或按同客户端安全合并计数并保持有界，不采用在关闭 worker 内联执行用户回调的降级方案）。
4. **预算守恒**：`reserved == queued + in_flight`，永不为负；每次成功预留恰好释放一次；失败/panic/强关/排空/重复释放路径必须幂等且不得吞掉并发合法预留。
5. **兼容优先**：旧同步 API/返回 `[]error`/错误文案/样本上限 64/`GlobalQueuedBytes` 默认口径/`Clients` 顺序不保证/`Map.Range` 快照可重入/`Close/Stop` 默认同步完成边界/`EnableTextCustom`（已于 2026-12-23 P4-6 移除，旧键由严格 JSON 拒绝）等兼容项按对应阶段策略处理。口径变化必须 opt-in + 文档 + 回滚。
6. **可观测性**：新增字段只追加 `ServerStats/ClientStats/connect Stats/pool.Stats`；热路径只做原子计数，不写日志；丢弃/不匹配/超时日志限频且脱敏（不输出 token、URL 查询串、payload）。
7. **模式开关在构造时固定**：`legacy`（默认）/`shadow`（只比对决策，不双执行网络写或用户回调）/`new`（opt-in）。运行中不热切同步/异步或扫描器，回滚通过重启生效。

### 0.3 工程门禁与测试规范

- **每个优化项合并前必备**：不变量/状态机/锁序文档、legacy/shadow/new 开关与回滚用例、故障注入测试、`-race` 多轮与 `-shuffle`、逐包 100% 覆盖率、同机 benchstat 前后对比、README/设计文档同步。
- **避免白盒掩盖 bug**：禁止新增对 `memberTokens/sendCh/notifyQueue/pool.active/closingMu` 等私有状态的直写来“补覆盖率”；新测试必须断言公开行为/返回值/错误链/统计/回调次数与顺序/完成边界。旧白盒测试在涉及修改时迁移为行为路径 + 更强守恒断言。
- **禁止固定 sleep 做同步**：使用 ready/release channel、WaitGroup、条件通知、可控时钟/随机源；`waitFor` 仅允许作为 liveness 上限。
- **故障注入设施**（Phase 0 建立，生产零开销）：内部 `clock` 接口（`Now/Since/NewTimer/NewTicker`，测试 fake，默认真实时钟）；`internal/faultpoint` 空实现 + `//go:build ws_faultinject` 可注册 hook；仅用于状态迁移/入队前后/出队前后/预算预留后/worker 唤醒等边界；不新增公开测试 API。
- **CI 增强**：保留 `gofmt/vet/mod verify/go mod tidy -diff`、逐包 100% 覆盖率与无 statements 包测试检查；race 改 `-count=3 -shuffle=on`（关键并发测试可额外 `-count=20`），记录 shuffle seed；benchmark smoke 校验正则确实匹配到目标并增加前后 `benchstat`（PR 至少 allocs 不回退，时间阈值放稳定 runner/nightly）；fuzz 枚举 `./...` 所有包（PR 5s/nightly 60s）；增加 goleak/pprof 泄漏检查与故障注入 Job；增加 Stats/配置/README 字段契约轻量检查，防止文档漂移。
  - **首期落地口径（按 0.4.D.4 收敛，避免脆弱/超时门禁）**：全量 race 至少一次；仅 root/`connect`/`internal/pkg/pool` 关键并发包做 `-race -count=3 -shuffle=on`（带 timeout）；fuzz 选 root 全枚举 + connect/pool 存在时自动枚举，当前 2s/目标；benchmark smoke 解析输出确认目标存在；`govulncheck` 固定兼容 Go 版本并在独立 job 运行；不引入新依赖模块、不伪造 goleak/Stats 契约门禁，完整 goleak/pprof、faultinject、benchstat/nightly 后置。

### 0.4 红队安全修正（优先于后续章节的初始方案）

> 以下为对各未实施结构性方案做安全红队审查后的修正与降级决定；核心原则是**缩小首期范围、删除会破坏不变量的机制、所有异步/索引必须有唯一裁决与有界准入**。本节结论优先，后续章节中冲突的初始描述按本节修正执行。

#### A. 心跳与清理（修正 §1）

1. **阶段顺序调整**：Phase 1 首选仅实施 `CheckHeartbeat` 单飞（后台循环与显式调用互斥/单飞，避免并发扫描重复关闭/计数）、同一 `now` 纯谓词、定向 owner 比较删除、保留 legacy 路径；**分片轮转快照仅作未来内部优化/基准对照，不单独实现**；分桶时间轮/桶级最小堆索引降级为私有 opt-in 备用，不默认启用。
2. **若实施索引必须满足**：
   - 注册/删除/`SetAuth` 的索引变更统一在 `ServerMutex` 下完成；`SetAuth` 持 `Client.RWMutex` 时**不得**获取索引锁，只递增原子 `authEpoch`，释放 Client 锁后由 owner helper/有界 dirty 队列立即 rearm 新候选 deadline（认证后新截止更早时必须降低 deadline，不等待旧候选；`authEpoch`/token 校验丢弃迟到操作），消除反向锁序且避免漏判。
   - registrationToken 使用非零单调世代号，溢出时拒绝/全量重建；删除必须 owner 比较（`CompareAndDelete`/锁内指针身份），绝不按 ID 无条件 `Del`，防止同 ID 新连接被旧清理误删。
   - 桶条目使用侵入式链表/数组 O(1) 增删，堆仅保存桶 deadline（规模≤桶数，不按连接数做 log n 堆操作）；设置硬上限+定期 compact，避免注册/断开 churn 导致旧项内存 DoS；rearm 前校验旧项与 authEpoch/token。
   - Index epoch 使 fallback 前在途索引操作失效；同轮使用 claimed 集合去重，超时计数只由唯一权威路径递增；fallback 不重复触发关闭/Stats。
3. **时间源统一**：所有时间读写路径（`reciveData/updateHartBeat`、`ConnectTime`/`authDeadline` 的 `setAuthDeadline`/`ensureAuthDeadline`/`SetAuth` 与扫描）必须使用同一实例级注入 clock，**不得**写入端 `time.Now`、扫描端 fake clock 混用；Server 构造时捕获固定 `monoOrigin`（索引重建/配置变化不改变），客户端内部以相对 `monoOrigin` 的单调纳秒投影字段（`lastSeenMonoRel`/`authDeadlineMonoRel` 等）参与索引判定，不得从 wall-clock `lastSeenNano`/`UnixNano` 重建单调时间；公开 `ConnectTime`/`HeartbeatTime` 保留兼容语义，缺单调投影的手工/测试客户端走显式 legacy 兼容通道。legacy/shadow/index/SetAuth 复用同一共享谓词 `heartbeatDeadlineRel(c, nowRel)`（正常客户端以内部单调投影字段为准：未认证 `authDeadlineMonoRel`/`ConnectTimeMonoRel+AuthTimeoutSeconds`，已认证 `lastSeenMonoRel`/`HeartbeatTime`+timeout；手工兼容通道用公开 `ConnectTime`/`HeartbeatTime`/`lastSeenNano` 字段+注入 clock），判定使用同一捕获的 `now`；正常 NTP wall-clock 回拨不影响 Go 单调读数，自定义 Clock 违反只前进契约按 `next_batch_plan.md` §7.10.4/§7.10.5 走 sticky legacy fallback（不执行关闭/重排/重建），不进入自动循环 fallback。
4. **影子与 Stats**：影子模式只比对纯谓词集合，不写状态/不改 `HeartbeatTimeouts/CloseDispatch`；既有 Stats 字段含义不变；不引入全局时钟。
5. **定向清理**：所有清理路径先校验 owner/身份再删除，防止同 ID 重连误删。

#### B. 预算与空间（修正 §2/§3）

1. **预算首期只做硬化，不默认迁移 frameBudget/claim 架构**：
   - 条目状态 CAS `queued -> writing -> released` 与预留记录（是否占用全局、配置代际、字节数）；出队到登记在途帧的窗口必须由同一所有权表/状态机覆盖，Close 强关结算与 writer 后到释放二选一。
   - 释放统一走唯一所有权（claim/entry），带下界检查且重复释放幂等，禁止“减法后钳制 0”吞掉并发合法预留；释放不读当前配置；修复手工构造/配置变更错配。
   - **预算结算不等于 payload 生命周期结束**：writer 未真正退出前禁止池化/清零/覆盖 payload；payload 必须存活到 writer 返回（即使 Close 已结算预算）。
   - 共享帧物理单次计费后置为独立 opt-in：不按收件人数分配 `[]frameClaim`；只用 `frameBudget` 引用计数 + 广播协调者基准引用；全局预留先完成或严格反向回滚；claim 引用在条目对 writer 可见前增加；仅 CAS 1→0 释放一次全局；禁止帧/claim/payload 池化。
2. **空间同步组合校验修正**：
   - 禁止持有外层锁后再调用会重新加锁的 `isCurrentMember/Map.Get`（会递归 RLock 遇写者死锁）；提供包内“已持锁”helper 并保持锁序 `Client.RWMutex -> SpaceMutex -> Map`；最终始终精确 token/指针/删除复核，版本快速判断只作预检、不得替代 token 校验。
   - 严格保持原检查顺序与错误优先级（关闭/异步关闭跳过优先于认证/预算），`sendCh==nil` 分支不得持锁执行网络写；错误包装/样本顺序/文案兼容。
3. **异步广播/认证执行器拆为更后置的独立项目**：首期不做每空间 dispatcher/无界 worker；若推进，必须 Server 级固定 worker/队列 + 最大空间数上限 + 整任务准入预占（不允许部分派发）；阶段 1 禁止带认证回调的异步发送；认证槽位只在回调**真实返回**后释放并计入有界残留（超时不释放槽位、不放行，槽位耗尽失败关闭）；payload/任务快照所有权独立且不复用同步 4 槽池；Delete/Stop 锁外 detach，不等待挂死回调；初始限制回调内捕获任务/Wait，`Wait` 重入返回明确错误。

#### C. Connect 与 Stop/通知（修正 §4/§5）

1. **Connect 异步发送默认不做**：若做仅作为显式 opt-in 新 API/配置，并声明外部直接持有公开 `SendMutex`、直写 `Conn` 与异步模式不兼容；内部 session gate 为唯一写者，AUTH 必须是队列第一条屏障或认证先于 worker 启动；Start 后认证需先启动 worker 再等待真实写结果，避免自等待；未认证拒绝业务发送；回调不在 worker 同步执行。
2. **Close 排空顺序修正**：`beginClose` 先清空 `Conn` 会导致排空写失败；必须拆分“关闭门闩（拒绝新入队）”与“底层连接访问/关闭”：门闩关闭 → 排空（区分写超时与排空总预算，不把排空剩余预算误判为致命写错误）→ 超时/取消硬关 `Conn` 打断阻塞写 → 等 worker 退出 → 回调/清理 → 关闭 `closeDone`；重试只等待/继续收敛，不重复 finish；`closeDone` 必须晚于 worker 退出；等待/`Wait` 必须注册关闭唤醒防挂死。
3. **重连通知队列修正**：普通通知固定 ring O(1) 淘汰计数；终态**不得合并不同会话的 `OnClose`**（会丢失会话语义）；终态槽位按会话预留且有界，满时在创建新会话前显式背压/返回错误，不能静默合并或无限 append；`notifyClosed/stopped` 与入队同一锁域；队列满时绝不在持有 `c.mu` 下阻塞等待，`stop` 先释放/避免长持锁。
4. **删除“终态内联降级到关闭 worker”**：内联执行未快速返回的 `OnClosed` 会占用 `StopClientConcurrency` worker 并可能耗尽关闭并发（用户回调须非阻塞/快速返回，回调阻塞由使用方负责）；改为固定有界通知 worker + **关闭前终端槽位预准入**：进入客户端关闭流程前先预留终端回调槽（等待受 Close/Stop 预算约束，超时返回明确错误），回调完成后释放；槽位不足不丢弃已提交终态，返回背压/超时错误。错误队列不按 `(id,event)` 合并丢错误链，保留首个致命错误 + 有界样本 + 计数；回调并发时每客户端仍恰一次，GID 跟踪使用分片集合/每 worker 缓存安全实现。
5. **Stop 阶段状态机修正**：阶段 done 跨重试持久化；并发 Stop 等待当前 attempt；超时/取消不重跑已完成阶段；回调阶段未完成时返回 `ErrStopCallbacksPending`，**不得提前置 stopped 或 clearSpaces**；错误保留原始链（首致命+样本+计数）；`Stop(nil)`/`StopTimeout`/`StopFromCallback` 语义保持；自适应并发默认 off；`closingEntry` 仅 worker 退出后删除且 defer recover；connect Stop 保留 pending/重试/错误聚合，jobs 发送响应 ctx。
6. **Connect 推进顺序**：先实施独立可回滚的严格有界通知环/终态槽 → 再评估 opt-in Reject 发送模式（先无错误回调、无 Wait、认证前拒发）→ 最后才考虑 Wait/通知/CloseContext 深度整合；默认异步化不做。

#### D. Map / Pool / 门禁（修正 §6-§8）

1. **Map 缓冲安全修正**：内部池必须跟踪 `used` 长度，复用/缩容/归还时清理 `[used]` 或 `[newLen:oldLen]`，不能只用 `buf[:0]` 留下旧引用；公共 `SnapshotInto` 无法获知旧 len，只清理 `buf[:len(buf)]` 并文档要求原样传回上次返回切片；若需池化新增显式 `MapBuffer`（Reset/Release，内部管理 used），不隐式清空整个 cap（避免大 cap 小 len 的 O(cap) 性能灾难）。缓冲设容量上限，超限清理后丢弃。导出 `MapEntry` 并保留 `mapEntry` 别名；新增内部 `CompareAndDelete`/快照 helper，避免 `snapshotMembersInto` 双重 RLock 递归；公共 Map 分片放弃默认，仅内部 `Server.clients` 试点且 `shardCount=1` 等价回退、全分片升序全锁快照。
2. **Pool 等待/唤醒修正**：不使用关闭后失效的 `closedCh/zeroCh` 作为唯一裁决；使用 `stateCh + gen` 条件广播（状态变化锁内 close 旧 ch 换新 ch），等待者每次等待使用独立一次性 done channel，**禁止复用 waiter channel**（消除当前/未来 free list 的陈旧信号 ABA）；醒来回锁重查 `active==0/granted/closed`；`ctx.Done()/Err()` 在锁外捕获，锁内只做 `queued->canceled` 或撤销已 grant 并 `active--`+dispatch 下位，彻底消除 select 竞态；关闭 O(1) 广播不遍历；free list 限容；wrapper defer 先释放名额再 recover 日志。
3. **TaskGuard/自调用检测修正**：仅新增 opt-in API（不改变旧 `SubmitContext/Run` 的 ctx 身份/`Value` 语义）；token 含池指针+唯一 id+active 标记，仅 wrapper 传递的 ctx 可识别；子协程继承 token 属逃逸风险需文档禁止；旧 `Release` 任务内自死锁保持文档限制、不声称解决；`Server.releaseTask` 单次捕获 `Task`、禁止在任务内启动 Release 协程；任务内调用 `Stop` 无 token 无法识别，明确不支持/依赖 StopTimeout 有界返回，不启动等待自身的 goroutine。
4. **门禁修正**：clock/faultpoint 每实例注入，禁止全局单例污染并行测试；faultinject 与正常构建分开覆盖率合并，不能为 100% 让生产文件不可达；shadow 只比纯快照不调用真实写/回调；race `-count=3` 仅关键包、fuzz 选定目标，避免 CI 超时；goleak 基线排除 ants 空闲 worker；白盒直写迁移为行为断言后删除；benchmark allocs 硬门槛/时间回归放 nightly；Stats/README 契约测试使用显式白名单；不为新分支删除旧测试或弱化断言。

#### E. 首期最小安全实施子集（已实施，状态见开头）

在不引入上述高风险结构机制的前提下，优先完成：

1. Map 缓冲 `used` 清理/容量上限、`CompareAndDelete`/内部 helper 封装、`MapEntry` 导出（低风险安全修复）。
2. 预算条目状态/下界/重复释放幂等/配置代际记录/强关在途结算（保持默认逻辑计费，不引入 frameBudget 默认迁移与共享池）。
3. 心跳 `CheckHeartbeat` 单飞 + 同一 now 纯谓词 + 定向 owner 删除（分桶时间轮索引按 §7.10.4 后置；分片轮转仅备选）。
4. 重连通知普通 ring + 每会话终态有界槽/背压（不合并不同会话 OnClose，锁外等待），有界错误队列。
5. Pool `stateCh+gen`/一次性等待 channel/锁外 ctx/panic 顺序/关闭广播（先不改公开契约）。
6. 生产安全默认与可观测：`ReportQueue` 有界化、慢消费者/全局预算默认策略评估与文档、`govulncheck`/泄漏检测 CI。

其余心跳索引、共享帧引用计数、空间异步广播/认证执行器、Stop 阶段 1+ 异步通知、connect Phase 2 均已在 Batch 3（#1/#2/#3/#6/#7a/#7b）按冻结契约与安全门禁在当前代码实施（已提交，见 `next_batch_plan.md` §7/§7.10/§7.12/§7.13 与本文开头“Batch 3 实施状态”）；Map/Pool 分片已 opt-in 实施、ReportQueue 已内部化；`SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段、traceparent/Prometheus/logsample、`MapBuffer`、全路径所有权发送/`FramePool` 已实施；B16–B23 已完成多代池租约、P7 默认化证据与 V2-5/V2-6 默认切换及 v2 项（**历史时点待办/发布流程项（2026-12-24）**：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff；**2026-12-29 后续**：Server.Task/LegacySelfCallDetection 评估、专项 profile/FramePool GC profile 本地补证、Map.Range 代码级回滚演练、ubuntu-latest 正式基线均已关闭/完成，见 `remaining_batches_blockers.md` 顶部注记；生产长期 shadow/部署侧 mTLS-SNI 长稳/正式独立评审签核仍待外部完成）。

### 下一批实施方案摘要（Batch 3，2026-12-20，已按冻结契约实施；仅明确延后项未实施）

完整方案、基线/代码证据、API/配置契约、测试矩阵见 [`docs/performance/performance_optimization_next_batch_plan.md`](performance_optimization_next_batch_plan.md)（已冻结契约见 §7.10/§7.12）。建议范围（全部默认行为不变/opt-in 可回滚）：

| 项 | 内容 | 默认/开关 | 依赖/顺序 |
|---|---|---|---|
| 1 | 共享帧预算物理单次计费（`frameBudget` 引用计数、无 claim 槽数组） | `SharedPayloadSingleCharge=false` 默认逻辑计费 | 依赖已完成预算 owner/下界/在途结算；根包先做 |
| 2 | Stop 异步通知 opt-in + 阶段耗时/状态机 + 自适应并发（终态槽预准入、无内联降级） | 默认同步 `OnClosed` 边界；`StopNotifyMode=sync`；自适应并发默认 false | 与 #1 共享 `client.go` 所有权，串行合并 |
| 3 | Connect 异步发送 Phase 2：有界 Wait/背压、异步错误通知、Close/Stop 预算整合 | 默认 Reject/同步不变；新配置 opt-in | 独立 `connect/*`，可与 #1 并行 |
| 4 | Pool TaskGuard 接入 `Server.Stop/releaseTask` 与提交辅助 API | 新 API opt-in；旧 API/限制不变 | Pool 已就绪；根包 `server.go` 与 #2 串行 |
| 5 | 观测与门禁基础：实例 clock/faultpoint、goleak/pprof、benchstat/nightly、Stats/README 契约测试 | 默认真实时钟/空 faultpoint，无业务行为变化 | 独立/门禁前置 |
| 6 | 心跳分桶时间轮索引/桶级最小堆 opt-in（轮转仅备选；`HeartbeatScanMode=legacy/shadow/index`，§7.10.4/§7.10.5） | 默认 `legacy` O(n) 单飞不变；`shadow` 只比对、`index` opt-in | 依赖 #5 clock/基线；根包 owner 与 #1/#2 串行；先 shadow 零差异 |
| 7 | 空间 opt-in 异步广播/分片 worker/有界认证执行器（新 API + `SpaceBroadcastAsyncEnabled=false`） | 旧同步 API/返回不变；异步 API/config 默认关闭；阶段1禁认证回调 | 依赖 #1 帧预算与 #2 Stop/关闭契约；根包 owner 在 #2 后串行；高风险 |

暂不纳入本批默认启用：Map/Pool 分片（opt-in 能力已提供，默认化待基准）、公开零拷贝/帧池（2026-12-22 已追加解冻并纳入 `docs/design/unfrozen_plans_replan.md` P6-2，默认路线仍需安全门禁/证据评审）、每 IP 限流/默认安全策略变更（使用方边界）。**心跳分桶时间轮索引（轮转仅备选）与空间 opt-in 异步广播/认证执行器已按 Batch 3（#6/#7a/#7b）实施（默认关闭/opt-in，见 §7.10.4/§7.7/§7.13）**。用户回调阻塞由使用方负责保证非阻塞/快速返回；字段私有化与 `max_connections` 现状见前述章节。

## 1. 心跳扫描与超时清理（server.go / client.go）

### 1.1 现状风险

- `CheckHeartbeat` 每 tick `clients.RangeInto` 全表快照 + 每连接 `Client.RWMutex.RLock`（`server.go:1134-1226`），命中超时/CLOSED/nil 时还调用 `cleanupClosedClients` 在 `serverLock` 写锁下再次全表 `Range`（`server.go:1231-1248`）。
- 第五轮历史基线 10k 活跃连接约 `1.95–2.16ms/819B/0 alloc`；当前代码 smoke 基线约 `1.42ms/1761B/0 alloc`（见 `next_batch_plan.md` §1.1，非正式门禁值），仍为 O(n) 全表扫描与每客户端锁竞争。
- 活动时间：`reciveData`（`client.go:1779`）、`updateHartBeat`（`client.go:1658-1670`）、HEARTBEAT/PING/PONG/控制帧/认证成功均写 `lastSeenNano`；认证绝对截止不可被续期。

### 1.2 安全不变量

- 未认证连接仍按 `ConnectTime + AuthTimeoutSeconds` 绝对截止判断，**不得**用可更新的 `lastSeenNano`/`lastSeenMonoRel` 延长认证超时；`ensureAuthDeadline`/`setAuthDeadline`/`SetAuth`/心跳扫描必须使用同一注入 clock 与同一共享谓词 `heartbeatDeadlineRel(c, nowRel)`（正常客户端以内部单调投影 `authDeadlineMonoRel`/`lastSeenMonoRel` 判定；手工兼容客户端回退公开字段 `ConnectTime+authTimeout`），禁止不同路径各自 `time.Now()` 导致 shadow/legacy 判定漂移。
- 已认证仅 `CONNECTED` 检查心跳超时；`CLOSEING` 跳过不计数；`CLOSED`/nil/`RWMutex==nil` 走清理而不是 timeout；`timeout <= 0` 回退 5s；比较边界保持 `timeout < now.Sub(source)`；手工构造客户端（`lastSeenNano==0`）回退 `HeartbeatTime/ConnectTime`。
- 已认证 Ping/Pong 可刷新读空闲截止；未认证控制帧不得刷新绝对认证截止。
- 超时仍走 `triggerAsyncClose` 异步关闭；扫描 ticker 内不同步 `Close`，异步关闭路径不等待 `OnClosed` 返回（用户回调自身阻塞由使用方负责，框架不承诺强制终止）；Stop 后注册表无残留 nil/CLOSED；清理不得误删同 ID 新连接。
- `ServerStats` 既有字段含义（尤其 `HeartbeatScanNanos` 为最近一次耗时）保持；新增字段只追加。
- 时钟回拨不得误杀；前跳不得漏判；运行期配置重建立即生效；索引失配不得静默漏掉超时项。

### 1.3 推荐方案：分片分桶时间轮索引 + 懒校验 + legacy 兜底

- 在 `Server` 新增内部 `heartbeatIndex`：按连接 ID 哈希分 64 shard，每个 shard 有独立 `sync.Mutex` + **分桶时间轮（deadline bucket）+ 桶级最小堆** + `map[id]entry`；桶宽/容量/触发/shadow 语义按 `docs/performance/performance_optimization_next_batch_plan.md` §7.10.4 冻结：`bucketWidth = max(1ms, min(effectiveTick, max(minTimeout/4, 1ms)), ceil(maxTimeout/256))`（`effectiveTick=HeartbeatSleepTime` 默认1000ms；超时配置代次变化重建），**不设固定桶数硬上限**（每个非空桶至少有 1 条目，占用桶数≤跟踪条目数/`MaxConnections`），同桶条目用侵入式链表/数组 O(1) 增删，堆只保存桶 key（非按连接堆）；桶 key 为统一注入 clock 的单调相对固定 `monoOrigin` 的有符号 `int64`（`floorDiv(relNs, bucketWidthNs)`，不使用 wall-clock `UnixNano`；缺少单调投影的手工/测试客户端走显式 legacy 兼容扫描通道，不进入索引；自定义 Clock 违反只前进契约则按 §7.10.5 ③ fallback legacy 且本次不执行关闭决策，不做重排/二次范围 fallback）；扫描所有 `bucketKey <= cutoffKey` 桶批量执行共享精确谓词，未到期 O(1) 移入新桶；条目保存 `(id, registrationToken, kind, authEpoch)`，**不长期持有 `*Client`**。
- **活动热路径不写索引**：`reciveData/updateHartBeat` 保持单次内部单调投影 `lastSeenMonoRel.Store`（兼容字段 `lastSeenNano` 语义保留）；注册时入索引，`Close`/删除/Stop 按 token 删除；配置变化时重建索引。`SetAuth` 仅在 Client 锁内更新状态并递增 `authEpoch`，释放 Client 锁后由 owner helper/有界 dirty 队列用共享谓词复核并**立即 rearm 该连接的候选 deadline**（新截止更早时降低桶/deadline，绝不等待旧候选；遵循 `ServerMutex -> shard.mu` 锁序，绝不持 Client 锁获取索引锁；`authEpoch`/token 丢弃迟到 rearm）。
- **候选到期 lambdas 懒校验**：堆弹出只作为“可能到期”提示；释放 shard 锁后按 `clients.Get(id)` 校验当前对象与 registrationToken，再以源字段 + 当前 `now` 重新执行原谓词：
  - 未到期（期间 `lastSeen` 已刷新）→ 按最新有效时间重新入堆（rearm）；
  - 已到期 → 与旧路径相同计数并 `triggerAsyncClose()`；
  - `CLOSEING` → 跳过；`CLOSED`/nil → 按 ID + 身份校验定向清理，不触发全表 `cleanupClosedClients`。
- **一致性兜底**：扫描使用 `registryEpoch` 代际计数校验：Map 注册/删除在 `ServerMutex` 下递增 epoch，扫描前后 epoch 变化仅重试/留待下次而不误判 fallback；仅在稳定 epoch 下 `clients.Len()` 与索引跟踪数/token 健康不一致、或重建失败时，本次先走一次性 legacy 全表扫描（epoch++ 使在途索引操作失效）再重建索引，不静默跳过。手工构造/测试直接 `clients.Insert` 客户端因此仍被正确处理。`cleanupClosedClients` 保留给 Stop 最终校验与异常修复。**兼容通道冻结**：无单调投影/无 token 的手工/测试客户端登记到 `heartbeatCompat` 集合，不进入索引，每次扫描经 legacy 兼容通道精确复核并计数；健康检查改为 `clients.Len() == indexTracked + compatTracked`（稳定 epoch 下再校验 token/指针与桶计数≤indexTracked）；shadow 只比较 index-eligible 集合（compat 不参与 mismatch）；重建时统一重建 index+compat 集合。
- 锁序：`ServerMutex -> hbShard.mu`；不得持 shard 锁获取 `ServerMutex/Client.RWMutex`；不得持任何锁调用关闭/回调。每次 `CheckHeartbeat` 只捕获一次 `now`；检测到自定义 clock `now` 回退时按 §7.10.4 不降低已扫进度、执行一次 legacy 校正扫描并按当前 `nowRel` 重排桶（不重建索引），不依赖旧桶顺序关闭。
- 复杂度：消息活动 O(1) 原子写；空转（无到期桶/无条目前桶）仅 peek 桶堆 O(shards) 且 0 分配；活跃负载每次扫描复核当前/到期桶内条目 `O(k_due)`，最坏约 `O(n * bucketWidth / timeout)`（不得宣称活跃 O(1)，基准空转/混合活跃/全到期分别验收且混合活跃不劣于 legacy）。无新增 goroutine/timer。

**不推荐**：分片全表扫描（仍 O(n)，轮转拉长发现延迟）；每连接原子到期重排（把消息热路径变锁/原子竞争）；仅状态镜像（仍全表）。

### 1.4 分阶段与测试/验收

- **Phase 0 影子**：新索引挂接现有生命周期；旧扫描仍权威；同一 `now` 比对旧到期集合与索引候选，只记录 `HeartbeatShadowChecks/Mismatches` + 限频样本日志；不改变行为。新增 `WSConfig.HeartbeatScanMode`（`legacy` 默认/`shadow`/`index`，配置校验），或等价 Server 内部开关。
- **Phase 1 opt-in（冻结回退阈值）**：`index` 模式权威；一次 fallback 自动回退 legacy 并重建索引，指标 `HeartbeatIndexFallbacks/Stale/Due/Rearms/Rebuilds`。自动降级条件冻结为：① shadow 任一 mismatch（先 legacy 校正+重建，mismatch 样本日志限频）；② 稳定 `registryEpoch` 下 `clients.Len()`/索引条目与桶计数/token/范围不一致/重建失败（本次 legacy 校正+重建，不重复关闭/计数）；③ 自定义 Clock 违反单调契约（`nowRel` 回退）或索引重排异常（本次不执行 index 关闭决策、跳过范围二次回退）；④ 连续 3 次 index 扫描耗时 `> 2 ×` 最近 legacy 基线（legacy 样本>0，取最近 64 次 EWMA；命中疑似回归先执行限频 ≥60s 一次的只读 legacy 校准扫描，仅当 index 仍 `> 2 ×` 新鲜 legacy 耗时且连续确认 3 次才回退，避免陈旧基线误判）；⑤ 配置代次重建失败。**index 模式回退后置 `indexBlocked=true`/`shadowQualified=false` 并粘滞 legacy，不自动切回/不后台探测**；shadow 模式自身 mismatch 只需 legacy 校正+重建并清零观察窗口后自动重新观察（不需重载）。恢复按 `next_batch_plan.md` §7.10.5 状态机：配置重载显式切 `shadow` 清除 `indexBlocked` 并开始 shadow 观察，窗口需同时满足≥3 次 `CheckHeartbeat`、单调时间跨度≥`max(3×effectiveTick, maxTimeout+bucketWidth)`、至少一次扫描存在 `index 跟踪条目>0`、零 mismatch/健康失败/时钟异常，且 `shadowQualified` 绑定 Heartbeat 配置指纹（超时/间隔/shards 任一变化清零重观察）；满足后显式重载 `index`（指纹一致）才直接启用，`indexBlocked=true` 时直接重载/保持 `index` 不清除粘滞仍按 legacy；任何有效配置代次进入/保持 `index` 且 `indexBlocked=false` 但未合格/指纹不匹配（含 legacy→index、index 参数变化、进程以 index 启动）先进入 shadow 预热窗口，满足后自动切换 index，异常则重置窗口保持 legacy/shadow；每类异常均递增 `HeartbeatIndexFallbacks` 并限频日志。
- **Phase 2 默认**：保留显式 `legacy` 逃生开关一个版本，无差异后移除全表热路径（保留 Stop 最终清理与一次性修复）。
- **测试**：未认证绝对截止（任意帧不续期）、已认证空闲/Ping-only、手工构造、`CLOSEING/CLOSED/nil`、配置变化、单调时钟前跳/边界、NTP 回拨无影响、自定义 Clock 违约 fallback、ID 复用 token 失配、并发 CheckHeartbeat/Close/Stop/SetAuth/updateHartBeat、OnClosed 未快速返回时异步关闭与心跳隔离边界（回调阻塞由使用方负责）、Stop 重试收敛、影子差异/回退/重建分支、race/stress/100% 覆盖。
- **基准**：保留 100/1000/10000 基准，新增索引空转/混合到期/全到期/SetAuth 重排；目标 10k 空转显著下降（目标 <100µs/op、0 alloc，按实测调整），全到期不劣于当前且消息活动路径无新增开销。

## 2. 共享帧预算与引用计数（client.go / server.go / space.go）

### 2.1 现状与预算定义

- 当前 `outboundMessage` 只有类型与 `data`（`client.go:40-43`），释放只按裸 `len(data)`；释放依赖当前 `Server.Config`（手工构造/测试改配置会错配）；越界释放“减后钳制到 0”可能吞掉并发合法预留（`client.go:771-781`、`server.go:2025-2035`）。
- 强关后 writer 未返回的在途帧可能长期挂账（`waitWriterDrain` 超时路径只关连接，`releaseRemainingQueuedMessages` 扫不到在途帧）。
- 空间共享 payload 只复制一次，但每个收件人在 `enqueueWithGuard` 按完整 `len(data)` 分别预留本地与全局字节（`space.go:954-958`、`client.go:913-924`）。

定义：

- **逻辑收件字节**：每个队列条目按 `len(entry.data)` 对所属连接累计；`Client.Stats().QueuedBytes` 与默认 `GlobalQueuedBytes` 保持此口径。
- **物理帧字节**：每个被至少一个活跃条目持有的 payload 只计一次；共享广播帧的物理字节为 `len(data)`。

### 2.2 安全不变量

- 本地与全局计数永不为负；启用上限时不超过上限；禁用全局预算时保持 0 与零原子快路径。
- 每个条目在成功入队前恰好本地预留一次，在终止路径（写出成功/失败/panic/排空/Close 清理/队列满失败回滚）恰好释放一次；失败入队不产生净变化；0 字节消息不占字节预算；`sendCh==nil` 直接写路径保持无队列语义。
- 默认模式：`G == Σ activeEntries.localBytes`；opt-in 单次物理模式：`G == Σ activeFrames.frameBytes`（每个共享帧仅 `refs>0` 时贡献一次），该模式显式允许 `G != Σ L_c`。
- 共享帧 `refs == 1(广播协调者基准引用) + Σ activeEntryClaims`；仅当引用从 1 归 0 且曾成功预留全局字节时释放一次全局字节。协调者基准引用防止“广播循环尚未结束但条目已释放导致提前归零”的 ABA/UAF。
- 释放只依据条目/预留时记录的 claim 信息，不读取释放时配置；重复释放是幂等 no-op 并递增异常计数，不做“减法后钳制 0”吞掉并发预留。
- 强关结算与 writer 后到释放必须二选一成功：Close 宽限期后置 `finalized` 结算在途帧；writer 返回后释放必须 no-op。

### 2.3 方案设计

- **`frameBudget`（仅共享广播帧，按评审修订）**：使用 `refs atomic.Int64`（初始 1 为广播协调者/任务基准引用）+ 全局预留状态/字节/owner；**不按收件人数分配 `[]frameClaim` 槽数组**。全局预留改为**首个通过最终锁域校验的队列条目**惰性 CAS 预留一次（避免全员跳过/`sendCh==nil` 直接写在循环前误报或改变认证/跳过错误优先级）；失败按既有 `ErrQueuedBytesExceeded` 返回并保持样本/顺序/64 上限/删除尾项/逐收件人 dropped 计数；N=1、全局预算禁用、无 owner 预算或 `sendCh==nil` 走旧逻辑且零额外分配；仅同 Server owner/同配置成员共享一次物理帧计费，混合 owner/不同配置/nil 在构造 frameBudget 前判定并**整场回退逐条逻辑计费（不按 owner 分组、不混用口径）**；
- **所有权与防重复释放**：`outboundMessage` 记录 `localBytes/globalBytes/globalCharged/globalServer/frame` 及条目所有权信息；单帧引用必须在条目对 writer 可见（`sendCh<-`）前递增，失败/panic/队列满/循环结束严格回滚；`refs>1` 时仅靠原子引用计数无法识别同一条目重复释放，需要每帧紧凑 claim 位图/唯一释放所有权状态（opt-in 才分配）或等价机制；`releaseMessageBudget`/`settleInFlightBudget` 区分 frame 条目，禁止再按 `globalCharged` 二次释放，本地先释、frame 引用后释，最后 CAS 1→0 释放一次全局；基准引用由广播协调者（以及后续 #7 异步任务）持有到所有入队决策/条目释放结束，最长生命周期到任务完成；**不复用/不池化 frameBudget/payload**，预算结算不代表 payload 可清理。
- **强关在途结算**：`Client` 增加单槽 `inFlight`（互斥/原子状态）：writer 取帧后登记当前条目，写出返回/panic 的 defer 与 Close 强关结算通过状态 CAS 二选一；Close 宽限期后结算 `inFlight` 并关连接；writer 之后取到新消息发现已 finalized 直接释放不写。
- **`GlobalQueuedBytes` 边界修正**：生产路径释放改带下界检查的 CAS；`cur < size` 记录 underflow 异常不修改计数；旧裸辅助函数可暂保留给旧白盒测试，Phase 2 迁移为“重复释放幂等 + 异常计数 + 账本守恒”断言。
- **配置兼容**：新增 `WSConfig.SharedPayloadSingleCharge bool`（JSON `shared_payload_single_charge`，2026-12-22 历史方案默认 `false`；**2027-01-01 工作树默认已翻转 `true`，JSON 显式 false 或 Go `shared_payload_legacy_billing=true` 回退旧逻辑计费**）。开启后仅对空间广播共享帧做全局物理单次计费；每连接本地 `MaxQueuedBytes` 仍按条目 `len(data)` 计费，保持慢消费者背压。惰性首条目预留失败仅将符合发送条件的收件人结果映射为既有 `ErrQueuedBytesExceeded`，保持跳过/认证/错误优先级/样本 64+汇总/deleted 尾项不变；`DroppedMessageCount` 按收件人计数；默认 `GlobalQueuedBytes` 与 `ClientStats.QueuedBytes` 的物理/逻辑口径差异文档化（详见 `next_batch_plan.md` §7.1）。
- **观测**：保留既有字段；新增 `BudgetMode/SharedFramesActive/SharedFrameBytes/FrameBudgetReserves/Releases/BudgetAnomalies/ForceSettledEntries` 等；影子账本计数 `reserved/released/active/doubleRelease/underflow/frameRefUnderflow`（测试断言归零）。
- **零拷贝/帧 `sync.Pool` 原不推荐默认实施（2026-12-22 已追加解冻纳入 P6-2）**：公开 `SendBytes/SendText` 调用方入队后仍可能修改 slice，无发送完成契约；共享帧不得提前清零/池化；写超时/强关下 writer 未返回时池化存在 use-after-put 风险。P6-2 要求先冻结显式所有权移交/`Release` 契约与 Outbox/payload 生命周期，再实现内部池 opt-in 与公开零拷贝 API；默认路径仍保持拷贝，默认化另行评审。

### 2.4 分阶段与测试

- **Phase 0**：影子账本/异常计数/调试断言与确定性测试钩子，不改变计费和 public 行为；先证明现状不变量与差异。
- **Phase 1**：实现 frameBudget + claim + inFlight 强关结算 + 精确下界检查；`SharedPayloadSingleCharge` 默认 false，仅显式开启走物理单次计费；通过并发广播/Close/panic/强关/预算启停/重复释放测试，关闭开关即完整回到旧口径。
- **Phase 2**：默认逻辑模式也迁移统一 claim/精确释放（计费口径不变），替换旧“钳制 0”白盒断言，清理裸字节释放路径。
- **测试**：并发单播/广播 N=1/2/100/1000、并发 Close/Stop 重试/排空/强关/写 panic/写超时、队列满回滚、预算启停与配置手工变更、重复释放与并发合法预留、广播仅剩一个慢 writer/全员失败/全局预留失败、nil/空空间/0 字节、race/stress/泄漏、100% 覆盖；benchstat 验证默认模式无回归、opt-in 全局原子预留从 O(N) 降为 O(1)、默认单播零额外堆分配。

## 3. 空间广播安全优化（space.go / client.go / server.go）

> 实施状态（2026-12-20，已提交于 `a1ca29e`；首期/私有化已提交）：**同步热路径已按 0.4.B.2 实施**（无 `RecheckAuthOnSend` 单次锁域组合校验+精确 token/指针/deleted 复核、有回调保持锁外回调+最终精确复核、`sendCh==nil` 锁外写、慢消费者上报锁外、逐收件人/单播 `*BroadcastRecipientError` 结构化错误；无新增配置/旧路径开关，旧同步发送辅助 wrapper 已清理；类别为启发式、汇总/删除错误不包装）；**opt-in 异步广播（7a）/有界认证执行器（7b）与共享帧单次计费（#1）已实施**（默认关闭，见开头 Batch 3 实施状态），旧同步默认仍按逻辑收件人计费。

### 3.1 现状风险

- 同步广播在调用方 goroutine O(n) 串行：每成员 2 次 `Client.RWMutex.RLock`、2 次完整成员复核（每次 `SpaceMutex + Clients.mu`）、预算原子、非阻塞 channel 发送（`space.go:895-930`、`client.go:877-940`）。
- 快照后成员退出/重加入/删除/关闭竞态目前靠 token 复核拦截；但 `isCurrentMember` 返回后到 `sendCh <- msg` 之间，`DeleteSpace` 只取 `SpaceMutex`，存在检查通过后仍可入队的窗口。
- `RecheckAuthOnSend` 的 `SpaceAuth` 在调用方 goroutine 逐成员同步执行；慢回调会拖长整场广播（用户回调必须非阻塞/快速返回，回调内耗时由使用方负责，框架只保证锁外调用与 panic 隔离）。
- 错误契约原仅最多 64 条样本 + 汇总文案（`space.go:755-800`），无结构化 client ID/类别；第二批已实现 `*BroadcastRecipientError`（含 `ClientID()/Category()`，文案/顺序/上限/错误链兼容；类别依赖哨兵/文本启发式，汇总/删除错误不包装）；共享 payload 预算按逻辑收件人计费。

### 3.2 安全不变量

- 成员唯一事实仍是 `(space 未删除, Clients[id]==client, memberTokens[id]==token)`；token 精确复核不可用版本号替代或弱化；白盒直接写 `Clients/memberTokens` 的兼容路径不得放行陈旧发送。
- 走 `sendCh` 的路径在 `Client.RLock` 下同时持 `SpaceMutex.RLock` 直到非阻塞入队完成，关闭 `DeleteSpace` 插入窗口；`sendCh==nil` 同步写不能在持空间锁时做网络写，保留现有弱保证并明确不走异步分发。
- 关闭/异步关闭成员广播静默跳过，单播分别返回既有 `ErrClientClosed/ErrClientNotConnected/ErrClientNotFound/ErrSpaceDeleted`；空间删除/Server 停止后不再成功入队。
- `SpaceAuth` 必须锁外执行，panic 转拒绝；回调期间退出/重加入/删除/关闭，最终精确复核必须拦截；异步路径不得把提交时旧认证函数当撤销后授权。
- 旧 `[]error` 返回：错误上限 64、精确 `Error()` 文案、`errors.Is/As`、汇总文案、空间删除末尾追加 `ErrSpaceDeleted`、关闭竞态静默跳过保持逐字节兼容。
- 共享 payload 只读、只复制一次；异步快照不得使用 4 槽同步缓冲；任务释放引用不代表 payload 可清零（连接队列可能仍持有）。
- 投递顺序：同步路径继续逐成员尝试；异步按 client ID 固定分片、同分片单 worker FIFO，并由每 Space coordinator 整任务串行（前序任务全部决策结束后才派发下一任务）**保证同一 Space 内同一收件人跨广播顺序与提交顺序一致**；不承诺同一 Space 内跨收件人的发布顺序（无细粒度 sequence gate）；跨 Space 的多个 coordinator 并发派发，不保证同一收件人的跨 Space 相对顺序（调用方若需要跨 Space 顺序，必须串行提交或等待前序任务完成）；异步 `Wait` 完成表示入队/跳过/拒绝已决定，不表示网络已写出，也不替代 `Client.Close` 排空。

### 3.3 方案设计

**A. 同步热路径（默认启用，可回退）**

- 统一组合结果枚举（`sendOK/sendSkippedStale/sendSkippedClosing/sendUnauthenticated/...`）；无 `RecheckAuthOnSend` 路径把“成员/状态/预算/入队”合并到单次 `Client.RLock + SpaceMutex.RLock + Clients.mu.RLock` 临界区，持空间读锁直到非阻塞 `sendCh` 发送完成，慢消费者上报/日志/用户错误回调全部移到锁外（**第二批已实施**，持锁成员复核使用 `isCurrentMemberSpaceLocked` helper；`sendCh==nil` 释放锁后再同步写）。
- 有 `RecheckAuthOnSend` 时仍两阶段：锁外执行一次认证回调 → 无条件最终精确复核入队。可选内部单调版本（Space 成员/删除版本 + Map 修改版本）只用于减少预检锁开销；最终入队永远执行精确 token 校验，版本失配回退精确查表。（**第二批已实施锁外回调+最终精确复核；B19b 已实现版本 shadow 只读观测（无新增开关、预检短路未启用），见 `p6_profiling.md` §5/§7/§10**）
- 内部统一 `BroadcastErrorSample{ClientID, Category, Err}`；旧 `[]error` 使用兼容包装（`Error()` 返回原始错误文本、`Unwrap()` 保持 `errors.Is/As`、额外提供 `ClientID()/Category()`），上限/文案/顺序不变。**第二批按 0.4.B.2 直接实现包装类型 `BroadcastRecipientError`/`BroadcastErrorCategory`，无 `SpaceBroadcastUnifiedGuard` 等内部开关/旧路径开关（旧同步发送辅助 wrapper 已清理（生产路径统一经当前内部实现）；汇总/删除错误与前置参数错误不包装；分类基于哨兵/文本启发式。**

**B. opt-in 有界异步分发（新 API，旧 API 不变）**

- 新增 `SendAllSpace*Async` / `BroadcastTask` + `Wait(ctx)` / `Cancel` / `BroadcastResult`（含 recipients/enqueued/skipped/failed/deleted/canceled/samples/omitted）与结构化错误；提交时只做参数校验、payload 一次拷贝/编码和有界接纳，成员快照在派发点确定并文档说明快照时点变化。
- 每空间 dispatcher/coordinator 按 `coord.pending` FIFO 处理提交线性化顺序（不保存显式提交序号），同一时刻仅一个 active 任务；按 client ID 固定 hash 分片，每分片有界 FIFO + 单 worker；同任务按分片批量提交，跨任务由整任务串行保证同收件人顺序；worker 只做校验+入队，不写网络；分片边界 recover panic；无细粒度 sequence gate。
- 队列同时限制条目数/字节数并有 Server 级总上限；payload 与任务快照计入任务预算、任务独占快照不复用 4 槽同步缓冲；队列满立即返回明确错误（如 `ErrSpaceBroadcastQueueFull`），不静默丢弃已接纳任务、不部分派发。
- 生命周期：任务 ctx 取消停止未处理分片（已入队不撤回）；`DeleteSpace` 标记删除后锁外调用 dispatcher detach/cancel，最终入队持空间读锁保证删除返回后不再成功入队；`Server.Stop` 停止接收后通知 dispatcher 停止，排队任务以停止错误完成，Stop 在既有预算内等待内部 worker，不等待已放弃的认证回调；`Rename` 用指针/token 身份，旧任务不误投同名新空间。
- `RecheckAuthOnSend` 异步路径：有界认证执行器（固定信号量槽位，满时失败关闭 `auth_capacity_exhausted`），每次调用受槽位约束的 goroutine + cap 1 结果通道；worker 等待结果或任务取消/超时（超时按拒绝，迟到结果丢弃），回调 defer recover + 释放槽位；`Delete/Stop` 只取消等待，不等待挂死回调；**`SpaceAuth` 签名不变；认证执行器通过 `callbackScope` 登记执行回调的 GID/任务身份，`BroadcastTask.Wait` 检测到同 goroutine 重入返回公开哨兵 `ws.ErrWouldBlock`（不阻塞、不改任务结果）；子协程捕获任务调用 `Wait` 无法检测，文档禁止并由 ctx/超时约束（`next_batch_plan.md` §7.10.6）**。阶段 2 初期可先禁止带认证回调的异步发送以隔离风险。
- 旧同步 `SendAll*`/`Server.SendAllSpace` 绝不改为异步；异步为独立 API。

### 3.4 分阶段与测试

- **阶段 0**：指标/基线（成员扫描、stale/closing skip、错误类别、版本回退、同步临界区耗时、异步队列深度/满拒绝/认证超时）、结构化错误兼容层、锁契约测试；shadow 版本预检只比对不改变发送。（结构化错误兼容层已随第二批实施；异步队列/认证/共享帧 Stats 已随 Batch 3 实施；B19b 已实现版本 shadow 只读观测与证据，预检短路保持未启用）
- **阶段 1**：同步组合校验与单锁域最终入队（默认启用，开关回退）；旧错误包装兼容。**（第二批已实施：无新增开关，直接默认生效；旧同步发送辅助 wrapper 已清理；见开头第二批状态）**
- **阶段 2**：opt-in 异步核心（默认关闭），配置 `SpaceBroadcastAsyncEnabled/Workers/QueueSize/QueueBytes/MaxSpaces/MaxErrorSamples`（评审修订：拆 7a 无认证核心/7b 有界认证执行器，认证配置仅 7b；见 `next_batch_plan.md` §7.7/§7.12.2）等校验；回滚关闭开关后拒绝新任务并按策略排空/取消。**（7a 已实施，已提交于 `a1ca29e`）**
- **阶段 3**：有界异步认证执行器与异步认证空间开放；压测/门禁通过后再讨论默认 API。**（7b 已实施，默认关闭；不默认修改同步 API，已提交于 `a1ca29e`）**
- **测试**：成员关系/删除竞态确定性屏障（证明 `markDeleted` 返回后无新成功入队）、并发 Join/Exit/Delete/Rename/Close/Stop/Wait/Cancel、回调内重入与挂死、慢消费者/队列满/预算/认证槽位耗尽/迟到 true 不放行、同收件人 FIFO 与共享 payload 不可变、错误上限/文案/`errors.Is/As`/结构化字段、缓冲/泄漏压力、race/stress/100% 覆盖、benchstat（真实入队、N=100/1000/10000、recheck、同步 vs 异步提交延迟、分配/队列满路径）。

## 4. connect 有界异步发送与通知队列（connect/*）

> 实施状态（2026-12-20，已提交于 `a1ca29e`；首期 `23b1ca8`/私有化 `a62472f` 已提交）：**阶段 1 重连通知队列已实施**（普通 256 ring、终态独立有界槽 `TerminalNotifyQueueSize`/背压、每会话预留、不合并 `OnClose`、停止排空）；**阶段 2 opt-in 异步发送 Reject 核心已实施**（`ClientConfig.SendQueue`/`SendQueueConfig` 默认关闭，预分配 ring + 单写 worker、AUTH 队首屏障、心跳单 pending、`Ping/Pong` 保持 `WriteControl`、写错致命关闭、关闭门闩/排空/强关/worker 退出/`finishClose`/`closeDone`、`CloseDrainTimeout`/ctx 与重试、重连每会话独立队列）；**前置硬化已实施**：锁内 ctx 移出、有界错误通知队列/慢 `OnError` 不阻塞、关闭有界等待/50–250ms 宽限/延迟收尾、async benchmark；**阶段 3 Phase 2 已实施**：`FullPolicy=wait` 有界 FIFO 等待/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、公开 `SendQueueStats()`（默认 Reject/同步不变）；外部直持 `SendMutex`/直写 `Conn` 不兼容、gorilla 内部控制帧与慢写共享控制超时边界保持。**阶段 4 性能门禁/文档/泄漏检查已补齐（固定基准基线 `testdata/bench/`、B19a/B22 本地证据 `b22-final-*`/`profiles/MANIFEST.txt`、nightly benchstat、goleak/pprof）；帧缓冲池已按 P6-2 设为 opt-in（`internal/framepool`/`ws.FramePool` 全路径所有权发送已实施，默认安全拷贝路径不使用 `sync.Pool`）。**

### 4.1 现状风险

- 所有 `Send*/SendData/SendAuthData` 与心跳均同步调用 `writeMessage`（持 `SendMutex` 做网络写，`connect/client.go:617-634,766-844,1446-1452`）；读循环中用户回调若执行同步发送/阻塞会阻塞读循环与心跳，这属于使用方未遵守回调非阻塞约定（框架不承诺强制终止回调）；异步发送为后置 opt-in 方案且须过安全门禁；`Ping/Pong` 用 `WriteControl` 不经 `SendMutex`（`connect/client.go:636-657`）。**第二批已提供 opt-in `SendQueue`（默认关闭保持同步旧行为）；上述为默认同步路径现状，异步路径见 4.3 与开头第二批状态。**
- `Close`/`CloseContext` 当前无发送 worker；`beginClose`/`finishClose` 依赖 `closeOnce/finishOnce`，`closeDone` 边界为关闭+回调完成。
- 重连通知队列单 `notifyMu` 切片，满时线性查找/删除非终态（O(n) 移动，`connect/reconnect.go:652-680`）；终态通知不淘汰可无限超过 `maxNotifyQueue`。

### 4.2 安全不变量

- 异步发送必须 opt-in（`ClientConfig.SendQueue.Enabled` 默认 false），默认同步行为/错误/`SendMutex`/Close 语义完全不变；构造时固定，不运行中热切。
- 启用后每会话唯一写 worker 写所有数据帧（业务/AUTH/心跳二进制帧）；仅 `WriteControl` 的 Ping/Pong 可绕队列；业务消息严格按入队线性化顺序写出；AUTH 为同步屏障（Start 后认证也交 worker 并等待真实写结果，未认证拒绝业务发送）；心跳为单待发标志，不占业务队列容量、不被满队列阻塞，在相邻业务帧后合并发送。
- 入队错误同步返回，接受后写失败必须导致会话致命关闭并通过错误通知/计数可见，不静默丢；队列满返回 `ws.ErrSendQueueFull`、超预算 `ws.ErrQueuedBytesExceeded`、关闭返回包装 `ws.ErrClientClosed` 等复用根包哨兵。
- 关闭与 Send 在队列门闩线性化：门闩前接受项排空尝试，门闩后拒绝；`closeDone` 只在发送 worker 退出、连接关闭、资源清理、回调完成后关闭（强制关闭后 worker 未在 50–250ms 宽限内退出时由唯一收尾协程等待 worker 真正退出后执行 `finishClose`，`closeDone` 始终晚于 worker 退出）；`CloseContext` 超时返回 `ctx.Err()/ErrCloseTimeout` 时强关连接并有界等待/延迟收尾，后续 Close/Stop 可重试收敛；回调/worker/错误通知回调内重入返回 `ErrCloseInProgress`，worker/回调不等待自身。
- 队列条目/字节/错误通知/重连通知全有界；每会话最多一个发送 worker、一个**统一通知 notifier**（串行承载 `OnError` 与未来 `OnAsyncSendError`，不新增第二通知 goroutine）；未 Start 不启动 worker；关闭后不重启；所有退出路径释放预算、清引用、计数非负、无 goroutine 泄漏。
- 回调绝不在队列锁/`SendMutex`/通知锁下执行；panic 隔离；回调重入 Send 得到明确错误/可入队但不阻塞 worker；所有用户回调必须非阻塞/快速返回，回调内阻塞/耗时由使用方负责。
- 重连会话隔离：队列不跨重连复用、不缓存断线消息、不把旧会话任务重放到新会话；旧会话失败不影响新会话。终态生命周期通知不得因拥塞丢失；停止时排空已入队通知；停止后拒绝入队。

### 4.3 方案设计

- 配置（第二批实际实现，Phase 1 Reject）：
  ```go
  type SendQueueConfig struct {
      Enabled           bool          // 默认 false：保持现有同步路径，不启动 worker
      Size              int           // 默认 256 帧（含排队+在途）
      MaxQueuedBytes    int64         // 默认 64MB（含排队+在途字节）
      WriteTimeout      time.Duration // <=0 继承 ClientConfig.WriteTimeout（默认 10s）
      CloseDrainTimeout time.Duration // 默认 1s
  }
  ```
  结构体挂载于 `ClientConfig.SendQueue`；任意字段负值返回包装 `ErrConfigInvalid` 的配置错误（`Size→ConfigErrorCodeSendQueueSize`、`MaxQueuedBytes→ConfigErrorCodeMaxQueuedBytes`、`WriteTimeout/CloseDrainTimeout→ConfigErrorCodeWriteTimeout`）；构造时快照不支持热切换；`ReconnectClient` 每会话独立队列不跨重连复用。`FullPolicy=wait`/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`/`OnAsyncSendError` 等 Phase 2 字段已实施（默认仍 Reject/同步；`SendContext*`/`SendQueueStats`/统一 notifier 见 `next_batch_plan.md` §7.12.1/§7.13）。复用根包配置错误码/哨兵语义，不另造一套错误模型。
- 队列（已实施）：预分配 ring，入队锁外构造/复制帧；锁内检查状态/条目/字节、入队并计费到写完成；出队/清空清引用不池化帧（不用 `sync.Pool`）；worker 单次启动于 `Start`（未 Start 拒绝且不自动启动）；`SendMutex` 保留并由 worker 仅在真实写前后短暂持有；写 deadline 取 `min(WriteTimeout, close 剩余预算)`；真实写错误视为会话致命错误，停止接受、清空剩余队列/预算/引用、唤醒 AUTH/心跳等待者并上报（`WRITE_MESSAGE_ERROR`），排空超时/ctx 取消归类排空失败不 poisoning。**第一批低风险已实施**：错误上报不在发送 worker 内同步调用用户 `OnError`，改为每会话唯一懒启动有界 16 槽环形通知队列串行派发（满淘汰最旧并记日志/递增公开 `AsyncErrorDroppedCount()`，未新增 Stats 结构；慢 `OnError` 不阻塞 worker/Close/`closeDone`；通知回调内重入 Close 返回 `ErrCloseInProgress`；同步模式保持旧同步上报）；`ctx` 方法均在锁外捕获。
- 背压（Phase 2 已实施）：默认 Reject 不阻塞读回调；`Wait` 模式 FIFO 等待在锁外受 `WaitTimeout`/`SendContext` 约束，等待者在锁内占用有界 `MaxWaiters` 名额与 `MaxWaiterBytes` 字节预算（超限立即拒绝，禁止等待者持有帧导致无界内存）；grant 在队列锁内一次性转移预算并插入发送 ring（无“已授权未入队”窗口），唤醒后按关闭门闩/结果返回；不提供已接受消息的 DropOldest/Newest。逐帧异步错误通知已实施：**复用同一 notifier/有界 ring，不新增第二通知 goroutine**：`ErrorNotifyQueueSize`（默认 16，范围 1..4096，非法负值/越界返回包装 `ws.ErrConfigInvalid` 的 `ConfigErrorCodeErrorNotifyQueueSize`）扩展当前 16 槽 ring 容量，终态保留槽不变；`OnError`/`OnAsyncSendError` 按入队序号串行派发，回调均不在发送 worker/队列锁内执行且 panic 隔离；致命写错或关闭清空剩余队列时只生成一个聚合 `SendFailure`（触发错误、已入队/已写/丢弃数、会话关闭结果），不逐帧刷屏，并与 `OnError`/Close 结果按事件去重；未配置 `OnAsyncSendError` 时保持 16 槽行为与公开 `AsyncErrorDroppedCount()` 不变。
- Close/Stop（已实施主干+关闭硬化+Phase 2）：关闭入口在队列锁与 `RWMutex` 内线性化；owner 排空受 `min(ctx, CloseDrainTimeout)` 约束，超时/取消/写错立即中止+`conn.Close` 打断在途写+清空队列；强制关闭后仅在 50–250ms 有界宽限内等待 worker 退出；宽限内退出则执行 `finishClose` 并关闭 `closeDone`，未退出则由唯一收尾协程等待 worker 真正退出后完成 `finishClose`/`closeDone`（`closeDone` 始终晚于 worker 退出），本次调用返回聚合错误，重试等待 `closeDone` 收敛；`CloseContext` 返回排空/致命聚合错误，重入 `ErrCloseInProgress`；`WebSocketClientServer.Stop` 保持 pending/重试/错误聚合语义；默认同步模式关闭行为不变；Wait/`SendContext`/逐帧错误回调/更深整合已按 Phase 2 实施。
- 重连通知队列（首批已实施，普通 256 ring/终态独立有界槽；B18a 已补充重连退避/稳定期 clock 注入）：普通通知固定容量 ring O(1) 淘汰最旧普通通知并计数；终态通知进入保留槽/独立有界队列，不与普通通知互相挤掉，满时锁外背压等待或返回 `ErrReconnectNotifyFull`（每会话预留槽位，不静默合并不同会话 `OnClose`）；单调序号保持两类通知相对 FIFO；保持 `c.mu -> notifyMu`，入队后非阻塞 wake，停止后拒绝新入队并排空；panic 隔离、日志限频。

### 4.4 分阶段与测试

- 阶段 0 测试夹具/基线（慢写/阻塞写/强制关闭/忽略 deadline 连接；同步零开销回归）。
- 阶段 1 重连通知环形队列 + 终态保留槽（**已实施，首批安全加固**；默认新实现需过满队列/终态/停止竞态/wake 压力测试；无新增运行期开关，后续若调整需保留默认回退说明）。
- 阶段 2 opt-in 异步发送核心（仅默认 Reject；默认关闭）。（**已实施，第二批；默认 `Enabled=false` 完全同步旧行为**）
- 阶段 3 Wait 背压/错误通知/Stop 与 CloseContext 预算整合。（**已实施（Phase 2）**：锁内 ctx 移出、有界错误通知/慢 `OnError` 不阻塞、关闭有界等待/宽限/延迟收尾与 async benchmark；`FullPolicy=wait` 有界 FIFO/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、`SendQueueStats()` 与更深关闭整合；默认仍 Reject/同步）
- 阶段 4 性能门禁/文档/泄漏检查；帧缓冲池另评估。（**基准与门禁已补充**：async send/close/error-notify benchmark、`testdata/bench` 固定基线、nightly benchstat、goleak/pprof；未编造新数值；帧缓冲池已按 P6-2 以 opt-in 实现（`FramePool`/`PayloadLease`/所有权发送 API），默认仍安全拷贝不使用 `sync.Pool`）
- 测试：顺序/单写/AUTH 屏障/心跳插入；SendBytes 返回后篡改原 slice 不影响线上帧；并发 Close/Send/Start/Stop/Reconnect 线性化与无关闭后写；Close 排空/ctx/超时/强制关闭/`closeDone` 晚于 worker 退出/延迟 finish/回调重入；队列满/预算精确边界/Wait FIFO/无丢失 wake；慢写/满队列下心跳与控制帧；OnClose/OnError/异步错误回调 panic/重入及“回调快速返回”契约验证（用户回调阻塞由使用方负责，框架不承诺强制终止）；写失败清队列/预算归零/worker 退出/无泄漏；有界错误队列满淘汰/重启/压力与慢 OnError 不阻塞 worker/Close；重连队列终态保护/合并/停止竞态/旧会话不重放；race/stress/100% 覆盖/新增基准（慢网络同步 vs 异步入队、关闭排空 P50/P99、通知满队列含终态队首 O(1)）。第一批已补 `connect/async_send_hardening_test.go`（慢 OnError、锁外 ctx、有界关闭超时/重试/延迟 finish、错误队列满/重启/压力）与 async 基准。

## 5. Stop/关闭与回调通知安全优化（server.go / client.go）

> 说明：用户回调（含 `OnClosed`/`OnError` 等）必须非阻塞、快速返回，回调内部阻塞、死锁或耗时由使用方负责保证；框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力，不承诺强制终止回调。**阶段 0/1/2 均已实施（已提交于 `a1ca29e`）：阶段 0 指标/closingEntry/guarded task ctx 检测；阶段 1 `closeOutcome`/async 通知/终端槽预准入/错误队列/两阶段等待/`drainCallbacks`；阶段 2 `StopAdaptiveConcurrency`；默认 sync 行为不变**，用于减少框架自身同步边界，不是承诺框架解决用户回调阻塞。

### 5.1 现状风险

- 阶段 0 已实施状态（第一批低风险，已提交于 `a1ca29e`）：`Stop` 阶段已按 `StopAttempts`/`StopLastErrorStage`（`precheck`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`）/各阶段 `Nanos` 字段记录，`HttpServer==nil` 不刷新 Shutdown 耗时，成功 attempt 清空失败阶段，失败后未执行阶段不刷新耗时；`closingClients` 已升级为私有 `map[int64]*closingEntry`（done/state queued|running/startedAt），仅在 worker 退出后删除并关闭 done，`ClosingClientsRunning`/`ClosingClientsQueued` 可观测；`Stop(ctx)` 在状态机前检查当前 `GetTask().IsTaskContext(ctx)`，命中返回 `internal/pkg/pool.ErrReleaseFromTask`（不改变状态/不关 stopCh/不启 goroutine/不累计指标/不聚合）；`ReportQueue` 已在首期固定 64。
- 阶段 1/2 实施状态：默认 sync 模式 `OnClosed` 仍按当前契约同步执行、`closeDone` 等它返回；opt-in `StopNotifyMode=async` 下已实现 `closeOutcome` 资源/回调拆分、固定 notifier/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`/`drainCallbacks` 与 `StopAdaptiveConcurrency`（默认 false）；`OnClosed` 错误上报在 sync 模式仍可能等待最多 500ms，用户回调必须非阻塞/快速返回，回调内阻塞/耗时由使用方负责，框架不承诺强制终止回调。

### 5.2 安全不变量

- `OnClosed` 恰一次（`closeNotified` CAS 为提交点）；事件所有权一旦提交，panic/超时/Stop 重试/并发 Close/panic 清理均不得再次调用。
- 单客户端资源顺序固定：`CLOSEING -> 退空间 -> closedCh -> writer drain/预算释放 -> 关连接 -> 注册表删除 -> resourceDone -> OnClosed -> OnError 上报 -> closeDone`。Stop 顺序：停心跳 → 等 inFlight → 关闭客户端资源/同步回调 → HTTP Shutdown → waitGroup → releaseTask → clearSpaces → 异步通知排空。
- 默认同步模式完整保留现有契约：`Close` 返回包含 `OnClosed` 错误/panic 的聚合结果；并发 Close 等待并共享；`closeDone` 在 `OnClosed` 完成后关闭；`Stop` 在所有阶段完成后聚合错误并进入 stopped；ctx 超时/取消不清理破坏性资源、保持可重试；`Stop` 后成功/业务错误语义不变。
- 回调绝不在内部锁下；回调内同 goroutine `Stop` 返回 `ErrStopFromCallback`、`Close` 返回 `ErrCloseInProgress`；不等待自身关闭 worker/`closeDone`/`stopDone`。回调内子 goroutine 无法传播 GID，仅靠 ctx/超时约束。
- panic 隔离并保留 `errors.Is/As`；错误聚合顺序稳定且仅 finalize 一次；并发 Close/Stop 共享不可变结果；`closingClients` 仅在 worker 真正退出后移除（panic 也 deferred 清理），Stop 重试不跳过在途 worker。
- 慢消费者 1s 限频/连续丢弃阈值不变；错误通知队列有界可合并/丢弃并计数，不阻塞发送热路径/关闭 worker；终态 `OnClosed` 不可丢。
- Stop 成功返回前注册表无残留；每个阶段指标成功/错误/超时路径均记录；不新增每回调等待 goroutine 或每客户端计时 goroutine。

### 5.3 方案设计

- **阶段 0（已实施，第一批低风险；已提交于 `a1ca29e`）**：`stopAttempt` 记录实际尝试次数 `StopAttempts`（仅进入 `stopAttempt` 计数；guarded task 自调用/用户回调重入前置返回不计数）、各阶段耗时 `StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos` 与最近失败阶段 `StopLastErrorStage`（成功清空；无 `HttpServer` 时 HTTP Shutdown 阶段耗时不被执行/刷新）；`closingClients` 私有 `closingEntry`（done/state queued|running/startedAt，worker 退出后删除）与 `ClosingClientsRunning`/`ClosingClientsQueued`；`Stop(ctx)` 状态机前 `GetTask().IsTaskContext(ctx)` 自调用检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不启 goroutine/不聚合）；默认 sync 行为不变。以下阶段 1/2 方案（均已在 Batch 3 实施，见下）：
- **关闭结果拆分（阶段 1，已实施）**：内部 `closeOutcome` 持有 `resourceDone` 与既有 `closeDone`、`baseErr/cbErr/panicErr`；资源阶段结束关闭 `resourceDone`，同步默认继续在 owner 执行 OnClosed 并 finalize 关闭 `closeDone`；异步 opt-in 模式下资源阶段只提交终态通知并立即结束 worker，回调完成后唯一一次 finalize 计算稳定顺序 `errors.Join`、更新共享 `closeResult`、关闭 `closeDone` 并上报未报错误。
- **分级有界通知（按 0.4.C.4 红队修正：默认 `StopNotifyMode=sync`，`async` opt-in）**：
  - **终态 `OnClosed`（仅 async 模式；sync 默认模式不套用该超时/槽位/worker，行为不变）**：固定容量终端槽位 + 固定有界通知 worker（懒启动、callbackScope 缓存 GID）；关闭前终端槽预准入，等待预算冻结为 `StopNotifyTimeoutSeconds`（0 默认 5s，1..300s；Client.Close 单次调用预算；Stop 取与 StopTimeout/ctx deadline 更小值）：① 准入等待超时返回 `ErrStopCallbacksPending`（必要时 errors.Join），资源已提交/状态不变/可重试；② 准入成功后资源完成但回调未 finalize 超预算同样返回 `ErrStopCallbacksPending`，资源不重跑、终态已提交由 notifier 继续完成、Stop 不置 stopped/clearSpaces，后续 Close/Stop 只等待同一 `closeDone/outcome`（新预算），两阶段超时均计 `StopCallbackWaitTimeout`；`none -> admitted` CAS 与 `closeCommit`/事件所有权为同一原子迁移（或同一临界区提交），不存在“占槽已提交事件”窗口；准入成功记录在 `closingEntry` 的 `slotState(none|admitted)` 并归属该条目，并发 Close/Stop 重试复用同一槽位/outcome 不重复预占，`OnClosed` 返回（含 panic recover）后 finalize 释放恰好一次；准入失败释放临时预留可重试；不丢弃已提交终态、不合并不同客户端、**不在关闭 worker 内联降级执行用户回调**；不新增 `CloseCallbackWait` 字段（复用 `StopNotifyTimeoutSeconds`；独立/无 Server 配置 Client 默认 5s，Stop 有效预算取与 `StopTimeout`/ctx deadline 的更小值）；资源清理完成 `resourceDone` 与回调完成 `closeDone` 分离；**可见性契约冻结为 async OnClosed 可能与 HTTP Shutdown/空间清理并行，回调不得假设空间表仍存在**（详见 `next_batch_plan.md` §7.10.3/§7.10.8）。
  - 非终态 `OnError`：有界队列保留首个关键/致命错误+有界样本+丢弃/合并计数，不按 `(id,event)` 合并丢失错误链；同客户端串行、跨客户端由固定 worker 隔离、panic recover；late 错误不得无界重启 worker；默认 sync 仍保持原等待上限；客户端 ReportQueue 已固定 64（仅 CLOSE_ERROR 可挤出非关键项）。
  - 通知 worker 由 Server 生命周期拥有，Stop 关闭标志后按预算排空/取消；Stop 超时不强停，回调完成后写回结果供重试收敛；挂死回调最多占固定 worker 槽位并暴露 pending/slow/timeout 指标（不采用旧 `NotifyInlineFallback`/`MaxResidualCallbacks` 内联降级设计）；GID/callbackScope 仅作辅助，重入防护依靠状态/ctx/槽位归属。
- **Stop 状态机/指标（阶段 0/1 已实施）**：已实现 `StopAttempts`/`StopLastErrorStage`/各阶段耗时/`closingEntry`（done/state/startedAt/resourceDone/firstErr，worker 退出后删除）与 `Stop` guarded task 前置检测；`stopStage` 持久化记录每阶段 done/started/最后错误（heartbeat、waitInFlight、closeClients、httpShutdown、waitGroup、releaseTask、clearSpaces、drainCallbacks）、ctx 失败后重试仅跑未完成阶段/必要等待、`drainCallbacks` 在 `clearSpaces` 前执行、`ErrStopCallbacksPending`、`StopNotifyMode` 配置/终端槽预准入；`stopOnce/wgWaitOnce/taskReleaseOnce` 保持一次性；并发 Stop 等待当前 attempt，等待类失败且 ctx 仍有效可进入下一 attempt。
- **自适应并发（opt-in，已实施）**：`Server.StopAdaptiveConcurrency` 默认 false；**不新增 `StopMaxClientConcurrency` 字段**；有效并发冻结优先级：`StopClientConcurrency > 0` 始终优先，否则 `StopAdaptiveConcurrency=true` 时 `clamp(GOMAXPROCS*4, 16, 64)`，否则沿用现有默认 16（详见 `next_batch_plan.md` §7.10.2）；connect `closeClientBatch` jobs 发送响应 ctx/worker defer 清理/锁嵌套已修复（`connect/close_batch_test.go` 覆盖）。
- **Stats 扩展（按评审精简）**：既有字段不变；保留阶段耗时/失败阶段/剩余资源/回调 pending/worker/通知队列深度/满/丢弃/合并/panic/duration 等最小集；删除内联降级旧指标；`StopResourceRemainingClients` 等命名与现有 `StopRemainingClients` 区分并冻结。
- **契约差异**：异步 opt-in 等待预算冻结为复用 `StopNotifyTimeoutSeconds`（0 默认 5s，1..300s；WSConfig int 秒，Server 内部 duration）与 `ErrStopCallbacksPending`（ctx 错误 `errors.Join`）语义，不再单独新增 `CloseCallbackWait/StopCallbackWait`（详见 `next_batch_plan.md` §7.10.3）；Stop 通知配置字段/JSON/默认值/范围/错误码与 sync 模式“校验但不分配/不生效”语义按 §7.10.8 冻结；默认同步契约不变；异步模式文档声明 OnClosed 可能与 HTTP Shutdown/空间清理并行，不应假设空间表仍存在。

### 5.4 测试矩阵（简述）

阶段 0/1/2 已实施测试：`round9_stop_phase_test.go` 覆盖 `Stop` guarded task ctx 自调用矩阵、命中时状态/stopCh/stopRunning/任务释放/指标/goroutine 均不变、Stop 各阶段耗时/失败阶段/重试清空断言、`closingEntry` 状态与 nil 边界、并发 Stop 指标；`stop_notify_test.go`/`stop_notify_edge_test.go`/`stop_adaptive_concurrency_test.go` 覆盖默认 sync 回归、async `closeOutcome`/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`/错误队列/`drainCallbacks`/回调并行可见性/panic/重入/GID/自适应并发边界与 goroutine 收敛；`connect/close_batch_test.go` 覆盖 connect `closeClientBatch` ctx/worker 清理。

## 6. Map 与快照安全优化（map.go / space.go 等）

### 6.1 现状风险

- 默认 `Map` 单 `RWMutex` 不分片；已提供 opt-in `ws.NewShardedMap`（默认路径/内部表仍单分片，`Server.clients` 可用 `server_clients_shards` opt-in 试点）；`Map.Range` 默认路径自 B22 起内部有界复用快照缓冲（容量上限 16384、可独立回滚；公开 `MapBuffer` 仍 opt-in）；原实现 `SnapshotInto/RangeInto` 的条目类型不可显式命名（首期安全加固后已导出 `MapEntry` 并保留 `mapEntry` 别名，见开头“首期安全加固实施状态”）。
- `SnapshotInto` 复用 `buf[:0]` 未清理旧尾部条目，缩容或 `nil Map` 复用可能保留旧指针延长对象生命周期（潜在数据泄露/GC 保留）。
- `Space.Clients`、`Client.Spaces`、`Server.Spaces` 字段已私有化，通过 `GetClients()`/`GetSpaces()` 返回内部并发安全 `*Map` 指针用于兼容/查询；成员/空间关系仍必须通过 `Join`/`Exit`/`DeleteClient`/`JoinSpace`/`DeleteSpace` 等事务 API 维护，直接修改 Map 元素仍可能绕过成员不变量；`SetClients`/`SetSpaces` 为锁内替换字段的低层 setter（nil 安全）。内部多处二次读取字段（如 `space.go:530-535` 先判 nil 再读成员表）曾存在 TOCTOU；外部运行期无锁替换/直写元素仍可能破坏关系不变量。
- `space.snapshotMembersInto` 曾直接访问 `clients.mu`/`clients.m`（`space.go:535-541`），把 Space 与 Map 内部结构耦合（首期安全加固已改为本地捕获成员表 + 包内快照 helper；字段已私有化，对外经 `GetClients()`/`GetSpaces()` 访问，见开头状态）；外部直接修改成员表元素/`memberTokens` 仍可能绕过关系不变量，现有测试依赖需兼容。

### 6.2 安全不变量

- `Range/RangeInto/SnapshotInto` 回调始终锁外，允许回调内重入读写 Map；panics 不遗留锁/未归还缓冲；快照是一致时点完整键值视图；迭代顺序不保证；嵌套 `RangeInto` 不得复用同一 buf。
- nil/零值 Map 安全；公共 `Insert/Set/GetOrInsert/Get/Del/Len/String/Range` 语义与签名不变；nil Map nil 安全；值含锁禁止复制。
- 不保留意外引用：缩容/归还前清理旧引用；缓冲有槽位/容量上限；池化仅限内部、不返回外部、不接收用户切片；回调值拷贝不与后续复用竞争。
- 锁序：Map 内部锁为叶锁；Space/Client 复合路径使用 `Client.RWMutex -> SpaceMutex -> Map`；全量快照若分片需固定分片升序全锁保持一致性。
- 字段/访问器契约：成员/空间表字段已私有化（对外经 `GetClients()`/`GetSpaces()` 访问），内部在 owner 锁下一次捕获成员/空间表本地指针避免 TOCTOU；setter 按相应锁替换字段（nil 安全，低层设置器）；nil/零值/畸形条目安全降级不 panic；文档明确直接修改 `*Map` 元素/运行期替换绕过成员不变量为不支持行为，成员关系须经事务 API 维护。

### 6.3 方案设计（分阶段，安全优先）

- **Phase 0/1 低风险 P0 修复（建议优先落地）**：
  1. 修复 `SnapshotInto/RangeInto` 复用/缩容/nil 返回时清理旧元素（`clear` 旧长度/归还前清理有效容量），避免隐藏引用；`heartbeatBuf`/空间成员缓冲增加容量上限/收缩策略。
  2. `space.snapshotMembersInto` 改为在 `SpaceMutex.RLock` 下本地捕获私有成员表 `s.clients` 并通过 Map 包内快照 helper 获取 entries（不再直接访问 `clients.mu/m`），再在空间锁内组装 memberTokens，额外 entries 可复用有限缓冲；所有内部成员表访问在 owner 锁下本地捕获，消除 TOCTOU。
  3. 导出 `MapEntry[K comparable, V any] struct{ Key K; Value V }`，`SnapshotInto/RangeInto` 使用 `[]MapEntry[K,V]`，包内保留 `type mapEntry = MapEntry` 别名兼容旧测试；API 增量源兼容，外部可显式声明缓冲。
  4. 空间/服务端对畸形条目（key/ID、nil、token、owner 不一致）安全跳过/返回既有哨兵；更新访问器契约与锁序注释/README。
- **Phase 2 分配优化（需基准证明）**：公共 `Range` 暂不池化（保持 1 次分配）；内部热路径继续 `RangeInto` 复用；如 profile 证明 GC 瓶颈，再引入内部自有缓冲池（per-Map/包内、限容量、clear+defer 归还、panic 安全、绝不返回用户），并保留 `SnapshotInto(nil)` 回退。
- **Phase 3 分片试点（不默认）**：仅当基准/压测证明 per-key 锁竞争是热点后，先私有 `Server.clients` 或 opt-in 构造器试点；证书 `hash/maphash.Comparable` 哈希、64 分片；单 key 操作只锁单分片；`Len/Range/SnapshotInto/RangeInto/String` 必须按固定升序获取全部分片 RLock 复制快照后释放再回调以保持快照一致性，不能逐分片弱一致拼接；全量快照仍为关键路径，收益需验证；小 Map（每 Client 的成员空间表）不默认分片以免内存/初始化膨胀。保留单锁默认与 `shardCount=1` 等价回退。

### 6.4 测试与验收

nil/零值/空 Map、外部 `package ws_test` 使用 `MapEntry` 与旧推断调用编译兼容、缩容/nil 复用清理旧引用（GC/finalizer 或内部检查）、回调重入全方法组合/嵌套独立 buf/提前终止、并发读写/同 key `GetOrInsert` 原子性/快照一致性、访问器返回 Map 的 nil/零值/畸形条目兼容；**Map opt-in 分片已实施**并已有升序全锁/panic 释放/并发快照测试（`internal/pkg/concurrentmap/sharded_test.go`），后续可补小 Map 内存与完整分片矩阵基准；race/stress/100% 覆盖；benchstat 对比 Range/RangeInto/心跳/空间广播无回退。

## 7. Pool 剩余安全优化（internal/pkg/pool）

> 实施状态（2026-12-20，两批+第一批低风险；首期 `23b1ca8` 已提交、第二批与第一批低风险位于已提交于 `a1ca29e`）：**首期安全加固已实施**等待/唤醒核心（一次性 waiter/channel、`stateCh` 条件广播、锁外 ctx、panic/日志顺序、单池锁）与 `TaskWrapper` 复用；**第二批已按 0.4.D.3 实施 opt-in TaskGuard/checked API**（`SubmitGuarded(ctx, task func(context.Context)) error`、`RunGuarded(ctx, task func(context.Context) error) error`、`ReleaseContext(ctx) error`、`ReleaseTimeoutContext(ctx, timeout) error`、`TuneContext(ctx, size) error`、`ErrReleaseFromTask`/`ErrTuneFromTask`；每任务唯一令牌=池指针+原子 id+active，仅任务开始激活、返回/panic 清理；包装 ctx 保留 Deadline/Done/Err/Value；任务内自调用立即返回对应错误不自死锁；跨池/逃逸 ctx 按外部调用；子协程继承 token 属逃逸风险；旧 API 语义/限制不变、不新增 Stats）；**第一批低风险已实施收敛版集成**：新增纯查询 `(*Pool).IsTaskContext(ctx context.Context) bool`（nil/普通/跨池/结束/panic/取消跳过/提交失败逃逸 ctx 为 false；派生 ctx 在任务活跃期含子协程返回 true；不改变状态/不关闭等待/不启 goroutine、锁外调用 ctx.Value），`Server.Stop(ctx)` 状态机前检测当前 `GetTask().IsTaskContext(ctx)` 命中返回 `internal/pkg/pool.ErrReleaseFromTask`（不置 stopping/不关 stopCh/不启 goroutine/不累计指标/不聚合；根包未导出同名公开别名）。默认单池锁不分片（opt-in `ShardedPool` 独立提供、未接入 Server 默认任务池）；`SubmitTask/RunTask`/`SetTaskChecked`、B17a 多代池租约/旧池释放与 B21b 旧 Pool API/`SetTask` 移除已完成（`LegacySelfCallDetection` 仅为 Deprecated 兼容字段、默认 false 无行为影响）。

### 7.1 现状风险

- 单 `p.mu` 保护全部状态、队列与（原实现的）free list；`closeAdmission`/`Tune`/drain 持锁 O(n) 遍历并逐个 channel 发送；等待队列任意移除已 O(1) 链表化（HEAD 3966070）。（首期安全加固已移除 waiter/channel/timer free-list 复用并改用 `stateCh` 广播，见开头状态。）
- `ctx.Err()` 在锁内调用（多处 acquire/waitRetry/waitActive），自定义 Context 可能阻塞/重入导致锁内问题；acquire 唤醒主要依赖 ctx 取消，缺少显式 grant/queued 状态校验。
- 任务内调用 `Release/ReleaseTimeout` 仅文档禁止、无运行时保护（第二批已提供 opt-in checked API `ReleaseContext/ReleaseTimeoutContext/TuneContext` 供 guarded 任务安全探测；旧 API 仍不检测）；`Server.Task` 字段已私有化，应通过 `GetTask()` 读取（`Server.releaseTask` 应本地单次捕获），避免运行期字段变化导致不一致；后台 Release 可能因阻塞任务长期驻留；指标有限。

### 7.2 安全不变量

- `active = 执行中 + 已准入已提交 + retryWaiting` 与队列节点数一致；名额恰好释放一次；准入严格 FIFO 不插队；ctx 取消不执行任务，grant 后取消释放名额；`closed` 后拒绝新准入；已准入任务/重试按契约收敛。
- `Release` 返回时 `active==0`；`ReleaseTimeout` 超时仍保持关闭且可重试；`ReleaseTimeout<=0` 语义不变；任务内调用不得自死锁或静默吞掉旧 API 调用。
- waiter/timer 不在挂链或有待消费信号时复用；锁内禁止用户任务、logger、`ctx.Err/Done/Value` 与阻塞操作；无丢失唤醒、无泄漏、无死锁。
- `Stats/Active/Waiting/RetryWaiting/Running` 语义兼容；`Nonblocking`/`MaxBlockingTasks`/`OverloadRetryWindow`（默认 1s、负数无限）语义不变。

### 7.3 方案设计（保留单状态锁、不做队列分片）

- **缩短临界区 + 显式 waiter 状态**：waiter 状态 `free/queued/granted/closed/canceled` 与所有权明确；取消/关闭由等待者自我 O(1) 移除；**按 0.4.D.2 修正，最终实现不复用 waiter/channel/timer，每次等待使用全新一次性 channel**；acquire 醒来显式校验 grant/closed/ctx 状态，不依赖隐式推断。
- **广播替代遍历**：一次性共享 `closedCh`（关闭时 `close` 一次，天然 O(1) 唤醒全部等待者且不覆写）；惰性 `zeroCh`：`active==0` 时关闭并广播，替代 drain 等待队列链表（`waitActive` 等待者复用该广播/生成，消除持锁 O(n) 发送）；`Tune` 变更容量使用共享广播 + `notifyGen` 防止丢失唤醒；单槽释放仍只 `wakeRetryOne`（避免重试惊群）。
- **`ctx.Err()` 移出锁**：锁外预检 + 锁内状态复核，锁内不调用任何 Context 方法（自定义 Context 可能阻塞/重入）。关闭/取消路径若需唤醒 channel 使用非阻塞 send 或预分配容量 1。
- **任务 panic/日志隔离**：wrapper `defer` 先释放槽位/归还 wrapper，再独立 recover 任务 panic 与 logger panic，日志失败不影响释放；保证任务 panic 不会跳过名额释放。
- **任务内自调用检测（第二批已按 0.4.D.3 实施 opt-in 子集；第一批已实施 `IsTaskContext` + `Server.Stop` 收敛版集成）**：不使用 `runtime.Stack` goroutine ID/unsafe getg。已新增 `TaskGuard` 独立 token（池指针+原子递增 id+active 标记，每次提交唯一、不复用防 ABA）仅通过 opt-in `SubmitGuarded(ctx, func(context.Context)) error` / `RunGuarded(ctx, func(context.Context) error) error` 传递包装 ctx（保留 Deadline/Done/Err/Value，不改旧 `SubmitContext/Run` 的 ctx 身份/`Value` 语义）；已新增 checked API `ReleaseContext/ReleaseTimeoutContext/TuneContext` 与错误 `ErrReleaseFromTask/ErrTuneFromTask`；旧 `Release/ReleaseTimeout/Tune` 不 panic、保持限制并与文档一致（任务内仍禁止且不检测）；token 仅在任务真正开始执行时 active、返回/panic 清除，跨池/任务结束逃逸 ctx 按普通外部调用，子协程继承 token 属逃逸风险（任务仍活跃时仍识别拒绝，结束后失效）。**当前状态**：`(*Pool).IsTaskContext(ctx)` 纯查询已实施（含派生 ctx/子协程活跃期识别、nil/跨池/结束/取消跳过/提交失败 false、不改变状态/不关闭等待/不启 goroutine、锁外 `ctx.Value`）；`Server.Stop(ctx)` 在状态机前 `GetTask().IsTaskContext(ctx)` 检测，命中返回 `internal/pkg/pool.ErrReleaseFromTask`（不置 stopping/不关 stopCh/不启 goroutine/不聚合；根包未导出同名公开别名）；`Server.Stop` 入口一次捕获 `GetTask()` 快照并同时用于 `IsTaskContext` 预检与本次 `stopAttempt/releaseTask`（避免换池竞态）；`taskReleaseOnce` 首次绑定释放池；B17a 已完成多代租约/`TaskContextPool`/旧池恰好一次释放，B21b 已移除运行期 `SetTask` 换池；当前 `SubmitTask/RunTask`/`SetTaskChecked` 已实现；旧任务无令牌限制不变。（2026-12-22 解冻更新：`SubmitTask/RunTask` 与换池治理纳入 P2-1；旧 Pool API/GID 自调用检测已按 V2-12 移除，`LegacySelfCallDetection` 为 Deprecated 无行为兼容字段；guarded ctx 令牌仍是精确通道。）
- **指标/观测**：扩展 `Stats`（等待时长、锁指标默认关/测试与 opt-in、取消原因、队列深度/峰值、Postponed/Overload 等）只追加字段；高开销采样仅诊断模式启用。（已实现 opt-in `Options.ExtendedMetrics`（wait/cancel/self-call 指标）与 `Options.LockSampleEnabled` 锁采样；默认关闭均为 0）
- **分片/原子快路径不默认**：仅在 profile 证明单锁为热点后另立项；分片会破坏全局 FIFO/关闭一致性，需要全局序列化/ticket 方案；默认保持单锁。

### 7.4 分阶段与测试

- 顺序：基线/指标骨架 → 等待/唤醒核心重构（显式状态、closedCh/zeroCh、ctx 移出锁，保留旧路径临时开关）→ panic/日志隔离 → TaskGuard/checked API → 指标扩展 → Server 集成 → （仅 profile 证明后）原子/分片实验默认关。
  - 当前状态：等待/唤醒核心与 panic/日志隔离已在首期安全加固实施；TaskGuard/checked API 已在第二批实施；`IsTaskContext` 与 `Server.Stop` 前置检测已实施；`SubmitTask/RunTask`/`SetTaskChecked`、多代租约、旧 Pool API/`SetTask` 移除、`Options.ExtendedMetrics` 与 `Options.LockSampleEnabled` 已完成；分片/原子快路径保持 opt-in（默认单池单锁）。
- 测试：FIFO/禁止插队、随机阶段并发取消、饱和 Nonblocking/MaxBlocking、ctx deadline/伪唤醒、千级等待者关闭/释放/超时重试、任务 panic 与 logger panic、`stateWatch` 冻结注入、一次性 waiter 无陈旧信号、跨池 token 失配、`-race -shuffle -count` 多 GOMAXPROCS、泄漏检查、100% 覆盖。第一批已补 `internal/pkg/pool/safety_isctx_test.go`（nil/普通/活跃/派生/取消/panic/跳过/提交失败/跨池并发/Value 锁外）与 `round9_stop_phase_test.go`（Stop 自调用矩阵/状态与指标不变）。**实际取舍**：首期实现按 0.4.D.2 禁止 waiter/channel/timer 复用，等待路径分配/延迟相较第五轮复用基线（Submit ≈664–711ns/1 alloc、SlotHandoffWake 6 alloc，仅历史基线）上升；当前未重测、不编造新数值；关闭持锁近似 O(1) 但全量唤醒成本如实记录。

## 8. 故障注入、观测与全局 CI/评审门禁

### 8.1 故障注入矩阵

| 场景 | 注入方式 | 断言 |
|---|---|---|
| 回调未返回（用户回调阻塞由使用方负责） | 回调内 `entered` + `<-release` 阻塞，覆盖 OnClosed/OnError/SpaceAuth/OnAuth/OnConnect/AuthProvider | 验证框架锁外调用/panic 隔离/有界并发/超时计数/有界队列行为与不强制终止边界；回调快速返回时内部清理不被卡住、队列/worker 有界、超时后重试收敛、释放后回调完成且恰一次 |
| 慢网络 | 可阻塞 `net.Conn` wrapper/可注入 listener/dialer；阻塞写、部分写、写超时、延迟 Close | 队列满按策略拒绝；关闭排空/强关受 deadline；预算归还；无 goroutine 泄漏 |
| 队列满 | 小 `send_queue_size`/`max_queued_bytes`/广播队列容量/connect 队列 | 返回正确哨兵、丢弃计数增加、无预算泄漏、慢消费者阈值仅触发一次 |
| 时钟跳变 | 内部 fake clock：前进、边界相等；自定义 Clock 违约回退 | 心跳只以单调投影/源时间字段重算；认证绝对超时不被续期；退避/超时确定复现 |
| 关闭竞态 | 故障点在状态迁移后/清理前暂停；回调内 Close/Stop；并发 Join/Exit/Delete/Broadcast/Send/Reconnect | 状态只前进、完成边界正确、错误共享、无重复清理/死锁/marker 泄漏 |
| 预算耗尽 | 低总/本地字节上限；共享帧 N 收件人；入队失败/panic/强关/排空交替 | 预留释放平衡、无负值、共享引用归零才释放、默认逻辑计费不变、opt-in 可回滚 |
| Worker 饥饿 | 占满 close/notify/write/broadcast worker 或 pool 槽位；慢写/回调未快速返回 | 主循环/读协程不被框架自身阻塞拖死（用户回调阻塞由使用方负责）；剩余任务可观测/可取消/超时可重试；无无界 goroutine |

### 8.2 观测与文档契约

- 新增 Stats 字段集中由集成 owner 追加：**已实施** Stop 阶段 0/1/2（`StopAttempts`/`StopLastErrorStage`/阶段耗时/`ClosingClientsRunning`/`ClosingClientsQueued`/回调 pending/worker/队列深度/丢弃/panic/duration 等）、心跳（既有 `HeartbeatScans`/`HeartbeatTimeouts`/`HeartbeatScanNanos`/`HeartbeatCloseDispatch` 与 `HeartbeatScanMode`/index due/rearms/rebuilds/fallbacks/shadow checks/mismatches）、帧预算（`BudgetMode`/`SharedFramesActive`/`SharedFrameBytes`/`FrameBudgetReserves`/`FrameBudgetReleases`）、广播（16 个 `SpaceBroadcast*` + Auth* 计数）、connect（公开 `AsyncErrorDroppedCount()` 与 `SendQueueStats()`，`SendQueueConfig` 反射契约）、预算 `BudgetAnomalies`/`ForceSettledEntries`/`ReportQueueDropped`；**已补充实施（opt-in/观测）**：pool `Options.ExtendedMetrics`（wait/cancel/override/self-call 指标）与 `Options.LockSampleEnabled` 锁采样 opt-in、Map `NewShardedMap`/`Server.clients` `server_clients_shards` 试点、版本 shadow 观测与 `Server.ActiveCallbacks()`；**待做/残余**：Map/Pool 分片默认切换（B22 评审保持 opt-in）、生产长期 shadow/固定环境 benchstat/正式发布签核（发布流程项）。
- Gate 0 与门禁状态：`internal/clock`（已注入心跳索引路径、Pool 重试 timer 与 connect 重连退避/稳定期；其余真实 I/O/context 时间保持系统时间）与 `round8_contract_test.go`（`WSConfig`/`ServerStats`/`ClientStats`/`connect.SendQueueConfig`/`SendQueueStats`/`pool.Stats` 契约）已实施；`internal/faultpoint`（含热路径 hook）/`ws_faultinject`、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job、nightly benchstat/pprof 与 `testdata/bench` 基线已实施（已提交于 `a1ca29e`）；B19a/B22 本地固定环境证据见 `p6_profiling.md` §10。
- 命名：累计计数 `_total`，瞬时量无后缀，导出耗时秒/Stats 保持 `Nanos` 风格；禁止 user/space/url 高基数标签；日志限频“首次 + 每 N 条或时间窗”，不在持锁区写日志。
- 文档同步：README/GoDoc/性能文档/设计文档/`test/index.html`；新增 Stats/配置字段已由 `round8_contract_test.go` 做轻量反射契约测试（`WSConfig` JSON/README 配置章节、`ServerStats`/`ClientStats` README 字段），防止漂移；Gate 0 最小集已实施（已提交于 `a1ca29e`）。

### 8.3 CI/评审门禁要点

- Job 拆分并行：static+coverage、race/stress、benchmark、fuzz+faultinjection；`go mod tidy -diff`、`git diff --check`、`go mod verify`；保留逐包 100% 覆盖率与无 statements 包测试存在检查。
- 当前状态：CI 已拆分 lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/vulncheck 并行 job，并新增 nightly（benchstat 固定伪版本/时间门禁/fuzz 60s/goleak/pprof）；faultpoint 独立 `ws_faultinject` job（豁免 100% 覆盖率、不做跨构建合并）、goleak `leak` job、PR benchmark allocs/op 硬门禁与 `testdata/bench` 固定基线已落地；clock/契约测试作为普通测试运行。
- PR：`gofmt`、`vet`、`go test -race -count=3 -shuffle=on -timeout=10m ./...`（关键并发测试可额外 -count=20）；fuzz 全包枚举每次 5s（nightly 60s）；benchmark 正则匹配校验 + smoke + benchstat（allocs 硬门槛，时间阈值稳定 runner）；goleak/pprof 泄漏检查；`-tags=ws_faultinject` 故障注入 Job。
- 每项 PR checklist：不变量/锁序/状态机/预算公式文档；legacy/shadow/new 开关与回滚用例；故障注入与确定性测试；无新增白盒直写/sleep；覆盖率行为断言；benchstat 无回退；文档/Stats/配置同步；出现 shadow mismatch/race/死锁/预算异常/超时无法收敛/bench 回退任一即回退或不合入。
- 文件所有权：root `server.go/safe.go`（心跳/Stop）与 `client.go/space.go/map.go`（预算/广播/Map）拆分；`client.go` 同一时间只允许一个 owner（Space 异步与 Stop 异步必须串行合并）；共享接口先出契约 PR 并冻结（frameBudget/发送队列/通知队列/clock/faultpoint/Stats）；`README.md`、性能/设计文档、CI 由集成 owner 汇总；共享文件禁止并行修改。

## 9. 推进顺序、依赖与风险评级

| 阶段 | 内容 | 前置依赖 | 风险 | 建议同步/并行 |
|---|---|---|---|---|
| Phase 0 基础 | 锁序契约、clock/faultpoint、Stats/文档契约、baseline/泄漏检查、白盒/sleep 治理 | 无 | 低 | 必须先做，全项共享 |
| Phase 1 低语义安全硬化（按 0.4 修正） | Map P0（used缓冲清理/比较删除/内部快照helper/MapEntry/TOCTOU）、预算条目状态 ownership/下界/重复释放/强关结算（不引入默认 frameBudget）、心跳单飞+同一 now 纯谓词+定向清理、重连通知普通 ring+每会话终态有界槽/锁外 stop/有界错误队列、Pool 一次性等待 channel/stateCh+gen/锁外 ctx/panic 顺序、`ReportQueue` 有界化 | Phase 0 | 中低 | 各包可并行；root `client.go`/`server.go` 修改串行合并；不改默认外部语义 |
| Phase 2 opt-in 结构性优化（仅门禁通过后） | 心跳分桶时间轮索引/桶级最小堆（轮转仅备选，§7.10.4）、共享帧物理单次计费 opt-in（claim 位图，§7.10.1）、Space 同步组合校验 helper 化 + opt-in 异步广播/认证执行器（7a/7b）、Stop closeOutcome/阶段指标/opt-in 异步通知（终端槽预准入，§7.10.3/§7.10.8）、connect Phase 2 opt-in Reject/Wait 发送、Pool TaskGuard/checked API 与 IsTaskContext 集成 | Phase 1 + 接口冻结 + 红队门禁 | 中高 | connect/pool 独立可并行；Space 异步与 Stop 异步在 root 串行；默认行为均不变。**当前代码已全部实施**（均已提交）：Space 同步组合校验+结构化错误、异步广播/认证执行器、connect Phase 1+2、Pool TaskGuard/checked API/IsTaskContext+Stop 集成、Stop 阶段 0/1/2、Gate 0 clock/契约、 `internal/faultpoint`（含热路径 hook）/goleak/benchstat/nightly、心跳分桶时间轮索引、共享帧单次计费；Map/Pool 分片已 opt-in 实施；`SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection` 兼容字段、MapBuffer、全路径所有权发送/`FramePool` 已实施；B16–B23 已完成多代池租约、P7 默认化证据与 V2-5/V2-6 默认切换、v2 项及 NOTICE 定稿；历史时点待办/发布流程项（2026-12-24；2026-12-29 后续：前五项评估/专项 profile 本地补证/回滚演练/ubuntu-latest 基线已关闭或完成，生产长期 shadow/部署侧长稳/正式独立评审仍待）：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff |
| Phase 3 默认化/试点 | 心跳默认 index/轮转、按数据决定共享帧默认口径（大版本评审）、Stop 异步默认（谨慎，可能大版本）、Map 内部 `Server.clients` 分片试点（已 opt-in 接入 `server_clients_shards`，默认分片待 P7 证据评审）、回调 tracker 去锁、原子/分片 Pool 实验（默认不做） | 各自 shadow/opt-in 零差异 + 门禁 | 高 | 仅在前序稳定版本验证后逐项推进，默认项需兼容说明（B22 评审：V2-5/V2-6 已默认切换，其余 opt-in 保持关闭） |
| 不纳入默认路线（原结论；部分已解冻） | 原:公开 SendBytes/SendText 零拷贝、共享帧/用户缓冲 sync.Pool、goroutine ID 自调用检测；其余仍不纳入默认路线：Map 默认分片、Pool 队列分片/原子快路径 | — | 很高 | 零拷贝/帧池按 P6-2 先契约/opt-in/安全门禁/基准与回滚（已实现 opt-in 全路径 API，默认安全拷贝）；旧 Pool API 与 GID 自调用检测已按 V2-12 移除（`LegacySelfCallDetection` 仅 Deprecated 兼容字段）；Map 默认分片/Pool 队列分片仍待 P7 证据评审（B22 保持 opt-in） |

**推荐执行顺序（按 0.4 红队修正）**：Phase 0 基础设施 → Phase 1 首期最小安全子集（见 0.4.E：Map 缓冲/比较删除/helper、预算下界/owner/强关、心跳单飞/同 now/定向清理、重连通知有界/终态槽/锁外等待、Pool 一次性等待/锁外 ctx/panic 顺序、`ReportQueue` 有界化）→ Phase 2 各 opt-in 能力逐项立项（先独立可回滚的通知/同步校验，后异步发送/广播/Stop 异步通知/任务令牌）→ Phase 3 逐项默认化/pilot。所有阶段默认行为不变，任何门禁失败即回退该项，不以删测试/弱化断言/关闭 race 换取性能。

## 10. 子代理覆盖范围

- 心跳扫描与清理：现状证据、安全不变量（高连接数下 O(n) 扫描 CPU 属预期/正常现象，连接规模由已有 `max_connections` 限制）、分片分桶时间轮/桶级最小堆+懒校验/legacy 兜底、影子/opt-in/默认灰度、时钟与测试矩阵
- 空间广播：同步组合校验单锁域、结构化错误兼容层、opt-in 有界异步分发/分片 FIFO/删除停止生命周期、认证执行器、测试矩阵
- 共享帧预算：frameBudget/claim/inFlight 强关结算、逻辑 vs 物理计费、默认 opt-in 开关、下界检查与重复释放幂等、零拷贝/帧池风险
- connect：opt-in 异步发送 ring/单写 worker、AUTH 屏障/心跳请求/控制帧例外、关闭线性化与排空、重连通知环形队列/终态保护、测试
- Stop/回调：closeOutcome 资源/回调边界拆分、分级有界通知队列/内联降级/错误合并、阶段状态机与指标、自适应并发、重入/GID、测试
- Map：SnapshotInto 旧引用清理、字段私有化/访问器封装与 TOCTOU、MapEntry 导出兼容、缓冲池限制、分片可行性与不默认结论
- Pool：单锁保留、waiter 显式状态、closedCh/zeroCh 广播、ctx 移出锁、panic/日志隔离、TaskGuard/checked API、Server 集成
- 全局门禁：锁序、回调/关闭/预算不变量、faultpoint/clock、故障注入矩阵、Stats/日志限频、CI 增强、PR checklist/文件所有权/推进顺序
- 红队修正子代理（2026-12-20，只读审查初始方案）：心跳/Map 安全缺陷（索引锁序/ token/堆有界/时钟/影子/旧引用/分片降级）；预算/空间（帧引用竞态/claim 槽/组合锁递归与错误顺序/异步有界准入与认证槽）；connect/Stop（单写者与 SendMutex/AUTH 顺序/Close 排空与 closeDone/终态有界不合并/内联降级风险/阶段持久化）；Pool/门禁（条件广播与一次性等待/ctx 锁外/一次性 channel/Token 逃逸/clock/faultpoint 隔离/CI 覆盖构建）。

> 说明：本文件为安全设计方案汇总（含 0.4 红队修正）；0.4.E 首期最小安全子集已实施并提交（`23b1ca8`），字段私有化已提交（`a62472f`）；第二批、第一批低风险与 Batch 3（#1/#2/#3/#5/#6/#7a/#7b，含生产热路径 faultpoint hook）均已在当前代码实施（已提交，状态见开头“Batch 3 实施状态”“第二批实现状态”“第一批低风险实施状态”与 `next_batch_plan.md` §7.13）；2026-12-22 追加实施 Map/Pool opt-in 分片、ReportQueue/Outbox/LocalBudget/EncodeFrame、Health 最小 API、访问器/快照与认证读截止时钟边界修正；完整剩余与文档差异汇总以 `remaining_plans_status.md` 和 `remaining_batches_blockers.md` 为准（2026-12-24 当前基线 `572fdbd`，B16–B23 已完成：SpaceManager/字段与锁私有化/live Map 收紧、`ServerMutex` 拆锁、协议 v2 默认 `auto`/畸形帧 `strict`、旧 Pool API/`SetTask` 移除、日志采样/lograte/Prometheus Histogram、Pool 锁采样、TLS reload+mTLS/SNI、`Map.Range` 默认内部优化、NOTICE 定稿；历史时点待办/发布流程项（2026-12-24；2026-12-29 后续：前五项评估/专项 profile 本地补证/回滚演练/ubuntu-latest 基线已关闭或完成，生产长期 shadow/部署侧长稳/正式独立评审仍待）：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff））；所有门禁项须在安全风险解决并通过后推进，用户回调阻塞由使用方负责，连接规模使用已有 `max_connections`。
