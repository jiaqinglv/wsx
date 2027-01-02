# 整体重规划（原冻结/暂缓/主版本项 + 公开零拷贝/帧池）

> **2026-12-29 目标修订**：原 P1-2 10k≤20ms/20k≤100ms 目标判定不合理并撤销，改按 N100 4 核基线设置内部验收目标（[`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4）；下方 2026-12-27 快照保留历史时点记录。

> **当前快照（2026-12-27，基于 `18d3db2` 与后续文档提交；历史实现基线 `572fdbd`，B16–B23 已完成）**：P0–P8 可实施项已全部收尾完成并提交推送；P1 状态归属（`OutboxQueue` 单一 owner、Phase 2b `Lifecycle`/`StopState`/`StopProgress`/`Metrics`、`internal/registry`、心跳协调器、`ServerMutex` 拆锁、`broadcaststate.Hub`/`clientstate.ConnState/Identity` 等）已落地；P2 多代任务池租约与回调控制 opt-in 已落地；P3 `SpaceManager` 单一数据源、字段/锁私有化、live Map/`SetClients`/`SetSpaces` 收紧与 connect 字段私有化已落地；P4 协议 v2/Codec/Legacy、V2-5 默认 `auto`、V2-6 默认 `strict`、V2-7 默认 reject + `allow_ping_pong`、V2-8 `RemoteAddr`/`Endpoint`、V2-10 根包 gin/Kratos 移除、V2-11 TLS 热更新 opt-in + mTLS/SNI、V2-12 旧 Pool API/运行期 `SetTask` 移除已完成；P5 clock/日志采样/限流/traceparent/Prometheus（含 `Histogram`）已接入且默认关闭零包装；P6 零拷贝/帧池等保持 opt-in、`Map.Range` 默认内部有界缓冲复用已启用；P7 仅 V2-5/V2-6 与 `Map.Range` 内部优化切换默认，其余 opt-in 保持关闭；P8 错误常量/测试治理/NOTICE 定稿完成。2026-12-27 另已完成 P1-1 security-scale 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证）与 `loadtest -dial-rate` 限速爬坡、P1-2 广播观测/opt-in 批处理与批处理基准、P1-3 独立进程 loadtest + 10k/20k/50k 复测（含性能配置 50k 上限评估通过）、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，`profiles/MANIFEST.txt` 2026-12-27 段）、P2-1 nightly smoke 门禁、P2-2 本地评估（`Server.Task`/`LegacySelfCallDetection` 已评估无需代码改动）。2026-12-27 后续实施未闭环项：P1-1 服务端 `max_concurrent_upgrades` 升级准入、P1-2 广播热路径优化（space/space_async/client 基准量化改善）、P1-3 connect 正常上下文（含可取消/超时/signal）每连接 goroutine 3→2（AfterFunc）。**仍未实施/未闭环**：P1-2 目标评审已完成（原数值目标未通过；`p1_2_target_review_2026-12-27.md` 拆分 Server fanout SLO 与端到端交付 SLO；B-next writer 池 P0/P1/P2 已实现并完成 10k/20k 独立进程 A/B（原目标仍未通过，见 `writer_pool_p2_measurement_2026-12-27.md`，默认 opt-in；P3 50k（pool4）全档通过且复测 `WriteErrors=0/WriteCloseErrors=0`，pool8 10k/20k 已实测（20k 扇出 p99 462.4ms 偏高、无稳定一致优势），慢消费者矩阵 3/3 + 压力用例 2/2（触发有界溢出/强制关闭）通过，关闭边界写错误已拆分 `WriterPoolWriteCloseErrors`；剩余 pool8 50k r2 已通过、10m soak r3 通过（用户决策不做 30 分钟长稳）、pool16 50k 与独立 driver 主机复核））、迁移/回滚复核与正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式 release signoff（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md) 与 [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md)）；范围外四项不变。

- 日期：2026-12-22（2026-12-24 收尾状态同步：B16–B23 已完成，基线 `572fdbd` 已提交并推送）
- 历史规划基线：`2df6367`（历史基线）；当前基线：`572fdbd`（B16–B23 实现与文档收尾已提交并推送；全量测试门禁通过；B8–B23 可实施切片完成，状态见 `../performance/remaining_plans_status.md`）
- 后续执行批次：B16 起见 [`remaining_batches_execution_plan_round2.md`](remaining_batches_execution_plan_round2.md)（2026-12-23 重新规划，覆盖 P1/P2/P5/P6 收尾、v2-A/v2-B、P7 默认化与 v2 发布、P8 收尾；2026-12-24 已收尾，残余见 `remaining_batches_blockers.md`）
- 决策：
  - `remaining_plans_status.md` §4 原“已冻结/暂缓/需重新设计/主版本候选”项**全部解冻**；
  - `remaining_plans_status.md` §5 原“公开零拷贝/帧池默认路线”**追加解冻**，纳入本规划 P6-2；
  - 仍不解冻的仅剩：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单（部署/使用方边界，见 §7）。
  - 不再以“冻结/暂缓/主版本候选/风险过高不做”作为不推进理由；但所有项仍受安全、兼容、性能证据与发布门禁约束。
- 约束：非主版本阶段保持默认行为、协议与公共 API 兼容；破坏性变更统一集中在 v2 主版本发布轨道，并提供 deprecation 兼容层与迁移文档。全阶段保持：逐包 100% 覆盖率、`race`/`-shuffle`、`ws_faultinject`、benchmark/`gofmt`/`vet`/`git diff --check`、文档/Stats/配置契约同步。

## 1. 总体目标与执行原则

### 1.1 目标架构

1. **状态有唯一 owner**：Server/Client/Space/广播/注册表/心跳/关闭/发送队列的状态与锁按域拆分到 `internal/*` 与根包薄适配层，公开字段/锁逐步收口。
2. **回调与阻塞 I/O 锁外化且可控**：生命周期、关闭、心跳、广播、任务池回调边界清晰；回调超时/并发/残留可配置，回调责任边界文档化。
3. **空间成员单一数据源**：`SpaceManager` 统一维护成员/父子/版本 token，移除多份手工同步与绕过不变量的 live Map 写路径。
4. **协议与 API 可演进**：协议 v1/v2 协商与 Legacy 解码、完整事件回调、TLS/握手选项、标准库核心与 gin/Kratos 适配层分离。
5. **可观测与时间可测试**：clock 注入覆盖逻辑时间路径，traceparent/Prometheus/日志采样按独立包提供。
6. **性能与内存安全可验证**：Map/Pool 分片、零拷贝/帧池、索引/共享帧/异步能力都有 profile/shadow/基准证据与回滚开关；默认保持安全路径，默认化集中评审。
7. **主版本兼容可控**：v2 破坏性变更清单、deprecation 迁移期、兼容矩阵与发布门禁齐全。

### 1.2 两条兼容轨道

- **兼容轨道（当前主版本可合入）**：新增 opt-in API/配置、内部 owner 抽取、只读快照/访问器、性能观测/benchmark、补测试；保持公开字段/API/协议 wire 与默认行为兼容。
- **主版本 v2 轨道**：公共字段/锁私有化、live `*Map` 契约收紧、协议 v2 默认化/旧类型冲突治理、gin/Kratos 移除根包类型、`EnableTextCustom` 移除、旧 API/兼容 shim 清理、默认策略切换（需评审）。

### 1.3 原则

1. **先基础、后实现、再默认化**：P0 建清单/契约/基线 → P1–P6 按阶段实现（默认关闭/opt-in）→ P7 汇入默认化与 v2 发布评审 → P8 持续治理。
2. **每项可独立合并/回滚**：先冻结跨包契约与锁边再移代码；每项必须有开关/回滚方式、故障注入点、测试矩阵、覆盖率与基准验收。
3. **默认化迟于实现与证据**：所有默认切换必须有 profile/shadow/benchmark、兼容影响分析与回滚开关，禁止与实现同批默认启用。
4. **高风险能力先契约后代码**：零拷贝/帧池、回调超时、协议 v2、换池、回调作用域等先冻结所有权/时序/错误契约，再编码。
5. **范围外不混入**：§7 剩余范围外项若未来纳入，需单独立项（opt-in 配置 + 错误码 + 过期回收 + 100% 覆盖 + 兼容评审）。
6. **文档/契约即交付物**：README、示例、`round8_contract_test`、迁移指南、状态汇总与 benchmark 基线随阶段同步。

## 2. 阶段总览与执行波次

| 阶段 | 主题 | 主要内容 | 前置 | 兼容轨道 |
|---|---|---|---|---|
| P0 | 基线与契约冻结 | 锁边脚本/依赖清单、需求决策、profile/基准基线、迁移/发布模板 | 无 | 兼容 |
| P1 | 状态归属、并发与内存生命周期核心 | Phase 1c/严格 Outbox/完整 Outbox/CloseState/Phase 2b/Phase 3 拆锁与心跳协调器/owner 抽取/payload-buffer 所有权基础 | P0 | 兼容为主 |
| P2 | 生命周期、任务池与回调边界 | SubmitTask/RunTask、SetTask 换池、旧 Pool 自调用检测、Server 兼容池、回调作用域、OnHandshake/入站回调超时 | P0–P1 | 兼容 + 主版本 API |
| P3 | 空间单一数据源与公共字段/锁 | SpaceManager、公共字段/锁私有化、live Map/setter 治理、`connect.ClientConnect` 字段治理 | P0–P1 | 主版本为主 |
| P4 | 协议 v2、配置/TLS 与依赖适配 | 协议版本/Codec v2/Legacy、MessageID/格式统一、EnableTextCustom、ClientConfig TLS/自定义 TLS、gin/Kratos 拆分 | P0、P2–P3 | 主版本为主 |
| P5 | 时钟、观测与日志 | 完整 clock 注入、traceparent、Prometheus、通用日志采样 | P0 | 兼容/独立包 |
| P6 | 性能与内存深化（opt-in 实现） | Map/Pool 分片后续、公开零拷贝/帧池、回调无锁计数、Pool 指标、版本 shadow 预检、Map.Range 分配评估 | P1–P5（子项可提前） | 兼容 opt-in |
| P7 | 默认化、v2 发布与兼容收敛 | 默认化证据矩阵与切换、v2 破坏性变更/迁移/发布门禁 | P4/P5/P6 | 主版本/默认评审 |
| P8 | 持续治理（测试/清理/文档） | 未用错误常量、白盒/sleep 测试治理、NOTICE/示例/迁移文档同步 | 贯穿 | 兼容 |

**执行波次与依赖**：
- 波次 A：`P0`
- 波次 B：`P1`
- 波次 C（可并行）：`P2`、`P3`、`P5`；`P6` 中依赖 P1 的内部 opt-in 项（分片 profile、帧池原型、指标/预检）可并行启动
- 波次 D：`P4`（在 P2/P3 兼容迁移层完成后进入 v2 候选）+ `P6` 公开 API/内存项
- 波次 E：`P7`（在 P4/P5/P6 证据与 v2 清单齐全后执行默认化与主版本发布）
- 贯穿：`P8`

依赖主线：`P0 -> P1 -> (P2, P3, P5) -> P4 -> P7`；`P6 -> P7`；`P8` 贯穿。P6-2 零拷贝/帧池依赖 P1-2/P1-3/P1-7 与 P0-2/P0-3。

## 3. 各阶段详细规划

### Phase 0：基线与契约冻结

- **P0-1 全量状态/锁/API/测试依赖清单与锁边脚本**
  - 生成字段→owner→锁→不变量矩阵；登记全部锁节点/边（含 `ServerMutex -> heartbeatStateMu` 等现有边）；产出可重复锁序检查脚本并在 CI 机械校验新增反向边。
  - 统计白盒测试依赖（字段直访、字面量、channel/锁直操作、sleep/轮询），为 P1/P3/P8 迁移建清单。
  - 验收：脚本加载/校验当前代码零误报；新增反向边 CI 失败；清单与 `state_ownership_refactor_plan.md` 对齐。
- **P0-2 需求决策与契约冻结**
  - 冻结协议/API/运行语义决策：`EnableTextCustom` 移除；`MessageID` 完整事件回调入口；畸形帧统一策略；`RemoteAddr`/`Endpoint` 规范字段；未认证控制帧策略；`SetTask` 运行期换池返回错误语义；旧 Pool API 自调用检测方案；v2 协议版本标识/协商与 Legacy 规则；`SpaceManager` 未注册空间/无 Server 客户端归属；默认策略（OnClosed/索引/共享帧/异步/零拷贝等）是否进入 v2 默认切换的判定标准。
  - 冻结**零拷贝/帧池所有权契约**（P6-2 前置）：buffer/frame 所有权移交/保留方式、`Release` 通知时机（写入完成/失败/关闭/强关）、可注入 `BufferPool`/`FramePool` 接口边界、错误码与误用语义、预算结算与归还解耦规则、共享 payload 清零/池化禁止条件。
  - 冻结 v2 模块路径/主版本发布策略、弃用窗口（至少一个次版本保留兼容 shim）与迁移文档模板。
  - 验收：所有分歧项有明确结论/备选与回滚说明；不允许“未定”进入编码。
- **P0-3 profile/基准与测试门禁基线**
  - Map/Pool Phase 0 profile（排除外层 `ServerMutex`/`SpaceMutex`/`Client.RWMutex` 竞争）、分片矩阵/GC 断言前置方案；采集心跳、广播、connect 同步/异步、Stop、Pool、Map 分片、帧分配/零拷贝候选（1KB/64KB/1MB）固定基准。
  - 明确 `allocs/op` 硬门禁、nightly 时间阈值、profile/benchmark 目录与复现命令。
  - 冻结新配置/Stats/错误码最小集与命名规范，更新 `round8_contract_test`/README 契约模板。
- **P0-4 迁移、开关与发布模板**
  - 建立 API/字段弃用注释、迁移指南、CHANGELOG/README 更新流程；统一 feature flag/rollback 与旧路径回归测试模板；约定每阶段验收清单（race/faultinject/100% 覆盖/benchmark/文档）。
  - 验收：模板可被后续阶段直接复用；CI 门禁脚本就绪。

### Phase 1：状态归属、并发与内存生命周期核心

- **P1-1 Phase 1c 白盒测试 helper 全量迁移 + 严格 Outbox 封装**
  - 实现 `testSendRecv/Len/Cap/Enqueue/Dequeue/SetCapacity/Clear`、`testQueuedBytes/testSetQueuedBytes`、`testDrainDeadline/testSetDrainDeadline`、`testCloseDone/testSetCloseDone`、`testInFlightBusy`，按 `drainDeadline -> queuedBytes -> closeDone -> sendCh -> inFlightBusy` 迁移；保留 `sendCh==nil` 同步直写语义。
  - 将 `Outbox[M]` 由 channel-only 升级为严格结构体封装（含关闭 channel panic 测试接缝），先迁移测试再替换生产字段；旧 channel 直操测试仅留黑色兼容用例。
- **P1-2 完整 `Outbox`：`inFlight*` 与预算结算**
  - 迁移 `outboundMessage`/`inFlight*`/`forceSettledEntries`/预算结算所有权到 Outbox/Client 状态容器；定义与 `frameBudget`/`LocalBudget` 的边界（预算结算所有权、强关/panic 恰好一次、payload 生命周期不因结算清零）。
  - 验收：出队→在途→写完成/强关/panic/Close 全路径预算平衡；未初始化/零值全兼容；100% 覆盖、race/faultinject、基准无回退。
- **P1-3 `CloseState`/`CloseOutcome` 与 Stop 通知器联合**
  - 与 `internal/serverstate.StopState`/`stopNotifier` 共同定义跨包 `CloseOutcome` 契约；抽取 `resourceDone`/`closeDone`/`baseErr`/`callbackErr`/`panicErr`/错误聚合；保持 sync 默认与 opt-in async 两阶段语义、`faultpoint` 点、`OnClosed` 恰一次、回调锁外执行。
  - 验收：并发 Close/Stop/重试/panic/终端槽预准入/回调重入回归；锁边登记 `outcome.errOnce -> ...` 真实链。
- **P1-4 Phase 2b 完整 `Lifecycle`/`StopState`/`CallbackControl`**
  - 定义 `LifecycleHooks` 与 `Stop` 阶段编排接口，迁移 `state`/`stopRunning`/`stopCh/stopDone/stopErr`/`wg`/Stop 指标；不改变阶段顺序/重试/错误聚合。
  - 评估并抽取低层 `GoroutineSet`/`CallbackGate`（信号量+residual/timeouts）；`OnConnect`/`OnAuth` 执行逻辑保留根包；迁移 `authSem` 等白盒写法。
- **P1-5 Phase 3 注册表、`ServerMutex` 拆锁与心跳协调器**
  - 将 `ServerMutex` 五类用途（`clients+pendingConns+tokenSeq/epoch`、`spaces`、`addr`、`OnBinaryMessage` 发布、`heartbeatIdx/heartbeatCompat`）拆到内部 owner；兼容轨道保留公开锁薄包装，v2 再移除公开锁。（2026-12-24：已完成真正拆锁——`serverMutex`（clients/registry/pending 域）+ `spacesMu` + `callbackCfgMu` + `addrMu` + `heartbeatIndexMu`，保留 `serverLock()`/`fallbackServerMutex` 兼容；锁序与 `server_lock_split_test.go` 完成，lockgraph 当时基线 80 节点 / 42 边 / 143 未解析；2026-12-31 当时为 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析））
  - 抽取 `internal/registry.Clients`（ID 唯一/配额预留/owner token/epoch）与心跳状态协调器/纯索引数据结构（不持有 `*Client`）；消除 `ServerMutex -> heartbeatStateMu` 嵌套（锁外预取时钟/配置）。
  - 补 `clientsSnapshot`/registry 测试 helper；验收：注册/配额/Stop 准入关闭原子性、token/epoch 事务一致、心跳 10k 扫描 allocs 不回归。
- **P1-6 目标 owner 抽取**
  - `internal/broadcaststate.Hub`（空间异步广播协调状态）、`internal/serverstate.Metrics`（全局预算/共享帧/丢弃计数原子字段）、`internal/clientstate.ConnState/Identity`（身份快照与连接/认证/心跳状态，兼容轨道先只读谓词，v2 配合 P3 字段私有化）。
  - 验收：锁域清晰、无额外热路径分配、公开 API 兼容/迁移计划明确。
- **P1-7 Payload/帧所有权基础契约**
  - 在 Outbox/Client 状态模型中定义统一条目所有权/租约状态机（owned→queued→in-flight→written/failed/aborted→released）与单次释放凭证（CAS/claim 位图），区分“预算结算”与“payload 可回收/可复用”；为 P6-2 零拷贝/帧池提供内部基础接口。
  - 定义 writer 完成边界/Close/强关延迟归还钩子、panic 路径释放、共享 payload 引用计数与“writer 未退出禁止清零/池化”不变量；默认不改变现有拷贝/发送语义。
  - 验收：状态机/释放矩阵单测与并发/强关/panic 注入；锁外回调、无额外默认路径分配。

### Phase 2：生命周期、任务池与回调边界

- **P2-1 `SubmitTask`/`RunTask` 与 `SetTask` 运行期换池治理**
  - 新增 `Server.SubmitTask(ctx, func(context.Context)) error`、`RunTask(ctx, func(context.Context) error) error`，基于任务池快照/租约绑定；任务池代际/租约保证 Stop 等待所有绑定池、在途任务可收敛。（2026-12-23：`SubmitTask/RunTask` + guarded API + Stop 自调用检测已实现；B17a 已实现全运行期多代池租约/旧池恰好一次释放与 `TaskContextPool` 跨代识别）
  - `SetTask` 治理：新增 `SetTaskChecked`（仅 Created/Start 前允许，Running/Stopping/Stopped 返回 `*ws.Error`/`ErrorCodeState`，与 Start/Stop 通过 `startMu` 串行）；兼容轨道保留旧低层 `SetTask` 迁移期，v2 收紧/移除静默换池行为；旧 Pool API `LegacySelfCallDetection` opt-in 仅在历史兼容路径存在，B21b 已按 V2-12 移除旧 Pool API 与运行期静默换池 `SetTask`，`LegacySelfCallDetection` 保留为 Deprecated 兼容字段（默认 false、无行为影响）；全运行期多代池租约/旧池恰好一次释放已完成（B17a，含 `pool.TaskContextPool` 跨代识别）。（2026-12-24 收尾）
  - 验收：换池/并发提交/Stop 重试/多池释放/任务归属矩阵；`round9_stop_phase_test` 扩展为行为契约。
- **P2-2 旧 Pool API 任务内自调用运行时检测**
  - 旧 `Submit/SubmitContext/Run` 任务执行期间按需登记执行 GID（复用无分配 GID 解析；不作为安全边界；guarded ctx 令牌继续作为精确通道）：通过 opt-in `Options.LegacySelfCallDetection` 开启（**默认 false，避免 runtime.Stack GID 查询导致 `BenchmarkPoolSubmit` 约 915ns→5.4µs 的热路径回退**；开启后 `ReleaseTimeout` 同池自调用返回 `ErrReleaseFromTask`，无返回值的旧 `Release`/`Tune` 检测到自调用时直接返回，不关闭/不等待/不调整）；checked `ReleaseContext`/`TuneContext` 保持既有错误返回；子 goroutine 逃逸限制文档化；默认启用需 P7-1 基准/兼容评审。
  - 验收：旧 API 自调用不再死锁、跨池/逃逸/panic/结束后行为、基准无回退。
- **P2-3 `Server` 兼容任务池按需创建/移除**
  - `NewServer` 不再无条件创建兼容池；`GetTask` 按需惰性创建或返回 nil（兼容轨道保持原返回契约），`Stop` 仅释放实际创建/绑定的池；v2 评估移除兼容池或改显式配置。（2026-12-23：已实现惰性创建/非创建 Stop 快照/失败错误语义；显式 SetTask 覆盖/清空保留）
  - 验收：无任务池场景 goroutine/内存/Stop 行为；`GetTask/SetTask` nil 兼容；基准不退化。
- **P2-4 回调作用域与子 goroutine `Stop` 识别**
  - 提供显式回调作用域/ctx 令牌 API（如回调可获取的 `CallbackScope`），`Server.Stop(ctx)` 识别携带活跃回调令牌的派生 ctx 并返回 `ErrStopFromCallback`；不引入 goroutine-local 魔法，未携带令牌的子 goroutine 仍受 `StopTimeout` 约束。（2026-12-23：`Server.CallbackContext` 首切片已实现，令牌随回调返回失效/跨 Server 隔离）
  - 验收：回调内/派生子协程/逃逸令牌/并发 Stop 矩阵与文档。
- **P2-5 `OnHandshake`/入站消息回调超时与 ctx 取消**
  - 新增默认关闭的可配置回调超时/有界并发/残留统计（`OnHandshake` 与入站回调分别配置），保持锁外执行、panic 隔离与入站顺序/背压语义；超时只提前返回并计入残留，不承诺抢占运行中回调。（2026-12-24 收尾：B17b 已完成 `internal/callbackcontrol` 根包接入，`callback_control_enabled`/`callback_timeout_seconds`/`callback_max_concurrency` 默认关闭零行为变化；`OnHandshake` 超时/拒绝中止升级返回 504/503，`ServerStats.Callback*` 暴露活跃/残留/超时等指标）
  - 验收：超时/残留上限/重试/关闭/顺序与吞吐基准；默认配置零行为变化。

### Phase 3：空间单一数据源与公共字段/锁治理

- **P3-1 `internal/spacemanager.Manager` 单一数据源**
  - 解决循环依赖：Manager 仅持有 ID/key/token/version/parent 关系纯数据，根包 `Space`/`Client` 提供薄适配；消除 `Space.clients`/`memberTokens`/`Client.spaces`/`Server.spaces` 多份手工同步。（2026-12-24 收尾：`internal/spacemanager.Manager` 纯数据管理器与根包适配/接入已完成；B20 S2 起 `Manager` 成为成员/token/版本/墓碑/父子/客户端空间关系单一数据源，已移除旧字段双写与包级 `spaceRelationMu`，`SpaceManagerMode` 默认 `manager`、`off`/`shadow` 仅诊断标签）
  - 收敛未注册空间与无 `WSServer` 客户端归属（Server 注册对象共享 Server Manager；独立对象使用本地/独立 manager 并在注册时迁移或拒绝，契约在 P0-2 冻结）；移除包级 `spaceRelationMu` 共享路径。
  - 成员不变量/并发 Join-Exit-Delete-Close/父子环路/Rename/广播 token 复核保持；验收含不变量断言与压力测试。
- **P3-2 公共可变字段与导出锁私有化**
  - 列表：`Client.Status/IsAuth/Conn/Name/HeartbeatTime`、`Client.RWMutex/SendMutex/HeartbeatTimeRWMutex`、`Space.SpaceMutex`、`Server.Config/Router/ServerMutex`；新增缺失访问器/快照与状态迁移方法（`LockExitSpace` 改为明确受控 API），不新增 fallback 锁。（2026-12-24 收尾：B20 S2 已完成根包公共可变字段/锁私有化与只读访问器/快照、`connect.ClientConnect` 字段/锁私有化与 `SetOn*` 迁移；`ServerMutex` 已拆为 `serverMutex`/`spacesMu`/`heartbeatIndexMu`/`addrMu`/`callbackCfgMu`，见 `v2_breaking_changes.md` V2-2）
  - 迁移步骤：兼容轨道补访问器/deprecated + 迁移示例/测试；v2 私有化/删除字段与锁，提供迁移文档与必要只读兼容方法（连接对象访问按安全审查最小暴露）。
- **P3-3 live `*Map` getter/setter 治理**
  - `GetClients()/GetSpaces()` 兼容轨道保留 live `*Map` 指针；新增只读视图/快照/受控遍历 API；低层 `SetClients/SetSpaces` 标记 deprecated，v2 移除或收紧为仅测试/构造期；成员/空间关系只能通过 Manager/事务 API 维护，绕不过不变量。
  - 验收：指针身份兼容测试迁移；快照/视图一致性/GC 回收；并发不变量压力测试。
- **P3-4 `connect.ClientConnect` 同名字段治理**
  - 与根包同步清单：`connect` 公开可变字段（`Clients` 等）提供访问器/快照，迁移示例/测试；v2 私有化字段与锁契约，更新 README/example。

### Phase 4：协议 v2、配置/TLS 与依赖适配

- **P4-1 协议版本化 / Codec v2 / Legacy 兼容**
  - 冻结版本标识/协商方式（升级握手或帧头版本位）、v1 兼容矩阵、旧类型 6/7 冲突处理、Legacy 解码开关、v2 默认启用条件；提供 `Codec` 接口/实现与零装箱热路径方案（接口化仅在基准通过后启用），保留 `EncodeFrame` v1 黄金帧基线。（2026-12-24：`internal/protocol` `Codec`/`CodecV1`/`CodecV2`、协商与 Legacy 解码及 v1/v2 互操作/矩阵/fuzz 已实现；V2-5 默认已切换为 `protocol_version=""`→`"auto"` 优先 v2（显式 `v1` 回退，旧 v1 客户端↔auto server 兼容、默认 v2 E2E 测试完成）；`MapLegacyType7ToSYS` 默认 false 仅 v1 生效）
  - 验收：v1/v2 互操作矩阵、黄金帧/模糊测试（畸形/截断/版本降级）、benchmark 无回退、v2 可回滚到 v1 配置。
- **P4-2 `MessageID` 与完整事件透传**
  - 新增完整 `*EventMessage` 回调入口（保留旧 `OnSystemMessage`/`OnTextMessage` 签名）；透传 `MessageID` 与原始 `Data` 编码语义，更新 `connect` 事件派发与 README；v2 评估是否统一旧回调签名。（2026-12-23：root `Server.OnEventMessage` 与 connect `ClientConnect.OnEventMessage` 已实现，设置后替代旧回调/事件表；未设置保持原行为）
- **P4-3 畸形帧策略统一**
  - 根包/connect 统一默认严格断开（安全优先），提供显式兼容/宽松策略配置（若兼容需要）；文档与错误分类统一；测试覆盖文本/SYS/二进制畸形帧阈值。（2026-12-24：V2-6 默认已切换为 `MalformedFramePolicy=""`→`"strict"`（首帧/首个畸形断开）；显式 `default`（根包阈值 16/connect 兼容继续）与 `lenient` 保留回退；策略校验/行为/`defaultization_contract_test` 同步）
- **P4-4 `RemoteAddr` 与 `Endpoint` 规范化**
  - 新增 `RemoteIP`/`RemoteHostPort` 等明确字段/方法，保留旧 `RemoteAddr` 迁移期；`Server.Endpoint` 增加请求上下文/转发 TLS 感知（如 `EndpointForRequest`），文档明确反代语义；v2 统一旧字段格式。（2026-12-24 收尾：`Client.RemoteIP/RealRemoteIP/RemotePort/RealRemotePort/RemoteHostPort`、`Server.EndpointForRequest` 与 `RemoteAddr`/`RealRemoteAddr` v2 规范化已落地（B21b）；旧字段保留兼容投影但值已按 v2 规范化）
- **P4-5 未认证阶段控制帧策略**
  - 增加可配置策略（不续期认证截止；是否放行 Ping/Pong 及计入可观测量），主版本评估默认拒绝/限流；不改变认证截止语义。（2026-12-24 收尾：`unauth_control_frame_policy` 已实现，默认 `""`/`reject`，opt-in `allow_ping_pong` 仅放行未认证应用层 PING/PONG 且不延长 `authDeadline`，非法值错误码 1045（B21a）；`HEARTBEAT/SYS_MESSAGE/RES_CONNECT`/自定义类型仍拒绝）
- **P4-6 `EnableTextCustom` 迁移**
  - 取消“暂未实现”长期悬置：按 v2 移除配置字段/JSON tag 与 README 条目，严格 JSON 下旧配置报未知字段，提供迁移说明；不实现原模糊语义。（2026-12-23：字段已移除，严格 JSON 拒绝 `enable_text_custom` 旧键；README/example 已同步）
- **P4-7 `ClientConfig` 握手头/TLS 选项与自定义 TLS 部署能力**
  - 增加 `ClientConfig` 独立握手 Header/`TLSClientConfig`/客户端证书/ServerName 等（明确深拷贝/并发只读语义）；根包支持自定义 `tls.Config`/客户端证书校验/opt-in 强制 TLS（`RequireTLS` 开关，默认关闭）；严格 `wss` 默认仍属 §7 范围外，默认化需另行解冻/立项。（2026-12-24 收尾：`HandshakeHeader`/`TLSClientConfig`/`RequireTLS` 客户端校验、服务端 `Server.SetTLSConfig` 自定义 `tls.Config`/`RequireTLS` 请求校验已实现；B21c 证书热更新 opt-in（`ReloadTLSCert`/`tls_reload_interval_seconds`）与 mTLS/SNI 扩展矩阵及深拷贝修复完成；严格 `wss` 默认仍属 §7 范围外）
  - 证书热更新/缓存并发安全、`Clone` 深拷贝、失败清理与错误码/100% 覆盖；TLS 测试矩阵（mTLS/SNI/过期/轮换）。（2026-12-24：`tls_mtls_sni_test.go` 已覆盖 SNI 多证书/`GetCertificate`/mTLS 真实握手/`RequireTLS`+可信代理/Reload 冲突/过期与错误证书/并发 Start；`tls_server.go` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`；严格 wss 默认仍范围外）
- **P4-8 gin / Kratos 适配拆分**
  - 核心包收敛到标准库 `net/http`/`UpgradeHTTP`/`ServeHTTP`/`Handler()`；gin/Kratos 适配移入独立可选包或模块（`adapters/gin`、`adapters/kratos`），v2 移除根包公开 `Router`/`Upgrade(*gin.Context)`/`Transport` 类型并保留 v1 迁移 shim；迁移示例、文档与依赖审计。
  - 验收：核心包不依赖 gin/Kratos（`go list -deps` 检查）；适配包兼容测试；模块路径/版本策略与 `go.mod` 评审。（2026-12-24 收尾：`adapters/gin` 与 `adapters/kratos` 可选适配包已实现；B21b 已移除根包 gin/Kratos 公开类型与依赖，核心包 `go list -deps .` clean，gin 仅保留给 `adapters/gin`）

### Phase 5：时钟、观测与日志（可并行，兼容优先）

- **P5-1 生产 `time.*` 注入 clock 扩展**
  - 扩展 `internal/clock`（timer/ticker/afterfunc 等最小接口，禁止包级可变时钟）；将 connect 重连退避与 Pool 重试 timer 改为可注入逻辑时钟（真实 dial/真实 I/O deadline/性能耗时保持真实时间）；Fake 覆盖并发/零值/负值/rearm。（2026-12-24 收尾：Ticker/AfterFunc 与 Pool `Options.Clock` 重试 timer 已实现；B18a connect 重连退避 clock 注入与确定性测试已完成）
  - 验收：重连/池重试确定性测试无 sleep；热路径 benchmark alloc/延迟无显著回退；真实时钟快路径可选。
- **P5-2 traceparent 最小解析与传播**
  - W3C traceparent 解析/校验（长度/全零/非法版本容错），接入升级 HTTP Header/请求上下文与出站握手/重连传播；用户回调/日志字段可读取 traceID/spanID；无消费方时零开销快速路径。（2026-12-23：入站 upgrade 解析/Client 访问器与 connect 出站 `ClientConfig.Traceparent`/重连传播/ClientConnect 访问器已实现）
- **P5-3 Prometheus 指标导出**
  - 先冻结 `Stats` 口径（counter/gauge/last-observation 区分）与指标名/基数限制；优先独立 opt-in 包/子模块，避免核心 `go.mod` 膨胀；`Stats` 快照到指标映射测试、并发读取、`/metrics` 不自动注册；或采用无依赖最小文本导出。（2026-12-24 收尾：`prometheus` 独立包已实现 ServerStats 与 ClientStats 数值/布尔字段导出；B18c 已实现 `prometheus.Histogram` 固定桶直方图、测试与文档/告警示例，作为独立 opt-in 包不自动注册、不改变既有导出文本/默认值）
- **P5-4 通用日志采样**
  - 提供可复用的采样/限频辅助或 `slog.Handler` 示例文档；错误/终态/关闭相关日志不得采样丢弃；connect/root 限频日志统一风格。（2026-12-24 收尾：`internal/logsample` 与 `internal/lograte` 已完成；B18b connect/root 日志采样默认关闭、单次包装同指针零分配，并保留关键日志非敏感 `trace_id`/`span_id` 属性；限频日志迁移至统一 CAS 时间窗 `internal/lograte`）

### Phase 6：性能与内存深化（opt-in 实现，默认路径不变）

- **P6-1 Map/Pool 分片后续路线**
  - 按 `map_pool_sharding_plan.md` 补 Phase 0 profile（排除外层锁竞争）、完整分片矩阵（shards=1/2/8/16/64 全方法）、分片快照 GC 回收断言、Map 更多操作/热点负载基准、`ShardedPool` 倾斜/延迟基准、小 Map 内存评估。
  - 依据 profile 做 `Server.clients` 内部试点（opt-in 开关）；API/语义扩展先冻结契约，默认保持单分片/单池直到 P7 证据评审。（2026-12-24 收尾：本地 profile/基准、分片矩阵/GC/额外基准、ShardedPool 倾斜/并行/Release 基准、`Server.clients` opt-in 试点与 B19a 混合读写/MapBuffer/Pool 对比基准已补，见 `p6_profiling.md`；B22 评审结论：`server_clients_shards` 保持默认 `0`、Map/Pool 分片保持 opt-in、默认 `NewMap`/单 Pool 路径不变）
- **P6-2 公开零拷贝 / 帧池（原范围外项，已追加解冻）**
  - **前置**：P1-2/P1-3/P1-7 完成 Outbox/payload 所有权与关闭语义；P0-2 冻结所有权移交/`Release`/池边界契约；P0-3 建立帧分配/GC profile 与固定基准。
  - **P6-2a 契约与原型**：
    - 现有 `SendBytes/SendText/SendData` 保持“调用方可立即复用/修改原 slice”的安全语义（默认仍拷贝/构造帧），不得改变现有 API 行为。
    - 新增 opt-in 显式所有权移交 API（可选命名如 `SendBytesOwned`/`SendFrame`/`FrameLease`，P0-2 冻结）：调用方移交 buffer/frame 所有权或保留 `Release` 回调通知，获知“写入完成/失败/关闭/强关”后才可复用；禁止未完成前重用（文档明确误用边界）。
    - 明确帧布局/buffer 提供者：帧头/类型+payload 布局、preallocated frame、可注入 `BufferPool`/`FramePool`（内部 `sync.Pool` 仅作为可实现后端，不默认启用、不池化未确认 writer 已退出的条目）；不清理/复用共享只读 payload，直到引用计数归零且 writer 退出。
    - 生命周期不变量：所有权凭证/状态机（owned→queued→in-flight→written/failed/aborted→released）单次释放（CAS/claim 位图），预算结算与释放解耦；Close/强关/写超时/panic 路径只解除阻塞并把归还延迟到 writer 真正返回后，禁止 use-after-put/UAF；不依赖 finalizer 承担正确性。
  - **P6-2b 内部帧缓冲池 opt-in**：仅库自有帧，先单播/异步发送队列，再评估广播共享帧；带开关与回滚；补分配/吞吐/GC 基准（1KB/64KB/1MB payload、单播/广播/connect 同步/异步）。（2026-12-23：`internal/framepool`、`clientstate.PayloadLease`、复用/分配基准与 lease→Release→Put 契约测试已实现，并已通过 opt-in 所有权发送 API/`ws.FramePool` 接入发送路径；默认安全拷贝路径不变）
  - **P6-2c 公开零拷贝所有权 API**：root `Client`/`Space`/`Server` 与 `connect` 同步/异步路径；新旧 API 并存、错误码/配置/Stats 契约与 README/示例同步；连接关闭/重连/排空/强关/多池/跨 goroutine 场景矩阵。（2026-12-24 收尾：root Client/Space/Server 同步与异步广播及 connect 同步/异步/重连所有权 API 与 `ws.FramePool` 已全路径 opt-in 接入；B22 评审后保持 opt-in，默认安全拷贝路径不变）
  - **验收**：payload 在队列/在途/强关/写错误/Close/panic 全路径零 UAF（race/压力+faultinject），所有权/预算恰好一次释放，池容量有界、不泄漏/不延长大 buffer 生命周期；热路径 allocs/op/延迟按基准改善且有回滚开关；新 API 覆盖/go vet/文档契约；默认路径零行为变化。默认化在 P7 评审。
- **P6-3 回调无锁活动计数/作用域 token**
  - 回调跟踪去锁/作用域 token（保留 GID 重入语义与 `goroutineSet` 兼容层）；仅在有基准证明热点后替换默认路径，否则 opt-in 诊断/内部实现。（2026-12-23：`Server.ActiveCallbacks()` 无锁活跃计数观测已实现；GID 精确判定语义未替换）
- **P6-4 Pool 扩展指标**
  - 增加等待时长、取消原因、自调用计数、可选锁采样（默认关/诊断 opt-in）；仅追加 Stats/接口字段并补契约测试。（2026-12-24 收尾：`Options.ExtendedMetrics` opt-in 实现等待 count/nanos/max、取消/超时/关闭原因、`SelfCallDetected` 与 ShardedStats 聚合；B19b 已实现 `Options.LockSampleEnabled` opt-in 锁采样（默认关闭、仅覆盖 `Pool.mu`，`Stats`/`ShardedStats` 新增 Lock* 字段，见 `p6_profiling.md`）；B22 保持 opt-in）
- **P6-5 `RecheckAuthOnSend` 版本 shadow 预检**
  - 成员/删除单调版本先只读 shadow 比对（不改变发送），最终仍精确 token 复核；shadow mismatch 观测告警后评估启用。（2026-12-24 收尾：`Space.memberVersion` + `MembershipShadowMismatches()` 只读 shadow 已实现，B19b `shadow_observation_test.go`/`BenchmarkMembershipShadowCheck` 完成并记录于 `p6_profiling.md`；B22 结论保持只读 shadow、未启用预检短路，缺生产长期观测与评审）
- **P6-6 Map.Range 分配优化评估**
  - 仅当 profile 证明 GC 瓶颈时引入内部缓冲池/`MapBuffer` opt-in；公开零拷贝/帧池由 P6-2 统一规划，不重复建设。（2026-12-24 收尾：`internal/pkg/concurrentmap.MapBuffer` 与根包公开 `MapBuffer`/`NewMapBuffer` 已实现且保持 opt-in，本地分配对比见 `p6_profiling.md`；`Map.Range` 默认路径内部有界缓冲复用已启用（无公开 API/行为/计费变化，可独立回滚））

### Phase 7：默认化、v2 发布与兼容收敛

- **P7-1 默认化评审矩阵与证据冻结**
  - 汇总所有 opt-in 能力证据：心跳索引 `legacy/shadow/index`、共享帧单次计费、Stop 异步通知/`StopAdaptiveConcurrency`、connect `SendQueue`、空间异步广播/7a/7b、Map/Pool 分片内部试点、回调无锁计数/版本 shadow、零拷贝/帧池、默认 `OnClosed` 策略、Pool 旧 API 自调用检测 `LegacySelfCallDetection` 默认化评估（`RequireTLS` 作为 opt-in 能力验收，严格 `wss` 默认不变）。
  - 每项产出：profile/shadow/基准结果、行为/兼容差异、回滚开关、迁移说明、风险接受人/门禁结论；未达标项保持 opt-in。（2026-12-24：`defaultization_evidence.md` 证据矩阵/固定环境 `-count=5` 基准/5 组 pprof/shadow 重复观测已补齐（`b22-final-*`、`b19b-shadow-*`、`profiles/MANIFEST.txt`、p6 §10）；V2-5/V2-6 默认已按 v2 主线目标切换，其余 opt-in 保持关闭）
- **P7-2 默认切换批次**
  - 通过评审的项分批切换默认：开关/配置默认值、文档/README/示例、契约测试、回滚演练；涉及行为或计费口径变化（共享帧 `GlobalQueuedBytes`、Stop 异步默认、OnClosed 默认异步、零拷贝默认路线等）必须归入 v2 或主版本迁移说明。
  - 每批可独立回滚；禁止与实现同批切换默认。（2026-12-24：V2-5/V2-6 默认已切换（`auto` 优先 v2/`strict`，保留显式 `v1`/`default`/`lenient` 回退）与 `Map.Range` 内部优化默认启用；其余 opt-in 未切换）
- **P7-3 v2 破坏性变更迁移与发布**
  - 集中执行/发布：公共字段与锁私有化、live `*Map` 签名/行为收紧、`SpaceManager` 改造、协议 v2 默认/旧类型 6/7 Legacy 处理、gin/Kratos 适配拆分与根包类型移除、`EnableTextCustom` 移除、旧 Pool API/兼容 shim 清理、弃用 API/字段最终移除。
  - 产出 v2 迁移指南、兼容矩阵、模块路径/版本策略、示例/文档更新、回滚/降级（v1 兼容模式）说明。（2026-12-24：`v2_breaking_changes.md` 破坏清单/兼容矩阵/迁移与回滚已同步；V2-5/V2-6 默认切换、ServerMutex 拆锁与 mTLS/SNI 扩展矩阵已登记）
- **P7-4 发布门禁与兼容回归**
  - v1 兼容测试/互操作矩阵、`go test -race -count=3 -shuffle=on` 关键包、faultinject、逐包 100% 覆盖、benchmark/benchstat 门禁、`govulncheck`、`go mod tidy/verify`、文档/契约一致性检查；任何失败阻断发布。

### Phase 8：持续治理（测试、清理与文档）

- **P8-1 未用错误常量/分类清理**：`CLIENT_ERROR_RED_MESSAGE`、`ErrorCategoryMessage` 等仅测试引用项决定生产化或弃用/删除，同步测试与文档。（2026-12-24 收尾：B23 P8-1 错误常量逐项 Deprecated/v2 处置完成并 `error_constants_contract_test` 契约化；`CLIENT_ERROR_RED_MESSAGE` 已标 Deprecated，`ErrorCategoryMessage` 确认仍有 connect 生产使用并修正注释）
- **P8-2 测试治理**：`round9_stop_phase_test.go` 白盒状态注入/短超时改行为断言/条件同步；迁移固定 sleep/轮询与白盒私有字段访问；保持压力/故障注入覆盖不降；goleak/pprof 基线更新。（2026-12-24 收尾：B15 已移除 `round9_stop_phase_test.go` 的 `time.Sleep` 与状态/`inFlight` 注入，改行为断言与集中 helper；B23 P8-2 非根包测试治理完成：connect/internal/example 白盒字段访问、固定 sleep/轮询迁移为访问器/行为断言/条件同步，根包仅保留集中 helper，压力/故障注入与 100% 覆盖保持）
- **P8-3 文档/示例/NOTICE**：`NOTICE` 最终定稿（`internal/pkg/pool`/`internal/pkg/idgen` 经核实无公开上游提交可追溯，按本地项目代码处理，不声称特定上游提交/tag/checksum，保留 MIT/版权文本与归档说明；归档说明待后续审计补充且不阻塞发布）；更新 README/example/`test/index.html`/迁移指南/CHANGELOG；各阶段完成后同步状态表、契约测试与基准基线。（2026-12-24 收尾：B23 文档/索引/NOTICE/示例/迁移指南已同步；lockgraph 当时基线 80 节点 / 42 边 / 143 未解析（2026-12-31 当时为 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析））；`scripts/releasecheck` OK）
- **P8-4 持续同步**：每阶段结束更新 `remaining_plans_status.md`、README 状态、锁定基线；新发现缺陷/回归按轮次记录进审查报告。

## 4. 映射表（原状态项 → 新阶段）

| 原 `remaining_plans_status.md` 项 | 新规划位置 |
|---|---|
| Server 任务提交辅助 API / `SetTask` 运行期池替换治理 | P2-1（配合 P0-2/P1-5） |
| `EnableTextCustom` 配置字段 | P4-6（v2 移除） |
| `ClientConfig` 握手头/TLS 选项与自定义 TLS 部署能力 | P4-7；默认策略 P7-1/P7-2 |
| `OnHandshake`/入站消息回调超时与 ctx 取消 | P2-5 |
| 协议/格式兼容差异（MessageID、畸形帧、RemoteAddr、Endpoint、未认证控制帧） | P4-1..P4-5 |
| 原运行语义边界（OnClosed sync、旧 Pool API、live Map/setter、Server 兼容池、回调子协程 Stop） | P2-2/P2-3/P2-4/P3-3/P7-2 |
| 生产 `time.*` 全面替换为注入 clock | P5-1 |
| 可观测性 traceparent/Prometheus/通用日志采样 | P5-2/P5-3/P5-4 |
| SpaceManager 单一数据源 | P3-1 |
| 公共可变字段私有化 | P3-2/P3-4 |
| gin/Kratos 适配拆分 | P4-8 |
| 协议版本化/Codec v2 | P4-1 |
| 性能后置/可选小项（回调锁、Pool 指标、版本 shadow、默认化等） | P6-3..P6-6；默认化 P7-1/P7-2 |
| 公开零拷贝/帧池（原 §5 范围外项，已追加解冻） | P6-2（基础 P1-7/P0-2；默认化 P7-1/P7-2） |
| Map/Pool 分片后续路线 | P6-1；默认化 P7-1/P7-2 |
| 状态归属重构后续阶段（1c/完整 Outbox/CloseState/Phase 2b/Phase 3/owner 抽取） | P1-1..P1-7（锁边脚本 P0-1） |
| 低优先级清理、测试治理与文档归档确认 | P8-1..P8-4 |
| 剩余范围外项（AUTH ACK/会话恢复、每 IP 限流/严格 wss 默认/Origin 白名单） | 仍在 §7，本次不解冻 |

## 5. 里程碑与推进顺序

1. **M0（P0 完成）**：锁边脚本/检查、需求与零拷贝所有权契约冻结、基准/profile 基线、迁移/发布模板完成；全量测试/race/faultinject/100% 覆盖基线保持。
2. **M1（P1 完成）**：状态归属与内存生命周期基础落地，Outbox/Close/Phase 2b/Phase 3/owner 抽取/P1-7 完成；公开 API 语义兼容；锁边清单无反向边；基准不回归。
3. **M2（P2+P3 完成）**：任务池/回调边界、SpaceManager、字段访问器/锁迁移层完成；兼容轨道保留 deprecation shim，形成 v2 破坏清单。
4. **M3（P4 完成）**：协议 v1/v2 互操作、TLS/Config、gin/Kratos 适配、EnableTextCustom 移除与迁移文档完成，v2 发布候选就绪。
5. **M4（P5 完成）**：clock/traceparent/Prometheus/日志采样可用且默认无开销；观测/文档契约同步。
6. **M5（P6 完成）**：Map/Pool profile/矩阵/基准、回调/Pool/版本 shadow 深化、零拷贝/帧池所有权+opt-in 实现与 UAF/race/faultinject/基准验收完成（默认路径不变）。
7. **M6（P7 完成）**：默认化证据矩阵评审、默认切换批次与回滚演练、v2 破坏性变更迁移/兼容矩阵/发布门禁全部通过并发布。
8. **M7（P8 持续）**：清理/测试/文档/NOTICE 收尾；状态汇总/README/示例/契约全量一致。

每项验收必须包含：行为/并发不变量测试、race + `-shuffle` 压力、`ws_faultinject`（适用项）、逐包 100% 覆盖（或明确豁免规则）、基准对比、配置/Stats/错误码契约测试、迁移/回滚文档。出现死锁/race/预算异常/覆盖下降/基准回退均回退该项修复后再推进。

## 6. 风险与缓解

| 风险 | 缓解 |
|---|---|
| 解冻后兼容面失控 | 兼容轨道先加访问器/新入口/opt-in；破坏性变更集中 v2；deprecation shim + 迁移测试 + 兼容矩阵 |
| 锁/状态重构死锁或竞态 | P0 锁边脚本/清单；按 owner 迁移；race/faultinject/压力测试；反向边 CI 检查 |
| 协议 v2/适配拆分破坏 wire/依赖 | 黄金帧/模糊测试/互操作矩阵；核心包与适配包依赖隔离（`go list -deps`）；v2 可回退 v1 |
| 零拷贝/帧池 UAF/泄漏/复用竞争 | P1-7 先建所有权/释放状态机与 writer 完成边界；P6-2 仅在 writer 退出后归还；Close/强关延迟归还；faultinject/race/压力/泄漏门禁；默认拷贝路径 + opt-in 回滚开关 |
| 默认化导致性能/语义回归 | P7-1 证据矩阵；无 profile/shadow/基准/兼容评审不切换；P7-2 与实现分离并支持分批回滚 |
| `SpaceManager`/字段私有化波及公开 API | 先快照/访问器/兼容层；v2 再移除；更新示例/测试/迁移文档；避免长期双写漂移 |
| 任务池换池/回调超时误伤 | 任务池租约/代际绑定与多池 Stop 等待；回调超时默认关闭、只提前返回并计数残留；文档明确责任边界 |
| NOTICE/文档漂移 | NOTICE 已定稿归档说明（非阻塞，后续审计补充）；每阶段同步 README/契约测试/状态表/基准基线 |

## 7. 本次仍不解冻的范围（范围外）

- 服务端 AUTH ACK / 会话恢复（使用方业务协议责任；如需要复用 `AUTH=1` 由使用方定义 payload/状态机）
- 每 IP 限流 / 严格 `wss` 默认 / `Origin` 白名单（部署/网关边界；库内仅提供现有 TLS/同源/认证能力；`RequireTLS` 等能力按 P4-7 以 opt-in 提供，严格 `wss` 默认不变，如要默认化需另行解冻/立项）
