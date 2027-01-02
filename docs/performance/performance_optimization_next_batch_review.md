# Batch 3 下一批优化方案评审记录

> **历史时点快照（2026-12-27，HEAD `c14d6bf` + 专项 profile/限速爬坡未提交改动；历史代码基线 `572fdbd`，B16–B23 已完成；以下未闭环项为当时记录）**：Round 2 B16–B23 已全部实现并提交推送；lockgraph `-check` OK（当时 100 节点 / 56 边 / 157 未解析，历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。**当前完成对照**：本文评审的 Batch 3 可实施项（#1/#2/#3/#4 收敛版/#5/#6/#7a/#7b）均已实施；后续 Map/Pool opt-in 分片、状态归属/HTTP/Health/Outbox/LocalBudget/EncodeFrame、`SubmitTask/RunTask`/`SetTaskChecked` 与多代租约、SpaceManager 单一数据源/字段锁私有化/live Map 收紧/`ServerMutex` 拆锁、协议 v2 默认 `auto` 优先 v2/畸形帧 `strict` 默认、gin/Kratos 根包移除、旧 Pool API/`SetTask` 移除、日志采样/lograte/Prometheus Histogram、Pool 锁采样、TLS reload+mTLS/SNI、`Map.Range` 默认内部缓冲复用、NOTICE 定稿均已完成；2026-12-27 已完成独立进程 10k/20k/50k 复测（含性能配置 50k 上限评估通过）、P1-1 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证）与 `loadtest -dial-rate`、P1-2 广播观测/opt-in 批处理与批处理基准、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，`profiles/MANIFEST.txt` 2026-12-27 段）、P2-1 nightly smoke 门禁与 P2-2 本地评估（`Server.Task`/`LegacySelfCallDetection` 已评估无需代码改动）；**仍未实施/未闭环**：P1-2 原始尾延迟目标与默认扇出隔离/架构级取舍评审、迁移/回滚复核与正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式 release signoff（缺 `release_signoff_v2.0.0.md`）。**2026-12-29/31 更新**：原 P1-2 20ms/100ms 目标已撤销并改按 N100 4 核基线；`ubuntu-latest` 正式基线已由 run `52446986163` 生成（Nightly `52459486644` success）；已有 `release_signoff_v2.1.0.md`；`Map.Range` 回滚演练与迁移复核完成；本地 30m/1h 50k loopback soak、pool16 50k 与 16 组慢消费者矩阵 PASS；5–10% 大消息慢消费者已评估且模板收紧；`release.yml` 实跑 run `52514471246` 5/5 success；**仍待外部**：独立 driver/真实网络/目标硬件、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审。**本文为历史评审记录**，正文“未实施/后置/待冻结”均为 2026-12-20 时点状态，最新以顶部状态块、[`remaining_plans_status.md`](remaining_plans_status.md) 与 [`../design/remaining_batches_blockers.md`](../design/remaining_batches_blockers.md) 为准。

- 日期：2026-12-20（2026-12-24 当前状态同步）
- 评审对象：`docs/performance/performance_optimization_next_batch_plan.md`（Batch 3，7 项范围）、相关安全方案/性能分析/设计文档与当前代码基线
- 方式：8 个只读专项子代理并行评审（心跳索引、共享帧预算、Stop 异步通知、Connect Phase 2、空间异步广播/认证执行器、Pool/观测门禁、整体依赖与范围、用户约束与文档一致性）；评审轮次仅评审与记录；后续第一批低风险实施状态见 §7
- 历史代码基线（2026-12-20）：`HEAD = a62472f` + 已提交于 `a1ca29e` 的第二批实现（Space 统一最终校验/结构化错误、Pool TaskGuard/checked API、connect opt-in SendQueue Phase 1 Reject）与第一批低风险实施（Gate 0 clock/契约、connect 前置修复、Pool `IsTaskContext`、`Server.Stop` 检测、Stop 阶段 0 指标/closingEntry）；后续 `2df6367`（B8–B15）为 2026-12-23 历史基线；**当前基线 `572fdbd`（2026-12-24，B16–B23 已完成）**

## 0. 总体结论

**方向正确，但方案需修改/分批后实施，不建议按原 7 项作为单个批次直接推进。**

- 正确之处：安全优先、默认行为不变、opt-in/回滚、用户回调责任、字段私有化与既有 `max_connections` 口径均一致；各项均识别了关键风险并设置了门禁。
- 阻塞原因：
  1. Batch 3 包含 5 个根包高风险项（#1/#2/#6/#7 及 #4 的 server.go），单个根包 owner 串行排期在实际实现/验收上过重；应先冻结并提交第二批，再按风险拆分多个 PR/批次。
  2. 多项存在未冻结的关键契约：心跳时间源/索引一致性/回退算法、帧引用重复释放所有权、Stop 异步关闭边界/终端槽预准入、connect Wait 状态机/worker 内回调/有界关闭、空间异步 API/认证执行器/等待重入、Pool 自调用探测/池替换等。
  3. 依赖描述不一致：#6 实际硬依赖 #5 时钟与写路径统一时间源，却标为可选；#7 Phase 1 无认证核心不一定依赖 #1/#2，依赖过强；Wave 顺序、门禁与 #4/#6/#7 的 `server.go` 冲突需重排。
  4. 现有文档存在旧设计残留与状态漂移（详见 §8），实施前必须统一，避免实现按旧稿走错。

## 1. 逐项评审结论

| 项 | 结论 | 关键修改/前置 | 建议拆分 |
|---|---|---|---|
| #1 共享帧单次计费 | 方向合理，现稿不可直接实施 | 全局预留改首个通过最终校验的队列条目时惰性 CAS；明确 owner/config/混合 Server；增加每条目防重复释放机制（不能只靠 refs）；集成 releaseMessageBudget/inFlight；refs 可见前递增、失败/panic 回滚；N=1/禁用零额外 alloc；冻结与将来异步任务 base 引用接口 | Phase 0 契约/断言 → opt-in 开关/实现/测试/benchmark |
| #2 Stop 异步通知/阶段/自适应 | 方向合理，范围过宽、边界未闭合 | 保留默认 sync 完成边界回归；pending 回调不得提前 stopped/clearSpaces；明确异步 OnClosed 与空间清理可见性；终端槽预准入需定义 Client.Close 无 ctx 时的等待/超时/重试；错误队列不合并丢链；GID 仅辅助；阶段 done 门控/once 幂等；自适应公式/校验与 connect jobs 单独处理；精简配置/Stats | 阶段0 只读阶段耗时+closingEntry（行为不变）；阶段1 closeOutcome+异步通知/槽位预准入/错误队列；阶段2 自适应并发+connect 对齐独立评审 |
| #3 Connect 异步发送 Phase 2 | 架构可支撑，现稿契约不足 | 补 Wait 状态机/授予-取消竞态/FIFO/一次性 channel/唤醒点（出队、finish、失败、关门闩）；修正 `connect/client.go` 锁内调用 ctx 方法（现有隐患）；worker 内同步 `reportError` 移出/有界 notifier，`asyncCloseSession` 的 `<-done` 有界化；明确 SendContext 同步模式/重连/线性化；补 async 基准 | 先错误通知+Stats+worker 回调外移/关闭硬化；再单独 Wait/SendContext；避免一次合入三项 |
| #4 Pool TaskGuard Server 集成 | 需缩减，避免过度设计 | `ReleaseContext` 会关闭池，不能用于探测；新增纯 `Pool.IsTaskContext`；Stop 在状态机前置检查命中返回错误，不置 stopping/不启 goroutine；`GetTask()+SubmitGuarded` 与 `SetTask` 存在 TOCTOU/多池释放问题，建议删 `SubmitTask/RunTask` 或先禁止换池；旧路径限制保留 | 先 `IsTaskContext`+Stop 检测；提交辅助 API/池替换治理后置 |
| #5 观测/门禁基础 | 部分合理，需收敛 | clock 只注入心跳/认证/退避/Stop 计时等需要路径，nil=真实时钟、实例注入、不 fake context/conn deadline；faultpoint 空实现保正常构建 100%，`ws_faultinject` 独立 Job 可豁免 100%；goleak 评估 MIT/依赖/NOTICE，基线排除 ants，勿全局强制误报；benchstat PR 仅小基准 allocs 门禁、时间/nightly 另置；契约测试用反射白名单 | 先 clock 最小集+契约+goleak 辅助/CI 分 Job；faultinject/跨构建合并、nightly 独立评审 |
| #6 心跳索引/分片 | 方向可行，需重构后再做 | 统一 owner 维护 helper（关注 `Insert` 返回值/所有删除点/Stop 清理时机）；`Client.registrationToken` 非零单调/溢出重建，按 id+token 删除；手工客户端/基准无 token 兼容通道；谓词以 `ConnectTime+authTimeout`/实时状态重算，SetAuth 仅成功切换递增 authEpoch；clock 为硬前置（写入/扫描统一）；解决活跃连接旧 deadline 每 tick rearm 导致 O(n log n) 退化（桶/批量重排/限幅）；健康检查排除并发注册误判；shadow 纯集合且不改 Stats；明确 shards 校验/容量/compact 阈值 | 3 个 PR：clock+共享谓词重构 → shadow（默认 legacy）→ index opt-in；混合活跃/空转/到期/重排基准先建；默认 index 不在本批 |
| #7 空间异步广播/认证执行器 | 安全方向正确，但范围/契约过大，拆两批 | 拆 7a 无认证核心/7b 有界认证执行器；7a 移除认证配置与测试；异步入队不得复用同步 helper 的 `sendCh==nil` 写网络/`reportError` 等待，需独立最终入队与原因枚举；阶段1 `recheck&&auth` 提交+派发双检；认证槽位只在真实返回释放、残留上界、策略版本校验、`Wait` 重入/ErrWouldBlock 明确定义；冻结 Wait/Cancel/Result/样本/失败优先级；同空间同收件人 FIFO（实现为每 Space 整任务串行，非细粒度 gate）与跨空间顺序明确；分片队列字节/最大空间数/任务内存预算/部分投递语义；#1/#2 依赖可解耦（Phase1 用现有预算/Stop 契约） | 7a 无认证核心（新增独立文件/契约/测试/基准）→ 7b 认证执行器后置；7a 评估是否与 #1 同批或稍后 |

## 2. 阻塞性设计问题（实施前必须解决）

1. **根包单 owner 串行不可执行**：原方案把 #1/#2/#4/#6/#7 全部排在单 root owner，且 Wave 顺序与优先级/依赖冲突（#2 排在 #6 后但优先级更高、#7 依赖 #2、#5 重复）。应按接口冻结点拆 PR，并明确根包 owner 一次只做一项、单次评审/合并后再下一项。
2. **文档状态/旧设计残留**：
   - `safety_plan` 仍有内联降级/`NotifyInlineFallback`/`NotifyMode=Async`（与 `0.4.C.4`/Batch3 终端槽预准入冲突）、`§2.3` 仍有 `[]frameClaim` 槽位（与共享 `frameBudget` 引用计数冲突）。
   - `next_batch_plan` 顶部仍写“5 项/Wave A-B”，但已扩为 7 项/Wave A1-F；部分摘要仍把心跳索引/空间异步写成“暂不纳入/Batch 4”；`README`/`example README` 误把 Map/Pool 分片列入 Batch 3 已纳入。
   - 状态文字多处仍称首期/字段私有化“已提交于 `a1ca29e`/已提交”，实际已在 `23b1ca8`/`a62472f` 提交；评审时只有第二批 Go/测试及文档已提交（后续第一批低风险也已落地于已提交于 `a1ca29e`，见 §7）。需统一为真实提交状态，避免与“仅文档未改 Go”混淆。
   - `connect/async_send.go` 注释“Phase 2”与文档“Phase 1 Reject”不一致；`safety_plan` 的 `MaxBatch` 未在 plan 定义、阶段编号/名称多处不一致。
   - `plan §1.1` 声称当前实测基线，但与部分文档“首期后未重测”矛盾；需固定基线产物/环境/命令与 benchstat 基线，明确是否含最新第二批代码。
3. **配置/Stats/错误过多且未冻结**：Batch 3 拟新增约 20+ 个 WSConfig 字段、30+ Stats 与多个错误名；部分只有草案（`StopNotifyTimeoutSeconds` 与 duration 风格、`SpaceBroadcastAsyncEnabled` 等命名、`HeartbeatScanShards` 2 的幂/范围、`StopResourceRemainingClients` 与旧字段区分、`Wait` 重入错误、`SendFailure` 结构）。实施前必须冻结最小字段/错误/JSON/校验码/默认值/文档/示例/契约测试，避免 API 膨胀和文档漂移。
4. **安全/门禁可执行性**：
   - #6 clock 是硬前置（当前写入端 `time.Now` 与扫描端需统一），不能标“可选”。
   - #7 认证执行器与无认证核心必须拆批；认证超时/槽位/残留/重入/策略版本/Stop 不等待挂死回调等机制需先冻结。
   - #2/#3 的默认 sync/Reject 路径必须有零变化回归；所有新增 opt-in 需回滚开关与关闭回滚测试。
   - 门禁需补可复现基线/runner/阈值：benchmark smoke 现有 `-benchtime=1x` 不能作为性能门禁；PR allocs 硬门禁与 nightly 时间阈值分开；goleak/faultinject 需明确依赖、覆盖率合并/豁免与 CI 时长。
5. **Connect 现有隐患应先修**：`connect/client.go` 的 `beginClose`/异步关闭路径在持锁时调用 ctx 方法（需锁外获取）；`asyncWorkerFail` 在 worker 内同步 `reportError` 可能阻塞 worker；`asyncCloseSession` 等待 `<-done` 无界；这些是 Batck3 #3 的前置硬化，应先独立修复/测试。
6. **#4 语义**：`ReleaseContext` 不可用于探测（会关闭池）；`Server.Stop` 需在状态机前用纯 `IsTaskContext` 检测；任务提交辅助与 `SetTask` 换池存在释放/生命周期歧义，建议本批只做探测 + Stop 集成，其他后置。

## 3. 建议修订后的实施路线（调整版）

- **准备阶段（必须先做）**：
  1. 提交/冻结第二批代码（已提交于 `a1ca29e`；第二批与第一批低风险均已提交）；采集并保存当前基线（心跳、广播、connect async/sync、pool、Stop）与 benchstat 命令/环境仍待办（第一批新增 async send/close/error-notify benchmark 但未采集/记录数值）；冻结命名/配置/错误/Stats 最小集仍待办。
  2. **Gate 0（最小集已实施，已提交于 `a1ca29e`）**：`internal/clock` 最小实例时钟包（`Clock`/`Timer`/`Real`/`Default`/`Or`/`Fake`/`NewFake`/`Advance`，尚未接入生产时间路径）、根包 `round8_contract_test.go`（`WSConfig` JSON/README 配置、`ServerStats`/`ClientStats` README 字段）；faultpoint 空实现/独立构建、goleak 依赖评审、benchstat 基线脚本仍未实施；connect 锁内 ctx/worker 内回调/无界等待前置隐患已修复（第一批：锁内 ctx 移出、每会话 16 槽有界错误通知/慢 OnError 不阻塞、关闭有界等待/50–250ms 强制关闭宽限/延迟收尾/async benchmark）。
- **第一批（低风险、可先合入；已实施，已提交于 `a1ca29e`）**：
  - #2 阶段 0：Stop 阶段耗时/`StopAttempts`/`StopLastErrorStage`/`closingEntry`/`ClosingClientsRunning`/`ClosingClientsQueued`/`Stop` guarded task ctx 检测，默认 sync 行为不变。
  - #4 收敛版：`Pool.IsTaskContext` + `Server.Stop` 前置自调用检测（不启动 release goroutine/不置 stopping/不关 stopCh/不累计指标/不聚合），旧 API 限制不变；提交辅助 API/池替换治理后置。
  - #5 最小集：`internal/clock` 最小注入/契约测试；CI 进一步分 Job、faultpoint/goleak/benchstat/nightly 未实施。
- **第二批（opt-in 核心，按安全门禁；未实施）**：
  - #1 共享帧单次计费 opt-in（按 §1 修正后；先 shadow/断言、默认 false）；#3 剩余 Wait/`SendContext`/逐帧异步错误回调/更深 Stop 整合（有界错误通知/关闭硬化/worker 回调外移已完成于第一批；未新增公开 Stats；注意根包/connect 分离）。
- **第三批（高风险独立项目；未实施）**：
  - #6 先 clock+共享谓词重构与 shadow（默认 legacy），待混合活跃/空转 benchmark 与零差异后再评估 index opt-in；本批不默认；clock 最小包已备但尚未接入心跳写/读路径。
  - #2 阶段 1：closeOutcome/异步通知（终端槽预准入，需冻结 Close/Stop 等待契约与错误）；自适应并发+connect jobs 对齐单独评审。
  - #7a 无认证异步核心（独立文件/API/生命周期/结果/Wait/Cancel、删除/停止对接）先于 #7b；#7b 有界认证执行器作为独立后续项目。
- **延后/不做**：Map/Pool 分片默认启用（待 profile/基准；opt-in 能力后续已实施）、公开零拷贝/帧池（已追加解冻纳入 P6-2）、大而全的 #2 自适应/配置集合、#7 认证与无认证同批合入。

## 4. 实施前必须补齐/确认的契约清单

> 历史评审记录：下列“待冻结/待确认”为 2026-12-20 评审当时状态；后续已冻结决定见 `docs/performance/performance_optimization_next_batch_plan.md` §7.10/§7.12（优先于本文历史描述），§7.11 仅保留历史清单。

1. 所有新增配置/错误/Stats 的最小集合、精确命名、JSON 字段、默认值、0/负值校验码、文档/示例/契约测试；删除/统一冲突旧描述。
2. #1：懒预留时机/失败错误优先级/混合 Server owner/条目防重复释放/与 inFlight/Close/panic/drain 集成/#7 共享引用生命周期。
3. #2：默认 sync 边界回归；async pending 的 Close/Stop 返回与错误（`ErrStopCallbacksPending` 等）；Client.Close 无 ctx 的终端槽等待/超时/重试；异步 OnClosed 与空间清理可见性；阶段 done/once；自适应公式/配置校验/connect 对齐。（阶段 0 指标/closingEntry/guarded ctx 检测已实施；阶段 1/2 契约仍待冻结）
4. #3：Wait FIFO/授权-取消竞态/关闭唤醒/错误通知终态槽/worker 外回调/有界关闭；SendContext 同步/重连语义；异步基准。（锁内 ctx 移出/有界 16 槽错误通知/慢 OnError 不阻塞/关闭有界等待与 50–250ms 宽限/延迟收尾/async benchmark 已完成于第一批；未新增公开 Stats；Wait/SendContext/逐帧错误回调契约仍待冻结）
5. #4：`IsTaskContext`/Stop 前置检测；是否删除/延后 SubmitTask/RunTask；池替换限制。（IsTaskContext+Stop 前置检测已完成于第一批；SubmitTask/RunTask/池替换治理后置）
6. #5：clock 覆盖路径/零开销；faultpoint build tag 与覆盖率/CI；goleak 依赖/基线；benchstat 基线/阈值；CI Job 时长。（`internal/clock` 最小包与 `round8_contract_test.go` 契约测试已完成于第一批；clock 尚未接入生产路径，faultpoint/goleak/benchstat/nightly/CI 拆分后置）
7. #6：owner 一致性 helper/registrationToken/手工客户端兼容/统一 clock/回拨算法/活跃 rearm 退化/健康检查并发/shadow Stats/配置与容量上限。
8. #7：7a/7b 范围冻结、异步最终入队与原因枚举（不复用 sync 写网络/等待报错路径）、整任务预占/分片队列/跨空间顺序/部分投递语义/内存预算/Wait-Cancel-Result/认证执行器槽位与重入/策略版本/Stop 不等待挂死回调。
9. 每项明确：默认差异/回滚矩阵、锁序/状态机时序图、测试矩阵（行为断言/无 sleep）、100% 覆盖率分支、race/stress/故障注入、benchmark/benchstat 验收。

## 5. 评审覆盖范围

- 心跳索引与分片方案评审（一致性/时间源/谓词/影子/堆退化/测试）
- 共享帧预算评审（预留时机/错误优先级/owner/重复释放/集成/分配/与 #7）
- Stop 异步通知评审（完成边界/槽位/错误队列/状态机/自适应/配置裁剪）
- Connect Phase 2 评审（Wait 状态机/现有隐患/错误通知/关闭/API/拆分）
- 空间异步广播与认证执行器评审（7a/7b 拆分/入队 helper 风险/契约/顺序/预算/生命周期）
- Pool 集成与观测门禁评审（IsTaskContext/池替换/clock/faultpoint/goleak/benchstat/契约）
- 整体依赖/范围/治理评审（批次过大、所有权串行、依赖矛盾、基线可复现、验收指标）
- 用户约束与文档一致性评审（提交状态/旧设计残留/命名冲突/Map-Pool 误纳入/文档措辞）

## 6. 评审后文档修订状态（2026-12-20 文档更新）

本次评审发现的问题已按以下方式在文档中处理；截至 2026-12-20 当时代码状态为：首期 `23b1ca8`/字段私有化 `a62472f` 已提交，**第二批实现与第一批低风险实施均位于已提交于 `a1ca29e`**，其余 Batch 3 项在评审时点未实施（后续已按 §7.13 全部实施，见 `remaining_plans_status.md`）：

- `docs/performance/performance_optimization_next_batch_plan.md`：新增 §7“评审修订结论与调整后实施路线”（逐项修订 #1–#7、调整后分批路线、冻结契约清单），顶部标注评审状态与 §7 优先；§0 修正“5 项/Wave A-B”为 7 项候选与分阶段/拆分说明；§2 标注以 §7 修订为准并修正 #1 惰性预留/owner/防重复释放、#2 拆阶段/终端槽预准入/无内联降级、#3 拆项+现有隐患、#4 收敛为 IsTaskContext+Stop 检测、#5 收敛、#7 拆 7a/7b 等；§1.1 补充基线测量口径/命令与环境说明；§7.8/§7.9 已同步第一批低风险已实施（Gate 0 clock/契约、connect 前置修复、Pool IsTaskContext+Stop 检测、Stop 阶段 0）、第二批已提交与其余项未实施进度。
- `docs/performance/performance_optimization_safety_plan.md`：清理旧设计冲突（`NotifyMode=Async`/内联降级/`NotifyInlineFallback`/`MaxResidualCallbacks` → 终端槽预准入、不内联降级；`frameClaim` 槽数组 → `frameBudget` refs 无槽数组/惰性首条目预留/每条目所有权）；修正首期/字段私有化提交状态；新增第一批低风险状态节并更新 §4（connect 前置硬化/阶段状态）、§5（阶段 0 已实施、5.3/5.4 无内联降级描述与测试状态、阶段 1+ 后置门禁）、§7（IsTaskContext+Stop 集成状态）、§8（clock/契约已实施、faultpoint/goleak/benchstat/nightly 后置）、§9 路线状态与摘要/§2/§3 的评审修订和基线引用。
- `docs/performance/performance_optimization_analysis.md`、`docs/design/design_refactor_plan.md`、`README.md`、`example/README.md`：同步提交状态、第一批低风险实施状态（Gate 0 clock/contract、connect 有界错误通知/慢 OnError 不阻塞/关闭有界等待/宽限/延迟收尾、Pool IsTaskContext、Server.Stop guarded ctx 检测、Stop 阶段 0 指标/closingEntry）、Batch 3 评审修订/7a-7b/阶段先行/Map-Pool 暂不纳入的正确范围、基线引用（不编造新 benchmark 数值）、旧 `MaxBatch`/过时状态/重复示例说明；删除“允许有界放弃”等歧义表述。
- 未解决/需实施前处理项保留在 §7 与评审正文：契约命名/配置最小集/基线产物与阈值/clock 生产路径接入/#1/#3 Wait/#6/#7 等仍待代码实施阶段冻结/实现。

## 7. 第一批低风险实施进度（2026-12-20，已提交于 `a1ca29e`）

> 口径：按 §3 调整路线第一批实施，已提交于 `a1ca29e` （首期 `23b1ca8`/私有化 `a62472f` 已提交）；第二轮（第二批）与第一批低风险均已提交；本轮仅文档更新，未改 Go/测试/CI/NOTICE；文档更新后已复跑全量 `go test ./...`、`go test -race -count=1 -shuffle=on ./...`、契约测试与 `git diff --check` 通过。

- **Gate 0 最小集**：新增 `internal/clock` 包（`Clock`/`Timer`/`Real`/`Default`/`Or`/`Fake`/`NewFake`/`Advance`；无包级可变时钟、显式实例注入，`Fake` 确定性并发安全、`Advance` 负值 panic、按 deadline/seq 触发 timer，`d<=0` timer 下次 `Advance` 触发；尚未批量接入生产 `time.*`）；新增根包 `round8_contract_test.go`（反射校验 `WSConfig` json 字段非空/不重复且 README 配置章节说明、`ServerStats`/`ClientStats` 字段 README 提及）。faultpoint/goleak/benchstat/nightly 未实施。
- **connect 前置修复**：锁内 ctx 方法移出（`connect/client.go`/`async_send.go`/`clientServer.go`）；异步错误每会话唯一懒启动有界 16 槽环形通知队列（满淘汰最旧并记日志/递增公开 `AsyncErrorDroppedCount()`，未新增 Stats 结构；慢 `OnError` 不阻塞发送 worker/`Close`/`closeDone`；错误仍经 `OnError`/Close 结果/`closeReason` 可见；通知回调内重入 Close 返回 `ErrCloseInProgress`；同步模式保持旧行为）；`asyncCloseSession` 有界等待（排空受 `CloseDrainTimeout`/ctx 约束，强制关闭后 50–250ms 宽限且受未到期 ctx deadline 收紧；未退出由唯一收尾协程等待 worker 真正退出后完成 `finishClose`/`closeDone`，`closeDone` 仍晚于 worker 退出；重试等待 `closeDone` 收敛）；新增 `BenchmarkClientConnectAsyncSendRejectEnqueueWorker`/`BenchmarkClientConnectAsyncSendRejectQueueFull`/`BenchmarkClientConnectAsyncClose`/`BenchmarkClientConnectAsyncErrorNotifyQueueFull`（不编造数值）。
- **Pool `IsTaskContext` + `Server.Stop` 检测**：新增纯查询 `(*Pool).IsTaskContext(ctx) bool`（nil/普通/跨池/结束/panic/取消跳过/提交失败逃逸 ctx false；派生 ctx 任务活跃期含子协程 true；不改变状态/不关闭等待/不启 goroutine/锁外 `ctx.Value`）；`Stop(ctx)` 状态机前检查当前 `GetTask().IsTaskContext(ctx)`，命中返回 `internal/pkg/pool.ErrReleaseFromTask`（根包未导出同名公开别名；不改变状态/不关闭 stopCh/不启 goroutine/不累计 `StopAttempts` 或阶段耗时/不聚合）；旧 `Submit`/`SubmitContext`/`Run` 任务无令牌，任务内 Stop 仍依赖 `StopTimeout`；提交辅助 API/池替换治理后置。
- **Stop 阶段 0 指标/`closingEntry`**：`ServerStats` 新增 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued`；`StopLastErrorStage` 记录失败阶段 `precheck`/`waitInFlight`/`closeClients`/`httpShutdown`/`waitGroup`/`releaseTask`（成功清空、未执行后续阶段不刷新耗时）；私有 `closingEntry`（queued/running/done/startedAt）仅 worker 退出后删除；默认 Stop/Close 行为不变；阶段 1+ 异步通知/`closeOutcome`/自适应并发后置。
- **测试/验证**：新增 `internal/clock/clock_test.go`、`round8_contract_test.go`、`internal/pkg/pool/safety_isctx_test.go`、`round9_stop_phase_test.go`、`connect/async_send_hardening_test.go` 与 async 基准；当前代码既有验证记录：全量 `go test ./...` 所有包 100% 覆盖率、`go test -race -count=1 -shuffle=on ./...`、benchmark smoke 通过；本轮文档更新后已复跑全量 `go test ./...`、`go test -race -count=1 -shuffle=on ./...`、契约测试与 `git diff --check` 通过，并执行过期/矛盾描述 grep 检查，不编造新 benchmark 数值。
- **仍未实施/后置（截至 2026-12-20 第一批时点；历史记录）**：#1 共享帧 `frameBudget`/物理单次计费；#2 阶段 1+ `closeOutcome`/Stop 异步通知/自适应并发；#3 Wait/背压等待/`SendContext`/逐帧异步错误回调（`OnAsyncSendError`）与更深 Close/Stop 整合；#6 心跳索引/分片/谓词/shadow（clock 最小包尚未接入）；#7a/7b 空间异步广播/认证执行器；faultpoint/goleak/pprof/benchstat/nightly；Map/Pool 分片暂不默认启用（opt-in 能力后续已实施）。**当前状态（2026-12-24）**：以上项均已在后续批次实施（B16–B23 收尾完成；见 `remaining_plans_status.md` 与 `next_batch_plan.md` §7.13 顶部当前状态）；Map/Pool 分片保持 opt-in。

## 8. 第一批实施后复核修复状态（2026-12-20）

第一批低风险实施后的收尾复核发现并已修复以下 P2（代码位于已提交于 `a1ca29e`）：

- connect：`Start`/`NewClientConnect` 锁外预读 ctx 改为锁外捕获 done、等锁后非阻塞复核、解锁后再读 ctx 错误，避免等锁期间取消仍启动/登记；新增公开 `ClientConnect.AsyncErrorDroppedCount()`，错误淘汰日志限频（首次+每64次）并改由容量8的有界异步日志队列处理，慢 logger 不阻塞发送 worker/Close（异步日志队列满丢弃新日志）。
- Server：`Stop` 入口只捕获一次 `GetTask()` 快照，`IsTaskContext` 预检与本次 `releaseTask` 使用同一任务池快照；`taskReleaseOnce` 仍首次绑定释放池，运行期 `SetTask` 换池不受支持；新增确定性测试覆盖 Stop 前/中换池与重试不重复释放。
- 未修复的已知 P2（当时记录为后续测试治理；**现已由后续批次完成**）：`round8_contract_test.go` 已扩展覆盖 `pool.Stats`/`SendQueueConfig`/`SendQueueStats` 等契约；`round9_stop_phase_test.go` 的固定 sleep 与白盒状态注入已在 B15 移除并改为行为断言/同步条件，P8-2 非根包测试治理已完成。
