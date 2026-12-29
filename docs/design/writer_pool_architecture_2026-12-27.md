# Writer 池架构设计（P1-2 B-next，2026-12-27）

> **2026-12-29 目标修订**：原文中“原 20ms/100ms 目标未通过/待重定义”状态已更新——该目标判定不合理并正式撤销，当前验收目标按 N100 4 核基线设置（Tier A 10k p99≤100ms/20k≤300ms、Tier C 同机上界），见 [`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4 与 [`../performance/p1_2_target_review_2026-12-27.md`](../performance/p1_2_target_review_2026-12-27.md) §7；下方保留 2026-12-27 设计时点记录。

> 状态：**P0/P1/P2 已实现（opt-in 默认关闭）**，P2 10k/20k 独立进程 A/B 见 [`../performance/writer_pool_p2_measurement_2026-12-27.md`](../performance/writer_pool_p2_measurement_2026-12-27.md)。已在保留队列/预算/租约/关闭语义下实现有界 writer 池 + per-client 单写所有权 + token/epoch 去重 + 批处理/有界溢出 + 池 Stats + loadtest 写模型开关；硬门禁通过，**原 20ms/100ms 目标未通过**（扇出 p99 约 67–216ms/178–279ms，端到端最佳 10k≈110ms、20k≈207ms），池化改变并发形态而非 O(N) syscall 总数。P3 50k（pool4）容量实测已通过并复测 `WriteErrors=0/WriteCloseErrors=0`（`../performance/writer_pool_p3_50k_2026-12-27.md`），pool8 10k/20k 已补测（`../performance/writer_pool_pool8_measurement_2026-12-27.md`），慢消费者隔离矩阵 3/3 + 压力用例 2/2 通过（`../performance/writer_pool_slow_consumer_validation_2026-12-27.md`，压力用例已触发有界溢出/强制关闭）；长稳 soak、pool8/16 50k 与独立 driver 主机复核仍待后续。本轮另补写完成/排队等待 p50/p95/p99 无锁近似直方图、loadtest 慢消费者模拟与广播收件窗口修复、生命周期/溢出隔离测试与目标重定义提案。

## 1. 目标与非目标

**目标**
- 将稳定期活跃连接的服务端写协程从 O(N) 降为固定 W 个 worker（+有界溢出），保留 per-client FIFO/单写者/预算/租约/关闭语义。
- 对广播入队后的唤醒做 per-client 去重/批处理，避免每次广播唤醒 N 个 `writeLoop`。
- 保持 opt-in、默认关闭；失败可回滚到现有 `writeLoop`，不改变协议/公开 API/默认配置。

**非目标**
- 不改变 `task.Wait` 语义（当前 async 广播 `Wait` 只表示成员复核/预算/入队完成，不含 socket 写完成；需新增独立写完成观测，不能把前者当后者）。
- 不在本设计内解决 epoll/reactor、内核写批处理或硬件扩容；不将同步广播/安全配置默认切到池模式。
- 不修改 `OutboxQueue`、`frameBudget`、`PayloadLease` 的既有所有权/计费契约。

## 2. 现有约束（必须保留）

1. **per-client 严格 FIFO + 单并发写**：同一 Client 任一时刻最多一个写执行者；`OutboxQueue` 是唯一事实源；worker 只能出队/消费，不得另建消息队列或并行消费同一 client。
2. **预算/共享帧/租约恰好一次**：继续由 `claimInFlight → writeMessageWithDeadlineOn → finishInFlight`、`releaseMessageBudget`、`frameBudget` claim 位图、`PayloadLease` StartWrite/WriteDone/Release 驱动；池不得搬移/合并/拆分消息，也不得在写完成前释放 payload/lease。
3. **共享帧单次计费与入队复核**：发送端入队仍按现有 `Client.rwMutex → SpaceMutex → Map` 锁域复核成员/认证/关闭，并沿用 `frameBudget` 状态机；池只消费已入队条目。
4. **关闭/排空/强关**：`closedCh` 后必须在 `drainDeadline` 内排空；超时 `conn.Close` + 宽限 + `settleInFlightBudget`；`CloseAndDrain` 释放剩余预算/租约；`writerDone` 恰好关闭一次；Stop 在所有客户端关闭后等待池收敛。
5. **慢消费者/错误**：队列满/字节超限只丢弃并计数，连续丢弃达到阈值触发一次异步关闭；写错误先上报再异步关闭；用户回调不持锁/不等待；保留 `slow_consumer_max_drops`、`write_timeout_seconds`、`drainDeadline` 语义。
6. **同步直写兼容路径**：`sendCh` 未启用的同步 `writeRawSync` 路径不得进池；异步广播要求队列已启用。
7. **复用的 worker goroutine ID 不能当作 client 身份**：现有 `writerGoroutine`/`isCurrentWriterGoroutine` 用于自等待/重入判断，池化后必须改为显式“当前 client/epoch”上下文，否则会跨连接误判或自等待。
8. **Faultpoint/测试语义**：保留 `PointWorkerWake`（每次出队）、`PointBudgetRelease`、`PointQueueFull`、`PointClose` 等触发点语义；新池路径可新增 opt-in 事件点，但不得改变旧路径。

## 3. 推荐方案（A）：共享 worker + per-client token + 有界批处理

### 3.1 组件

- `serverWriteScheduler`（Server 生命周期拥有，opt-in 懒创建）：
  - 固定 W 个 worker；可选有界溢出 worker（仅当存在 pending 且某 worker 单次写超过软时间片时触发，空闲退出）。
  - Ready 队列保存 **client token**（client 指针 + epoch），每个 client 最多一个 pending token；入队成功只 CAS 标记 dirty/scheduled，**不每消息唤醒**。
  - 任务以“客户端”为单位，不做 per-message 任务，避免重新引入 O(N) 唤醒。
- Client 增加写调度状态（`idle/scheduled/running/terminal` + epoch）：
  - `scheduleWrite()`：仅 CAS `idle→scheduled` 成功后向池提交一次 token；重复入队只置 dirty 位/保留队列。
  - `runQueuedBatch(maxMsgs, maxBytes, maxDuration)`：worker 取得 client 单写所有权后，复用现有 `TryDequeue → claimInFlight → writeMessageTarget/WithDeadlineOn → finishInFlight` 消费队列，单次任务限制条数/字节/时间片，未清空则重新排队尾，避免热点 client 独占 worker；结束前在 client 锁内检查 dirty/队列非空，避免丢失“关门后新入队”的唤醒。
  - 关闭：`closedCh` 后仍由持有/取得所有权的 worker 执行 `drainSendQueue`；`Close` 不直接并发 drain，只设置 `drainDeadline`/closed 并等待 `writerDone`。
- 保留 `sendMutex` 作为 gorilla 连接写互斥的防御层；池 worker 的“单 client 唯一写所有权”是调度正确性主不变量，`sendMutex` 不能替代它。

### 3.2 状态机（per client）

```text
idle --入队成功且 CAS 成功--> scheduled --worker claim 成功--> running
running --队列清空且无 dirty--> idle
running --队列未清空/超时间片--> pending(重新排队尾)/running
scheduled/running --Close/Stop--> drain (drainDeadline) -> terminal
任意态 --写错误/panic/强关--> terminal -> writerDone 收敛
```

- Epoch 防陈旧 token；同一 client 在 `scheduled/running/pending` 中最多一个有效 token。
- `drain` 任务同样经过单写所有权；超时后 `conn.Close` 解除阻塞，后续 worker 幂等收尾。
- client 进入 terminal 后，池不再接受其 token；队列剩余由现有 `CloseAndDrain` 释放。

### 3.3 慢消费者隔离

- 池化缩短了“每连接一个 goroutine”的隔离粒度，必须防止 W 个慢 socket 占满 worker：
  - 保留 `write_timeout_seconds`（默认 10s）与 drain 截止，**不悄悄缩短**；
  - 每个正常 worker 单次写超过软时间片（例如 100–250ms，仅调度信号，不改变 socket deadline）且仍有 pending 时，按上限补一个临时溢出 worker；上限受配置约束，慢写最终仍受 writeTimeout/连接关闭约束；
  - 批处理限制单 client 每次最多 K 条/字节/时间片，未清空则回到 pending 队尾；
  - 慢消费者仍按 `slow_consumer_max_drops` 丢弃/隔离，不把阻塞写异常扩散为全局饥饿；需要新增 slow cohort/fast cohort 指标。
- 不采用可中断阻塞写/抢占：Go/gorilla 同步写只能由 deadline 或 `conn.Close` 返回；池不能安全“抢回”正在写的连接。

### 3.4 生命周期与 Stop

- Pool 归 Server 所有，opt-in 懒创建；`Server.Stop` 顺序保持：heartbeat → `beginSpaceBroadcastStop` → waitInFlight → closeClients → httpShutdown → waitGroup → releaseTask → drainCallbacks → clearSpaces。
- **所有客户端关闭/排空完成后** Join/收敛 pool；池关闭后不得再接受新调度，也不得回退启动 per-client `writeLoop` 造成双写；Stop 超时保留可重试语义，不提前销毁池导致后续 Close 无 worker 可用。
- 池 worker 不得持有 `Client/Space` 锁、不执行用户回调；panic 在单 client 任务粒度 recover，强制关闭该连接并继续服务其他 client。
- `writerDone` 语义：该 client 不再有排队/在途写且剩余条目已释放；与旧 writeLoop 路径保持等价。

## 4. 被评估但不推荐的方案

| 方案 | 说明 | 不采用原因 |
|---|---|---|
| B：按 shard 固定 writer | client hash 绑定 shard，每 shard 单 worker | 一个阻塞写阻塞整个 shard，HOL 域过大；热点/倾斜需调参；不解决 syscall 数 |
| C：work-stealing | 多 shard + 空闲窃取 pending | 锁/队列/关闭/epoch 复杂度高，窃取不能窃取 running 阻塞写，收益不匹配风险 |
| 仅合并唤醒、保留每连接 goroutine | 去掉广播逐连接 channel 唤醒但保留 writeLoop | 仍 O(N) 持久 goroutine 和 O(N) 写 syscall，不构成真正池化，不能作为架构方案 |
| PreparedMessage 预编码 | 已实验：减少构帧 CPU，但实际 10k/20k p99 无改善（21.6→? 真实负载 ~+5%），已回退 | 瓶颈是 socket 写/唤醒而非构帧；固定开销在小 fanout 不摊薄 |

## 5. 观测与配置

- 新增 `ServerStats` 字段（默认关闭时全 0）：`WriterPoolMode/Workers/BusyWorkers/PendingClients/ActiveClients/OverflowWorkers/Wakes/CoalescedWakes/Writes/WriteNanos/WriteMaxNanos/WriteErrors/WriteTimeouts/WaitNanos/WaitMaxNanos/BatchRequeues/DrainTimeouts/ForceClosed/Panics/SlowWriters`；热路径仅原子计数/有界 max，不新增热点锁。
- `scripts/loadtest` 增加 `-write-model perconn|pool`、`-write-workers`、`-slow-consumer-ratio/-mode`、写完成 `server_bcast_write_p99`/按 hold 窗口指标；server-side `server_bcast_*` 保留，并区分 `task.Wait` 入队完成与 socket 写完成。
- 配置 opt-in（默认 false）：`writer_pool_enabled`、`writer_pool_workers`（0→4，1..64）、`writer_pool_batch_size`（0→32，1..1024）、`writer_pool_overflow_workers`（0→4、-1 显式禁用、1..32）；校验/Clone/契约测试与 `defaultization_contract_test.go` 同步；默认关闭零行为/零 goroutine。
- 配置在客户端/Server 创建时快照，不支持运行期热切换；回滚 = 关闭开关并重启/新建连接，旧 `writeLoop` 代码保留。

## 6. 实施阶段与验收

| 阶段 | 内容 | 退出条件 |
|---|---|---|
| P0 设计/骨架 | 新增 opt-in 配置、内部 scheduler/Client 调度状态、复用现有队列/预算/租约方法；默认保持 writeLoop；先补单测/微基准/Stats | 默认路径零变化；单测/race/faultinject/goleak/lockgraph/releasecheck 通过 |
| P1 小规模 | 100/1k/5k 独立进程 A/B；payload 64B/256B、慢消费者 0/1/5/10%、workers 1/4/8/16；关闭/强关/泄漏 | 功能/FIFO/预算/lease/关闭门禁全过；fast cohort p99 劣化 ≤10%；池有界、无泄漏 |
| P2 10k/20k | 3–5 次交替 A/B，hold 窗口；server_bcast p50/p95/p99、写完成、driver e2e、CPU/RSS/goroutine | 原架构目标 10k≤20ms/20k≤100ms 若仍不可达，必须记录数据并重新定义；不得用 task.Wait 代替写完成 |
| P3 50k/长稳 | 沿用 50k 专项（source-ips、goroutine 阈值、长 hold/soak） | 资源/关闭/完整率达标；明确 50k 是容量证据还是承诺 |
| 默认化 | 评审后决定是否在性能模板/默认开启；安全/同步广播是否纳入 | 证据/回滚/兼容评审通过；否则保持 opt-in |

**硬门禁**：连接/认证 100%、echo/广播完整率 100%、0 错误、`SpaceBroadcastQueueFull/Failed`/`BudgetAnomalies`/`ForceSettledEntries`/shadow mismatch 为 0；关闭后 `Clients=0`/`Spaces=0`、goroutine/FD 回落到基线、无泄漏；race/faultinject/lockgraph/releasecheck 通过。

**同机 4 核 loopback 数据只作保守上界；SLA 需独立 driver/目标硬件和真实网络重新签核。** 原目标若在目标硬件仍不可达，应由评审明确改为“每 1k 收件人 CPU-ms/写完成预算/目标硬件分档”等可验证目标，而非把旧目标标为已达成。

## 7. 待决策项

1. 目标硬件基线（当前 N100 4 核是否作为架构验收机；生产目标核数/网卡/内核）。
2. 是否提供独立 driver 主机/真实网络用于端到端 SLA 签核。
3. 对外 SLA 层级（server fanout/enqueue、server 写完成、driver e2e）、流量/分位/连接档位。
4. 50k 含义（容量证据 vs 产品承诺；长稳时长、TLS/安全配置是否同等）。
5. writer 池是否长期 opt-in，还是仅性能模板启用；安全/同步广播是否纳入。
6. 慢消费者产品语义（丢弃/隔离/降级、fast cohort p99 允许劣化上限、write timeout 与 slow_consumer_max_drops 取值）。
7. 若 4 核同机 20ms/100ms 被证明受硬件/loopback 下界限制，是否授权目标重定义。

## 8. 证据与参考

- `docs/performance/p1_2_target_review_2026-12-27.md`（新测量口径、原目标未通过、SLO 拆分）
- `docs/performance/writer_pool_p2_measurement_2026-12-27.md`（P2 10k/20k 独立进程 A/B、写完成观测、loadtest 广播 drain 修正、未达标判定）
- `docs/performance/next_optimization_plan_2026-12-24.md`、`docs/performance/independent_process_observation_2026-12-27.md`
- `docs/performance/performance_config_50k_upper_bound_2026-12-27.md`
- 现有测试：`internal/clientstate/outbox_queue_test.go`、`shared_frame_budget_test.go`、`owned_send_*`、`stop_notify*`、`space_async_*`、`coverage_client_test.go`
- 关键代码：`client.go`（writeLoop/write path/Close）、`space_async.go`（扇出入队）、`server.go`（Stop 阶段）、`internal/clientstate/outbox_queue.go`
