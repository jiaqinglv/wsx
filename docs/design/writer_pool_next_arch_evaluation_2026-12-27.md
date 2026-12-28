# Writer 池下一阶段架构评估：扇出/唤醒/写调度、epoll/reactor 与 Worker 数（2026-12-27）

> 状态：**评估提案（未签核，不修改任何源码/默认配置）**。
> 输入：现有实测证据（P2 10k/20k、P3 50k、pool8 10k/20k/50k、50k soak、慢消费者矩阵、目标重定义提案）与当前代码（写作时 HEAD `116789c`；后续 `7aedb87`/019f8e5 已实施分片调度、惰性 OutboxQueue、pool8 50k r2/10m soak 复测与 worker=4 最终建议，见 `writer_pool_workers_ab_2026-12-27.md`、pool8/soak 文档；本文相关决策以最新实测为准）。
> 范围：更优扇出/唤醒/写调度、epoll/reactor 级方案可行性、worker 数（4/8/16）最终取值、50k 内存/GC 运行手册。
> 约束：文中“已实现/已通过/已失败”均引自既有证据文档；“建议/提案/待评审”表示尚未批准。所有同机 4 核 N100 loopback 数值仅作保守上界，不是生产延迟 SLA；不重写或替代原目标判定。

## 1. 当前架构摘要

### 1.1 连接、队列与写所有权

- **读路径**：每条连接一个 `readLoop` goroutine（长期存在，本评估不改）。
- **写路径（默认 perconn）**：
  - 每条连接额外一个 `writeLoop` goroutine（`client.go:2083`），从 `OutboxQueue` 阻塞接收并串行写 socket。
  - 50k 连接约 100k goroutine（50k `readLoop` + 50k `writeLoop`）。
- **写路径（opt-in writer 池）**：
  - `writer_pool_enabled=false` 默认关闭；开启后以固定 W 个 worker + 有界溢出 worker 取代每连接 `writeLoop`。
  - 每连接仅余 `readLoop`；goroutine 确定性减半（P2 20k 从 40,022 降至 20,027–20,040）。
  - `Client.sendCh`（`OutboxQueue`，内部 `sync.Mutex` + 有界 `chan outboundMessage`）是唯一事实源，不另建消息队列。
  - worker 取得 client token 后独占写，复用 `claimInFlight → writeMessageWithDeadlineOn → finishInFlight`，保留 FIFO、预算、共享帧、租约与关闭排空语义（`writer_pool.go:900`）。
- **per-client 锁域**：入队/复核保持 `Client.rwMutex → SpaceMutex → Map` 锁序；空间广播在 `SpaceMutex.RLock` 下逐收件人入队，慢消费者错误回调与同步直写分支在锁外执行。

### 1.2 唤醒与调度器

- **per-client 调度状态机**：原子 `idle → scheduled → running → terminal`。
  - 入队成功后 CAS `idle→scheduled` 并提交一个 ready token。
  - 处于 `scheduled/running` 时的后续入队只置 dirty/合并唤醒，不重复提交 token（`client.go:1596-1624`、`writer_pool.go:809-857`）。
- **调度器共享结构**：
  - `writerPoolScheduler` 用单把 `s.mu` 保护 `ready` 切片与 `queued map[*Client]uint64` 去重。
  - `wake` 是容量 `W+overflow` 的单广播 channel；`submit` 每次新增 token 后非阻塞 signal。
  - worker 批量消费最多 `batch_size=32` 条或 100ms 软时间片，未清空则回到 idle 重新排队尾（`writer_pool.go:63-109, 194-340`）。
  - 溢出 worker 由单 watchdog 在“基础 worker 全忙 + 存在 pending + 任务超 100ms 软时间片”时补起，空闲 50ms 回收。
- **批处理/预编码现状**：
  - 本负载 `CoalescedWakes` 在 50k pool4 为 107,693、pool8 为 72,574；但 `BatchRequeues=0`。
  - P2 pool4/pool16 的 `CoalescedWakes` 与 `BatchRequeues` 均为 0。
  - 当前 1s 广播 + 2s echo 的稀疏消息模型未触发批处理收益。
  - PreparedMessage 预编码实验未改善 10k/20k p99（真实负载约 +5% 且已回退，架构设计 §4）。

### 1.3 扇出路径与等待语义

- **异步空间广播**：`SendAllSpaceAsync` 任务由 `space_broadcast_workers=8` 个 worker 分片执行。
- **分发步骤**：
  1. 在空间读锁下快照成员。
  2. 按 `space_broadcast_workers` 切分批次并投递到 per-shard 队列。
  3. `runBatch` 逐收件人 `sendPreparedForSpaceAsync`：锁域复核成员/认证/关闭、占用共享帧与队列预算、`TryEnqueue` 入队。
  4. 写路径由 perconn `writeLoop` 或 pool worker 从 `OutboxQueue` 取走并写 socket。
- **成本结构**：每广播仍是 **O(N) 次锁域复核/预算/入队 + O(N) 次 socket 写 syscall**。
- **`task.Wait` 语义**：只表示成员复核/预算/入队完成，不含 socket 写完成（P2 文档 §1、§2.2）。写完成/排队必须看 `server_writer_write_*` / `server_writer_wait_*`。

## 2. 瓶颈证据汇总

### 2.1 10k/20k：worker 数在扇出与写完成之间搬移

| 条件 | 档位 | driver echo p99 | driver 广播 p99 | server 扇出 p99 | 写/等待观测 | 来源 |
|---|---:|---:|---:|---:|---|---|
| perconn（repeat） | 10k | 73.5ms | 112.6ms | 100.2ms | 无池字段 | P2 |
| pool4（范围） | 10k | 58.8–61.6ms | 116.6–135.4ms | 66.6–69.6ms | 写均 25.4–26.9µs | P2 |
| pool8 | 10k | 43.1ms | 107.8ms | 104.3ms | wait p99 27.3ms | pool8 |
| pool16 | 10k | 40.8ms | 110.2ms | 105.1ms | — | P2 |
| perconn（repeat） | 20k | 163.6ms | 222.0ms | 217.5–358.2ms | 无池字段 | P2 |
| pool4（范围） | 20k | 145.1–168.1ms | 301.9–307.9ms | 166.2–215.4ms | wait max 126–150ms | P2 |
| pool8 | 20k | 72.2ms | 204.1ms | 256.1–462.4ms（整轮 751.8ms） | wait p99 92.3ms；写 p99 53.2µs | pool8 |
| pool16 | 20k | 68.6ms | 207.3ms | 279.0ms | wait max 84.7ms | P2 |

要点：
- 池化收益主要来自移除每连接 `writeLoop`；CPU 活跃阶段仍在 0.65–0.78 核区间，无稳定 CPU/RSS 收益。
- pool4 扇出入队快，但 4 worker 串行消费 20k 次写导致端到端广播慢（20k 广播 p99 302–308ms）。
- pool16 端到端好（20k echo 68.6ms / 广播 207.3ms），但更多 worker 并发访问 per-client 锁/队列使扇出 p99 退化到 279ms。
- pool8 在 10k 端到端最佳/与 pool16 持平（43.1/107.8ms），20k 端到端接近 pool16（72.2/204.1ms），但 20k 扇出 p99 单次升至 462.4ms（单次、跨天噪声，未复现稳定优势）。
- P2 写完成观测只有 avg/max；pool8 与 P3 已采集分位（pool8 20k wait p99 92.3ms 处于 Tier B 提案阈值内）。

### 2.2 50k：pool4 通过容量门禁，pool8 attempt1 为窗口边界残轮（r2 已通过）

> 后续更新（`7aedb87`/019f8e5）：loadtest 新增 hold 前广播收敛（`-broadcast-settle-timeout`）后，pool8 50k r2 通过功能硬门禁：10 档全过、50k echo/广播 100%（400,000/400,000，8 轮）、全部错误/活跃写错误 0、关闭清理通过，server 50k RSS 1.22GiB（惰性队列后）、`server_bcast_p99=833.2ms`；attempt1 的 98.61%（缺 6,244≈43,756 子集一轮）确认是爬坡窗口边界残轮而非投递丢失。保留 attempt1 证据 `writer-pool-p8-50k-2026-12-27-attempt1-*` 与 `pool8_measurement` §5。

| 指标 | pool4 P3 50k | pool8 50k attempt1（`2068d22`） |
|---|---:|---:|
| driver 广播完整率 | 100%（400,000/400,000） | **98.61%（443,756/450,000）未过门禁** |
| driver echo p99 | 680.4ms | 669.0ms |
| driver 广播 p99 | 947.2ms | 1,020.6ms |
| `server_bcast_p99`（阶段/整轮） | 543.4ms / 543.4ms | **1,495.8ms / 1,724.0ms** |
| 写完成 p99 | 73.7µs | 53.2µs |
| 等待 p99 / max | 436.2ms / 500.2ms | 251.7ms / 348.1ms |
| 50k RSS 峰值（阶段/整轮） | 5.50 / 5.58GiB | 5.63 / 5.73GiB |
| 写错误/关闭类/超时/溢出 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |

要点：
- pool8 50k 缺口 6,244 ≈ 单轮 12.5%，与 50k 广播尾延迟（>1s 间隔）及 8s hold 窗口截断一致。
- 服务端 `broadcast_errors=0`、`SpaceBroadcastQueueFull/Failed=0`、`SpaceBroadcastCompleted=199/199`。
- **是否为窗口边界截断仍待延长 hold/对齐窗口复测确认**；当前按硬门禁必须判 pool8 50k 未通过。
- 50k 是容量证据，不是延迟 SLA；40k/50k echo/广播尾延迟已明显抬升。

### 2.3 50k soak OOM、内存下界与后续验证

> 后续更新（`7aedb87`/`019f8e5`）：`OutboxQueue` 改为惰性可增长环形缓冲（空闲 96B/队列，50k 约 4.6MiB，入队后约 16.8MiB），cap 1024 预分配不再发生；50k pool4 10 分钟 soak r2/r3 内存稳定在 1.07–1.33GiB、heap 峰值 1.01GiB、无持续增长并连续通过功能/错误/回收硬门禁（r3 `WriteErrors=0`/`WriteCloseErrors=0`/活跃错误=0）；按 2026-12-27 用户决策不做 30 分钟长稳测试，10 分钟 soak r3 作为当前本地稳定性证据；独立 driver 主机复核仍待发布/评审安排。原始 OOM 事实如下（历史证据保留）：

- **失败事实**：pool4 目标 30m soak，server 约 114s 被内核 OOM killer SIGKILL；未生成原生 `SERVER_FINAL`，关闭清理未验证。
- **队列预分配**：`send_queue_size=1024` 使 50k × 1024 槽 × ~88B `outboundMessage` ≈ **4.2GiB 常驻队列内存**（`client.go:629`、`internal/clientstate/outbox_queue.go:32-33`）。
- **GC 余量**：50k GC 后 live heap 仍约 5.04GiB；GOGC=100 下一目标约 10GiB；宿主 15GiB 无 swap、可用约 10GiB，同机 driver 另占峰值 2.26GiB，在 GC 兑现前被 OOM。
- **分配速率**：堆增长约 58MiB/s（约 0.6–0.8KiB/写分配 churn）；5k 诊断强制 GC 后 `598→598→10MB`，**未证实泄漏**，属容量/GC 余量问题。
- **未触发项**：50k 存活期写错误/关闭类错误/超时/溢出均为 0，队列满/失败 0；`pending` 在 50k 窗口峰值 11,950、爬坡峰值 35,082 但未溢出。
- **epoll/reactor 不能消除的下界**：单次 socket 写 11–74µs（均值 25–38µs），20k/50k 仍需 O(N) 次内核写与用户态拷贝；epoll 只改变就绪通知/等待方式，不会把 N 条连接的写合并为一次 syscall（除非进一步引入 writev/io_uring/自定义帧批写）。

## 3. 备选方案评估（收益/成本/风险）

### A. 调度器/扇出锁分片与唤醒优化（建议优先落地，作为当前在途改进方向）

- **现状风险点**：
  - `writerPoolScheduler.submit/nextTokenFor` 共用单把 `s.mu` 与单个 `wake` channel。
  - 50k 广播时所有收件人集中在同一时间窗入队，可能形成单点锁竞争与唤醒串行化。
  - 已知观测：压力用例中溢出 worker 空闲 50ms 计时会被持续到达的 `<-s.wake` 重置，导致快路径下 `OverflowWorkers` 驻留（慢消费者验证 §5.3）。
  - 扇出侧还存在 `SpaceMutex.RLock`、全局预算原子、per-client `OutboxQueue.mu` 与 runtime 调度竞争，需 profile 分离。
- **建议内容（提案）**：
  - 先以 blockprofile/微基准确认 `s.mu`、`SpaceMutex.RLock`、全局预算原子与 runtime 调度各自占比。
  - 将 ready 队列按 client 指针 hash 分为 K 个 shard（各自 `mu/ready/queued` 或无锁 ring），worker 轮询分片；每 shard 独立 wake 或减少单一 wake 竞争。
  - 修正溢出 worker 空闲等待不因无关 wake 重置。
  - 保持 token/epoch 去重、单 client 唯一写所有权、FIFO/关闭/排空语义不变。
- **收益**：降低 10k–50k 高扇出场景入队锁序列化与唤醒延迟，可能同时改善 pool8/pool16 的扇出退化；**预期中等，需 profile 证实**。
- **成本/风险**：中等成本（调度器局部重构 + 测试）；中低风险（生命周期/停止/陈旧 token/关闭排空回归风险，必须补齐 race/faultinject/goleak/lockgraph 与 A/B）。不改变默认关闭状态。

### B. 共享/延迟广播入队、按 shard 广播分发与 payload 预编码（暂不优先）

- **共享/延迟入队**：
  - 当前 `task.Wait` 语义已定义为“成员复核/预算/入队完成”，且每收件人必须独立执行关闭/认证/租约/预算与 `OutboxQueue` 入队。
  - 改为共享引用或延迟按需记账会改变 `Wait`、失败样本、慢消费者计数、关闭真实语义，风险高。
  - 即使减少入队成本，仍保留 O(N) socket 写，不能突破下界。
  - **建议**：不改变现有语义；如未来立项，必须单独立项评审 API/行为变更。
- **按 shard 广播分发**：
  - 已有 `space_broadcast_workers=8` 按批次分发。
  - 进一步按 client shard 绑定 dispatch 会引入热点/倾斜与固定 shard 写者 HOL 风险（架构设计 §4 已评估不推荐固定 shard writer）。
  - 可先用 A 的调度分片验证收益，暂不引入新绑定。
- **payload 预编码/预构帧**：
  - PreparedMessage 已实测无 p99 改善并回退。
  - 固定开销在小 fanout 不摊薄，瓶颈在 socket 写/唤醒。
  - **建议**：不再重复投入；仅当后续引入自定义传输并需要 writev/批量帧时一并重新评估。
- **批量构帧/单次 writev 写多消息**：
  - 当前负载每连接消息稀疏（`BatchRequeues=0`），收益触发条件不足。
  - 需先构造高频小消息/热点广播场景验证（目标重定义提案 §5 已列为待补）。
  - **建议**：列为后续实验，不进本轮实现。

### C. epoll/reactor 级架构（建议不立项，明确解冻条件）

- **可行性与安全约束**：
  - `gorilla/websocket` 的 `*websocket.Conn` 同步写 API 绑定底层 `net.Conn`，依赖每条连接单写者与 `SetWriteDeadline` 超时语义。
  - `readLoop` 也依赖阻塞读与升级后的连接状态。
  - 改成自定义 netpoll reactor 必须自建：WS 帧编解码/分片、写缓冲与排队、TLS record 层与握手、读写 deadline 定时器、慢消费者背压/丢弃/强关、关闭排空与 `writerDone`、protocol v2、faultpoint/测试/锁序契约。
  - 这等于替换传输层而非调度层优化。
- **收益评估**：
  - Go runtime 自身已用 epoll netpoller；池模式已把每连接写 goroutine 降为 0。
  - 当前瓶颈是 O(N) 用户态拷贝 + O(N) 次 syscall + per-client 锁/预算，不是 goroutine 调度。
  - 显式 reactor 无 writev/io_uring 时仍需每连接一次 `write` syscall，预期收益有限且可能牺牲 goroutine 隔离与可维护性。
- **成本/风险**：高成本、高风险（TLS/协议/关闭/超时/兼容性回归面大），且无法验证收益先于投入。
- **结论**：**当前不做**。
- **解冻条件（提案）**：
  1. 独立 driver/目标硬件复测证明 CPU 饱和，且 profile 归因于 socket syscall/用户态拷贝而非锁争用。
  2. 目标负载为高扇出 + 单连接高频小消息，批量写/writev/io_uring 能显著降低 syscall 数。
  3. 有明确 SLO 要求超出 Go 运行时 + gorilla 同步 API 可达上界。
  4. 获准作为独立传输层项目立项并完成安全/兼容性设计评审。

### D. Worker 数与自适应策略（给出明确推荐）

- **4 / 8 / 16 证据权衡**：
  - pool4：扇出最快、50k 容量验证通过，但 20k 写完成/端到端最差。
  - pool16：端到端最佳、写等待最低，但扇出竞争导致 20k p99 退化到 279ms。
  - pool8：10k 端到端最佳（43.1/107.8ms）、20k 端到端接近 pool16（72.2/204.1ms）、写等待 p99 92.3ms 处于 Tier B 提案阈值内；但 20k 扇出单次异常，50k 完整率未过且扇出尾延迟显著抬升。
- **分片调度后复测（`7aedb87`）**：[`writer_pool_workers_ab_2026-12-27.md`](../performance/writer_pool_workers_ab_2026-12-27.md) 10k/20k 结果：pool4 10k/20k echo p99 63.0/99.3ms、广播 127.7/202.8ms、fanout 60.1/246.2ms；pool8 58.9/158.6ms、105.1/270.4ms、68.8/241.1ms；pool16 65.8/143.3ms、110.1/259.6ms、92.1/278.1ms。分片后 pool4 在 20k 端到端最佳且扇出最低，10k 仍由 pool8 略优；pool8 50k r2 通过但 `SlowWriters=17`，pool16 无 50k 数据。
- **推荐（最终取值，已实施）**：
  1. **代码默认值保持 `writer_pool_enabled=false`、`writer_pool_workers=4`（`0→4` 既有契约不变）**；本轮矩阵支持 **worker=4 作为最终默认/候选值**（4 核同机、20k 端到端/扇出综合最佳、50k 短时/10m soak 均通过）。
  2. **性能模板保持不默认启用 writer 池**；若评审批准启用，优先以 **4** 起步，`pool8` 作为低写等待备选（10k 略优、写等待更低，但 20k 端到端同轮不如 pool4 且 50k 有 SlowWriters 软观测）。
  3. **50k 容量档建议显式用 4**（pool4 50k 短时/复测/10m soak 均通过）。
  4. **最终冻结仍以独立 driver 主机多轮 A/B 复核**；若后续 profile 证明锁争用已进一步下降，可重评 8/16。
  5. **暂不引入自动自适应 worker 数**：保留固定 W + 有界溢出（默认 4、`-1` 可禁用）；溢出路径仅在小规模压力用例验证，5–10% 大慢 echo 在 pool4/16 下已使 worker 饱和（试跑快速 echo 完整率降至 38.89%、`send_errors=193,708`），完整矩阵与生产语义未签核；先修 A 的溢出回收观测问题。

### E. 内存 / GC 运行手册（50k soak 必需，提案）

- **代码侧（已实施，`7aedb87`）**：
  - `OutboxQueue` 改为惰性可增长环形缓冲 + 惰性通知 channel（兼容 `Recv` 首次调用迁移），生产 writer/readLoop 不再预分配 1024 槽 channel：50k 空闲队列内存 4.2GiB→4.6MiB，入队后约 16.8MiB。
  - 实测 50k soak r2/r3：RSS 稳定 1.07–1.33GiB（峰值 1.33GiB）、heap 峰值 1.01GiB、GC 91、100% 完整率、错误/活跃写错误 0；10 分钟结论通过；按 2026-12-27 决策不做 30 分钟/1h 长稳（如外部签核另需再议）。
- **仍建议的配置/部署项（可选，未强制改模板）**：
  - 若目标主机内存更紧，可继续将 `send_queue_size` 从 1024 下调（如 256）并配合慢消费者/队列满压力测试。
  - 目标部署可设 `GOMEMLIMIT`（按 cgroup/主机留 ≥30–40% 余量），并与 `GOGC`/监控联合验证。
  - 容量规划：惰性队列后 50k 短时/10m soak 约 1.1–1.33GiB RSS；长稳/独立 driver 主机仍需按 `max_connections`、广播频率和目标机型复核。同机 15GiB 无 swap 下 30m 双进程仍建议先加 swap 或分机。
- **soak 执行顺序**：
  - 先 5k/10k 5–10 分钟阶梯观察 GC 周期/RSS/HeapAlloc 斜率。
  - ~~再独立主机 50k 30m–1h~~（2026-12-27 决策不做 30 分钟测试；如需外部签核另议）。
  - 门禁沿用功能/完整率/错误/队列满/预算/shadow/关闭回收全 0，并观察 `pending`、`wait`、`write` 分位与 `OverflowWorkers`。

## 4. 分阶段实施与验收计划

| 阶段 | 内容（提案） | 验收门槛（提案） | 前置条件 |
|---|---|---|---|
| 0 证据补齐（不改代码） | pool8 50k 延长 hold/对齐广播窗口复测确认完整性缺口；独立 driver 主机最小复测 Tier A/B/C 基线 | 明确 98.61% 是边界截断还是投递缺口；得到独立主机基线 | 独立 driver 主机/目标硬件可用 |
| 1 调度/唤醒改进（A） | profile 定位后实施调度分片/唤醒优化与溢出 worker 空闲计时修复；默认关闭不变 | race/faultinject/goleak/lockgraph/releasecheck 通过；10k/20k/50k 硬门禁通过；同机 A/B 扇出或等待无劣化、目标指标改善；默认路径零变化 | 先有 profile 证据 |
| 2 50k 长稳（E） | `OutboxQueue` 惰性内存已实施；10 分钟 soak r3 已完成（不做 30 分钟测试） | echo/广播 100%、0 错误、队列满/失败 0、预算/shadow 异常 0、关闭后 Clients=Spaces=0、goroutine/FD 回收、RSS 稳定无持续增长 | 已完成本地 10m 证据 |
| 3 worker 取值签核（D） | 独立主机对 4/8/16 做多轮交替 A/B（10k/20k/50k + 慢消费者矩阵） | 主 SLO（Tier A/B/C）与容量门禁同时满足；据此冻结性能模板/默认建议值与是否启用 | 阶段 0–2 完成、SLO 阈值签核 |
| 4 可选架构实验（B/C） | 高频小消息批处理/writev 收益实验；仅当解冻条件满足才评估 reactor 立项 | 实验证明 syscall/拷贝收益显著且不破坏语义/安全契约 | 阶段 3 与 SLO 仍不可达且 profile 证实下界 |

补充：
- 阶段 1 与阶段 2 可并行：阶段 2 配置/主机调整不依赖代码改动。
- 任何阶段都不得把 `task.Wait` 当 socket 写完成；不得降低硬门禁（完整率/0 错误/回收）。
- 默认关闭路径必须保持零行为与零额外 goroutine。

## 5. 仍需评审的决策项

1. **SLO 阈值**：Tier A/B/C/D 的分位、流量模型、长稳时长（2026-12-27 已决策本地不做 30 分钟测试，以 10 分钟 soak r3 为证据）、同机 vs 独立主机判定口径（目标重定义提案 §3/§4.1 仍未签核）。
2. **writer 池启用范围**：是否仅性能模板启用、是否长期默认关闭、安全/同步广播是否纳入；当前建议继续 opt-in 默认关闭。
3. **worker 默认取值**：代码默认是否维持 `0→4`（建议维持）；性能模板若启用，是否先固定 8、50k 用 4，最终由独立主机 A/B 冻结；溢出/自适应默认策略是否调整。
4. **epoll/reactor 投资**：是否接受“不立项，仅保留解冻条件”；是否授权先做自定义传输层的可行性 spike（建议暂不）。
5. **内存/队列变更**：是否允许下调性能模板 `send_queue_size`（如 256）、是否改造 `OutboxQueue` 为惰性分配、部署侧 `GOMEMLIMIT`/主机规格是否纳入发布基线。
6. **广播语义**：是否授权未来评估共享/延迟入队（会改变 `task.Wait`/失败/预算语义），或在维持现有语义下接受当前 O(N) 扇出下界。
7. **50k 定位**：50k 是否仅作为容量证据而非延迟承诺；对外承诺是否单独立项并在目标硬件/独立 driver 上签核。

## 6. 证据与参考

- `docs/design/writer_pool_architecture_2026-12-27.md`（架构、约束、被评估方案与待决策项）
- `docs/performance/writer_pool_p2_measurement_2026-12-27.md`（P2 10k/20k A/B、写完成观测、未达标判定）
- `docs/performance/writer_pool_p3_50k_2026-12-27.md`（pool4 50k 容量通过与写错误分类复核）
- `docs/performance/writer_pool_pool8_measurement_2026-12-27.md`（pool8 10k/20k 与 50k 完整性失败）
- `docs/performance/writer_pool_soak_50k_2026-12-27.md`（50k soak OOM 根因与队列预分配内存）
- `docs/performance/writer_pool_slow_consumer_validation_2026-12-27.md`（慢消费者隔离、溢出/强关与溢出 worker 回收观测）
- `docs/performance/writer_pool_target_redefinition_proposal_2026-12-27.md`（Tier A/B/C/D 目标提案与评审 checklist）
- `docs/performance/performance_config_50k_upper_bound_2026-12-27.md`（50k 配置上限与资源余量建议）
- 关键代码：`writer_pool.go`（调度器/worker/批处理/溢出）、`client.go`（`enqueueQueuedLocked`/`writeLoop`/`runPoolWriter` 相关写路径）、`space_async.go`（异步广播分片/`runBatch`/`dispatchTask`）、`internal/clientstate/outbox_queue.go`（队列实现与预分配）
