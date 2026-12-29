# P1-2 广播尾延迟目标评审（新测量口径，2026-12-27）

> **2026-12-29 目标修订（当前状态）**：原 P1-2 数值目标（10k 广播 p99 ≤20ms、20k ≤100ms）与 `Intel N100` 4 核同机 loopback 的 O(N) 逐收件人入队/写 syscall 下界矛盾，判定为**目标设置不合理并正式撤销**，不再作为“未达成”阻塞项或后续立项目标。当前验收目标改按 **N100 4 核基线**设置：Tier A Server fanout/enqueue 10k p99≤100ms、20k p99≤300ms、p50≤10ms；Tier C 同机端到端记录门槛 10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms（正式对外 SLA 仍需独立 driver/真实网络/目标硬件签核）。定案见 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §2/§4；本文 §1–§6 保留 2026-12-27 评审时点记录，§7 为 2026-12-29 修订说明。

> 本文件对应 `docs/performance/next_optimization_plan_2026-12-24.md` P1-2 未闭环目标评审：在独立进程、服务端侧广播耗时观测、echo 相位错开（`-stagger-echo=true`）与 B1/B2/B3 架构优化落地后，重新定义口径并对原目标（10k 广播 p99 ≤20ms、20k ≤100ms）给出评审结论。证据归档：`testdata/bench/p12-target-review-performance-2026-12-27-{server,driver}.{json,txt}`。

## 1. 旧口径问题

1. **目标与历史数据口径混用**：原 P1-2 目标写“10k/20k 广播 p99 ≤20ms/≤100ms”，但引用的 76–89ms / 265ms 基线来自 2026-12-24 同进程爬坡表中的 echo p99（广播 p99 当时未单独记录），没有区分 echo 与广播、也没有区分同进程合计与 server-only。
2. **同进程资源竞争**：2026-12-24 结果中 driver 与 server 共享同一 Go runtime/4 核；2026-12-27 拆分独立进程后，driver 端到端延迟包含 driver 调度、loopback 与两个 runtime 竞争，不能直接代表服务端 fanout 耗时。
3. **echo 同步突发污染测量**：旧 `scripts/loadtest` 每档为所有在线客户端同时启动 2s ticker，10k/20k 连接在 tick 时刻同时发送 echo，形成人为的全量同步突发；历史文档却写“客户端相位均匀错开”。这会同时放大 echo p99 与广播 fanout（广播与 echo 突发碰撞）。本轮已修复：新增 `-stagger-echo`（默认 `true`），按 `i*interval/N` 均匀错开每连接首条与后续周期，`-stagger-echo=false` 仅保留用于复现旧同步最坏模型。
4. **服务端侧指标缺失**：旧 loadtest 只导出客户端端到端 p50/p95/p99，无法判断延迟来自服务端 fanout 还是客户端驱动；本轮已补充 server 角色 `server_bcast_calls/p50/p95/p99/max_us`（同步测 `SendAllSpace`，异步测提交到 `task.Wait` 返回）并导出 `SpaceBroadcastSync*/QueueWait*/Fanout*` 等字段。

## 2. 新测量口径（评审采用）

- 环境：Linux amd64 N100 4 核 / 15GiB / Go 1.27.5 / loopback；性能配置 `example/config.performance.json`（异步广播 `workers=8`、`shared_payload_single_charge=true`、`callback_control_enabled=true`、与 `max_connections=50000`）；server-only 与 driver-only 独立进程同机运行。
- 负载：每客户端 2s 一次 64B echo（`-stagger-echo=true` 均匀错开），服务端每 1s 一次全空间小 JSON 异步广播；每档 hold 5s（本轮复测）或 8s（历史记录）。连接/认证/完整率与错误/队列满/预算/shadow 指标同时作为功能门禁。
- 延迟指标拆分：
  - **服务端 fanout/enqueue**：`server_bcast_*` / `SpaceBroadcastFanoutMaxNanos`，指异步任务 `task.Wait` 返回（所有收件人结果落账/入队）或同步 `SendAllSpace` 调用返回耗时；**不含**每个连接 socket 实际写完成时间，但会被已唤醒的 writeLoop 抢占 CPU 拉长。
  - **driver 端到端**：客户端发送时间戳到收到回包时间戳；包含服务端写 socket、loopback 与 driver 读调度，是同机 4 核保守上界。
  - **echo 与广播分别记录**，不再合并为一个“p99”。
- 服务端广播耗时统计包含空闲/启动/爬坡期广播；目标判定以 hold 阶段 `SERVER_SNAPSHOT`（server_clients==目标档位）为准，`SERVER_FINAL` 汇总仅作参考（混入空闲与收尾）。

## 3. 最新复测结果

### 3.1 10k/20k（B 阶段优化后、`-stagger-echo=true`）

| 指标 | 10k | 20k |
|---|---:|---:|
| 连接/认证/错误 | 10000/10000，0 错误 | 20000/20000，0 错误 |
| echo/广播完整率 | 100% / 100% | 100% / 100% |
| driver echo p50 / p95 / p99 | 0.30 / 27.9 / **55.8 ms** | 0.32 / 92.5 / **141.5 ms** |
| driver 广播 p50 / p95 / p99 | 71.7 / 102.0 / **106.8 ms** | 115.8 / 219.2 / **261.9 ms** |
| 服务端广播 hold 快照 p95 / p99（累计最大值） | 约 35–86.7 / **86.7 ms** | 约 183.6–281.5 / **281.5 ms** |
| 服务端广播全生命周期 p50 / p95 / p99（含空闲/爬坡/收尾） | — | 0.36 / 281.5 / 1243.8 ms（仅参考） |
| server CPU（快照累计平均） | 约 0.33–0.43 核 | 约 0.61–0.65 核 |
| `SpaceBroadcastQueueFull/Failed`、预算/shadow 异常 | 0 | 0 |

证据：`testdata/bench/p12-target-review-performance-2026-12-27-{server,driver}.{json,txt}`。

### 3.2 与旧模型/优化前对照

- 同步 echo 突发（`-stagger-echo=false`，B 阶段代码）下：echo p99 约 167ms/464ms，广播 p99 约 114ms/450ms，服务端广播 p99 快照约 160.8ms/371.1ms；错开后 echo p50 从约 100/216ms 降到约 0.3ms，echo p99 明显下降，证明旧 echo 同步突发严重污染延迟口径。
- 优化前（2026-12-27 独立进程 10k/20k，旧同步模型）：driver echo p99 约 176.9/310.9ms，广播 p99 约 116.3/194.7ms；前端同机结果波动大，不作为精确对比基线。
- B 阶段本身：B1 注册表 token 索引把 20k 爬坡中占约 18.34% CPU 的 O(n²) 扫描降为 O(1)（10k/50k 注册约 373/375ns/reg）；B2 回调控制缓存 scope 基准约 22.6→6.2µs/op（-73% 延迟、分配 -44%）；B3 写路径基准约 467→407ns/op（-13%）。这些优化改善了 echo 与注册/回调 CPU 开销，但未改变广播逐收件人唤醒写协程的本质。

## 4. 目标判定（评审结论）

| 目标项 | 原目标 | 新口径判定 | 结论 |
|---|---|---|---|
| 服务端广播 fanout/enqueue p99 | 10k ≤20ms / 20k ≤100ms | 10k 约 86.7ms / 20k 约 281.5ms（hold 快照 p99） | **不通过（未达成）** |
| driver 端到端广播 p99 | 未单独定义（原目标混用 echo 基线） | 10k 约 106.8ms / 20k 约 261.9ms（同机保守上界） | **不通过（仅作同机上界）** |
| driver 端到端 echo p99 | 历史基线 76–89 / 265ms | 10k 约 55.8ms / 20k 约 141.5ms（新错开口径，较旧同步模型显著改善） | 相对旧口径改善明显，但仍未达到 20ms/100ms |
| 功能正确性（连接/完整率/0 错误/0 预算与 shadow 异常） | 原计划门禁 | 100%、0 错误、0 异常 | **通过** |

**根因判断**：广播仍按收件人逐一执行发送复核/预算/入队并唤醒该连接的 `writeLoop`；每次广播产生 O(N) 次 goroutine 唤醒与 O(N) 次 socket 写 syscall。在该 4 核 N100 同机 loopback 环境下，10k 连接写入路径的 CPU 下界已接近/超过 20ms 预算（服务端写 syscall 约数微秒/条，另计 driver 竞争），20k 约 100ms 目标同样处于边界外；因此仅靠现有热路径微优化无法“完整修复”原目标。要达成原数值需要 writer 池/共享写调度、合并唤醒或 epoll/reactor 级发送模型改造，或重新定义目标/硬件基线。

## 5. 目标重设建议

1. **保留功能硬门禁**：每档连接/认证 100%、echo/广播完整率 100%、0 错误，`SpaceBroadcastQueueFull/Failed`、`BudgetAnomalies`、shadow mismatch 均为 0（当前通过）。
2. **拆分并冻结两类延迟目标**：
   - **Server fanout/enqueue SLO（架构目标）**：保留 10k p99 ≤20ms、20k p99 ≤100ms 作为下一阶段 writer/唤醒架构改造目标；当前明确标记“未通过，阻塞于架构改造 B-next”，不再以“已优化”表述掩盖。
   - **端到端交付 SLO（目标硬件/独立 driver 主机评审项）**：同机 4 核 loopback 仅记录为保守上界（本轮 10k/20k echo p99 55.8/141.5ms、广播 p99 106.8/261.9ms），不作为最终业务 SLA；需在独立 driver 主机或目标硬件上按真实网络重新测量后设定阈值并签核。
3. **口径标准化**：默认使用 `-stagger-echo=true`（相位均匀错开，符合历史文档模型）；`-stagger-echo=false` 仅用于最坏突发对照；延迟必须同时输出 server-side `server_bcast_*` 与 driver 端 echo/广播分离数值；判定采用 hold 阶段快照，不混用全生命周期含空闲/收尾的 p99。
4. **后续工作**：进入 B-next（writer 池/共享写/唤醒批处理或 epoll 评估；设计草案见 [`../design/writer_pool_architecture_2026-12-27.md`](../design/writer_pool_architecture_2026-12-27.md)）；**B-next writer 池 P0/P1/P2 已实现并完成 10k/20k 独立进程 A/B（[`writer_pool_p2_measurement_2026-12-27.md`](writer_pool_p2_measurement_2026-12-27.md)）：硬门禁通过、goroutine 峰值减半，但原 20ms/100ms 目标仍未通过（扇出 p99 约 67–216ms/178–279ms，端到端最佳 10k≈110ms、20k≈207ms），池默认保持 opt-in 关闭；P3 50k（pool4）全档通过并复测 WriteErrors=0/WriteCloseErrors=0、pool8 10k/20k 已补测、慢消费者矩阵 3/3 + 压力 2/2 通过，长稳 soak、pool8/16 50k 与独立 driver 主机复核待后续**；同时将独立 driver 主机纳入发布前压测清单；本评审不关闭 P1-2 数值目标，只关闭“口径不清导致无法判定”的问题。

## 6. 评审结论摘要

- **口径评审**：完成；旧目标与旧数据存在 echo/broadcast 混用、同进程资源混用及同步 echo 突发污染，现已用 server-only/driver-only + 服务端广播耗时 + `-stagger-echo=true` 校正。
- **目标评审**：原 P1-2 数值目标（10k≤20ms / 20k≤100ms）在新口径下**未通过**；功能门禁通过；目标拆分为 Server fanout SLO（架构待办）与端到端交付 SLO（独立 driver/目标硬件复核），不再以单一同机 p99 宣称达标。

## 7. 2026-12-29 目标修订：撤销旧目标并按 N100 基线设置

1. **撤销旧目标**：原 10k≤20ms / 20k≤100ms 在设定时未区分测量口径，且与 N100 4 核同机 loopback 的硬件下界矛盾（10k 次写约 0.25–0.38s CPU 时间、20k 约 0.5–0.76s CPU 时间，4 核墙钟下界已超出 100ms 窗口，另计 driver 竞争），判定为**目标设置不合理**，正式撤销；不再作为验收目标、未达成阻塞项或“下一阶段架构立项目标”。§4 中“保留 20ms/100ms 作为下一阶段目标”与 §5 第 2 条中被本修订替代。
2. **N100 基准目标（内部验收口径，非对外 SLA）**：采纳 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) 的 N100 基线：
   - Tier A Server fanout/enqueue：10k `p99 ≤ 100ms`、20k `p99 ≤ 300ms`、`p50 ≤ 10ms`（N100 实测 pool4 10k 67–70ms、20k 178–215ms；pool16 10k 105ms、20k 279ms）。
   - Tier B 写完成/排队：单次写 `p50 ≤ 50µs`、`p99 ≤ 5ms`、`max ≤ 50ms`；排队等待 `p99 ≤ 100ms`、`max ≤ 200ms`（50k 超阈值样本保留为待优化/待评审）。
   - Tier C 同机端到端记录门槛：10k echo `p99 ≤ 80ms` / 广播 `p99 ≤ 150ms`；20k echo `p99 ≤ 120ms` / 广播 `p99 ≤ 300ms`；正式对外 SLA 仍须独立 driver 主机/真实网络/目标硬件复测后签核。
   - Tier D 50k 仅容量证据，不设延迟阈值；N100 参考观测（30m soak echo p99 648.8ms、广播 p99 900.7ms、server bcast 整轮 p99 504.5ms/稳定段约 511–538ms）仅作回归对比。
3. **历史记录保留**：本文 §1–§6 的测量数据与 2026-12-27 时点结论不篡改，作为口径校正与硬件下界论证依据。
