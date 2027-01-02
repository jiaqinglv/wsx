# Writer 池目标重定义提案（SLO 分层与验收口径，2026-12-27）

> 状态：**提案（2026-12-29 已由 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) 采纳为内部验收/观测基线，未外部签核）**。本文件基于 P2 实测证据（[`writer_pool_p2_measurement_2026-12-27.md`](writer_pool_p2_measurement_2026-12-27.md)）与口径评审（[`p1_2_target_review_2026-12-27.md`](p1_2_target_review_2026-12-27.md)），提出原 P1-2 数值目标的重定义方案；不改动任何实现/配置，不替代评审签核。硬件基线仍为 Intel N100 4 核 / 本机 loopback，所有同机数值仅作保守上界。**2026-12-29 决定**：原 10k≤20ms / 20k≤100ms 目标判定为不合理并撤销，当前验收目标按 N100 4 核基线设置（Tier A 10k p99≤100ms / 20k≤300ms、p50≤10ms；Tier C 同机上界 10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms）；§3.1 中“保留 20ms/100ms 作为下一阶段独立立项目标”与 §5 第 4 条相应撤销。**2026-12-29/31 后续**：pool16 50k 与 16 组慢消费者矩阵已 PASS；本地 30 分钟与 1 小时 50k/pool4 loopback soak 均已 PASS（r2）；§3.4/§4.1 中“不做 30 分钟长稳/仅 10m 证据”为 2026-12-27 时点记录，生产网络/独立 driver/目标硬件长稳仍未完成。

## 1. 当前证据摘要（P2 10k/20k 独立进程 A/B）

环境与负载：N100 4 核 / 15GiB / Go 1.27.5 / loopback；`example/config.performance.json`（异步空间广播 `workers=8`、`server_clients_shards=16`），`-mode ramp -stages 10000,20000 -hold 5s -send-interval 2s -broadcast-interval 1s -stagger-echo=true`；server/driver 独立进程。证据：`testdata/bench/writer-pool-p2-performance-2026-12-27-{perconn,pool4,pool4b,pool16}-{server,driver}.{json,txt}`。

### 1.1 延迟与资源（hold 窗口 `SERVER_SNAPSHOT` 最大值 + driver 端到端）

| 条件 | 档位 | driver echo p99 (ms) | driver 广播 p99 (ms) | server 扇出 p50 / p95 / p99 (ms) | server goroutine 峰值 | server RSS 阶段快照 | server 阶段 CPU（核） | 完整率 / 错误 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| perconn（repeat） | 10k | 73.5 | 112.6 | ≤34.3 / 100.2 / 100.2 | 20,022 | 1.14GiB | 0.63–0.65 | 100% / 0 |
| pool4 | 10k | 58.8 | 116.6 | ≤0.28 / 66.6 / 66.6 | 10,027 | 0.70GiB | 0.48–0.56 | 100% / 0 |
| pool4b（repeat） | 10k | 61.6 | 135.4 | ≤3.12 / 69.6 / 69.6 | 10,028 | 1.05GiB | 0.66–0.72 | 100% / 0 |
| pool16 | 10k | 40.8 | 110.2 | ≤30.0 / 105.1 / 105.1 | 10,039 | 1.04GiB | 0.70–0.77 | 100% / 0 |
| perconn（repeat） | 20k | 163.6 | 222.0 | ≤100.2 / 217.5 / 358.2 | 40,022 | 1.75GiB | 0.65–0.74 | 100% / 0 |
| pool4 | 20k | 145.1 | 301.9 | ≤66.1 / 166.2 / 178.2 | 20,028 | 1.12GiB | 0.56–0.65 | 100% / 0 |
| pool4b（repeat） | 20k | 168.1 | 307.9 | ≤69.6 / 215.4 / 215.4 | 20,027 | 1.75GiB | 0.66–0.75 | 100% / 0 |
| pool16 | 20k | 68.6 | 207.3 | ≤138.6 / 246.9–279.0 / 279.0 | 20,040 | 1.75GiB | 0.64–0.78 | 100% / 0 |

注：`server_bcast_*` 为异步广播从提交到 `task.Wait` 返回（仅成员复核/预算/入队完成，**不含 socket 写完成**）；p50 随 hold 窗口累计最大值波动，故以区间/上界列出。goroutine 确定性减半（每连接仅保留 readLoop，累计峰值 20k/40k → 10k/20k）；CPU 无明显端到端收益；RSS 受 GC 波动影响，不作容量结论。

### 1.2 池写完成与批处理观测（pool 条件，20k 阶段；进程累计口径）

| 指标 | pool4 | pool4b | pool16 |
|---|---:|---:|---:|
| `WriterPoolWrites` | 400,167 | 387,390 | 390,570 |
| 平均单次 socket 写耗 | 25.4–26.9µs | 26.5µs | 33.1–38.1µs（累计 37.9µs） |
| `writer_write_max_nanos` | 28.6ms | 30.1ms | 43.4ms |
| `writer_wait_max_nanos` | 126.1ms | 149.6ms | 84.7ms |
| `WriterPoolCoalescedWakes` | 0 | 0 | 0 |
| `WriterPoolBatchRequeues` | 0 | 0 | 0 |
| `WriteErrors/WriteTimeouts/OverflowWorkers` | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |

**关键发现**：本负载每客户端消息间隔（广播 1s、echo 2s 且相位错开）远大于池调度粒度，`CoalescedWakes=0`、`BatchRequeues=0`，即**本轮池化收益/代价来自“移除每连接 writeLoop + 固定 W 写执行者”的并发度重构，而非 syscall 次数/唤醒次数减少**。P2 归档时 loadtest 仅导出写完成 avg/max 与排队 wait max；后续已新增无锁对数近似直方图字段 `WriterPoolWriteP50/P95/P99Nanos`、`WriterPoolWaitP50/P95/P99Nanos` 并接入 loadtest `server_writer_write/wait_p*_nanos` 导出（不能复用 `server_bcast_*`）；P3 50k 与 pool8 10k/20k 已采集样本（见 §3.2/§3.5）。

## 2. 原目标在 4 核同机 loopback 下不可达的原因

1. **O(N) 扇出入队不可消除**：每次广播仍需逐收件人执行成员/认证复核、共享帧预算与 `OutboxQueue` 入队；池只改变入队后“谁来写”，不减少 N 次复核/入队成本，且 worker 并发访问 per-client 锁/队列会反过来拉长入队阶段（pool16 @20k 扇出 p99 279ms > pool4 178–215ms）。
2. **O(N) socket write syscall 不可消除**：广播需向 N 条连接各写一次；单核 4 核机器下，10k 次写（每条约 25–38µs，另有 driver 竞争）已接近/超过 20ms 预算，20k 次写约需数百 ms CPU 时间，与 100ms 目标存在数量级差距。
3. **worker 数存在结构性权衡**：
   - pool4：扇出入口锁争用少（10k 67–70ms / 20k 178–215ms 较短），但 4 个 worker 串行消费 20k 条写导致写排队/写完成慢，driver 广播 p99 302–308ms；
   - pool16：写并行度高（20k echo p99 68.6ms、广播 p99 207.3ms，写排队 max 降至 84.7ms），但更多 worker 竞争 per-client 锁/入队路径，扇出 p99 退化到 10k 105ms / 20k 279ms，单次写平均耗时也更高；
   - 增大 worker 数只在这两个 O(N) 成本之间搬移，无法同时压低两端。

因此原“10k 广播 p99≤20ms、20k≤100ms”应判定为**在 4 核同机 loopback 下不可达，需重定义目标**，而不是继续以热路径微优化追数值。量级校验：即使只计 20k 次 socket 写、按本轮平均 25–38µs/次估算，纯写耗时约 0.5–0.76s CPU 时间，分布在 4 核上仍超过 100ms 墙钟窗口；这是硬件/模型下界，不是单点调度抖动。

补充：perconn 基线（P2 repeat）在 10k/20k 的 driver 广播 p99 为 112.6/222.0ms、server 扇出 p99 为 100.2/358.2ms，说明池化后端到端广播仍未达到原目标，但 20k 档在 pool16 下 driver 广播 p99 降至 207.3ms（低于 perconn），同时扇出 p99 退化；两端指标必须分开评估。

## 3. 建议替换的目标分层（提案，待评审）

判定口径统一：每档 hold 窗口 `SERVER_SNAPSHOT`（`server_clients==目标档位`）最大值；功能硬门禁沿用连接/认证/echo/广播 100%、0 错误、`SpaceBroadcastQueueFull/Failed`/`BudgetAnomalies`/`ForceSettledEntries`/shadow mismatch=0、关闭后 `Clients=Spaces=0`、goroutine/FD 回落基线。以下阈值均为**建议提案，待评审签核**。

### 3.0 通用测量与判定规则

- 采样窗口：采用 hold 阶段 `SERVER_SNAPSHOT`（`server_clients==目标档位`）最大值；`SERVER_FINAL` 汇总混入空闲/爬坡/收尾，仅作参考。
- 负载口径：默认 `-stagger-echo=true`（相位均匀错开）；`-stagger-echo=false` 仅用于最坏同步突发对照。
- 进程隔离：server-only 与 driver-only 独立进程；同机 4 核 loopback 结果统一标注为保守上界。
- 门禁优先级：功能硬门禁先于延迟；任一错误/完整率/回收门禁失败即整档不通过。

### 3.1 Tier A：Server fanout/enqueue SLO（架构目标）

- **指标定义**：`server_bcast_p50/p95/p99`（等价 `SpaceBroadcastFanout*`），异步广播 = 提交到 `task.Wait` 返回，同步广播 = `SendAllSpace` 调用返回；**明确为入队/落账完成，不含 socket 写完成**。按 hold 窗口取最大值，不混用含空闲/爬坡/收尾的全生命周期 p99。
- **建议阈值（N100 4 核同机参考）**：10k `p99 ≤ 100ms`（当前 pool4 67–70ms、pool16 105ms 接近边界）；20k `p99 ≤ 300ms`（当前 pool4 178–215ms、pool16 279ms）；同时要求 `p50 ≤ 10ms`。
- **说明**：原 20ms/100ms 已于 2026-12-29 判定为不合理并撤销（与 N100 4 核同机 loopback 的 O(N) 写 syscall 下界矛盾），不再作为下一阶段目标另行立项；当前验收采用上述 N100 基准阈值。

### 3.2 Tier B：Server 写完成 SLO（独立于入队）

- **指标定义**：worker 实际 socket 写与排队等待，使用独立字段，不得以 `server_bcast_*` 替代。已新增 `WriterPoolWriteP50/P95/P99Nanos`（单次写耗时）与 `WriterPoolWaitP50/P95/P99Nanos`（入队到 worker 取走的排队等待）无锁对数近似直方图字段，loadtest 导出为 `server_writer_write/wait_p50/p95/p99_nanos`；精度约 1/8 桶内误差，2^40ns 以上为溢出桶。
- **建议阈值（提案）**：单次写 `p50 ≤ 50µs`、`p99 ≤ 5ms`、`max ≤ 50ms`（当前 avg 25–38µs、max 28.6–43.4ms）；排队等待 `p99 ≤ 100ms`、`max ≤ 200ms`（当前 wait max 84.7–149.6ms）。字段已落地；P3 50k（pool4，`18d3db2` 复测）样本为写完成 p50/p95/p99 = 11.3/26.6/73.7µs、排队等待 p50/p95/p99 = 109.1/369.1/436.2ms（wait p99 超过本提案 100ms 阈值）；pool8 10k/20k 样本为写完成 11.3/30.7/53.2µs、等待 15.7/62.9/92.3ms（处于阈值内），**B 类阈值/worker 数仍需评审与优化。**

### 3.3 Tier C：端到端交付 SLO（独立 driver 主机 / 目标硬件）

- **指标定义**：driver 端 echo 与广播分别记录的 p50/p95/p99（独立进程、`-stagger-echo=true`）；同时记录每 1k 收件人服务端 CPU 成本。**建议归一化 metric**：`每 1k 收件人广播 CPU-ms = hold 阶段 server CPU 核数 × 1000 / (在线连接数 / 1000)`（当前含 echo/连接的混合负载，需以广播开关/收件人规模差分或 profile 分离广播归因后方可作为纯广播口径；示例量级：20k 连接、0.74 核 ≈ 37 CPU-ms/1k 收件人/秒）。
- **同机 4 核 loopback 仅作保守上界**：建议记录门槛 10k echo p99≤80ms / 广播 p99≤150ms；20k echo p99≤120ms / 广播 p99≤300ms（当前最佳 pool16 为 40.8/110.2ms、68.6/207.3ms）。
- **正式 SLO**：必须在**独立 driver 主机/真实网络 + 目标硬件**重新压测后签核，签核前不设对外承诺值；建议以“每 1k 收件人 CPU-ms + e2e p99 分档”组合，而非单一同机 p99。

### 3.4 Tier D：容量证据档（不作为延迟承诺）

- **定位**：50k 连接沿用 50k 专项（`-source-ips`、goroutine 阈值、长 hold/soak），属于**容量证据（capacity evidence）**，只验收功能/资源/回收硬门禁，不承诺延迟 SLA。
- **建议门槛（提案）**：连接/认证/echo/广播 100%、0 错误、队列满/失败 0、goroutine/FD 关闭后回落基线、RSS 稳定无持续增长；长稳建议 hold 后仍满足硬门禁；本项目决策为**不做 30 分钟长稳测试**（2026-12-27；**后续已由 2026-12-29 本地 30m/1h loopback soak PASS 补齐本地证据，生产网络/独立 driver 长稳仍未完成**），以 10 分钟 soak r3 作为当前本地稳定性证据，若 50k 需对外承诺再单独立项并在目标硬件/独立 driver 上签核。

### 3.5 分层目标一览（2026-12-29 已采纳为内部验收基线，待外部签核）

| 层级 | 适用对象 | 核心指标 | 建议阈值（提案） | 当前状态 | 决策状态 |
|---|---|---|---|---|---|
| Tier A | Server fanout/enqueue | `server_bcast_p50/p95/p99`（`task.Wait` 入队完成） | 10k p99≤100ms；20k p99≤300ms；p50≤10ms | pool4/pool16 接近或低于上限 | **已采纳（N100 基准内部定案，2026-12-29）** |
| Tier B | Server 写完成/排队 | `server_writer_write_p50/p95/p99`、`wait_*`（近似直方图已实现） | write p50≤50µs/p99≤5ms/max≤50ms；wait p99≤100ms/max≤200ms | P3 50k：write 11.3/26.6/73.7µs，wait 109.1/369.1/436.2ms（p99 超提案）；pool8 20k：write p99 53.2µs、wait p99 92.3ms | **已采样，阈值待评审/优化** |
| Tier C | 端到端交付 | driver echo/广播 p99 + 每 1k 收件人 CPU-ms | 同机上界 10k 80/150ms、20k 120/300ms；正式值目标硬件签核 | pool8 10k 43/108ms、20k 72/204ms 达同机上界；pool4/16 部分超界 | **同机部分达标，待独立 driver 主机复测** |
| Tier D | 容量证据 | 50k 硬门禁 + 长稳资源 | 功能/回收全过、本地 10 分钟 soak；无延迟承诺（30 分钟测试按 2026-12-27 决策不做；2026-12-29 已补本地 30m/1h loopback soak PASS，生产网络未完成） | pool4 50k 短时通过/复测写错误 0；pool8 50k r2 通过；惰性队列后 10m pool4 soak r3 通过（RSS 1.07–1.33GiB 无增长、活跃写错误 0、100% 完整率/清理） | **通过（本地 10m 证据；不做 30min）** |

## 4. Worker 数建议与默认开关策略

- **pool4 vs pool16 vs pool8（分片调度后复测）**：`writer_pool_scheduler` 分片化后（`7aedb87`）[`writer_pool_workers_ab_2026-12-27.md`](writer_pool_workers_ab_2026-12-27.md) 复测 10k/20k：pool4 10k/20k echo p99 63.0/99.3ms、广播 127.7/202.8ms、fanout p99 60.1/246.2ms；pool8 58.9/158.6ms、105.1/270.4ms、68.8/241.1ms；pool16 65.8/143.3ms、110.1/259.6ms、92.1/278.1ms。结合 50k（pool4 通过、pool8 r2 通过但 SlowWriters=17、pool16 无 50k），**最终建议默认/候选 `writer_pool_workers=4`（与 4 核匹配、20k 端到端最佳且 fanout 最低），pool8 作为低写等待备选；`writer_pool_enabled` 继续保持默认 false（opt-in）**；仍需独立 driver 主机复核后在发布模板决定是否启用。
- **自适应/溢出 worker**：`writer_pool_overflow_workers` 已支持 `-1` 禁用、`0`→4、`1..32`；当前负载未触发溢出（`OverflowWorkers=0`），且 `CoalescedWakes=0` 说明批处理在本负载不生效。自适应/溢出策略需在慢消费者矩阵（0/1/5/10% 慢连接）中验证后再决定是否启用/调整默认值，不作为本轮签核依据。
- **默认开关**：**继续默认关闭（opt-in，`writer_pool_enabled=false`）**，仅在性能模板/专项评审通过后考虑启用；安全/同步广播路径不纳入本轮默认化范围，回滚仍为关闭开关并重启/新建连接。

### 4.1 评审决策 Checklist

- [ ] 目标硬件基线：N100 4 核是否仅作架构验收机；生产目标核数/网卡/内核是否另行登记。
- [ ] 独立 driver 主机/真实网络是否可用于 Tier C 签核，以及各档阈值。
- [ ] Tier A/B/C/D 阈值、分位（p50/p95/p99/max）、流量模型（广播周期、echo、payload）是否冻结。
- [x] 长稳时长：2026-12-27 决策不做 30 分钟测试，本地以 10 分钟 soak r3 为证据；若发布评审另需长稳定时再议。（2026-12-29 后续：本地 30m/1h loopback soak 已 PASS，生产网络/独立 driver 未完成）
- [ ] hold 时长与是否包含关闭/重连循环。
- [ ] 慢消费者产品语义：丢弃/隔离/降级、`slow_consumer_max_drops` 与 write timeout 取值、fast cohort p99 允许劣化上限。
- [x] 写完成分位字段（`server_writer_write_p50/p95/p99`、`wait_p50/p95/p99`）采集实现与 loadtest 导出已落地（近似直方图，P3 50k 与 pool8 已采样）。
- [ ] pool 是否仅性能模板启用、worker 数基准值（4/8/16）与溢出/自适应策略。
- [ ] 50k 是否仅作为容量证据，以及对外承诺是否需要单独立项。

## 5. 未决风险与下一步

1. **P3 50k/长稳**：pool4 50k 短时通过并复测 `WriteErrors/WriteCloseErrors=0`；pool8 50k attempt1 为 loadtest 窗口边界残轮误判（98.61%），修复后 r2 通过 100% 硬门禁；惰性 `OutboxQueue` 将 50k 内存基线从约 4.2GiB 降至约 4.6MiB，10 分钟 pool4 50k soak r2/r3 RSS 稳定 1.07–1.33GiB 不再 OOM，关闭窗口写错误分类修复后 r3 活跃写错误=0；按 2026-12-27 决策当时不做 30 分钟长稳，独立 driver 主机/发布签核仍待补。（**2026-12-29/31 后续：pool16 50k PASS；本地 30m/1h loopback soak PASS；生产网络/独立 driver/目标硬件长稳仍未完成**）
2. **慢消费者端到端矩阵**：0/1/5/10% 慢连接 × workers 1/4/8/16 × hold/关闭，验证有界溢出、fast cohort p99 劣化与回收（已覆盖 3/3 隔离用例 + 2/2 压力用例，触发有界溢出/强制关闭且快速 cohort 100%；**2026-12-29 后续：16 组完整矩阵 16/16 PASS，5–10% 大消息慢消费者已评估且模板收紧**）。
3. **写完成直方图接线（已实现并采样）**：`server_writer_write_*`/`wait_*` p50/p95/p99 已接入 loadtest 导出，P3 50k 与 pool8 已采集样本用于 Tier B 判定；不得复用 `server_bcast_*`。
4. **架构级评估**：epoll/reactor、共享入队路径/批量构帧/内核批量写等作为可选架构演进继续评估；原 20ms/100ms 目标已撤销，不再以此作为立项或验收承诺。
5. **批处理未触发**：本负载 `CoalescedWakes=0`/`BatchRequeues=0`，需构造高频小消息/热点广播场景验证批处理实际收益，避免以未触发的机制作为目标达成依据。

## 6. 参考

- [`writer_pool_p2_measurement_2026-12-27.md`](writer_pool_p2_measurement_2026-12-27.md)
- [`p1_2_target_review_2026-12-27.md`](p1_2_target_review_2026-12-27.md)
- [`../design/writer_pool_architecture_2026-12-27.md`](../design/writer_pool_architecture_2026-12-27.md)（§7 待决策项）
- [`performance_config_50k_upper_bound_2026-12-27.md`](performance_config_50k_upper_bound_2026-12-27.md)
- 证据：`testdata/bench/writer-pool-p2-performance-2026-12-27-{perconn,pool4,pool4b,pool16}-{server,driver}.{json,txt}`
