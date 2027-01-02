# Writer 池 P2 10k/20k 独立进程 A/B 实测（2026-12-27）

> **2026-12-29 目标修订**：原 20ms/100ms 目标已判定不合理并撤销，当前按 N100 4 核基线设置内部验收目标（[`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §4）；本文“原目标未通过/目标重定义评审待办”为 2026-12-27 时点记录，重定义已由 `slo_decision_2026-12-29.md` 完成。

> 状态：P0/P1/P2 已实施并完成 10k/20k 独立进程 A/B；writer 池保持 **opt-in 默认关闭**（`writer_pool_enabled=false`）。硬门禁（100% 完整率、0 错误、队列满/失败 0、预算/shadow 异常 0、goroutine/FD 回收）通过；**P1-2 原始数值目标（10k 广播 p99≤20ms、20k≤100ms）仍未通过**：服务端扇出入队 p99 约 67–216ms（10k）/178–279ms（20k），driver 端到端广播 p99 约 105–135ms / 207–308ms。按设计 P2 退出条件如实记录数据，不以 `task.Wait` 代替 socket 写完成；目标重定义评审仍待办，P3 50k（pool4）通过并复测 `WriteErrors=0/WriteCloseErrors=0`、pool8 10k/20k 与慢消费者矩阵 3/3 + 压力 2/2 已补，长稳 soak 与 pool8/16 50k 仍待后续（见 §3 与 `writer_pool_p3_50k_2026-12-27.md`/`writer_pool_pool8_measurement_2026-12-27.md`）。**2026-12-29/31 后续**：目标重定义已由 `slo_decision_2026-12-29.md` 完成且原 20ms/100ms 目标正式撤销；pool16 50k 与 16 组慢消费者矩阵 PASS；本地 30m/1h 50k/pool4 loopback soak PASS（r2）；生产网络/独立 driver/目标硬件长稳仍未完成；下方 P2 数值保留为历史证据。

## 1. 环境与口径

- 日期：2026-12-27；机器：Linux 6.16 x86_64，Intel N100（4 核），本机 loopback，Go 1.27.5。
- 配置：`example/config.performance.json`（`max_connections=50000`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`stop_notify_mode=async`），仅通过 loadtest `-write-model pool` / `-write-workers N` 覆盖 writer 模型。
- 负载：`scripts/loadtest` 独立 server 与 driver 进程，`-mode ramp -stages 10000,20000 -hold 5s -send-interval 2s -broadcast-interval 1s -ramp-workers 16`，默认 `-stagger-echo=true`（echo 相位 `i*interval/N` 均匀错开）。
- 服务端侧 `server_bcast_*`：同步广播测 `SendAllSpace`，异步广播测 `SendAllSpaceAsync` 提交到 `task.Wait` 返回（**只含成员复核/预算/入队完成，不含 socket 写完成**）；池模式另以 `server_writer_writes/write_nanos/write_max_nanos/wait_nanos/wait_max_nanos` 单独观测 worker 实际 socket 写与排队等待。
- 统计口径：driver 延迟为每档 hold 窗口端到端（echo/broadcast p99）；server 阶段数据取该档 `server_clients=目标值` 的 `SERVER_SNAPSHOT` 最大值（1s/2s 采样）。同机 4 核 loopback 双 Go 进程竞争，仅作保守上界。

### 1.1 运行命令

```bash
# 构建
go build -o /tmp/loadtest-pool ./scripts/loadtest

# 独立 server 进程（perconn：去掉 -write-model/-write-workers；pool：指定池参数）
/tmp/loadtest-pool -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18105 -server-duration 35s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/ltpool4b-server.json

# 独立 driver 进程（每个条件重复执行，服务端时长需覆盖 driver 预计结束时间）
/tmp/loadtest-pool -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18105/ \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -out /tmp/ltpool4b-driver.json
```

### 1.2 Loadtest 本档广播边界修正（本轮发现）

复测中曾出现一次 20k 档 `broadcast_completeness` 误判（服务端 `SpaceBroadcastFailed/Clients` 均为 0，`SpaceBroadcastCompleted` 正常），原因是独立进程模式下服务端广播持续运行，而 driver 在 hold 结束仅等待 50ms 即快照：最后一个广播若在 hold 结束前 ~0.2s 发出，20k 条写入尾部尚未全部到达即被截断。本轮已修复 `scripts/loadtest/main.go`：

- hold 结束时冻结广播序号窗口（`freezeBroadcastCutoff`，后续到达的更新序号不计入本档接收/延迟）；
- 与 echo 对称，hold 结束后在有界 5s 内等待本档已发出广播在途写入完成（`bcastRecv >= connected * rounds`）再统计；
- 新增 `TestBroadcastSeqCutoff` 单测；修正后同条件重跑（`pool4b`）100% 完整率通过。此前的截断失败属于 harness 边界问题，不是 writer 池丢消息（服务端 `SpaceBroadcastFailed=0`、池 `WriteErrors=0`）。

## 2. 实测结果

证据文件（`testdata/bench/`）：

- `writer-pool-p2-performance-2026-12-27-perconn-{server,driver}.{json,txt}`（perconn 基线，27s server）
- `writer-pool-p2-performance-2026-12-27-pool4-{server,driver}.{json,txt}`（writer 池 4 worker）
- `writer-pool-p2-performance-2026-12-27-pool4b-{server,driver}.{json,txt}`（writer 池 4 worker 重复，修正广播 drain 后）
- `writer-pool-p2-performance-2026-12-27-pool16-{server,driver}.{json,txt}`（writer 池 16 worker）
- 另参考既有 `p12-target-review-performance-2026-12-27-{server,driver}.{json,txt}`（perconn，32s server）。

### 2.1 10k/20k 延迟与资源对比

| 条件 | 档位 | driver echo p99 (ms) | driver 广播 p99 (ms) | server 扇出 p95/p99 (ms) | server goroutine 峰值 | server RSS 峰值 / 阶段快照 | server 阶段 CPU（核） | 完整率 / 错误 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| perconn（p12 评审） | 10k | 55.8 | 106.8 | 86.7 / 86.7 | 20,024 | 1.05GiB | 0.43 | 100% / 0 |
| perconn（repeat） | 10k | 73.5 | 112.6 | 100.2 / 100.2 | 20,022 | 1.14GiB | 0.65 | 100% / 0 |
| pool4（首次） | 10k | 58.8 | 116.6 | 66.6 / 66.6 | 10,027 | 0.70GiB | 0.52 | 100% / 0 |
| pool4b（repeat） | 10k | 61.6 | 135.4 | 69.6 / 69.6 | 10,028 | 1.05GiB | 0.66 | 100% / 0 |
| pool16 | 10k | 40.8 | 110.2 | 105.1 / 105.1 | 10,039 | 1.04GiB | 0.70 | 100% / 0 |
| perconn（p12 评审） | 20k | 141.5 | 261.9 | 281.5 / 281.5 | 40,022 | 1.39GiB | 0.65 | 100% / 0 |
| perconn（repeat） | 20k | 163.6 | 222.0 | 217.5 / 358.2 | 40,022 | 1.75GiB | 0.72 | 100% / 0 |
| pool4（首次） | 20k | 145.1 | 301.9 | 166.2 / 178.2 | 20,028 | 1.12GiB | 0.65 | 100% / 0 |
| pool4b（repeat） | 20k | 168.1 | 307.9 | 215.4 / 215.4 | 20,027 | 1.75GiB | 0.73 | 100% / 0 |
| pool16 | 20k | 68.6 | 207.3 | 279.0 / 279.0 | 20,040 | 1.75GiB | 0.74 | 100% / 0 |


说明：

- **goroutine 确定性减半**：server 峰值从 perconn 的 20,022/40,022 降到 pool 的 10,027/20,040（每连接由 readLoop+writeLoop 两条持久协程降为仅 readLoop）。
- **CPU 无明显端到端收益**：活跃 hold 阶段 server CPU 均在 0.65–0.74 核区间（4 核机器 16–18%）；之前单次 pool4 进程累计平均 0.216 核是因为 server 90s 时长中大部分时间 driver 已退出，不能作活跃负载对比。同步/异步广播 O(N) 入队与 20k 次 socket 写 syscall 仍主导成本。
- **RSS 无稳定收益**：pool4 阶段快照较低（0.70 vs 1.05–1.14GiB @10k；1.11–1.12 vs 1.39–1.75GiB @20k），但 pool16 与 perconn repeat 接近，受 GC/堆峰值波动影响，不作为容量结论。
- **扩大 worker 数（pool16）只改善写完成、不改善扇出入队**：更多 worker 并行消费队列后 echo p99 与 driver 广播 p99 明显下降（20k：echo 68.6ms、广播 207.3ms，优于 perconn 141.5–163.6ms / 222.0–261.9ms），但 worker 并发访问 per-client 锁/队列与扇出入队竞争，使 `server_bcast_*`（到入队/Wait 返回）在 20k 退化到 279ms；pool4 相反（扇出 178–215ms 较快，但 4 个 worker 串行完成 20k 次 socket 写导致 driver 端到端 302–308ms）。

### 2.2 池写完成与调度观测（pool 条件）

| 指标 | pool4（20k 阶段） | pool4b（20k 阶段） | pool16（20k 阶段） |
|---|---:|---:|---:|
| `WriterPoolWrites`（进程累计） | 400,167 | 387,390 | 390,570 |
| 平均单次 socket 写耗 | 25.4–26.9µs | 26.5µs | 33.1–38.1µs |
| `writer_write_max_nanos` | 28.6ms | 30.1ms | 43.4ms |
| `writer_wait_max_nanos` | 126.1ms | 149.6ms | 84.7ms |
| `WriterPoolCoalescedWakes` | 0 | 0 | 0 |
| `WriterPoolBatchRequeues` | 0 | 0 | 0 |
| `WriteErrors/WriteTimeouts/OverflowWorkers` | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |

- 该负载下每客户端消息到达间隔（广播 1s、echo 2s 且相位错开）远大于池调度粒度，`CoalescedWakes=0`、`BatchRequeues=0`：**本轮未触发批处理收益，池化收益/代价主要来自“移除每连接 writeLoop + 固定 W 个写执行者”的并发度重构**。
- `task.Wait` 仅表示入队完成；上表 `writer_write_*`/`writer_wait_*` 才是 worker 实际写完成与排队观测。本轮 P2 归档数据早于分位字段落地，当时 loadtest 只导出 avg/max；后续已新增无锁对数近似直方图 `WriterPoolWrite/WaitP50/P95/P99Nanos`（ServerStats 与 loadtest `server_writer_write/wait_p*` 导出），可在 P3/后续复测中直接采集写完成与排队分位（仍不得复用 `server_bcast_*`）。

## 3. 判定与后续

- **硬门禁**：通过——各条件连接/认证 100%、echo/广播 100%（修正广播 drain 后）、connect/auth/callback/broadcast 错误 0、`SpaceBroadcastQueueFull/Failed=0`、`BudgetAnomalies/ForceSettledEntries/ShadowMismatches=0`、关闭后 `Clients=0/Spaces=0`、goroutine/FD 回落到基线（5/7）。
- **原始目标 10k≤20ms / 20k≤100ms**：未通过。pool4 服务端扇出 p99 仍约 67–70ms（10k）/178–215ms（20k）；pool16 端到端最佳仍 110ms（10k）/207ms（20k）。4 核同机 loopback 下 O(N) 唤醒/锁与 O(N) socket 写仍是下界，池化改变的是并发形态而非 syscall 总数。
- **配置语义修正**：`writer_pool_overflow_workers=0` 经 `ApplyDefaults` 归一化为 4，JSON 无法关闭溢出；现已按仓库 `-1` 禁用约定支持 `writer_pool_overflow_workers: -1`（校验范围 `-1`、`0`→默认 4、`1..32`，调度器归一化 `<=0` 为禁用），同步 README/资源契约测试。
- **历史时点待后续（2026-12-27；2026-12-29/31 更新见顶部：目标重定义已完成、旧目标已撤销，pool16 50k/16 组矩阵/本地 30m/1h soak 已 PASS，默认保持 opt-in false；生产网络/独立 driver 仍待外部）**：
  1. 慢消费者端到端矩阵：3/3 隔离用例 + 2/2 压力用例（触发有界溢出/强制关闭）已通过（`writer_pool_slow_consumer_validation_2026-12-27.md`）；完整 5–10% 大慢 echo 矩阵与长稳仍待补（**后续：16 组矩阵 16/16 PASS，5–10% 大消息已评估，模板收紧**）；
  2. P3 50k（pool4）已完成 100→50,000 全档通过并复测 `WriteErrors=0/WriteCloseErrors=0`（`writer_pool_p3_50k_2026-12-27.md`；首轮 `WriterPoolWriteErrors=226` 为历史值，已随 `WriteCloseErrors` 分类复核替换），pool8 10k/20k 已补测（`writer_pool_pool8_measurement_2026-12-27.md`），长稳 soak/pool8/16 50k 待补（**后续：pool16 50k PASS，本地 30m/1h 50k loopback soak PASS**）；
  3. 目标重定义评审（SLO 拆分 / 目标硬件 / 独立 driver 主机 / 写完成 p99 口径）（**已完成：`slo_decision_2026-12-29.md`，原目标撤销**）；
  4. 是否在性能模板启用 pool 及 worker 数取值（4 vs 16 的扇出/写完成权衡）待评审，默认继续关闭（**2026-12-29 定案：保持 `writer_pool_enabled=false`，候选 `workers=4`**）。
