# Writer 池 50k（pool4）10 分钟长稳 soak r2（2026-12-27）

> 状态：**硬门禁未通过（关闭窗口 11 次写入错误被计为活跃错误：`WriterPoolWriteErrors=11`、`WriterPoolWriteCloseErrors=0`，活跃写错误=11）；但 10 分钟完整率/错误/清理与内存目标均显著改善**。在 `7aedb87`（writer 池分片调度 + `OutboxQueue` 惰性内存优化 + loadtest 广播收敛修复）上完成 50,000 连接 / 10 分钟 hold / pool4 独立进程 soak：driver 单档 `status=pass`，echo **100%（14,996,500/14,996,500）**、广播 **100%（30,000,000/30,000,000）**、driver 全部错误 0；server 50k 稳定段 RSS 稳定在 **1.10–1.32GiB**（整轮峰值 1.32GiB），heap 峰值 **1.01GiB**，与上次 OOM run 的 5.34→7.94GiB / heap 7.84GiB 相比基线下降约 4.0GiB 且 10 分钟内无持续增长；但 **11 次写错误全部发生在 655–658s 关闭窗口**，被现有 `WriteCloseErrors` 分类计为活跃错误（见 §6 精确 `file:line` 证据），按“活跃 writer 错误=0”硬门禁判定不通过。另观测 `WriterPoolSlowWriters=6`、`StopNotifyDropped=15,436`（关闭窗口）、爬坡期 `pending` 峰值 29,477（50k 稳定段峰值 273、末值 0）。

## 1. 环境、命令与证据

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存（无 swap，启动前可用约 10GiB），本机 loopback，`ulimit -n=524288`，`net.ipv4.ip_local_port_range=32768 60999`，Go 1.27.5。
- 仓库/提交：`/data/code/git/ws`，HEAD `7aedb87`（工作树干净，未改源码）。
- 配置：`example/config.performance.json`（`max_connections=50000`、`send_queue_size=1024`、`max_total_queued_bytes=2147483648`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`shared_payload_single_charge=true`、`stop_notify_mode=async`）；服务端 `-write-model pool -write-workers 4`。
- 负载：单档 50,000 连接，10m hold，`-send-interval 2s`（每客户端 echo 0.5 次/s，合计 25k echo/s）、`-broadcast-interval 1s`（50k 接收端/s），3 个本地源 IP；期间未并发运行其他基准/测试，结束后无残留 `loadtest-final3` 进程。二进制 `/tmp/loadtest-final3`（`go build -o /tmp/loadtest-final3 ./scripts/loadtest`，sha256 `e9e64050…ece5`）。

```bash
# server（后台启动；660s 自然结束）
/tmp/loadtest-final3 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18164 -server-duration 660s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/wp-soak-r2-server.json > /tmp/wp-soak-r2-server.log 2>&1

# driver（后台启动；10m hold，实际 10m52s 完成）
/tmp/loadtest-final3 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18164/ \
  -mode ramp -stages 50000 -hold 10m \
  -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-soak-r2-driver.json > /tmp/wp-soak-r2-driver.log 2>&1
```

证据文件（`testdata/bench/`，sha256 前缀）：

- `writer-pool-soak-50k-r2-2026-12-27-pool4-server.json`（`fb156872…944b`）
- `writer-pool-soak-50k-r2-2026-12-27-pool4-server.txt`（`592b5faf…b1f9`）
- `writer-pool-soak-50k-r2-2026-12-27-pool4-driver.json`（`3ad93a32…57ee`）
- `writer-pool-soak-50k-r2-2026-12-27-pool4-driver.txt`（`e6a72737…dccf`）

统计口径：driver 延迟为 10 分钟 hold 窗口端到端；server 阶段数据取 `SERVER_SNAPSHOT`（2s 采样）中 `server_stats.Clients=50000` 的样本（共 311 个，uptime 34s–654s），early/mid/late 按该窗口三等分（34–240s / 242–446s / 448–654s）；`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不等价于 socket 写完成）；池写完成/排队以 `server_writer_write_*` / `server_writer_wait_*` 为准。同机 4 核 loopback 双进程竞争，仅作保守容量证据，**不是延迟 SLA**。

## 2. Driver 结果（50k 单档，10m hold）

| 项目 | 值 |
|---|---|
| connected / auth | 50,000 / 50,000 |
| ramp_ms / auth_ms / hold_ms | 28,296 / 28,641 / 600,000 |
| status | pass |
| echo_sent / recv / complete | 14,996,500 / 14,996,500 / **100.00%** |
| echo_errs / parse_errs | **0** / 0 |
| echo p50 / p95 / p99 | 61.231 / 377.691 / **596.773** ms |
| broadcast recv / expected / complete | 30,000,000 / 30,000,000 / **100.00%** |
| broadcast p50 / p95 / p99 | 301.793 / 626.981 / **883.301** ms |
| bcast_attempts / submitted / errors | 0 / 0 / 0（client 侧计数） |
| connect_errors / auth_send_errors / auth_errors | 0 / 0 / 0 |
| callback_errors | **0** |
| goroutine peak / after | 150,006 / 5 |
| heap peak / stage after / final heap | 2,783,287KiB (≈2.65GiB) / 1,393,935KiB / 432,089KiB |
| RSS peak / final | 4,332,944KiB (≈4.13GiB) / 2,315,920KiB |
| FD / CPU | 50,007（final 7） / 1.21 核（平均） |
| close_ms / stop_ms / stop_err | 2,729 / 0 / `<nil>` |

- 50k 单档 600 轮广播全部收齐（30,000,000 = 600×50,000）；echo 100%，无错误。
- driver 关闭后 `clients_total=50000`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`、`server_clients=0`、`server_spaces=0`。driver RSS 峰值（4.13GiB）高于上次 OOM run 记录的 2.26GiB（长 hold 与广播收件环/统计累积，非本轮门禁项，需与 server 合计约 5.45GiB，仍在宿主可用内存内）。

## 3. 服务端 50k 稳定段资源趋势（early / mid / late）

| 区段（uptime） | RSS 最小/均值/最大 | heap 最小/均值/最大 | goroutine 最小–最大 | FD | 累计平均 CPU（核） | pending 最小/均值/最大 |
|---|---:|---:|---:|---:|---:|---:|
| early 34–240s | 1.10 / 1.28 / 1.31 GiB | 0.48 / 0.70 / 0.94 GiB | 50,028–50,278 | 50,008 | 1.0–1.3 | 0 / 8.9 / 273 |
| mid 242–446s | 1.31 / 1.31 / 1.31 GiB | 0.48 / 0.73 / 0.98 GiB | 50,028–50,268 | 50,008 | 1.0–2.0 | 0 / 4.4 / 164 |
| late 448–654s | 1.31 / 1.32 / 1.32 GiB | 0.48 / 0.72 / 0.95 GiB | 50,022–50,278 | 50,008 | 2.0–1.5 | 0 / 2.2 / 84 |

- RSS 在 uptime 约 94s 后稳定于 **1.31–1.32GiB** 平台（早/中/晚均值 1.28→1.31→1.32GiB，10 分钟内无持续攀升）；heap 在 0.48–0.98GiB 区间随 GC 周期性波动；goroutine 稳定 ~50.0k、FD 恒 50,008，无泄漏迹象。
- 整轮 server 资源：`goroutines_before=7`、峰值 **50,278**、`after=5`；RSS 峰值 **1,389,072KB（≈1.32GiB）**、HeapAlloc 峰值 **1,056,530KB（≈1.01GiB）**、`heap_after_kb=365,573`；FD 收尾 7；整轮累计平均 CPU **1.50 核**；`gc_delta=91`（`num_gc=91`，约每 7.3s 一次 GC）、`total_alloc_kb=37,978,215`（≈36.2GiB，约 57.5MiB/s 分配 churn）；`stop_ms=0`、`stop_err=<nil>`。

代表快照（每 60s 取样，完整 331 个快照见 server.json/txt）：

| uptime_ms | RSS (GiB) | heap (GiB) | goroutine | FD | pending | 累计写次数 | bcast_calls |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 34,000 | 1.10 | 0.57 | 50,028 | 50,008 | 0 | 1,291,161 | 34 |
| 154,000 | 1.31 | 0.82 | 50,029 | 50,008 | 0 | 10,291,157 | 154 |
| 274,000 | 1.31 | 0.48 | 50,111 | 50,008 | 0 | 19,291,139 | 274 |
| 394,001 | 1.31 | 0.93 | 50,041 | 50,008 | 1 | 28,291,152 | 394 |
| 514,000 | 1.32 | 0.60 | 50,036 | 50,008 | 0 | 37,291,139 | 514 |
| 634,000 | 1.32 | 0.76 | 50,022 | 50,008 | 0 | 46,273,268 | 634 |
| 654,005 | 1.32 | 0.86 | 50,022 | 50,008 | 0 | 47,273,268 | 654 |

- 50k 稳定段 `pending` 峰值 273（early）、末值 0；`global_queued_bytes` 全轮峰值仅 19,800B。爬坡阶段有短暂突发：uptime 22,073（`Clients=46,523`）pending=18,467 且快照 `overflow_workers=2`；uptime 32,017（`Clients=49,861`）pending 峰值 29,477（该快照 overflow=0）；到 34s 达 50k 时 pending 已回落 0，整轮 `WriterPoolOverflowWorkers` 末值 0、`DrainTimeouts/ForceClosed=0`。
- 写池整轮：`WriterPoolWrites=47,322,243`（平均约 27.95µs）、`WriterPoolWriteP50/P95/P99Nanos=11.3/18.4/45.1µs`、`WriterPoolWriteMaxNanos=160.032ms`、`WriterPoolWaitP50/P95/P99Nanos=125.8/302.0/436.2ms`、`WriterPoolWaitMaxNanos=880.446ms`、`WriterPoolWakes=45,259,369`、`CoalescedWakes=2,113,136`、`WriterPoolBatchRequeues=0`；50k 快照中 `wait p99` 峰值 603.98ms（early ramp 尾）、`write max` 峰值 160.03ms。
- 广播整轮：`broadcast_attempts=660`、`broadcast_submitted=660`、`broadcast_errors=0`、`SpaceBroadcastCompleted=660`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastBatches=5,208`、`SpaceBroadcastWorkerDrains=5,868`、`SpaceBroadcastAuthTimeouts=0`；`server_bcast_p50/p95/p99/max=205.391/362.784/694.732/2,050.839ms`（除 uptime 34s 累计样本受爬坡影响达 1,171.5ms 外，50k 稳定段 `server_bcast_p99` 约 615–731ms）。
- 关闭后：server `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`；driver `clients_total=50,000`、`connect_errors/auth_send_errors/callback_errors=0`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`、`server_clients=0`、`server_spaces=0`。

## 4. 与上次 50k OOM run（`2f0e46d`，30m 尝试）对照

上次结果摘自 `docs/performance/writer_pool_soak_50k_2026-12-27.md`（不同提交、30m 目标但约 114s 被 OOM 杀死，不同运行时长；仅作内存/基线对照）。

| 指标 | 上次 OOM run（50k 窗口 36–114s） | **本轮 soak r2（50k 窗口 34–654s）** |
|---|---:|---:|
| 50k 早期 RSS | 5.34→6.75GiB（均值 6.05） | **1.10→1.31GiB（均值 1.28）** |
| 50k 中期/晚期 RSS | 6.86–7.05 / 7.05–7.58GiB | **1.31 / 1.31–1.32GiB** |
| 整轮 RSS 峰值 | 7.94GiB（OOM 前） | **1.32GiB** |
| HeapAlloc/Heap 峰值 | 7.84GiB（OOM 前） | **1.01GiB** |
| GC 后 live heap 基线 | 5.04GiB（uptime 66s） | **0.48–0.98GiB 波动（无持续增长）** |
| server goroutine / FD | ~50.0k–50.2k / 50,008 | 50,022–50,278 / 50,008 |
| 完整率 | echo 97.14% / 广播 99.996% | **echo 100% / 广播 100%** |
| 运行结果 | 约 114s 被 OOM SIGKILL，未完成 | **完整 10m hold，660s 自然结束，无 OOM** |

- **内存优化效果**：`OutboxQueue` 惰性内存优化移除了每连接预分配队列带来的约 4.2GiB 常驻基线（50k×1024 槽）；本轮 50k 早期 RSS 基线较上次下降约 **4.0GiB**（5.34→1.10/1.31GiB），整轮峰值 1.32GiB 远低于宿主可用内存，10 分钟内 RSS 平台稳定、GC 91 次正常工作，**上次的 OOM 根因已被消除**。分配 churn 仍约 57.5MiB/s（与上次约 58MiB/s 同量级），但 live heap 与 GC 目标已降到安全范围，不再在 GC 兑现前被 OOM。
- **仍存在异常**：关闭窗口 11 次写错误（§6）、`WriterPoolSlowWriters=6`、关闭窗口 `StopNotifyDropped=15,436`；爬坡期 pending 峰值 29,477（稳定段峰值 273，最终 0）；driver RSS 峰值 4.13GiB 高于上次 2.26GiB。

## 5. 硬门禁核对

| 门禁 | 结果 | 证据 |
|---|---|---|
| 10 分钟 soak 完成（非 30 分钟） | PASS（仅 10m） | hold_ms=600,000，server duration_ms=660,134 自然结束 |
| echo 100% 完整率 | PASS | 14,996,500/14,996,500（100.00%），echo_errs=0 |
| broadcast 100% 完整率 | PASS | 30,000,000/30,000,000（100.00%），bcast_errors=0 |
| 0 connect/auth/callback/parse 错误 | PASS | connect_errors=auth_send_errors=auth_errors=callback_errors=parse_errs=0 |
| 活跃 writer 错误=0 | **FAIL** | `WriterPoolWriteErrors=11`、`WriterPoolWriteCloseErrors=0` → 活跃写错误=**11**（发生在 655–658s 关闭窗口） |
| 写超时/溢出/强制关闭/panic=0 | PASS | WriteTimeouts=OverflowWorkers(末值)=DrainTimeouts=ForceClosed=Panics=0（爬坡快照 overflow 峰值 2，已回落 0） |
| 队列满/失败=0 | PASS | SpaceBroadcastQueueFull=0、SpaceBroadcastFailed=0、broadcast_errors=0、SpaceBroadcastCompleted=660/660 |
| budget/shadow 异常=0 | PASS | BudgetAnomalies=0、ForceSettledEntries=0、HeartbeatShadowMismatches=0、SpaceManagerShadowMismatches=0 |
| 关闭清理 | PASS | server `Clients=0/Spaces=0/goroutines_after=5/fds=7/stop_ms=0/stop_err=<nil>`；driver `clients_total=50000/goroutines_after=5/fds=7` |
| 非门禁观测 | 异常记录 | `WriterPoolSlowWriters=6`、`StopNotifyDropped=15,436`（关闭窗口）、爬坡 pending 29,477、driver RSS 峰值 4.13GiB |

- **判定**：**未通过硬门禁（FAIL）**。核心原因是活跃感知写错误=11（`WriteErrors - WriteCloseErrors = 11 - 0`），违反“活跃 writer 错误=0”；不得因完整率 100%、清理通过或内存大幅改善而忽略。若沿用严格的 `SlowWriters=0` 通过项口径，`SlowWriters=6` 亦不满足，但 `SlowWriters` 是单次写 ≥100ms 的软时间片信号（非错误/非丢包）。

## 6. 异常与缺陷证据（关闭窗口写错误分类）

- **证据**：`testdata/bench/writer-pool-soak-50k-r2-2026-12-27-pool4-server.txt:330`（`SERVER_SNAPSHOT ... uptime_ms=656003 ... server_clients=22076 ... server_writer_write_errors=11 ... server_writer_write_close_errors=0 ... server_writer_write_timeouts=0`）；同文件 `:329`（uptime 654005，clients=50000，write_errors=0）与 `:331`（uptime 658001，clients=0，write_errors=11）；`server.json` `server.snapshots[327]` 同值；`SERVER_FINAL` 为 `server_writer_write_errors=11, server_writer_write_close_errors=0`。50k 活跃稳定段（34–654s）所有快照 write_errors 均为 0，11 次错误全部在 driver 关闭、连接数从 50,000 降到 22,076 的 2s 采样窗口内出现。
- **代码路径**：`writer_pool.go:543-555` `recordWriteErrorWithClose` 始终累加 `writeErrors`，仅当 `closing=true` 且非超时才计入 `writeCloseErrors`；`client.go:2274-2277` 计算 `closing := closingBeforeWrite || (c.writerPoolClosingForError() && isWriterPoolPeerCloseError(err))`，而 `writer_pool.go:531-538` `isWriterPoolPeerCloseError` 仅识别 `net.ErrClosed` / `io.EOF`；`writer_pool.go:998-1006` `writerPoolClosingForError` 依赖 `poolClosed/asyncCloseStarted/connForceClosed` 或 `CLOSEING/CLOSED` 状态。
- **合理推断（需修复/复测确认）**：客户端同时关闭时，在途写可能先收到 `connection reset by peer` / `broken pipe` 等非 `net.ErrClosed/io.EOF` 错误，且此时服务端连接尚未标记关闭窗口，故 `closing=false` 被计为活跃错误；这与 0 超时、0 关闭类错误、driver 侧回调/完整率均 0、错误仅成簇出现在关闭窗口一致。**未改源码**，原始证据保留；建议后续将写期间关闭竞态的常见对端关闭错误（EPIPE/ECONNRESET）纳入关闭类判定或明确关闭窗口边界，并在 30 分钟 soak 复测确认活跃写错误=0。
- 其他局限与观测：本轮为 **10 分钟 soak，不是 30 分钟长稳**，不能替代 30m 目标；同机 4 核 loopback、单次运行、ws 非 TLS、固定小 payload、driver+server 双进程竞争；端到端延迟非 SLA；未覆盖真实网络 RTT/TLS、慢消费者强关或 pool8/pool16 长稳。
