# Writer 池 50k（pool4）30 分钟长稳 soak（2026-12-29）

> **2026-12-29 后续界定**：50k 为 Tier D 容量证据，不设生产延迟承诺；按 N100 50k 参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s），本 soak 的 write max 414.3ms、wait p99 436.2ms、wait max 946.2ms 均在参考阈值内；≤20k 严格 Tier B 阈值不变。**1 小时本地 loopback soak 已由 `writer_pool_soak_50k_1h_2026-12-29.md` 完成（r2 PASS）；生产网络/独立 driver/目标硬件长稳仍未完成。**
>
> 状态：**硬门禁通过（PASS）**。在 `main` `9f67227`（Go 1.27.5）上完成全新构建的 50,000 连接 / 30 分钟 hold / pool4 独立进程本地 loopback soak：driver 单档 `status=pass`，连接/认证 50,000/50,000，echo **100%（45,000,113/45,000,113）**、广播 **100%（90,000,000/90,000,000）**，driver 全部错误（connect/auth_send/auth/echo/parse/bcast/callback）为 **0**；server 50k 稳定段（uptime 36s–1898s，932 个 2s 快照）RSS **1.095–1.330GiB**（平台约 1.329–1.330GiB，整轮峰值 1.330GiB）、heap 0.481–1.005GiB、goroutine 50,022–50,280、FD 50,008–50,009，无持续增长；`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、`WriterPoolWriteTimeouts=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`；收尾 server `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=5`、`fds=7`，driver `goroutines_after=5`、`fds=7`。**本轮仅补齐“30 分钟本地 loopback/pool4 独立进程”证据；不是 1 小时长稳、不是生产网络/目标硬件、不是独立 driver 主机签核。**
>
> 范围边界：1 小时本地 loopback soak 已由 `writer_pool_soak_50k_1h_2026-12-29.md` 完成（r2 PASS），但**生产网络/真实 RTT/TLS 长稳、独立 driver 主机与目标硬件签核、生产长期 shadow 仍未完成**。同机 4 核 loopback 双进程竞争下延迟仅作量级/回归证据，不构成延迟 SLA。

## 1. 环境、命令与证据

- 日期：2026-12-29；机器：Linux x86_64，4 核，15GiB 内存，**15GiB swap**（运行前 `free -h`：used 4.5GiB / available 10GiB，swap used 1.6GiB；结束后 available 11GiB，swap used 2.0GiB），本机 loopback，`ulimit -n=524288`，Go 1.27.5。仅本轮 soak 一个重负载，期间未并发启动其他压测。
- 仓库/提交：`/data/code/git/ws`，`main` `9f672270d11bca4260eb2e500b1c7ad333902ead`（启动时工作树无跟踪改动，未修改 Go 代码/CI/go.mod/现有文档；运行期间工作树出现的 `docs/design/*` 改动来自其他并行代理，不属于本轮）。
- 配置：`example/config.performance.json`（`max_connections=50000`、`send_queue_size=1024`、`max_total_queued_bytes=2147483648`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`shared_payload_single_charge=true`、`stop_notify_mode=async`）；服务端 `-write-model pool -write-workers 4`。
- 构建：`go build -o /tmp/loadtest-soak30 ./scripts/loadtest`；二进制 sha256 `00674496aeb9536fe1e5da35ce9239694efdcd80c30b660e2a12bd9bf8380628`（14,768,706 bytes）。
- 负载：单档 50,000 连接，30m hold，`-send-interval 2s`（每客户端 echo 0.5 次/s，合计 25k echo/s）、`-broadcast-interval 1s`（50k 接收端/s），3 个本地源 IP；启动/结束无残留 `/tmp/loadtest-soak30` 进程（`pgrep -af '^/tmp/loadtest-soak30'` 无输出，端口 18165 已释放；`runner.txt` 中 residual 部分的 `pgrep -af` 匹配到编排 bash 命令行自身，不是 loadtest 进程）。
- 时间线（CST）：server 启动 16:00:50，等待 `SERVER_CONFIG` 后启动 driver（16:00:50），driver 退出 16:32:31（exit 0），server 按 `-server-duration 2100s` 自然退出 16:35:50（exit 0，`duration_ms=2100088`，`stop_reason=duration`）。server-duration 覆盖 driver ramp+settle+hold 全程并多出约 199s 空载后自然结束。

```bash
# 构建
cd /data/code/git/ws && go build -o /tmp/loadtest-soak30 ./scripts/loadtest

# server（2100s 自然结束，duration_ms=2,100,088，exit 0）
/tmp/loadtest-soak30 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18165 -server-duration 2100s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out testdata/bench/writer-pool-soak-50k-30m-2026-12-29-server.json \
  > testdata/bench/writer-pool-soak-50k-30m-2026-12-29-server.txt 2>&1

# driver（30m hold，hold_ms=1,800,005，exit 0）
/tmp/loadtest-soak30 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ \
  -mode ramp -stages 50000 -hold 30m \
  -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out testdata/bench/writer-pool-soak-50k-30m-2026-12-29-driver.json \
  > testdata/bench/writer-pool-soak-50k-30m-2026-12-29-driver.txt 2>&1
```

证据文件（`testdata/bench/`，sha256 清单见 `writer-pool-soak-50k-30m-2026-12-29-sha256.txt`）：

- `writer-pool-soak-50k-30m-2026-12-29-server.json`（`96bea0b9…1a2a9`）
- `writer-pool-soak-50k-30m-2026-12-29-server.txt`（`88b9771a…b9d26`）
- `writer-pool-soak-50k-30m-2026-12-29-driver.json`（`2841ff7a…e4e19`）
- `writer-pool-soak-50k-30m-2026-12-29-driver.txt`（`985f6d75…4690c9`）
- `writer-pool-soak-50k-30m-2026-12-29-runner.txt`（`596b32bb…15a0a`，启动/退出时间、构建 hash、前后 `free -h` 编排日志）

校验命令：`cd /data/code/git/ws && sha256sum -c testdata/bench/writer-pool-soak-50k-30m-2026-12-29-sha256.txt`。

统计口径：driver 延迟为 30 分钟 hold 窗口端到端；server 阶段数据取 `SERVER_SNAPSHOT`（2s 采样，共 1051 条）中 `server_stats.Clients=50000` 的样本（共 932 个，uptime 36s–1898s），early/mid/late 按该窗口三等分（36–654s / 656–1276s / 1278–1898s）；`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不等价于 socket 写完成）；池写完成/排队以 `server_writer_write_*` / `server_writer_wait_*` 为准。

## 2. Driver 结果（50k 单档，30m hold）

| 项目 | 值 |
|---|---|
| connected / auth | 50,000 / 50,000 |
| ramp_ms / auth_ms / hold_ms | 34,022 / 34,022 / 1,800,005 |
| status / reason | **pass** / 空 |
| echo_sent / recv / complete | 45,000,113 / 45,000,113 / **100.00%** |
| echo_errs / parse_errs | **0** / 0 |
| echo p50 / p95 / p99 | 106.741 / 436.047 / **648.786** ms |
| broadcast recv / expected / complete | 90,000,000 / 90,000,000 / **100.00%** |
| broadcast p50 / p95 / p99 | 335.382 / 682.908 / **900.713** ms |
| bcast_attempts / submitted / errors | 0 / 0 / 0（client 侧计数） |
| connect_errors / auth_send_errors / auth_errors | 0 / 0 / 0 |
| callback_errors | **0** |
| goroutine peak / after | 150,006 / 5 |
| heap peak / final | 5,436,193KiB（≈5.184GiB） / 1,160,998KiB（≈1.107GiB） |
| RSS peak / final | 6,790,068KiB（≈6.476GiB） / 6,787,584KiB（≈6.473GiB） |
| FD peak / final | 50,007 / 7 |
| CPU | 1.22 核（平均） |
| close_ms / stop_ms / stop_err / gc_delta | 2,394 / 0 / `<nil>` / 113 |

- 50k 单档 1800 轮广播全部收齐（90,000,000 = 1800×50,000）；echo 100%，无错误。
- driver 关闭后 `clients_total=50000`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`、`server_clients=0`、`server_spaces=0`（client 侧零值，不替代服务端清理证据）。
- 非门禁观测：driver RSS 峰值 6.476GiB、final RSS 仍为 6.473GiB 未回落至 10m r3 的 2.3GiB 水平（heap 已回落至 1.107GiB）；同机 15GiB 内存下 driver 与 server 合计峰值约 7.8GiB，运行期间宿主机 available 最低约 6.3GiB、swap 使用约 2.0GiB，未触发 OOM。该现象记录为观察项，不影响 goroutine/FD 回落与硬门禁。

## 3. 服务端 50k 稳定段资源趋势（early / mid / late）与整轮

| 区段（uptime） | RSS 最小/均值/最大 | heap 最小/均值/最大 | goroutine 最小–最大 | FD | 累计平均 CPU（核） | pending 最小/均值/最大 | overflow 最小/均值/最大 |
|---|---:|---:|---:|---:|---:|---:|---:|
| early 36–654s（310） | 1.095 / 1.310 / 1.329 GiB | 0.484 / 0.723 / 1.005 GiB | 50,026–50,278 | 50,008–50,009 | 0.93–1.52 | 0 / 89.1 / 12,858 | 0 / 0.01 / 1 |
| mid 656–1276s（311） | 1.328 / 1.329 / 1.329 GiB | 0.481 / 0.714 / 0.983 GiB | 50,027–50,278 | 50,008–50,009 | 1.52–1.55 | 0 / 100.25 / 11,786 | 0 / 0 / 0 |
| late 1278–1898s（311） | 1.329 / 1.329 / 1.330 GiB | 0.483 / 0.723 / 0.988 GiB | 50,022–50,280 | 50,008–50,009 | 1.53–1.56 | 0 / 29.11 / 5,870 | 0 / 0.38 / 2 |

- RSS 在爬坡到达 50k 后迅速稳定于 **1.329–1.330GiB 平台**（早/中/晚均值 1.310→1.329→1.329GiB；early min 1.095GiB 为 uptime 36s 刚达 50k 的首个快照），30 分钟内无持续攀升；整轮峰值 **1,394,416KB（≈1.330GiB）**。heap 在 0.481–1.005GiB 随 GC 周期波动，整轮 heap 峰值 **1,058,786KB（≈1.010GiB）**、`heap_after_kb=251,121`。
- 整轮 server 资源：`goroutines_before=7`、峰值 **50,280**、`after=5`；FD 快照峰值 50,009、final `fds=7`；整轮累计平均 CPU **1.39 核**；`gc_delta=232`（`num_gc=232`，约每 9.1s 一次 GC）；`total_alloc_kb=109,335,973`（≈104.3GiB，约 50.8MiB/s 分配 churn）；`stop_ms=0`、`stop_err=<nil>`、`stop_reason=duration`。
- 50k 稳定段 `pending` 峰值 **12,858**（uptime 236s，`global_queued_bytes` 同快照峰值 817,263B），另有 9 个快照 >1000（324s 10,249、1096s 11,786 等），末值 0；爬坡阶段 pending 峰值 23,823（28s）。较 10m r3 的稳定段峰值 627 明显更高，但对应快照 `write_errors=0`、`write_timeouts=0`、无广播丢弃，未触发硬门禁失败。
- `WriterPoolOverflowWorkers` 为快照 gauge：early 634/636s 两次为 1，mid 恒 0，late 自 1522s 起 108 个快照非 0、峰值 2（1522s 至 1638s 附近），1834s 后回落 0，**末值 0**；`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`。按既有口径为软观测，不影响通过但作为长稳观察项保留。
- `WriterPoolSlowWriters`（≥100ms 单次写软信号，非错误）在 18s 为 2、28s 为 4，稳定段 1522s 升 5、1638s 升 6，**终值 6**（低于 r3 的 13）；整轮 `WriterPoolBatchRequeues=0`。
- `StopNotifyDropped` 在 50k 稳定段恒为 0，**仅在关闭窗口出现**：1900s 快照 1,237，1902s 起 **1,322** 并保持到结束（低于 r3 的 4,804）。

代表快照（稳定段每 180s 取样，完整 932 个稳定段快照见 server.json/txt）：

| uptime_ms | RSS (GiB) | heap (GiB) | goroutine | FD | pending | overflow | 累计写次数 | bcast_calls | wait p99 (ms) | server_bcast p99 (ms) | SlowWriters |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 36,000 | 1.095 | 0.779 | 50,036 | 50,008 | 1 | 0 | 1,572,466 | 36 | 503.3 | 1242.7 | 4 |
| 216,016 | 1.311 | 0.514 | 50,272 | 50,008 | 36 | 0 | 15,072,090 | 216 | 503.3 | 623.5 | 4 |
| 396,000 | 1.317 | 0.781 | 50,036 | 50,008 | 0 | 0 | 28,572,465 | 396 | 503.3 | 591.0 | 4 |
| 576,000 | 1.329 | 0.677 | 50,027 | 50,008 | 0 | 0 | 42,072,465 | 576 | 503.3 | 554.1 | 4 |
| 756,000 | 1.329 | 0.765 | 50,031 | 50,008 | 0 | 0 | 55,572,465 | 756 | 503.3 | 532.3 | 4 |
| 936,001 | 1.329 | 0.606 | 50,045 | 50,008 | 0 | 0 | 69,072,473 | 936 | 503.3 | 532.3 | 4 |
| 1,116,003 | 1.329 | 0.600 | 50,036 | 50,008 | 0 | 0 | 82,572,473 | 1116 | 503.3 | 513.5 | 4 |
| 1,296,001 | 1.329 | 0.737 | 50,036 | 50,008 | 0 | 0 | 96,072,473 | 1296 | 503.3 | 522.0 | 4 |
| 1,476,000 | 1.329 | 0.500 | 50,192 | 50,008 | 0 | 0 | 109,572,465 | 1476 | 503.3 | 518.1 | 4 |
| 1,656,001 | 1.329 | 0.493 | 50,069 | 50,008 | 0 | 1 | 123,072,465 | 1656 | 503.3 | 513.5 | 6 |
| 1,836,014 | 1.329 | 0.503 | 50,022 | 50,008 | 0 | 0 | 136,557,563 | 1836 | 436.2 | 511.7 | 6 |

- 写池整轮（`SERVER_FINAL`/server.json）：`WriterPoolWrites=139,709,631`（平均约 29.9µs）、`WriterPoolWriteP50/P95/P99Nanos=11.264/18.432/45.056µs`、`WriterPoolWriteMaxNanos=414.318901ms`（稳定段末 1898s，较 r3 的 221.441ms 增大）；`WriterPoolWaitP50/P95/P99Nanos=150.994944/369.098752/436.207616ms`（早段 50k 刚建立时 wait p50 曾为 184.5ms，mid/late 稳定在 151.0ms）、`WriterPoolWaitMaxNanos=946.200812ms`（与 r3 1,007.284ms 同量级）；`WriterPoolWakes=130,296,442`、`WriterPoolCoalescedWakes=9,464,522`。
- 稳定段 writer 分位：early wait p99 436.2–503.3ms、write p99 45.1–90.1µs；mid/late wait p99 436.2–503.3ms、write p99 恒 45.056µs；`server_writer_write_max_nanos` 在稳定段末达 414.3ms。
- 广播整轮：`broadcast_attempts=2,101`、`broadcast_submitted=2,101`、`broadcast_errors=0`、`SpaceBroadcastCompleted=2,101`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastAuthTimeouts=0`、`SpaceBroadcastBatches=15,192`、`SpaceBroadcastWorkerDrains=17,293`、`SpaceBroadcastQueueWaitMaxNanos=9.395ms`、`SpaceBroadcastFanoutMaxNanos=1.967s`；`server_bcast_p50/p95/p99/max=222.371/357.287/504.480/1,967.452ms`（稳定段 early p99 537.5–1,242.7ms，1.24s 出现在 90–98s 含爬坡尾部；mid p99 513.5–537.5ms；late p99 511.7–522.0ms）。
- 关闭后：`SERVER_FINAL` 与 `server_stats` 终值 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`GlobalQueuedBytes=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastAuthTimeouts=0`；`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`。1900.029s 快照为关闭中（`Clients=20,707`、`fds=20,677`、`rss_kb=1,394,412`），1902.002s 快照 `Clients=0`、`fds=8`、`goroutines=30`、`rss_kb=1,228,620`；期间 `Spaces=1` 保持到停服前采样，最终汇总 `Spaces=0`（与 10m r3 相同的采样时序）。全部 1051 个快照的 `server_writer_write_errors`、`server_writer_write_close_errors`、`server_writer_write_timeouts`、`SpaceBroadcastQueueFull`、`SpaceBroadcastFailed`、`broadcast_errors`、`auth_errors` 均为 0。

## 4. 硬门禁核对

| 门禁 | 结果 | 证据 |
|---|---|---|
| 30 分钟 soak 完成（本地 loopback） | **PASS** | driver `hold_ms=1,800,005`、`status=pass`；server `duration_ms=2,100,088`、`stop_reason=duration`，exit 0；稳定段 932 个 50k 快照覆盖 36–1898s |
| 连接 / 认证 100% | PASS | driver `connected=50000`、`auth_ok=50000`、`auth_errors=0`；server `auth_ok=50000`、`auth_errors=0` |
| echo 100% 完整率 | PASS | 45,000,113/45,000,113（100.00%），`echo_errs=0`、`parse_errs=0` |
| broadcast 100% 完整率 | PASS | 90,000,000/90,000,000（100.00%），`bcast_errors=0` |
| driver/server 全错误为 0 | PASS | driver `connect_errors=auth_send_errors=auth_errors=callback_errors=echo_errs=parse_errs=bcast_errors=0`；server `auth_errors=server_echo_errors=callback_errors=broadcast_errors=0` |
| 写错误/关闭写错误超时/强关/panic 为 0 | PASS | `WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、`WriterPoolWriteTimeouts=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`，全部快照与终值一致 |
| 广播队列满/失败为 0 | PASS | `SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastAuthTimeouts=0`、`SpaceBroadcastCompleted=2101/2101` |
| budget/shadow 异常为 0 | PASS | `BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0` |
| 收尾清理与 goroutine/FD 回落 | PASS | server `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=5`、`fds=7`（峰值 50,280 / 50,009）、`stop_ms=0`、`stop_err=<nil>`；driver `goroutines_after=5`、`fds=7`（峰值 150,006 / 50,007）、`close_ms=2,394` |
| 无残留进程 | PASS | 结束后 `pgrep -af '^/tmp/loadtest-soak30'` 无输出，端口 18165 已释放 |
| 非门禁观测 | 记录 | 稳定段 `pending` 峰值 12,858（236s）、`overflow` gauge late 108 快照非 0 峰值 2（末值 0）、`WriterPoolSlowWriters=6`、`StopNotifyDropped=1,322`（仅关闭窗口）、`WriterPoolBatchRequeues=0`、driver RSS 峰值 6.476GiB 且 final 未回落 |

- **判定**：**硬门禁通过（PASS）**。所有硬门禁项满足；上述非门禁观测项按量级记录，未出现写错误、超时、队列满/失败或清理残留。

## 5. 与 10m soak 证据对照（仅对照量级，不混提交）

| 指标 | 10m r3（`019f8e5`，Go 1.27.5，2026-12-27） | 当前 10m preprod（Go 1.26.12，2026-12-28） | **本轮 30m（`9f67227`，Go 1.27.5，2026-12-29）** |
|---|---:|---:|---:|
| 50k 稳定段 RSS 峰值 | 1.329GiB（区间 1.07–1.327GiB） | 1.314GiB | **1.330GiB（平台 1.329–1.330GiB）** |
| HeapAlloc 峰值 / GC 次数 | 1.01GiB / 91 | 0.995GiB / 95 | **1.010GiB / 232** |
| echo / broadcast 完整率 | 100% / 100% | 100% / 100% | **100% / 100%** |
| echo p50/p95/p99 | 109.992/393.321/586.584ms | 217.446/916.669/1,387.154ms | **106.741/436.047/648.786ms** |
| driver bcast p50/p95/p99 | 303.692/655.649/872.977ms | 416.677/1,099.425/1,647.557ms | **335.382/682.908/900.713ms** |
| writer write p50/p95/p99 / max | 11.264/18.432/45.056µs / 221.441ms | 11.264/18.432/53.248µs / — | **11.264/18.432/45.056µs / 414.319ms** |
| writer wait p50/p95/p99 / max | 109.052/301.990/436.208ms / 1,007.284ms | 109.052/369.099/503.316ms / — | **150.995/369.099/436.208ms / 946.201ms** |
| server bcast p50/p95/p99 / max | 220.918/420.790/544.335ms / 2,523.703ms | 285.265/540.026/757.154ms / 2,402.658ms | **222.371/357.287/504.480ms / 1,967.452ms** |
| `WriterPoolWriteErrors` / `WriteCloseErrors` | 0 / 0 | 0 / 0 | **0 / 0** |
| `WriterPoolSlowWriters` | 13 | 46 | **6** |
| `WriterPoolBatchRequeues` | 3 | 7 | **0** |
| `StopNotifyDropped`（关闭窗口） | 4,804 | 306 | **1,322** |
| 稳定段 pending 峰值 | 627 | —（本次未取） | **12,858** |
| driver RSS 峰值 / 最终 | 4.12GiB / 2.20GiB | 3.66GiB / 3.56GiB | **6.476GiB / 6.473GiB** |

- 与 10m r3（同 Go 1.27.5、同配置与负载模型）相比：echo/广播完整率与错误门禁完全一致；echo p50 持平（106.7 vs 110.0ms），p95/p99 同量级略高（436/649 vs 393/587ms）；driver bcast p50/p99 同量级（335/901 vs 304/873ms）；server RSS 平台与峰值基本持平（1.329–1.330 vs 1.327GiB），heap 峰值持平（1.010 vs 1.01GiB），30 分钟内无持续增长；writer write p50/p95/p99 完全相同，wait p95/p99 完全相同量级；`SlowWriters` 6 低于 r3 的 13，`BatchRequeues=0` 低于 r3 的 3，`StopNotifyDropped=1,322` 低于 r3 的 4,804。`WriterPoolWriteMaxNanos` 由 221ms 增至 414ms（稳定段末），仍远低于超时阈值且 `WriteTimeouts=0`。
- 与当前 10m preprod 证据仅作量级参照（不同 Go 版本/环境，不混提交比较）：两者 RSS/heap/writer 分位与 server_bcast 同量级；preprod 是在高负载争用下延迟整体更高。
- 本轮新增的长稳侧观察：稳定段 pending 峰值 12,858（r3 为 627）、overflow gauge 在 late 108 个快照为 1–2（末值 0）、driver RSS 峰值/终值 6.476GiB（高于 r3 的 4.12GiB/2.20GiB，heap 已回落至 1.107GiB）。均非硬门禁失败项，保留作后续优化/复测参考（建议后续在独立 driver 主机或更大内存环境复核 driver RSS 行为与 pending/overflow gauge 长稳表现）。

## 6. 结论与边界

- **结论**：在 `main` `9f67227`、Go 1.27.5、4 核/15GiB（含 15GiB swap）本机 loopback 上，50k 连接 / 30 分钟 hold / pool4 独立进程 soak **本地硬门禁通过（PASS）**：30 分钟内 echo/广播 100%、全错误 0、写池与广播门禁 0 错误/0 队列满/0 强关/0 panic、server RSS/heap/goroutine/FD 稳定且收尾全部回落到基线，driver/server 自然退出且无残留进程。
- **边界**：本轮仅是 **30 分钟本地 loopback 证据**，补齐“30 分钟长稳未做”的本地证据缺口；**不是 1 小时长稳**，也不是生产网络/真实 RTT/TLS、独立 driver 主机、目标硬件或生产长期 shadow 签核；固定小 payload（默认 64B）、单空间、未覆盖慢消费者强关与 pool8/pool16 长稳。同机 4 核双进程竞争下的吞吐/延迟仅作容量与回归量级证据，**不是 SLA**。
- **仍未完成外部项（明确保留）**：生产网络/目标硬件长稳、独立 driver 主机签核、生产长期 shadow 仍未完成，需另行立项/在目标环境验证。（1 小时本地 loopback soak 已由 `writer_pool_soak_50k_1h_2026-12-29.md` 完成 r2 PASS，不替代生产网络签核。）
