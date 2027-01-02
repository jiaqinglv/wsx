# Writer 池 50k（pool4）10 分钟长稳 soak r3（2026-12-27）

> 状态：**硬门禁通过（PASS）**。在 `019f8e5`（关闭类写错误分类修复：`syscall.EPIPE/ECONNRESET/ECONNABORTED/websocket.ErrCloseSent/io.ErrClosedPipe` 归入 peer-close 关闭类）上完成全新构建的 50,000 连接 / 10 分钟 hold / pool4 独立进程 soak：driver 单档 `status=pass`，echo **100%（15,001,292/15,001,292）**、广播 **100%（30,000,000/30,000,000）**，driver 全部错误 0；server 50k 稳定段 RSS **1.07–1.327GiB**（整轮峰值 **1.327GiB**）、heap 峰值 **1.01GiB**，与 r2（1.10–1.32GiB、峰值 1.32GiB）基本持平且 10 分钟内无持续增长；`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`，**活跃感知写错误=0**（r2 为 11），关闭窗口也不再出现写错误。非门禁观测：`WriterPoolSlowWriters=13`、关闭窗口 `StopNotifyDropped=4,804`、50k 稳定段 `WriterPoolOverflowWorkers` 快照 gauge 曾持续为 1（末值 0）、稳定段 `pending` 峰值 627、driver RSS 峰值 4.12GiB。**本轮为 10 分钟 soak，不是 30 分钟长稳**。
> 决策记录（历史时点 2026-12-27）：用户决策当时**不做 30 分钟长稳测试**；以 10 分钟 soak r3 作为当时本地长稳证据。**2026-12-29 后续**：本地 30 分钟与 1 小时 50k/pool4 loopback soak 已分别完成并 PASS（见 `writer_pool_soak_50k_30m_2026-12-29.md` / `writer_pool_soak_50k_1h_2026-12-29.md`）；本文件 10 分钟证据数值保留，生产网络/独立 driver/目标硬件长稳仍未完成。

## 1. 环境、命令与证据

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存（无 swap），本机 loopback，`ulimit -n=524288`，Go 1.27.5。
- 仓库/提交：`/data/code/git/ws`，HEAD `019f8e5`（工作树干净，未改源码）；全新构建 `/tmp/loadtest-soak-r3`（`go build -o /tmp/loadtest-soak-r3 ./scripts/loadtest`，sha256 `2b627832…b677ba`）。
- 配置：`example/config.performance.json`（`max_connections=50000`、`send_queue_size=1024`、`max_total_queued_bytes=2147483648`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`shared_payload_single_charge=true`、`stop_notify_mode=async`）；服务端 `-write-model pool -write-workers 4`。
- 负载：单档 50,000 连接，10m hold，`-send-interval 2s`（每客户端 echo 0.5 次/s，合计 25k echo/s）、`-broadcast-interval 1s`（50k 接收端/s），3 个本地源 IP；期间未并发运行其他基准/测试，结束后无残留 `/tmp/loadtest-soak-r3` 进程。

```bash
# server（660s 自然结束，duration_ms=660,119）
/tmp/loadtest-soak-r3 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18165 -server-duration 660s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/wp-soak-r3-server.json > /tmp/wp-soak-r3-server.log 2>&1

# driver（10m hold，实际约 10m55s 完成；hold_ms=600,003）
/tmp/loadtest-soak-r3 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ \
  -mode ramp -stages 50000 -hold 10m \
  -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-soak-r3-driver.json > /tmp/wp-soak-r3-driver.log 2>&1
```

证据文件（`testdata/bench/`，sha256）：

- `writer-pool-soak-50k-r3-2026-12-27-pool4-server.json`（`5081e58e…cf2d`）
- `writer-pool-soak-50k-r3-2026-12-27-pool4-server.txt`（`a8f3f7b4…6766`）
- `writer-pool-soak-50k-r3-2026-12-27-pool4-driver.json`（`8c602aa9…036a`）
- `writer-pool-soak-50k-r3-2026-12-27-pool4-driver.txt`（`46dfe3d4…cd64`）

统计口径：driver 延迟为 10 分钟 hold 窗口端到端；server 阶段数据取 `SERVER_SNAPSHOT`（2s 采样）中 `server_stats.Clients=50000` 的样本（共 311 个，uptime 34s–654s），early/mid/late 按该窗口三等分（34–238s / 240–446s / 448–654s）；`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不等价于 socket 写完成）；池写完成/排队以 `server_writer_write_*` / `server_writer_wait_*` 为准。同机 4 核 loopback 双进程竞争，仅作保守容量证据，**不是延迟 SLA**。

## 2. Driver 结果（50k 单档，10m hold）

| 项目 | 值 |
|---|---|
| connected / auth | 50,000 / 50,000 |
| ramp_ms / auth_ms / hold_ms | 30,090 / 30,149 / 600,003 |
| status | pass |
| echo_sent / recv / complete | 15,001,292 / 15,001,292 / **100.00%** |
| echo_errs / parse_errs | **0** / 0 |
| echo p50 / p95 / p99 | 109.992 / 393.321 / **586.584** ms |
| broadcast recv / expected / complete | 30,000,000 / 30,000,000 / **100.00%** |
| broadcast p50 / p95 / p99 | 303.692 / 655.649 / **872.977** ms |
| bcast_attempts / submitted / errors | 0 / 0 / 0（client 侧计数） |
| connect_errors / auth_send_errors / auth_errors | 0 / 0 / 0 |
| callback_errors | **0** |
| goroutine peak / after | 150,006 / 5 |
| heap peak / stage after / final heap | 2,761,404KiB (≈2.63GiB) / 1,426,944KiB / 432,000KiB |
| RSS peak / final | 4,324,428KiB (≈4.12GiB) / 2,310,156KiB |
| FD / CPU | 50,007（final 7） / 1.21 核（平均） |
| close_ms / stop_ms / stop_err / gc_delta | 2,413 / 0 / `<nil>` / 60 |

- 50k 单档 600 轮广播全部收齐（30,000,000 = 600×50,000）；echo 100%，无错误。
- driver 关闭后 `clients_total=50000`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`、`server_clients=0`、`server_spaces=0`；driver RSS 峰值 4.12GiB 与 r2（4.13GiB）基本一致。

## 3. 服务端 50k 稳定段资源趋势（early / mid / late）

| 区段（uptime） | RSS 最小/均值/最大 | heap 最小/均值/最大 | goroutine 最小–最大 | FD | 累计平均 CPU（核） | pending 最小/均值/最大 |
|---|---:|---:|---:|---:|---:|---:|
| early 34–238s | 1.07 / 1.28 / 1.31 GiB | 0.48 / 0.70 / 0.95 GiB | 50,022–50,163 | 50,008–50,009 | 0.82–1.46 | 0 / 3.0 / 82 |
| mid 240–446s | 1.31 / 1.31 / 1.31 GiB | 0.48 / 0.72 / 0.95 GiB | 50,026–50,278 | 50,008–50,009 | 1.46–1.51 | 0 / 1.3 / 25 |
| late 448–654s | 1.31 / 1.32 / 1.33 GiB | 0.49 / 0.72 / 0.98 GiB | 50,022–50,255 | 50,008–50,009 | 1.51–1.53 | 0 / 10.5 / 627 |

- RSS 在 uptime 约 94s 后稳定于 **1.31GiB** 平台（早/中/晚均值 1.28→1.31→1.32GiB），642s 由 1.315GiB 小幅台阶至 1.327GiB，10 分钟内无持续攀升；**整轮峰值 1,391,136KB（≈1.327GiB）**（`server.txt:323` 642s 快照 `rss_kb=1391032`，`SERVER_FINAL` 同峰值），较 r2 峰值 1,389,072KB 高约 2,064KB（+0.15%），与 r2 的 1.10–1.32GiB 区间一致。heap 在 0.48–0.98GiB 区间随 GC 周期性波动。
- 整轮 server 资源：`goroutines_before=7`、峰值 **50,279**、`after=5`；HeapAlloc 峰值 **1,059,333KB（≈1.01GiB）**、`heap_after_kb=336,419`；整轮累计平均 CPU **1.50 核**；**`gc_delta=91`（`num_gc=91`**，约每 7.3s 一次 GC，与 r2 相同）、`total_alloc_kb=38,027,804`（≈36.3GiB，约 57.5MiB/s 分配 churn，与 r2 同量级）；`stop_ms=0`、`stop_err=<nil>`。
- 50k 稳定段 `pending` 峰值 **627**（uptime 476s，`server.txt:240`，同快照 `global_queued_bytes=55,152`，为全轮队列峰值），末值 0；爬坡阶段 pending 峰值仅 3（uptime 24s），50k 到达时 pending 0。r2 的 `pending` 峰值在爬坡期（29,477）而稳定段峰值为 273，本轮分布不同但量级更低。

代表快照（每 60s 取样，完整 331 个快照见 server.json/txt）：

| uptime_ms | RSS (GiB) | heap (GiB) | goroutine | FD | pending | 累计写次数 | bcast_calls |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 34,001 | 1.07 | 0.70 | 50,022 | 50,008 | 0 | 1,290,913 | 34 |
| 154,000 | 1.31 | 0.59 | 50,036 | 50,008 | 1 | 10,278,674 | 154 |
| 274,002 | 1.31 | 0.76 | 50,032 | 50,008 | 0 | 19,278,686 | 274 |
| 394,000 | 1.31 | 0.94 | 50,034 | 50,008 | 3 | 28,278,669 | 394 |
| 514,001 | 1.31 | 0.60 | 50,035 | 50,008 | 2 | 37,278,674 | 514 |
| 634,001 | 1.31 | 0.78 | 50,034 | 50,008 | 0 | 46,278,686 | 634 |
| 654,008 | 1.33 | 0.89 | 50,022 | 50,008 | 0 | 47,292,205 | 654 |

- 写池整轮：`WriterPoolWrites=47,395,494`（平均约 31.0µs）、`WriterPoolWriteP50/P95/P99Nanos=11.264/18.432/45.056µs`、**`WriterPoolWriteMaxNanos=221.441ms`**（较 r2 160.032ms 增大，发生在 654s 稳定段末）、`WriterPoolWaitP50/P95/P99Nanos=109.052/301.990/436.208ms`、**`WriterPoolWaitMaxNanos=1,007.284ms`**（较 r2 880.446ms 增大，50k 稳定段 `wait p99` 峰值 738.198ms 在 38s）、`WriterPoolWakes=45,202,143`、`CoalescedWakes=2,243,757`、`WriterPoolBatchRequeues=3`、`WriterPoolSlowWriters=13`（单次写 ≥100ms 软信号，非错误/非丢包）。
- 广播整轮：`broadcast_attempts=660`、`broadcast_submitted=660`、`broadcast_errors=0`、`SpaceBroadcastCompleted=660`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastBatches=5,224`、`SpaceBroadcastWorkerDrains=5,884`、`SpaceBroadcastAuthTimeouts=0`；`server_bcast_p50/p95/p99/max=220.918/420.790/544.335/2,523.703ms`（50k 稳定段 `server_bcast_p99` 约 527.6–1,362.1ms，后者为 98s 累计样本受爬坡尾部影响）。
- 关闭后：server `ServerStats` 终值 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastAuthTimeouts=0`；`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`。660,001ms 快照在停服前采样仍显示 `Spaces=1`，随后清理归零。driver `clients_total=50,000`、`connect_errors/auth_send_errors/callback_errors=0`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`、`server_clients=0`、`server_spaces=0`。

## 4. 与 r2（`7aedb87`，10m soak）对照

| 指标 | r2（`7aedb87`） | **本轮 r3（`019f8e5`）** |
|---|---:|---:|
| `WriterPoolWriteErrors` / `WriteCloseErrors` | 11 / 0 | **0 / 0** |
| 活跃感知写错误（Errors-CloseErrors） | 11（FAIL） | **0（PASS）** |
| 关闭窗口写错误 | 655–658s 出现 11 次 | **0（关闭全窗口快照均为 0）** |
| 50k 稳定段 RSS（峰值） | 1.10–1.32GiB（1.32GiB） | **1.07–1.327GiB（1.327GiB）** |
| HeapAlloc 峰值 / GC 次数 | 1.01GiB / 91 | **1.01GiB / 91** |
| echo / broadcast 完整率 | 100% / 100% | **100% / 100%** |
| driver echo p50/p95/p99 | 61.231/377.691/596.773ms | **109.992/393.321/586.584ms** |
| driver bcast p50/p95/p99 | 301.793/626.981/883.301ms | **303.692/655.649/872.977ms** |
| writer p50/p95/p99 / max | 11.3/18.4/45.1µs / 160.032ms | **11.264/18.432/45.056µs / 221.441ms** |
| writer wait p50/p95/p99 / max | 125.8/302.0/436.2ms / 880.446ms | **109.052/301.990/436.208ms / 1,007.284ms** |
| `WriterPoolSlowWriters` | 6 | **13** |
| `StopNotifyDropped` | 15,436（关闭窗口） | **4,804（关闭窗口）** |
| 50k 稳定段 `pending` 峰值 | 273（爬坡峰值 29,477） | **627（爬坡峰值 3）** |
| 50k 稳定段 overflow gauge | 0 | **快照 1（342–634s），末值 0** |

- **核心修复验证**：r2 的 11 次关闭窗口写错误（`connection reset by peer`/`broken pipe` 等未归关闭类）在 r3 未再出现，`WriteErrors=0`、`WriteCloseErrors=0`，活跃写错误=0；r2 的 11 次错误发生在 655–658s，而 r3 从 654s（50,000 连接）到 656s（49,892 连接）再到 658s（12,774 连接）、660s（0 连接）的所有快照 `server_writer_write_errors`/`write_close_errors` 均为 0。
- 延迟与吞吐基本同量级；echo p50 上升（109.992ms vs 61.231ms）而 p99 略降，driver/服务端均无错误或丢包。`SlowWriters` 13 与 `WriteMax` 221ms/`WaitMax` 1.007s 同步上升，仍远低于错误/超时阈值（`WriteTimeouts=0`），属软时间片信号。
- 50k 稳定段 overflow worker 快照 gauge 在 342s–634s 连续为 1（含 `server.txt:173/240/319`，均 `pending` 0–627、`write_errors=0`），636s 回落 0；r2 稳定段未出现。按 `writer_pool.go:381-397` 溢出 worker 空闲回收 `50ms` 计时器遇 `s.wake` 会重置，频繁 wake 可延迟其退出；本轮 `OverflowWorkers` 末值仍为 0，且 `DrainTimeouts/ForceClosed/Panics=0`，按硬门禁不影响通过，但作为后续观察项记录。
- `StopNotifyDropped` 仍仅在关闭窗口出现（654s 快照 0，658s 3,758，660s 4,804），较 r2 15,436 下降 69%，关闭清理最终无残留连接/空间。

## 5. 硬门禁核对

| 门禁 | 结果 | 证据 |
|---|---|---|
| 10 分钟 soak 完成（非 30 分钟） | PASS（仅 10m） | `hold_ms=600,003`，server `duration_ms=660,119` 自然结束 |
| echo 100% 完整率 | PASS | 15,001,292/15,001,292（100.00%），`echo_errs=0` |
| broadcast 100% 完整率 | PASS | 30,000,000/30,000,000（100.00%），`bcast_errors=0` |
| 0 connect/auth/callback/echo/parse/bcast 错误 | PASS | driver `connect_errors=auth_send_errors=auth_errors=callback_errors=echo_errs=parse_errs=bcast_errors=0`；server `auth_errors=server_echo_errors=callback_errors=bcast_errors=0` |
| 活跃 writer 错误=0 | **PASS** | `WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0` → 活跃写错误=**0**（`server.txt:391-392`） |
| 写超时/溢出/强制关闭/panic=0 | PASS | `WriterPoolWriteTimeouts=0`、`WriterPoolOverflowWorkers=0`（末值）、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0` |
| 队列满/失败=0 | PASS | `SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`bcast_errors=0`、`SpaceBroadcastCompleted=660/660`、`SpaceBroadcastAuthTimeouts=0` |
| budget/shadow 异常=0 | PASS | `BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0` |
| 关闭清理 | PASS | server `Clients=0/Spaces=0/StopRemainingClients=0/goroutines_after=5/fds=7/stop_ms=0/stop_err=<nil>`；driver `clients_total=50000/goroutines_after=5/fds=7` |
| 非门禁观测 | 异常记录 | `WriterPoolSlowWriters=13`、`StopNotifyDropped=4,804`（关闭窗口）、稳定段 `pending` 峰值 627、稳定段 overflow gauge 快照 1、driver RSS 峰值 4.12GiB |

- **判定**：**硬门禁通过（PASS）**。`WriteErrors - WriteCloseErrors = 0`，关闭窗口 0 写错误；echo/广播 100%、无连接/认证/回调/解析/广播错误、无写超时/强关/panic、队列满/失败 0、budget/shadow 0、关闭清理通过。
- 需保留的口径：上述为 **10 分钟 soak**；用户决策（历史时点 2026-12-27）**不做 30 分钟长稳测试**；以 10 分钟 soak r3 作为当时本地长稳证据（**2026-12-29 后续：本地 30m/1h 50k loopback soak 已 PASS，生产网络/独立 driver 长稳仍未完成**）。本轮未覆盖真实网络 RTT/TLS、慢消费者强关或 pool8/pool16 长稳。同机 4 核 loopback 双进程场景下的吞吐/延迟仅作容量与回归证据，**不是 SLA**。
