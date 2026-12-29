# Writer 池 P3 50k（pool4）容量实测（2026-12-27）

> 状态：**通过（50k 容量/功能硬门禁通过，含关闭类写错误分类复核）**。在 `18d3db2`（ServerStats 新增 `WriterPoolWriteCloseErrors`、loadtest 导出 `server_writer_write_close_errors` 及审计修复）上完成一次独立进程 100→50,000 爬坡复测：**全部 10 档 `status=pass`**，连接/认证 100%、echo 100%、广播完整率 100%（50k：echo 201,083/201,083、广播 400,000/400,000），`connect_errors/auth_send_errors/callback_errors/auth_errors/echo_errs/parse_errs/bcast_errors=0`，`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`。50k 档 driver echo p50/p95/p99 = **82.312 / 349.874 / 680.405ms**，广播 p50/p95/p99 = **412.378 / 876.979 / 947.163ms**；server 50k 档快照峰值 RSS **5.50GiB**（整轮峰值 5.58GiB）、goroutine **50,155**（整轮峰值 50,278）、FD **50,008**、累计平均 CPU **0.77 核**；server `server_bcast_p99=543.4ms`、pool 写完成 p50/p95/p99 = **11.3 / 26.6 / 73.7µs**、等待 p50/p95/p99 = **109.1 / 369.1 / 436.2ms**，`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`（活跃写错误=0，所有 `SERVER_SNAPSHOT` 均为 0）、`WriteTimeouts=OverflowWorkers=DrainTimeouts=ForceClosed=Panics=SlowWriters=PendingClients=0`。`StopNotifyDropped=173`（仅 driver 关闭收尾 118–120s 窗口出现，档位内为 0）。**50k 结果仅为容量证据，不是延迟 SLA**。
>
> **2026-12-29 后续状态更新（追加，不覆盖 2026-12-27 原始记录）**：pool8 50k r2 与 pool16 50k 容量已补齐（pool8 50k r2 通过见 [`writer_pool_pool8_measurement_2026-12-27.md`](writer_pool_pool8_measurement_2026-12-27.md) §5.6；pool16 50k 容量 PASS 见 [`writer_pool_pool16_50k_2026-12-29.md`](writer_pool_pool16_50k_2026-12-29.md)，其 Tier B wait/write max 仍超阈值）；慢消费者完整 `0/1/5/10% × workers 1/4/8/16` 矩阵 **16/16 PASS**（[`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md)，10k/5s/64B 本地 loopback）；writer 池仍保持 `writer_pool_enabled=false` opt-in 与候选 `workers=4`。**仍待评估/外部项**：5–10% 大消息慢消费者边界、独立 driver 主机/真实网络/目标硬件复核、生产 long soak/正式评审。下方 §4 “pool8/16 50k 尚未采样”为 2026-12-27 时点表述。

## 1. 环境与口径

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存，本机 loopback，Go 1.27.5。
- 提交：`18d3db2`（工作树干净）。配置：`example/config.performance.json`（`max_connections=50000`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`max_concurrent_on_connect=1024`、`auth_timeout_seconds=10`、`stop_notify_mode=async`），服务端以 `-write-model pool -write-workers 4` 覆盖 writer 模型。
- 变更说明（相对首轮通过时的 `cf61581`）：
  1. 池模式区分关闭类写错误：客户端已关闭/关闭中时的非超时 socket 写错误计入 `WriterPoolWriteCloseErrors`，`WriterPoolWriteErrors` 仍为总数，**活跃写错误 = `WriteErrors - WriteCloseErrors`**，超时永不计入关闭类；loadtest 导出 `server_writer_write_errors` / `server_writer_write_close_errors`；
  2. loadtest 审计修复：广播接收窗口冻结与 cutoff clamp、环形容量校验、负载比例 <1 校验、drain、payload 标记等（本轮 driver 全部阶段 100% 完整率，无解析/广播错误）；
  3. 本轮 server `-server-duration` 由 300s 调整为 240s（driver 115s 完成，留足收尾与报告时间）。
- 负载：`scripts/loadtest` 独立 server 与 driver 进程，driver `-mode ramp -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000`（与既有 50k 专项口径一致）。本轮为单次运行，期间未并发执行其他基准或 CPU 负载。
- 资源限额：`ulimit -n=524288`；`net.ipv4.ip_local_port_range=32768 60999`，使用 3 个源 IP 规避单源端口耗尽。
- 统计口径：driver 延迟为每档 hold 窗口端到端（echo/broadcast p50/p95/p99）；server 阶段数据取该档 `server_clients=目标值` 的 `SERVER_SNAPSHOT` 峰值（2s 采样，CPU 为启动至快照的累计平均核数）；`server_bcast_*` 为同步/异步广播提交到入队/`task.Wait` 返回（不等价于 socket 写完成），池写完成以 `server_writer_write_*` / `server_writer_wait_*` 为准。同机 4 核 loopback 双 Go 进程竞争，仅作保守上界。

### 1.1 运行命令

```bash
# 构建
cd /data/code/git/ws && go build -o /tmp/loadtest-final ./scripts/loadtest

# server（独立进程，运行完整 240s 等待自然结束并落盘）
/tmp/loadtest-final -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18120 -server-duration 240s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/wp-p3r2-server.json > /tmp/wp-p3r2-server.log 2>&1

# driver（前台执行，115s 完成）
/tmp/loadtest-final -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18120/ \
  -mode ramp -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-p3r2-driver.json > /tmp/wp-p3r2-driver.log 2>&1
```

## 2. 证据文件与历史尝试

`testdata/bench/`：

- 本轮主归档（通过，`18d3db2`）：`writer-pool-p3-50k-2026-12-27-pool4-{server,driver}.{json,txt}`（sha256：server json `03b48e95…4890` / server txt `ba991481…0edb` / driver json `cc0c2427…5c6a` / driver txt `bab72b1f…eb5c`）
- 历史失败原始证据保留：`writer-pool-p3-50k-2026-12-27-pool4-attempt{1,2,3,4}-{server,driver}.{json,txt}`

> 说明：`cf61581` 上的首轮通过归档已被本轮复测覆盖（主文件名不变）。首轮关键旧值仅作历史对照并已替换：`WriteErrors=226`（当时尚未细分关闭类）、`StopNotifyDropped=885`、50k echo p99 413.655ms、广播 p99 921.718ms、server 整轮 RSS 峰值 4.61GiB；本轮在同一口径下复测得到 `WriteErrors=0/WriteCloseErrors=0`，其余数值以第 3 节为准。

旧 4 次尝试（`cf61581` 修复前）均在 50k 前失败，摘要如下：

| 尝试 | 通过档位 | 失败档位 | 失败现象 | 根因（已由 `cf61581` 修复） |
|---:|---|---:|---|---|
| attempt1 | 100–5,000 | 10,000 | `aborted reason=connect_or_auth` | `auth_ok=9958/10000`，`callback_errors=42`；`OnAuth` 复用 `max_concurrent_on_connect=256` 非阻塞拒绝 |
| attempt2 | 100–20,000 | 30,000 | `aborted reason=connect_or_auth` | `auth_ok=29998/30000`，`callback_errors=2`；同上 |
| attempt3 | 100–20,000 | 30,000 | `fail reason=broadcast_completeness` | 广播 93.39%（252,165/270,000），服务端队列满/失败/写错误均 0；旧 loadtest 广播窗口复位竞态 |
| attempt4 | 100–10,000 | 20,000 | `aborted reason=connect_or_auth` | `auth_ok=19991/20000`，`callback_errors=9`；同准入上限 |

## 3. 本轮 50k（pool4，`18d3db2`）实测数据

### 3.1 各档位 driver 结果

| 档位 | 连接/认证 | ramp_ms | echo 完整率 | echo p50/p95/p99 (ms) | 广播完整率 | 广播 p50/p95/p99 (ms) | driver goroutine 峰值 | driver RSS 峰值 | driver FD | 状态 |
|---:|---|---:|---:|---|---:|---|---:|---:|---:|---|
| 100 | 100/100 | 44 | 100% (401/401) | 0.680 / 0.831 / 2.000 | 100% (800/800) | 2.508 / 5.431 / 5.589 | 306 | 21.6MiB | 107 | pass |
| 300 | 300/300 | 77 | 100% (1,200/1,200) | 0.456 / 0.695 / 0.853 | 100% (2,100/2,100) | 5.355 / 6.575 / 9.946 | 906 | 32.3MiB | 307 | pass |
| 1,000 | 1,000/1,000 | 143 | 100% (4,000/4,000) | 0.278 / 0.429 / 1.522 | 100% (7,000/7,000) | 11.499 / 15.609 / 16.399 | 3,006 | 59.3MiB | 1,007 | pass |
| 2,000 | 2,000/2,000 | 177 | 100% (8,000/8,000) | 0.263 / 0.428 / 11.805 | 100% (14,000/14,000) | 18.795 / 38.502 / 45.823 | 6,006 | 98.6MiB | 2,007 | pass |
| 5,000 | 5,000/5,000 | 448 | 100% (20,007/20,007) | 0.319 / 7.315 / 36.342 | 100% (40,000/40,000) | 43.040 / 67.609 / 69.669 | 15,006 | 218.5MiB | 5,007 | pass |
| 10,000 | 10,000/10,000 | 642 | 100% (40,004/40,004) | 0.321 / 30.768 / 55.479 | 100% (80,000/80,000) | 77.636 / 129.370 / 138.308 | 30,006 | 380.0MiB | 10,007 | pass |
| 20,000 | 20,000/20,000 | 1,292 | 100% (80,344/80,344) | 0.311 / 71.568 / 106.987 | 100% (160,000/160,000) | 121.724 / 196.880 / 228.541 | 60,006 | 829.4MiB | 20,007 | pass |
| 30,000 | 30,000/30,000 | 1,611 | 100% (123,069/123,069) | 0.647 / 138.755 / 192.809 | 100% (240,000/240,000) | 179.688 / 301.176 / 377.955 | 90,006 | 1,218.7MiB | 30,007 | pass |
| 40,000 | 40,000/40,000 | 1,759 | 100% (160,324/160,324) | 21.666 / 274.112 / 519.386 | 100% (320,000/320,000) | 267.948 / 557.258 / 806.194 | 120,006 | 1,496.9MiB | 40,007 | pass |
| 50,000 | 50,000/50,000 | 23,530 | 100% (201,083/201,083) | 82.312 / 349.874 / 680.405 | 100% (400,000/400,000) | 412.378 / 876.979 / 947.163 | 150,006 | 1,999.3MiB | 50,007 | pass |

每档 `ramp_errors=0`、`auth_errors=0`、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`；40k→50k 爬坡仍明显变慢（`ramp_ms=23,530`、`auth_ms=23,540`）但全部认证成功。driver 收尾：`clients_total=50000`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=2315`、`stop_ms=0`、`stop_err=<nil>`、`goroutines_base=5`、`goroutines_after=5`、`fds=7`、`server_clients=0`、`server_spaces=0`。

### 3.2 服务端快照峰值（按 `server_clients=目标值` 采样峰值）

| 档位 | server RSS 峰值 | server goroutine 峰值 | server FD | server 累计平均 CPU（核） | `server_bcast_p99` | 写耗 p50/p95/p99（µs） | 写耗 max | 等待 p50/p95/p99（ms） | 等待 max | 队列满 / 失败 | overflow / pending（末值） |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0.03GiB | 123 | 108 | 0.03 | 4.5ms | 36.9 / 106.5 / 147.5 | 3.0ms | 0.4 / 1.4 / 2.4 | 3.0ms | 0 / 0 | 0 / 0 |
| 300 | 0.05GiB | 323 | 308 | 0.05 | 4.9ms | 36.9 / 90.1 / 122.9 | 3.0ms | 0.6 / 2.9 / 3.4 | 5.6ms | 0 / 0 | 0 / 0 |
| 1,000 | 0.13GiB | 1,023 | 1,008 | 0.09 | 11.0ms | 30.7 / 90.1 / 106.5 | 10.5ms | 1.4 / 6.8 / 7.9 | 11.3ms | 0 / 0 | 0 / 0 |
| 2,000 | 0.23GiB | 2,024 | 2,008 | 0.13 | 20.4ms | 22.5 / 73.7 / 106.5 | 10.5ms | 2.9 / 13.6 / 18.9 | 20.6ms | 0 / 0 | 0 / 0 |
| 5,000 | 0.53GiB | 5,026 | 5,008 | 0.21 | 33.6ms | 22.5 / 61.4 / 106.5 | 13.4ms | 4.7 / 37.7 / 46.1 | 49.8ms | 0 / 0 | 0 / 0 |
| 10,000 | 1.06GiB | 10,026 | 10,008 | 0.31 | 72.9ms | 22.5 / 53.2 / 90.1 | 19.2ms | 11.5 / 46.1 / 54.5 | 74.9ms | 0 / 0 | 0 / 0 |
| 20,000 | 2.11GiB | 20,026 | 20,008 | 0.42 | 252.9ms | 15.4 / 45.1 / 90.1 | 19.2ms | 23.1 / 92.3 / 109.1 | 145.9ms | 0 / 0 | 0 / 0 |
| 30,000 | 3.10GiB | 30,026 | 30,008 | 0.55 | 346.9ms | 11.3 / 36.9 / 73.7 | 19.9ms | 31.5 / 151.0 / 184.5 | 201.9ms | 0 / 0 | 0 / 0 |
| 40,000 | 4.51GiB | 40,022 | 40,008 | 0.68 | 392.5ms | 11.3 / 36.9 / 73.7 | 30.4ms | 46.1 / 218.1 / 369.1 | 500.2ms | 0 / 0 | 0 / 0 |
| 50,000 | 5.50GiB | 50,155 | 50,008 | 0.77 | 543.4ms | 11.3 / 26.6 / 73.7 | 50.6ms | 109.1 / 369.1 / 436.2 | 500.2ms | 0 / 0 | 0 / 40 |

- 各档位 `SERVER_SNAPSHOT` 中 `server_writer_write_errors=0`、`server_writer_write_close_errors=0`、`server_writer_write_timeouts=0`、`server_writer_overflow_workers=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`。
- 瞬时 `PendingClients` 峰值：5k 0、10k 1、20k 2、30k 1、40k 9、50k 档 40（uptime=116s，随后归 0），全程 `OverflowWorkers=0`；整轮最大瞬时值为 40（uptime=116s），未出现旧轮 4,521 的瞬时尖峰。
- 整轮 summary（server 进程）：goroutine 峰值 50,278、FD 峰值 50,008、RSS 峰值 5,847,016KB（约 5.58GiB）、HeapAlloc 峰值 6,425,626KB（约 6.13GiB）、累计平均 CPU 0.40 核；`auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=240`、`broadcast_submitted=240`、`broadcast_errors=0`、`server_bcast_calls=240`、`server_bcast_p50/p95/p99/max=0.547/417.925/543.418/2165.774ms`、`SpaceBroadcastCompleted=240`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastBatches=904`、`SpaceBroadcastWorkerDrains=1144`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`StopRemainingClients=0`、`StopNotifyDropped=173`（收尾异步关闭期，档位内为 0）、`Clients=0`、`Spaces=0`、`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`。

### 3.3 池写完成与调度（server 整轮累计）

| 指标 | 值 |
|---|---:|
| `WriterPoolWrites` | 3,246,071 |
| `WriterPoolWriteP50/P95/P99Nanos` | 11.3 / 26.6 / 73.7µs |
| `WriterPoolWriteMaxNanos` | 50.579ms |
| `WriterPoolWaitP50/P95/P99Nanos` | 109.1 / 369.1 / 436.2ms |
| `WriterPoolWaitMaxNanos` | 500.225ms |
| `WriterPoolWakes` / `CoalescedWakes` | 3,188,392 / 107,693 |
| `WriterPoolBatchRequeues` | 0 |
| `WriterPoolWriteErrors` / `WriterPoolWriteCloseErrors` / 活跃错误 | **0** / **0** / **0** |
| `WriteTimeouts / Panics` | 0 / 0 |
| `OverflowWorkers / DrainTimeouts / ForceClosed / SlowWriters` | 0 / 0 / 0 / 0 |
| `PendingClients`（末值） | 0 |

- 50k 档写完成 p99 73.7µs、等待 p99 436.2ms、等待 max 500.2ms；`CoalescedWakes=107,693` 表明批处理合并唤醒生效，`BatchRequeues=0`。
- **关闭类写错误分类核验**：`server_writer_write_errors=0`、`server_writer_write_close_errors=0`，计算活跃错误 `0 - 0 = 0`；全部 121 个 `SERVER_SNAPSHOT` 两项均为 0。收尾关键窗口：uptime 116s（`Clients=50,000`，`Writes=3,191,584`）均为 0；118s（`Clients=26,274`，`Writes=3,245,654`）仍为 0；120s（`Clients=0`，`Writes=3,246,071` 冻结）仍为 0。`StopNotifyDropped` 在 120s 一次性升至 173，同属异步关闭收尾；未发生旧轮 `WriteErrors=226` 现象（本轮 driver `close_ms=2315` 更快且无写错误）。`WriteTimeouts=0`，超时未计入关闭类。
- 关闭边界统计口径：`WriterPoolWriteErrors` 仍为池模式写错误总数（`client.go:2277-2282` 对 `writeRawWithTimeout` 非超时/超时错误统一上报），`WriterPoolWriteCloseErrors` 在 `writer_pool.go` 中对“客户端已关闭/关闭中”的非超时 socket 写错误单独计数；活跃错误=`WriteErrors - WriteCloseErrors`，超时永不计入关闭类。本轮无需依赖减法即已全 0。

### 3.4 硬门禁核对

- **通过项**：全部 10 档 `status=pass`；连接/认证 100%；driver echo/广播完整率 100%；`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`auth_errors=0`、`server_echo_errors=0`、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`、`broadcast_errors=0`；`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`；关闭后 driver/server `Clients=0`、`Spaces=0`，driver `goroutines_after=5/fds=7`，server `goroutines_after=5/fds=7`，`stop_err=<nil>`；writer 池 `WriteErrors=WriteCloseErrors=WriteTimeouts=OverflowWorkers=DrainTimeouts=ForceClosed=Panics=SlowWriters=0`、活跃写错误=0、`PendingClients=0`。
- **观测项（非门禁失败）**：`StopNotifyDropped=173`（`stop_notify_mode=async` 在 50k 同时断开收尾期的非终态错误通知丢弃，档位内为 0，终态回调未丢）。若要求零 `StopNotifyDropped` 需调大 `stop_notify_error_queue_size` 或降低关闭并发。
- **严格口径结论**：本轮“全局 `write_errors=0`、活跃写错误=0、关闭类写错误=0”均成立；旧轮 `WriteErrors=226` 已由本轮复测替换，不再作为当前遗留异常。

## 4. 判定、容量结论与注意事项

- **P3 50k（pool4）容量验证：通过**。`18d3db2` 上本轮一次性完成 100→50,000 全档位爬坡，40k/50k 均达到 100% echo/广播完整率、0 连接/认证/广播错误，writer 池无写错误（含关闭类）/超时/溢出/残留，关闭后资源回收正常；`StopNotifyDropped=173` 需作为已知收尾现象记录，不掩盖、不等同于档位内写失败。
- **50k 是容量证据，不是延迟 SLA**：本轮结果仅代表“本机 4 核/15GiB、同机 loopback、8s/档短时 hold、固定小消息模型、ws 非 TLS”的**容量上界证据**，不构成生产环境延迟承诺；40k/50k 端到端 echo p99 已升至 519–680ms、广播 p99 806–947ms，延迟 SLA 需独立 driver 主机/真实网络长稳复核。
- **适用边界与注意事项**：P3 仅验证 `pool4` 50k；pool8 的 10k/20k 对照见 `writer_pool_pool8_measurement_2026-12-27.md`，pool8/16 50k 尚未采样（pool4/pool8/pool16 权衡；**2026-12-29 更新**：pool8 50k r2 与 pool16 50k 已补齐，见顶部更新注记，此处保留 2026-12-27 时点表述）；每档仅 8s hold、无长时间 soak（后续已完成 10 分钟 soak r3；按 2026-12-27 决策不做 30 分钟长稳测试，生产签核如需再另议）、未覆盖真实网络 RTT/TLS 握手、慢消费者溢出强关路径不在本轮范围；同机双进程竞争 CPU/内存，资源数值为保守上界（本轮 50k server RSS 峰值 5.58GiB 高于旧轮 4.61GiB，受 GC/堆波动影响）。
- **后续建议**：性能模板中 writer 池继续保持 opt-in 默认关闭，待独立主机延迟/长稳复核后再评估启用；如需零 `StopNotifyDropped` 调大 `stop_notify_error_queue_size` 或降低关闭并发；以 `WriteErrors - WriteCloseErrors` 作为活跃写错误门禁，超时单独严格判定。
