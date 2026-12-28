# Writer 池分片调度 worker 矩阵 A/B（pool4/pool8/pool16，10k/20k，2026-12-27）

> 状态：**通过功能硬门禁（全部 3 个 worker 值 × 2 档位 100% 完整率、0 错误、活跃写错误 0、关闭清理通过）**。在 `7aedb87`（writer 池分片调度 + OutboxQueue 惰性内存 + loadtest 广播窗口收敛修复）上，按独立 server/driver 进程、同机 4 核 loopback、串行无并发负载，完成 `pool4`/`pool8`/`pool16` 各 10k→20k（hold 5s）复测。**本轮 20k 档 pool4 端到端最佳（echo p99 99.3ms / 广播 p99 202.8ms），10k 档 pool8 广播 p99 最低（105.1ms）；三组均未呈现可在单次运行下确定的全面优势**。结合既有 50k 证据（pool4 P3 通过、pool8 r2 通过但 `WriterPoolSlowWriters=17`、pool16 无 50k 数据），建议若启用池化优先以 **`write-workers=4`** 作为候选值继续验证；性能模板继续维持 **`writer_pool_enabled=false`（opt-in 默认关闭）**。同机 4 核、单次、小消息、ws loopback 为保守上界，不构成生产延迟 SLA。

## 1. 环境、命令与证据

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存，本机 loopback，`ulimit -n=524288`，`net.ipv4.ip_local_port_range=32768 60999`，Go 1.27.5；提交 `7aedb87`（工作树干净，未改源码）。
- 配置：`example/config.performance.json`（`max_connections=50000`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`max_concurrent_on_connect=1024`、`stop_notify_mode=async`），仅通过 loadtest `-write-model pool -write-workers N` 覆盖 writer 模型。
- 负载：独立 server/driver 进程；driver `-mode ramp -stages 10000,20000 -hold 5s -send-interval 2s -broadcast-interval 1s -ramp-workers 16 -source-ips 127.0.0.4`；server `-server-duration 35s -stats-interval 2s -broadcast-interval 1s`。三组严格串行，期间未并发运行其他基准，结束后无残留进程。
- 统计口径：driver 延迟为每档 hold 窗口端到端（echo/broadcast p50/p95/p99）；server 阶段数据取该档 `server_stats.Clients=目标值` 的 `SERVER_SNAPSHOT`（2s 采样）峰值，`runtime.cpu_cores` 为启动至快照累计平均核数；`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不含 socket 写完成），池写完成/排队以 `server_writer_write_*` / `server_writer_wait_*` 为准。

```bash
# 构建
cd /data/code/git/ws && go build -o /tmp/loadtest-final3 ./scripts/loadtest

# server（N=4/8/16，端口 18160/18161/18162；后台启动，等待 SERVER_START，35s 自然结束）
/tmp/loadtest-final3 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18160 -server-duration 35s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/wp-workers-p4-server.json > /tmp/wp-workers-p4-server.log 2>&1

# driver（前台；每组约 23–25s）
/tmp/loadtest-final3 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18160/ \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -source-ips 127.0.0.4 \
  -out /tmp/wp-workers-p4-driver.json > /tmp/wp-workers-p4-driver.log 2>&1
```

证据文件（`testdata/bench/`，sha256 前缀）：

- `writer-pool-workers-ab-2026-12-27-pool4-{server,driver}.{json,txt}`（server json `8141acdc…2f60` / server txt `66f1bf11…17f7` / driver json `9f017f81…a807` / driver txt `ed3868b3…3a88`）
- `writer-pool-workers-ab-2026-12-27-pool8-{server,driver}.{json,txt}`（server json `1a5d5848…6ba8` / server txt `bfbe8498…a671` / driver json `38dfc488…ef0e` / driver txt `9fffafcf…620f`）
- `writer-pool-workers-ab-2026-12-27-pool16-{server,driver}.{json,txt}`（server json `922f1aa2…7c9d` / server txt `63534395…7482` / driver json `aca69da4…92a2` / driver txt `892a09d4…6b37`）
- `writer-pool-workers-ab-2026-12-27-pool8-attempt1-{server,driver}.{json,txt}`：**失败尝试保留**。pool4 结束后立即用同一单源 IP 启动 pool8，`TIME_WAIT` 占满 28,232 个临时端口（实测 `ss -tan state time-wait` 28,226 条），driver 10k 档 `ramp_errors=1770`、`connect_errors=1770`、`connected=8230`，`status=fail`；等待 `TIME_WAIT` 清空（~41s）后重跑即通过（上述 pool8 正式证据）。属测试环境端口耗尽，非服务端/池代码错误，原始失败证据保留不隐藏。

## 2. Driver 端到端结果

| 条件 | 档位 | 连接/认证 | ramp_ms | echo 完整率 | echo p50/p95/p99 (ms) | 广播完整率 | 广播 p50/p95/p99 (ms) | driver goroutine 峰值 | driver RSS 峰值 | driver FD | 状态 |
|---|---:|---:|---:|---:|---|---:|---|---:|---:|---:|---|
| pool4 | 10,000 | 10,000/10,000 | 1,503 | 100% (24,970/24,970) | 0.300 / 30.400 / **62.960** | 100% (50,000/50,000) | 75.365 / 105.793 / **127.682** | 30,006 | 389.9MiB | 10,007 | pass |
| pool4 | 20,000 | 20,000/20,000 | 9,348 | 100% (50,136/50,136) | 0.289 / 64.659 / **99.278** | 100% (100,000/100,000) | 116.909 / 187.049 / **202.769** | 60,006 | 761.9MiB | 20,007 | pass |
| pool8 | 10,000 | 10,000/10,000 | 1,408 | 100% (24,991/24,991) | 0.310 / 27.841 / **58.897** | 100% (50,000/50,000) | 78.239 / 101.740 / **105.106** | 30,006 | 377.4MiB | 10,007 | pass |
| pool8 | 20,000 | 20,000/20,000 | 9,405 | 100% (50,121/50,121) | 0.301 / 74.401 / **158.591** | 100% (100,000/100,000) | 117.538 / 255.114 / **270.410** | 60,006 | 715.5MiB | 20,007 | pass |
| pool16 | 10,000 | 10,000/10,000 | 1,476 | 100% (25,034/25,034) | 0.300 / 33.125 / **65.831** | 100% (50,000/50,000) | 75.303 / 106.720 / **110.091** | 30,006 | 387.5MiB | 10,007 | pass |
| pool16 | 20,000 | 20,000/20,000 | 10,684 | 100% (50,153/50,153) | 0.367 / 85.710 / **143.349** | 100% (100,000/100,000) | 125.137 / 229.787 / **259.582** | 60,006 | 705.4MiB | 20,007 | pass |

- 两组档位 driver 全部 `ramp_errors=auth_errors=echo_errs=parse_errs=bcast_errors=0`；`FINAL` 均为 `clients_total=20000`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=873/891/992`、`stop_ms=0`、`stop_err=<nil>`、`goroutines_after=5`、`fds=7`、`server_clients=0`、`server_spaces=0`。

## 3. Server 阶段快照与池写观测

| 条件 | 档位 | server RSS 峰值 | server goroutine 峰值 | server FD | server 阶段 CPU（核） | 扇出 p95/p99 (ms) | 写耗 p50/p95/p99（µs） | 写耗 max | 等待 p50/p95/p99（ms） | 等待 max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| pool4 | 10,000 | 0.22GiB | 10,028 | 10,008 | 0.33 | 60.136 / 60.136 | 11.3 / 45.1 / 73.7 | 17.1ms | 13.6 / 54.5 / 54.5 | 77.9ms |
| pool4 | 20,000 | 0.45GiB | 20,028 | 20,008 | 0.51 | 236.389 / 246.235 | 11.3 / 36.9 / 61.4 | 38.6ms | 37.7 / 109.1 / 125.8 | 136.3ms |
| pool8 | 10,000 | 0.22GiB | 10,031 | 10,008 | 0.63 | 68.811 / 68.811 | 13.3 / 45.1 / 73.7 | 36.8ms | 3.9 / 54.5 / 62.9 | 76.7ms |
| pool8 | 20,000 | 0.47GiB | 20,032 | 20,008 | 0.67 | 192.389 / 241.134 | 11.3 / 36.9 / 61.4 | 68.0ms | 18.9 / 75.5 / 92.3 | 121.6ms |
| pool16 | 10,000 | 0.22GiB | 10,038 | 10,008 | 0.61 | 92.138 / 92.138 | 11.3 / 45.1 / 73.7 | 49.9ms | 3.4 / 54.5 / 75.5 | 80.8ms |
| pool16 | 20,000 | 0.45GiB | 20,041 | 20,008 | 0.56 | 219.632 / 278.126 | 11.3 / 30.7 / 73.7 | 94.6ms | 15.7 / 92.3 / 151.0 | 192.0ms |

- 写池整轮 summary（`server_stats` 末值）：pool4 `WriterPoolWrites=438,477`、pool8 `431,055`、pool16 `452,384`；三组 `WriterPoolWriteErrors=WriteCloseErrors=WriteTimeouts=OverflowWorkers=DrainTimeouts=ForceClosed=Panics=SlowWriters=0`、`WriterPoolBatchRequeues=0`、`WriterPoolPendingClients=0`；整轮 `server_bcast_calls=35/36/35`、`broadcast_errors=0`、`SpaceBroadcastCompleted=35/36/35`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`Clients=0`、`Spaces=0`、`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`。
- 阶段快照中 `server_writer_write_errors=0`、`server_writer_write_close_errors=0`、`server_writer_write_timeouts=0`、`server_writer_overflow_workers=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`；pool16 阶段快照 `pending` 峰值 4（10k）、其余 0–1，无溢出。
- 非门禁观测：pool16 整轮 `StopNotifyDropped=620`，首次出现于 uptime=26s（`Clients=10,243`，20k 档同时关闭收尾窗口）；pool4/pool8 为 0。属异步关闭通知丢弃的已知边界观测，不影响档位完整率。
- 资源说明：本轮 server RSS 显著低于旧 P2 归档（0.22–0.47GiB vs 0.70–2.09GiB），与 `7aedb87` 的 `OutboxQueue` 惰性内存优化同时落地有关，**不能单独归因于 worker 数或分片调度**。

## 4. 与旧 P2 pool4/pool16 及 pool8（分片前）对照

旧数值摘自 `docs/performance/writer_pool_p2_measurement_2026-12-27.md` 与 `docs/performance/writer_pool_pool8_measurement_2026-12-27.md`（不同日期/提交、同机 loopback、单次运行，且旧版本无惰性队列/分片调度，仅作量级对照）。

| 条件 | 档位 | driver echo p99 (ms) | driver 广播 p99 (ms) | server 扇出 p95/p99 (ms) | server goroutine 峰值 | server RSS 峰值 | server 阶段 CPU（核） | 完整率 / 错误 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| P2 pool4（两次） | 10k | 58.8 / 61.6 | 116.6 / 135.4 | 66.6–69.6 / 66.6–69.6 | 10,027–10,028 | 0.70–1.05GiB | 0.52–0.66 | 100% / 0 |
| **本轮分片 pool4** | 10k | **63.0** | **127.7** | **60.1 / 60.1** | 10,028 | 0.22GiB | 0.33 | 100% / 0 |
| pool8（分片前） | 10k | 43.1 | 107.8 | 104.3 / 104.3 | 10,031 | 1.05GiB | 0.77 | 100% / 0 |
| **本轮分片 pool8** | 10k | **58.9** | **105.1** | **68.8 / 68.8** | 10,031 | 0.22GiB | 0.63 | 100% / 0 |
| P2 pool16 | 10k | 40.8 | 110.2 | 105.1 / 105.1 | 10,039 | 1.04GiB | 0.70 | 100% / 0 |
| **本轮分片 pool16** | 10k | **65.8** | **110.1** | **92.1 / 92.1** | 10,038 | 0.22GiB | 0.61 | 100% / 0 |
| P2 pool4（两次） | 20k | 145.1 / 168.1 | 301.9 / 307.9 | 178.2–215.4 / 178.2–215.4 | 20,027–20,028 | 1.12–1.75GiB | 0.65–0.73 | 100% / 0 |
| **本轮分片 pool4** | 20k | **99.3** | **202.8** | **236.4 / 246.2** | 20,028 | 0.45GiB | 0.51 | 100% / 0 |
| pool8（分片前） | 20k | 72.2 | 204.1 | 256.1 / 462.4 | 20,031 | 2.09GiB | 0.73 | 100% / 0 |
| **本轮分片 pool8** | 20k | **158.6** | **270.4** | **192.4 / 241.1** | 20,032 | 0.47GiB | 0.67 | 100% / 0 |
| P2 pool16 | 20k | 68.6 | 207.3 | 279.0 / 279.0 | 20,040 | 1.75GiB | 0.74 | 100% / 0 |
| **本轮分片 pool16** | 20k | **143.3** | **259.6** | **219.6 / 278.1** | 20,041 | 0.45GiB | 0.56 | 100% / 0 |

对照要点：

- **10k**：三者端到端 echo p99 均在 59–66ms、广播 p99 105–128ms 区间，差异接近单次运行噪声；本轮 pool8 广播 p99 最低（105.1ms），pool4 服务端扇出最低（60.1ms）。旧 pool8/pool16 的 40.8–43.1ms echo p99 未复现，需多轮重复再判定。
- **20k**：本轮 pool4 端到端最优（echo 99.3ms / 广播 202.8ms，较旧 P2 pool4 的 145–168ms / 302–308ms 明显改善）；pool8/pool16 端到端慢于 pool4，但写等待分位更低（pool8 等待 p99 92.3ms、pool16 151.0ms vs pool4 125.8ms）。服务端扇出 p99 三者接近（241–278ms），本轮 pool8 相对分片前 462.4ms 明显回落，符合分片调度降低 per-client 锁竞争的预期，但端到端未同步领先，说明单次噪声与 GC/调度影响仍大。
- **分片调度观察**：pool8/pool16 的 10k/20k 服务端扇出 p99 均较分片前下降（pool8 20k 462.4→241.1ms；pool16 10k 105.1→92.1ms、20k 279.0→278.1ms）；pool4 20k 扇出 246.2ms 略高于旧 pool4 的 178–215ms，但端到端明显改善，可能是分片调度改变唤醒/排队形态与单次运行波动共同作用。
- **写完成/错误**：三组 20k 写耗 p99 61.4–73.7µs、写错误/关闭类错误/超时/溢出/慢写全部为 0；写 max 38.6–94.6ms；等待 max 136.3–192.0ms。worker 越多未带来写完成分位的稳定单调收益，pool16 写 max（94.6ms）与等待 max（192.0ms）反而最高。

## 5. 硬门禁核对

- **通过项（三组全部）**：两档 driver `status=pass`；连接/认证 100%；echo/广播完整率 100%；`ramp_errors/auth_errors/echo_errs/parse_errs/bcast_errors=0`；driver `connect_errors/auth_send_errors/callback_errors=0`；server `auth_errors/server_echo_errors/callback_errors/broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`；writer 池 `WriterPoolWriteErrors=WriterPoolWriteCloseErrors=WriterPoolWriteTimeouts=WriterPoolOverflowWorkers=WriterPoolDrainTimeouts=WriterPoolForceClosed=WriterPoolPanics=WriterPoolSlowWriters=0`、`PendingClients=0`、`BatchRequeues=0`；关闭后 driver/server `Clients=0`、`Spaces=0`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`。
- **非门禁观测**：pool16 `StopNotifyDropped=620`（仅 20k 关闭收尾窗口出现）；pool8 首次尝试因测试机临时端口 `TIME_WAIT` 耗尽 `ramp_errors=1770`（已保留 attempt1 证据，非代码错误）。

## 6. 结论与建议

- **worker 取值结论（结合 10k/20k 与既有 50k 证据）**：
  - **pool4**：本轮 20k 端到端最佳（echo 99.3ms / 广播 202.8ms），写错误/超时/溢出 0；既有 P3 50k 唯一 100% 完整率通过且服务端扇出 p99 最低（543ms），50k 长稳 r2 虽因关闭窗口 11 次写错误未过门禁，但 10 分钟稳定段内存/完整率均正常（见 `writer_pool_soak_50k_r2_2026-12-27.md`）；在 4 核主机上 W=4 与核数匹配、额外调度/竞争开销最小。**推荐把 `write-workers=4` 作为池化启用时的首选候选值**（仍需独立主机/多轮重复与关闭类写错误修复后评审）。
  - **pool8**：10k 广播 p99 最低（105.1ms），20k/50k 写等待 p99 低于 pool4（20k 92.3ms；50k r2 302.0ms），50k r2 通过完整率/清理门禁但服务端扇出 p99（833ms）高于 pool4 P3（543ms）且出现 `WriterPoolSlowWriters=17`（17 次单写≥100ms，write max 168ms）；可作为“优先降低写等待”的备选，不建议作为默认真值。
  - **pool16**：本轮 10k/20k 无任何指标稳定最优，20k 扇出 p99（278.1ms）与写 max（94.6ms）/等待 max（192.0ms）最高，且尚无 50k 证据；不建议当前作为默认取值。
- **配置建议**：性能模板继续保持 **`writer_pool_enabled=false`（opt-in 默认关闭）**；待独立 driver 主机/真实网络/多轮重复验证、以及长稳关闭窗口写错误与 `SlowWriters` 观测澄清后，再评审是否默认开启及取值（候选 4，备选 8）。
- **上界声明**：本轮为同机 4 核、15GiB、loopback、5s/档短 hold、小消息、ws 非 TLS、单源 IP、每条件单次运行，CPU/内存/延迟受双 Go 进程竞争影响，数值是**保守上界**，不构成生产延迟 SLA；`StopNotifyDropped=620` 为 20k 同时关闭窗口的异步通知丢弃观测项，非档位内失败。
