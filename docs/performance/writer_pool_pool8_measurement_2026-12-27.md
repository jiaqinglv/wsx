# Writer 池 pool8 10k/20k A/B 与 50k 独立进程实测（2026-12-27）

> 状态（attempt1 历史）：**10k/20k 通过硬门禁；50k 未通过硬门禁（50k 档广播完整率 98.61%，443,756/450,000，缺 6,244）**。10k/20k 在 `18d3db2` 上实测（`-write-model pool -write-workers 8`），两档 `status=pass`、连接/认证 100%、echo/广播 100%、错误全 0、writer 池写错误/关闭类错误/超时/溢出 0、关闭后资源归零。后续在 `2068d22` 上补测 pool8 50k（同 P3 pool4 50k 条件，见第 5 节）：全部 10 档连接/认证/echo 100%、所有服务端/池写错误与超时/溢出为 0，但 50k 档 driver 广播完整率仅 **98.61%**、50k 服务端扇出尾延迟显著抬升，**按 100% 广播完整率硬门禁判定为未通过**，不得以 loadtest 阶段 `status=pass` 掩盖。
> 状态更新（r2，`7aedb87`，2026-12-27 后续复测）：在 loadtest 广播窗口收敛修复 + `OutboxQueue` 惰性内存 + writer 池分片调度后，pool8 50k r2 **通过功能硬门禁**：10 档 `status=pass`、连接/认证/echo/广播 100%（50k echo 201,536/201,536、广播 400,000/400,000，8 轮）、全部错误 0、活跃 writer 写错误 0、关闭清理通过；50k 档 driver echo p99 704.7ms、广播 p99 1,128.3ms，server 50k 快照 RSS 峰值 1.22GiB（整轮 RSS 峰值 1.22GiB、heap 峰值 0.92GiB），`server_bcast_p99` 833.2ms。**非门禁异常：`WriterPoolSlowWriters=17`（17 次单写 ≥100ms 软时间片，write max 168.0ms，非写错误/非丢包）**。attempt1 失败证据保留（`writer-pool-p8-50k-2026-12-27-attempt1-*`），r2 完整结果与对比见 §5.6。
> 10k/20k 结论：**pool8 在 10k 的端到端 echo/广播延迟为池化方案最佳（43.1ms / 107.8ms），20k 端到端与 pool16 接近（72.2ms / 204.1ms）且明显优于 pool4（145–168ms / 302–308ms），但 20k 服务端扇出入队 p99 本轮升至 462.4ms（整轮收尾 751.8ms），未观察到相对 pool4/pool16 的稳定一致优势**；writer 池继续维持 **opt-in 默认关闭**（`writer_pool_enabled=false`）。同机 4 核 loopback 为保守上界，单次运行受同机噪声影响，不构成生产延迟 SLA。

## 1. 环境、命令与证据

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存，本机 loopback，Go 1.27.5；提交 `18d3db2`（工作树干净）。
- 配置：`example/config.performance.json`（`max_connections=50000`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`max_concurrent_on_connect=1024`、`stop_notify_mode=async`），仅通过 loadtest `-write-model pool -write-workers 8` 覆盖 writer 模型。
- 负载：独立 server/driver 进程，driver `-mode ramp -stages 10000,20000 -hold 5s -send-interval 2s -broadcast-interval 1s -ramp-workers 16 -source-ips 127.0.0.4`（单源 IP，20k 连接在 `32768–60999` 端口范围内）；默认 `-stagger-echo=true`。driver 22.8s 完成，server 以 `-server-duration 35s` 自然结束落盘；期间未并发运行其他基准。
- 统计口径：driver 延迟为每档 5s hold 窗口端到端（echo/broadcast p50/p95/p99）；server 阶段数据取 `server_clients=目标值` 的 `SERVER_SNAPSHOT`（2s 采样，CPU 为启动至快照累计平均核数）峰值；`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不含 socket 写完成），池写完成/排队以 `server_writer_write_*` / `server_writer_wait_*` 为准。

```bash
# 构建
cd /data/code/git/ws && go build -o /tmp/loadtest-final ./scripts/loadtest

# server（独立进程，35s 自然结束）
/tmp/loadtest-final -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18121 -server-duration 35s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 8 \
  -out /tmp/wp-p8-server.json > /tmp/wp-p8-server.log 2>&1

# driver（前台，22.8s 完成）
/tmp/loadtest-final -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18121/ \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -source-ips 127.0.0.4 \
  -out /tmp/wp-p8-driver.json > /tmp/wp-p8-driver.log 2>&1
```

证据文件（`testdata/bench/`）：

- `writer-pool-p8-performance-2026-12-27-{server,driver}.{json,txt}`（sha256：server json `a1fc1c8b…7076` / server txt `ed2f2a33…1311` / driver json `3a84aabe…3e4a` / driver txt `f03d60d5…b973`）

## 2. 实测结果（pool8）

### 2.1 driver 端到端（每档 hold 窗口）

| 档位 | 连接/认证 | ramp_ms | echo 完整率 | echo p50/p95/p99 (ms) | 广播完整率 | 广播 p50/p95/p99 (ms) | driver goroutine 峰值 | driver RSS 峰值 | driver FD | 状态 |
|---:|---|---:|---:|---|---:|---|---:|---:|---:|---|
| 10,000 | 10,000/10,000 | 1,625 | 100% (25,032/25,032) | 0.313 / 26.378 / **43.059** | 100% (40,000/40,000) | 77.004 / 104.429 / **107.809** | 30,006 | 379.3MiB | 10,007 | pass |
| 20,000 | 20,000/20,000 | 9,812 | 100% (50,105/50,105) | 0.268 / 47.858 / **72.209** | 100% (100,000/100,000) | 113.925 / 198.877 / **204.126** | 60,006 | 756.4MiB | 20,007 | pass |

两档 `ramp_errors=auth_errors=echo_errs=parse_errs=bcast_errors=0`；driver 收尾 `clients_total=20000`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=917`、`stop_ms=0`、`stop_err=<nil>`、`goroutines_base=5`、`goroutines_after=5`、`fds=7`、`server_clients=0`、`server_spaces=0`。

### 2.2 server 阶段快照与池写完成/排队

| 档位 | server RSS 峰值 | server goroutine 峰值 | server FD | server 累计平均 CPU（核） | 扇出 p95/p99 (ms) | 写耗 p50/p95/p99（µs） | 写耗 max | 等待 p50/p95/p99（ms） | 等待 max |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 1.05GiB | 10,031 | 10,008 | 0.77 | 104.258 / 104.258 | 13.312 / 45.056 / 61.440 | 22.614ms | 3.408 / 23.069 / 27.263 | 51.875ms |
| 20,000 | 2.09GiB | 20,031 | 20,008 | 0.73 | 256.088 / 462.371 | 11.264 / 30.720 / 53.248 | 41.809ms | 15.729 / 62.915 / 92.275 | 117.729ms |

- 整轮 summary（server 进程，`duration_ms=35171`）：`auth_ok=20000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=36`、`broadcast_submitted=36`、`broadcast_errors=0`、`server_bcast_calls=36`、`server_bcast_p50/p95/p99/max=101.633/462.371/751.822/751.822ms`、`SpaceBroadcastCompleted=36`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastBatches=184`、`SpaceBroadcastWorkerDrains=220`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`StopRemainingClients=0`、`StopNotifyDropped=472`、`Clients=0`、`Spaces=0`。
- 写池整轮：`WriterPoolWrites=422,726`（平均约 32.9µs）、`WriterPoolWriteP50/P95/P99Nanos=11.3/30.7/53.2µs`、`WriteMax=41.809ms`、`WriterPoolWaitP50/P95/P99Nanos=15.7/62.9/92.3ms`、`WaitMax=117.729ms`、`WriterPoolWakes=439,416`、`CoalescedWakes=3,316`、`BatchRequeues=0`、`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、`WriteTimeouts=0`。
- 资源：`goroutines_before=7`、峰值 **20,214**、`after=5`；FD 阶段峰值 20,008、收尾 7；RSS 峰值 2,210,600KB（约 2.11GiB）、HeapAlloc 峰值 2,180,683KB（约 2.08GiB）；整轮累计平均 CPU 0.57 核；`stop_ms=0`、`stop_err=<nil>`。
- **扇出 p99 口径说明**：20k 活跃档快照（uptime=22s，`Clients=20,000`）p99 为 462.371ms；driver 关闭后 26s 的广播（`Clients=0`）使整轮 p99 抬升到 751.822ms，属收尾窗口样本，不代表 20k 活跃阶段。`StopNotifyDropped=472` 同样出现在 20k 同时关闭的异步收尾窗口（档位内为 0），与 P3 的 `StopNotifyDropped` 同属已知关闭边界现象，不影响档位完整率。

### 2.3 硬门禁核对

- 两档 `status=pass`；连接/认证 100%；echo/广播完整率 100%；`ramp_errors/auth_errors/echo_errs/parse_errs/bcast_errors=0`；driver `connect_errors/auth_send_errors/callback_errors=0`。
- server `auth_errors/server_echo_errors/callback_errors/broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`。
- writer 池 `WriterPoolWriteErrors=WriterPoolWriteCloseErrors=WriteTimeouts=OverflowWorkers=DrainTimeouts=ForceClosed=Panics=SlowWriters=0`、`PendingClients=0`（活跃写错误=0）。
- 关闭后 driver/server `Clients=0`、`Spaces=0`，driver/server `goroutines_after=5`、`fds=7`，`stop_err=<nil>`。
- 非门禁观测：`StopNotifyDropped=472`（异步关闭收尾）。

## 3. 与 P2 pool4 / pool16 对照

以下 P2 数值直接摘自 `docs/performance/writer_pool_p2_measurement_2026-12-27.md`（独立进程、同机 4 核 loopback、同负载参数，不同日期/单次运行）；pool8 为本轮单次实测。

| 条件 | 档位 | driver echo p99 (ms) | driver 广播 p99 (ms) | server 扇出 p95/p99 (ms) | server goroutine 峰值 | server RSS 峰值 / 阶段快照 | server 阶段 CPU（核） | 完整率 / 错误 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| perconn（p12 评审） | 10k | 55.8 | 106.8 | 86.7 / 86.7 | 20,024 | 1.05GiB | 0.43 | 100% / 0 |
| perconn（repeat） | 10k | 73.5 | 112.6 | 100.2 / 100.2 | 20,022 | 1.14GiB | 0.65 | 100% / 0 |
| pool4（首次） | 10k | 58.8 | 116.6 | 66.6 / 66.6 | 10,027 | 0.70GiB | 0.52 | 100% / 0 |
| pool4b（repeat） | 10k | 61.6 | 135.4 | 69.6 / 69.6 | 10,028 | 1.05GiB | 0.66 | 100% / 0 |
| **pool8（本轮）** | **10k** | **43.1** | **107.8** | **104.3 / 104.3** | **10,031** | **1.05GiB** | **0.77** | **100% / 0** |
| pool16 | 10k | 40.8 | 110.2 | 105.1 / 105.1 | 10,039 | 1.04GiB | 0.70 | 100% / 0 |
| perconn（p12 评审） | 20k | 141.5 | 261.9 | 281.5 / 281.5 | 40,022 | 1.39GiB | 0.65 | 100% / 0 |
| perconn（repeat） | 20k | 163.6 | 222.0 | 217.5 / 358.2 | 40,022 | 1.75GiB | 0.72 | 100% / 0 |
| pool4（首次） | 20k | 145.1 | 301.9 | 166.2 / 178.2 | 20,028 | 1.12GiB | 0.65 | 100% / 0 |
| pool4b（repeat） | 20k | 168.1 | 307.9 | 215.4 / 215.4 | 20,027 | 1.75GiB | 0.73 | 100% / 0 |
| **pool8（本轮）** | **20k** | **72.2** | **204.1** | **256.1 / 462.4** | **20,031** | **2.09GiB** | **0.73** | **100% / 0** |
| pool16 | 20k | 68.6 | 207.3 | 279.0 / 279.0 | 20,040 | 1.75GiB | 0.74 | 100% / 0 |

池写完成观测（20k 阶段，P2 归档尚无分位字段，仅有平均/max；pool8 本轮已采集分位）：

| 指标 | pool4（P2） | pool4b（P2） | **pool8（本轮）** | pool16（P2） |
|---|---:|---:|---:|---:|
| 平均单次 socket 写耗 | 25.4–26.9µs | 26.5µs | **32.9µs（整轮）** | 33.1–38.1µs |
| 写耗 p50/p95/p99 | — | — | **11.3 / 30.7 / 53.2µs** | — |
| `writer_write_max_nanos` | 28.6ms | 30.1ms | **41.8ms（整轮）** | 43.4ms |
| 等待 p50/p95/p99 | — | — | **15.7 / 62.9 / 92.3ms** | — |
| `writer_wait_max_nanos` | 126.1ms | 149.6ms | **117.7ms（整轮）** | 84.7ms |
| `WriteErrors/WriteTimeouts/OverflowWorkers` | 0 / 0 / 0 | 0 / 0 / 0 | **0 / 0 / 0** | 0 / 0 / 0 |

对照要点：

- **端到端（driver）**：pool8 10k 的 echo 43.1ms / 广播 107.8ms 与 pool16（40.8 / 110.2）基本持平，优于 pool4（58.8–61.6 / 116.6–135.4）；20k 的 echo 72.2ms / 广播 204.1ms 与 pool16（68.6 / 207.3）接近，明显优于 pool4（145.1–168.1 / 301.9–307.9）。即 pool8 已足以消除 pool4 在 20k 的串行写瓶颈。
- **服务端扇出入队**：pool8 10k 扇出 p99 104.3ms 与 pool16 105.1ms 接近；20k 本轮扇出 p99 462.4ms 高于 P2 pool4（178.2–215.4ms）和 pool16（279.0ms），且整轮收尾达 751.8ms。该指标为跨天、单次运行、同机竞争下的观测值，既可能来自 8 worker 对 per-client 锁/队列的并发竞争，也可能受本轮 20k 爬坡较慢（ramp_ms 9,812）与 GC/调度噪声影响，不能据单次结果断言 8 比 16 更差，但**本轮未复现“中间 worker 数稳居最优”的收益**。
- **资源**：goroutine 仍确定性约为每连接 1 条（10,031 / 20,031，与 pool4/pool16 同量级，显著低于 perconn 的 20,024 / 40,022，但 20k 档 P2 pool 条件为 20,027–20,040，同量级）；CPU 活跃阶段 0.73–0.77 核，与 pool4/16 的 0.65–0.74 核区间重叠，无显著差异；RSS 2.09GiB @20k 高于 P2 pool4/16 的 1.12–1.75GiB，受 GC/堆波动影响，属单次观测。
- **写完成分布**：pool8 20k 写耗时 p99 53.2µs、排队 p99 92.3ms，介于既有 pool4/pool16 的平均/max 观测之间；写错误/关闭类错误/超时/溢出均为 0。

## 4. 结论与建议

- **4 / 8 / 16 worker 权衡**：
  - `pool4`：服务端扇出入队最快（P2 10k 约 67–70ms、20k 约 178–215ms），但 4 个 worker 串行完成 20k 次 socket 写使 driver 端到端广播 p99 达 302–308ms，20k 写等待 max 达 126–150ms；
  - `pool16`：端到端写完成最好（P2 20k echo 68.6ms / 广播 207.3ms），但更多 worker 并发访问 per-client 锁/队列使扇出入队 p99 退化到 279ms（20k）；写等待 max 84.7ms 最低；
  - `pool8`（本轮）：10k 端到端与 pool16 持平、20k 端到端与 pool16 接近且优于 pool4，写错误/超时/溢出 0，资源与 pool4/16 同量级；但 20k 扇出入队 p99 本轮升至 462.4ms（收尾 751.8ms），未显示相对 pool4/pool16 的稳定全能优势。说明池化收益主要来自“移除每连接 writeLoop + 固定 W 个写执行者”，W 从 4 增到 8 已消除串行写瓶颈，继续增到 16 主要改善写等待/端到端但抬升扇出竞争；**8 不能作为明确优于 4/16 的默认取值**，若启用需按部署形态（连接规模、扇出强度、消息大小）以独立主机 A/B 选择 4 或 16。
- **默认配置**：性能模板中 writer 池继续保持 **opt-in 默认关闭**（`writer_pool_enabled=false`），等待独立 driver 主机/真实网络/长稳复核与目标重定义评审后再决定是否默认启用及 worker 数。
- **上界声明**：本轮为同机 4 核、15GiB、loopback、5s/档短 hold、小消息、ws 非 TLS、单源 IP 的单次测量，CPU/内存/延迟均受双 Go 进程竞争影响，数值是**保守上界**，不构成生产延迟 SLA；`StopNotifyDropped=472` 为 20k 同时关闭的异步通知丢弃观测项，非档位内失败，需与 P3 关闭边界一并记录。

## 5. pool8 50k 独立进程复测（attempt1 `2068d22` 未通过；r2 `7aedb87` 通过）

> 状态（attempt1 历史）：**未通过硬门禁**。50k 档 driver 广播完整率 **98.61%（443,756/450,000，缺 6,244 ≈ 单轮 12.5%）**，不满足 P3 定义的“driver echo/广播完整率 100%”硬门禁；虽然 loadtest 10 档均输出 `status=pass`、服务端 `broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastCompleted=199/199`，但**不得以阶段 `status=pass` 掩盖广播完整性失败**。其余门禁项（连接/认证/echo、错误、writer 池写错误/关闭类错误/超时/溢出/残留、关闭后资源归零）均通过；50k 服务端扇出与端到端广播尾延迟相对 pool4 明显抬升，需先复测确认是否为窗口边界截断还是真实投递缺口，再判定 pool8 50k 容量。
>
> 更新（r2）：按同一硬门禁复测已通过（echo/广播 100%，0 错误，活跃写错误 0，清理归零）；attempt1 的 9 轮窗口缺口确认为 loadtest 窗口边界/广播尾延迟截断而非服务端丢失（服务端 199/199 完成、无队列满/失败/广播错误），广播窗口收敛修复后 r2 收齐 8 轮 400,000/400,000。r2 仍存在 `WriterPoolSlowWriters=17` 非门禁异常，详见 §5.6。

### 5.1 环境、命令与证据（attempt1 历史）

> 说明：§5.1–§5.5 为 attempt1（`2068d22`）失败历史，原始证据已保留为 `*-attempt1-*`；r2（`7aedb87`）结果见 §5.6。r2 命令与下方相同，仅 server 端口改为 `18163`、二进制为 `/tmp/loadtest-final3`。

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存，本机 loopback，Go 1.27.5；提交 `2068d22`（工作树干净）。
- 配置：`example/config.performance.json`（`max_connections=50000`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`max_concurrent_on_connect=1024`、`stop_notify_mode=async`），仅通过 loadtest `-write-model pool -write-workers 8` 覆盖 writer 模型。
- 负载：独立 server/driver 进程（binary `/tmp/loadtest-p8-50k`，除本次外无并发 CPU 基准/负载，结束后无残留进程）；driver `-mode ramp -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000`；server `-server-duration 200s` 自然结束落盘（driver 约 120s 完成）。
- 资源限额：`ulimit -n=524288`；`net.ipv4.ip_local_port_range=32768 60999`，3 个源 IP 规避单源端口耗尽。
- 统计口径：driver 延迟为每档 hold 窗口端到端（echo/broadcast p50/p95/p99）；server 阶段数据取该档 `Clients=目标值` 的 `SERVER_SNAPSHOT` 峰值（2s 采样，CPU 为启动至快照累计平均核数）；`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不等价于 socket 写完成），池写完成/排队以 `server_writer_write_*` / `server_writer_wait_*` 为准。同机 4 核 loopback 双 Go 进程竞争，仅作保守上界。

```bash
# 构建
cd /data/code/git/ws && go build -o /tmp/loadtest-p8-50k ./scripts/loadtest

# server（独立进程，200s 自然结束）
/tmp/loadtest-p8-50k -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18140 -server-duration 200s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 8 \
  -out /tmp/wp-p8-50k-server.json > /tmp/wp-p8-50k-server.log 2>&1

# driver（前台，约 120s 完成）
/tmp/loadtest-p8-50k -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18140/ \
  -mode ramp -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-p8-50k-driver.json > /tmp/wp-p8-50k-driver.log 2>&1
```

证据文件（`testdata/bench/`）：

- `writer-pool-p8-50k-2026-12-27-attempt1-{server,driver}.{json,txt}`（**attempt1 历史证据**；sha256：server json `c8937896…4a2d` / server txt `8f3bd24c…c92d` / driver json `41568b80…a3bd` / driver txt `5e52bd31…f3cc`）。主文件名 `writer-pool-p8-50k-2026-12-27-{server,driver}.{json,txt}` 已按任务要求覆盖为 r2 结果（§5.6）。

### 5.2 driver 各档位端到端结果（attempt1 历史）

| 档位 | 连接/认证 | ramp_ms | echo 完整率 | echo p50/p95/p99 (ms) | 广播完整率 | 广播 p50/p95/p99 (ms) | driver goroutine 峰值 | driver RSS 峰值 | driver FD | 状态 |
|---:|---|---:|---:|---|---:|---|---:|---:|---:|---|
| 100 | 100/100 | 39 | 100% (400/400) | 0.673 / 0.832 / 0.876 | 100.00% (800/800) | 2.433 / 5.209 / 5.643 | 306 | 21.5MiB | 107 | pass |
| 300 | 300/300 | 116 | 100% (1,201/1,201) | 0.456 / 0.710 / 0.846 | 100.00% (2,100/2,100) | 4.985 / 6.006 / 6.472 | 906 | 30.2MiB | 307 | pass |
| 1,000 | 1,000/1,000 | 149 | 100% (4,001/4,001) | 0.273 / 0.389 / 1.426 | 100.00% (7,000/7,000) | 9.857 / 14.622 / 15.097 | 3,006 | 53.2MiB | 1,007 | pass |
| 2,000 | 2,000/2,000 | 178 | 100% (8,003/8,003) | 0.255 / 0.406 / 8.343 | 100.00% (16,000/16,000) | 17.018 / 41.815 / 45.710 | 6,006 | 96.5MiB | 2,007 | pass |
| 5,000 | 5,000/5,000 | 455 | 100% (20,007/20,007) | 0.315 / 5.411 / 31.934 | 100.00% (35,000/35,000) | 47.714 / 68.377 / 70.231 | 15,006 | 210.1MiB | 5,007 | pass |
| 10,000 | 10,000/10,000 | 720 | 100% (40,012/40,012) | 0.330 / 22.080 / 42.009 | 100.00% (80,000/80,000) | 75.187 / 105.168 / 108.173 | 30,006 | 380.0MiB | 10,007 | pass |
| 20,000 | 20,000/20,000 | 1,265 | 100% (81,718/81,718) | 0.432 / 78.474 / 112.131 | 100.00% (180,000/180,000) | 143.828 / 238.936 / 259.054 | 60,006 | 829.4MiB | 20,007 | pass |
| 30,000 | 30,000/30,000 | 1,322 | 100% (124,914/124,914) | 1.326 / 171.452 / 247.110 | 100.00% (270,000/270,000) | 209.342 / 340.813 / 362.084 | 90,006 | 1,222.6MiB | 30,007 | pass |
| 40,000 | 40,000/40,000 | 1,659 | 100% (161,069/161,069) | 7.997 / 198.068 / 307.484 | 100.00% (320,000/320,000) | 275.891 / 480.937 / 533.248 | 120,006 | 1,474.9MiB | 40,007 | pass |
| 50,000 | 50,000/50,000 | 23,466 | 100% (202,884/202,884) | 93.428 / 386.176 / **669.017** | **98.61% (443,756/450,000)** | 396.416 / 835.097 / **1,020.602** | 150,006 | 1,955.7MiB | 50,007 | pass（完整性门禁不通过） |

- 全部 10 档 `ramp_errors=auth_errors=echo_errs=parse_errs=bcast_errors=0`；`bcast_attempts=bcast_submitted=0`（driver 为广播接收侧统计）；
- 50k 档 `ramp_ms=23,466`、`auth_ms=23,493`、`hold_ms=8,014`；本轮 driver 计 9 轮广播（`bcast_expected=450,000=9×50,000`），实际收齐 443,756（缺 6,244 ≈ 单轮 50,000 的 12.5%）；P3 pool4 50k 为 8 轮（400,000/400,000）。该缺口与 50k 服务端广播尾延迟（阶段 p99 1.50s、max 1.72s）超过 1s 广播间隔、hold 窗口截断一致（疑似末轮/窗口边界未收齐，需复测确认），**但按 100% 广播完整率硬门禁必须判未通过**；服务端 `broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastCompleted=199/199`。
- driver 收尾：`clients_total=50000`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=2,397`、`stop_ms=0`、`stop_err=<nil>`、`goroutines_base=5`、`goroutines_after=5`、`heap_after_kb=82,654`、`rss_kb=1,991,928`、`fds=7`、`stop_reason=""`、`server_clients=0`、`server_spaces=0`。

### 5.3 server 关键档位快照与 50k 详细指标（attempt1 历史）

关键档位（`Clients=目标值` 快照峰值）：

| 档位 | server RSS 峰值 | server goroutine 峰值 | server FD | server 累计平均 CPU（核） | `server_bcast_p99`（阶段峰值） | 写耗 p50/p95/p99（µs） | 写耗 max | 等待 p50/p95/p99（ms） | 等待 max | 队列满 / 失败 | overflow / pending 峰值 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 1.04GiB | 10,032 | 10,008 | 0.31 | 112.8ms | 22.5 / 53.2 / 90.1 | 23.4ms | 2.9 / 31.5 / 37.7 | 52.0ms | 0 / 0 | 0 / 0 |
| 20,000 | 2.11GiB | 20,032 | 20,008 | 0.44 | 193.6ms | 13.3 / 45.1 / 90.1 | 26.0ms | 7.9 / 54.5 / 75.5 | 84.3ms | 0 / 0 | 0 / 1 |
| 40,000 | 4.65GiB | 40,036 | 40,008 | 0.67 | 533.5ms | 11.3 / 36.9 / 73.7 | 42.1ms | 18.9 / 109.1 / 184.5 | 246.0ms | 0 / 0 | 0 / 5 |
| 50,000 | 5.63GiB | 50,049 | 50,008 | 0.78 | **1,495.8ms** | 11.3 / 26.6 / 53.2（阶段峰值 61.4） | **77.8ms** | 37.7 / 151.0 / 251.7 | 348.1ms | 0 / 0 | 0 / 5（末值 0） |

- 50k 阶段快照（uptime 110–120s，共 6 个 `Clients=50,000` 样本）：RSS 峰值 **5.63GiB**（5,898,516KB @120s）、goroutine 峰值 **50,049**、FD **50,008**、累计平均 CPU **0.78 核**；`server_bcast_p99=1,495.826ms`、`server_bcast_max=1,723.985ms`。整轮 `server_bcast_p50/p95/p99/max=8.880/718.582/1,723.985/2,523.204ms`（`server_bcast_calls=199`），收尾 124–126s（`Clients=12,767→0`）出现 1 次慢广播使整轮 p99 升至 1,723.985ms、max 2,523.204ms。
- 整轮 server summary：`duration_ms=200,207`、`stop_reason=duration`、`auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=199`、`broadcast_submitted=199`、`broadcast_errors=0`、`SpaceBroadcastCompleted=199`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastBatches=936`、`SpaceBroadcastWorkerDrains=1,135`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`StopRemainingClients=0`、`StopNotifyDropped=68`（uptime=126s 关闭收尾窗口出现，50k 活跃快照内为 0）、`Clients=0`、`Spaces=0`。
- server 资源：`goroutines_before=7`、峰值 **50,282**、`after=5`；RSS 峰值 **6,008,252KB（约 5.73GiB）**、HeapAlloc 峰值 6,462,693KB（约 6.16GiB）；FD 收尾 7；整轮累计平均 CPU **0.50 核**；`gc_delta=15`、`total_alloc_kb=8,243,518`；`stop_ms=0`、`stop_err=<nil>`。
- 池写整轮：`WriterPoolWrites=3,451,956`（平均约 36.9µs）、`WriterPoolWriteP50/P95/P99Nanos=11.3/26.6/53.2µs`、`WriterPoolWriteMaxNanos=77.849ms`、`WriterPoolWaitP50/P95/P99Nanos=37.7/151.0/251.7ms`、`WriterPoolWaitMaxNanos=348.144ms`、`WriterPoolWakes=3,429,412`、`CoalescedWakes=72,574`、`WriterPoolBatchRequeues=0`、`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`（活跃写错误=0）、`WriterPoolWriteTimeouts=0`、`WriterPoolOverflowWorkers=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`、`WriterPoolSlowWriters=0`、`WriterPoolPendingClients=0`（末值）。
- `PendingClients`：50k 活跃档快照峰值 5（末值 0）；全轮瞬时峰值 **333**（uptime=90s，`Clients=44,067`，40k→50k 爬坡窗口），全程 `OverflowWorkers=0`；全部 101 个 `SERVER_SNAPSHOT` 中 `server_writer_write_errors=0`、`server_writer_write_close_errors=0`、`server_writer_write_timeouts=0`、`server_writer_overflow_workers=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`。
- 关闭后：driver `clients_total=50,000`→`server_clients=0`、`server_spaces=0`、`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`；server `Clients=0`、`Spaces=0`、`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`。

### 5.4 与 P3 pool4 50k 对照（attempt1 历史）

以下 P3 数值摘自 `docs/performance/writer_pool_p3_50k_2026-12-27.md`（提交 `18d3db2`，同机 4 核 loopback、同负载参数，不同提交/单次运行，仅作量级对照）：

| 指标 | pool4 P3 50k | **pool8 本轮 50k** |
|---|---:|---:|
| 50k ramp_ms | 23,530 | 23,466 |
| driver echo p50/p95/p99 (ms) | 82.312 / 349.874 / 680.405 | 93.428 / 386.176 / **669.017** |
| driver 广播 p50/p95/p99 (ms) | 412.378 / 876.979 / 947.163 | 396.416 / 835.097 / **1,020.602** |
| driver 广播完整率 | 100% (400,000/400,000) | **98.61% (443,756/450,000)** |
| server 50k RSS 峰值（阶段 / 整轮） | 5.50 / 5.58GiB | **5.63 / 5.73GiB** |
| server goroutine 峰值（阶段 / 整轮） | 50,155 / 50,278 | 50,049 / 50,282 |
| server FD | 50,008 | 50,008 |
| server 累计平均 CPU（阶段 / 整轮） | 0.77 / 0.40 核 | 0.78 / 0.50 核 |
| `server_bcast_p99`（阶段 / 整轮） | 543.4ms / 543.4ms | **1,495.8ms / 1,723.985ms** |
| 写耗 p50/p95/p99 (µs) | 11.3 / 26.6 / 73.7 | 11.3 / 26.6 / **53.2**（阶段峰值 61.4） |
| 写耗 max | 50.6ms | **77.8ms** |
| 等待 p50/p95/p99 (ms) | 109.1 / 369.1 / 436.2 | **37.7 / 151.0 / 251.7** |
| 等待 max | 500.2ms | **348.1ms** |
| `WriteErrors / WriteCloseErrors / 活跃错误` | 0 / 0 / 0 | 0 / 0 / 0 |
| `OverflowWorkers / pending 峰值`（50k 阶段 / 全轮瞬时） | 0 / 40 | 0 / 5（全轮瞬时 333） |
| `StopNotifyDropped` | 173 | 68 |

对照要点：

- **端到端**：pool8 50k echo p99 669ms 与 pool4（680ms）接近且略低；广播 p99 1.02s 略高于 pool4（947ms），且 driver 广播完整率未达 100%；端到端中位/低分位与 pool4 同量级（echo p50 更高、广播 p50/p95 更低）。
- **服务端扇出**：pool8 50k `server_bcast_p99` 阶段 1.50s、整轮 1.72s，约为 pool4（543ms）的 2.8–3.2 倍；这是广播尾延迟与窗口完整率失败的首要观测差异。
- **池写/等待**：pool8 写完成 p99 更低（53.2 vs 73.7µs），等待 p50/p95/p99 与 max 显著低于 pool4（251.7ms vs 436.2ms；348.1ms vs 500.2ms），写错误/关闭类错误/超时/溢出均 0；但写 max 更高（77.8ms vs 50.6ms），且 ramp 期间瞬时 pending 333 高于 P3 的 40（未溢出）。
- **资源/收尾**：goroutine/FD 同量级且关闭后归零；RSS 50k 阶段/整轮高于 P3（高约 0.13–0.15GiB，叠加 8 worker 与 GC 波动）；CPU 阶段接近、整轮略高；`StopNotifyDropped=68` 低于 P3（173），仍仅出现在关闭收尾窗口。

### 5.5 硬门禁判定、异常与容量边界（attempt1 历史）

- **通过项**：10 档 loadtest `status=pass`；连接/认证 100%；driver echo 完整率 100%；`ramp_errors/auth_errors/echo_errs/parse_errs/bcast_errors=0`；driver `connect_errors/auth_send_errors/callback_errors=0`；server `auth_errors/server_echo_errors/callback_errors/broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`；writer 池 `WriterPoolWriteErrors=WriterPoolWriteCloseErrors=WriterPoolWriteTimeouts=WriterPoolOverflowWorkers=WriterPoolDrainTimeouts=WriterPoolForceClosed=WriterPoolPanics=WriterPoolSlowWriters=0`、活跃写错误=0、`WriterPoolBatchRequeues=0`、`WriterPoolPendingClients=0`（末值）；关闭后 driver/server `Clients=0`、`Spaces=0`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`。
- **未通过项（决定判定）**：50k 档 driver 广播完整率 **98.61%（443,756/450,000，缺 6,244）< 100%**，违反既有 50k 硬门禁“echo/广播完整率 100%”。**硬门禁判定：未通过（not pass）**。原始证据保留，不隐藏、不降格为仅观测项；虽然服务端上报无广播错误/队列满/失败/丢弃且 `SpaceBroadcastCompleted=199/199`、loadtest stage `status=pass`，仍需复测（延长 hold 或对齐广播窗口）确认该缺口是窗口边界/尾延迟截断还是真实投递缺失；在 100% 完整率复现前不得宣称 pool8 50k 通过容量验证。
- **观测异常**：50k 服务端扇出 p99 1.50s（整轮 1.72s，max 阶段 1.72s/整轮收尾 2.52s）相对 pool4 543ms 明显退化；50k driver 广播 p99 1.02s 略高于 pool4；全轮瞬时 `PendingClients=333`（爬坡窗口，无溢出）；整轮 RSS 5.73GiB 高于 P3 5.58GiB；`StopNotifyDropped=68` 属关闭收尾异步通知丢弃（档位内 0，新观测项非门禁失败）。
- **容量证据而非 SLA**：本轮为同机 4 核/15GiB、loopback、8s/档短 hold、小消息、ws 非 TLS、单次运行、双 Go 进程竞争 CPU/内存的**保守上界容量观测**，不构成生产延迟 SLA；不覆盖真实网络 RTT/TLS 握手、长时间 soak、慢消费者强关等路径。writer 池继续保持 **opt-in 默认关闭（`writer_pool_enabled=false`）**；pool8 50k 在修复/复测广播完整性与扇出尾延迟前不建议启用。

### 5.6 pool8 50k r2 复测（`7aedb87`，**通过硬门禁**，含 `SlowWriters=17` 异常）

> 状态：**通过功能硬门禁**（100% echo/广播、0 错误、活跃 writer 写错误 0、关闭清理归零）；**非门禁异常 `WriterPoolSlowWriters=17`**（17 次单次写 ≥100ms，write max 168.0ms，非写错误/非丢包）。attempt1 失败历史保留于 §5.1–§5.5 与 `*-attempt1-*` 证据；r2 覆盖主证据文件。

#### 5.6.1 环境、命令与证据

- 日期/机器/配置同 §1 与 §5.1：Linux x86_64，Intel N100（4 核），15GiB，同机 loopback，Go 1.27.5；提交 `7aedb87`（工作树干净，未改源码）；`example/config.performance.json` + `-write-model pool -write-workers 8`。
- 变更注入：`7aedb87` 含（1）loadtest 独立进程 ramp 广播窗口收敛修复（`broadcast-settle-timeout` 默认 10s，每档 hold 前等待一轮 fast 客户端收齐并重置窗口，新增约 1–3s/档）；`7aedb87` 同时含 `OutboxQueue` 惰性内存优化与 writer 池分片调度，因此内存/扇出差异不能单独归因于某一项。
- 负载：driver 与 §5.1 attempt1 相同全档 `100,300,1000,2000,5000,10000,20000,30000,40000,50000`、`-hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000`；实际 `time` 用时 **119.7s**（含每档 settle，< server 200s）；server 端口 `18163`、`-server-duration 200s -stats-interval 2s -broadcast-interval 1s`，`duration_ms=200,101` 自然结束，无并发负载/残留进程。

```bash
cd /data/code/git/ws && go build -o /tmp/loadtest-final3 ./scripts/loadtest
/tmp/loadtest-final3 -role server -profile performance -config example/config.performance.json \
  -listen 0.0.0.0:18163 -server-duration 200s -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 8 -out /tmp/wp-p8-50k-r2-server.json > /tmp/wp-p8-50k-r2-server.log 2>&1
/tmp/loadtest-final3 -role client -profile performance -config example/config.performance.json \
  -server-url ws://127.0.0.1:18163/ -mode ramp \
  -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 -hold 8s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-p8-50k-r2-driver.json > /tmp/wp-p8-50k-r2-driver.log 2>&1
```

证据文件（`testdata/bench/`，主文件已更新为 r2）：

- `writer-pool-p8-50k-2026-12-27-{server,driver}.{json,txt}`（r2；sha256：server json `64b3e1db…20eb` / server txt `f0f08d54…82ab` / driver json `e2294982…25bfc7` / driver txt `23dafd51…ef27`）
- `writer-pool-p8-50k-2026-12-27-attempt1-{server,driver}.{json,txt}`（attempt1 历史，sha256 见 §5.1）

#### 5.6.2 driver 各档位端到端结果（r2）

| 档位 | 连接/认证 | ramp_ms | echo 完整率 | echo p50/p95/p99 (ms) | 广播完整率 | 广播 p50/p95/p99 (ms) | 状态 |
|---:|---|---:|---:|---|---:|---|---|
| 100 | 100/100 | 49 | 100% (400/400) | 0.672 / 0.843 / 0.933 | 100% (800/800) | 2.551 / 4.821 / 5.039 | pass |
| 300 | 300/300 | 93 | 100% (1,201/1,201) | 0.448 / 0.666 / 0.816 | 100% (2,400/2,400) | 5.152 / 7.237 / 10.404 | pass |
| 1,000 | 1,000/1,000 | 143 | 100% (4,002/4,002) | 0.270 / 0.408 / 1.654 | 100% (8,000/8,000) | 11.453 / 20.885 / 22.093 | pass |
| 2,000 | 2,000/2,000 | 160 | 100% (8,006/8,006) | 0.256 / 0.427 / 8.557 | 100% (16,000/16,000) | 19.266 / 28.063 / 29.258 | pass |
| 5,000 | 5,000/5,000 | 388 | 100% (20,094/20,094) | 0.318 / 17.754 / 38.330 | 100% (40,000/40,000) | 46.871 / 69.831 / 78.274 | pass |
| 10,000 | 10,000/10,000 | 548 | 100% (40,054/40,054) | 0.315 / 30.545 / 62.202 | 100% (80,000/80,000) | 75.445 / 108.528 / 138.219 | pass |
| 20,000 | 20,000/20,000 | 1,117 | 100% (79,613/79,613) | 0.338 / 65.997 / 114.259 | 100% (160,000/160,000) | 125.627 / 210.890 / 259.112 | pass |
| 30,000 | 30,000/30,000 | 1,127 | 100% (120,386/120,386) | 0.566 / 150.435 / 205.845 | 100% (240,000/240,000) | 171.054 / 313.491 / 363.737 | pass |
| 40,000 | 40,000/40,000 | 1,376 | 100% (161,060/161,060) | 3.008 / 260.691 / 322.316 | 100% (320,000/320,000) | 234.772 / 447.309 / 469.258 | pass |
| 50,000 | 50,000/50,000 | 23,483 | 100% (201,536/201,536) | 122.131 / 450.838 / **704.652** | **100% (400,000/400,000)** | 355.983 / 999.408 / **1,128.309** | pass |

- 全部 10 档 `ramp_errors=auth_errors=echo_errs=parse_errs=bcast_errors=0`；50k 档 `ramp_ms=23,483`、`auth_ms=23,680`、`hold_ms=8,004`；driver 累计收齐 8 轮广播（400,000 = 8×50,000），attempt1 的 9 轮 450,000 窗口缺口在 settle 对齐后不再出现。
- driver 收尾：`clients_total=50000`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=2,334`、`stop_ms=0`、`stop_err=<nil>`、`goroutines_base=5`、`goroutines_after=5`、`heap_after_kb=81,654`、`rss_kb=2,041,192`、`fds=7`、`server_clients=0`、`server_spaces=0`。driver goroutine/RSS/FD 峰值 150,006 / 1,946.5MiB / 50,007，与 attempt1（150,006 / 1,955.7MiB / 50,007）同量级。

#### 5.6.3 server 关键指标与资源（r2）

| 指标 | attempt1（`2068d22`，失败历史） | **r2（`7aedb87`）** | P3 pool4 50k（参考） |
|---|---:|---:|---:|
| 50k driver echo p50/p95/p99 (ms) | 93.428 / 386.176 / 669.017 | **122.131 / 450.838 / 704.652** | 82.312 / 349.874 / 680.405 |
| 50k driver 广播 p50/p95/p99 (ms) | 396.416 / 835.097 / 1,020.602 | **355.983 / 999.408 / 1,128.309** | 412.378 / 876.979 / 947.163 |
| 50k driver 广播完整率 | **98.61% (443,756/450,000)** | **100% (400,000/400,000)** | 100% (400,000/400,000) |
| server 50k 快照 RSS 峰值 | 5.63GiB | **1.22GiB**（1,278,912KB） | 5.50GiB |
| server 整轮 RSS / heap 峰值 | 5.73GiB / 6.16GiB | **1.22GiB / 0.92GiB** | 5.58GiB / — |
| server 50k 快照 heap 峰值 | — | 0.84GiB（877,650KB） | — |
| server goroutine 峰值（50k 快照 / 整轮） | 50,049 / 50,282 | **50,060 / 50,282** | 50,155 / 50,278 |
| server FD（50k 快照 / 收尾） | 50,008 / 7 | **50,008 / 7** | 50,008 / 7 |
| server 阶段/整轮累计平均 CPU（核） | 0.78 / 0.50 | **0.72 / 0.46** | 0.77 / 0.40 |
| `server_bcast_p99`（50k 快照 / 整轮） | 1,495.8 / 1,723.985ms | **833.223 / 833.223ms** | 543.4 / 543.4ms |
| 写耗 p50/p95/p99（µs） | 11.3 / 26.6 / 53.2 | **11.3 / 26.6 / 61.4** | 11.3 / 26.6 / 73.7 |
| 写耗 max | 77.8ms | **168.0ms** | 50.6ms |
| 等待 p50/p95/p99（ms） | 37.7 / 151.0 / 251.7 | **46.1 / 218.1 / 302.0** | 109.1 / 369.1 / 436.2 |
| 等待 max | 348.1ms | **575.6ms** | 500.2ms |
| `WriteErrors / WriteCloseErrors / 活跃错误` | 0 / 0 / 0 | **0 / 0 / 0** | 0 / 0 / 0 |
| `SlowWriters / OverflowWorkers / pending 峰值` | 0 / 0 / 5（全轮 333） | **17 / 0 / 20（全轮 20）** | 0 / 0 / 40 |

- r2 50k 阶段快照（uptime 112–120s，5 个 `Clients=50,000` 样本）：RSS 峰值 1.22GiB、heap 峰值 0.84GiB、goroutine 峰值 50,060、FD 50,008、累计平均 CPU 0.72 核；`server_bcast_p95/p99/max=596.437/833.223/1,060.750ms`；`server_writer_write_p50/p95/p99/max=11.264/26.624/61.440µs / 167.995ms`；`server_writer_wait_p50/p95/p99/max=46.137/218.104/301.990ms / 575.616ms`；`pending` 峰值 20，`global_queued_bytes` 峰值 1,368B。
- 整轮 summary：`duration_ms=200,101`、`stop_reason=duration`、`auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=200`、`broadcast_submitted=200`、`broadcast_errors=0`、`SpaceBroadcastCompleted=200`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastBatches=944`、`SpaceBroadcastWorkerDrains=1,144`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`StopRemainingClients=0`、`StopNotifyDropped=0`、`Clients=0`、`Spaces=0`。
- 整轮资源：`goroutines_before=7`、峰值 50,282、`after=5`；`rss_peak_kb=1,279,040`（1.22GiB）、`heap_peak_kb=966,275`（0.92GiB）、`fds=7`；`gc_delta=31`、`total_alloc_kb=3,741,224`；`stop_ms=0`、`stop_err=<nil>`。
- 整轮池写：`WriterPoolWrites=3,336,936`（平均约 53.0µs）、`WriterPoolWriteP50/P95/P99Nanos=11.3/26.6/61.4µs`、`WriteMax=167.995ms`、`WaitP50/P95/P99=46.1/218.1/302.0ms`、`WaitMax=575.616ms`、`WriterPoolWakes=3,339,162`、`CoalescedWakes=47,807`、`BatchRequeues=0`、`WriteErrors=WriteCloseErrors=WriteTimeouts=OverflowWorkers=DrainTimeouts=ForceClosed=Panics=0`、`PendingClients=0`、**`SlowWriters=17`**。
- **`SlowWriters=17` 追踪**：`writer_pool.go:34-36` 定义软时间片 `writerPoolSoftSlice = 100ms`，`writer_pool.go:513-524` 在单次 `recordWrite` 耗时 `>=100ms` 时累加 `slowWriters`；`server.json` 快照显示首次出现在 uptime 96,005ms（`Clients=44,941`，值 1），uptime 112,001ms（`Clients=50,000`）升至 17 后不再增加；与 `WriteMax=167.995ms` 一致，`WriteTimeouts=0`、`WriteErrors=0`、driver 完整率 100%。属**非门禁异常/慢写软信号**，需后续定位（可能为关闭/爬坡/调度抖动），不应静默视为 0；本轮按任务定义的硬门禁（100% 完整率、0 错误、活跃写错误 0、清理）判通过。

#### 5.6.4 硬门禁判定与窗口边界结论（r2）

- **通过项**：10 档 `status=pass`；连接/认证 100%；driver echo/广播 100%；`ramp_errors/auth_errors/echo_errs/parse_errs/bcast_errors=0`；driver `connect_errors/auth_send_errors/callback_errors=0`；server `auth_errors/server_echo_errors/callback_errors/broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`；writer 池 `WriterPoolWriteErrors=WriterPoolWriteCloseErrors=WriterPoolWriteTimeouts=WriterPoolOverflowWorkers=WriterPoolDrainTimeouts=WriterPoolForceClosed=WriterPoolPanics=0`、活跃写错误 0、`PendingClients=0`；关闭后 driver/server `Clients=0`、`Spaces=0`、`goroutines_after=5`、`fds=7`、`stop_err=<nil>`。
- **异常项**：`WriterPoolSlowWriters=17`（非门禁，见 §5.6.3）。按 P3/pool8 旧文档曾将 `SlowWriters=0` 并入“全部错误/溢出计数全 0”的严格表述，本轮不能写 0，须如实记为 17；但它是慢写软信号而非错误/丢包，且 hook `writer_pool.go:522-524` 仅按单次写耗时阈值计数。
- **attempt1 失败归因（窗口边界）**：attempt1 期望 9 轮（450,000）但只收 443,756（缺 6,244 ≈ 单轮 12.5%），同期服务端 `SpaceBroadcastCompleted=199/199`、`broadcast_errors=0`、`SpaceBroadcastQueueFull/Failed=0`、`WriteErrors=0`，且 50k 服务端广播尾延迟 p99 1.50s 已超过 1s 广播间隔；r2 在引入每档广播收敛后期望 8 轮并 100% 收齐 400,000/400,000，无缺失、driver `status=pass`。据此可判定 attempt1 的缺口来自 **loadtest 阶段窗口边界/广播尾部未收敛截断**，不是服务端丢消息；但 attempt1 历史判定仍保留“未通过”不篡改。
- **与 pool4 50k 对照**：r2 pool8 端到端 echo p99（704.7ms）与 P3 pool4（680.4ms）接近；广播 p99（1,128.3ms）高于 pool4（947.2ms），服务端 `server_bcast_p99`（833.2ms）高于 P3（543.4ms）但低于 attempt1（1,495.8ms）；写等待 p99（302.0ms）低于 pool4（436.2ms），写耗 p99（61.4µs）低于 pool4（73.7µs）但 write max（168.0ms）与 wait max（575.6ms）更高；RSS/heap 明显低于 attempt1 与 P3（含 `7aedb87` 惰性队列/分片调度贡献）。pool8 50k 现可视为通过容量/功能硬门禁，但 `SlowWriters=17` 与更高的广播尾延迟需在独立主机/长稳前继续观察；writer 池继续保持 opt-in 默认关闭。
