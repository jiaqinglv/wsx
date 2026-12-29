# Writer 池慢消费者隔离矩阵验证（2026-12-27）

> 状态：**通过（3/3 用例；快速 cohort 硬门禁全部通过；后续压力用例 §5 已触发有界溢出与强制关闭路径且快速 cohort 仍 100% pass）**。在 `pool4`/`pool16` 下以 5% stall 与 10% slow(100ms) 真实读阻塞/延迟模拟慢消费者，3 个用例的快速 cohort 均保持 echo/广播 100% 完整、0 错误、stage `pass`；服务端 `WriterPoolWriteErrors/WriteTimeouts/OverflowWorkers/DrainTimeouts/ForceClosed/PendingClients=0`、`SpaceBroadcastQueueFull/Failed=0`，关闭后 `Clients=0`、`Spaces=0`、`StopNotifyDropped=0`、goroutine/FD 回收正常（server `goroutines_after=5/fds=7`，driver `goroutines_after=5/fds=7`）。需如实说明：初始 3 个短时（5s hold）小消息用例未触发溢出/强制关闭，验证的是“慢 cohort 不拖累快速 cohort + 清理回收 + 计数隔离”；**后续 §5 压力用例（25 stall + 1MiB 慢 echo + max_queued_bytes=2MiB/slow_consumer_max_drops=1）已实测触发 `OverflowWorkers=4`、`ForceClosed=20/24`、`DrainTimeouts=20/24`，快速 cohort 仍 100% pass**。
>
> **2026-12-29 后续状态更新（追加，不覆盖 2026-12-27 原始记录）**：完整 `0/1/5/10% × workers 1/4/8/16` 矩阵已由 [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md) 于 2026-12-29 实测 **16/16 PASS**（10k 连接、5s hold、64B 小消息、本地 loopback；默认矩阵未触发溢出/强制关闭），证据 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/`；本文 §4/§5.4 “未覆盖完整矩阵/不是 5–10% 慢连接矩阵”为 2026-12-27 时点边界，5–10% 大消息慢消费者仍待专项评估；外部真实网络/TLS/长稳与独立 driver 复核仍为未完成项。

## 1. 环境与模型

- 日期：2026-12-27；机器：Linux x86_64，Intel N100（4 核），15GiB 内存，本机 loopback，Go 1.27.5。
- 配置：`example/config.performance.json`（ws、`max_connections=50000`、异步空间广播、`send_queue_size=1024`、`max_queued_bytes=134217728`、`slow_consumer_max_drops=128`、`max_concurrent_on_connect=1024`（2026-12-27 已由 256 调高以覆盖高突发认证；慢消费者三用例仅 16 ramp-workers，未触发该上限）、`stop_notify_mode=async`）；服务端仅通过 `-write-model pool -write-workers {4|16}` 覆盖 writer 模型。
- 慢消费者模拟（`scripts/loadtest`）：driver 按 `-slow-consumer-ratio` 从连接 0 开始将对应比例连接的回调设为慢消费者；`-slow-consumer-mode stall` 在收到非认证确认消息时阻塞回调（客户端读循环停止读取，向服务端写路径施加 TCP 背压）；`-slow-consumer-mode slow -slow-consumer-delay 100ms` 在回调内逐条延迟 100ms 后读取。慢 cohort 与快速 cohort 分别独立统计（`STAGE_COHORT`、`slow_*` 计数器）。
- 负载：单档 `10000` 连接，`-mode ramp -stages 10000 -hold 5s -send-interval 2s -broadcast-interval 1s -ramp-workers 16 -source-ips 127.0.0.5`；10k 单源 IP 端口足够（`ip_local_port_range=32768-60999`）。
- 统计口径：driver 延迟与完整率只统计快速 cohort（`fast_*`），慢 cohort 单独输出 `slow_*`；服务端快照/最终报告来自 `-stats-interval 2s` 与 `SERVER_FINAL`/selected stats。

### 1.1 运行命令

```bash
# 通用 server（端口/worker 按用例替换）
/tmp/loadtest-p3 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18111 -server-duration 40s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/sc-server.json

# 通用 driver（端口与 slow 参数按用例替换）
/tmp/loadtest-p3 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18111/ \
  -mode ramp -stages 10000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -source-ips 127.0.0.5 \
  -slow-consumer-ratio 0.05 -slow-consumer-mode stall \
  -out /tmp/sc-driver.json
```

三用例参数：
- A `slow-stall5-pool4`：`-slow-consumer-ratio 0.05 -slow-consumer-mode stall`，server `-write-workers 4`（端口 18111）
- B `slow-delay10-pool4`：`-slow-consumer-ratio 0.10 -slow-consumer-mode slow -slow-consumer-delay 100ms`，server `-write-workers 4`（端口 18112）
- C `slow-stall5-pool16`：`-slow-consumer-ratio 0.05 -slow-consumer-mode stall`，server `-write-workers 16`（端口 18113）

证据文件（`testdata/bench/`，每用例 server/driver 的 json 与 txt 原始报告）：
- `writer-pool-slow-consumer-2026-12-27-slow-stall5-pool4-{server,driver}.{json,txt}`
- `writer-pool-slow-consumer-2026-12-27-slow-delay10-pool4-{server,driver}.{json,txt}`
- `writer-pool-slow-consumer-2026-12-27-slow-stall5-pool16-{server,driver}.{json,txt}`

## 2. 三用例结果

| 用例 | worker | 慢比例/模式 | 档位状态 | 快速 cohort echo | 快速 cohort 广播 | 快速 echo p99 / 广播 p99 | 慢 cohort 计数 | driver goroutine 峰值/收尾 | driver RSS 峰值 / FD | driver 收尾 |
|---|---:|---|---|---|---|---|---|---|---|---|
| `slow-stall5-pool4` | 4 | 5% stall | pass（10,000/10,000 认证） | 100%（23,744/23,744） | 100%（38,000/38,000） | 51.1ms / 108.6ms | 500 慢连接；echo 发送 1,250 / 收到 0；广播收到 0；send_err 0 | 30,006 / 5 | 371,880KB / 10,007（收尾 7） | close_ms=424，err=0 |
| `slow-delay10-pool4` | 4 | 10% slow 100ms | pass（10,000/10,000 认证） | 100%（22,508/22,508） | 100%（36,000/36,000） | 53.2ms / 110.7ms | 1,000 慢连接；echo 发送 2,501 / 收到 2,485；广播收到 5,000；send_err 0 | 30,006 / 5 | 392,592KB / 10,007（收尾 7） | close_ms=459，err=0 |
| `slow-stall5-pool16` | 16 | 5% stall | pass（10,000/10,000 认证） | 100%（23,733/23,733） | 100%（38,000/38,000） | 35.5ms / 107.8ms | 500 慢连接；echo 发送 1,250 / 收到 0；广播收到 0；send_err 0 | 30,006 / 5 | 394,856KB / 10,007（收尾 7） | close_ms=437，err=0 |

说明：
- 三用例 `STAGE` 均为 `auth_ok=10000`、`auth_errors=0`、`connect_errors=0`、`callback_errors=0`、`slow_send_errors=0`、`parse_errs=0`；`STAGE_COHORT` 中快速 cohort 的 echo/广播计数与 `STAGE_LOAD` 完全一致，慢 cohort 消息未混入快速统计。
- stall 模式慢连接在收到首条业务消息后阻塞读循环，故 `slow_*_recv=0` 属于设计预期（服务端写路径对慢连接施加背压）；`slow-delay10` 的 1000 条慢连接在 100ms 延迟下仍收到 5,000 条广播，echo 发送 2,501 与收到 2,485 的 16 条差值来自 driver 结束统计边界，非服务端写错误（服务端 `write_errors=0`）。

### 2.1 服务端 writer 池与门禁计数（三用例最终报告）

| 用例 | worker | RSS 峰值 | goroutine 峰值 / 收尾 | FD 收尾 | CPU 累计平均（核） | `server_bcast` p99 / max | 写 p50/p95/p99 (µs) / max | 等待 p50/p95/p99 / max | Coalesced / Requeues | 全部错误/溢出计数 |
|---|---:|---:|---|---:|---:|---|---|---|---|---|
| A `slow-stall5-pool4` | 4 | 1.08GiB | 10,040 / 5 | 7 | 0.21 | 95.2ms / 95.2ms | 11.3 / 36.9 / 73.7µs / 25.7ms | 23.1 / 54.5 / 75.5ms / 90.7ms | 1,201 / 0 | 全 0 |
| B `slow-delay10-pool4` | 4 | 1.07GiB | 10,049 / 5 | 7 | 0.21 | 115.3ms / 115.3ms | 11.3 / 36.9 / 61.4µs / 21.4ms | 27.3 / 62.9 / 75.5ms / 111.4ms | 1,533 / 0 | 全 0 |
| C `slow-stall5-pool16` | 16 | 1.03GiB | 10,109 / 5 | 7 | 0.20 | 163.9ms / 163.9ms | 13.3 / 45.1 / 61.4µs / 26.4ms | 0.4 / 23.1 / 31.5ms / 52.0ms | 281 / 0 | 全 0 |

“全部错误/溢出计数”指 `WriterPoolWriteErrors=0`、`WriterPoolWriteTimeouts=0`、`WriterPoolPanics=0`、`WriterPoolOverflowWorkers=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolSlowWriters=0`、`WriterPoolPendingClients=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`。三用例关闭后均为 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`StopNotifyDropped=0`、`stop_err=<nil>`、`stop_ms=0`。

## 3. 发现

1. **快速 cohort 隔离成立**：5% stall 与 10% slow(100ms) 下，快速 cohort echo/广播完整率均 100%，无错误、无发送失败，driver stage 均 `pass`；慢 cohort 的 `slow_*` 计数独立且未污染快速索引/延迟统计。
2. **worker 数影响池调度而非快速完整率**：`pool16` 相比 `pool4`（同为 5% stall）等待 p99 从 75.5ms 降到 31.5ms、max 从 90.7ms 降到 52.0ms，写完成 p99 61.4µs vs 73.7µs，`CoalescedWakes` 从 1,201 降到 281；两者快速 cohort 完整率同为 100%，说明本轮慢连接未阻塞服务端写 worker（写路径未阻塞在慢连接 socket 上）。
3. **有界溢出/强制关闭路径未被触发**：5s hold + 小 JSON 消息（每连接约 5 条广播与 2–3 条 echo）不足以填满 `send_queue_size=1024`/`max_queued_bytes=128MiB` 或让内核对 stall 连接写阻塞返回超时，因此服务端未触发 `ForceClosed`/`DrainTimeouts`/`OverflowWorkers`；慢连接在 hold 期间仍保持连接，最终随 driver 正常关闭或 server 到时关闭而回收。结论只能说明**短时慢消费者未拖累快速 cohort 且清理干净**，不能据此宣称已验证溢出隔离/强制关闭。
4. **清理与回收**：三用例 driver 与 server 收尾均无 goroutine/FD 残留（driver `goroutines_after=5`、`fds=7`；server `goroutines_after=5`、`fds=7`），`StopNotifyDropped=0`。

## 4. 限制与后续

- 限制：本机 4 核 loopback、同机双进程、10k 单源 IP、5s 短时 hold、小消息体；仅覆盖 3 个用例（5% stall pool4/pool16、10% slow100ms pool4），不代表完整 0/1/5/10% × workers 1/4/8/16 矩阵，也未覆盖长时间长稳与真实网络 RTT/TLS（性能配置为 ws）。（**2026-12-29 更新**：完整 16 组矩阵已实测 16/16 PASS，见 [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md)；本条保留 2026-12-27 时点表述。）
- 为覆盖有界溢出/强制关闭路径，后续需增加慢消费者测试压力：更长 hold/soak、更大广播/echo 消息体以尽快填满 `send_queue_size`/`max_queued_bytes`，或使用更小的队列预算配置，并检查 `WriterPoolForceClosed`、`DrainTimeouts`、慢连接关闭耗时与快速 cohort 延迟/完整率；同时关注 `OnAuth` 并发上限在更高爬坡并发下的拒绝风险（本轮 16 ramp-workers 认证 100% 通过，未触发）。**该后续已按 §5 完成：10k/pool4/pool16 压力用例均触发 `OverflowWorkers`/`ForceClosed`/`DrainTimeouts`，快速 cohort 100% pass。**
- 本轮 3 用例无失败；无源码修改。


## 5. 压力验证：有界溢出与强制关闭路径（2026-12-27 补充）

> 状态：**通过（2/2 压力用例；快速 cohort echo/广播 100%、4 错误、stage `pass`；服务端实测 `WriterPoolOverflowWorkers=4`（快照峰值）、`WriterPoolForceClosed=20/24`、`WriterPoolDrainTimeouts=20/24`）**。本轮补齐 §4 未覆盖的路径：大慢 echo 填满慢连接发送缓冲/队列，`slow_consumer_max_drops=1` 触发异步关闭，关闭排空 1s 超时后强制关闭连接；有界溢出 worker 在慢写阻塞期间被拉起并在收尾回收至 0。

### 5.1 临时配置与参数

在 `example/config.performance.json` 基础上仅通过临时文件 `/tmp/writer-pool-stress-config.json` 覆盖两项（**未修改** `example/config.performance.json`）：

```diff
-  "max_queued_bytes": 134217728,
+  "max_queued_bytes": 2097152,
-  "slow_consumer_max_drops": 128,
+  "slow_consumer_max_drops": 1,
```

- 其余字段与 `example/config.performance.json` 完全一致（`send_queue_size=1024`、`write_timeout_seconds=10`、`space_broadcast_async_enabled=true`、`max_total_queued_bytes=2147483648` 等）。
- `scripts/loadtest` 新增 `-echo-payload-size`（默认 64）、`-broadcast-payload-size`（默认 64，不附加 pad 时保持既有广播基础 JSON）与 `-slow-echo-payload-size`（默认 0=沿用 echo size），范围均为 `0..1048576` 且校验/单测已覆盖。压力用例：快速客户端 echo 维持 64B，仅慢消费者连接 echo 使用 `1048576`B。
- 慢消费者比例取 `0.0025`（10,000 连接中确定性选中 **25** 个 stall 连接）：足以占满 `pool16` 的 16 个基础 worker + 4 个溢出 worker，同时避免 5%/10% 大面积慢写饱和全部 worker 导致快速 cohort 饥饿（试跑 5% stall + 128KiB 慢 echo 时快速 echo 完整率降至 38.89%、`send_errors=193708`；试跑 25 stall 且 `slow_consumer_max_drops=4` 时小广播入队会清零连续丢弃计数，慢连接未关闭，快速 echo 86.51% 且 stage fail）。本轮以 25 个慢连接 + 单次丢弃即隔离验证有界溢出/强制关闭与快速隔离可同时成立。
- 安排：`-mode ramp -stages 10000 -hold 25s -send-interval 1s -broadcast-interval 1s -ramp-workers 16 -source-ips 127.0.0.5`；两用例**串行**运行，server `-server-duration 45s -stats-interval 1s`（每个用例实际约 45s，未超过 60s），无残留进程。

运行命令（端口 18131/18132 分别对应 pool4/pool16）：

```bash
# server（以 pool4 为例；pool16 替换端口与 -write-workers 16）
/tmp/loadtest-stress -role server -profile performance \
  -config /tmp/writer-pool-stress-config.json \
  -listen 0.0.0.0:18131 -server-duration 45s \
  -stats-interval 1s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out testdata/bench/writer-pool-slow-consumer-stress-2026-12-27-stall25-pool4-server.json

# driver（pool16 替换 server-url 端口）
/tmp/loadtest-stress -role client -profile performance \
  -config /tmp/writer-pool-stress-config.json \
  -server-url ws://127.0.0.1:18131/ \
  -mode ramp -stages 10000 -hold 25s \
  -send-interval 1s -broadcast-interval 1s -ramp-workers 16 \
  -source-ips 127.0.0.5 \
  -echo-payload-size 64 -slow-echo-payload-size 1048576 \
  -slow-consumer-ratio 0.0025 -slow-consumer-mode stall \
  -out testdata/bench/writer-pool-slow-consumer-stress-2026-12-27-stall25-pool4-driver.json
```

证据文件（`testdata/bench/`）：
- `writer-pool-slow-consumer-stress-2026-12-27-stall25-pool4-{server,driver}.{json,txt}`
- `writer-pool-slow-consumer-stress-2026-12-27-stall25-pool16-{server,driver}.{json,txt}`

### 5.2 结果

| 用例 | worker | 档位状态 | 快速 cohort echo | 快速 cohort 广播 | 快速 echo p99 / 广播 p99 | 慢 cohort | 溢出峰值 / 收尾 | WriteErrors / WriteTimeouts | DrainTimeouts / ForceClosed | Pending / Overflow 收尾 | Clients / Spaces 收尾 | server goroutine 峰值/收尾、FD | driver goroutine 峰值/收尾、FD | Stop |
|---|---:|---|---|---|---|---|---|---:|---|---|---|---|---|---|---|
| `stall25-pool4` | 4 | pass（10,000/10,000 认证） | 100%（249,330/249,330） | 100%（239,400/239,400） | 1.81s / 2.04s | 25 stall；echo sent 124 / recv 0；bcast recv 0；slow_send_err 501 | 4（快照 9–31s）/ 0 | 24 / 13 | 20 / 20 | 0 / 0 | 0 / 0 | 10,265 / 5、7 | 30,006 / 5、7 | `stop_ms=0`，`stop_err=<nil>`，`StopRemainingClients=0` |
| `stall25-pool16` | 16 | pass（10,000/10,000 认证） | 100%（249,605/249,605） | 100%（239,400/239,400） | 1.21s / 1.42s | 25 stall；echo sent 122 / recv 0；bcast recv 0；slow_send_err 504 | 4（快照 15–37s）/ 0 | 25 / 4 | 24 / 24 | 0 / 0 | 0 / 0 | 10,277 / 5、7 | 30,006 / 5、7 | `stop_ms=0`，`stop_err=<nil>`，`StopRemainingClients=0` |

补充计数：
- 两用例 `STAGE` 均为 `auth_ok=10000`、`auth_errors=0`、`connect_errors=0`、`callback_errors=0`（driver 收尾 `callback_errors=25` 仅慢连接关闭回调）、`fast cohort send_errors=0`、`broadcast_errors=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`。server `server_echo_errors=25` 为慢连接队列预算超限的入队拒绝（每慢连接一次隔离），不计入快速 cohort。
- 两用例 `WriterPoolSlowWriters=21/25`、写最大耗时约 2.02s/2.04s、等待最大耗时约 2.27s/1.42s；driver RSS 峰值约 482MB/489MB、server RSS 峰值约 1.74GiB/1.78GiB；driver `close_ms=445/427`、收尾 `goroutines_after=5`、`fds=7`。
- pool16 `StopNotifyDropped=459`（`stop_notify_queue_size=4096` 在 10k 集中关闭时的异步通知丢数），`stop_err=<nil>`、`Clients=0`、`Spaces=0`；pool4 为 0。

### 5.3 发现

1. **有界溢出与强制关闭路径已实测触发**：25 个慢连接在 1MiB echo 下填满发送缓冲/2MiB 队列预算，`slow_consumer_max_drops=1` 首次入队失败即触发异步关闭；写 worker 被阻塞写占住，watchdog 在基础 worker 全部忙且存在 pending client 时拉起溢出 worker（快照峰值 `WriterPoolOverflowWorkers=4`），关闭排空 1s 超时触发 `DrainTimeouts`/`ForceClosed`（pool4 20/20、pool16 24/24），写超时 13/4、写错误 24/25 均有界且只对应慢连接，收尾 `OverflowWorkers=0`、`PendingClients=0`。
2. **快速 cohort 隔离成立**：慢写阻塞/强制关闭期间快速连接 echo/广播完整率保持 100%、0 发送错误、stage `pass`；慢队列计数独立未污染快速指标。
3. **溢出 worker 回收观测**：慢连接全部隔离后，`WriterPoolPendingClients`/`BusyWorkers`/`ActiveClients` 已回到 0，但快照中 `WriterPoolOverflowWorkers` 仍保持 4，直到 driver 关闭连接后才在收尾变为 0。定位候选：`writer_pool.go:258-278` 溢出 worker 空闲等待 50ms 期间，持续到达的唤醒信号（`case <-s.wake: continue`）会重置空闲计时，快速连接的均匀错开 echo 使唤醒近乎连续，导致溢出 worker 长期驻留（不增加活跃写占用的 worker 数，`BusyWorkers=0`）。收尾可回收至 0，不阻断关闭；作为后续优化观测记录（本轮未修改根包代码）。
4. **隔离阈值取舍**：`slow_consumer_max_drops` 需为 1 才能在“广播小消息成功入队清零连续丢弃计数”的场景下可靠隔离慢连接；`max_queued_bytes` 应仅约束大消息慢连接而保留 `send_queue_size`/小消息预算，否则快速连接在慢写阻塞期间也可能被误隔离。

### 5.4 限制

- 本轮压力用例仅覆盖 2 个用例（25 个 stall 慢连接 + 1MiB 慢 echo，`max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`，pool4/pool16），不是 5–10% 慢连接矩阵；5–10% 大慢 echo 在 4/16 worker 池下会饱和全部 worker，快速 cohort 隔离不成立，需配合更高溢出上限/写超时/独立 driver 进一步评估。（**2026-12-29 更新**：64B 小消息完整 16 组矩阵已 16/16 PASS；5–10% 大消息慢消费者边界仍待专项评估，不将小消息矩阵外推为大消息结论。）
- 压力为 25s hold、单机 loopback 双进程、ws 明文；未覆盖长稳 soak、TLS、真实网络 RTT、`WriterPoolPanics` 故障注入与不同 `writer_pool_overflow_workers` 取值组合。
- 广播 payload 未放大（保持默认基础 JSON），大消息压力集中在慢消费者 echo 路径；`slow_send_errors` 属慢 cohort（隔离关闭导致），按设计不计入快速门禁。
- 本轮仅修改 `scripts/loadtest`（payload 大小控制与测试/README）并新增证据文件；未修改根包代码或 `example/config.performance.json`。
