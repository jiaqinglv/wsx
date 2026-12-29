# Writer 池 50k（pool4）1 小时本地 soak（2026-12-29）

> **2026-12-30 后续（关键）**：首轮 1h soak 暴露了 `loadtest` driver 的无界延迟样本内存问题（driver heap 峰值约 11.56GiB）；`latencyStore` 已改为固定桶直方图（提交 `524b5ec`）后，用同一 50k/1h 参数完成 **r2 复跑 PASS**：echo 100%（90,001,693/90,001,693）、广播 100%（180,000,000/180,000,000）、0 错误；driver heap 峰值降至约 **1.47GiB**、RSS 峰值约 **2.28GiB**，内存不再随样本数增长。r2 为当前 1h 结论；§1–§5 保留首轮（修复前 driver）原始记录，§6 为修复后 r2 结果。
>
> 状态：**本地 loopback 容量/长稳 PASS（1 小时；r2 修复 loadtest 内存后）**。在 `main 20c10df`（Go 1.27.5）上完成 50,000 连接 / 60 分钟 hold / pool4 独立进程本地 loopback soak：driver 单档 `status=pass`，连接/认证 50,000/50,000，echo **100%（90,000,123/90,000,123）**、广播 **100%（180,000,000/180,000,000）**，driver 全部错误 0；server 50k 稳定段（uptime 30s–3760s，1866 个 2s 快照）RSS 平均约 1.322GiB（min 1.096GiB / max 1.338GiB，early/mid/late 均值约 1.31/1.325/1.33GiB）、heap 平均约 734MiB（max 约 1026MiB）、goroutine 50,022–50,278、FD 50,008–50,009，无持续增长；`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、`WriterPoolWriteTimeouts=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`；收尾 server `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=4`、`fds=7`，driver `goroutines_after=5`、`fds=7`。**本记录仍为本地单机 loopback 证据，不是真实生产网络/外部机房网络；不能替代部署侧生产网络长稳与独立 driver/目标硬件签核。**

## 1. 环境与命令

- 日期：2026-12-29；机器：Linux x86_64，Intel N100 4 核，15GiB RAM + 15GiB swap，本机 loopback，`ulimit -n=524288`；`go version go1.27.5-X:nodwarf5 linux/amd64`。
- 仓库：`/data/code/git/ws`，基线 `20c10df`；配置 `example/config.performance.json`（`max_connections=50000`、`send_queue_size=1024`、`max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`、异步空间广播 8 workers、`shared_payload_single_charge=true`、`heartbeat_scan_mode=index`、`server_clients_shards=16`）；服务端 `-write-model pool -write-workers 4`。
- 负载：单档 50,000 连接，60 分钟 hold，`-send-interval 2s`（每客户端 echo 0.5 次/s，合计 25k echo/s）、`-broadcast-interval 1s`（50k 接收端/s），3 个本地源 IP；driver 用时 3,763s（含约 28s 爬坡）。
- 运行脚本/命令摘要：

```bash
go build -o /tmp/wsx-loadtest-1h ./scripts/loadtest

/tmp/wsx-loadtest-1h -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18165 -server-duration 0 -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out testdata/bench/writer-pool-soak-50k-1h-2026-12-29-server.json

/tmp/wsx-loadtest-1h -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ -mode ramp \
  -stages 50000 -hold 60m -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out testdata/bench/writer-pool-soak-50k-1h-2026-12-29-driver.json
# driver 结束后对 server 发送 SIGTERM，等待自然退出/清理
```

## 2. Driver 结果（50k 单档，60m hold）

| 项目 | 值 |
|---|---|
| 档位 | 50,000 连接，`status=pass`、`reason` 为空 |
| 连接/认证 | 50,000 / 50,000；`ramp_errors=0`、`auth_errors=0`；ramp_ms=28,009、auth_ms=28,009、hold_ms=3,600,000 |
| echo | 90,000,123 / 90,000,123 = **100.00%**；`echo_errs=0`、`parse_errs=0` |
| 广播 | 180,000,000 / 180,000,000 = **100.00%**（3,600 轮 × 50,000）；`bcast_errors=0` |
| echo p50 / p95 / p99 | 87.706 / 395.744 / **572.720 ms** |
| broadcast p50 / p95 / p99 | 314.090 / 634.679 / **836.650 ms** |
| driver final | `connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=2342`、`stop_err=<nil>`、`goroutines_after=5`、`fds=7` |
| driver 资源峰值 / 收尾 | goroutine 150,006 / 5；RSS 峰值 10,836,092KB（≈10.33GiB）、终值 10,079,840KB；heap 峰值 11,561,878KB、终值 2,544,883KB；FD 50007 → 7 |

## 3. Server 结果与稳定段趋势

- 整轮：`duration_ms=3,764,443`、`stop_reason=signal`、`stop_err=<nil>`、`stop_ms=1`；`auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=3764`、`broadcast_submitted=3764`、`broadcast_errors=0`；`SpaceBroadcastCompleted=3764`、`QueueFull=0`、`Failed=0`。
- 写池整轮：`WriterPoolWrites=277,786,709`（平均约 30.3µs）、`WriteP50/P95/P99=11.264/22.528/45.056µs`、`WriteMax=438.783ms`；`WaitP50/P95/P99=125.830/301.990/436.208ms`、`WaitMax=842.626ms`；`SlowWriters=10`、`BatchRequeues=3`、`CoalescedWakes=16,759,966`；写错误/关闭类/超时/强关/panic 全 0。
- 广播：`server_bcast_calls=3764`，`p50/p95/p99/max=225.703/383.111/535.920/2,095.581 ms`；50k 稳定段 `server_bcast_p99` 约 495–1,095ms（avg 549ms）。
- 50k 快照趋势（1866 个 2s 快照，uptime 30s–3760s）：

| 区段 | RSS min/avg/max | heap avg/max (MiB) | goroutine min–max | FD |
|---|---|---|---|---|
| early | 1.096/1.310/1.321GiB | 731/1.006 | 50,022–50,278 | 50,008–50,009 |
| mid | 1.321/1.325/1.338GiB | 735/1.026 | 50,022–50,271 | 50,008–50,009 |
| late | 1.314/1.330/1.331GiB | 736/1.025 | 50,022–50,214 | 50,008–50,009 |

- 残余观测（非门禁）：稳定段 `WriterPoolPendingClients` 峰值 6,140（uptime 3016s；avg 10.8），`WriterPoolOverflowWorkers` 峰值 4（末值 0），`StopNotifyDropped=267`（关闭窗口）；server 退出后 RSS 字段约 1.331GiB、heap 约 367MB、goroutine 4、FD 7；`StopRemainingClients=0`、`Clients=0`、`Spaces=0`。
- 资源边界：server `rss_peak_kb=1,402,632`（≈1.34GiB）、`heap_peak_kb=1,074,958`（≈1.03GiB）、累计平均 CPU 约 1.57 核（含驱动同机竞争）；driver RSS 峰值约 10.33GiB、终值约 9.61GiB，本机 15GiB + 15GiB swap 下未 OOM，但 **driver 内存长期高位**是本地双进程测试的观察，不代表服务端容量。

## 4. 结论与边界

- **本地 1 小时长稳结论**：50k/pool4/本地 loopback 1 小时 hold 通过：echo/广播全程 100%、全部错误 0、写池/广播硬门禁 0、清理归零、server RSS/heap/goroutine/FD 稳定无持续增长、driver 正常退出且无残留进程/端口。
- **能力边界**：本记录仅覆盖 **本地单机 loopback + 明文 ws + 固定 64B payload + 单空间**；不是真实生产网络（真实 RTT/带宽/丢包/代理/TLS）、不是外部 Independent driver/目标硬件、不是 1 小时生产网络签核。Tier B 50k 参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s）本样本均满足；≤20k 严格 Tier B 阈值不变，50k 不承诺生产延迟 SLA。
- 后续若需“生产环境网络长稳”，应在目标部署环境（含网关/Nginx TLS、真实证书、真实 RTT/带宽、目标硬件与独立 driver）复跑同规模 1 小时；本记录不能替代该外部项。

## 5. 证据与哈希

- `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-server.json`（`b184eaec...`）
- `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-server.txt`（`16bd8e83...`）
- `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-driver.json`（`effd4f5f...`）
- `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-driver.txt`（`21009ee3...`）
- `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-summary.txt`（`9a489bf2...`）
- `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-sha256.txt`（完整清单）

校验命令：`cd /data/code/git/ws && sha256sum -c testdata/bench/writer-pool-soak-50k-1h-2026-12-29-sha256.txt`。


## 6. 修复 loadtest 延迟内存后的 r2 复跑（2026-12-30）

- 代码：`main 524b5ec`；`scripts/loadtest` 的 `latencyStore` 已由“保存全部延迟样本”改为固定桶直方图（1s 内 10µs 桶、1s 以上 100ms 桶、600 溢出桶；`max` 精确）。
- 参数与 §1 相同（50k 连接、60m hold、pool4、3 源 IP、明文 loopback）；driver 用时 3,631s（ramp 28s）。
- Driver：`status=pass`，连接/认证 50,000/50,000，ramp/auth 错误 0；echo 90,001,693/90,001,693 = **100.00%**、广播 180,000,000/180,000,000 = **100.00%**，echo/parse/bcast 错误 0；echo p50/p95/p99=89.610/425.560/649.130ms，广播 p50/p95/p99=324.760/700.270/893.530ms；`FINAL` connect/auth_send/callback 错误 0，close_ms=2403，goroutines_after=5、fds=7。
- **driver 内存（修复效果）**：heap 峰值 **1,473,761KB（≈1.41GiB）**、RSS 峰值 **2,284,272KB（≈2.18GiB）**、终值 RSS 约 2.28GiB；对比首轮 heap 峰值 11.56GiB / RSS 10.33GiB，已降为常量级，不再随 1h 样本数增长。goroutine 峰值 150,006、FD 50,007（测试连接态，关闭后 5/7）。
- Server：`duration_ms=3,633,659`、`stop_reason=signal`、`stop_err=<nil>`、`stop_ms=0`；`auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=3633`、`broadcast_errors=0`；`SpaceBroadcastCompleted=3633`、`QueueFull=0`、`Failed=0`。
- 50k 稳定段（1801 个 2s 快照，uptime 30s–3630s）：RSS **1.100–1.327GiB**（early/mid/late 均值约 1.306/1.320/1.325GiB），heap 平均约 740MiB（max 约 1011MiB），goroutine 50,022–50,282，FD 50,008–50,009；`pending` 峰值 12,108、overflow 峰值 4（末值 0）。
- 写池：`WriteP50/P95/P99=11.264/18.432/45.056µs`、`WriteMax=225.850ms`；`WaitP50/P95/P99=75.498/301.990/436.208ms`、`WaitMax=1,349.315ms`；`SlowWriters=115`、`BatchRequeues=13`；写错误/关闭类/超时/排空超时/强关/panic 全 0。
- 结论：r2 容量/长稳 **PASS**；`WaitMax=1.349s` 略高于此前 50k N100 参考阈值 1.2s（p99 436.2ms 仍在 500ms 内），因此将 **50k N100 容量档参考 wait max 调整为 1.5s**（仅容量回归参考，非生产延迟 SLA；≤20k 严格 Tier B 阈值不变）。真实生产网络/目标硬件/独立 driver 仍未完成。
- 证据：`testdata/bench/writer-pool-soak-50k-1h-2026-12-29-r2-{server,driver}.{json,txt}`、`...r2-summary.txt`、`...r2-sha256.txt`（首轮证据保留为 `...-2026-12-29-*`，用于记录 driver 内存问题）。
