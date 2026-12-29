# Writer 池 pool16 50k 容量实测（2026-12-29）

> 状态：**本地功能/容量硬门禁通过（PASS）**；补齐全量 50k 档的 `pool16` 证据（此前仅 pool4 与 pool8 50k）。本结果为单机 loopback、单次运行、短 hold（8s/档）容量证据，不是 30 分钟/1 小时长稳、真实网络或生产 SLA；writer 池继续保持 opt-in 默认关闭（`writer_pool_enabled=false`），候选默认 `writer_pool_workers=4`。

## 1. 环境与命令

- 日期：2026-12-29；机器：Linux x86_64，Intel N100 4 核，15GiB RAM，本机 loopback，`ulimit -n=524288`；`go version go1.27.5-X:nodwarf5 linux/amd64`。
- 仓库：`/data/code/git/ws`，基线提交 `c5980c4` + 2026-12-29 未提交改动（`go.mod` 声明 `go 1.27.5`，含 loadtest mTLS/SNI 扩展；未改库热路径/默认值）。
- 配置：`example/config.performance.json`（`max_connections=50000`、`send_queue_size=1024`、惰性队列/分片调度/writer 池配置沿用）；服务端 `-write-model pool -write-workers 16`。
- 负载：driver `-mode ramp -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000`，实际 driver 用时约 119s；server `-server-duration 200s -stats-interval 2s -broadcast-interval 1s`，`duration_ms=200115`、`stop_reason=duration`。运行期间无并发压测；结束后无残留进程。

```bash
go build -o /tmp/loadtest-p16 ./scripts/loadtest

/tmp/loadtest-p16 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18163 -server-duration 200s -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 16 \
  -out testdata/bench/writer-pool-p16-50k-2026-12-29-server.json

/tmp/loadtest-p16 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18163/ -mode ramp \
  -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 -hold 8s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out testdata/bench/writer-pool-p16-50k-2026-12-29-driver.json
```

证据文件（`testdata/bench/`，sha256）：

| 文件 | 字节数 | sha256 |
|---|---:|---|
| `writer-pool-p16-50k-2026-12-29-server.json` | 441,295 | `079dadd538f28110372120f7bf059011f22894821c0dbd550547595c6c32725b` |
| `writer-pool-p16-50k-2026-12-29-server.txt` | 112,677 | `4a293c98cde27751b119c258266377f2cc31b43fd1316bef6166fd9903b3a1b4` |
| `writer-pool-p16-50k-2026-12-29-driver.json` | 12,728 | `d5c0a4b9ed2b6c11a79174c398fe8cf036b7ef984df5a3613111b3bd9418ea2c` |
| `writer-pool-p16-50k-2026-12-29-driver.txt` | 9,452 | `2b2598c824c5e5d103719cc2a40e347928130cc8b6ab32bb64332b01300289c4` |

## 2. Driver 结果

| 项目 | 值 |
|---|---|
| 档位 | 10 档（100 → 50,000）全部 `status=pass`、`reason` 为空 |
| 50k 档 connected / auth | 50,000 / 50,000；`ramp_errors=0`、`auth_errors=0` |
| 50k 档 ramp_ms / auth_ms / hold_ms | 22,609 / 22,774 / 8,006 |
| 50k 档 echo | 201,999 / 201,999 = **100.00%**；`echo_errs=0`、`parse_errs=0` |
| 50k 档广播 | 400,000 / 400,000 = **100.00%**（8 轮 × 50,000）；`bcast_errors=0` |
| 50k 档 echo p50 / p95 / p99 | 138.676 / 477.700 / **595.768 ms** |
| 50k 档广播 p50 / p95 / p99 | 313.050 / 721.774 / **850.821 ms** |
| driver final | `connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=2364`、`stop_err=<nil>`、`goroutines_after=5`、`fds=7` |
| driver 资源峰值 | goroutine 150,006；RSS 2,010,712KB（≈1.92GiB）；heap 1,246,578KB |

## 3. Server 结果

| 项目 | 值 |
|---|---|
| stop / 清理 | `duration_ms=200115`、`stop_reason=duration`、`stop_err=<nil>`、`stop_ms=0`；`Clients=0`、`Spaces=0`、`StopRemainingClients=0` |
| 连接/认证/消息 | `auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_errors=0`、`broadcast_submitted=200` |
| 广播队列 | `SpaceBroadcastCompleted=200`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0` |
| Writer 池错误/溢出 | `WriterPoolMode=pool`、`WriterPoolWorkers=16`；`WriteErrors=0`、`WriteCloseErrors=0`、`WriteTimeouts=0`、`DrainTimeouts=0`、`ForceClosed=0`、`Panics=0`、`OverflowWorkers=0`（末值）、`PendingClients=0`（末值）、`WriterPoolSlowWriters=17`（非门禁软信号，写 ≥100ms 计数，非错误/非丢包） |
| 预算/shadow/通知 | `BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、`StopNotifyDropped=0` |
| 服务端扇出 | 整轮 `server_bcast_calls=200`、`p50/p95/p99/max=5.3ms / 607.5ms / 1.022s / 2.422s`；50k 稳定快照（4 个，uptime 114–120s）`server_bcast_p99≈1.022s` |
| 写完成/排队（整轮累计直方图） | write p50/p95/p99/max = `11.264µs / 26.624µs / 61.440µs / 153.853ms`；wait p50/p95/p99/max = `18.874ms / 150.995ms / 218.104ms / 404.715ms` |
| 服务端资源 | goroutine 峰值 50,289、收尾 5；RSS 峰值 1,272,872KB（≈1.21GiB）；heap 峰值 968,629KB（≈0.92GiB）、收尾 87,177KB；FD 收尾 7；累计平均 CPU 约 0.45 核（含 200s 中后段空闲期） |

## 4. 与 Tier B/worker 决策的关系

- 50k `pool16` 功能硬门禁通过：连接/认证/echo/广播 100%，写错误/超时/溢出/强制关闭/清理全 0；`SlowWriters=17` 与 pool8 r2（17）一致，继续按非门禁软信号跟踪。
- Tier B 写完成/排队：写 p99 `61.44µs ≤ 5ms`、write max `153.85ms`；wait p99 `218.10ms`、wait max `404.72ms`。**2026-12-29 后续界定**：50k 为 Tier D 容量证据，不设生产延迟承诺；按 N100 50k 参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s）本样本均在参考范围内；原 ≤20k 严格 Tier B 延迟阈值保持不变。`pool16` 不改变候选默认 `workers=4`。
- 本结果补齐“pool16 50k 未测”缺口；不替代 30 分钟长稳、独立 driver 主机/真实网络/TLS 与正式评审签核。
