# Writer 池 50k（pool4）30 分钟长稳 soak（2026-12-27）

> 状态：**失败（OOM，未完成 30 分钟长稳；硬门禁未通过）**。在 `2f0e46d` 上按 50,000 连接 / 30 分钟 hold / pool4 执行独立 server+driver 进程 soak。server 在 50k 稳定运行约 78 秒（uptime 36s 达到 50k，约 114s 时）被 Linux OOM killer `SIGKILL`（pid 1737421，dmesg `anon-rss:8062692kB`、`CONSTRAINT_NONE,global_oom`），未等到 `-server-duration 1900s` 自然退出，未落盘原生 `SERVER_FINAL`/server JSON。driver 按调度跑完后续约 28.8 分钟，期间服务端已不存在，最终档位 `status=fail reason=echo_errors`：`echo_complete_pct=97.14%`（1,995,185/2,054,007）、`echo_errs=42,947,517`、`callback_errors=52,782`；广播完整率 99.996%（3,949,850/3,950,000，仅缺 150），`bcast_errors=parse_errs=connect_errors=auth_send_errors=auth_errors=0`。服务端存活期间观察到的 writer 池/广播队列指标均为 0 错误、0 队列满/失败、0 shadow mismatch，但**长稳结论不通过**，且服务端关闭清理无法验证。

## 1. 环境、口径与命令

- 日期/环境：2026-12-27；Linux x86_64，4 核，15GiB 内存（无 swap，启动前 `free -h` 可用约 10GiB，已有系统进程占用约 5.2GiB），同机 loopback，`ulimit -n=524288`，Go 1.27.5。
- 仓库/提交：`/data/code/git/ws`，HEAD `2f0e46d`（工作树干净，未改源码）。
- 配置：`example/config.performance.json`（`max_connections=50000`、`send_queue_size=1024`、`max_total_queued_bytes=2147483648`、ws、异步空间广播、`space_broadcast_workers=8`、`heartbeat_scan_mode=index`、`server_clients_shards=16`、`shared_payload_single_charge=true`、`stop_notify_mode=async`）；服务端 `-write-model pool -write-workers 4`。
- 负载：单档 50,000 连接，30m hold，`-send-interval 2s`（每客户端 echo 0.5 次/s，合计 25k echo/s）、`-broadcast-interval 1s`（50k 接收端/s），3 个本地源 IP 规避端口耗尽；期间未并发运行其他基准/测试，结束后确认无残留 `loadtest-soak` 进程。

```bash
# 构建
cd /data/code/git/ws && go build -o /tmp/loadtest-soak ./scripts/loadtest

# server（后台启动；预期 1900s，实际约 114s 被 OOM 杀死）
/tmp/loadtest-soak -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18150 -server-duration 1900s -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/wp-soak-server.json > /tmp/wp-soak-server.log 2>&1

# driver（后台启动，单档 50k / hold 30m，实际运行约 30m42s 后自身退出）
/tmp/loadtest-soak -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18150/ \
  -mode ramp -stages 50000 -hold 30m -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-soak-driver.json > /tmp/wp-soak-driver.log 2>&1
```

- 统计口径：driver 延迟为 30 分钟 hold 窗口端到端；server 阶段数据取 `SERVER_SNAPSHOT`（2s 采样）中 `server_clients=50000` 的样本（共 40 个，uptime 36s–114s）。`server_bcast_*` 为广播提交到入队/`task.Wait` 返回（不等价于 socket 写完成）；池写完成以 `server_writer_write_*`、等待以 `server_writer_wait_*` 为准。同机 4 核 loopback 双进程竞争，仅作保守容量证据，**不是延迟 SLA**。

## 2. 证据文件

`testdata/bench/`（sha256 前缀）：

- `writer-pool-soak-50k-2026-12-27-pool4-driver.json`（`b3cd07a2…e1af`）：driver 原生 JSON（单档 fail）。
- `writer-pool-soak-50k-2026-12-27-pool4-driver.txt`（`ca49ff84…0bc4`）：driver 完整日志。
- `writer-pool-soak-50k-2026-12-27-pool4-server.txt`（`e1498092…2990`）：server 实时日志，含 57 条 `SERVER_SNAPSHOT`，止于 `uptime_ms=114001`（无 `SERVER_FINAL`）。
- `writer-pool-soak-50k-2026-12-27-pool4-server.json`（`df9446c5…9b80`）：**非 loadtest 原生输出**，因进程被 OOM 杀死前从未写 JSON，此处为明确标注的失败摘要（含内核 OOM 字段与最后一条快照关键值）。

原始文件保留于 `/tmp/wp-soak-{server,driver}.{log,json}`（server 原生 `.json` 不存在）；内核证据来自 `journalctl -k`（`Out of memory: Killed process 1737421 (loadtest-soak) total-vm:10288552kB, anon-rss:8062692kB`，时间 2026-12-27 21:59:20）。

## 3. Driver 结果（50k 单档，30m hold）

| 项目 | 值 |
|---|---|
| connected / auth | 50,000 / 50,000 |
| ramp_ms / auth_ms / hold_ms | 29,668 / 29,781 / 1,800,001 |
| status / reason | **fail** / `echo_errors` |
| echo_sent / recv / complete | 2,054,007 / 1,995,185 / **97.14%** |
| echo_errs / parse_errs | **42,947,517** / 0 |
| echo p50 / p95 / p99 | 52.563 / 355.084 / 705.167 ms |
| broadcast recv / expected / complete | 3,949,850 / 3,950,000 / 99.996% |
| broadcast p50 / p95 / p99 | 349.701 / 644.520 / 987.199 ms |
| bcast_attempts / submitted / errors | 0 / 0 / 0（client 侧计数） |
| connect_errors / auth_send_errors / auth_errors | 0 / 0 / 0 |
| callback_errors | **52,782** |
| goroutine peak / after | 150,111 / 5 |
| driver heap peak / after | 1,573,370KiB (≈1.50GiB) / 124,682KiB |
| driver RSS peak / final | 2,366,068KiB (≈2.26GiB) / 766,336KiB |
| driver FD / CPU | 7 / 0.59 核（平均） |
| close_ms / stop_ms / stop_err | 13 / 0 / `<nil>` |

- driver 侧连接/认证与本地关闭清理正常（`goroutines_after=5`、`fds=7`、`close_ms=13`）；`server_clients=0/server_spaces=0` 是 client 角色未持有服务端 Stats 的零值，不能作为服务端清理证据。
- echo/广播失败与 `callback_errors` 来自 server 于约 114s 被 OOM 杀死后连接批量中断；driver 此后按调度继续运行到 hold 结束。广播完整率 99.996%（缺 150 条）对应服务端猝死时在途/最后窗口消息。

## 4. 服务端 50k 存活窗口观察（uptime 36s–114s，40 个快照）

> 说明：本轮 **未进入 30 分钟稳定段**；以下只能分析达到 50k 后约 78 秒（36s–114s）内的趋势，不能替代 30m early/mid/late 长稳窗口。

| 区段（uptime） | RSS 最小/均值/最大 | heap 最小/均值/最大 | goroutine 最小–最大 | FD | 累计平均 CPU（核） | pending 最小/均值/最大 |
|---|---:|---:|---:|---:|---:|---:|
| early 36–60s | 5.34 / 6.05 / 6.75 GiB | 5.42 / 6.10 / 6.77 GiB | 50,034–50,146 | 50,008 | 0.88–1.16 | 0 / 9 / 56 |
| mid 62–86s | 6.86 / 7.02 / 7.05 GiB | 4.81 / 5.61 / 6.98 GiB | 50,031–50,175 | 50,008 | 1.17–1.29 | 1 / 932 / 11,950 |
| late 88–114s | 7.05 / 7.16 / 7.58 GiB | 6.03 / 6.76 / 7.48 GiB | 50,034–50,084 | 50,008 | 1.30–1.35 | 0 / 1.5 / 11 |

- 50k 窗口内 goroutine 稳定在 ~50.0k–50.2k，FD 恒为 50,008；CPU 累计平均从 0.88 升至 1.35 核。内存单调攀升：uptime 66s 发生一次 GC，heap 由 7.32GiB 降至 5.04GiB，随后 48 秒内又升至 7.84GiB（约 +58MiB/s），RSS 从 5.60GiB 升至 7.94GiB，最终触发内核 OOM。
- 全局 `global_queued_bytes` 峰值 592,416B（为单次短暂尖峰，其余多为 0–6,840B）；`pending` 全轮峰值 35,082 出现在爬坡期 uptime 16s（约 43k 连接），50k 窗口内峰值 11,950（uptime 64s），其余时刻多为 0–100，末值 0。
- 最后快照（uptime 114,001ms，`server_clients=50000`）：`server_writer_writes=7,116,979`；`write p50/p95/p99=11.264/18.432/45.056µs`、`write max=61.123ms`；`wait p50/p95/p99=150.995/369.099/503.316ms`、`wait max=748.047ms`；`server_bcast_calls=114` 全程累计 p50/p95/p99/max=`266.581/722.973/1,229.512/1,350.652ms`；`space_bcast_completed=114`（`bcast_attempts=115`，差值 1 为被 SIGKILL 时在途任务），`space_bcast_queue_full=0`、`space_bcast_failed=0`、`bcast_errors=0`。
- 所有 57 个 `SERVER_SNAPSHOT`：`server_writer_write_errors=0`、`server_writer_write_close_errors=0`、`server_writer_write_timeouts=0`、`server_writer_overflow_workers=0`、`heartbeat_shadow_mismatches=0`、`space_shadow_mismatches=0`；`auth_errors=0`、`auth_ok=50000`。
- 缺失项：server 被 `SIGKILL`，无 `SERVER_FINAL`；`BudgetAnomalies`/`ForceSettledEntries`/`StopNotifyDropped`/`StopMS`/最终 `Clients`/`Spaces`/`goroutines_after`/`fds` 不在实时 `SERVER_SNAPSHOT` 字段中且最终汇总未生成，**无法验证**（不可视为 0 或通过）。关闭窗口 `WriteCloseErrors` 同理无收尾样本，不能按既有字段语义分类。

### 4.1 50k 窗口代表快照（全部 40 个样本见 server.txt）

| uptime_ms | RSS (GiB) | heap (GiB) | goroutines | FD | pending | 累计写次数 | bcast_calls |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 36000 | 5.34 | 5.42 | 50071 | 50008 | 5 | 1,266,992 | 36 |
| 40001 | 5.58 | 5.65 | 50146 | 50008 | 0 | 1,566,983 | 40 |
| 44002 | 5.81 | 5.88 | 50064 | 50008 | 0 | 1,867,008 | 44 |
| 52003 | 6.28 | 6.32 | 50042 | 50008 | 0 | 2,466,989 | 52 |
| 60001 | 6.75 | 6.77 | 50052 | 50008 | 0 | 3,067,008 | 60 |
| 64039 | 6.98 | 6.98 | 50160 | 50008 | 11950 | 3,344,960 | 64 |
| 68005 | 7.04 | 4.92 | 50068 | 50008 | 1 | 3,665,534 | 68 |
| 76000 | 7.04 | 5.36 | 50044 | 50008 | 1 | 4,266,980 | 76 |
| 84003 | 7.05 | 5.81 | 50040 | 50008 | 3 | 4,867,065 | 84 |
| 92000 | 7.06 | 6.25 | 50058 | 50008 | 0 | 5,466,983 | 92 |
| 100000 | 7.07 | 6.70 | 50084 | 50008 | 0 | 6,066,956 | 100 |
| 108006 | 7.22 | 7.15 | 50043 | 50008 | 1 | 6,667,047 | 108 |
| 114001 | 7.58 | 7.48 | 50057 | 50008 | 0 | 7,116,979 | 114 |

- 表中可见 uptime 64s 出现 pending 尖峰 11,950，随后在 uptime 66s 发生 GC（heap 7.32→5.04GiB）；之后 heap 以约 58MiB/s 速度重新逼近 GC 目标并在无 GC 机会前被 OOM 杀死。
- 写次数从 1,266,992（36s）到 7,116,979（114s），约 75,000 次/s，与 50k 广播（1/s）+25k echo（0.5/s）理论速率一致；期间无 queue full、无广播失败、无池写错误。

## 5. 硬门禁核对

- **失败项**：30 分钟长稳未完成（server 约 114s 因 OOM 被内核杀死）；echo 完整率 97.14%≠100%；广播完整率 99.996%≠100%；`echo_errs=42,947,517`、`callback_errors=52,782`≠0；服务端关闭清理未验证；`BudgetAnomalies/ForceSettled` 无最终证据。
- **已观察通过项（仅限 server 存活期/50k 窗口）**：连接 50,000、认证 `auth_ok=50000`、`connect_errors=auth_send_errors=auth_errors=0`、`parse_errs=0`、`bcast_errors=0`；活跃 writer 写错误=0（`WriteErrors - WriteCloseErrors = 0 - 0 = 0`，全部快照为 0，无超时/溢出）；`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`；`heartbeat/space_shadow_mismatches=0`；广播任务完成数与提交数一致（除被杀瞬间 1 个在途任务）。
- **关闭类语义说明**：当前字段 `WriterPoolWriteErrors` 为池写错误总数，`WriterPoolWriteCloseErrors` 为“非超时且客户端已关闭/关闭中”子集，活跃错误=`WriteErrors - WriteCloseErrors`。本轮服务端猝死无关闭阶段样本，故仅能确认活跃观测窗口全 0；driver 本地 `close_ms=13ms` 正常，但不覆盖服务端 Close 排空路径。

### 5.1 门禁逐项判定

| 门禁 | 结果 | 证据 |
|---|---|---|
| 30m 长稳完成 | FAIL | server 约 114s 被 OOM SIGKILL，未完成 30m |
| echo 100% 完整率 | FAIL | 97.14% (1,995,185/2,054,007) |
| broadcast 100% 完整率 | FAIL | 99.996% (3,949,850/3,950,000) |
| 0 connect/auth 错误 | PASS | connect_errors=0, auth_ok=50000, auth_errors=0 |
| 0 callback/echo/parse/bcast 错误 | FAIL | callback_errors=52,782, echo_errs=42,947,517, parse_errs=0, bcast_errors=0 |
| 活跃 writer 错误=0 | PASS（存活期） | 全部快照 WriteErrors=WriteCloseErrors=WriteTimeouts=0 |
| 队列满/失败=0 | PASS（存活期） | QueueFull=0, Failed=0, bcast_errors=0 |
| budget/shadow 异常=0 | PARTIAL/不可验证 | shadow mismatch 快照全 0；BudgetAnomalies/ForceSettled 无最终输出 |
| 关闭清理 | FAIL/不可验证 | server 无 Stop/FINAL；driver 本地 goroutines_after=5/fds=7/close_ms=13 正常 |

## 6. 根因证据与趋势/泄漏结论

- **直接原因（资源耗尽/OOM，非静默丢失）**：内核日志明确 `global_oom` 杀死 server 进程 `loadtest-soak`（pid 1737421，`total-vm 10.29GB`、`anon-rss 7.69GiB`）；同时段 driver RSS 峰值 2.26GiB，宿主 15GiB 且无 swap、启动时可用约 10GiB（其余被系统/桌面进程占用），server 到达 7.94GiB RSS 时触发全局 OOM。server 日志在 `uptime_ms=114001` 后戛然而止，佐证为外部 `SIGKILL` 而非优雅退出或普通写错误。
- **内存基线与 GC 余量机制**：配置 `send_queue_size=1024`（`example/config.performance.json:20`），每个服务端 Client 在 `client.go:629` 通过 `clientstate.NewOutboxQueue[outboundMessage](queueSize)`（`internal/clientstate/outbox_queue.go:32` `make(chan M, capacity)`）预分配 1024 槽位；`outboundMessage`（`client.go:42-53`）按字段对齐约 88B，50k 连接即约 50,000×1024×88B≈**4.2GiB 常驻队列内存**，叠加连接/读缓冲/成员表等，GC 后实测 live heap 约 **5.04GiB**（uptime 66s）。默认 GOGC=100 令下一次 GC 目标约 10GiB；在只余约 2–3GiB 可分配内存时，GC 目标尚未到达就先被内核 OOM。命令未设置 `GOMEMLIMIT`/降 `send_queue_size`。
- **分配速率证据（垃圾堆积而非已证实泄漏）**：GC 后 live heap 5.04GiB 到 OOM 前 HeapAlloc 7.84GiB，48s 增长约 2.8GiB（≈58MiB/s）；同批 75k 写/s，折合每次写约 0.6–0.8KiB 瞬时分配。为区分“泄漏”与“GC 未触发”，在 soak 失败后追加了一次独立 5k/15s 诊断（非本轮证据归档，`GODEBUG=gctrace=1`）：5k 档 heap 在 GC 目标 800MiB 下持续升至 ~606MiB 未触发 GC，停止后强制 GC `598->598->10 MB`，说明大部分增长是可回收垃圾而非存活泄漏；但 50k 场景因默认 GC 目标（~10GiB）+ 基线 5GiB + driver 2.3GiB 超出宿主可用内存，在 GC 兑现前即 OOM。**结论：未观察到明确 goroutine/FD/存活对象泄漏（goroutine 稳定 ~50.1k、FD 恒 50,008），本次失败是内存容量/GC 余量下的可复现资源耗尽**；需注意分配 churn（~0.6–0.8KiB/写）偏高，仍值得后续单独优化与 profile。
- **异常与风险记录**：① 50k 高广播+echo 下 HeapAlloc 快速增长，服务端仅撑约 78 秒即 OOM；② 服务端被杀前有 `pending` 瞬时峰值（50k 窗口 11,950 @64s；爬坡 35,082 @16s），但未观察到 overflow/超时/写错误；③ 进程被 OOM 杀死导致无 server JSON/FINAL，需将本失败证据保留并禁止当作通过；④ 建议后续复测前显式降低 `send_queue_size`（如 256）或设置 `GOMEMLIMIT`、减少并发系统占用，并先做 5–10 分钟阶梯 soak 观察 GC 周期；不建议在 15GiB 同机双进程下以当前配置直接重跑 30 分钟。
- **局限性**：同机 4 核 loopback、单次运行、ws（非 TLS）、固定小 payload（默认 64B）、30m 仅尝试一次且因 OOM 提前终止、端到端延迟采样本身带开销；结果最多作为保守容量/稳定性证据，不构成生产延迟 SLA；本轮未验证慢消费者、真实网络 RTT/TLS、pool8/pool16、或优雅关闭路径。
