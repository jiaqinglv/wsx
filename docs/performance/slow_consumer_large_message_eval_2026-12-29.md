# 5–10% 大消息慢消费者隔离边界评估（2026-12-29）

> **2026-12-29 后续处置（当前状态）**：三个生产模板（`example/config.performance.json`、`config.security.json`、`config.security-scale.json`）已统一收紧为 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`；按新 performance 模板复跑 1MiB/10%/pool4 实测 fast echo/广播 100%（8995/8995、9000/9000，fast p99 1.97s/1.92s）。另测 512KiB 预算可把 10%/pool4/128KiB fast p99 降至约 1.7s，但无法容纳 ~1MiB 单帧；4MiB 预算升至 8.7s。剩余边界：隔离瞬态 fast p99 仍为 1.8–4.7s，且单帧超过队列预算需同步提高 `max_queued_bytes`。详见 §9。
>
> 状态：**评估完成（16 组受控实验，串行、独立进程、1000 clients、N100 4 核 loopback；以下 §1–§8 为当时旧模板 `max_queued_bytes=128MiB`/`slow_consumer_max_drops=128` 实验的历史记录，当前生产模板已收紧，当前结论以顶部 2026-12-29 后续处置与 §9 为准）。** 评估时结论：
> 1. **评估时默认（旧模板）`example/config.performance.json`（`max_queued_bytes=128MiB`、`slow_consumer_max_drops=128`）下，5%/10% 大消息慢消费者隔离不成立**：慢 echo 128KiB/1MiB 在 50–100 个慢连接下会占满 base+overflow 全部 writer（pool4 共 8 个、pool16 共 20 个），快速 cohort echo 完整率降至 **26.95%–72.38%**，写完成/排队最大耗时接近 `write_timeout=10s`；属于**配置/资源饱和触发**，不是数据竞争或消息损坏。
> 2. **小队列压力配置（`max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`）下，5%/10% × pool4/pool16 × 128KiB/1MiB 全部 8 组快速 cohort echo/广播完整率 100%**；慢连接在首次入队超预算时被异步隔离（有界 `WriteErrors`/`DrainTimeouts`/`ForceClosed`，全部只对应慢连接），清理零残留。但隔离瞬态期间 fast p99 仍达到 **1.8–4.7s**（完整性 100% ≠ 延迟达标）。
> 3. 严格矩阵脚本门禁下 16/16 均为 FAIL（默认组因 fast echo 缺失/写超时，小队列组因有界强制关闭/写错误/callback 错误非零）；这是预期边界/压力结果，**不伪造 PASS**，也不得用默认严格门禁直接放行生产配置。
> 4. 实验时 `slo_decision_2026-12-29.md` 未修改；后续该文已将该跟踪项更新为“已处置（2026-12-29；模板已收紧，边界仍披露）”，当前结论见 §9。

## 1. 目的与范围

补齐历史缺口：`writer_pool_slow_consumer_validation_2026-12-27.md` §5.4 记录 5% stall + 128KiB 慢 echo 试跑 fast echo 完整率仅 38.89%、send_errors=193708，当时未评估 5–10% 大消息边界；`writer_pool_slow_consumer_matrix_2026-12-29.md` 的 16 组矩阵仅覆盖 64B/5s 默认配置。

本轮评估目标：

1. 在默认 performance 配置与小队列压力配置下，实测 5%/10% 慢连接 × `pool4`/`pool16` × 慢 echo 128KiB/1MiB 的快速 cohort 完整率、慢 cohort 行为、Writer 池溢出/强制关闭/写超时/队列预算指标、资源与清理；
2. 判定隔离边界：什么 payload/比例/预算下 fast cohort 仍 100%，何时饱和；
3. 给出生产配置/运维建议与未解决项。

范围说明：本实验仅修改临时配置 `/tmp/slow-consumer-large-message-smallq.json`（关键副本归档为 `testdata/bench/slow-consumer-large-message-2026-12-29-smallq-config.json`），**未修改任何 Go 代码、CI、`go.mod`、`scripts/loadtest/*.go`、矩阵脚本或 `slo_decision_2026-12-29.md`**；临时配置不提交。基线：`e870888`，`go1.27.5-X:nodwarf5 linux/amd64`，Linux x86_64 Intel N100 4 核 / 15GiB / loopback，明文 `ws`。

## 2. 实验方法与复现

### 2.1 工具与配置

- 独立 server/client 进程由 `.github/scripts/run_slow_consumer_matrix.py` 调度（未改动脚本）；loadtest 二进制由 `go build -o /tmp/loadtest-slow-large ./scripts/loadtest` 构建。
- 服务端通过 `-write-model pool -write-workers {4|16}` 覆盖 writer 模型；`writer_pool_overflow_workers` 保持默认 4。
- 慢消费者模拟：`-slow-consumer-mode stall`，按连接序号确定性选取前 5%/10% 连接（1000 clients 中 50/100 个 slow，950/900 个 fast）；慢连接收到首条业务消息后在回调中阻塞读循环，向上游服务端写路径施加 TCP 背压。
- 消息大小：fast cohort echo=64B、广播=64B；`-slow-echo-payload-size 131072|1048576` 仅让慢连接发送 128KiB/1MiB echo，服务端原样回显到同一慢连接。
- 两组配置：

| 配置 | 来源 | `max_queued_bytes`（每连接） | `slow_consumer_max_drops` | 其他 |
|---|---|---:|---:|---|
| `default` | `example/config.performance.json` | 134,217,728（128MiB） | 128 | `send_queue_size=1024`、`write_timeout_seconds=10`、`max_total_queued_bytes=2GiB`、`space_broadcast_queue_bytes=128MiB`、`stop_notify_queue_size=4096` 等不变 |
| `smallq` | 临时配置（归档副本 `...-smallq-config.json`） | 2,097,152（2MiB） | 1 | 仅上述两项与 default 不同（`diff` 已核对） |

### 2.2 矩阵与参数

所有组：`-mode ramp -stages 1000 -ramp-workers 16 -source-ips 127.0.0.5`，`-broadcast-interval 1s -stats-interval 1s`，`--slow-consumer-mode stall`，串行执行（每组约 12–22s）。为在受限内存/时长内确实越过 loopback 套接字缓冲区并触发慢写阻塞，按 payload 选取最小可复现参数：

- **128KiB 慢 echo**：`-hold 15s -send-interval 250ms`（每慢连接约 60 条 ×128KiB ≈ 7.5MiB；5% 50 慢连接约 375MiB 慢队列上限，实际受 2MiB 小预算约束）。
- **1MiB 慢 echo**：`-hold 10s -send-interval 1s`（每慢连接约 10 条 ×1MiB ≈ 10MiB；10% 100 慢连接默认配置下约 1GiB 队列，实测 server RSS 峰值 1.52GiB，避免继续放大）。

复现命令（每类一次；默认矩阵 4 组，小队列同理替换 `--config` 与输出目录/端口）：

```bash
# 默认配置 128KiB：5%/10% × pool4/pool16
python3 .github/scripts/run_slow_consumer_matrix.py \
  --loadtest-bin /tmp/loadtest-slow-large \
  --profile performance --config example/config.performance.json \
  --ratios 5,10 --workers 4,16 --clients 1000 --stages 1000 \
  --hold 15s --send-interval 250ms --broadcast-interval 1s --stats-interval 1s \
  --ramp-workers 16 --source-ips 127.0.0.5 \
  --echo-payload-size 64 --broadcast-payload-size 64 --slow-echo-payload-size 131072 \
  --slow-consumer-mode stall --base-port 18400 \
  --output-dir testdata/bench/slow-consumer-large-message-2026-12-29-default-128k

# 默认配置 1MiB：base-port 18410，--hold 10s --send-interval 1s，--slow-echo-payload-size 1048576
# 小队列 128KiB：--config testdata/bench/slow-consumer-large-message-2026-12-29-smallq-config.json
#   base-port 18420，其余同 128KiB
# 小队列 1MiB：同上小队列配置，base-port 18430，--hold 10s --send-interval 1s，
#   --slow-echo-payload-size 1048576
```

每组实际 server/driver 命令、退出码与错误列表完整记录在各输出目录 `summary.json`；原始 `server.json/server.txt/driver.json/driver.txt` 位于同名 case 子目录。

### 2.3 指标口径与已知观测限制

- fast cohort 完整率取 driver `stages[0].cohorts.fast`：`echo_recv/echo_sent`、`bcast_recv/stage.bcast_expected`；慢 cohort 单独 `cohorts.slow`（`slow_send_errors` 属慢 cohort，不计入 fast 门禁）。
- **广播“完整率 100%”存在窗口遮蔽**：driver `broadcastWindowStats` 以 hold 结束冻结时**已收到的最大广播序号**为上限计算 `expected`（见 `scripts/loadtest/main.go:984-1006`）。默认配置饱和时，fast 在 hold 内只收到少量广播轮次，未到达的后续轮次不进入 `expected`，因此表内 `fast bcast %=100%` 掩盖了广播轮次吞吐坍塌；需结合 `bcast_recv` 绝对条数/服务端 `broadcast_attempts` 解读（见 §3.2）。这是脚本/驱动的口径限制，本轮评估未修改脚本，仅如实报告；**2026-12-29 后续已修复 loadtest**：`finalizeTrafficSnapshot`/`broadcastWindowStatsMinRounds` 增加按 `window/broadcast_interval` 推导的最小期望轮数下限，尾部整轮广播未被任何 fast 客户端收到时也会计入 expected（含零收件场景），本文件归档表仍为修复前评估轮次的原始结果。
- Writer 池最终值取 `SERVER_FINAL` 的 `server_stats`；`OverflowWorkers`/`PendingClients`/`BusyWorkers` 峰值取 `SERVER_SNAPSHOT`（1s 间隔）；`WriteErrors` 含关闭窗口写入，`WriteCloseErrors` 为其子集；`DrainTimeouts`/`ForceClosed` 仅池模式计数。

## 3. 实测结果

### 3.1 16 组结果总表

所有组 `fast.send_errors=0`、`stage echo_errs=0`、`parse_errs=0`、`ramp_errors=0`、`auth_ok=1000`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`StopNotifyDropped=0`、`Server/Clients=0`、`Spaces=0`、`StopRemainingClients=0`、server `stop_err=<nil>`、driver `stop_err=<nil>`、收尾 goroutine/FD 正常回收（server goroutines_after=4、driver=5，FD 均 7）。矩阵脚本严格门禁下状态均为 FAIL（原因见表/§4）。

| 组 | case | ratio/workers | fast echo recv/sent (%) | fast bcast recv/expected | slow send_errors | write err/close/timeout | drain/force | srv echo err | ovf peak→final | slow writers | server gor peak→after | srv RSS MiB | drv RSS MiB | 脚本 gate |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| default-128k | r05-w4 | 5%/4 | 23847/56991 (41.84) | 4750/4750 | 0 | 664/656/8 | 0/0 | 0 | 4→0 | 16 | 1035→4 | 493.6 | 69.0 | FAIL |
| default-128k | r05-w16 | 5%/16 | 41258/57002 (72.38) | 4750/4750 | 0 | 54/34/20 | 0/0 | 1 | 4→0 | 45 | 1047→4 | 513.7 | 70.8 | FAIL |
| default-128k | r10-w4 | 10%/4 | 20885/53989 (38.68) | 4500/4500 | 0 | 994/986/8 | 0/0 | 0 | 4→0 | 16 | 1083→4 | 981.1 | 78.6 | FAIL |
| default-128k | r10-w16 | 10%/16 | 21385/54000 (39.60) | 4500/4500 | 0 | 741/721/20 | 0/0 | 0 | 4→0 | 43 | 1049→4 | 979.2 | 77.9 | FAIL |
| default-1m | r05-w4 | 5%/4 | 3041/9509 (31.98) | 1900/1900 | 0 | 705/697/8 | 0/0 | 0 | 4→0 | 16 | 1253→4 | 784.9 | 81.3 | FAIL |
| default-1m | r05-w16 | 5%/16 | 5846/9493 (61.58) | 1900/1900 | 0 | 30/10/20 | 0/0 | 0 | 4→0 | 42 | 1044→4 | 787.0 | 91.1 | FAIL |
| default-1m | r10-w4 | 10%/4 | 2427/9004 (26.95) | 1800/1800 | 0 | 496/488/8 | 0/0 | 0 | 4→0 | 21 | 1032→4 | 1518.0 | 89.4 | FAIL |
| default-1m | r10-w16 | 10%/16 | 3513/9009 (38.99) | 1800/1800 | 0 | 451/431/20 | 0/0 | 0 | 4→0 | 43 | 1045→4 | 1480.0 | 94.4 | FAIL |
| smallq-128k | r05-w4 | 5%/4 | 57000/57000 (100.00) | 14250/14250 | 1020 | 50/32/18 | 41/41 | 50 | 4→0 | 9 | 1062→4 | 246.9 | 68.7 | FAIL* |
| smallq-128k | r05-w16 | 5%/16 | 57002/57002 (100.00) | 14250/14250 | 1005 | 50/39/11 | 48/48 | 50 | 4→0 | 30 | 1063→4 | 240.6 | 69.9 | FAIL* |
| smallq-128k | r10-w4 | 10%/4 | 53994/53994 (100.00) | 13500/13500 | 2016 | 100/68/32 | 80/80 | 100 | 4→0 | 8 | 1066→4 | 411.7 | 76.5 | FAIL* |
| smallq-128k | r10-w16 | 10%/16 | 54012/54012 (100.00) | 13500/13500 | 2031 | 100/66/34 | 79/79 | 100 | 4→0 | 26 | 1088→4 | 427.5 | 75.7 | FAIL* |
| smallq-1m | r05-w4 | 5%/4 | 9499/9499 (100.00) | 9500/9500 | 254 | 50/32/18 | 45/45 | 50 | 4→0 | 38 | 1049→4 | 160.0 | 84.1 | FAIL* |
| smallq-1m | r05-w16 | 5%/16 | 9516/9516 (100.00) | 9500/9500 | 257 | 50/36/14 | 46/46 | 50 | 4→0 | 48 | 1058→4 | 167.9 | 83.8 | FAIL* |
| smallq-1m | r10-w4 | 10%/4 | 9004/9004 (100.00) | 9000/9000 | 511 | 100/55/45 | 92/92 | 100 | 4→0 | 29 | 1072→4 | 270.9 | 94.7 | FAIL* |
| smallq-1m | r10-w16 | 10%/16 | 9005/9005 (100.00) | 9000/9000 | 510 | 100/64/36 | 89/89 | 100 | 4→0 | 80 | 1096→4 | 283.1 | 89.0 | FAIL* |

\* 小队列组 `FAIL` 仅因严格默认门禁要求 `WriterPoolWriteErrors/WriteCloseErrors/WriteTimeouts/DrainTimeouts/ForceClosed/server_echo_errors/callback_errors` 全为 0；这些计数为有界慢连接隔离关闭，fast cohort 完整率与清理均达标。不代表门禁通过，见 §4。

补充：
- 所有组 `server_echo_errors` 在 default 组为 0（r05-w16 128k 为 1），在 smallq 组严格等于慢连接数（50/100），即每个慢连接仅触发一次入队预算拒绝。
- `driver final.callback_errors`：default 组 0–12（写超时/关闭回调），smallq 组 50/100（慢连接隔离关闭回调）；均远小于 fast 连接数，无 fast 错误。
- `fast echo p99 / bcast p99`：default 组约 9.7–10.0s / 16–35ms（echo 被慢写阻塞到近写超时；广播延迟指标也只统计到达轮次）；smallq 组 1.8–2.0s / 1.6–1.9s（1MiB）与 4.6–4.7s / 3.9–4.0s（128KiB），隔离瞬态结束后快速 cohort 才补齐。
- 快照峰值 `WriterPoolPendingClients`：default 与 smallq 均可达 980–992（几乎全部快速连接排队），说明慢写占满 worker 时快速连接都会堆积；smallq 在慢连接关闭后回落 0。
- `WriterPoolSlowWriters`：default 组 16–45（单次写 ≥100ms 的慢写），smallq 组 8–80；`write_timeout_seconds=10` 对应 default 组最大写耗时约 10.0s、最大等待约 12.7–15.1s（排在慢写后的 fast 消息等待超过 hold）。

### 3.2 默认配置现象与根因（饱和，非静默丢 fast）

以 `default-128k r05-w4` 时间线（1s 快照）为例：

- 0–6s：慢连接 socket/内核缓冲区尚能吸收约 2.5MiB/连接，worker 未阻塞；约 6–7s 起 4 个 base worker 全部被慢写占住，watchdog 拉起 4 个 overflow worker（`OverflowWorkers=4`），随后 `BusyWorkers=8`、`PendingClients≈992`、`SlowWriters` 持续增加。
- 7–15s：quick cohort 的 echo/广播均排队在 writer 池；hold 15s 结束时 fast echo 仅完成 41.84%（23,847/56,991），driver 只收到 5 轮广播（4,750 条 ≈ 5×950），而小队列同参数收到 15 轮（14,250 条）；服务端实际仍在按 1s 广播（`broadcast_attempts` 持续递增，`SpaceBroadcastQueueFull/Failed=0`），只是 fast 连接的下行写被慢写阻塞。
- 约 13s 起 `write_timeout=10s` 触发 8 次 `WriteTimeouts`（4 base + 4 overflow 对应 8 个慢连接），连接被关闭后 worker 释放，但剩余 42 个慢连接立即再次占满 worker；直到 hold 结束/关闭阶段，driver 关闭所有连接，队列内/在途写失败产生 `WriteErrors`（其中绝大多数计入 `WriteCloseErrors`，如 664/656：活跃阶段写错误仅 8 次超时，其余为关闭窗口）。
- `DrainTimeouts=0`、`ForceClosed=0`：默认配置下 `slow_consumer_max_drops=128` 且 128MiB 预算在 10–15s 内无法达到阈值，未进入慢消费者异步关闭/排空超时路径；慢连接仅被 `write_timeout` 或在最终关闭时回收。
- 1MiB 默认组现象一致但更快饱和（约 4s 起 8/20 worker 全忙；hold 10s 内只送来 2 轮广播=1,900 条/10s，小队列同参数 10 轮=9,500 条），`WriteTimeouts` 8/20，`DrainTimeouts/ForceClosed=0`；server RSS 峰值 1.48–1.52GiB（100 慢连接 ×10MiB 队列 + 多份 payload 拷贝），smallq 仅 160–283MiB。
- 为什么 pool16 没有解决 128k/1m 1MiB 的 10% 组：50–100 个慢连接 > 20 个可用 writer（16 base + 4 overflow）；`write_timeout=10s` 前每个阻塞写独占一个 worker，溢出上限固定 4 不足，且慢连接会反复占满。pool16 仅在 5% 组略缓解 fast echo（128k 41.84→72.38%，1MiB 31.98→61.58%），仍远不满足 100%。

### 3.3 小队列配置现象与根因（有界隔离成立）

以 `smallq-1m r05-w4` 时间线为例：

- 约 3–4s 起慢写占满 4 base+4 overflow worker（`PendingClients≈992`），但 1MiB 帧在 `max_queued_bytes=2MiB` 下仅需 2–3 条 echo 即触发入队拒绝；`slow_consumer_max_drops=1` 使首次连续丢弃即触发异步关闭。
- 约 5–6s 全部 50 个慢连接被隔离关闭（快照 `Clients` 从 1000 降至 950），`DrainTimeouts/ForceClosed` 各 45/50（部分慢连接在排空前因写超时/写错误先关闭，故隔离计数 ≤ 慢连接数），`WriteErrors=50`（恰好每个慢连接一次，`WriteCloseErrors` 为其关闭子集），`WriteTimeouts=18`，`server_echo_errors=50`（每个慢连接一次入队拒绝）；fast 连接随后在剩余 hold 内补齐全部 echo/广播。
- 128KiB 小队列需要更久填满 kernel 缓冲 + 2MiB 队列：约 6–10s 才出现慢写阻塞/入队拒绝，约 11–12s 全部慢连接关闭；因此 fast 累积的队列在 10–12s 后一次性排空，p99 约 4.7s，但 hold 15s 内仍 100% 完成。
- overflow worker 回收观测复现 validation §5.3：慢连接隔离后 `BusyWorkers=0`、`PendingClients=0`，但快照 `OverflowWorkers` 仍保持 4（快速连接持续产生唤醒重置 idle grace），最终随 server 关闭回收为 0；不阻断清理。
- `slow_send_errors` 是慢 cohort 侧的发送失败（服务端隔离关闭慢连接后，driver 仍按间隔发送并被拒/失败）：128KiB 约 20/慢连接（1005–2031），1MiB 约 5/慢连接（254–511）；fast `send_errors=0`，未污染 fast 门禁。
- 资源有界：server RSS 峰值 160–428MiB（default 为 494–1518MiB）；goroutine 峰值约 1049–1096、收尾 4；driver 峰值 3006、收尾 5；FD 收尾均 7；`StopNotifyDropped=0`。

## 4. 隔离边界结论

1. **默认配置边界不成立（payload ≥128KiB 且慢连接实际阻塞写时）**：
   - 触发条件：慢连接数（50–100）× 每连接阻塞写 > 可用 writer（pool4=4+4=8，pool16=16+4=20）且默认 `max_queued_bytes=128MiB` / `slow_consumer_max_drops=128` 在 hold 内无法触发隔离；128KiB 需约 2.5–4MiB/连接（约 6–10s@250ms）填满内核缓冲后进入阻塞，1MiB 约 3–4s 即阻塞。
   - 现象：fast echo 26.95–72.38%，fast 广播轮次吞吐坍塌（10–15s 内仅 2–5 轮）；无 fast 发送失败/队列满/预算异常，写错误主要为关闭窗口与 10s 写超时；无 `ForceClosed/DrainTimeouts`；清理与回收仍正常。判定为**资源/配置饱和导致的隔离失效，不是数据损坏/并发缺陷**。
2. **小队列配置边界成立（本轮 8/8 组 fast 100%）**：`max_queued_bytes=2MiB` + `slow_consumer_max_drops=1` 下，5%/10% × pool4/pool16 × 128KiB/1MiB 全部 fast echo/广播 100%、fast send_errors=0、慢连接有界隔离、清理归零。前提是 hold 足够长（1MiB≥~7s、128KiB≥~12s 才完成隔离并排空 fast 队列）；若 hold 更短、慢连接持续新加入（churn）或 payload/速率更高，仍可能出现瞬态不完整。
3. **“fast 100%”不等于延迟达标**：即使小队列隔离，隔离瞬态期间所有 base+overflow worker 被慢写占满，fast p99 达 1.8–4.7s（pool16 无改善），显著超过 Tier C 同机门槛（10k echo≤80ms/bcast≤150ms，仅作参照）；生产若有延迟 SLO 要求，仅靠 2MiB/1 配置不足以满足，需要更快隔离/独立写资源/限流或提高 worker/overflow。
4. **广播口径提示**：严格门禁只看 driver `bcast_complete_pct` 会漏掉“整轮广播未送达”的饱和场景（默认组仍显示 100%）；评估/告警须同时看服务端 `broadcast_attempts` 与客户端收到的广播轮次/绝对条数（或比较 `bcast_expected` 随 hold 是否增长）。

## 5. 配置与运维建议

1. **`max_queued_bytes`**：应按最大慢 echo payload 与允许排队深度设置，而非统一 128MiB。建议生产设置为“最大单帧的 2–4 倍”（如 max 1MiB payload → 2–4MiB；128KiB → 512KiB–2MiB），使慢连接在少数帧内触发预算拒绝，同时不误伤 64B 小消息快速连接（本轮 2MiB 下 fast 队列无预算异常、无 fast 丢弃）。若消息大小跨度大，考虑按连接/消息大小分档或更大 `writer_pool_overflow_workers`（当前默认 4，未在本轮调优）。
2. **`slow_consumer_max_drops`**：大消息场景建议 1（或与字节预算配合的小值），避免小广播成功入队清零连续丢弃计数导致慢连接长期不被隔离；默认 128 在本轮 10–15s 内完全未触发隔离。注意该值会加快慢连接关闭并产生慢 cohort `slow_send_errors`/关闭回调，需在监控中按 cohort 区分。
3. **`write_timeout_seconds` 与 worker/溢出**：默认 10s 会让慢写独占 worker 长达 10s；生产可评估更短写超时（如 1–2s，需与真实网络 RTT/客户端确认）或提高 `writer_pool_overflow_workers`（上限 32），但更高溢出会消耗 goroutine/FD/内存，需压测后定值；pool16 不能解决 50–100 慢连接饱和。
4. **监控告警**（结合 `ServerStats` 自定义导出）：
   - 饱和信号：`WriterPoolBusyWorkers == WriterPoolWorkers` 且 `WriterPoolPendingClients > 0` 持续 > 秒级；`WriterPoolOverflowWorkers == 上限` 且持续；`WriterPoolSlowWriters` 增长；`WriterPoolWriteMaxNanos`/`WaitMaxNanos` 接近写超时；`GlobalQueuedBytes` 持续上升；`WriterPoolWriteTimeouts`/`DrainTimeouts`/`ForceClosed` 出现速率。
   - 区分正常隔离与异常：`WriterPoolForceClosed`/`DrainTimeouts` 应关联慢连接数且无 fast 完整性下降；`server_echo_errors`/慢连接丢弃计数与 slow cohort `slow_send_errors` 应只出现在慢 cohort；`StopNotifyDropped` 在集中关闭时监控但不作为数据损坏。
   - 广播饱和：对比服务端 `SpaceBroadcastEnqueued/Completed` 与客户端收到的广播轮次/绝对条数，避免仅看 `bcast_complete_pct`。
5. **容量与隔离策略**：生产开启 writer pool（opt-in）时应按慢消费者比例容量规划：可用 worker 数需大于“同时阻塞的慢连接数”，或由字节预算+低 `slow_consumer_max_drops`+合理写超时主动快速隔离；对超大消息（≥128KiB）建议单独限流/配额或使用独立写资源，避免与 fast 小消息共享 worker。

## 6. 未解决 / 需外部验证项

- 本轮仅 1000 clients、同机 N100 4 核 loopback、明文 ws、10–15s hold；未覆盖 10k/50k 规模、真实网络 RTT/TLS、独立 driver 主机、长稳 soak。历史 10k/5% 128KiB 完整率 38.89% 与本轮 1000/5%/pool4 41.84% 量级一致，但绝对规模外推仍需独立 driver 验证。
- 仅测试 `stall` 模式与 `slow_echo_payload`（广播 payload 保持 64B）；未测试大广播 payload、`slow` 延迟模式大消息、混合大小/新慢连接持续加入（churn）、以及非均匀慢连接分布。
- 未调整/测试 `writer_pool_overflow_workers` 1–32、更短 `write_timeout_seconds`、动态预算/分档策略；这些是可能的优化方向，需另立专项与门禁评审。
- 实验轮未改变默认配置或 Go 代码；本轮小队列结论仅证明“有界隔离路径在 5–10% 大消息下可成立”，当时默认 `example/config.performance.json` 尚不满足大消息慢消费者隔离，也不代表延迟 SLO 达标。（**2026-12-29 后续**：生产模板已统一收紧为 2MiB/1 drop，当前结论以 §9 为准。）
- 矩阵脚本/驱动广播窗口口径（§2.3）会掩盖整轮广播缺失；如需作为正式门禁，建议后续单独修复脚本/驱动口径（本轮按要求只报告不改脚本）。
- `writer_pool_enabled` 默认仍为 `false`；上述建议需在生产模板启用前结合目标硬件/外部 sign-off 复核。

## 7. 证据与哈希

证据根目录：`testdata/bench/`，全部文件清单与 sha256：`testdata/bench/slow-consumer-large-message-2026-12-29-sha256.txt`（110 个文件；manifest 自身 sha256 `0eec860fa666bb0b2d31979b2ee3aa41b0fd04136e05e11888d108e348816957`）。

关键路径：

- 默认配置 128KiB：`testdata/bench/slow-consumer-large-message-2026-12-29-default-128k/{r05-w4,r05-w16,r10-w4,r10-w16}/`（每目录 `server.json/server.txt/driver.json/driver.txt/*.log`）+ `summary.json`/`report.md`/`…-run.log`
- 默认配置 1MiB：`testdata/bench/slow-consumer-large-message-2026-12-29-default-1m/…`
- 小队列 128KiB：`testdata/bench/slow-consumer-large-message-2026-12-29-smallq-128k/…`
- 小队列 1MiB：`testdata/bench/slow-consumer-large-message-2026-12-29-smallq-1m/…`
- 小队列配置副本：`testdata/bench/slow-consumer-large-message-2026-12-29-smallq-config.json`
- 16 组提取指标汇总：`testdata/bench/slow-consumer-large-message-2026-12-29-analysis.json`

关键文件 sha256：

| 文件 | sha256 |
|---|---|
| `slow-consumer-large-message-2026-12-29-analysis.json` | `777c025306f89c9f210959fcf54eb01d0cb3bf5ba82739fdb169e94ff3d218bd` |
| `slow-consumer-large-message-2026-12-29-smallq-config.json` | `816778afc619eefbd60a5c77f1ed53a171d674410249bd73c0db718965bfd159` |
| `…-default-128k/summary.json` | `8cc57afe8fe9169843e1beaa4f17825384f87ed6531c40ae40f5c0f3e9550f22` |
| `…-default-128k/report.md` | `756050388c79a3868c5da8261e4d91f6455e0f2f38a47f6b23e315dd1a214e67` |
| `…-default-1m/summary.json` | `365a93d2c0937a624c4ad2ecd2e7b28ab9b306fdff0eea59626904712ae02a7e` |
| `…-default-1m/report.md` | `f4e8e118b1cb09ba07602a7422e3f9b37186ac84f9115d8a36652afc5d38c6b8` |
| `…-smallq-128k/summary.json` | `7e064cc1256c769ba1d0b73a2878c9b9c2c86d158abaed7edb2c437b5cc6953f` |
| `…-smallq-128k/report.md` | `3004cd8185b53b8ba4407bf609bfe7b04708eae0c254df3610d29382298d33b4` |
| `…-smallq-1m/summary.json` | `17ac17d04219eabea628ec77e6b34577ba8a87aa97547d851b5493dcfcfe3b10` |
| `…-smallq-1m/report.md` | `3cf30b32e5c7f0537f468200ce760f7c7947b58a018b8f2e179fab11ff69c475` |

校验命令：`cd /data/code/git/ws && sha256sum -c testdata/bench/slow-consumer-large-message-2026-12-29-sha256.txt`。

## 8. 对 `slo_decision_2026-12-29.md` 的建议状态（未修改该文档）

建议将“5–10% 大消息慢消费者隔离边界”由 `待评估` 改为：

> **已评估（本地 16 组受控实验，2026-12-29；证据 `testdata/bench/slow-consumer-large-message-2026-12-29-*`）**：默认 performance 配置（128MiB/128 drops）下 5%/10% × pool4/16 × 128KiB/1MiB 全部饱和，fast echo 26.95–72.38%、广播轮次吞吐坍塌（1MiB 10s 仅 2 轮/128KiB 15s 仅 5 轮），写超时 8/20、无 ForceClosed；小队列配置（2MiB/1 drop）下 8/8 组 fast echo/广播 100%、慢连接有界隔离并清理归零，但 fast p99 瞬态 1.8–4.7s。结论：大消息慢消费者需按 payload 收紧 `max_queued_bytes`/`slow_consumer_max_drops`（必要时评估更短写超时/更多溢出 worker），默认配置不得外推隔离成立；延迟 SLO 与生产默认化仍需独立 driver/目标硬件复核。

未解决项可从“待评估”细化为“配置/容量边界待生产化与独立 driver 复核”（见 §6）。


## 9. 2026-12-29 后续处置与复测

1. **模板收紧**：`example/config.performance.json`、`example/config.security.json`、`example/config.security-scale.json` 统一修改为 `max_queued_bytes=2097152`（2MiB）、`slow_consumer_max_drops=1`，即本报告 §3 已验证的小队列配置（2MiB/1 drop）；默认 `max_message_size` 与 `max_total_queued_bytes` 等其余字段保持原模板值。若业务单帧超过约 2MiB，需同步提高 `max_queued_bytes`（建议 ≥2× 最大单帧/消息；预算越大隔离越慢）。
2. **新模板复测（实际文件 `example/config.performance.json`，非临时配置）**：
   - 1MiB 慢 echo、10% stall、pool4、1000 clients、hold 10s：fast echo 8995/8995 = **100%**，fast broadcast 9000/9000 = **100%**，fast echo p99 **1.97s** / broadcast p99 **1.92s**；慢连接有界隔离（`WriterPoolWriteErrors=100`、`ForceClosed=81`，均为慢连接），server RSS 290MB；严格矩阵门禁因期望隔离计数非零仍为 FAIL（边界语义，不伪造 PASS）。
3. **预算边界调参实验（10% stall / pool4 / 1000 clients / 128KiB 慢 echo）**：
   - 2MiB/1 drop（原 smallq 配置）：fast 100%，fast echo p99 **4.63–4.73s**、broadcast p99 **3.9–4.0s**，RSS 402–411MiB。
   - 512KiB/1 drop：fast 100%，fast echo p99 **1.72–1.73s**、broadcast p99 **0.99–1.00s**，RSS≈130MiB；但 512KiB 预算无法容纳 1MiB 单帧，不能作为通用默认。
   - 4MiB/1 drop：fast 100%，fast echo p99 **8.74s**、broadcast p99 **7.99s**（128KiB）；1MiB 慢 echo 10s case fast p99 3.97s/3.90s，RSS 714MiB——预算越大隔离越慢。
   - 写超时 2s 相对 10s 对上述 fast p99 无明显改善；溢出 worker 8 相对默认 4 亦无明显改善（128KiB/512KiB 预算下 fast p99 约 1.72s）。
4. **证据归档**：本轮模板复测与调参 summary 归档于 `testdata/bench/slow-consumer-large-message-2026-12-29-tuning/`（含 `verify-new-perf-1m-summary.json`、`exp-*-summary.json` 与 `matrix-newperf-summary.json`，`sha256.txt` 清单）。
5. **结论更新**：默认生产模板现已具备大消息慢消费者有界隔离（fast 完整率 100%，慢连接有界关闭并清理归零）；隔离瞬态 fast p99 1.8–4.7s 仍显著高于 Tier C 同机门槛，属于当前 worker 阻塞模型的容量边界（需独立 driver/目标硬件复核或后续架构优化），不再属于“默认配置隔离不成立”的阻塞项。16 组 64B 慢消费者矩阵已在新模板下回归验证：**16/16 PASS**（`r00/r01/r05/r10 × workers 1/4/8/16`，10k 连接、5s hold；summary 归档 `testdata/bench/slow-consumer-large-message-2026-12-29-tuning/matrix-newperf-summary.json`）。
