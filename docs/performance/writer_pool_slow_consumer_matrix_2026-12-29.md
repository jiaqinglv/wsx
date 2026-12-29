# Writer 池慢消费者矩阵设计与实测结果（2026-12-29）

> 状态：**16 组完整矩阵已于 2026-12-29 本地实测并 16/16 PASS（独立 server/client 进程，N100 4 核 / 15GiB / go1.27.5 / loopback，10k 连接、5s hold、64B 消息）。** 本文档记录矩阵参数、脚本用法、门禁阈值、实测结果与证据；结果仅本地内部验证，不是生产 SLA 或外部签核。

## 1. 目的与范围

在已归档的 3/3 短时隔离用例 + 2/2 压力用例基础上，补齐 `slow-consumer ratio ∈ {0,1,5,10}%` × `writer_pool workers ∈ {1,4,8,16}` 共 **16 组** 独立进程矩阵，目标是：

1. 每组分别以独立 server/client 进程运行（server-only / driver-only），验证 writer pool 在慢消费者比例与 worker 数组合下的隔离、延迟、资源与回收行为；
2. 对每组统一执行 fast cohort 完整率、错误/队列满/写错误/强制关闭、goroutine/RSS、关闭后清理归零等门禁；
3. 为 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) 的 Tier B（写完成/排队）与默认 worker/溢出策略提供可复现证据，为 [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md) 的监控项提供实测对照。

矩阵范围说明：

- 默认 payload 为 64B echo/广播（与 2026-12-27 常规慢消费者验证一致）；可用 `--echo-payload-size`、`--broadcast-payload-size`、`--slow-echo-payload-size` 覆盖做压力/大消息专项，但默认 16 组矩阵不把 1MiB 慢 echo 压力参数混入，避免把“有界隔离是否成立”与“5–10% 大消息饱和全部 worker”混为一谈（后者见 validation §5.4 记录）。
- 不依赖其他代理将新增的 mTLS/SNI flags；脚本只使用 `scripts/loadtest` 现有 flags（`-role`、`-profile`、`-config`、`-listen`、`-server-url`、`-server-duration`、`-stats-interval`、`-broadcast-interval`、`-write-model`、`-write-workers`、`-mode`、`-stages`、`-hold`、`-send-interval`、`-ramp-workers`、`-source-ips`、`-echo-payload-size`、`-broadcast-payload-size`、`-slow-echo-payload-size`、`-slow-consumer-ratio`、`-slow-consumer-mode`、`-slow-consumer-delay`、`-out`）。
- 本矩阵默认跑 performance profile 的明文 `ws`；TLS/真实网络/独立 driver 主机不在本矩阵覆盖范围。

## 2. 矩阵设计

### 2.1 用例网格（16 组，串行执行）

| 序号 | Case ID | slow ratio | workers | slow mode（默认） |
|---:|---|---:|---:|---|
| 1 | `r00-w1` | 0% | 1 | `none` |
| 2 | `r00-w4` | 0% | 4 | `none` |
| 3 | `r00-w8` | 0% | 8 | `none` |
| 4 | `r00-w16` | 0% | 16 | `none` |
| 5 | `r01-w1` | 1% | 1 | `stall` |
| 6 | `r01-w4` | 1% | 4 | `stall` |
| 7 | `r01-w8` | 1% | 8 | `stall` |
| 8 | `r01-w16` | 1% | 16 | `stall` |
| 9 | `r05-w1` | 5% | 1 | `stall` |
| 10 | `r05-w4` | 5% | 4 | `stall` |
| 11 | `r05-w8` | 5% | 8 | `stall` |
| 12 | `r05-w16` | 5% | 16 | `stall` |
| 13 | `r10-w1` | 10% | 1 | `stall` |
| 14 | `r10-w4` | 10% | 4 | `stall` |
| 15 | `r10-w8` | 10% | 8 | `stall` |
| 16 | `r10-w16` | 10% | 16 | `stall` |

- ratio 0 用例传 `-slow-consumer-mode none -slow-consumer-ratio 0`（loadtest 校验要求 mode=none 且 ratio=0；不产生慢 cohort 统计）。
- ratio > 0 用例默认 `-slow-consumer-mode stall`（慢连接读回调阻塞、停止读 socket 制造 TCP 背压）；可通过 `--slow-consumer-mode slow --slow-consumer-delay 100ms` 切换为逐条延迟模式。
- 慢连接按连接序号确定性划分（向上取整至少 1 个），fast cohort 与 slow cohort 独立统计；slow cohort 的 `send_errors`/未收到消息不作为 fast cohort 门禁，fast cohort 仍须 100% 完整与 0 发送错误。

### 2.2 默认运行参数（全部可配置）

| 项 | 默认值 | 对应 loadtest flag / 说明 |
|---|---|---|
| profile / config | `performance` / 空（按 profile 默认 `example/config.performance.json`；建议显式 `--config example/config.performance.json`） | `-profile` / `-config`；每用例通过 `-write-model pool -write-workers N` 覆盖 writer 模型 |
| clients / stages | `10000` / 默认等于 clients（矩阵单档 10000） | `-stages <stages>`（逗号分隔、严格递增） |
| hold | `5s` | `-hold 5s` |
| send-interval | `2s` | `-send-interval 2s` |
| broadcast-interval | `1s` | server/client 均传 `-broadcast-interval 1s` |
| stats-interval | `2s` | server `-stats-interval 2s` |
| ramp-workers | `16` | `-ramp-workers 16` |
| source-ips | `127.0.0.5` | `-source-ips 127.0.0.5`（>28k 连接请传多个源 IP；空字符串省略 flag） |
| echo/broadcast payload | 64B / 64B | `-echo-payload-size 64 -broadcast-payload-size 64` |
| slow-echo-payload | `0`（省略） | `-slow-echo-payload-size N`（>0 时仅慢连接 echo 使用） |
| slow delay | `100ms` | 仅 `--slow-consumer-mode slow` 时传 `-slow-consumer-delay` |
| 端口 | base `18180`，stride `1`（`r00-w1`=18180 … `r10-w16`=18195） | server `-listen 127.0.0.1:<port>`，client `-server-url ws://127.0.0.1:<port>/` |
| server 停止 | `--server-stop-mode signal`（默认）：driver 退出后等待 1s（`--post-driver-grace`）再发 `SIGINT` 优雅停止，超时 30s；`duration` 模式：启动时传 `-server-duration`，driver 结束后等待其自然退出 | 两种方式都会在 finally 清理残留进程 |
| 输出目录 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29`（相对仓库根解析） | 每组独立子目录 + `bin/loadtest` + `summary.json` + `report.md` |
| 超时 | server ready 30s / driver 300s / server stop 30s | `--server-ready-timeout` / `--driver-timeout` / `--server-stop-timeout` |

### 2.3 独立进程与每组输出路径

脚本顺序执行 16 组（不并发，避免同机资源竞争与端口冲突）：

1. 若未传 `--loadtest-bin`，先在 `go build -o <output-dir>/bin/loadtest ./scripts/loadtest` 构建当前 `scripts/loadtest`（不修改 `scripts/loadtest/*.go`）；
2. 每组创建独立目录 `<output-dir>/<case-id>/`：
   - `server.json`（`-role server -out .../server.json`）
   - `server.txt`（server stdout 重定向，含 `SERVER_START`/`SERVER_CONFIG`/周期 `SERVER_SNAPSHOT`/`SERVER_FINAL`/`# ServerStats selected:`）
   - `server.stderr.log`
   - `driver.json`（`-role client -out .../driver.json`）
   - `driver.txt`（driver stdout 重定向：`RAMP_START`/`STAGE`/`STAGE_COHORT`/`FINAL` 等）
   - `driver.stderr.log`
3. 启动 server 后轮询 `server.txt` 出现 `SERVER_CONFIG`（在 `srv.Start(ctx)` 之后立即输出）作为就绪标记，并检查进程存活；超时/提前退出记录失败；
4. driver 结束后等待 `post-driver-grace`，按停止模式优雅停止 server，收集 JSON/TXT；
5. 无论用例成败都执行校验；汇总写 `<output-dir>/summary.json`（含每组命令、退出码、错误列表、指标、路径）与 `<output-dir>/report.md`（Markdown 表格与失败摘要）；
6. 任一组失败时脚本最终退出码非 0（默认跑完剩余组以便汇总完整矩阵；`--fail-fast` 可提前停止）。

## 3. 脚本用法

脚本路径：`.github/scripts/run_slow_consumer_matrix.py`（Python 3 标准库，无第三方依赖）。

```bash
# 语法检查与自检/命令计划（不构建、不启动进程、不写文件）
python3 -m py_compile .github/scripts/run_slow_consumer_matrix.py
python3 .github/scripts/run_slow_consumer_matrix.py --self-test
python3 .github/scripts/run_slow_consumer_matrix.py --dry-run

# 完整 16 组矩阵（2026-12-29 已执行，结果见第 5 节）
python3 .github/scripts/run_slow_consumer_matrix.py \
  --profile performance \
  --config example/config.performance.json \
  --clients 10000 --stages 10000 --hold 5s \
  --send-interval 2s --broadcast-interval 1s --stats-interval 2s \
  --ramp-workers 16 --source-ips 127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9,127.0.0.10,127.0.0.11,127.0.0.12 \
  --echo-payload-size 64 --broadcast-payload-size 64 \
  --slow-consumer-mode stall \
  --output-dir testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29

# 快速子集/短时调试（示例：仅 0%/5% × workers 4/16，100 连接，duration 模式）
python3 .github/scripts/run_slow_consumer_matrix.py \
  --ratios 0,5 --workers 4,16 --clients 100 --stages 100 --hold 3s \
  --server-stop-mode duration --server-duration 60s --server-stop-timeout 90 \
  --output-dir /tmp/wsx-slow-matrix-smoke

# slow 延迟模式（100ms/条）示例
python3 .github/scripts/run_slow_consumer_matrix.py \
  --slow-consumer-mode slow --slow-consumer-delay 100ms \
  --output-dir /tmp/wsx-slow-matrix-delay

# 压力/大消息专项示例（非默认矩阵；按需放宽门禁或接受有界隔离计数需单独评审）
python3 .github/scripts/run_slow_consumer_matrix.py \
  --ratios 5 --workers 4,16 --clients 1000 --hold 25s \
  --slow-echo-payload-size 1048576 \
  --max-server-echo-errors 100000 --max-callback-errors 100000 \
  --output-dir /tmp/wsx-slow-matrix-stress
```

常用参数说明：

- `--loadtest-bin PATH`：复用已构建二进制；默认自动构建到 `<output-dir>/bin/loadtest`。`--go-bin` 可替换 `go` 可执行文件。
- `--ratios` / `--workers`：覆盖矩阵网格（默认 `0,1,5,10` / `1,4,8,16`）；ratio 取值 `[0,100)`，workers `[1,64]`。
- `--clients` / `--stages`：ramp 档位；`--stages` 为空使用 `--clients`，多档为逗号分隔严格递增。脚本会按每档校验 target/connected/auth 与完整性，最终 `clients_total` 必须等于最后一档。
- `--hold` / `--send-interval` / `--broadcast-interval` / `--stats-interval`：Go duration 字符串原样传给 loadtest。
- `--echo-payload-size` / `--broadcast-payload-size` / `--slow-echo-payload-size`：payload 大小（字节）；`slow-echo-payload-size=0` 不传该 flag（沿用 echo size）。
- `--server-stop-mode {signal,duration}` 与 `--server-duration`：`signal` 模式默认不传 `-server-duration`（可通过 `--server-duration` 加安全上限，但到期会按 `duration` 停止并使 stop_reason 门禁失败）；`duration` 模式必须提供足够长的 `--server-duration`（需覆盖 client 启动 + ramp/auth/settle/hold + 收尾；注意 server 从启动即计时），且 `--server-stop-timeout` 需覆盖 driver 结束后 server 剩余运行时间（默认 30s，不够时请显式调大，否则脚本会判定超时并终止）。
- 超时：`--server-ready-timeout`、`--driver-timeout`、`--server-stop-timeout`、`--post-driver-grace`（秒）。
- 门禁覆盖：`--min-completeness`、`--max-*-goroutines-peak`、`--max-*-rss-peak-kb`、`--max-goroutines-after`、`--max-fds-after`、`--max-write-errors`、`--max-write-close-errors`、`--max-write-timeouts`、`--max-drain-timeouts`、`--max-force-closed`、`--max-server-echo-errors`、`--max-server-broadcast-errors`、`--max-callback-errors`（默认均为严格 0/严格上界；仅压力专项按评审口径调整）。
- `--dry-run`：运行内置自检（矩阵生成、命令拼接、校验门禁合成用例），打印 16 组完整命令计划、端口、输出路径与自动 goroutine 上界；不创建目录、不构建、不启动进程。
- 退出码：`0` 全部通过；`1` 构建失败或任一用例失败/门禁违规；`2` 参数错误。

### 3.1 自检结果（2026-12-29，已执行）

```text
$ python3 -m py_compile .github/scripts/run_slow_consumer_matrix.py
# 通过（无输出）
$ python3 .github/scripts/run_slow_consumer_matrix.py --self-test
SELF-TEST: validating matrix generator, command builder and gates
SELF-TEST: matrix generation and command builder OK
SELF-TEST: validation gates OK
$ python3 .github/scripts/run_slow_consumer_matrix.py --dry-run
# 通过：生成 16 组计划（r00-w1..r10-w16，端口 18180..18195），打印 server/driver 命令与输出路径
DRY-RUN plan: 16 cases
```

自检覆盖：16 组网格与独立端口、ratio 0 使用 `-slow-consumer-mode none`、ratio>0 使用 stall/slow、仅使用现有 flags（断言不包含新增 TLS/SNI flags）、合成通过报告与 fast 完整率/队列满/写错误/强制关闭/goroutine/RSS/清理客户端非零/驱动非零退出码等违规报告均按预期失败。**16 组真实矩阵已执行，见第 5 节。**

## 4. 门禁阈值与校验规则

脚本内置校验与 `.github/scripts/check_loadtest.py` 保持同源/一致口径（JSON 字段读取、完整性百分比、`require_zero`/`stop_err` 语义、`ServerStats` 广播/预算/shadow 零值、goroutine/RSS 峰值上界），并针对独立进程慢消费者矩阵补充：

### 4.1 硬门禁（任一项失败该用例 FAIL，脚本非零退出）

Driver（`-role client` ramp 报告）：

- 进程退出码 `rc == 0`；报告 `role=client`、`mode=ramp`；`stages` 目标与预期档位一致；
- 每档 `status == "pass"`、`reason` 为空；`connected == target`、`auth_ok >= connected`；
- `ramp_errors`、`auth_errors`、`echo_errs`（发送错误）、`parse_errs`、`bcast_errors` 均为 0；
- fast echo 完整率 `echo_recv/echo_sent >= --min-completeness`（默认 99.9%，归档目标为 100%）；
- fast broadcast 完整率 `bcast_recv/bcast_expected >= --min-completeness`，且 `bcast_expected > 0`（0 视为无法验证直接失败）；
- ratio > 0 时 `cohorts` 必须存在且 `mode`/`ratio` 正确；慢连接数 `slow.clients == max(1, ceil(target*ratio))`、`fast.clients == target - slow.clients` 且 fast 至少 1 个；`cohorts.fast.send_errors == 0`；`cohorts.fast.echo_recv/fast.echo_sent >= --min-completeness`；`cohorts.fast.bcast_recv == stage.bcast_recv`（fast 广播计入 stage 广播期望窗口）；
- `final.connect_errors`、`final.auth_send_errors`、`final.callback_errors`（默认阈值 0）均为 0；`final.stop_err` 为 nil/空；`final.stop_reason` 为空；`final.clients_total == 最后档位`；driver 视角 `final.server_clients == 0`；
- driver 阶段 goroutine 峰值 `>0` 且 `<= --max-driver-goroutines-peak`（默认 `6*max_stage+2000`，10k 档默认 62000）；RSS 峰值 `>0` 且 `<= --max-driver-rss-peak-kb`（默认 4GiB=4194304KB）；
- 关闭后 driver `goroutines_after <= --max-goroutines-after`（默认 64）、`fds <= --max-fds-after`（默认 64）。

Server（`-role server` 报告）：

- 进程退出码 `rc == 0`；报告 `role=server`；`server.write_model == "pool"`、`server.write_pool_workers == 期望 workers`；
- `server.stop_reason` 匹配预期（`signal` 模式为 `signal`，`duration` 模式为 `duration`）；`server.stop_err` 为 nil/空；
- `server.auth_errors`、`server.server_echo_errors`（默认 0）、`server.callback_errors`（默认 0）、`server.broadcast_errors`（默认 0）不超过对应配置阈值；
- `server_stats.Clients == 0`、`Spaces == 0`、`StopRemainingClients == 0`（**清理后客户端/空间/残留连接=0**）；
- `SpaceBroadcastQueueFull == 0`、`SpaceBroadcastFailed == 0`；
- `BudgetAnomalies == 0`、`ForceSettledEntries == 0`、`HeartbeatShadowMismatches == 0`、`SpaceManagerShadowMismatches == 0`；
- writer 池：`WriterPoolMode == "pool"`；`WriterPoolWriteErrors`、`WriterPoolWriteCloseErrors`、`WriterPoolWriteTimeouts`、`WriterPoolDrainTimeouts`、`WriterPoolForceClosed` 默认均须为 0（可用 `--max-*` 按专项放宽）；`WriterPoolPanics == 0`；
- 收尾清理：`WriterPoolPendingClients == 0`、`WriterPoolOverflowWorkers == 0`（Stop 后不应残留 pending/溢出 worker）；
- 资源：server goroutine 峰值 `>0` 且 `<= --max-server-goroutines-peak`（默认 `2*max_stage+2000`，10k 档默认 22000）；RSS 峰值 `>0` 且 `<= --max-server-rss-peak-kb`（默认 4GiB）；`resources.goroutines_after <= 64`、`resources.fds <= 64`。

非门禁观测字段（输出到 `summary.json`，供分析/监控阈值校准，不单独判失败）：

- `WriterPoolSlowWriters`（单次写 ≥100ms 软信号）、`WriterPoolWakes`、`WriterPoolCoalescedWakes`、`WriterPoolBatchRequeues`、`WriterPoolWrites`、`WriterPoolWriteP50/P95/P99Nanos`、`WriterPoolWaitP50/P95/P99Nanos`、`WriterPoolWriteMaxNanos`、`WriterPoolWaitMaxNanos`；
- `server.snapshots[]` 中 `SERVER_SNAPSHOT` 序列的 `server_writer_overflow_workers`、`server_writer_pending_clients` 峰值/收敛过程（脚本摘要取收尾值，原始 JSON 保留完整快照）；
- `StopNotifyDropped`（大规模集中关闭时可出现，soak r3 关闭窗口观测 4,804、压力 pool16 观测 459；非错误但需关注；最终 `Clients=0`/`Spaces=0` 仍为硬门禁）；
- 慢 cohort 的 `echo_sent/echo_recv/bcast_recv/send_errors`（隔离关闭导致的慢连接发送错误按设计不计入 fast 门禁）；
- driver echo/broadcast p50/p95/p99、server 广播 p50/p95/p99、CPU 等。

### 4.2 阈值口径说明

- 默认门禁采用**严格零错误/零队列满/零写错误/零强制关闭**，因为默认 5s 短时小消息（64B）在 `example/config.performance.json`（`send_queue_size=1024`、`max_queued_bytes=128MiB`、`slow_consumer_max_drops=128`）下，2026-12-27 的 3/3 短时用例均未触发溢出/强制关闭；若某用例在默认配置下出现 `ForceClosed/WriteErrors`，应作为失败/回归信号排查，而不是直接视为通过。
- 若后续要验证“有界强制关闭/溢出路径”，应使用压力专项配置/参数（更小队列、1MiB 慢 echo、`slow_consumer_max_drops=1`、25 慢连接等），并单独定义可接受的有界计数门禁；不要直接放宽默认矩阵阈值来掩盖默认路径回归。
- 资源默认上界按档位自动缩放 goroutine，RSS 统一 4GiB；50k/更长 hold 或不同 payload 运行时需显式调参并在结果表注明。
- 脚本与 `check_loadtest.py` 的差异点：`check_loadtest.py` 只校验单个 load/ramp 报告且不读 server-only 报告；本脚本同时校验 driver ramp 与 server 报告，增加 `cohorts.fast`、`write_model/workers`、写错误/强制关闭/最终 pending/overflow、driver/server 收尾 goroutine/FD 与 `Clients=0`，并把 goroutine/RSS 上限按 server/driver 分开。共同点：完整性百分比、`require_zero`、`stop_err`、ServerStats 队列满/失败/预算/shadow、`SERVER_SNAPSHOT`/hold 口径的字段名与判定语义。

## 5. 实测结果（2026-12-29）

> 结果来源：`testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/summary.json` 与 `report.md`（本表由实际运行 JSON 生成，未手工填写数值）；16/16 PASS，任一门禁均无失败。首次使用单源 IP `127.0.0.5` 运行时因累积 10k×16 的 TIME_WAIT 临时端口耗尽导致多组 `ramp_errors`，将默认 `--source-ips` 扩为 8 个本地源 IP 后重跑 16/16 全部通过；这是客户端源端口资源问题，不是服务端广播/writer 池错误。

- 环境：Linux x86_64，Intel N100 4 核，15GiB RAM，kernel `6.6.165-1-MANJARO`，本机 loopback；`go version go1.27.5-X:nodwarf5 linux/amd64`。
- 代码基线：`c5980c4` + 2026-12-29 未提交改动（含 go.mod go1.27.5、loadtest mTLS/SNI 扩展与矩阵脚本）。
- 配置/负载：`example/config.performance.json`，`-profile performance -write-model pool -write-workers {1,4,8,16}`；driver `-mode ramp -stages 10000 -hold 5s -send-interval 2s -broadcast-interval 1s -ramp-workers 16`，echo/broadcast payload 64B，`--slow-consumer-mode stall`（ratio 0 为 `none`），8 个源 IP `127.0.0.5-12`；server `-stats-interval 2s`，driver 结束后 `SIGINT` 优雅停止。
- 生成时间：`2026-12-29T03:10:41Z`，16 组总耗时约 2m21s（每组约 8–10s）。
- 证据哈希：`summary.json` sha256 `c5bccb01c5f468f3d7ded22ac12d8352b6beac928055ee404b0137ac8db1be24`；`report.md` sha256 `5b01a951a3baa2c3768275c6346e62a79cfdd1709037f2d2ec797437d5525ce0`；每组原始 `server.json/server.txt/driver.json/driver.txt` 位于 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/<case-id>/`。

| Case | ratio | workers | 状态 | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | server gor peak/after | driver gor peak | server RSS GiB | driver RSS GiB | write err/close/timeout | drain/force closed | queue full/failed | clients after | 证据 |
|---|---:|---:|---|---:|---:|---:|---:|---|---:|---:|---:|---|---|---|---:|---|
| `r00-w1` | 0% | 1 | PASS | 100.00 | 100.00 | 112.1 | 172.5 | 10026/4 | 30006 | 0.22 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r00-w1/` |
| `r00-w4` | 0% | 4 | PASS | 100.00 | 100.00 | 59.3 | 143.1 | 10036/4 | 30006 | 0.22 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r00-w4/` |
| `r00-w8` | 0% | 8 | PASS | 100.00 | 100.00 | 70.4 | 154.5 | 10035/4 | 30006 | 0.22 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r00-w8/` |
| `r00-w16` | 0% | 16 | PASS | 100.00 | 100.00 | 60.9 | 107.0 | 10045/4 | 30006 | 0.21 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r00-w16/` |
| `r01-w1` | 1% | 1 | PASS | 100.00 | 100.00 | 116.4 | 178.0 | 10028/4 | 30006 | 0.24 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r01-w1/` |
| `r01-w4` | 1% | 4 | PASS | 100.00 | 100.00 | 56.8 | 109.3 | 10031/4 | 30006 | 0.23 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r01-w4/` |
| `r01-w8` | 1% | 8 | PASS | 100.00 | 100.00 | 49.1 | 105.9 | 10056/4 | 30006 | 0.24 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r01-w8/` |
| `r01-w16` | 1% | 16 | PASS | 100.00 | 100.00 | 74.9 | 147.3 | 10050/4 | 30006 | 0.25 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r01-w16/` |
| `r05-w1` | 5% | 1 | PASS | 100.00 | 100.00 | 109.2 | 166.8 | 10026/4 | 30006 | 0.23 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r05-w1/` |
| `r05-w4` | 5% | 4 | PASS | 100.00 | 100.00 | 52.4 | 101.1 | 10052/4 | 30006 | 0.23 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r05-w4/` |
| `r05-w8` | 5% | 8 | PASS | 100.00 | 100.00 | 69.8 | 135.1 | 10034/4 | 30006 | 0.22 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r05-w8/` |
| `r05-w16` | 5% | 16 | PASS | 100.00 | 100.00 | 61.5 | 102.2 | 10040/4 | 30006 | 0.22 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r05-w16/` |
| `r10-w1` | 10% | 1 | PASS | 100.00 | 100.00 | 116.5 | 171.6 | 10027/4 | 30006 | 0.23 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r10-w1/` |
| `r10-w4` | 10% | 4 | PASS | 100.00 | 100.00 | 65.3 | 136.9 | 10035/4 | 30006 | 0.24 | 0.34 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r10-w4/` |
| `r10-w8` | 10% | 8 | PASS | 100.00 | 100.00 | 61.7 | 140.9 | 10036/4 | 30006 | 0.24 | 0.34 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r10-w8/` |
| `r10-w16` | 10% | 16 | PASS | 100.00 | 100.00 | 52.9 | 132.8 | 10044/4 | 30006 | 0.23 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/r10-w16/` |

关键观测：所有 16 组 fast cohort echo/广播 100%、0 错误、`SpaceBroadcastQueueFull/Failed=0`、`WriterPoolWriteErrors/WriteCloseErrors/WriteTimeouts/DrainTimeouts/ForceClosed/Panics=0`、收尾 `Clients=Spaces=StopRemainingClients=0`、goroutine/FD 回落；ratio 0/1/5/10% 与 workers 1/4/8/16 全部通过严格默认门禁。非门禁 `StopNotifyDropped` 等观测详见原始 JSON/summary.json。

## 6. 与已归档 3/3 + 2/2 证据的关系

| 已归档证据 | 覆盖内容 | 结论/限制 | 与本次 16 组矩阵关系 |
|---|---|---|---|
| [`writer_pool_slow_consumer_validation_2026-12-27.md`](writer_pool_slow_consumer_validation_2026-12-27.md) §2（3 用例：`slow-stall5-pool4`、`slow-delay10-pool4`、`slow-stall5-pool16`） | 5% stall pool4/pool16、10% slow(100ms) pool4；10k；5s hold；小消息；独立进程 | 3/3 通过：fast cohort echo/广播 100%、0 错误、写完成/等待分位正常、收尾 `Clients=Spaces=0`、goroutine/FD 回收；但未触发溢出/强制关闭，且不是 0/1/5/10% × 1/4/8/16 完整矩阵 | 这 3 组覆盖矩阵的 `r05-w4`、`r10-w4`（slow 模式而非 stall）、`r05-w16` 的部分配置，但缺少 0%/1%、workers 1/8/16 与其它组合；矩阵需在同一脚本/门禁下统一复测，不能拼凑旧数据替代 |
| [`writer_pool_slow_consumer_validation_2026-12-27.md`](writer_pool_slow_consumer_validation_2026-12-27.md) §5（2 压力用例：25 stall + 1MiB 慢 echo + `max_queued_bytes=2MiB` + `slow_consumer_max_drops=1`，pool4/pool16） | 有界溢出与强制关闭路径；10k；25s hold；临时配置 | 2/2 通过：`OverflowWorkers` 快照峰值 4、收尾 0；`DrainTimeouts=20/24`、`ForceClosed=20/24`、`WriteErrors=24/25`、`WriteTimeouts=13/4`（仅慢连接），fast cohort 100% pass；pool16 `StopNotifyDropped=459`；同时记录 5–10% 大慢 echo 会饱和 worker（试跑 5% stall+128KiB 慢 echo fast echo 仅 38.89%） | 证明“有界隔离/强制关闭+快速 cohort 不受影响”路径真实存在；但默认矩阵使用正常配置（128MiB 队列预算/128 drops）与 64B payload，预期不触发强制关闭，因此默认矩阵采用严格零强制关闭/零写错误门禁，压力专项另行定义有界计数口径；两者互为补充，不可互相替代 |

归档证据文件位于 `testdata/bench/`（20 个 json/txt，3+2 用例各 server/driver 的 json 与 txt）；本次矩阵原始输出应独立存放在 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/` 或指定输出目录，并保持与旧证据分离，避免混淆。

## 7. 限制与后续

- 同机 N100 4 核 loopback、双进程竞争，结果仅用于内部回归/容量与隔离验证，不是生产 SLA；Tier C 正式值需独立 driver 主机/真实网络签核（见 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)）。
- 默认矩阵 5s hold 属短时矩阵，不替代 50k 10m soak；长稳、30m 长稳（已决策不做）、TLS/真实网络 RTT、pool8/16 50k 等不在本矩阵覆盖。
- 脚本使用 `-role server/client` 现有行为；若其他代理在本分支新增 mTLS/SNI flags，本脚本不会传这些 flags，也不依赖其默认值改变性能配置路径；如后续安全 profile 需要 TLS，应另加开关/专门文档与参数，不在本矩阵默认范围。
- 2026-12-29 已完成第 5 节回填；后续如需更大规模/更长 hold/pool8/16 50k/TLS 矩阵，应另立专项并保持本默认矩阵严格门禁不变。
- 重复运行 10k×16 时须使用多源 IP（脚本默认已设为 8 个），避免本机 TIME_WAIT 临时端口耗尽造成 `ramp_errors` 误判。
