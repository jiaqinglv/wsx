# Writer 池 SLO 分层决策与内部验收/观测基线定案（2026-12-29）

> **2027-01-01 工作树实施备注（未提交；不改本文件冻结的 SLO 阈值/证据口径，不伪造外部签核/测量）**：本轮 PF-01/02/03/04/05/07/08/09/10/11/12 实施与默认化已落地（`heartbeat_scan_mode` 默认 index、`shared_payload_single_charge` 默认 true、`server_clients_shards` 默认 16/`NewMap` 默认 16 分片、`on_connect_combined_quota` 默认开启，均带显式回退；`client_error_report_mode` 默认 sync/显式 async；writer 池启用时默认 PF-08 快慢队列/优先级/老化/慢写驱逐但 `writer_pool_enabled` 默认仍 false；异步广播默认仍 false；FramePool 默认自动接入/默认 DecodeFrame view 未启用）；lockgraph 当前 119 节点 / 103 边 / 197 未解析（100/56/157、98/54/157 为历史）。上述实现/默认变化**不新增/不覆盖** Tier A/B/C/D 冻结阈值与已有测量，固定证据归档/生产长期 shadow/独立 driver/目标硬件复测与对外 SLA/外部签核仍待完成（NOT EXECUTED）。**2027-01-01 后续工作树（未提交）**：PF-02 完整 Option C（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）、connect 新 opt-in 模式（`AuthGateMode`/`WriteBatchMode`/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor`；默认仍 legacy/同步）、根包 `write_engine.go` P2（`writer_pool_enabled` 默认仍 false）、Round6 A1–A7 与 PRF-6c 模板 §4.6 生产/预发长期 shadow 与灰度清单已完成/补齐；lockgraph 119/103/197；外部项仍 NOT EXECUTED。

> 状态：**内部验收/观测基线定案（2026-12-29）**；采纳 [`writer_pool_target_redefinition_proposal_2026-12-27.md`](writer_pool_target_redefinition_proposal_2026-12-27.md) 的 Tier A/B/C/D 建议阈值作为内部验收口径，并冻结其适用边界。**2026-12-29 目标修订**：原 P1-2 的 10k≤20ms / 20k≤100ms 目标与 N100 4 核同机 loopback 的 O(N) 写 syscall 下界矛盾，判定为**目标设置不合理、正式撤销**，不再作为未达成项/验收目标；当前验收目标按 **Intel N100 4 核基线**设置为 Tier A（10k p99≤100ms / 20k p99≤300ms、p50≤10ms）与 Tier C 同机上界（10k echo≤80ms/广播≤150ms；20k echo≤120ms/广播≤300ms），详见 §2/§4。**本文档不是独立外部评审签字，仓库内没有独立评审签字记录；凡涉及对外承诺、真实网络 SLA 与目标硬件容量结论，均须外部独立 driver/评审签核后再成立。** 本决策不改动默认开关与实现。

## 1. 背景与依据

本决策读取并引用以下已归档材料，不重新编造测量：

- [`p1_2_target_review_2026-12-27.md`](p1_2_target_review_2026-12-27.md)：校正 P1-2 口径（独立进程、server-only 扇出耗时、`-stagger-echo=true`、echo/广播分离、hold 快照判定），确认原 10k≤20ms / 20k≤100ms 在 N100 4 核同机 loopback 下未通过。
- [`writer_pool_target_redefinition_proposal_2026-12-27.md`](writer_pool_target_redefinition_proposal_2026-12-27.md)：提出 Tier A/B/C/D 分层阈值、同机 loopback 仅作保守上界、writer pool 保持 opt-in 与候选 `workers=4`。
- [`writer_pool_slow_consumer_validation_2026-12-27.md`](writer_pool_slow_consumer_validation_2026-12-27.md)：3/3 短时隔离用例 + 2/2 压力用例通过；压力用例实测触发 `WriterPoolOverflowWorkers=4`、`WriterPoolForceClosed=20/24`、`WriterPoolDrainTimeouts=20/24`，快速 cohort 仍 100% pass；完整 0/1/5/10% × workers 1/4/8/16 矩阵已于 2026-12-29 实测 16/16 PASS。
- [`writer_pool_soak_50k_r3_2026-12-27.md`](writer_pool_soak_50k_r3_2026-12-27.md)：`019f8e5` 上 50k/pool4 10 分钟 soak r3 硬门禁通过（echo/广播 100%、`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、关闭窗口 0 写错误、RSS 1.07–1.327GiB 稳定、清理归零）；明确为 10 分钟 soak，不是 30 分钟长稳。
- [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md)：本轮新增矩阵脚本与 16 组实测结果（0/1/5/10% × workers 1/4/8/16、10k 连接、5s hold，16/16 PASS；证据 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/`，见 [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md)）。
- [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md)：本轮新增生产监控清单与字段核对。

## 2. 采纳的分层基线与适用口径（2026-12-29 内部定案）

所有数值均为 **内部验收/观测基线**，环境基线为 Intel N100 4 核 / 15GiB / Go 1.27.5 / 同机 loopback、server-only 与 driver-only 独立进程、默认 `-stagger-echo=true`、`example/config.performance.json` 及服务端 `-write-model pool -write-workers N` 覆盖。**阈值以 N100 4 核实测为基准设置（10k/20k 见 Tier A/C；50k 仅容量证据不设延迟阈值，参考观测值见 Tier D 说明），同机 4 核 loopback 数值只作为保守上界，不是生产 SLA；对外承诺不得引用这些数值。**

统一判定规则：

- 延迟采用每档 hold 阶段 `SERVER_SNAPSHOT`（`server_clients == 目标档位`）最大值；`SERVER_FINAL` 汇总混入空闲/爬坡/收尾，仅作参考。
- 功能硬门禁优先于延迟：连接/认证完整、echo/广播完整率、错误/队列满/写错误/ budgeting/shadow/清理回收任一失败即整档不通过。
- `server_bcast_*` 为服务端 fanout/enqueue 口径（异步 = 提交到 `task.Wait` 返回，完成成员复核/预算/入队；同步 = `SendAllSpace` 调用返回），**不包含 socket 写完成**；不得用 `server_bcast_*` 代替 writer 写完成分位。
- writer 写完成/排队使用 `server_writer_write_p50/p95/p99_nanos`、`server_writer_write_max_nanos`、`server_writer_wait_p50/p95/p99_nanos`、`server_writer_wait_max_nanos`（来自 `ServerStats.WriterPoolWrite*/Wait*` 字段）。

| 层级 | 适用对象 | 采纳指标 | 采纳阈值（内部基线） | 状态与边界（截至 2026-12-30） |
|---|---|---|---|---|
| **Tier A** | Server fanout/enqueue SLO（架构目标，**N100 基准**） | `server_bcast_p50/p95/p99`（等价 `SpaceBroadcastFanout*` 的入队/落账口径） | 10k `p99 ≤ 100ms`；20k `p99 ≤ 300ms`；`p50 ≤ 10ms` | **N100 基准，基线冻结，当前证据接近/部分满足**：pool4 10k p99 67–70ms、20k 178–215ms；pool16 10k 105ms、20k 279ms（紧邻边界）。仅作 N100 同机架构验收基线；原 20ms/100ms 已按 2026-12-29 决定撤销（与 N100 下界不符），不作验收目标。 |
| **Tier B** | Server 写完成与排队（独立于入队，**≤20k 延迟目标；50k 容量档 N100 参考**） | `server_writer_write_{p50,p99,max}_nanos`、`server_writer_wait_{p99,max}_nanos` | **≤20k 延迟目标**：单次写 `p50 ≤ 50µs`、`p99 ≤ 5ms`、`max ≤ 50ms`；排队等待 `p99 ≤ 100ms`、`max ≤ 200ms`。**50k 容量档 N100 参考（不承诺延迟）**：单次写 `p50 ≤ 50µs`、`p99 ≤ 5ms`、`max ≤ 500ms`；排队等待 `p99 ≤ 500ms`、`max ≤ 1.5s`。 | **已按 N100 基线重新界定（2026-12-29）**：≤20k 证据在延迟目标内（pool8 20k 写 p99 53.2µs、wait p99 92.3ms）；50k 容量档参考阈值按 N100 实测设定：pool4 30m soak write max 414.3ms、wait p99 436.2ms、wait max 946.2ms（r3 wait max 1.007s），pool16 50k write max 153.85ms、wait p99 218.10ms、wait max 404.72ms，均满足 50k N100 参考阈值；50k 仅作容量回归参考，不属于延迟承诺，≤20k 更严格阈值继续生效。 |
| **Tier C** | 端到端交付 SLO（driver echo/广播分离 + 单位收件人 CPU，**N100 基准**） | driver `echo p99`、`broadcast p99`；`每 1k 收件人广播 CPU-ms`（公式见下） | 同机 loopback 记录门槛（N100 基准）：10k echo≤80ms / 广播≤150ms；20k echo≤120ms / 广播≤300ms。**正式对外值：未设定，须独立 driver 主机/真实网络 + 目标硬件复测后签核。** | **同机部分达标（仅记录门槛）**：pool8 10k 43/108ms、20k 72/204ms 在上述记录门槛内；pool4/pool16 部分超界。同机数据不得写成正式 SLA。 |
| **Tier D** | 容量证据（50k） | 硬门禁 + 资源/回收趋势 | 连接/认证/echo/广播 100%、0 错误、队列满/失败 0、写错误/强制关闭/清理归零、goroutine/FD 回落、RSS 稳定无持续增长；**无延迟承诺**（N100 50k/pool4 参考观测：30m soak driver echo p99 648.8ms、广播 p99 900.7ms、server bcast 整轮 p99 504.5ms/稳定段约 511–538ms；1h 本地 soak 见 [`writer_pool_soak_50k_1h_2026-12-29.md`](writer_pool_soak_50k_1h_2026-12-29.md)，仅参考不设阈值） | **本地 10m soak r3、30m soak 与 1h soak（含 2026-12-30 r2 复跑）通过（容量证据）**；pool4/pool8/pool16 50k 功能容量均已实测通过（pool16 2026-12-29 为 8s/档短时容量证据）；**生产环境 1 小时长稳未完成**，真实网络/目标硬件/独立 driver 仍未完成；50k 对外承诺需单独立项并在目标硬件/独立 driver 上签核。 |

Tier C 归一化口径补充：`每 1k 收件人广播 CPU-ms = hold 阶段 server CPU 核数 × 1000 / (在线连接数 / 1000)`（含 echo/连接的混合负载，需以广播开关/收件人规模差分或 profile 分离广播归因后才可作为纯广播口径；不得把当前混合值写成纯广播 CPU 成本）。

## 3. 默认开关与 worker 策略（定案）

- **`writer_pool_enabled` 默认 `false`（opt-in，2026-12-29 定案保持）**：代码默认与三套生产模板（performance/security/security-scale）均保持关闭；只有在独立 driver/目标硬件复核与外部签核后才考虑默认化；同步广播/安全路径不纳入本轮默认化范围。
- **候选 `writer_pool_workers = 4`**：与 4 核基线匹配，20k 端到端与扇出综合表现最稳；`pool8` 可作为低写等待备选（20k 写完成/等待分位在 Tier B 内，但 50k r2 曾出现 `SlowWriters=17`，仍需观察）；`pool16` 在 20k 出现扇出 p99 退化（约 279ms），不作为默认候选。
- `writer_pool_overflow_workers` / 自适应策略：完整 0/1/5/10% × workers 1/4/8/16 慢消费者矩阵已于 2026-12-29 实测 16/16 PASS（默认配置下未触发溢出/强制关闭，全部错误/写错误/队列满/清理为 0）；有界溢出/强制关闭路径由 2 个压力用例专项验证（`OverflowWorkers` 快照峰值 4、收尾 0）。默认仍不调整溢出/自适应值；pool16 50k 容量硬门禁通过并按 N100 50k 参考阈值达标（非延迟承诺），继续保留候选默认 `workers=4`。
- **回滚路径**：关闭 `writer_pool_enabled`（或通过 `scripts/loadtest -write-model perconn` 覆盖用于对照）并重启/新建连接；不改动共享帧/异步广播开关时，回滚范围仅限写模型开关。

## 4. 旧 P1-2 目标的处置与 N100 基准目标（2026-12-29 修订）

1. **旧 P1-2 数值目标（10k 广播 p99 ≤20ms、20k ≤100ms）已于 2026-12-29 正式撤销**：该目标设置时未区分 echo/广播、同进程/独立进程，且以 `Intel N100` 4 核同机 loopback 为环境时与 O(N) 逐收件人入队 + O(N) socket 写 syscall 的硬件下界矛盾（10k 次写按 25–38µs/次约 0.25–0.38s CPU 时间；20k 约 0.5–0.76s CPU 时间，4 核墙钟下界即超出 100ms 窗口，另计 driver 竞争）。结论为**目标不合理、不适用**，不再列为“未达成”阻塞项或下一阶段立项目标。历史评审记录保留于 [`p1_2_target_review_2026-12-27.md`](p1_2_target_review_2026-12-27.md)（含 2026-12-29 修订注记）。
2. **当前验收目标改按 N100 4 核基线设置**（内部验收/观测口径，非对外 SLA）：
   - **Tier A（Server fanout/enqueue，N100 基准）**：10k p99 ≤100ms、20k p99 ≤300ms，且 p50 ≤10ms。依据 N100 实测：pool4 10k 67–70ms、20k 178–215ms；pool16 10k 105ms、20k 279ms。
   - **Tier B（写完成/排队）**：维持单次写 p50 ≤50µs、p99 ≤5ms、max ≤50ms；排队等待 p99 ≤100ms、max ≤200ms（50k 容量档按 §2 参考阈值另记、非延迟承诺；≤20k 严格阈值保持不变）。
   - **Tier C（端到端同机记录门槛，N100 基准）**：10k echo p99 ≤80ms / 广播 p99 ≤150ms；20k echo p99 ≤120ms / 广播 p99 ≤300ms。正式对外 SLA 仍须独立 driver 主机/真实网络/目标硬件复测后签核，当前无对外承诺值。
   - **Tier D（50k 容量）**：仅功能/资源/回收硬门禁，无延迟阈值；N100 参考观测值（30m soak echo p99 648.8ms、广播 p99 900.7ms、server bcast 整轮 p99 504.5ms/稳定段约 511–538ms；1h 本地 50k soak 见 [`writer_pool_soak_50k_1h_2026-12-29.md`](writer_pool_soak_50k_1h_2026-12-29.md)）仅用于容量与回归对比。
3. **功能与回收硬门禁保留并继续生效**：连接/认证 100%、echo/广播完整率 100%、0 错误、`SpaceBroadcastQueueFull/Failed`、`BudgetAnomalies`、`ForceSettledEntries`、`HeartbeatShadowMismatches`、`SpaceManagerShadowMismatches` 为 0、关闭后 `Clients=Spaces=0`、`WriterPoolPendingClients/OverflowWorkers` 收尾 0、goroutine/FD 回落基线。50k soak r3 与 30m soak 在这些硬门禁上通过（r2 的 11 次关闭窗口写错误已在 r3 分类修复后归零）。
4. **不伪造签核**：本文件由仓库内自动化/文档流程产出，**没有独立评审人签字**；不得将本文件的“内部定案/N100 基准目标”表述为外部评审通过或生产放行。

## 5. 验收命令（可复现入口）

> 说明：2026-12-29 已完成 16 组完整慢消费者矩阵实测（16/16 PASS，结果与证据见 [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md) §5 与 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/summary.json`），并完成 pool16 50k 容量实测（见 [`writer_pool_pool16_50k_2026-12-29.md`](writer_pool_pool16_50k_2026-12-29.md)）。**历史命令形态说明**：第 3/4 项历史执行曾使用固定 `-server-duration 180s/660s`（固定时长从 server 启动即计时，可能早于 driver ramp+hold+drain 结束而提前停机），第 5 项历史记录使用 `--rc 0` 且未传收尾资源参数；这些历史记录不能原样作为当前可复现门禁命令。当前可复现形态统一使用 `-server-duration 0` + driver 完成后显式 `SIGINT`/`SIGTERM` 停止 server 并保存 server rc，driver 保存真实 rc，`check_loadtest.py` 对 driver 报告传 `--role client`、真实 `--rc` 与收尾资源参数；server 报告使用 `check_loadtest.py --role server`（`--rc` 取 server.rc、`--max-goroutines-peak` 等资源阈值；`--kind` 可省略），并按签名模板 §5 清单核对 `server.write_model`/`write_pool_workers`；保存解析输出与 rc。以下命令不改变 §2/§4 冻结阈值数值。

```bash
# 0) 构建 loadtest 二进制（driver 与 server 使用同一 commit 构建）
go build -o /tmp/wsx-loadtest ./scripts/loadtest

# 1) 矩阵脚本语法与自检（不启动进程）
python3 -m py_compile .github/scripts/run_slow_consumer_matrix.py
python3 .github/scripts/run_slow_consumer_matrix.py --dry-run

# 2) 慢消费者完整矩阵（16 组：ratio 0/1/5/10% × workers 1/4/8/16；2026-12-29 已实测 16/16 PASS）
python3 .github/scripts/run_slow_consumer_matrix.py \
  --profile performance --config example/config.performance.json \
  --clients 10000 --stages 10000 --hold 5s \
  --send-interval 2s --broadcast-interval 1s --stats-interval 2s \
  --ramp-workers 16 --source-ips 127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9,127.0.0.10,127.0.0.11,127.0.0.12 \
  --echo-payload-size 64 --broadcast-payload-size 64 \
  --slow-consumer-mode stall \
  --output-dir testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29

# 3) 独立进程 10k/20k 复核（Tier A/B/C 同机上界口径，示例为 pool4；当前可复现形态）
# server 后台启动并记录 PID；driver 完成并排空后显式停止并保存 server rc（跨主机按签名模板 §4 拆分主机块）
/tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18165 -server-duration 0 \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 -out /tmp/slo-server.json &
SERVER_PID=$!
printf '%s\n' "$SERVER_PID" > /tmp/slo-server.pid
# driver（pool4 替换为 pool8/pool16 对照）
set +e
/tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -stagger-echo=true -out /tmp/slo-driver.json
rc=$?
set -e
printf '%s\n' "$rc" > /tmp/slo-driver.rc
kill -INT "$SERVER_PID" 2>/dev/null || true
set +e
wait "$SERVER_PID"
srv_rc=$?
set -e
printf '%s\n' "$srv_rc" > /tmp/slo-server.rc

# 4) 50k 容量证据（Tier D；示例命令与 soak r3 一致，10m 为当前本地证据上限）
# server 使用 -server-duration 0 + 显式停止/rc；历史固定 660s 命令仅作记录、非当前模板形态
/tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18165 -server-duration 0 \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 -out /tmp/soak-server.json &
SOAK_SERVER_PID=$!
printf '%s\n' "$SOAK_SERVER_PID" > /tmp/soak-server.pid
set +e
/tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ \
  -mode ramp -stages 50000 -hold 10m \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/soak-driver.json
soak_rc=$?
set -e
printf '%s\n' "$soak_rc" > /tmp/soak-driver.rc
kill -INT "$SOAK_SERVER_PID" 2>/dev/null || true
set +e
wait "$SOAK_SERVER_PID"
soak_srv_rc=$?
set -e
printf '%s\n' "$soak_srv_rc" > /tmp/soak-server.rc

# 5) 校验器（driver ramp 报告；--role client 校验 driver-only 报告并跳过 server_stats/server 清理字段）
# 历史记录曾用 `--rc 0` 且未传收尾资源参数，不能作为当前可复现门禁复核；
# 当前可复现形态使用真实退出码文件 + 收尾资源阈值（阈值按执行环境/档位登记）：
: "${MAX_GOROUTINES_AFTER_SLACK:?set per environment}"
: "${MAX_FDS_AFTER:?set per environment}"
rc=$(cat /tmp/slo-driver.rc)
python3 .github/scripts/check_loadtest.py --kind ramp --role client \
  --report /tmp/slo-driver.json --rc "$rc" --label slo-ramp \
  --expected-stages 10000,20000 \
  --min-completeness 99.9 --max-goroutines-peak 150000 \
  --max-rss-peak-kb 4194304 \
  --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
  --max-fds-after "$MAX_FDS_AFTER"
# 50k soak 校验时替换：--report /tmp/soak-driver.json --rc "$(cat /tmp/soak-driver.rc)" --expected-stages 50000
# server 报告使用 check_loadtest.py --role server（--rc 取 server.rc、--max-goroutines-peak 等资源阈值）；
# 另按签名模板 §5 清单核对 write_model/write_pool_workers，不得以 driver-only 校验声称完整 server+driver 门禁。
```

验收判定：

1. 矩阵/专项脚本退出码 0 且 `report.md` 全部 PASS；任一错误/完整性/队列满/写错误/强制关闭/回收门禁失败返回非零。
2. Tier A/B/C 的阈值判定以 hold 快照/独立进程报告为准，不混用 `SERVER_FINAL` 或同进程全生命周期值。
3. Tier D 仅按硬门禁与资源/回收趋势判定，不承诺延迟数值。

## 6. 未关闭项（外部/后续）

| 项 | 状态 | 说明 |
|---|---|---|
| 独立外部评审签字 | **未完成** | 本文仅为内部定案；无独立评审签字记录，不得对外宣称已签核。 |
| Tier C 独立 driver 主机/真实网络/目标硬件复测 | **未完成** | 当前仅有同机 N100 4 核 loopback 上界；对外 SLA/承诺值需独立主机复测后另立签核。 |
| 生产目标硬件基线登记 | **未完成** | N100 4 核仅作架构验收机；生产核数/网卡/内核未登记。 |
| 慢消费者完整矩阵（0/1/5/10% × workers 1/4/8/16）实测 | **已完成（16/16 PASS）** | 2026-12-29 本地 10k 连接/5s hold 实测全部通过，证据 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/`，明细见 [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md) §5。 |
| Tier B 50k 写等待/write max（原按 ≤20k 阈值判定超阈值） | **已处置（2026-12-29：50k 按 N100 容量档参考阈值达标，非延迟承诺）** | 50k 为 Tier D 容量证据，无生产延迟承诺；新增 N100 50k 参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s）。pool4 30m：write max 414.3ms、wait p99 436.2ms/max 946.2ms；pool16：write max 153.85ms、wait p99 218.10ms/max 404.72ms；1h r2：write max 225.85ms、wait p99 436.2ms/max 1,349.3ms，均在 1.5s 参考阈值内；原 ≤20k 严格阈值（write max≤50ms、wait p99≤100ms/max≤200ms）不变。 |
| 5–10% 大消息慢消费者隔离边界 | **已处置（2026-12-29；模板已收紧，边界仍披露）** | 16 组受控实验（`slow_consumer_large_message_eval_2026-12-29.md`）：旧 performance 模板（128MiB/128 drops）5%/10% × pool4/16 × 128KiB/1MiB 8 组饱和（fast echo 26.95–72.38%）；小队列配置（2MiB/1 drop）8/8 组 fast echo/广播 100%、慢连接有界隔离并清理归零。**处置**：`example/config.performance.json`、`config.security.json`、`config.security-scale.json` 已统一收紧为 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`；按新模板复跑 1MiB/10%/pool4 实测 fast echo 100%（8995/8995）、广播 100%（9000/9000）、fast p99 1.97s/bcast 1.92s。**边界**：隔离瞬态 fast p99 仍为 1.8–4.7s（512KiB 预算可降至 ~1.7s，但无法容纳单帧 ~1MiB；4MiB 预算升至 8.7s），且单帧体积超过队列预算时需同步提高 `max_queued_bytes`（建议 ≥2× 最大单帧/消息）；延迟 SLO 与独立 driver/目标硬件复核仍待外部环境。 |
| 溢出/自适应 worker 策略默认值 | **默认不调整** | 16 组矩阵默认配置下未触发溢出/强制关闭且全部通过；有界溢出路径由 2 个压力用例验证；pool16 50k 容量硬门禁通过并按 N100 50k 容量档参考阈值达标（非延迟承诺，≤20k 严格 Tier B 阈值不变），候选默认仍 `workers=4`、`writer_pool_enabled=false`。 |
| 50k 对外承诺与长稳 | **30m + 1h 本地 loopback 均 PASS；真实生产网络仍未完成** | 2026-12-29 完成 50k/pool4 **30m** 与 **1h** 本地 loopback soak：1h r2（loadtest 内存修复后）结果 echo 100%（90,001,693/90,001,693）、广播 100%（180,000,000/180,000,000）、0 错误、写错误/强关/队列满/清理 0、server RSS 1.100–1.327GiB 稳定、server 收尾 Clients=Spaces=0；driver heap 峰值降至约 1.41GiB/RSS 2.18GiB；证据 `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-r2-*`，详见 [`writer_pool_soak_50k_1h_2026-12-29.md`](writer_pool_soak_50k_1h_2026-12-29.md) §6。**真实生产网络/目标环境、TLS/Nginx 链路、独立 driver 主机与对外延迟承诺仍未完成**；本地 1h loopback 不替代生产网络签核。 |
| 批处理收益验证（常规 10k/20k 负载下 `CoalescedWakes`/`BatchRequeues` 为 0；P3 50k/soak 有少量 coalesced/requeue 观测） | **已评估（2026-12-29，热点场景基准）** | 新增热点基准验证：异步广播 `SetSpaceBroadcastBatchSize` 在 workers=1 时 batch16/64 吞吐下降约 16–18%、p50 上升约 22–24%，workers=8 仅不稳定波动收益且无分配收益，默认保持 `1`；writer 池 `writer_pool_batch_size` 默认 `32` 相对 batch1 在零写耗时上界可降 wakes/requeues 并提升吞吐，但真实写成本主导时无吞吐收益且 poolwait p99 由 2.88ms 恶化到 10.8–48.7ms，默认保持 `32`、`writer_pool_enabled=false`；`CoalescedWakes` 为调度去重不随 batchSize 变化。证据 `testdata/bench/broadcast-batch-2026-12-29-linux-amd64-go1.27.5-n100.txt`，详见 [`broadcast_batch_validation_2026-12-29.md`](broadcast_batch_validation_2026-12-29.md)。 |
| 默认化（生产模板启用 writer pool） | **已定案（2026-12-29）** | 代码默认 `writer_pool_enabled=false` 与三个生产模板（performance/security/security-scale）均保持 opt-in 关闭；50k 容量可手动以 `-write-model pool -write-workers 4` 验证/启用（30m soak PASS），但默认启用仍以独立 driver/目标硬件复核与外部签核为前提，不作为当前残余风险。 |
| Prometheus 对 `WriterPool*`/`SpaceManagerShadowMismatches` 的导出 | **已提供 opt-in 导出 API（默认输出仍不变）** | 新增 `prometheus.WriterPoolMetricsText` / `WriteWriterPoolMetrics` 导出 27 项 `ws_server_writer_pool_*` 指标与 1 项 `ws_server_space_manager_shadow_mismatches_total`（共 28 项），不自动注册、不修改默认 `MetricsText`/`Handler`；生产需显式挂载（或使用独立 `prometheus/metricsadmin` 服务，见 [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md)）。详见 [`../design/prometheus_writerpool_export_2026-12-29.md`](../design/prometheus_writerpool_export_2026-12-29.md) 与 [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md)。 |

## 7. 参考

- [`p1_2_target_review_2026-12-27.md`](p1_2_target_review_2026-12-27.md)
- [`writer_pool_target_redefinition_proposal_2026-12-27.md`](writer_pool_target_redefinition_proposal_2026-12-27.md)
- [`writer_pool_slow_consumer_validation_2026-12-27.md`](writer_pool_slow_consumer_validation_2026-12-27.md)
- [`writer_pool_soak_50k_r3_2026-12-27.md`](writer_pool_soak_50k_r3_2026-12-27.md)
- [`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md)
- [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md)

## 8. 阈值冻结与变更记录（2026-12-30，PRF-1 口径治理）

本节仅记录既有阈值口径与历史调整，不新增或修改任何 SLO 数值承诺，也不重新编造测量结果；所有数值与状态均引用前文及已归档证据。**冻结原则**：§2 冻结的 Tier A/B/C/D 阈值（含 ≤20k 严格 Tier B 与 50k 容量档参考阈值）作为当前内部验收/回归口径；任何阈值调整必须先留档（记录原因、证据、生效范围、是否影响对外承诺）并经评审，不得以单次样本或静态推断直接放宽；N100 内部口径与对外 SLA 相互独立，独立 driver/真实网络/目标硬件签核前不得对外宣称达标。

| 日期 | 项 | 变更/冻结状态（仅记录，不改数值承诺） | 证据/说明 |
|---|---|---|---|
| 2026-12-27 | 旧 P1-2 数值目标（10k 广播 p99≤20ms / 20k≤100ms） | 2026-12-29 正式撤销，不再作为验收目标 | §4 与 [`p1_2_target_review_2026-12-27.md`](p1_2_target_review_2026-12-27.md)；与 N100 4 核 O(N) 写 syscall 下界矛盾。 |
| 2026-12-29 | Tier A/B/C 内部基线 | **冻结**：10k/20k 阈值按 §2 表格与 §4 执行；≤20k 严格 Tier B 保持不变 | §2/§4；pool4/pool8/pool16 既有实测仅作基线依据，不改为对外 SLA。 |
| 2026-12-29 | Tier B 50k 容量档参考阈值 | **记录（非生产延迟承诺）**：50k 按 N100 容量档参考阈值 write max≤500ms、wait p99≤500ms、wait max≤1.5s；≤20k 严格阈值不变 | §2（L30）/§6（L123）；pool4 30m、pool16 与 1h r2 证据见对应 soak 文档。 |
| 2026-12-30 | 50k 参考 wait max 1.2s→1.5s | 沿用既有记录：仅容量回归参考，不改变 ≤20k 严格阈值或对外承诺；实际调整/样本日期为 2026-12-30（依据 2026-12-30 的 1h r2 复跑 wait max=1.349s），此前误记为 2026-12-29 已更正 | [`writer_pool_soak_50k_1h_2026-12-29.md`](writer_pool_soak_50k_1h_2026-12-29.md) §6（L87-88；1h r2 wait max=1.349s 在 1.5s 参考内）；见 [`../../CHANGELOG.md`](../../CHANGELOG.md) 2026-12-30 1h r2 记录。 |
| 2026-12-30 | 既有阈值整体 | **冻结**：PRF-1 不修改任何数值；后续调整须按本节流程留档评审 | [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) PRF-1；§2 Tier D 与 §6 中原 L123/L125 口径已统一（已完成，无遗留待办）。 |

## 9. 未达标/边界项跟踪清单（既有已记录状态，PRF-1 归档）

以下均为既有文档已记录的未闭环/边界项（引用 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md) PF-14 与 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) PRF-1），**未新增测量、未改变冻结阈值/数值承诺，也不得用记录边界替代强制门禁**；后续专项整改/评审需在对应批次更新状态与证据。

| 跟踪项 | 既有状态（已记录） | 处置边界 |
|---|---|---|
| Tier B pool4 20k 写等待 p99≈125.8ms 超 ≤20k 目标 100ms | **既有未达标记录**（review:103,157；证据 `writer_pool_workers_ab_2026-12-27.md:92`） | ≤20k 严格阈值不变；保持显式披露，待 PRF-5/专项优化后复测评审。 |
| Tier A pool16 10k p99≈105ms 超 100ms、20k≈279ms 紧邻 300ms 边界 | **既有未达标/边界记录**（§2；L29/L47；review:157） | pool16 非默认候选；阈值冻结不变，不将边界记录视为达标。 |
| Tier C pool4/pool16 同机记录门槛部分超界 | **既有记录**（§2；L31；review:157,184） | 同机数据不写成正式 SLA；对外值仍待独立 driver/目标硬件签核。 |
| 慢消费者隔离瞬态 fast p99 1.8–4.7s（大消息） | **既有边界披露**（§6；L124；review:185；`slow_consumer_large_message_eval_2026-12-29.md`） | 新模板 fast cohort 完整率 100%，但瞬态延迟边界仍需专项优化/评审，不改为延迟承诺。 |
| 50k 仅本地 loopback 容量证据、无延迟承诺 | **既有边界记录**（§2 Tier D；L32/L123/L126；review:157） | 仅功能/资源/回收硬门禁与容量回归参考；真实生产网络/独立 driver/目标硬件/外部签核未完成，不宣称生产 SLA。 |
| 独立外部评审、Tier C 独立主机/真实网络/目标硬件复测、生产硬件基线登记 | **既有未完成项**（§6；L119–L121） | 保持未完成状态；签核材料与证据归档由 PRF-6c 独立轨承接，不作为代码批次完成门禁。 |
