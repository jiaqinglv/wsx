# 生产前灰度与长稳签核记录（2026-12-28）

> 日期：**2026-12-28**（2026-12-29 版本声明更新）。代码基线：`508eafd`；模块声明统一为 `go 1.27.5`（下方 2026-12-28 运行记录中的 `GOTOOLCHAIN=go1.26.12` 为历史事实保留）。
> 状态：**本地证据汇总 / 待外部签核（非正式签核，不含独立评审）**。本文件如实汇总本轮已完成的本地灰度、TLS 静态与证书热更新长稳、回滚核对、TLS/mTLS/SNI 库测试、CI `faultinject`/`leak` 修复与远端 CI 全绿（run `52328910217`，9/9 job 通过）、以及历史长稳证据，并单独列出仍需在预发/生产与正式评审中完成的项目。本文件不构成独立评审结论、生产部署验收或正式签核声明，禁止将未完成项伪造成 PASS 或代签。
> 归档路径：`docs/design/release_signoff_preprod_gray_soak_2026-12-28.md`。

## 1. 结论

- **本地已完成项**：
  - 本地“影子灰度”独立进程 ramp：`100/300/1000/2000` 四档、每档 hold 30s，`heartbeat_scan_mode=shadow`、`space_manager_mode=shadow`；driver 四档全部 `status=pass`，echo/广播完整率均 100%，连接/认证/回调/echo/解析/广播错误均为 0；server `auth_ok=2000`、`auth_errors=0`、`HeartbeatShadowChecks=161 / HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`，结束时 `Clients=0 / Spaces=0`。本地 loadtest 运行使用 `GOTOOLCHAIN=go1.26.12`。
  - 本地 TLS 静态证书 soaking：`wss`、`50/100` 两档、每档 hold 25s；driver 两档全部 `status=pass`，echo/广播完整率均 100%，错误均为 0；server `auth_ok=100`、`auth_errors=0`、`bcast_errors=0`、`stop_err=<nil>`，结束时 `Clients=0 / Spaces=0`。本地 loadtest 运行使用 `GOTOOLCHAIN=go1.26.12`。
  - 本地 TLS 证书热更新 soaking：`require_tls=true`、`tls_reload_interval_seconds=5`，共完成 **16 次证书轮换**；driver `50/100` 两档 PASS，echo/广播完整率 100%，错误均为 0；server `auth_ok=100`、`auth_errors=0`、`callback_errors=0`、`bcast_errors=0`，停止方式 `stop_reason=signal`，结束时 `Clients=0 / Spaces=0`。此前一次失败是 loadtest `-server-duration` 在 driver 结束前到期导致服务端提前退出，**不是 TLS 热更新 bug**（`scripts/loadtest/README.md` 已补充说明）。本地 loadtest 运行使用 `GOTOOLCHAIN=go1.26.12`。
  - 回滚核对 §3 全部可执行命令本地复跑通过（报告见 `/tmp/rollback_rerun_report.md`；**临时文件未归档/需补归档**，仓库内不存在该报告）；`TestPayloadLeaseFramepoolTerminalPaths` 位于 `internal/framepool`，已在该包单独运行通过；§3.3“临时恢复旧实现”的代码回滚演练未执行，仅运行了基准命令。该报告执行环境为本地 `go1.27.5-X:nodwarf5 linux/amd64`。（**2026-12-29 更新**：旧实现代码级回滚演练已在临时 worktree 完成并恢复，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5；上述 2026-12-28 只读未执行记录保留为历史。）
  - TLS/mTLS/SNI 库级相关 race 测试 **12/12 通过**（`-race -count=1`，含 §6 矩阵 6 项；报告 `/tmp/tls_tests_report.md`；**临时文件未归档/需补归档**，仓库内不存在该报告），无 DATA RACE。该报告执行环境为本地 `go1.27.5-X:nodwarf5 linux/amd64`。
  - CI `faultinject`（`ws_faultinject`）根因已定位并完成修复：`internal/pkg/pool/lock_sample_test.go` 的 `TestPoolLockSampleContentionDeterministicWithFakeClock` 在 `unlock` 前 `close(done)`，导致测试在 `Stats->lock` 路径阻塞死锁；已修复为 `unlock` 后 `close(done)`。本地 `count=500` 压力通过、完整 `ws_faultinject` race 复跑通过；`callback_control_test.go` 增加诊断循环后本地亦通过。修复随提交 `b1eb529` 推送；**远端 CI run `52328910217` 全部 9 个 job 通过（lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/faultinject-stress/vulncheck）**。
  - CI `leak` 首轮（run `52327699330`，提交 `b1eb529`）暴露既有测试基线竞态：`connect/connection_goroutines_test.go` 的 `TestConnectClientPerConnectionGoroutines` 在前序测试协程尚未完全退出时采样基线，导致期望计数漂移；修复为启动每个子测试前等待 connect 协程计数归零，`-count=100` 压力通过并随提交 `3c8e200` 推送，上述 run `52328910217` 的 `leak` job 已通过。
  - 历史 50k 10 分钟 soak r3（提交 `019f8e5`）证据保留且已 PASS：并发 50,000、10 分钟 hold、pool4，echo 100%、广播 100%、活跃写错误 0、RSS 稳定于 1.07–1.327GiB；该证据属于历史提交，**不是当前 `508eafd` 的重跑结果**。
  - 当前提交 `508eafd` 的 50k 10 分钟 soak 已完成并 PASS（修正 `-server-duration 780s` 的重跑）：50,000 连接、10 分钟 hold、pool4；driver echo 15,007,736/15,007,736=**100%**、广播 30,000,000/30,000,000=**100%**、`echo_errs=bcast_errors=callback_errors=connect_errors=auth_send_errors=0`、关闭 `close_ms=2498`、`goroutines_after=5`、`fds=7`、`server_clients=0/server_spaces=0`；server `duration_ms=780146`、`stop_reason=duration`、`auth_ok=50000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_errors=0`、`WriterPoolWriteErrors=0`、`WriterPoolWriteTimeouts=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`；稳定段 RSS 1.096–1.314GiB、heap 峰值 0.995GiB；结束时 `Clients=0/Spaces=0/StopRemainingClients=0`。首轮运行因 `-server-duration 660s` 早于 driver 结束到期（`stop_reason=duration`，`echo_complete_pct=99.62`、`echo_errs=508469`、`callback_errors=50001`）判定无效，不作为结论。
- **尚不能得出的结论**：
  - 固定环境 `ubuntu-latest` benchstat 正式基线当时为缺口；当时 `1.27.5` 基线为 N100 本地 provenance（历史 `1.26.12` 保留）。（**2026-12-29 更新**：已由 `bench-baseline.yml` run `52446986163` 生成并替换 `testdata/bench/1.27.5-linux-amd64-wsx.txt`，sha256 `82b45bff...`；Nightly run `52459486644` **success**，该项已关闭，见 [`ubuntu_baseline_generation_2026-12-29.md`](ubuntu_baseline_generation_2026-12-29.md)。）
  - 正式独立评审、生产/外部部署验证、部署侧 mTLS/SNI 长稳、生产长期 shadow 观察均未完成。
- **整体判定**：本地证据与远端 CI（run `52328910217`，9/9）可支持进入外部验证/正式评审准备阶段；**不具备将本记录作为生产发布最终签核的条件**（正式 signoff 仍未完成）。

| 检查面 | 当前结论 | 证据性质 |
|---|---|---|
| 本地 shadow ramp（100–2000） | PASS | 本地 loopback 独立进程，约 160s，`GOTOOLCHAIN=go1.26.12` |
| 本地 TLS 静态证书 soaking（50/100） | PASS | 本地 loopback `wss`，driver 两档 50s，`GOTOOLCHAIN=go1.26.12` |
| 本地 TLS 证书热更新 soaking（16 次轮换） | PASS | 本地 loopback `wss`，driver 两档，`GOTOOLCHAIN=go1.26.12` |
| 回滚 §3 本地核对 | PASS（旧实现代码回滚 2026-12-28 未执行；**2026-12-29 已完成代码级演练**） | 只读测试/门禁复跑，`go1.27.5-X`；2026-12-29 临时 worktree 回滚演练见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5 |
| TLS/mTLS/SNI 库测试 | PASS（12/12，`-race`） | 本地测试矩阵，不含部署侧长稳，`go1.27.5-X` |
| CI `faultinject` 根因修复与远端验证 | PASS（CI run `52328910217`） | 死锁根因已定位并修复（`b1eb529`），本地压力/race 与远端 `faultinject` 均通过 |
| 50k 10m soak r3 | 历史 PASS（`019f8e5`） | 历史提交、本地 loopback，非当前提交 |
| 当前 `508eafd` 50k 10m soak | PASS | 本地 loopback，10 分钟 hold，pool4，`GOTOOLCHAIN=go1.26.12`，已归档 hash |
| CI run `52328910217`（`b1eb529` + `3c8e200`） | 全部门禁通过（9/9） | 远端 GitHub Actions：lint/test-race/coverage/fuzz-smoke/bench-smoke-pr/leak/faultinject/faultinject-stress/vulncheck |
| 生产外部部署、长期 shadow、mTLS/SNI 长稳、独立评审 | 未完成 | 外部/正式签核缺口 |

> **2026-12-29 自动化补齐进展（追加，不覆盖 2026-12-28 原始记录）**：慢消费者矩阵 16/16 PASS（[`../performance/writer_pool_slow_consumer_matrix_2026-12-29.md`](../performance/writer_pool_slow_consumer_matrix_2026-12-29.md)）；pool16 50k 容量 PASS（[`../performance/writer_pool_pool16_50k_2026-12-29.md`](../performance/writer_pool_pool16_50k_2026-12-29.md)）；SLO 内部基线定案（[`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md)）；loadtest mTLS/SNI 扩展与本地 50/100 soak PASS（[`../performance/mtls_sni_harness_soak_2026-12-29.md`](../performance/mtls_sni_harness_soak_2026-12-29.md)）；Map.Range 代码级回滚演练（[`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5）；profile/lockgraph 仓库内评审与证据边界声明（[`profiles_review_2026-12-29.md`](profiles_review_2026-12-29.md)、[`lockgraph_unresolved_audit_2026-12-29.md`](lockgraph_unresolved_audit_2026-12-29.md)、[`evidence_boundaries_2026-12-29.md`](evidence_boundaries_2026-12-29.md)）。**仍未关闭外部项（2026-12-29 时点更新）**：生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审/签核、生产部署与灰度、远端 release.yml 实跑复核（`ubuntu-latest` 正式基线已由 `bench-baseline.yml` run `52446986163` 生成并由 Nightly run `52459486644` 复核 success 而关闭）；本记录仍不构成正式生产签核。

> **2026-12-29 后续更新（当前状态）**：`ubuntu-latest` 固定环境基线已关闭（run `52446986163`，sha256 `82b45bff...`；Nightly run `52459486644` success）；`Map.Range` 代码级回滚、pool16 50k 容量与 16/16 慢消费者矩阵（含 loadtest 广播完整率窗口遮蔽修复后重跑 16/16 PASS）已有证据；5–10% 大消息慢消费者边界**已评估**（默认 performance 配置隔离不成立，小队列配置有界隔离，见 [`../performance/slow_consumer_large_message_eval_2026-12-29.md`](../performance/slow_consumer_large_message_eval_2026-12-29.md)）；批处理收益**已评估**（默认保持 `SetSpaceBroadcastBatchSize=1`、`writer_pool_batch_size=32`、`writer_pool_enabled=false`，见 [`../performance/broadcast_batch_validation_2026-12-29.md`](../performance/broadcast_batch_validation_2026-12-29.md)）；Prometheus 已提供 opt-in 导出 API（28 项指标，默认输出不变，生产需显式挂载，见 [`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md)）；当前 `main` `9f67227` 的 CI run `52474423961` 9/9 success；`release.yml` 远端当时仍 `total_count=0`（**历史时点注记**：该状态仅属 2026-12-29 早前记录；后续受控 tag 实跑 run `52514471246` 已 5/5 success，仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`，见下）。**仍未关闭外部项**：生产长期 shadow、部署侧真实 mTLS/SNI 长稳、正式独立评审/签核、生产部署与灰度；30m/1h 本地 loopback 已 PASS（1h 证据 `writer-pool-soak-50k-1h-2026-12-29-*`），但真实生产网络/目标硬件长稳未完成、需如实披露。**2026-12-29 最新**：远端 `release.yml` 实跑已通过（run `52514471246`，head `8d12b24`，5/5 job success；修复 release-gate `go mod download` 模块缓存）；本地 Kratos 实际部署验证记录见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)（mTLS/SNI+轮换 9m soak、shadow 0 失配、canary/重启/优雅停止；仍为本地 loopback 证据，真实外部环境长稳/评审/生产放行仍待）。**性能残余处置（2026-12-29）**：Tier B 50k 按 N100 容量档参考阈值达标（非延迟承诺）；三套生产模板收紧 `max_queued_bytes=2MiB`/`slow_consumer_max_drops=1`（大消息 fast 100%、瞬态 p99 1.8–4.7s 边界披露）；writer pool 保持 opt-in false 定案；50k/pool4 1 小时**本地 loopback** soak PASS（echo/广播 100%、0 错误、清理归零），真实生产网络长稳仍未完成。**当前状态注记**：`release.yml` 远端已由受控 tag 实跑 run `52514471246` **5/5 success**（head `8d12b24`，仅覆盖历史提交，不代表当前 HEAD `e24faca`），该项已关闭；其余外部项（生产长期 shadow、部署侧真实 mTLS/SNI 长稳、正式独立评审/签核、生产外部部署与灰度、真实生产网络/目标硬件/独立 driver 长稳）仍未完成；本地 30m/1h、pool16 50k、慢消费者 16/16、`Map.Range` 回滚演练、ubuntu 基线均为本地/仓库证据，不替代外部签核。

## 2. 基线与证据口径

- 仓库：`/data/code/git/ws`；HEAD `508eafd`（`docs: 更新发布检查基线为初始提交`）。
- 模块 Go 版本：`go.mod:3` 为 `go 1.27.5`（2026-12-29 统一更新；下列 2026-12-28 证据记录保留当时 `GOTOOLCHAIN=go1.26.12` 历史事实）。
- **Provenance 说明（如实记录，不篡改原始报告）**：
  - 本轮本地 loadtest 灰度/长稳证据（shadow ramp、TLS 静态 soaking、TLS 证书热更新 soaking，以及当前提交 50k 10m soak）使用 **`GOTOOLCHAIN=go1.26.12`** 构建运行，归档文件名标记 `linux-amd64-go1.26.12`。
  - `/tmp/rollback_rerun_report.md` 与 `/tmp/tls_tests_report.md` 记录的执行环境为 **`go1.27.5-X:nodwarf5 linux/amd64`**、Intel N100；当前本地 `go version` 也为 `go1.27.5-X:nodwarf5 linux/amd64`。这两类本地测试/门禁证据与 loadtest 证据的工具链不同，本文明确区分，不把不同报告的环境改写成同一版本。
  - 正式签核前仍需评审确认上述环境差异及适用范围。
- 本地证据均为单机 loopback/本地工具链结果，**不是生产网络 RTT、TLS 或 SLA 证据**。
- 文中 hash 均为 SHA-256，直接内嵌在本文表格中作为持久记录。本轮使用的临时清单（`/tmp/preprod-wsx/shadow.sha256`、`/tmp/preprod-wsx/tls-static.sha256`、`/tmp/preprod-wsx/tls-reload.sha256`）位于 `/tmp`，不随仓库持久化，仅可用于本轮 `sha256sum -c` 交叉核对；正式归档以本文内嵌 hash 为准。
- `testdata/bench/` 下本轮新增的 shadow 4 个文件、TLS 静态 4 个文件、TLS 热更新 5 个文件（含配置）、当前提交 50k 10m soak 4 个文件已随提交 `b1eb529` 归档；`/tmp/rollback_rerun_report.md`、`/tmp/tls_tests_report.md`、`/tmp/faultinject_repro/locksample_stress.txt` 及 `/tmp/preprod-wsx/` 配置/临时清单为临时本地文件，**临时文件未归档/需补归档**，建议正式归档时复制到仓库证据目录或评审附件。
- **原则**：§4 中所有外部/待办项必须由实际执行产生原始 JSON/TXT/CI 日志与 hash，或由正式评审明确记录豁免；不得填写推测数值、占位 PASS 或伪造签名。

## 3. 已完成本地项（含证据、hash 与命令）

### 3.1 本地 preprod shadow 独立进程 ramp

**配置与环境**：

- 临时配置：`/tmp/preprod-wsx/config.performance.shadow.json`（SHA-256 `df2ea375fa5c3e817a3e2965c025a9e8de42ae9ffc4cd2d3e322e88704f63e2e`；**临时文件未归档/需补归档**），关键项：`heartbeat_scan_mode=shadow`、`space_manager_mode=shadow`、`heartbeat_time_seconds=15`、`max_connections=50000`、`async_broadcast=true`、`shared_payload_single_charge=true`、`server_clients_shards=16`、`callback_control_enabled=true`、`require_tls=false`；服务端 `-write-model pool -write-workers 4`。
- 工具链：`GOTOOLCHAIN=go1.26.12`。
- 负载：`stages=100,300,1000,2000`，每档 `hold=30s`，`send-interval=2s`，`broadcast-interval=1s`，`ramp-workers=64`，服务端总时长约 160s（`duration_ms=160009`）；独立 server/client 进程，本地 loopback `ws://127.0.0.1:18180/`。

**结果摘要**：

- driver：四档均 `status=pass`、`ramp_errors=0`、`auth_errors=0`；各档 echo 与广播完整率均 **100.00%**；`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`；最终 `goroutines_after=5`、`fds=7`、`server_clients=0`、`server_spaces=0`、`stop_err=<nil>`。
- server：`auth_ok=2000`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`bcast_errors=0`；`HeartbeatScans=161`、**`HeartbeatShadowChecks=161`**、**`HeartbeatShadowMismatches=0`**、**`SpaceManagerShadowMismatches=0`**；`space_bcast_queue_full=0`、`space_bcast_failed=0`、`server_writer_write_errors=0`、`server_writer_write_timeouts=0`；结束时 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=5`、`fds=8`、`stop_ms=0`、`stop_err=<nil>`。
- server 峰值/终值：`rss_peak_kb=89388`、`heap_peak_kb=47584`、`goroutines_peak=2026`、`cpu_cores=0.12`；仅作本地短时灰度观测，不代表长期容量结论。

**证据文件（均已归档到 `testdata/bench/`）**：

| 证据路径 | SHA-256 |
|---|---|
| `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-server-only.json` | `f4334be5abcb49de3e0410da61346bb894f337b19395b89925b7b4395c7b290b` |
| `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-server-only.txt` | `f1296a3c83013f45d0123463a39beeb245bfb5f2798d6b3eaa26ff731be8cb6a` |
| `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-driver-only.json` | `cbae70f104cce375424eb723f50520c2c78e0115b95779fa9ef44345ebf6f66a` |
| `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-driver-only.txt` | `71cf93617c7435647842a4e4fc820f4970952943248ddf7ba704edd38fa534f1` |

- 校验：将上表 4 个 hash 与 `sha256sum <对应文件>` 输出比对；临时清单 `/tmp/preprod-wsx/shadow.sha256` 仅本轮可用（`sha256sum -c /tmp/preprod-wsx/shadow.sha256`），不随仓库持久化（**临时文件未归档/需补归档**）。

**复现命令**：

```bash
cd /data/code/git/ws
GOTOOLCHAIN=go1.26.12 go build -o /tmp/preprod-wsx/loadtest-shadow ./scripts/loadtest

# server（独立进程，约 160s 后自然结束）
/tmp/preprod-wsx/loadtest-shadow -role server -profile performance \
  -config /tmp/preprod-wsx/config.performance.shadow.json \
  -listen 127.0.0.1:18180 -server-duration 160s \
  -stats-interval 1s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/preprod-wsx/preprod-shadow-ramp-perf-server.json \
  > /tmp/preprod-wsx/preprod-shadow-ramp-perf-server.txt 2>&1

# driver（独立进程；在 server 启动后执行）
/tmp/preprod-wsx/loadtest-shadow -role client -profile performance \
  -config /tmp/preprod-wsx/config.performance.shadow.json \
  -server-url ws://127.0.0.1:18180/ \
  -mode ramp -stages 100,300,1000,2000 -hold 30s \
  -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -max-goroutines 300000 \
  -out /tmp/preprod-wsx/preprod-shadow-ramp-perf-driver.json \
  > /tmp/preprod-wsx/preprod-shadow-ramp-perf-driver.txt 2>&1
```

> 说明：上述为本地 loopback 短时 shadow ramp，不替代生产长期 shadow；配置位于 `/tmp`，正式归档时需一并保存配置快照。

### 3.2 迁移/回滚 §3 本地复跑

- 报告：`/tmp/rollback_rerun_report.md`（SHA-256 `c3862e50353bb3bf4359eabd7fca341c98354298cc41f2ae62059a34542f6d84`）；执行环境 `go1.27.5-X:nodwarf5 linux/amd64`。
- 结论：§3.1–§3.5 所有可执行命令退出码均为 0；运行前后 `git status --porcelain` 为空（只读复跑，未修改仓库文件）。唯一口径偏差：`TestPayloadLeaseFramepoolTerminalPaths` 定义在 `internal/framepool/lease_integration_test.go:257`，不在根包；已在 `./internal/framepool` 单独运行并通过。§3.3“临时恢复 `Range` 为 `SnapshotInto(nil)` 旧实现”属改代码演练，受只读约束未执行，仅执行基准命令。（**2026-12-29 更新**：该代码级回滚演练已在临时 worktree 完成并恢复，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5；上述只读复跑记录保留为历史。）

| 核对项 | 结果 | 关键输出/备注 |
|---|---|---|
| §3.1 默认值与 opt-in 契约 | PASS（退出码 0） | 默认关闭/默认值契约测试全过；writer 池默认关闭契约 3 项通过；`TestLegacySelfCallDetection` 2 项通过 |
| §3.2 协议/畸形帧/connect 回退 | PASS（退出码 0） | `TestProtocolDefaultE2E`、`TestMalformedFramePolicies`、`./internal/protocol`、`./connect` 全过 |
| §3.3 `Map.Range` 回滚核对 | PASS（退出码 0） | 普通/`-race`/覆盖率均过；`coverage: 100.0% of statements`；基准 3 次均 `0 allocs/op`（未执行旧实现代码改动演练；**2026-12-29 已完成代码级回滚演练**，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5） |
| §3.4 所有权发送/帧池与 TLS opt-in | PASS（退出码 0） | 根包 3 项所有权测试通过；`TestPayloadLeaseFramepoolTerminalPaths` 在 `./internal/framepool` 单独通过；TLS opt-in 回滚测试通过 |
| §3.5 静态与发布门禁 | PASS（退出码 0） | `gofmt`/`go vet`/`git diff --check` 干净；`releasecheck: OK`；`lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`（**历史基线执行记录**；当前基线为 **119 节点 / 103 边 / 197 未解析**（100/56/157 为历史），HEAD `e24faca`） |

**复跑命令（完整命令与耗时见报告；均退出码 0）**：

```bash
# 3.1 默认值与 opt-in 契约
go test -count=1 -run '^TestDefaultizationContract' .
GIN_MODE=release go test -count=1 -run '^(TestDefaultizationContract.*|TestStopNotifySyncDefaultStatsAndPanicCount|TestStopNotifyConfigValidationAndDefaults|TestStopAdaptiveConcurrencyBoundsActualWorkers|TestStopNotifyAsyncCloseBasicAndPanic|TestCallbackControlStatsDisabledDefault|TestCallbackControlInboundCallbacksEnabled|TestRootLogSampleConfigWrapAndDetection|TestSpaceBroadcastAsyncDisabledNoGoroutinesAndStatsZero|TestSpaceBroadcastAsyncAuthChangedAfterSnapshot|TestHeartbeatScanConfigValidateAndDefaults|TestHeartbeatShadowMismatchFallbackAndReload|TestHeartbeatIndexCompatAndHelperBranches|TestRound2MalformedFrameReportsAndCloses|TestMalformedFramePolicies|TestServerRequireTLSRejectsPlaintextUpgrade|TestMembershipShadowPrecheck|TestActiveCallbacksLocklessCount|TestPublicMapBufferExternalUsage|TestSpaceOwnedBroadcastSharedPayload)$' .
go test -count=1 -run '^(TestWriterPoolLifecycleDefaultOffPerConnWritersZeroPoolAndStats|TestWriterPoolConfigDefaultsValidateCloneAndREADME|TestWriterPoolDisabledDefaultPathNoScheduler)$' .
go test -count=1 -run '^TestLegacySelfCallDetection' ./internal/pkg/pool

# 3.2 协议/畸形帧/connect 回退
go test -count=1 -run '^TestProtocolDefaultE2E' .
go test -count=1 -run '^TestMalformedFramePolicies$' .
go test -count=1 ./internal/protocol
go test -count=1 ./connect

# 3.3 Map.Range 回滚核对（2026-12-28 历史：当时未执行旧实现代码改动演练；2026-12-29 已完成，见下方更新）

> **2026-12-29 更新**：旧实现代码级回滚演练已在临时 worktree 真实执行并恢复，证据 `testdata/bench/rollback-drill-2026-12-29-maprange-*`，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5；本节其余命令为 2026-12-28 只读复跑历史记录。
go test -count=1 ./internal/pkg/concurrentmap
go test -race -count=1 ./internal/pkg/concurrentmap
go test -cover ./internal/pkg/concurrentmap
GOMAXPROCS=4 go test -run '^$' -bench 'BenchmarkMapBufferRange/n=1000/Map.Range$' -benchmem -benchtime=100ms -count=3 ./internal/pkg/concurrentmap

# 3.4 所有权发送/帧池与 TLS opt-in
GIN_MODE=release go test -count=1 -run '^(TestOwnedPayloadHelpersAndFramePool|TestOwnedSendWrappersAndServerSync|TestOwnedSendFramePoolBoundedNoEarlyReuse)$' .
go test -count=1 -run '^TestPayloadLeaseFramepoolTerminalPaths$' ./internal/framepool
GIN_MODE=release go test -count=1 -run '^(TestTLSReloadSlotHelpersAndDefaultOff|TestTLSReloadKeepsRequireTLSSemantics|TestServerRequireTLSRejectsPlaintextUpgrade)$' .

# 3.5 静态与发布门禁
gofmt -l .
go vet ./...
git diff --check
go run scripts/releasecheck/main.go
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
```

### 3.3 TLS/mTLS/SNI 本地库测试

- 报告：`/tmp/tls_tests_report.md`（SHA-256 `78cff19a821bb7e70843e2f6429d568186558764284f514cd1a6286f1eff1ef2`；**临时文件未归档/需补归档**）；执行环境 `go1.27.5-X:nodwarf5 linux/amd64`。
- 结果：两组命令均退出码 0；TLS/Reload/mTLS/SNI 相关 **12 个关联测试全部 PASS**（其中包含 §6 矩阵回归 6 项，矩阵 6 项与关联 12 项有重叠；报告共记录 2/2 命令、18/18 测试用例执行通过），无 DATA RACE。初次矩阵回归输出包耗时 1.675s，补充关联测试包耗时 2.099s（均启用 `-race -count=1`）。
- 覆盖内容：SNI 选择与优先级、mTLS 校验、`RequireTLS` 与可信代理、证书文件模式与自定义 mTLS/SNI 优先级、握手证书/SNI 边界、`tls.Config` 深拷贝隔离、reload 失败/重复/竞态、证书 watcher 轮询与干净停止、`RequireTLS` 语义保持等。

**复现命令**：

```bash
cd /data/code/git/ws
# §6 矩阵回归 6 项
go test -race -count=1 -v -run 'TestCustomTLSConfigSNISelectionAndPriority|TestCustomTLSConfigMTLSVerification|TestRequireTLSWithTLSMTLSAndTrustedProxy|TestReloadTLSCertFileModeAndCustomMTLSSNIPriority|TestTLSHandshakeCertificateAndSNIEdgeCases|TestCustomTLSConfigMTLSAndSNIPreserved' .

# tls_reload_test.go + tls_mtls_sni_test.go 关联 race 测试 12 项
go test -race -count=1 -v -run 'TestTLSReloadSlotHelpersAndDefaultOff|TestReloadTLSCertManualFailureDuplicateAndRace|TestTLSCertWatcherPollsAndStopsCleanly|TestCustomTLSConfigMTLSAndSNIPreserved|TestTLSReloadKeepsRequireTLSSemantics|TestCustomTLSConfigSNISelectionAndPriority|TestSetTLSConfigDeepCopyIsolation|TestCustomTLSConfigMTLSVerification|TestRequireTLSWithTLSMTLSAndTrustedProxy|TestReloadTLSCertFileModeAndCustomMTLSSNIPriority|TestTLSHandshakeCertificateAndSNIEdgeCases|TestSetTLSConfigConcurrentStartNoRace' .
```

> 限制：以上仅为库级 race 回归；2026-12-29 已扩展 `scripts/loadtest` 支持 `-mtls`/`-client-ca`/`-client-cert`/`-client-key`/`-server-name`，并完成本地独立进程 50/100 两档 wss mTLS+SNI soak（见 [`../performance/mtls_sni_harness_soak_2026-12-29.md`](../performance/mtls_sni_harness_soak_2026-12-29.md)），但本地 harness 证据不替代部署侧 mTLS/SNI 长稳，部署侧仍为外部缺口（见 §4）。

### 3.4 本地 TLS 静态证书 soaking

**配置与环境**：

- 临时配置：`/tmp/preprod-wsx/security-reload.json`（profile `security`，未归档到仓库，**临时文件未归档/需补归档**；关键项：`require_tls=true`、`max_connections=10000`、`callback_control_enabled=true`、`write_model=perconn`、`write_pool_workers=4`；证书为本地自签测试证书）。正式归档时需补充配置快照。
- 工具链：`GOTOOLCHAIN=go1.26.12`；独立 server/driver 进程，本地 loopback `wss://127.0.0.1:18443/`，服务端 `-server-duration 90s`、`-stats-interval 5s`，driver `-mode ramp -stages 50,100 -hold 25s`、`send-interval=2s`、`broadcast-interval=1s`。

**结果摘要**：

- driver：`50`、`100` 两档均 `status=pass`、`ramp_errors=0`、`auth_errors=0`；echo 与广播完整率均 **100.00%**（50 档 echo 625/625、广播 1250/1250；100 档 echo 1250/1250、广播 2500/2500）；`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`；最终 `goroutines_after=5`、`fds=7`、`stop_err=<nil>`。
- server：`duration_ms=90001`、`stop_reason=duration`、`auth_ok=100`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`bcast_attempts=91`、`bcast_submitted=91`、`bcast_errors=0`、`stop_err=<nil>`；结束时 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=5`、`fds=7`、`HeartbeatScans=91`、`HeartbeatShadowChecks=0`、`SpaceManagerShadowMismatches=0`；`rss_peak_kb=25504`、`heap_peak_kb=4983`、`goroutines_peak=211`。

**证据文件（已归档到 `testdata/bench/`）**：

| 证据路径 | SHA-256 |
|---|---|
| `testdata/bench/preprod-security-tls-static-driver-2026-12-28-linux-amd64-go1.26.12.json` | `95e2c15ac4d562ff6478227f520c13bb1f12233a447acd75634ca805319de2b0` |
| `testdata/bench/preprod-security-tls-static-driver-2026-12-28-linux-amd64-go1.26.12.txt` | `92d03df3f69f38d4279a807f5d119f0e795b7ca7853f585d544b74eaad649d87` |
| `testdata/bench/preprod-security-tls-static-server-2026-12-28-linux-amd64-go1.26.12.json` | `05d981a48ce3e45d591f709623d009cdba80cbc33733103b02cb46eb9e13569b` |
| `testdata/bench/preprod-security-tls-static-server-2026-12-28-linux-amd64-go1.26.12.txt` | `7689fceed6489dc74c0827ab9c669545a9a91c229e4b5ac882ffa704ee1f672a` |

- 校验：将上表 4 个 hash 与 `sha256sum <对应文件>` 输出比对；临时清单 `/tmp/preprod-wsx/tls-static.sha256` 仅本轮可用，不随仓库持久化（**临时文件未归档/需补归档**）。

**复现要点**：使用 `GOTOOLCHAIN=go1.26.12 go build -o /tmp/preprod-wsx/loadtest-tls ./scripts/loadtest`；server 以 `-role server -profile security -config ... -cert <server-chain.pem> -key <server.key> -listen 127.0.0.1:18443 -server-duration 90s -stats-interval 5s -broadcast-interval 1s -write-model perconn -write-workers 4` 启动；driver 以 `-role client -profile security -config ... -cert <CA/chain.pem> -key <server.key> -server-url wss://127.0.0.1:18443/ -mode ramp -stages 50,100 -hold 25s -send-interval 2s -broadcast-interval 1s -max-goroutines 300000` 启动。证书路径为临时 `/tmp` 自签测试证书，正式复现需生成并保存对应测试证书。

> 说明：这是本地 loopback 短时 TLS 静态 soaking（最高 100 连接、每档 25s），不覆盖 mTLS/SNI/部署代理链路，也不替代部署侧长稳。

### 3.5 本地 TLS 证书热更新 soaking

**配置与环境**：

- 归档配置：`testdata/bench/preprod-tls-reload-config-2026-12-28.json`（SHA-256 `40c2c4910781dcce1844145a76fb035e7a7f8673eab214497f2d0d1ba3909e14`）；关键项：`require_tls=true`、`tls_reload_interval_seconds=5`、`max_connections=10000`、`heartbeat_scan_mode=legacy`、`callback_control_enabled=true`、`write_model=perconn`、`write_pool_workers=4`。
- 工具链：`GOTOOLCHAIN=go1.26.12`；独立 server/driver 进程，本地 loopback `wss://127.0.0.1:18444/`；driver `-mode ramp -stages 50,100 -hold 25s`、`send-interval=2s`、`broadcast-interval=1s`。另有同配置 server 观测记录（`127.0.0.1:18446`）用于串行/轮换期间的 server 侧快照观测。
- 轮换：通过本地脚本反复重签服务器证书并原子替换证书链，记录 **`rotations=16`**。

**结果摘要**：

- driver：`50`、`100` 两档均 `status=pass`、`ramp_errors=0`、`auth_errors=0`；echo 与广播完整率均 **100.00%**（50 档 echo 625/625、广播 1250/1250；100 档 echo 1250/1250、广播 2500/2500）；`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`；最终 `goroutines_after=5`、`fds=7`、`stop_err=<nil>`。
- server：`duration_ms=65475`、`stop_reason=signal`、`auth_ok=100`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`bcast_attempts=66`、`bcast_submitted=66`、`bcast_errors=0`、`stop_err=<nil>`；结束时 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=4`、`fds=7`、`HeartbeatScans=66`、`SpaceManagerShadowMismatches=0`；`rss_peak_kb=26068`、`heap_peak_kb=4612`、`goroutines_peak=211`。
- 16 次证书轮换期间 driver 两档保持 PASS，`auth_errors=0`、`callback_errors=0`、`bcast_errors=0`；未见证书热更新导致连接中断或认证失败。
- **此前失败说明**：前一次运行失败的原因是 loadtest `-server-duration` 从服务端启动即计时、在 driver 结束前到期，导致服务端正常退出并关闭全部连接（`stop_reason=duration`，driver 出现 `echo_errs`/`callback_errors`，最后快照仍可能有 `server_clients>0`）；**不是 TLS 证书热更新 bug**。`scripts/loadtest/README.md` 已补充该说明；本次通过运行改为 driver 结束后以信号停止（`stop_reason=signal`）。

**证据文件（已归档到 `testdata/bench/`）**：

| 证据路径 | SHA-256 |
|---|---|
| `testdata/bench/preprod-tls-reload-config-2026-12-28.json` | `40c2c4910781dcce1844145a76fb035e7a7f8673eab214497f2d0d1ba3909e14` |
| `testdata/bench/preprod-tls-reload-driver-pass-2026-12-28-linux-amd64-go1.26.12.txt` | `8d4b288feaad59a8581d7a039370a3d932a152bfd43cf14d50d2aa0502566e92` |
| `testdata/bench/preprod-tls-reload-rotations-2026-12-28.txt` | `1e9e798e027cc0dcdfccdb0fbcb77ce0bb7aa3307c9d69790b1a0598960ad85e` |
| `testdata/bench/preprod-tls-reload-serial-observation-2026-12-28.txt` | `13881eec874eda23d7bb2c0e17711e193f39ad7379949e9118e64a3bec8c390b` |
| `testdata/bench/preprod-tls-reload-server-pass-2026-12-28-linux-amd64-go1.26.12.txt` | `b493ffe06e5ab8f2d1db3b130093de0f3c7323aa72e87bb11277511c516275a3` |

- 校验：将上表 5 个 hash 与 `sha256sum <对应文件>` 输出比对；临时清单 `/tmp/preprod-wsx/tls-reload.sha256` 仅本轮可用，不随仓库持久化（**临时文件未归档/需补归档**）。
- 临时原始日志对应关系：`/tmp/tls-repro/server-pass.txt` → `preprod-tls-reload-server-pass-...txt`；`/tmp/tls-repro/driver-pass.txt` → `preprod-tls-reload-driver-pass-...txt`；`/tmp/tls-repro/rotate-pass.log` → `preprod-tls-reload-rotations-...txt`；`/tmp/tls-repro/server-serial.txt` → `preprod-tls-reload-serial-observation-...txt`。

> 说明：这是本地 loopback 短时 TLS 证书热更新 soaking（最高 100 连接、16 次轮换），不覆盖 mTLS/SNI/部署代理链路、证书过期窗口或重启恢复，也不替代部署侧长稳。

### 3.6 CI `faultinject` 根因修复与 `leak` 基线竞态修复（远端 CI 已通过）

- 根因：CI run `52310633935` 的 `faultinject`（`ws_faultinject`）中，`internal/pkg/pool/lock_sample_test.go` 的 `TestPoolLockSampleContentionDeterministicWithFakeClock` 在 `unlock` 之前执行 `close(done)`，测试主 goroutine 收到 `done` 后调用 `Stats()` 并在 `Stats->lock` 阻塞，与持锁方形成测试死锁（本地复现超时堆栈已确认）。
- 修复：调整为先 `p.unlock()` 再 `close(done)`；本地独立运行该测试通过，`-count=500` 压力通过（`/tmp/faultinject_repro/locksample_stress.txt`，**临时文件未归档/需补归档**），完整 `ws_faultinject` race 复跑通过。
- `callback_control_test.go` 同时增加了诊断循环（记录未稳定时的 `ServerStats`），本地通过。
- **远端验证**：`b1eb529` 与 `3c8e200` 推送后，CI run `52328910217` 全部 9 个 job 通过；run `52327699330` 的 `leak` 失败已定位为 `TestConnectClientPerConnectionGoroutines` 采样基线竞态并由 `3c8e200` 修复（`count=100` 本地压力通过）。

### 3.7 历史 50k 10 分钟 soak r3（`019f8e5`，非当前提交）

- 状态：**历史硬门禁 PASS**；提交 `019f8e5`，`writer_pool_soak_50k_r3_2026-12-27.md` 已记录；**本轮未在 `508eafd` 上重跑**，是否重跑待定（当前提交的 soak 独立见 §3.8）。
- 环境与负载：Intel N100 4 核 / 15GiB 内存 / 本地 loopback / Go 1.27.5（按历史文档记录），50,000 连接、10 分钟 hold、`-write-model pool -write-workers 4`、`example/config.performance.json`；不是 30 分钟长稳（2026-12-27 决策不做 30 分钟测试，除非外部正式签核另行要求）。
- 关键结果：
  - 连接/认证：50,000 / 50,000；`connect_errors=auth_send_errors=auth_errors=callback_errors=0`。
  - echo：15,001,292 / 15,001,292，**100.00%**，`echo_errs=parse_errs=0`。
  - 广播：30,000,000 / 30,000,000，**100.00%**，`bcast_errors=0`，600 轮完整。
  - 写路径：`WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、活跃感知写错误 **0**；`WriteTimeouts=0`、`DrainTimeouts=0`、`ForceClosed=0`、`Panics=0`；`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`。
  - 资源：server 50k 稳定段 RSS 1.07–1.327GiB（整轮峰值 1.327GiB），heap 峰值 1.01GiB；10 分钟内无持续增长；关闭后 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`goroutines_after=5`、`fds=7`、`stop_ms=0`、`stop_err=<nil>`。
  - 非门禁观测（保留）：`WriterPoolSlowWriters=13`、关闭窗口 `StopNotifyDropped=4,804`、50k 稳定段 `pending` 峰值 627、稳定段 overflow gauge 快照曾为 1（末值 0）、driver RSS 峰值 4.12GiB。

**证据文件（已跟踪归档于 `testdata/bench/`）**：

| 证据路径 | SHA-256 |
|---|---|
| `testdata/bench/writer-pool-soak-50k-r3-2026-12-27-pool4-server.json` | `5081e58e75af8dcad7871e565f971e3d51f0804980d7e818458340a805c2cf2d` |
| `testdata/bench/writer-pool-soak-50k-r3-2026-12-27-pool4-server.txt` | `a8f3f7b4fb17dd722a7cee6e637af5f7c3c0740f772b2e326daf1e30bfe66766` |
| `testdata/bench/writer-pool-soak-50k-r3-2026-12-27-pool4-driver.json` | `8c602aa95f6d69e0e9a62875f0590c20ac982c8f721eebb2ddf1724dc234036a` |
| `testdata/bench/writer-pool-soak-50k-r3-2026-12-27-pool4-driver.txt` | `46dfe3d47ae18ed536c1b1b0488dde30bfb224bcd4b1e5a4aa817b8e6746cd64` |

**历史复现命令（见 `docs/performance/writer_pool_soak_50k_r3_2026-12-27.md` §1）**：

```bash
cd /data/code/git/ws
go build -o /tmp/loadtest-soak-r3 ./scripts/loadtest

/tmp/loadtest-soak-r3 -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18165 -server-duration 660s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/wp-soak-r3-server.json > /tmp/wp-soak-r3-server.log 2>&1

/tmp/loadtest-soak-r3 -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ \
  -mode ramp -stages 50000 -hold 10m \
  -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/wp-soak-r3-driver.json > /tmp/wp-soak-r3-driver.log 2>&1
```

> 该命令是 `019f8e5` 历史复现口径；在 `508eafd` 上重跑前应按当前提交的测试方案重新确认参数与运行窗口，不能直接视为已重跑。

### 3.8 当前提交 `508eafd` 的 50k 10m soak（PASS）

- 状态：**PASS**（修正 `-server-duration 780s` 完成的重跑；首轮因服务端提前到期判定无效，见下）。
- 环境与工具链：本地单机（Intel N100 4 核 / 15GiB 内存）、Loopback `ws://127.0.0.1:18165/`、`GOTOOLCHAIN=go1.26.12 go build -o /tmp/loadtest-wsx ./scripts/loadtest`；配置 `example/config.performance.json`；非生产/非 30 分钟长稳。
- 负载参数：服务端 `-role server -profile performance -config example/config.performance.json -listen 0.0.0.0:18165 -server-duration 780s -stats-interval 2s -broadcast-interval 1s -write-model pool -write-workers 4`；driver `-role client -profile performance -config example/config.performance.json -server-url ws://127.0.0.1:18165/ -mode ramp -stages 50000 -hold 10m -send-interval 2s -broadcast-interval 1s -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000`。
- 关键结果：
  - 连接/建连：driver `connected=50000`、`ramp_errors=0`、`connect_errors=0`、`auth_send_errors=0`；server `auth_ok=50000`、`auth_errors=0`。
  - echo：15,007,736 / 15,007,736，**100.00%**，`echo_errs=parse_errs=0`。
  - 广播：driver 30,000,000 / 30,000,000，**100.00%**，`bcast_errors=0`（driver 期望 600 轮完整）；server `broadcast_attempts=780`、`SpaceBroadcastCompleted=780`、`broadcast_errors=0`。
  - 写与广播路径：server `WriterPoolWriteErrors=0`、`WriterPoolWriteCloseErrors=0`、`WriterPoolWriteTimeouts=0`、`WriterPoolDrainTimeouts=0`、`WriterPoolForceClosed=0`、`WriterPoolPanics=0`、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`SpaceBroadcastAuthTimeouts=0`；`callback_errors=0`、`server_echo_errors=0`、`broadcast_errors=0`。
  - 资源与清理：server 稳定段（`uptime_ms` 70s–650s）RSS 1.096–1.314GiB、heap 峰值 0.995GiB、`goroutines_peak=50282`、`duration_ms=780146`、`stop_reason=duration`、`stop_err=<nil>`；结束时 `Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`fds=8`；driver `hold_ms=600005`、`ramp_ms=35034`、`close_ms=2498`、`goroutines_base=5`、`goroutines_after=5`、`fds=7`、`server_clients=0`、`server_spaces=0`、`stop_err=<nil>`；driver RSS 峰值 3.837GB、goroutines 峰值 150006。
  - 非门禁观测（保留）：server `WriterPoolSlowWriters=46`、`WriterPoolBatchRequeues=7`、关闭窗口 `StopNotifyDropped=306`、稳定段 `server_writer_pending_clients` 峰值 17061、`server_writer_overflow_workers` 快照峰值 4（末值 0）。
- **首轮无效运行说明**：首轮使用 `-server-duration 660s`，但服务端启动计时早于 driver 就绪，服务端在 `duration_ms=663557` 时 `stop_reason=duration` 提前退出并关闭全部连接，导致 driver `echo_complete_pct=99.62`（14,483,015/14,427,914）、`echo_errs=508469`、`callback_errors=50001`（广播仍 100%）。该轮判定为参数/时长配置错误，**不是实现缺陷、不作为 PASS 证据**；本轮重跑将 `-server-duration` 提升至 `780s`。

**证据文件（已归档到 `testdata/bench/`）**：

| 证据路径 | SHA-256 |
|---|---|
| `testdata/bench/preprod-soak-50k-10m-pool4-2026-12-28-linux-amd64-go1.26.12-server.json` | `b7e52d670ae5b3b7351fd6a5c9840d378f0bd2ba947b0c51dcd9baa7a9556654` |
| `testdata/bench/preprod-soak-50k-10m-pool4-2026-12-28-linux-amd64-go1.26.12-server.txt` | `38e85ccf9c7dccafff98be4a7ec7d12744b824eebcd5bb4886fa5c85126e29c4` |
| `testdata/bench/preprod-soak-50k-10m-pool4-2026-12-28-linux-amd64-go1.26.12-driver.json` | `1da40537c4a8a05b04267ba26705a63bf9cf6d068c685c7108d9a012c6e6181e` |
| `testdata/bench/preprod-soak-50k-10m-pool4-2026-12-28-linux-amd64-go1.26.12-driver.txt` | `cf813498cd64aa4cead8c69647cc9cf404a49da43fb937caac364e205871a63c` |

- 校验：将上表 4 个 hash 与 `sha256sum <对应文件>` 输出比对。
- 原始临时文件对应关系：`/tmp/preprod-wsx/preprod-soak-50k-10m-pool4-v2-server.{json,txt}` → `preprod-soak-50k-10m-pool4-...-server.{json,txt}`；`/tmp/preprod-wsx/preprod-soak-50k-10m-pool4-v2-driver.{json,txt}` → `...-driver.{json,txt}`。

**复现命令**：

```bash
cd /data/code/git/ws
GOTOOLCHAIN=go1.26.12 go build -o /tmp/loadtest-wsx ./scripts/loadtest

# server（约 780s 后自然结束）
/tmp/loadtest-wsx -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18165 -server-duration 780s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out /tmp/preprod-wsx/preprod-soak-50k-10m-pool4-v2-server.json \
  > /tmp/preprod-wsx/preprod-soak-50k-10m-pool4-v2-server.txt 2>&1

# driver（在 server 就绪后启动）
/tmp/loadtest-wsx -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18165/ \
  -mode ramp -stages 50000 -hold 10m \
  -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 64 -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 -max-goroutines 300000 \
  -out /tmp/preprod-wsx/preprod-soak-50k-10m-pool4-v2-driver.json \
  > /tmp/preprod-wsx/preprod-soak-50k-10m-pool4-v2-driver.txt 2>&1
```

## 4. 仍需完成的外部/正式项（禁止伪造）

> 下列项目均**未完成或未关闭**。必须由实际执行者产生原始证据（JSON/TXT/CI 日志、环境/时长/流量/hash）并在正式评审中记录结论或豁免；不得填入猜测数值或占位签字。

| 项目 | 当前状态 | 缺口/原因 | 所需动作与证据要求 | 对正式签核的阻塞性 |
|---|---|---|---|---|
| CI run `52328910217` 全门禁 | **已关闭（PASS）**：9/9 job 全部通过（含 `faultinject`/`leak`） | 首轮 `faultinject` 死锁与 `leak` 基线竞态均已修复（`b1eb529`/`3c8e200`） | 已保存通过 run；无需额外动作 | 已关闭（不再阻塞） |
| 当前提交 `508eafd` 的 50k 10m soak 重跑 | **PASS**（§3.8，已归档 hash） | 已完成修正 run；首轮因 `-server-duration 660s` 提前到期无效 | 无需额外动作；保留证据与 hash，首轮无效说明已记录 | 当前提交长稳结论已关闭（仅本地 loopback 10 分钟） |
| `ubuntu-latest` 固定环境 benchstat 基线 | **已关闭（PASS，2026-12-29）** | 由 `bench-baseline.yml` 在 ubuntu-latest 真实生成基线（run `52446986163`，`1.27.5-linux-amd64-wsx.txt` sha256 `82b45bff...`，cpu Xeon 8573C）；修正 nightly benchstat 按 `cpu:` 元数据分组导致不同 runner CPU 不可比的问题；push 基线触发的 Nightly run `52459486644`（`86d679d`，event=push）**completed success** | 已留存基线/工作流/run 记录；历史 N100 基线保留为历史证据 | 已关闭（不再阻塞） |
| 生产/预发长期 shadow 观察 | 未完成 | 仅有本地约 160s、最高 2000 连接的 loopback shadow ramp | 以生产等价配置运行有界长期流量，归档 `HeartbeatShadowChecks/Mismatches`、`SpaceManagerShadowMismatches`、版本 shadow 指标及失配解释；记录环境/时长/流量/配置 | **阻塞正式 release signoff** |
| 部署侧 mTLS/SNI 长稳 | 未完成（本地 harness 已补齐） | 2026-12-29 已扩展 `scripts/loadtest` mTLS/SNI flag 并在本地 loopback 完成 50/100 两档 soak PASS（[`../performance/mtls_sni_harness_soak_2026-12-29.md`](../performance/mtls_sni_harness_soak_2026-12-29.md)）；仍缺部署环境真实证书/代理/长期观测 | 在明确证书/mTLS/SNI 与 `tls_reload_interval_seconds>0` 的部署环境长跑，记录握手/认证错误、reload 失败/回滚、goroutine/FD/RSS、证书过期窗口与重启恢复 | **阻塞部署侧/TLS 生产签核** |
| 正式独立评审 | 未完成 | 本记录由本地验证汇总起草，不是独立评审 | 独立 reviewer 复核本记录、证据与残余风险，给出逐项结论/豁免、姓名与日期；不得由本文件代签 | **阻塞正式签核** |
| 生产外部部署与灰度观察 | 未完成 | 无真实生产部署、真实网络与线上灰度观测 | 按发布流程完成预发/生产部署、灰度放量与观察；归档线上指标、告警、回滚预案演练结果 | **阻塞生产发布** |
| Provenance 差异确认 | **已关闭（2026-12-29 决策）** | 仓库版本声明统一为 `go 1.27.5`；历史 loadtest 灰度/长稳证据中的 `GOTOOLCHAIN=go1.26.12` 保留为原始事实，新基线与库级验证使用 go1.27.5 | 已按统一口径关闭，不再作为签核差异项 | 已关闭 |
| 30 分钟/1 小时长稳 | **30m + 1h 本地 loopback 已 PASS；真实生产网络未做** | 2026-12-29/30 完成 50k/pool4 30m 与 1h 本地 loopback soak PASS（1h r2（loadtest 内存修复后）echo/广播 100%、0 错误、server RSS 1.100–1.327GiB 稳定、driver heap 峰值约 1.41GiB、清理归零；证据 `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-r2-*`，见 [`../performance/writer_pool_soak_50k_1h_2026-12-29.md`](../performance/writer_pool_soak_50k_1h_2026-12-29.md)）；真实生产网络、TLS/Nginx、独立 driver 未做 | 本地 1h 证据可评审；真实生产网络 1h 仍需在目标环境复跑 | 真实生产网络长稳仍为外部待办 |

## 5. 灰度/长稳 checklist 勾选表

> `[x]` 仅表示“已有本地/历史证据”；不代表生产或独立签核通过。`[ ]` 项不得勾选直到真实完成并附证据。

| 阶段 | 检查项 | 状态 | 证据/说明 |
|---|---|---|---|
| 本地灰度 | shadow ramp `100/300/1000/2000`，hold 30s，独立 server/driver | [x] | §3.1，四档 PASS，echo/广播 100%，错误 0；`HeartbeatShadowChecks=161/Mismatches=0` |
| 本地灰度 | shadow 结束时资源与连接清理 | [x] | §3.1，`Clients=0/Spaces=0`，driver/server 清理完成 |
| 本地 TLS | TLS 静态证书 soaking `50/100`，hold 25s，独立 server/driver | [x] | §3.4，两档 PASS，echo/广播 100%，错误 0；server `auth_ok=100/auth_errors=0/bcast_errors=0/stop_err=<nil>` |
| 本地 TLS | TLS 证书热更新 soaking，16 次轮换，`require_tls=true` | [x] | §3.5，driver 两档 PASS，echo/广播 100%；server `auth_ok=100/auth_errors=0/callback_errors=0`，`stop_reason=signal`；此前失败为 `-server-duration` 到期所致，非 TLS 热更新 bug（README 已补充） |
| 本地回归 | 回滚 §3.1–§3.5 可执行命令复跑 | [x] | §3.2，全部退出码 0；旧实现代码级回滚演练已于 2026-12-29 在临时 worktree 完成并恢复（见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5）；`go1.27.5-X` |
| 本地回归 | TLS/mTLS/SNI 库级 race 测试 | [x] | §3.3，12/12 PASS，无 DATA RACE；`go1.27.5-X` |
| 本地回归 | CI `faultinject` 根因修复与本地验证 | [x] | §3.6，根因 `lock_sample_test.go` 死锁，修复后本地 `count=500` 与完整 `ws_faultinject` race 通过；远端 run `52328910217` 已通过 |
| 长稳 | 历史 50k 10m soak r3（`019f8e5`） | [x] | §3.7，历史 PASS；仅 10 分钟，非当前提交 |
| 长稳 | 当前 `508eafd` 50k 10m soak（修正 `-server-duration 780s` 重跑） | [x] | §3.8，PASS：50,000 连接、echo/广播 100%、错误 0、清理完成；首轮因服务端提前到期无效已记录；证据 4 文件归档并含 hash |
| CI | CI run `52328910217` 全门禁 | [x] | 9/9 job 全通过（含 `faultinject`、`leak`）；`leak` 首轮基线竞态已由 `3c8e200` 修复 |
| 基线 | `ubuntu-latest` 固定环境 benchstat 基线 | [x] | §4；2026-12-29 `bench-baseline.yml` 真实生成（run `52446986163`，sha256 `82b45bff...`），Nightly push run `52459486644` 通过 |
| 外部灰度 | 预发/生产长期 shadow 观察与失配解释 | [ ] | §4；本地 160s/2000 连接不替代 |
| 外部 TLS | 部署侧 mTLS/SNI 长稳与 reload 失败/回滚观测 | [ ] | §4；本地 TLS 静态/热更新 soaking 与 2026-12-29 mTLS+SNI harness 50/100 soak 均为 loopback 短时证据，部署环境长稳仍待外部 |
| 发布评审 | 正式独立评审、豁免与责任人签核 | [ ] | §4；本记录不代签 |
| 生产发布 | 生产外部部署、灰度放量与线上观察 | [ ] | §4；未完成 |
| 可选长稳 | 30 分钟/1 小时长稳（如外部明确要求） | [x] | 2026-12-29/30 30m 与 1h 本地 loopback PASS（`writer-pool-soak-50k-1h-2026-12-29-r2-*`；r2 为 loadtest 内存修复后）；真实生产网络长稳仍为外部待办 |
| 回滚演练 | 旧实现临时回退的代码级演练（§3.3） | [x] | 2026-12-29 已在临时 worktree 真实执行（Map.Range 旧实现测试/race/覆盖率/基准对比并恢复），证据 `testdata/bench/rollback-drill-2026-12-29-maprange-*`，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5 |

## 6. 残余风险与回滚

### 6.1 残余风险

- **本地证据边界**：shadow ramp 仅约 160s、最高 2000 连接、loopback；本地 TLS 静态/热更新 soaking 最高 100 连接、每档 25s、loopback，且不覆盖 mTLS/SNI/代理；当前提交 50k soak 为 10 分钟本地 loopback 单次运行（历史 r3 为 `019f8e5` 的 10 分钟本地证据）。这些都不是生产网络、真实 TLS/代理、独立 driver 主机或 SLA 结论。
- **当前提交长稳范围**：`508eafd` 的 50k 10m soak 已完成并 PASS（§3.8），但仅为本地单机 loopback 10 分钟、单次运行；不构成 30 分钟/1 小时或生产网络长稳结论。
- **CI 已关闭**：run `52328910217` 全部 9 个 job 通过；`faultinject` 死锁与 `leak` 基线竞态均已修复（`b1eb529`/`3c8e200`）。
- **环境 Provenance 差异（已关闭，2026-12-29）**：仓库声明的 Go 版本统一为 go1.27.5；历史 loadtest 灰度/长稳证据保留 `GOTOOLCHAIN=go1.26.12` 记录，新基准基线与库级验证统一使用 go1.27.5，不再作为签核差异项。
- **TLS 部署验证缺口**：库级测试、本地 TLS 静态/热更新 soaking 与 2026-12-29 本地 mTLS+SNI harness soak 通过，不等于部署侧 mTLS/SNI/证书轮换/代理链路长期稳定；部署环境验证仍需外部执行。
- **基线来源风险**：N100 本地产出的 benchstat 基线不能替代 `ubuntu-latest` 固定环境基线；不同机器/工作树差异可能导致不可比 delta。（**2026-12-29 更新**：`ubuntu-latest` 正式基线已由 `bench-baseline.yml` run `52446986163` 生成并替换，Nightly run `52459486644` success，该项风险已关闭；历史 N100 基线保留为历史证据。）
- **长稳观测保留项**：历史 soak 仍有 `WriterPoolSlowWriters=13`、关闭窗口 `StopNotifyDropped=4,804`、稳定段 overflow gauge 快照 1（末值 0）、driver RSS 峰值 4.12GiB 等非门禁现象；`pool16` 未测、慢消费者完整矩阵未穷举为 **2026-12-28 历史记录**。（**2026-12-29 更新**：pool16 50k 容量与 `0/1/5/10% × workers 1/4/8/16` 16 组矩阵均已补测 PASS；5–10% 大消息边界已评估，默认配置隔离不成立、小队列配置有界隔离；30m/1h 本地 loopback 已 PASS（1h 证据 `writer-pool-soak-50k-1h-2026-12-29-*`），真实生产网络长稳仍待。）这些不代表失败，但需在生产观察中继续监控。
- **默认策略**：writer 池仍为 `writer_pool_enabled=false` opt-in；其余新能力保持既有默认/opt-in 边界；未获得正式签核前不得默认开启。

### 6.2 回滚原则与操作面

依据 `docs/design/migration_rollback_review_2026-12-27.md`、`docs/design/v2_breaking_changes.md`、`docs/design/defaultization_evidence.md` §6 与 `docs/performance/p6_profiling.md` §9：

| 类别 | 回滚方式 | 说明 |
|---|---|---|
| Writer 池 | 保持或恢复 `writer_pool_enabled=false`，重启/gray 切回旧实例或新建连接 | 不改变协议/公开 API；默认路径不创建池/worker |
| 协议 v2 / 畸形帧 | 显式 `protocol_version="v1"`；`malformed_frame_policy="default"` 或 `"lenient"` | 需使用方按迁移文档切换；v1 兼容路径已有本地测试 |
| TLS/证书热更新 | `require_tls=false` 或关闭 `tls_reload_interval_seconds`；撤销自定义 `tls.Config` | 仅回退开关，不降低既有默认安全基线；严格 `wss` 默认仍属范围外 |
| 其他 opt-in 能力 | 恢复 `false`/零值/默认配额（`SpaceBroadcastAsyncEnabled=false`、`StopNotifyMode=sync`、`HeartbeatScanMode=legacy`、`server_clients_shards=0` 等） | 以默认契约测试为准；不要在生产灰度中静默改变默认值 |
| `Map.Range` 内部缓存 | 回退该内部优化改动（恢复 `SnapshotInto(nil)` 直接分配） | 无公开 API/配置变化；需代码 revert，2026-12-28 时点旧实现代码演练未执行，**2026-12-29 已在临时 worktree 完成并恢复**（见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5） |
| 脱敏错误安全解包 | 回退该小改动需接受 `Unwrap` 泄露原始错误链风险 | 无配置开关；不建议回退，若必须回退需安全评审确认 |
| API 破坏性变更 | 整体回退 v2 提交或回退至 v1 发布标签/分支 | 无法同 API 双轨；迁移窗口需正式评审确认 |
| 灰度/发布止损 | 停止灰度放量、切回上一已知良好版本/配置；保留现场日志与指标后按上述开关降级 | 回滚后复核 `auth_errors`、`HeartbeatShadowMismatches`、`SpaceManagerShadowMismatches`、`WriterPoolWriteErrors`、`Clients/Spaces` 清理与 goroutine/FD/RSS |

**回滚验证状态**：本地 §3 核对已覆盖默认值/opt-in 契约、协议/畸形帧/connect 回退、Map.Range 内部核对、所有权发送/帧池/TLS opt-in 回滚测试与静态门禁；2026-12-28 时点尚未执行旧实现临时回退的代码级演练，**2026-12-29 已在临时 worktree 完成 `Map.Range` 旧实现代码级演练并恢复**（见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5），但**仍无生产回滚演练记录**。正式评审如需“已演练的代码回退”结论，应结合该归档记录复核。

## 7. 签核栏（未签，禁止代签）

| 角色 | 姓名 / 日期 | 结论 |
|---|---|---|
| 本地验证汇总（起草） | 2026-12-28（本地验证记录汇总） | 仅汇总本地证据；**不是独立评审** |
| 独立评审人 | 待填（未完成） | 待评审 §4 外部项与残余风险 |
| 发布负责人 | 待填（未完成） | 待外部验证/评审完成后签核 |

> 本记录为 2026-12-28 起草稿。任何对外发布或正式签核前，必须完成 §4 中阻塞项并补充真实证据/hash；禁止伪造独立评审签名、外部观测数据或未执行命令的结果。
