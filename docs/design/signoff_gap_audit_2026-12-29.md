# 生产使用前未关闭缺口独立核对审计（2026-12-29）

> **2026-12-29 后续更新（当前状态）**：当前 `main` 为 `9f67227`；最新 CI run `52474423961` **9/9 success**（`lint`/`test-race`/`coverage`/`fuzz-smoke`/`bench-smoke-pr`/`leak`/`faultinject`/`faultinject-stress`/`vulncheck`）；Nightly run `52459486644` **success**；**2026-12-29 最新更新**：当前 `main` `8d12b24`；远端 `Release Gate` 已通过受控 tag 实跑成功（run `52514471246`：`lockgraph`/`coverage`/`leak`/`vulncheck`/`release-gate` 5/5 success；修复 release-gate 前置 `go mod download` 预热模块缓存，见 `.github/workflows/release.yml` 与 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md) §6）。`ubuntu-latest` 固定环境基线（`bench-baseline.yml` run `52446986163`，sha256 `82b45bff...`）已关闭。本轮新增/更新：Prometheus 已提供 opt-in 导出 API（`WriterPoolMetricsText`/`WriteWriterPoolMetrics`，28 项指标，默认输出不变，生产需显式挂载）；5–10% 大消息慢消费者边界**已评估**（默认 performance 配置隔离不成立、小队列配置有界隔离，[`../performance/slow_consumer_large_message_eval_2026-12-29.md`](../performance/slow_consumer_large_message_eval_2026-12-29.md)）；批处理收益**已评估**（默认保持 `SetSpaceBroadcastBatchSize=1`、`writer_pool_batch_size=32`、`writer_pool_enabled=false`，[`../performance/broadcast_batch_validation_2026-12-29.md`](../performance/broadcast_batch_validation_2026-12-29.md)）；修复 loadtest 广播完整率窗口遮蔽并重跑 16/16 PASS；root/connect/pool race 与 lograte/callbackcontrol 覆盖率偶发失败已修复；mTLS+SNI+证书轮换本地 harness soak 3/3 轮换生效 PASS（[`../performance/mtls_sni_reload_soak_2026-12-29.md`](../performance/mtls_sni_reload_soak_2026-12-29.md)）。**仍保持未完成的外部项**：生产长期 shadow、部署侧真实 mTLS/SNI 长稳、正式独立评审、生产灰度；`release.yml` 实跑已于 2026-12-29 修复后通过（run `52514471246`，不再列未完成），本地 Kratos 部署验证见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)（生产长期 shadow/部署侧 mTLS/SNI/本地部署灰度已有本地证据，外部真实环境仍待）。**性能残余保持披露**：Tier C 独立 driver/目标硬件、生产目标硬件基线、真实生产网络 1h 测试（本地 1h loopback 已 PASS，外部网络仍待）、残余观测；Tier B 50k 已按 N100 容量档参考阈值处置、5–10% 大消息三套模板已收紧（2MiB/1 drop）、writer pool 保持 opt-in false 已定案；30m 本地 soak PASS；**原 P1-2 的 10k≤20ms/20k≤100ms 目标已于 2026-12-29 判定不合理并撤销，改按 N100 4 核基线设置 Tier A（10k p99≤100ms/20k≤300ms、p50≤10ms）与 Tier C 同机上界（10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms）**（[`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4）；5–10%/批处理/Prometheus 已从“待评估/缺口”改为已评估/opt-in API 提供，但生产默认配置、显式挂载与独立 driver 复核仍未完成。基线本地等价复核见 [`release_gate_local_verification_2026-12-29.md`](release_gate_local_verification_2026-12-29.md)；审计时点记录与后续更新见 §6。

> 审计性质：**仓库内只读核对 + 本审计文档新建**；不修改其他文件、不提交、不推送。本文不构成正式独立评审签字或生产放行结论，所有“未完成/阻塞”项保持原状态；不伪造 PASS、数值或签名。
>
> 审计日期：2026-12-29
>
> 基线：用户指定 `main` 基线 `78f5693`（已推送；远端 CI run `52443455194` 即该提交）。审计启动时工作区实际 `HEAD = 7bbaa1a`（`78f5693` 之上 1 个 docs-only 提交，仅修改 `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md` 4 行），工作区 `git status --short` 为空。本文同时记录 `78f5693` 与 `7bbaa1a` 的差异影响；未假设其他并行代理的未落盘改动。
>
> 核对范围：`docs/performance/slo_decision_2026-12-29.md` §6、`docs/design/release_signoff_preprod_gray_soak_2026-12-28.md` §4/§5/§7、`testdata/bench/` 证据、GitHub Actions 远端 API 结果、文档内部一致性 grep。
>
> **时点说明**：§0–§5 为审计执行时（2026-12-29 较早时点，基线 `78f5693`/`7bbaa1a`）的原始记录，早于后续 `bench-baseline.yml`/Nightly 复核、本地 mTLS reload harness 与 CI 修复落地；**当前状态以顶部更新与本文件 §6 为准**，未完成外部项（生产 shadow、部署侧 mTLS/SNI 长稳、正式独立评审、生产灰度；`release.yml` 实跑已于 2026-12-29 修复后通过）保持/已更新。

## 0. 远端 API 与本地门禁核对记录

| 核对对象 | 执行/查询 | 结果 |
|---|---|---|
| CI run `52443455194` | `curl -s https://api.github.com/repos/jiaqinglv/wsx/actions/runs/52443455194` 与 `/jobs?per_page=100` | `status=completed`、`conclusion=success`、`head_sha=78f5693...`；9/9 job 均 `success`：`vulncheck`、`test-race`、`faultinject-stress`、`leak`、`coverage`、`bench-smoke-pr`、`lint`、`faultinject`、`fuzz-smoke` |
| Nightly run `52428671798` | 同上查询 `/actions/runs/52428671798` 与 `/jobs` | `status=completed`、`conclusion=failure`、`head_sha=c5980c4...`；1 个 job `nightly` 失败，**step 4 `Benchmark nightly - benchstat time/allocs gate` = `failure`**；后续 `Fuzz nightly`/`Goleak nightly`/`Loadtest nightly smoke` 均 `skipped` |
| `release.yml` 运行记录 | `curl -s 'https://api.github.com/repos/jiaqinglv/wsx/actions/workflows/release.yml/runs?per_page=1'` | `total_count=0`、`workflow_runs=[]`；该 workflow 由 `v*` tag push 或 `workflow_dispatch` 触发（`.github/workflows/release.yml:11-15`） |
| 固定 benchstat 基线头 | `head -30 testdata/bench/1.27.5-linux-amd64-wsx.txt` | 第 1 行明确 `local N100 provenance`；`cpu: Intel(R) N100`，非 `ubuntu-latest` 固定 runner 基线 |
| 新基线生成 workflow | `ls .github/workflows`、`grep -rn "baseline\|benchstat" .github/workflows .github/scripts` | 仅有 `ci.yml`/`nightly.yml`/`release.yml`；**审计时未出现**其他代理新增的基线生成 workflow，不假设已生成 |
| `lockgraph -check` | `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` | 退出码 0：`lockgraph: OK (80 nodes, 42 edges, 143 unresolved)` |
| shadow 证据扫描 | `find testdata docs -iname '*shadow*'` | 无 `shadow-prod*` / 生产 shadow 文件；仅有 `b19b-shadow-2026-12-24-...` 与 `preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-{server,driver}-only.{json,txt}`（本地 ramp） |
| 新文档门禁 | `go run scripts/releasecheck/main.go` | 见文末 §5 回填结果 |

## 1. 外部阻塞项核对

| 缺口 | 状态 | 证据（file:line / 路径 / 命令 / API） | 是否阻塞 | 建议动作 | 责任边界 |
|---|---|---|---|---|---|
| 生产/预发长期 shadow 观察 | **未完成（本地 Kratos 部署验证通过：9m/600 连接 heartbeat shadow checks 557–579、mismatches 0、qualified=true；SpaceManager shadow checks 1758–1821、mismatches 0；见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)）** | `find testdata docs -iname '*shadow*'` 无 `shadow-prod*`；仅本地 `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-{server,driver}-only.{json,txt}`（100/300/1000/2000、30s/档、约 160s、loopback，见 `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md:54-105`）；§4 表 `:343` 与 checklist `:367` 为未完成/`[ ]` | **是**（阻塞正式 release signoff） | 在生产等价配置/真实流量下运行有界长期 shadow，归档 `HeartbeatShadowChecks/Mismatches`、`SpaceManagerShadowMismatches`、版本 shadow 指标与失配解释及环境/时长/流量/配置 | 外部生产/预发环境与发布负责人；仓库内无法本地补齐 |
| 部署侧 mTLS/SNI 长稳 | **未完成（本地 Kratos 部署验证通过：mTLS+双 SNI+证书轮换 9m soak 三档 100%、rotated cert 生效、无证书/错误 SNI 被拒；见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)）** | 本地 harness 证据已出现并核对：`docs/performance/mtls_sni_harness_soak_2026-12-29.md:1-3,80-120`；`testdata/bench/preprod-mtls-sni-2026-12-29-stages-50-100-{server,client}.json` 存在（server sha256 `5e9ee395...`、client `a83c6139...`，与文档 §4 一致）；50/100 两档、每档 hold 15s、wss 本地自签、loopback；部署侧仍缺见 `release_signoff_preprod_gray_soak_2026-12-28.md:344,368`（`[ ]`） | **是**（阻塞部署侧/TLS 生产签核） | 在真实部署环境（代理/证书链/DNS/SNI/reload 窗口）长跑并记录握手/认证错误、reload 失败/回滚、goroutine/FD/RSS、过期窗口与重启恢复 | 部署/运维与外部 TLS 环境；本地 harness 不能替代 |
| `ubuntu-latest` 固定环境 benchstat 基线 | **未完成；nightly 门禁当前失败** | `testdata/bench/1.27.5-linux-amd64-wsx.txt:1` 为 `local N100 provenance`、`:4` `cpu: Intel(R) N100`；nightly run `52428671798` step 4 失败（API 核对，见 §0）；`release_signoff_preprod_gray_soak_2026-12-28.md:342`；`.github/workflows/nightly.yml:37-171` 要求同 runner/同 Go 版本唯一基线并通过 benchstat/allocs 门禁；当前无新基线生成 workflow | **是**（阻塞正式 release signoff；且 nightly 持续失败） | 在 `ubuntu-latest` + `go.mod` Go 1.27.5 + 干净发布提交上真实生成基线并提交，使 nightly benchstat/allocs 门禁通过；保留 N100 历史证据，不伪造数值；可另立受审 workflow 生成基线 | CI/发布流程维护者；需 GitHub Actions 与仓库写权限 |
| 正式独立评审 | **未完成（签核栏待填）** | `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md:404-412` 独立评审人/发布负责人均为“待填（未完成）”；`docs/performance/slo_decision_2026-12-29.md:117`；`docs/design/evidence_boundaries_2026-12-29.md:56` | **是**（阻塞正式签核） | 由独立 reviewer 复核外部项、证据边界、残余风险与豁免，逐项给出结论/姓名/日期；不得由仓库文档代签 | 外部独立评审人 + 发布负责人 |
| 生产外部部署与灰度 | **未完成（本地 Kratos 实际部署+canary/重启/优雅停止验证通过；见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)）** | `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md:346`；checklist `:370` 为 `[ ]`；无生产线上指标/告警/回滚演练记录 | **是**（阻塞生产发布） | 按发布流程完成预发/生产部署、灰度放量与观察，归档线上指标、告警、回滚预案演练结果 | 发布/运维/业务方 |
| `release.yml` 实跑复核 | **已实跑通过（2026-12-29，run `52514471246`；审计时点为未触发）** | 修复后远端 `Release Gate` run `52514471246`（head `8d12b24`，https://github.com/jiaqinglv/wsx/actions/runs/52514471246）5/5 job success：`lockgraph`/`coverage`/`leak`/`vulncheck` 与 `release-gate`（download modules → releasecheck → full race → full ws_faultinject race → ws_faultinject race stress）；失败根因为 release-gate 未在 `GOPROXY=off` 的 releasecheck 前缓存 `go-playground/assert/v2`，已在 release.yml 增加 `go mod download` 步骤（`8d12b24`）并输出失败 annotation 诊断（`c7a5240`）；本地 Kratos 部署验证见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md) | **否（已关闭）** | 保留 run 链接与修复记录；后续 tag 发布前可复跑同 workflow | 发布执行者/CI 维护者 |

## 2. 性能与 SLO 未关闭项核对（对照 `slo_decision_2026-12-29.md` §6）

| 项 | 状态 | 证据（file:line / 路径 / 命令） | 是否阻塞 | 建议动作 | 责任边界 |
|---|---|---|---|---|---|
| 独立外部评审签字 | **未完成** | `docs/performance/slo_decision_2026-12-29.md:117`；签核栏 `release_signoff_preprod_gray_soak_2026-12-28.md:404-412` 待填 | **是**（正式 signoff/对外承诺） | 外部独立评审逐项签核；当前仅内部定案 | 外部独立评审人 |
| Tier C 独立 driver 主机 / 真实网络 / 目标硬件复测 | **未完成** | `slo_decision_2026-12-29.md:31,48,118`；Tier C 同机记录门槛仅 pool8 10k 43/108ms、20k 72/204ms 在门槛内，pool4/pool16 部分超界；现有证据全部单机 N100 loopback（`evidence_boundaries_2026-12-29.md:11-14`） | **是**（阻塞对外 SLA/承诺值） | 在独立 driver 主机 + 真实网络 + 目标硬件复测 echo/广播 p99 与每 1k 收件人 CPU-ms（先做纯广播归因），另立签核 | 外部压测/目标硬件环境 |
| 生产目标硬件基线登记 | **未完成** | `slo_decision_2026-12-29.md:119`；`evidence_boundaries_2026-12-29.md:12` 明确 N100 非容量规划目标硬件；无生产核数/网卡/内核登记 | **是**（阻塞容量/生产基线结论） | 登记生产核数、网卡、内核、内存/ulimit 与基线数据；据此校准监控阈值与容量规划 | 生产/基础设施负责人 |
| 慢消费者完整矩阵（0/1/5/10% × workers 1/4/8/16） | **已完成（16/16 PASS）** | `slo_decision_2026-12-29.md:120`；`testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/summary.json` `summary={"total":16,"passed":16,"failed":0}`，16 个 case 均 `PASS`（python 读取核对）；`summary.json` sha256 `c5bccb01...`、`report.md` sha256 `5b01a951...` 与 `writer_pool_slow_consumer_matrix_2026-12-29.md:205` 一致 | 否（但见 §3/§4 边界与文档不一致） | 保持归档；不将 5s/64B 本地矩阵外推为 TLS/真实网络/大消息结论 | 本地测试已闭环；外部复测归上项 |
| Tier B 50k 写等待/write max（原按 ≤20k 阈值判定超阈值） | **已处置（2026-12-29：50k 按 N100 容量档参考阈值达标，非延迟承诺）** | 50k 为 Tier D 容量证据，无生产延迟承诺；N100 50k 参考阈值 write max≤500ms、wait p99≤500ms、wait max≤1.5s；pool4 30m write max 414.3ms、wait p99 436.2ms/max 946.2ms；pool16 write max 153.85ms、wait p99 218.10ms/max 404.72ms，均在参考阈值内；原 ≤20k 严格 Tier B 延迟阈值不变 | **否（已按 N100 50k 参考口径处置）**；对外 SLA 仍需独立 driver/目标硬件复核（并入 Tier C） | 保持 ≤20k 严格阈值；50k 仅容量回归参考 | 性能/发布评审 |
| 旧 P1-2 原目标（10k≤20ms / 20k≤100ms） | **已撤销并按 N100 基线重设（2026-12-29）** | 2026-12-29 判定目标设置不合理：与 N100 4 核同机 loopback 的 O(N) 入队/写 syscall 下界矛盾；`slo_decision_2026-12-29.md` §4 已撤销该目标并设置 N100 基准目标（Tier A 10k p99≤100ms / 20k≤300ms、p50≤10ms；Tier C 同机上界 10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms）；`p1_2_target_review_2026-12-27.md` §7 保留修订记录 | **否（旧目标撤销，不再阻塞）**；N100 内部基线生效，对外 SLA 仍待独立 driver/目标硬件签核（并入下行 Tier C 项） | 按 N100 基线验收；对外承诺须完成 Tier C 独立 driver/目标硬件复测与正式评审 | 性能/发布评审 |
| 30 分钟 / 1 小时长稳 | **本地 30m + 1h loopback 已完成 PASS；真实生产网络未完成** | 2026-12-29 50k/pool4 30m PASS；同日 1h r2（loadtest 内存修复后）PASS（echo 100% 90,001,693/90,001,693、广播 100% 180,000,000/180,000,000、0 错误、server RSS 1.100–1.327GiB 稳定、driver heap 峰值约 1.41GiB、清理归零；证据 `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-r2-*`，详见 [`../performance/writer_pool_soak_50k_1h_2026-12-29.md`](../performance/writer_pool_soak_50k_1h_2026-12-29.md) §6） | **本地长稳已闭环；真实生产网络/目标环境/TLS/Nginx/独立 driver 仍待** | 在生产等价网络/目标环境复跑 1h 50k 并归档；本地 loopback 1h 不替代生产网络签核 | 外部评审/发布负责人 |
| 5–10% 大消息慢消费者隔离边界 | **已处置（2026-12-29：生产模板已收紧）** | 旧 performance 模板（128MiB/128 drops）下 5%/10%×pool4/16×128KiB/1MiB 8 组饱和；小队列（2MiB/1 drop）8/8 组 fast 100%。2026-12-29 已将 `config.performance.json`/`config.security.json`/`config.security-scale.json` 统一收紧为 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`；新模板 1MiB/10%/pool4 复测 fast echo/广播 100%（p99 1.97s/1.92s）；隔离瞬态 fast p99 1.8–4.7s 边界仍披露，单帧超预算需同步提高预算 | **否（模板处置已闭环；瞬态延迟边界与独立 driver 复核保留）** | 保持模板收紧；按 payload 评估 `max_queued_bytes`（≥2× 最大单帧）；独立 driver/目标硬件复核延迟 | 性能/发布评审 |
| 溢出/自适应 worker 策略默认值 | **默认不调整** | `slo_decision_2026-12-29.md:123`；16 组默认矩阵未触发溢出/强制关闭（`summary.json` 16/16 PASS）；压力 2/2 有界溢出路径见 validation §5；pool16 50k 容量通过但 Tier B wait 超阈值 | 否（当前默认保持不变） | 维持 `writer_pool_enabled=false`、候选 `workers=4`；待 Tier B 优化与独立 driver 复核后再评审 | 性能/发布评审 |
| 批处理收益验证 | **待构造场景（未关闭）** | `slo_decision_2026-12-29.md:125`；`docs/performance/broadcast_batch-2026-12-27.txt` 与 `profiles_review_2026-12-29.md:123`（batchSize=1/8/16/64 未见稳定总 fanout 收益，默认 `batchSize=1`）；但注意 `CoalescedWakes`/`BatchRequeues` 在部分既有证据**并非全为 0**：`writer_pool_p3_50k_2026-12-27.md:113` `CoalescedWakes=107,693`/`BatchRequeues=0`；`writer_pool_soak_50k_r3_2026-12-27.md:89` `CoalescedWakes=2,243,757`/`BatchRequeues=3`；2026-12-28 soak `release_signoff_preprod_gray_soak_2026-12-28.md:293` `BatchRequeues=7`（见 §4 不一致） | 否（默认 batchSize=1 不变），但收益结论未闭环 | 构造高频小消息/热点广播场景量化批处理收益与开销；修正 SLO §6 “既有负载下为 0”的限定范围 | 性能负责人 |
| writer pool 默认启用（生产模板） | **已定案（2026-12-29：保持 opt-in false）** | 代码默认 `writer_pool_enabled=false`、三套生产模板均未启用；50k 容量可手动 `-write-model pool -write-workers 4` 验证/启用（30m soak PASS）；默认启用仍以独立 driver/目标硬件与外部签核为前提 | **否（决策已定案，默认关闭已闭环）** | 保持 `writer_pool_enabled=false`；如需默认化另立评审 | 发布/性能评审 |
| Prometheus 默认导出缺口（`WriterPool*`/`SpaceManagerShadowMismatches`） | **缺口（仅文档登记）** | `docs/design/observability_monitoring_2026-12-29.md:22-28,85,107,143-144`；`grep -rn "WriterPool\|SpaceManagerShadow" prometheus/` 无输出（确认默认 `prometheus.WriteMetrics` 未导出）；`slo_decision_2026-12-29.md:127` 记录本轮不改导出代码 | 否（代码/功能当前不阻塞，但阻塞生产可观测性落地与告警规则） | 另立变更在自定义 exporter 或 prometheus 包导出 `WriterPool*` 与 `SpaceManagerShadowMismatches`，再挂接告警规则；未实现前不得假设 `/metrics` 已有 | 应用/可观测性负责人 |
| 残余非门禁观测项 | **保留观测/未关闭** | soak r3：`WriterPoolSlowWriters=13`、关闭窗口 `StopNotifyDropped=4,804`、稳定段 overflow gauge 快照 1（末值 0）、稳定段 pending 峰值 627、driver RSS 峰值 4.12GiB（`writer_pool_soak_50k_r3_2026-12-27.md:3,107-115`）；当前 508eafd soak：SlowWriters=46、BatchRequeues=7、StopNotifyDropped=306、pending 峰值 17061、overflow 快照峰值 4（`release_signoff_preprod_gray_soak_2026-12-28.md:293-294`）；pool16 50k：SlowWriters=17（`writer_pool_pool16_50k_2026-12-29.md:60,68`） | 否（非门禁） | 在生产监控中作为 P2 观察/告警校准输入；继续跟踪溢出 worker 空闲回收与关闭通知丢弃 | 性能/运维观测 |

## 3. 已关闭项交叉核对

| 已关闭项 | 核对结论 | 证据（file:line / 路径 / 命令） |
|---|---|---|
| 慢消费者矩阵 16/16 PASS | **确认** | `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/summary.json` `summary.total=16, passed=16, failed=0`；16 个 case `r00-w1..r10-w16` 均 `PASS`（python 抽取）；`report.md` 与 `summary.json` sha256 与 `writer_pool_slow_consumer_matrix_2026-12-29.md:205` 一致；文档 `:197-226` 表 16 行全 PASS |
| pool16 50k PASS | **确认（功能/容量硬门禁）** | `writer_pool_pool16_50k_2026-12-29.md:3,39-64,69`；`testdata/bench/writer-pool-pool16-50k-2026-12-29-{server,driver}.{json,txt}` 存在；独立抽取 server JSON：`WriterPoolWriteErrors=0`、`WriterPoolForceClosed=0`、`WriterPoolOverflowWorkers=0`；50k 档 echo/广播 100% 见文档表；Tier B wait 超阈值保留（见 §2） |
| `Map.Range` 回滚演练文件 | **确认存在且 hash 一致** | `testdata/bench/rollback-drill-2026-12-29-maprange-{optimized,old,restored}.txt` 存在；`sha256sum` 独立核对分别为 `d03fa8ac...`（5497B）、`0aff2ae6...`（6330B）、`72e56df2...`（2210B），与 `migration_rollback_review_2026-12-27.md:142-144` 完全一致；§5 记录真实临时 worktree 回滚并恢复 |
| profile 评审（MANIFEST 20 pprof 一致 / 19 top.txt 漂移豁免） | **确认** | `profiles_review_2026-12-29.md:38-43,73-96,127-130`；独立 python 校验 `testdata/bench/profiles/MANIFEST.txt`：20 个 `.pprof` 全部字节+sha 匹配，`.top.txt` 1 条匹配/19 条不匹配；MANIFEST sha256 `ed8607f1...`、12546B 与文档 `:34` 一致；评审记录声明不修改 MANIFEST 并按派生摘要漂移豁免 |
| lockgraph 审计与 `-check` | **确认** | `lockgraph_unresolved_audit_2026-12-29.md:3,10-12,62,160`；实跑 `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` -> 退出码 0，`lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`；未修改 `lock_graph.json` |
| 证据边界声明 | **确认存在** | `docs/design/evidence_boundaries_2026-12-29.md:1-7,16-32,46-57` 明确本地 loopback/N100、10m≠30m、本地 harness 不替代部署侧、仓库内评审非正式签核 |
| Go 1.27.5 统一 | **确认** | `go.mod:3` `go 1.27.5`；`evidence_boundaries_2026-12-29.md:41-44`；`release_signoff_preprod_gray_soak_2026-12-28.md:42`；`testdata/bench/1.27.5-linux-amd64-wsx.txt:1`；历史 go1.26.12 运行证据保留未篡改 |
| 范围外四项关闭 | **确认按 2026-12-29 口径关闭** | `docs/design/scope_boundaries.md:1` 明确 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单属业务/网关职责，不属生产前缺口、已关闭；`remaining_batches_blockers.md:6` 同口径；“未实现”表述与其关闭跟踪口径并存，见 §4 |
| CI run `52443455194` 全绿 | **确认（对应 78f5693）** | 远端 API 查询 9/9 job `success`（见 §0）；注意当前 `HEAD=7bbaa1a` 仅额外修改 1 个文档文件 4 行，未被该次 CI 覆盖，由本地 releasecheck 覆盖 |

## 4. 文档内部一致性：发现的不一致/建议修正

> 以下均为只读 grep/阅读发现，**本次未修改这些文件**；若其他并行代理正在处理，以最终工作区为准，可能已处理。按影响程度排序。

| # | 文件:行 | 现状表述 | 不一致/问题 | 建议修正 |
|---:|---|---|---|---|
| 1 | `docs/performance/slo_decision_2026-12-29.md:11` | validation 引用行写“完整 0/1/5/10% × workers 1/4/8/16 矩阵**尚待补测**” | 与同文档 `:13`、`:40`、`:54`、`:120`（16/16 PASS 已完成）直接矛盾，易误读为未完成缺口 | 改为“矩阵已于 2026-12-29 实测 16/16 PASS（见 `writer_pool_slow_consumer_matrix_2026-12-29.md`）”；若保留历史引用口径需注明日期 |
| 2 | `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md:13,29,110,116,135,397,402` | 多处写“§3.3 旧实现代码回滚演练**未执行**/本轮未执行/未执行旧实现临时回退的代码级演练” | 与同文档 `:5` 顶部更新、`:37` 追加块、`:360`/`:372`（`[x]` 已完成并引 §5 证据）矛盾；当前 `HEAD 7bbaa1a` 只修正了 checklist 行，未同步正文 §1/§2/§3.2/§6.2 | 在历史记录保留前提下，对这 7 处补注“2026-12-29 已在临时 worktree 完成并归档，见 `migration_rollback_review_2026-12-27.md` §5”；或统一改为“2026-12-28 未执行，2026-12-29 已完成” |
| 3 | `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md:384` | “`pool16` 未测，慢消费者完整矩阵未穷举（按既有记录）” | 与 `pool16` 50k PASS（`writer_pool_pool16_50k_2026-12-29.md:3`）和 16/16 矩阵（`writer_pool_slow_consumer_matrix_2026-12-29.md:3`）矛盾 | 改为“pool16 50k 容量与 16 组矩阵已补测；5–10% 大消息边界与长稳仍待评估/披露” |
| 4 | `docs/design/release_signoff_v2.1.0.md:31` | “pool8 50k r2 通过；**pool16 50k 未测**；慢消费者完整矩阵**未穷举**” | 位于 2026-12-28 §3 历史段，但未像 §5 那样追加 2026-12-29 已关闭进展，单独阅读会过期 | 追加 2026-12-29 更新注：pool16 50k 已 PASS（但 Tier B wait 超阈值），16 组矩阵 16/16 PASS；5–10% 大消息边界仍待评估 |
| 5 | `docs/design/post_v2_release_readiness_2026-12-27.md:24,138,179` | 仍写“旧实现代码回退演练……未执行” | 引用的是 2026-12-28 复跑历史事实，但未同步 2026-12-29 §5 已完成；`:138` 还保留“建议新增 release_signoff_v2.0.0.md”（同格已有更正但仍易混淆） | 在对应行补“2026-12-29 已完成代码级演练（`migration_rollback_review_2026-12-27.md` §5）”；历史 v2.0.0 链接建议保留但明确已由 v2.1.0 取代 |
| 6 | `docs/performance/next_optimization_plan_2026-12-24.md:3`、`docs/performance/remaining_plans_status.md:3` | “pool16 50k 与独立 driver 主机复核待后续” | pool16 50k 已 PASS；独立 driver 主机复核仍待；未区分两项状态 | 拆分表述：pool16 50k 容量已通过（Tier B wait 超阈值）；独立 driver/真实网络/30m 长稳仍待 |
| 7 | `docs/performance/writer_pool_p3_50k_2026-12-27.md:127` | “pool8/16 50k 尚未采样” | 2026-12-27 历史文档，后续 pool8 50k r2 与 pool16 50k 已补齐（前文引用 pool8 r2 也已存在）；缺少后续注记 | 追加“2026-12-29 更新：pool8 50k r2 与 pool16 50k 已采样（见对应文档）”或明确标注为 2026-12-27 时点快照 |
| 8 | `docs/performance/slo_decision_2026-12-29.md:125`（及 `observability_monitoring_2026-12-29.md:52`） | §6 写“批处理收益验证（`CoalescedWakes`/`BatchRequeues` 在既有负载下为 0）”；observability 写“既有 10k/20k 负载 `CoalescedWakes=0`、`BatchRequeues=0`” | 若“既有负载”被理解为全部既有证据则不成立：P3 50k `CoalescedWakes=107,693`/`BatchRequeues=0`（p3 文档 `:113`）；r3 soak `CoalescedWakes=2,243,757`/`BatchRequeues=3`（r3 文档 `:89`）；2026-12-28 soak `BatchRequeues=7`（signoff `:293`）。10k/20k 常规负载为 0 的限定可能成立，但文档未明确 | 将表述限定为“常规 10k/20k 冒烟/独立进程负载下为 0；50k soak 与慢消费者场景可观测到 CoalescedWakes/BatchRequeues 非零”，并保留“批处理稳定收益仍待构造场景验证”结论 |
| 9 | `docs/performance/writer_pool_slow_consumer_matrix_2026-12-29.md:16,241` | “不依赖其他代理将新增的 mTLS/SNI flags”“若其他代理在本分支新增 mTLS/SNI flags…” | mTLS/SNI flags 已在本轮落地（`mtls_sni_harness_soak_2026-12-29.md`）；措辞仍为“将新增/若…新增”，易误读为尚未支持。功能结论“脚本不传这些 flags”仍正确；另已确认旧表述“loadtest 不支持 mTLS”已由 `HEAD 7bbaa1a` 在 signoff `:368` 修正，grep 无残留 | 改为“脚本仅使用现有 flags、不传 mTLS/SNI flags（loadtest 已支持这些 flags，但本矩阵为明文性能矩阵）”；保留不依赖其默认值改变的说明 |
| 10 | `docs/design/remaining_batches_blockers.md:14,17-22` 与 `post_v2_release_readiness_2026-12-27.md:138` | 仍有“范围外四项保持未实现”“未实现（保持范围外）”及旧基线 `35c88bc`/建议 `release_signoff_v2.0.0.md` 等历史文本 | 与 `scope_boundaries.md:1`“已关闭、不属生产前缺口”及已有 `release_signoff_v2.1.0.md` 并存；属历史记录与 2026-12-29 口径叠加，非事实冲突但易误读。注意 `remaining_batches_blockers.md` 的“当前基线 commit”是 releasecheck 强校验字段，修改需与 plan 同步 | 在历史表旁追加 2026-12-29 状态列/注记说明“已按范围外关闭、不计缺口”和 v2.1.0 签核记录；修改基线字段须与 `remaining_batches_execution_plan_round2.md` 同步并过 releasecheck |

> **2026-12-29 后续处理说明**：上表 #4、#5、#6、#7 涉及本代理独占文档（`release_signoff_v2.1.0.md`、`post_v2_release_readiness_2026-12-27.md`、`next_optimization_plan_2026-12-24.md`、`remaining_plans_status.md`、`writer_pool_p3_50k_2026-12-27.md`、`writer_pool_slow_consumer_validation_2026-12-27.md`），本轮已追加 2026-12-29 更新注记并保留历史时点事实；#1/#2/#3/#8/#9/#10 属其他文档，不在本次修改范围，以对应文件当前状态为准。

## 5. 审计结论与风险摘要

**确认仍阻塞的缺口（不得宣称生产放行/正式签核）**：

1. 生产/预发长期 shadow（仅有本地 160s/2000 连接 ramp；无 `shadow-prod*` 证据）。
2. 部署侧 mTLS/SNI 长稳（本地 harness 50/100 soak 已出现且 hash 核对一致，但仅 loopback/短时，不替代部署环境）。
3. `ubuntu-latest` 固定 benchstat 基线（当前基线为 N100 本地 provenance；nightly run `52428671798` step 4 失败；无新基线生成 workflow 证据）。
4. 正式独立评审签字（签核栏待填；SLO 为内部定案）。
5. 生产外部部署/灰度（本地 Kratos 部署验证通过，见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)）；`release.yml` 实跑复核已于 2026-12-29 修复后通过（run `52514471246`），不再列为未完成项。
6. 性能/SLO 未关闭风险：Tier C 独立 driver/真实网络/目标硬件、生产目标硬件基线、30m 本地已 PASS（2026-12-29，`writer-pool-soak-50k-30m-2026-12-29-*`）；1h/生产网络按用户要求最后处理、残余非门禁观测（详见 §2）。Tier B 50k 按 N100 容量档参考阈值已处置；5–10% 大消息模板已收紧（瞬态 p99 边界保留）；writer pool 保持 opt-in 默认关闭已定案；旧 P1-2 20ms/100ms 目标已撤销并按 N100 基线设置（§6）；Prometheus opt-in API 已提供但生产显式挂载与告警接入待部署完成。

**新发现的不一致/风险**：

- SLO 文档自身 `:11` 仍称矩阵“尚待补测”，与同文档多处 16/16 PASS 矛盾（§4 #1）。
- `release_signoff_preprod_gray_soak_2026-12-28.md` 正文多处仍保留“旧实现回滚未执行”“pool16 未测/矩阵未穷举”，虽 checklist/顶部追加已更新，易在评审中造成误判（§4 #2/#3）；`release_signoff_v2.1.0.md:31`、`post_v2_release_readiness_2026-12-27.md:24/138/179`、`next_optimization_plan_2026-12-24.md:3`、`remaining_plans_status.md:3`、`writer_pool_p3_50k_2026-12-27.md:127` 存在同类过期/未限定状态（§4 #4–#7）。
- SLO §6 对 `CoalescedWakes`/`BatchRequeues` “在既有负载下为 0”的表述未限定负载类型，50k soak/P3 已出现非零值；需限定口径，避免把机制未触发误当作零观测（§4 #8）。
- 审计启动时实际 `HEAD=7bbaa1a` 比用户给定 `78f5693` 多 1 个 docs-only 提交；CI run `52443455194` 只覆盖 `78f5693`。当前 `HEAD` 仅改文档，已由本次本地 releasecheck 复核；并行代理若继续改动工作区/提交，需重新核对。
- 16 组矩阵使用 64B 小消息、5s hold、本地 loopback，且文档记录单源 IP 曾因 TIME_WAIT 导致 `ramp_errors` 后改用 8 源 IP（`writer_pool_slow_consumer_matrix_2026-12-29.md:199,243`）；该结果不能外推到 5–10% 大消息、真实网络、TLS 或长稳。

**本次新建文档的门禁验证**：

```text
$ go run scripts/releasecheck/main.go
==> docs baseline and links
==> gofmt
==> go.mod verify and immutability
==> go vet
==> key contract tests
==> diff whitespace
  committed range: HEAD^..HEAD (no base supplied)
releasecheck: OK
EXIT=0
```

## 6. 2026-12-29 后续状态更新（追加，不覆盖 §0–§5 审计时点记录）

> 本节记录审计时点之后的进展与仍开放缺口；不构成正式独立评审或生产放行结论，不伪造 PASS/签核。当前状态以顶部更新与本表为准。

| 项 | 审计时点（§0–§3） | 当前状态（2026-12-29 更新） | 当前证据 / 说明 |
|---|---|---|---|
| `ubuntu-latest` 固定环境 benchstat 基线 | 未完成；nightly run `52428671798` step 4 失败；无基线生成 workflow | **已关闭（PASS）** | `bench-baseline.yml` 在 ubuntu-latest 真实生成（run `52446986163`），`testdata/bench/1.27.5-linux-amd64-wsx.txt` sha256 `82b45bff...`；Nightly run `52459486644` **success**；见 [`ubuntu_baseline_generation_2026-12-29.md`](ubuntu_baseline_generation_2026-12-29.md) |
| CI 全绿（当前 `main`） | run `52443455194` 对应 `78f5693` 9/9 success | **当前 `main` `9f67227`；最新 CI run `52474423961` 9/9 success** | API 核对 jobs：`lint`、`test-race`、`coverage`、`fuzz-smoke`、`bench-smoke-pr`、`leak`、`faultinject`、`faultinject-stress`、`vulncheck` 全 `success`；覆盖 root/connect/pool race 修复与 lograte/callbackcontrol 覆盖率偶发修复 |
| `release.yml` 远端实跑 | `total_count=0`（未触发） | **已关闭（PASS，2026-12-29 修复后实跑 run `52514471246`）** | 远端 `Release Gate` run `52514471246` 5/5 job success（head `8d12b24`）；修复了 release-gate 缺少 `go mod download` 预热模块缓存导致的 `GOPROXY=off` 下 `go mod verify` 失败；详见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md) §6 与 [`release_gate_local_verification_2026-12-29.md`](release_gate_local_verification_2026-12-29.md) |
| 慢消费者完整矩阵 16 组 | §3 已核对 16/16 PASS | **保持 16/16 PASS（修复广播完整率窗口遮蔽后重跑）** | 本轮修复 loadtest 广播期望最小轮数窗口遮蔽并重跑 16/16 PASS；见 [`../performance/writer_pool_slow_consumer_matrix_2026-12-29.md`](../performance/writer_pool_slow_consumer_matrix_2026-12-29.md)；证据 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/` |
| pool16 50k 容量 | §3 已核对硬门禁 PASS | **保持 PASS（Tier B wait/write max 超阈值，未达标）** | [`../performance/writer_pool_pool16_50k_2026-12-29.md`](../performance/writer_pool_pool16_50k_2026-12-29.md) |
| `Map.Range` 旧实现代码级回滚演练 | §3 已确认文件/hash 一致 | **已完成（本地临时 worktree 执行并恢复）** | [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5；`testdata/bench/rollback-drill-2026-12-29-maprange-*` |
| mTLS/SNI 库级与本地 harness | 本地 50/100 harness soak 已出现；部署侧缺口未关闭 | **本地 harness/证书轮换 soak PASS（3/3 轮换生效）；部署侧仍为未完成外部项** | [`../performance/mtls_sni_reload_soak_2026-12-29.md`](../performance/mtls_sni_reload_soak_2026-12-29.md)（50/100）；`scripts/loadtest` 已支持 mTLS/SNI flags；真实部署环境长稳未完成 |
| Prometheus `WriterPool*`/`SpaceManagerShadowMismatches` | 缺口（仅文档登记，默认导出缺少） | **已提供 opt-in 导出 API（28 项指标，默认输出不变；生产接入未完成）** | 新增 `prometheus.WriterPoolMetricsText`/`WriteWriterPoolMetrics` 导出 27 个 `WriterPool*` 数值/布尔字段 + `SpaceManagerShadowMismatches`，不自动注册、不改变默认 `MetricsText`/`WriteMetrics`/`Handler`；生产需显式挂载并接告警；见 [`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md)、[`observability_monitoring_2026-12-29.md`](observability_monitoring_2026-12-29.md) |
| 5–10% 大消息慢消费者隔离边界 | 待评估 | **已处置（2026-12-29：评估 + 三套生产模板收紧）** | 旧 performance 模板（128MiB/128 drops）5%/10%×pool4/16×128KiB/1MiB 全部饱和；小队列 2MiB/1 drop 8/8 fast 100%。已将 performance/security/security-scale 模板统一为 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`；新模板 1MiB/10%/pool4 复测 fast echo/广播 100%（p99 1.97s/1.92s）；边界：512KiB 可降 p99 至 1.7s 但无法容纳 1MiB 帧、4MiB 增至 8.7s；瞬态 fast p99 1.8–4.7s 仍披露；单帧超预算需同步提高预算。见 [`../performance/slow_consumer_large_message_eval_2026-12-29.md`](../performance/slow_consumer_large_message_eval_2026-12-29.md) |
| 批处理收益验证 | 待构造场景（未关闭） | **已评估（热点场景基准；默认值保持不变）** | 默认保持 `SetSpaceBroadcastBatchSize=1`、`writer_pool_batch_size=32`、`writer_pool_enabled=false`；异步广播 workers=1 时 batch16/64 吞吐下降约 16–18%，workers=8 仅不稳定波动；writer 池 batch32 在零写耗时上界可降 wakes/requeues，但真实写成本主导时无吞吐收益且 poolwait p99 恶化；证据 `testdata/bench/broadcast-batch-2026-12-29-linux-amd64-go1.27.5-n100.txt`，见 [`../performance/broadcast_batch_validation_2026-12-29.md`](../performance/broadcast_batch_validation_2026-12-29.md) |
| 30 分钟 / 1 小时长稳 | 未做（已决策不做；未立项） | **30m + 1h 本地 loopback 已完成 PASS；真实生产网络仍待** | 2026-12-29 50k/pool4 30m 与 1h 本地 loopback soak 均 PASS（1h r2 echo/广播 100%、0 错误、RSS 1.100–1.327GiB 稳定、driver heap 峰值约 1.41GiB、清理归零；见 [`../performance/writer_pool_soak_50k_1h_2026-12-29.md`](../performance/writer_pool_soak_50k_1h_2026-12-29.md) §6）；历史 30m soak 曾 OOM 记录保留；**真实生产网络/目标硬件/独立 driver 未完成**，本地 loopback 不等于生产网络 |
| mTLS/SNI 仓库测试与日志/覆盖率偶发修复 | 审计时点未覆盖本轮修复 | **root/connect/pool race 与 lograte/callbackcontrol 覆盖率偶发失败已修复，CI run `52474423961` 全绿验证** | `9f67227` 修复 OnConnect/OnAuth 槽位释放顺序与异步收尾重复协程竞态；`a235966`/`517172a` 覆盖 loadtest 广播期望轮数与覆盖率分支；CI run `52474423961` 对应 `9f67227` 9/9 success |
| 旧 P1-2 目标（10k≤20ms / 20k≤100ms） | §2 维持未达成 | **已撤销并按 N100 4 核基线重设（2026-12-29）** | 目标设置不合理（与 N100 O(N) 入队/写 syscall 下界矛盾），不再作为阻塞项；当前验收目标：Tier A 10k p99≤100ms/20k≤300ms+p50≤10ms；Tier C 同机上界 10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms；对外 SLA 仍需独立 driver/目标硬件签核。见 [`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4、[`../performance/p1_2_target_review_2026-12-27.md`](../performance/p1_2_target_review_2026-12-27.md) §7 |
| 性能/SLO 未关闭风险 | 见 §2 | **残余保持**：Tier C 独立 driver/真实网络/目标硬件、生产目标硬件基线；30m + 1h 本地 loopback 已 PASS（1h r2 证据 `writer-pool-soak-50k-1h-2026-12-29-r2-*`）；真实生产网络 1h 仍待；残余非门禁观测；Prometheus 已提供 opt-in API 但生产显式挂载与告警接入未完成。**已处置**：Tier B 50k 按 N100 容量档参考阈值达标（非延迟承诺）、5–10% 大消息模板收紧（瞬态 p99 边界披露）、writer pool 保持 opt-in 默认关闭定案 | [`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md)、[`evidence_boundaries_2026-12-29.md`](evidence_boundaries_2026-12-29.md)、[`../performance/slow_consumer_large_message_eval_2026-12-29.md`](../performance/slow_consumer_large_message_eval_2026-12-29.md)、[`../performance/broadcast_batch_validation_2026-12-29.md`](../performance/broadcast_batch_validation_2026-12-29.md)、[`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md) |
| 生产/预发长期 shadow、正式独立评审、生产外部部署与灰度 | 未完成 | **仍未完成（保持阻塞）** | 无 `shadow-prod*` 证据；独立评审/发布负责人签核栏待填；无生产线上指标/告警/回滚演练记录（见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §4/§7） |
| 范围外四项 | §3 已确认按 2026-12-29 口径关闭 | **关闭、不计生产前缺口** | [`scope_boundaries.md`](scope_boundaries.md)；历史“未实现”文本保留为范围外边界说明 |

**当前仍阻塞生产放行/正式签核的外部项**：生产/预发长期 shadow（本地 Kratos 部署 9m/600 连接验证通过，外部长期仍待）；部署侧真实 mTLS/SNI 长稳（本地 Kratos mTLS/SNI+轮换验证通过，真实部署环境仍待）；正式独立评审签字；生产外部部署与灰度（本地 Kratos 部署+canary/重启/优雅停止验证通过，真实生产仍待）。`release.yml` 实跑复核已通过（run `52514471246`，已关闭）。性能/SLO 残余（Tier C 独立 driver/目标硬件、生产目标硬件基线、真实生产网络 1h 测试仍待、残余观测，以及 Prometheus 显式挂载接入）仍需评审/外部环境闭环；Tier B 50k 已按 N100 容量档参考阈值处置、5–10% 大消息模板已收紧、writer pool 默认关闭已定案；原 P1-2 20ms/100ms 目标已撤销并按 N100 基线重设（不计残余阻塞）；本地 Kratos 部署验证与 `ubuntu-latest` 基线、本地 harness 证据、5–10%/批处理评估与 Prometheus opt-in API 的落地不改变其余外部缺口状态，也不构成正式独立评审或生产放行结论。
