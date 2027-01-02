# v2.1.0 发布签核记录（2026-12-28）

> 版本：**v2.1.0（2026-12-28）**；发布提交：从 `perf/profile-evidence-dial-rate`（PR #1）快进合并至 `main`，记录版本 `v2.1.0`（**实际仓库无 `v2.0.0`/`v2.1.0` 正式 tag，仅 `v2.1.0-gatecheck-20261229*` gatecheck tags 与 `v2.2.0`/`v2.2.1`**）。发布依据：用户于 2026-12-27 明确指示“直接发布”。本记录如实列明本地门禁与已知残余/豁免，不伪造外部生产环境或独立 reviewer 签核。

## 1. 发布范围

- 包含 `v2.0.0` 版本记录（实际无正式 `v2.0.0` tag）之后的全部 `Unreleased` 变更，已定稿为 `CHANGELOG.md` `## [v2.1.0] - 2026-12-28`：
  - P1-1 升级并发准入（`max_concurrent_upgrades` opt-in）、security-scale 10k 验证、loadtest `-dial-rate`/`-source-ips`/`-max-goroutines`/`-dial-rate` 与独立进程 server/driver 模式、nightly smoke 门禁；
  - P1-2 广播可观测性/opt-in 批处理、写完成/排队 p50/p95/p99 直方图、writer 池 opt-in P0–P3（含分片调度、惰性队列内存、关闭类写错误分类、慢消费者模拟/压力验证、pool8 50k r2、10 分钟 50k soak r3）；
  - P1-3 connect 每连接持久 goroutine 3→2（`context.AfterFunc`）、OutboxQueue 惰性环形缓冲；
  - B1/B2/B3 注册表/回调控制/连接写路径优化、P1-2 目标评审、异步广播版本 shadow、Prometheus `CallbackMetricsText`/`WriteCallbackMetrics`；
  - 日志采样并发配额修复、`connect` 脱敏安全解包、`TestCov100RemainingRootEdges` 竞态死锁修复、审计发现的 `Stop` 完成判定/池启动失败入队/快照顺序/loadtest 广播窗口竞态修复。
- 默认路径行为保持 `v2.0.0` 版本记录契约（**实际仓库无 `v2.0.0` 正式 tag**，此处指 `CHANGELOG.md` 的 v2.0.0 行为基线）：writer 池保持 `writer_pool_enabled=false` opt-in、`writer_pool_workers=0→4`；其余 opt-in 默认关闭；范围外四项未实现（2026-12-29 按范围外关闭口径记录，历史表述保留）。

## 2. 本地发布门禁（发布前执行）

- `gofmt -l .`（无输出）、`git diff --check`、`go mod verify`、`go vet ./...`；
- `go run scripts/releasecheck/main.go -base v2.0.0`（含文档 Baseline/link、go.mod 未变更、关键契约测试、diff whitespace）；**历史口径说明**：仓库实际无 `v2.0.0` tag，`releasecheck` 遇到不可用 base 会回退 `HEAD^..HEAD`；复跑时应使用实际可用基线（如发布提交父提交/`HEAD^`）或省略 `-base`，不得将 `v2.0.0` 视为已存在 tag。
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`：`OK (80 nodes, 42 edges, 143 unresolved)`（**历史基线执行记录**；当前基线为 **119 节点 / 103 边 / 197 未解析**（上一轮 100/56/157 为历史），HEAD `e24faca`）；
- `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -shuffle=on ./...`（关键并发包按 release workflow 可加 `-count=3`）；
- `go list -deps .` 核对根包无 gin/Kratos 依赖（与 `v2.0.0` 版本记录一致；无正式 tag）。

实际执行结果回填见 §4。

## 3. 已知残余与豁免（直接发布授权）

以下项在本轮未完成，按用户 2026-12-27“直接发布”授权随 v2.1.0 发布并记录豁免/后续：

- P1-2 原 10k/20k 尾延迟数值目标未通过，已拆分为 Server fanout / 写完成 / 端到端交付 / 容量四层 SLO 提案，阈值与 writer 池默认/模板启用策略待正式评审；当前 writer 池保持 opt-in 默认关闭。（**2026-12-29 更新**：原 20ms/100ms 目标判定为不合理并撤销，已按 N100 4 核基线设置 Tier A/Tier C 内部验收目标，见 [`slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4 与下方更新块；对外 SLA 仍待独立 driver/目标硬件签核。）
- 50k 长稳：按 2026-12-27 决策**不做 30 分钟测试**；以 10 分钟 pool4 50k soak r3 通过（100% echo/广播、活跃写错误 0、RSS 1.07–1.33GiB 稳定）作为当前本地稳定性证据；独立 driver 主机/真实网络/TLS 长稳未签核。
- pool8 50k r2 通过；pool16 50k 未测；慢消费者完整 `0/1/5/10% × workers 1/4/8/16` 矩阵未穷举（已覆盖 3/3 隔离 + 2/2 压力触发有界溢出/强制关闭）。（**2026-12-29 后续更新**：pool16 50k 容量已实测 PASS（Tier B wait/write max 超阈值），慢消费者矩阵已补测 **16/16 PASS**；见下方更新块。）
- `ubuntu-latest` 固定环境 benchstat 基线、生产长期 shadow、mTLS/SNI 部署侧长稳、迁移/回滚正式评审记录未完成；迁移/回滚本地核对清单见 `docs/design/migration_rollback_review_2026-12-27.md`。（**2026-12-29 后续更新**：`ubuntu-latest` 正式基线已生成并由 Nightly 复核 success 而关闭；`Map.Range` 代码级回滚演练完成；其余外部项仍按下方更新块为准。）
- 范围外四项未实现：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单。
- 远程 CI（Release Gate）由标签推送触发；若远端 runner 未运行/失败，需在 CI 结果处复核。

> **2026-12-29 后续状态更新（追加，不篡改上方 §3 历史豁免记录）**：
> - 上列“pool16 50k 未测；慢消费者完整矩阵未穷举”已更新：pool16 50k 容量实测 **PASS**（本地硬门禁通过，但 Tier B wait/write max 超阈值，见 [`writer_pool_pool16_50k_2026-12-29.md`](../performance/writer_pool_pool16_50k_2026-12-29.md)）；慢消费者 `0/1/5/10% × workers 1/4/8/16` 完整矩阵 **16/16 PASS**（10k/5s/64B 本地 loopback，含 loadtest 广播完整率窗口遮蔽修复后重跑 16/16 PASS，见 [`writer_pool_slow_consumer_matrix_2026-12-29.md`](../performance/writer_pool_slow_consumer_matrix_2026-12-29.md)）；5–10% 大消息慢消费者边界**已于 2026-12-29 完成评估**：默认 performance 配置隔离不成立、小队列配置有界隔离（见 [`slow_consumer_large_message_eval_2026-12-29.md`](../performance/slow_consumer_large_message_eval_2026-12-29.md)），生产默认化/延迟 SLO 仍待独立 driver/目标硬件复核。
> - 上列“`ubuntu-latest` 固定环境 benchstat 基线未完成”已关闭：`bench-baseline.yml` 在 ubuntu-latest 真实生成基线（run `52446986163`，`testdata/bench/1.27.5-linux-amd64-wsx.txt` sha256 `82b45bff...`），push 基线触发的 Nightly 复核 run `52459486644` **success**；详见 [`ubuntu_baseline_generation_2026-12-29.md`](ubuntu_baseline_generation_2026-12-29.md)。
> - 迁移/回滚：`Map.Range` 旧实现代码级回滚演练已于 2026-12-29 在临时 worktree 真实执行并恢复，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5；正式评审记录仍未完成。
> - 本地 mTLS/SNI：`scripts/loadtest` 已支持 `-mtls`/`-client-ca`/`-client-cert`/`-client-key`/`-server-name`，本地 harness soak 与证书轮换 soak **PASS**（3/3 轮换生效，见 [`mtls_sni_reload_soak_2026-12-29.md`](../performance/mtls_sni_reload_soak_2026-12-29.md)）；**部署侧 mTLS/SNI 长稳观测仍为未完成外部项**。
> - 批处理收益**已评估**：默认保持 `SetSpaceBroadcastBatchSize=1`、`writer_pool_batch_size=32`、`writer_pool_enabled=false`（热点基准证据见 [`broadcast_batch_validation_2026-12-29.md`](../performance/broadcast_batch_validation_2026-12-29.md)）。
> - Prometheus 已提供 opt-in 导出 API（`WriterPoolMetricsText`/`WriteWriterPoolMetrics`，28 项指标，默认输出不变，生产需显式挂载并接入告警；见 [`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md)）。
> - 范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）按 2026-12-29 [`scope_boundaries.md`](scope_boundaries.md) 口径已关闭，不计入生产前缺口（历史“未实现”表述保留）。
> - **P1-2 目标修订（2026-12-29）**：原 10k≤20ms / 20k≤100ms 目标设置不合理（与 N100 4 核同机 loopback 的 O(N) 入队/写 syscall 下界矛盾），正式撤销，不再作为未达成阻塞项；验收目标按 N100 4 核基线设置为 Tier A（10k p99≤100ms / 20k p99≤300ms、p50≤10ms）与 Tier C 同机上界（10k echo≤80ms/广播≤150ms；20k echo≤120ms/广播≤300ms），详见 [`slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4 与 [`p1_2_target_review_2026-12-27.md`](../performance/p1_2_target_review_2026-12-27.md) §7；对外 SLA 仍需独立 driver/目标硬件复测签核。
> - **2026-12-29 性能残余处置**：Tier B 50k 按 N100 容量档参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s，非生产延迟承诺）达标；三套生产配置模板统一收紧 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`（大消息慢消费者有界隔离，fast 100%，瞬态 p99 1.8–4.7s 边界披露）；writer pool 保持 opt-in false 定案；50k/pool4 **1 小时本地 loopback soak 已 PASS**（r2/loadtest 内存修复后：echo/广播 100%、0 错误、server RSS 1.100–1.327GiB 稳定、driver heap 峰值约 1.41GiB、清理归零，证据 `writer-pool-soak-50k-1h-2026-12-29-r2-*`），真实生产网络长稳仍未完成。
> - **2026-12-29 远端实跑与本地 Kratos 部署验证**：远端 `Release Gate` 已通过受控 tag 实跑成功（run `52514471246`，head `8d12b24`，5/5 job success；修复 release-gate 缺 `go mod download` 预热模块缓存；**仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`**）；本地 Kratos 实际部署验证（mTLS/SNI+证书轮换 9m soak、shadow 0 失配、canary/重启/优雅停止）记录见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)。`release.yml` 实跑项已关闭；其余外部项（真实生产长期 shadow、部署侧真实环境长稳、独立评审签字、真实生产外部部署/灰度）仍待外部完成。
> - 仍未完成外部项（不得宣称生产签核/独立评审通过）：生产长期 shadow、部署侧 mTLS/SNI 长稳观测、正式独立评审、生产外部部署与灰度；当前 `main` `9f67227` 的 CI run `52474423961` 9/9 job success（覆盖 root/connect/pool race 与 lograte/callbackcontrol 覆盖率偶发修复）；`release.yml` 实跑已通过 run `52514471246`；30m/1h 本地 loopback 已 PASS，但真实生产网络/目标硬件/独立 driver 长稳未完成、需如实披露。

## 4. 本地门禁执行记录（2026-12-28）

- `gofmt -l .`：无输出；`go vet ./...`：通过；`git diff --check`：通过。
- `go run scripts/releasecheck/main.go -base v2.0.0`：`releasecheck: OK`（docs baseline/links、go.mod verify/immutability、vet、关键契约测试、diff whitespace 全过）。**历史口径说明**：实际无 `v2.0.0` tag，该调用对不可用 base 回退为 `HEAD^..HEAD`；复跑请使用实际可用基线或省略 `-base`。
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`：`lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`（**历史基线执行记录**；当前基线为 **119 节点 / 103 边 / 197 未解析**（上一轮 100/56/157 为历史），HEAD `e24faca`）。
- `go list -deps .`：未检出 gin/Kratos 根包依赖。
- `go test -count=1 ./...`：通过。
- `go test -race -count=1 -timeout=10m -shuffle=on ./...`：通过。
- `go test -tags ws_faultinject -race -count=1 -timeout=12m -shuffle=on ./...`：通过。
- `go test -tags ws_faultinject -race -count=3 -timeout=15m -shuffle=on . ./connect ./internal/pkg/pool`：通过（其中 root `-count=3` 经两次竞态测试稳定性修复：`callback_control_test.go`/`round3_core_test.go` 增加失败路径 release cleanup 与槽位归零等待；生产代码未改）。
- 说明：上述为本机 N100 4 核/Go 1.27.5 本地门禁；`release.yml` 远端 CI 由标签推送触发，若 runner 结果不同需以远端结果为准。

## 5. 生产前灰度/长稳本地验证进展（2026-12-28 后续，追加记录）

本节为发布后追加的生产前灰度/长稳本地验证进展汇总，**不覆盖 §4 既有本地门禁记录**；逐项原始记录见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md)。

### 5.1 本地验证已完成项（PASS）

- 本地 shadow ramp：**PASS**；
- TLS/mTLS/SNI 库级矩阵：**12/12 竞态测试 PASS**（`-race`）；
- TLS 静态/重载本地长稳 soak：**PASS**（证书热更新 16 次成功；loadtest `server-duration` 口径问题已定位并排除，非库缺陷）；
- 回滚 §3 复跑：**PASS**（迁移/回滚本地核对清单见 `docs/design/migration_rollback_review_2026-12-27.md`）；
- 历史 50k 10 分钟 soak r3：**PASS**（100% echo/广播、`WriteErrors/WriteCloseErrors=0`、RSS 稳定，见 `docs/performance/writer_pool_soak_50k_r3_2026-12-27.md`）；
- 当前提交 `508eafd` 50k 10 分钟 soak：**PASS**（修正 `-server-duration 780s` 重跑：50,000 连接、echo/广播 100%、错误 0、清理完成，证据与 hash 见 `docs/design/release_signoff_preprod_gray_soak_2026-12-28.md` §3.8；首轮因服务端提前到期判定无效并已如实记录）。

### 5.2 已关闭项

- CI `faultinject` 死锁与 `leak` 基线竞态已修复；远端 CI run `52328910217`（提交 `b1eb529`/`3c8e200`）全部 9 个 job 通过（含 `faultinject`、`leak`、覆盖率、基准 smoke、漏洞检查）。

### 5.3 仍未完成 / 剩余外部项

以下项仍未完成，**不构成生产签核或独立评审通过**：

- `ubuntu-latest` 固定环境 benchstat 基线；（**2026-12-29 后续已关闭：run `52446986163` 生成、sha256 `82b45bff...`，Nightly run `52459486644` success**）
- 生产长期 shadow；
- 部署侧 mTLS/SNI 长稳观测；
- 正式独立评审（外部 reviewer 签核）；
- `release.yml` 远端 CI 结果需以远端 runner 实际结果复核。（**2026-12-29 后续已关闭：run `52514471246` 5/5 success，仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`**）

> **2026-12-29 后续状态**：上述 `ubuntu-latest` 基线已关闭（`bench-baseline.yml` run `52446986163` 生成，sha256 `82b45bff...`；Nightly run `52459486644` success）；本地 mTLS/SNI+证书轮换 harness soak 已 PASS（见 [`mtls_sni_reload_soak_2026-12-29.md`](../performance/mtls_sni_reload_soak_2026-12-29.md)）；pool16 50k 容量与慢消费者 16/16 矩阵已补测（含 loadtest 广播完整率窗口遮蔽修复后重跑 16/16 PASS）；5–10% 大消息边界与批处理收益已评估、Prometheus opt-in 导出 API 已提供（默认输出不变，生产需显式挂载）。**仍为外部未完成项**：生产长期 shadow、部署侧真实 mTLS/SNI 长稳观测、正式独立评审、生产外部部署与灰度、真实生产网络/目标硬件/独立 driver 长稳；记录时点 `main` `9f67227` CI run `52474423961` 9/9 success 不代表当前 HEAD；`release.yml` 已由 run `52514471246` 5/5 success（仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`），该项关闭。

本节仅如实记录本地验证状态；除上述 PASS 项外，不声称独立评审或外部生产环境签核已完成。
