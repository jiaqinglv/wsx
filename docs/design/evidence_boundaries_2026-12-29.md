# 证据边界声明（2026-12-29）

> 状态：**仓库内证据边界说明，不是发布签核或独立评审结论**。本文汇总本仓库现有测试、基准、profile、压测与回滚演练证据的适用范围与边界，避免将本地单机短采样误当作生产 SLA、外部环境验证或独立签核。**不伪造 PASS、数值或签名**；正式独立评审仍待外部。**2026-12-31 追加（PRF-2/PRF-6c 与第三批）**：新增 [`../performance/prf6c_signoff_template_2026-12-31.md`](../performance/prf6c_signoff_template_2026-12-31.md) 独立 driver 主机/真实网络/TLS/Nginx/目标硬件签核模板，状态为**待外部签核/未完成**（模板不含 PASS 或外部证据）；新增 [`../performance/prf2_defaultization_decision_2026-12-31.md`](../performance/prf2_defaultization_decision_2026-12-31.md) 默认化决策表（无默认翻转获批）；2026-12-30/31 第一批/第二批/第三批性能优化（PRF-1/3/4a/4b/5/6a/6b 部分，代码提交 `fec2e84` / 文档提交 `b911f6f`，见 [`../performance/performance_architecture_fix_plan_2026-12-30.md`](../performance/performance_architecture_fix_plan_2026-12-30.md) §8/§9/§10）不改变本文任何证据边界或默认值；评审跟进见 [`../performance/performance_implementation_review_2026-12-31.md`](../performance/performance_implementation_review_2026-12-31.md)（仓库内评审，非外部签核）。**2026-12-31 追加（评审修复与本地验证声明边界）**：前期评审 findings 修复已提交为代码 `0b8fb82` / 文档 `0764c74`，本轮 L4 行为测试补强、L6 connect 纳入 lockgraph 与文档更新为当前工作树改动（未提交，待提交）；`performance_architecture_fix_plan_2026-12-30.md` §8/§9/§10、`performance_implementation_review_2026-12-31.md` §10 及本声明涉及的全部测试/覆盖率/基准/fuzz/lockgraph 结果均为**本地验证声明、原始日志未归档**，不构成外部签核或生产验证。

- 日期：2026-12-29
- 适用范围：`docs/`、`testdata/bench/` 及本轮新增的 `rollback-drill-2026-12-29-maprange-*`、`profiles_review_2026-12-29.md`、`lockgraph_unresolved_audit_2026-12-29.md` 所引用的全部证据。
- 结论口径：本地 loopback / 单机 N100 证据仅支持相对比较与本地回归；凡涉及生产网络、真实 TLS/代理/外部部署、长期 shadow、固定 CI runner 基线或正式签核的结论均**未完成/不成立**。

## 1. 环境与拓扑边界（本地 loopback / 单机 N100）

- **单机拓扑**：所有 loadtest/压测/灰度/长稳证据均在单机本地 loopback（`127.0.0.1`，TLS 场景为本地自签证书 `wss://127.0.0.1`）上运行；不是生产网络 RTT、真实跨主机网络、部署侧代理/负载均衡或外部依赖环境。依据见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §1/§2/§6.1。
- **硬件**：本地 `linux/amd64`，`Intel(R) N100`（4 逻辑核 / 4 线程，L3 6 MiB，`nproc=4`），内存约 15GiB；不是 `ubuntu-latest` 固定 CI runner，也不是容量规划目标硬件。依据见 [`../performance/p6_profiling.md`](../performance/p6_profiling.md) §10、[`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §5。
- **运行参数**：基准/profile 记录显式 `GOMAXPROCS=4`，root 基准 `GIN_MODE=release`；本地 `go version` 为 `go1.27.5-X:nodwarf5 linux/amd64`（带自定义后缀时与 CI `go.mod` 版本字符串不完全一致，见 [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §5）。本轮回滚演练记录工具链同为 `go1.27.5-X:nodwarf5 linux/amd64`，内核 `Linux mini-0 6.6.165-1-MANJARO`（与 2026-12-24 记录的 `6.6.162-2-MANJARO` 属于不同内核小版本，均属本地环境）。
- **覆盖情况（2026-12-29 更新）**：`scripts/loadtest` 已扩展 `-mtls`/`-client-ca`/`-client-cert`/`-client-key`/`-server-name` 支持，并完成本地独立进程 wss mTLS+SNI 50/100 两档 soak（100% echo/广播、0 错误、清理归零，见 [`../performance/mtls_sni_harness_soak_2026-12-29.md`](../performance/mtls_sni_harness_soak_2026-12-29.md)）；但这仍是 **loopback 本地 harness 证据**，部署侧 mTLS/SNI 长稳、真实证书轮换/代理链路/过期窗口/重启恢复仍未覆盖，仍为外部缺口。依据另见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.3/§3.4/§3.5/§6.1。

## 2. 规模与时长边界

| 证据类别 | 实际规模/时长（仅本地） | 边界与不可外推项 | 依据 |
|---|---|---|---|
| 连接爬坡 / 容量 | 100→50,000 连接（独立 server/client 进程）；10k/20k 独立进程复测；50k 上限评估 100→50,000 | 单机 loopback、单次运行；不代表多机/生产网络容量或生产长稳 SLA | [`../performance/performance_config_50k_upper_bound_2026-12-27.md`](../performance/performance_config_50k_upper_bound_2026-12-27.md)、[`../performance/independent_process_observation_2026-12-27.md`](../performance/independent_process_observation_2026-12-27.md) |
| 50k 长稳（当前提交 `508eafd`） | 50,000 连接、10 分钟 hold（`-server-duration 780s`）；pool4 | **历史 10 分钟本地 loopback 单次运行**；2026-12-29 另有 30m/1h 本地 loopback PASS，但均不是真实生产网络或独立 driver 主机结论 | [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.8 |
| 50k 长稳（历史提交 `019f8e5`） | 50,000 连接、10 分钟 hold；pool4 | 历史提交证据保留，**不是当前提交重跑结果**；同样仅 10 分钟本地 loopback | [`../performance/writer_pool_soak_50k_r3_2026-12-27.md`](../performance/writer_pool_soak_50k_r3_2026-12-27.md)、[`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.7 |
| **30 分钟 / 1 小时本地** | 2026-12-29 完成 50k/pool4 **30m 与 1h 本地 loopback soak PASS**（1h r2：echo/广播 100%、0 错误、server RSS 1.100–1.327GiB 稳定、driver heap 峰值约 1.41GiB、清理归零）；历史 50k pool4 10 分钟 soak r3 PASS；历史 30 分钟 soak 曾 OOM（证据保留） | **1h 本地 loopback 通过不等于真实生产网络/TLS/目标硬件稳定**；真实网络、部署侧代理/证书、独立 driver 与目标硬件仍未做；不得以本地 loopback 冒充生产网络验证 | [`writer_pool_soak_50k_1h_2026-12-29.md`](../performance/writer_pool_soak_50k_1h_2026-12-29.md)、[`writer_pool_soak_50k_30m_2026-12-29.md`](../performance/writer_pool_soak_50k_30m_2026-12-29.md)、[`writer_pool_soak_50k_r3_2026-12-27.md`](../performance/writer_pool_soak_50k_r3_2026-12-27.md) |
| 本地 shadow ramp | `100/300/1000/2000` 四档、每档 hold 30s，约 160s；最高 2000 连接 | 仅本地短时 shadow；不替代生产长期 shadow 观察（心跳 index/shadow、SpaceManager shadow、版本 shadow 均缺生产长期数据） | [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.1、[`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §4 |
| 本地 TLS 静态 soaking | 50/100 连接、每档 hold 25s（driver 两档共约 50s）；loopback 自签证书 | 不覆盖 mTLS/SNI/代理/生产 TLS 链路；不是部署侧长稳 | [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.4 |
| 本地 TLS 热更新 soaking | 50/100 连接、每档 25s、证书热更新 16 次；服务端约 65s | 不覆盖证书过期窗口/重启恢复/部署侧 mTLS/SNI；此前失败为 `-server-duration` 到期而非 TLS 缺陷 | [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.5/§6.1 |
| 基准（bench） | 本地短采样：`-benchtime=100ms/300ms/1s`、`-count=3/5`（各证据文件为准）；回滚演练基准 `-benchmem -benchtime=100ms -count=3` | 非 `ubuntu-latest` + `go.mod` Go 版本的 `-count=6`/`benchstat -alpha 0.05` 门禁基线；当前 `testdata/bench/1.27.5-linux-amd64-wsx.txt` 仍为 N100 本地 provenance，正式 CI 基线待办 | [`defaultization_evidence.md`](defaultization_evidence.md) §1.3/§6、[`../performance/p6_profiling.md`](../performance/p6_profiling.md) §10、[`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §5 |
| 专项 profile | 300ms `-count=1`（`stop_notify` 1s、`broadcast_batch` 300ms×3）；mem 含 setup | 仅确认热点形态，不替代 CI 长采样 pprof；`.top.txt` 派生摘要非门禁；MANIFEST 有 19 个 `.top.txt` 哈希漂移记录豁免 | [`profiles_review_2026-12-29.md`](profiles_review_2026-12-29.md)、[`../../testdata/bench/profiles/MANIFEST.txt`](../../testdata/bench/profiles/MANIFEST.txt) |
| 慢消费者矩阵（2026-12-29） | 0/1/5/10% × workers 1/4/8/16，10k 连接、5s hold、64B 消息，独立进程串行 16 组 | 本地 N100 loopback 短时矩阵，16/16 PASS；不替代 30 分钟长稳、TLS/真实网络 RTT 或独立 driver 主机 | [`../performance/writer_pool_slow_consumer_matrix_2026-12-29.md`](../performance/writer_pool_slow_consumer_matrix_2026-12-29.md) |
| pool16 50k（2026-12-29） | 50,000 连接、10 档 ramp、8s/档 hold、pool16、单次运行 | 本地 loopback 短时容量证据；50k echo/广播 100%、写错误/溢出/强制关闭 0、RSS≈1.21GiB；Tier B wait p99 218.10ms 超阈值；非 30m 长稳/SLA | [`../performance/writer_pool_pool16_50k_2026-12-29.md`](../performance/writer_pool_pool16_50k_2026-12-29.md) |
| mTLS+SNI 本地 harness soak（2026-12-29） | 50/100 两档、每档 hold 15s、本地自签 CA/服务端/客户端证书、wss 独立进程 | 验证 harness 与库侧 mTLS/SNI 基本链路；不替代部署侧长稳/证书轮换/代理/过期恢复 | [`../performance/mtls_sni_harness_soak_2026-12-29.md`](../performance/mtls_sni_harness_soak_2026-12-29.md) |
| 回滚代码级演练（`Map.Range`） | 临时 worktree 干净 HEAD `c5980c4`，仅 `internal/pkg/concurrentmap/map.go` 的 `Range` 临时改为 `SnapshotInto(nil)`；本地 `-count=1` 测试/`-race`/覆盖率与 `100ms×3` 基准 | 本地行为/性能前后对比与恢复验证；非 CI 门禁基线，不代表生产回滚演练或正式发布评审结论 | [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5、`testdata/bench/rollback-drill-2026-12-29-maprange-{optimized,old,restored}.txt` |

## 3. 历史 commit 与 Go 版本边界

- **当前仓库状态（历史快照，2026-12-29 记录，不代表 2026-12-31 当前状态）**：当时 `HEAD = c5980c4`（`docs: 回填 CI 全绿与 50k 长稳签核状态`；主工作区另有并行未提交改动，本任务未触碰）。当时工作区 `go.mod` 已声明 `go 1.27.5`（该版本声明改动为既有未提交改动，非本任务修改）；`HEAD c5980c4` 提交内 `go.mod` 仍为 `go 1.26.12`。因此本轮回滚演练 worktree（基于当时 `HEAD c5980c4`）的 `go.mod` 声明为 `go 1.26.12`，实际构建/测试工具链为本地 `go1.27.5-X:nodwarf5 linux/amd64`，已在证据文件头如实记录。当前仓库（2026-12-31）代码提交为 `fec2e84` 与评审修复 `0b8fb82`、文档提交为 `b911f6f` 与 `0764c74`；本轮 L4/L6 与文档更新仍在工作树（未提交）；上述 `c5980c4` 仅作为该次回滚演练的历史快照保留。依据：[回滚演练证据文件](../../testdata/bench/rollback-drill-2026-12-29-maprange-old.txt)。
- **当前证据提交 vs 历史提交**：
  - 历史 50k 10 分钟 soak r3 在提交 **`019f8e5`**（关闭类写错误分类修复）上完成并保留（[`writer_pool_soak_50k_r3_2026-12-27.md`](../performance/writer_pool_soak_50k_r3_2026-12-27.md)）；**该证据不是当前提交的重跑结果**。
  - 当前提交 **`508eafd`** 的 50k 10 分钟 soak 已在修正 `-server-duration 780s` 后单独完成并 PASS，原始证据与 hash 见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §3.8；该证据是 `508eafd` 的运行事实，不应表述为 `019f8e5` 或之后 `c5980c4` 的重跑。
  - 更早的 B22/pprof 证据头为 `HEAD=a7528e0 + 工作区并行未提交改动`（后续收敛为代码基线 `572fdbd`/文档 `f07fd24`），专项 profile 2026-12-27 段为 `HEAD=c14d6bf + 专项 profile/限速爬坡未提交改动`；原始文件未改写，引用时保留其 provenance 声明。见 [`defaultization_evidence.md`](defaultization_evidence.md) §1.3、[`../performance/p6_profiling.md`](../performance/p6_profiling.md) §9/§10、[`../../testdata/bench/profiles/MANIFEST.txt`](../../testdata/bench/profiles/MANIFEST.txt)。
- **Go 版本声明统一与历史运行证据保留**：
  - 仓库版本声明已统一目标为 **go 1.27.5**（`go.mod`、当前基线 `testdata/bench/1.27.5-linux-amd64-wsx.txt` 与相关状态文档；见 [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) 顶部 2026-12-29 更新、[`remaining_batches_blockers.md`](remaining_batches_blockers.md) 顶部 2026-12-29 更新）。
  - **历史 `go1.26.12` 运行证据保留原样、不改写**：2026-12-28 的本地 shadow ramp、TLS 静态 soaking、TLS 热更新 soaking 与 `508eafd` 50k 10m soak 使用 `GOTOOLCHAIN=go1.26.12` 构建运行，归档文件名标记 `linux-amd64-go1.26.12`，文档明确注明该历史事实；库级 race/门禁与回滚本地复跑使用 `go1.27.5-X:nodwarf5`。见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §2/§4（Provenance 差异已按 2026-12-29 决策关闭，但历史版本事实保留）。
  - 历史基线文件 `testdata/bench/1.26.12-linux-amd64-wsx.txt`、`1.25.0-linux-amd64-410ee6f.txt` 保留作历史证据，不覆盖或伪造成 1.27.5 运行结果。

## 4. 非生产 SLA / 非正式签核声明

- **非生产 SLA/SLO**：本地基准、profile、loadtest 与长稳证据不对应任何生产 SLA/SLO；原 P1-2 的 10k/20k 广播尾延迟数值目标（≤20ms/≤100ms）已于 2026-12-29 判定不合理并撤销，当前按 N100 4 核基线设置内部验收目标（Tier A 10k p99≤100ms/20k p99≤300ms+p50≤10ms；Tier C 同机上界 10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms），对外 SLA 仍须独立 driver/目标硬件签核（[`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4、[`../performance/p1_2_target_review_2026-12-27.md`](../performance/p1_2_target_review_2026-12-27.md) §7、[`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) §3）。本地 loopback 无真实网络 RTT、真实部署证书/代理、外部负载与线上流量。
- **未完成的外部/正式项**（均不得写成已完成/PASS）：
  - `ubuntu-latest` 固定环境 `benchstat -alpha 0.05` 正式基线（当前 `1.27.5-linux-amd64-wsx.txt` 为 N100 本地 provenance）；
  - 生产长期 shadow（心跳 index/shadow、SpaceManager shadow、版本 shadow）；
  - 部署侧 mTLS/SNI 长稳与 reload 失败/回滚观测；
  - 正式独立评审（外部 reviewer 签核）与独立 driver/真实网络/TLS/Nginx/目标硬件签核（PRF-6c 模板 [`../performance/prf6c_signoff_template_2026-12-31.md`](../performance/prf6c_signoff_template_2026-12-31.md) 状态：**待外部签核/未完成**）；
  - 生产外部部署、灰度放量与线上观察。
  依据：[`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §6、[`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) §3/§5.3、[`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §4。
- **不得冒充外部签核**：[`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 为本地门禁与已知残余/豁免记录，明确“不伪造外部生产环境或独立 reviewer 签核”；[`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) §7 签核栏独立评审人/发布负责人仍为待填。本轮新增的 [`profiles_review_2026-12-29.md`](profiles_review_2026-12-29.md)、[`lockgraph_unresolved_audit_2026-12-29.md`](lockgraph_unresolved_audit_2026-12-29.md) 及回滚演练记录均为**仓库内自动评审/本地执行记录**，正式独立评审仍待外部。
- **本地验证声明边界（2026-12-31，L12）**：`performance_architecture_fix_plan_2026-12-30.md` §8/§9/§10、`performance_implementation_review_2026-12-31.md` §10/§11 与相关状态文档中的测试、race/faultinject、逐包覆盖率、基准、fuzz 与 lockgraph `-check` 结果均为本地验证声明，原始测试/覆盖率/基准/fuzz 日志未归档到仓库；不得将其表述为正式性能证据、生产验证或外部签核结论。lockgraph 基线当前为 97 节点 / 53 边 / 157 未解析（`connect/` 已纳入，含 14 项保守 unresolved），以 `docs/design/lock_graph.json` 与 `internal/lockgraph/README.md` 为准。
- **禁止伪造原则**：所有未执行/未完成项保持“未完成/待办/缺口”或明确记录豁免；不得编造原始输出、数值、占位 PASS、外部签名或未运行命令的结果。历史原始证据文件与文档记录不被篡改，新增结论仅以追加/更新状态方式记录并注明日期。

## 5. 依据文档位置索引（相对链接均可解析）

| 主题 | 文档/证据位置 |
|---|---|
| 默认化证据矩阵、回滚方式与历史演练 | [`defaultization_evidence.md`](defaultization_evidence.md)（§1.2/§1.3/§6） |
| 性能基准、`Map.Range` §9、固定环境 `-count=5`/pprof/shadow §10 | [`../performance/p6_profiling.md`](../performance/p6_profiling.md)（§8/§9/§10） |
| 迁移/回滚复核与 2026-12-29 代码级演练 | [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md)（§3.3/§4/§5） |
| 回滚演练原始输出与哈希 | [`../../testdata/bench/rollback-drill-2026-12-29-maprange-optimized.txt`](../../testdata/bench/rollback-drill-2026-12-29-maprange-optimized.txt)、[`../../testdata/bench/rollback-drill-2026-12-29-maprange-old.txt`](../../testdata/bench/rollback-drill-2026-12-29-maprange-old.txt)、[`../../testdata/bench/rollback-drill-2026-12-29-maprange-restored.txt`](../../testdata/bench/rollback-drill-2026-12-29-maprange-restored.txt) |
| 专项 profile 清单与 2026-12-29 评审确认 | [`../../testdata/bench/profiles/MANIFEST.txt`](../../testdata/bench/profiles/MANIFEST.txt)、[`profiles_review_2026-12-29.md`](profiles_review_2026-12-29.md) |
| lockgraph unresolved 复核 | [`lock_graph.json`](lock_graph.json)、[`lockgraph_unresolved_audit_2026-12-29.md`](lockgraph_unresolved_audit_2026-12-29.md) |
| v2 发布前评估与签核清单 | [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md)（§0/§4/§5/§6） |
| v2.1.0 发布签核（本地门禁+豁免，非外部签核） | [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md)（§3/§4/§5） |
| 生产前灰度/长稳本地验证与外部缺口 | [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md)（§1/§2/§3.1/§3.4/§3.5/§3.7/§3.8/§4/§6.1） |
| 历史 50k 10 分钟 soak r3（提交 `019f8e5`） | [`../performance/writer_pool_soak_50k_r3_2026-12-27.md`](../performance/writer_pool_soak_50k_r3_2026-12-27.md) |
| 历史 30 分钟 soak 失败（OOM）记录 | [`../performance/writer_pool_soak_50k_2026-12-27.md`](../performance/writer_pool_soak_50k_2026-12-27.md) |
| 50k 容量上限评估 | [`../performance/performance_config_50k_upper_bound_2026-12-27.md`](../performance/performance_config_50k_upper_bound_2026-12-27.md) |
| 独立进程观测与容量估算 | [`../performance/independent_process_observation_2026-12-27.md`](../performance/independent_process_observation_2026-12-27.md) |
| P1-2 目标评审与 N100 基线重设（旧 20ms/100ms 已撤销） | [`../performance/p1_2_target_review_2026-12-27.md`](../performance/p1_2_target_review_2026-12-27.md)、[`../performance/slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §4 |
| 残余/阻塞与版本声明更新 | [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`../../CHANGELOG.md`](../../CHANGELOG.md) |
| 文档总索引 | [`../README.md`](../README.md) |
| PRF-2 默认化决策表（无默认翻转获批） | [`../performance/prf2_defaultization_decision_2026-12-31.md`](../performance/prf2_defaultization_decision_2026-12-31.md) |
| PRF-6c 独立签核模板（状态：待外部签核/未完成） | [`../performance/prf6c_signoff_template_2026-12-31.md`](../performance/prf6c_signoff_template_2026-12-31.md) |

> 本声明为 2026-12-29 仓库内边界记录；所有相对链接以 `docs/design/` 为基准书写，不构成批准、正式签核或外部验证结论。
