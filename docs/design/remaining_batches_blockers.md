# 剩余批次执行阻塞与残余记录

> **当前快照（2026-12-27 后续，基于 `18d3db2` 与后续文档提交）**：Round 2 的 B16–B23 已全部实现收尾并提交推送；V2-1/2/3/4/5/6/7/8/10/11/12/13 按 `v2_breaking_changes.md` 落地（其中 V2-5/V2-6 默认已切换，V2-7/V2-11/V2-13 保持 opt-in）；SpaceManager 单一数据源、字段/锁私有化、ServerMutex 拆锁、日志采样/限流、Prometheus 直方图、Pool 锁采样、OutboxQueue 单一 owner、Phase 2b 生命周期/Stop 状态等已完成；NOTICE 定稿、lockgraph `-check` OK（80 节点 / 42 边 / 143 未解析）、`releasecheck` OK。2026-12-27 实施：日志采样并发配额修复、`TestCov100RemainingRootEdges` 死锁修复、`connect` 脱敏安全解包、P1-2 广播观测/opt-in 批处理、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和）、P1-1 security-scale 10k 自动验证与 `loadtest -dial-rate` + 服务端 `max_concurrent_upgrades` 升级准入、P1-3 独立进程 loadtest 10k/20k/50k 复测与 connect 正常上下文（含可取消/超时/signal）每连接 goroutine 3→2（AfterFunc）、性能配置 50k 上限评估（100→50,000 通过）、P2-1 nightly smoke 门禁、P2-2 本地评估；P1-2 热路径优化（space 关闭成员快检、space_async 批次聚合/调度瘦身、client/outbox 发送入队优化）基准量化改善（默认保持 batchSize=1）。**仍待办/未闭环**：P1-2 新口径目标评审已完成（`docs/performance/p1_2_target_review_2026-12-27.md`）：原目标 10k/20k p99≤20ms/≤100ms 未通过，拆分为 Server fanout SLO（架构待办 B-next）与端到端交付 SLO（独立 driver/目标硬件复核）；B-next writer 池 P0/P1/P2 已实现并完成 10k/20k 独立进程 A/B（`docs/performance/writer_pool_p2_measurement_2026-12-27.md`：硬门禁通过、goroutine 峰值减半、原 20ms/100ms 仍未通过，默认 opt-in 关闭；P3 50k（pool4）全档通过并复测 WriteErrors=0/WriteCloseErrors=0（pool8 10k/20k 已补测）与慢消费者矩阵 3/3 + 压力用例 2/2（已触发有界溢出/强制关闭）通过，关闭边界写错误已新增 `WriterPoolWriteCloseErrors` 分类，用户决策不做 30 分钟长稳（10m soak r3 通过），pool8 50k r2 通过，pool16 50k 与独立 driver 主机复核待后续）；迁移说明/回滚演练复核与正式评审；`ubuntu-latest` 正式 benchstat 基线（当前为 N100/旧 commit 来源，结构兼容但非正式基线）；生产长期 shadow；mTLS/SNI 部署侧长稳观测；正式 release signoff（缺 `docs/design/release_signoff_v2.0.0.md`）；`CHANGELOG.md` 版本/日期已定稿为 v2.0.0（2026-12-24），发布标签 `v2.0.0` 已准备（**2026-12-28 修正**：`go.mod` 已为 Go 1.26.12，固定环境基线文件现为 `testdata/bench/1.26.12-linux-amd64-wsx.txt`，仍为 N100 本地 provenance；发布签核记录已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md)，不再“缺 `release_signoff_v2.0.0.md`”；正式独立评审仍待办；详见下方 2026-12-28 更新块）。范围外四项保持不变。

> **2026-12-28 本地复核更新（追加，不覆盖上方历史快照）**：当前提交 `508eafd`。本地生产前灰度/长稳验证：shadow ramp **PASS**、TLS 静态 + 证书热重载（16 次轮换）**PASS**、迁移/回滚 §3 复跑 **PASS**、历史 50k 10 分钟 soak r3 **PASS**；当前 `508eafd` 上的 50k 10 分钟 soak **PASS**（修正 `-server-duration 780s` 重跑，证据见 `release_signoff_preprod_gray_soak_2026-12-28.md` §3.8）；CI `faultinject` 死锁与 `leak` 基线竞态已修复，远端 CI run `52328910217` 全部 9 个 job 通过（`b1eb529`/`3c8e200`）。仍待办/未闭环：生产长期 shadow、部署侧 mTLS/SNI 长稳观测、`ubuntu-latest` 固定环境正式 benchstat 基线（当前 `testdata/bench/1.26.12-linux-amd64-wsx.txt` 仍为 N100 本地 provenance）、正式独立评审/签核（`release_signoff_v2.1.0.md` 仅记录本地门禁与豁免，不伪造外部签核）。逐项记录见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) 与 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) §5。

本文记录 Round 2（B16–B23）收尾后的真实残余/未决项、范围外项与后续入口。当前基线 commit `35c88bc`（已提交并推送 origin/main）；B16–B23 实现与文档同步已通过全量测试、race/faultinject 关键门禁、gofmt/vet、`scripts/releasecheck` 与 lockgraph `-check`（80 节点 / 42 边 / 143 未解析）。后续执行规划见 [`remaining_batches_execution_plan_round2.md`](remaining_batches_execution_plan_round2.md)。

## 当前残余 / 未决项

| 批次 | 项 | 状态 | 原因与后续 |
|---|---|---|---|
| 范围外 | 服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单 | 未实现（保持范围外） | 属业务/部署/网关边界，见 [`scope_boundaries.md`](scope_boundaries.md)；不在 B16–B23 或默认化范围。 |
| B23 / 发布流程 | 生产长期 shadow 观测、固定环境 `ubuntu-latest -count=6`/`benchstat -alpha 0.05`、正式 release signoff | 待发布流程（非代码未实施） | 本地固定环境 `-count=5` 基准、5 组 CPU/内存 pprof 与 shadow 重复观测已归档（`testdata/bench/b22-final-2026-12-24-linux-amd64-go1.27.5-n100.txt`、`b19b-shadow-2026-12-24-linux-amd64-go1.27.5-n100.txt`、`profiles/MANIFEST.txt`、`p6_profiling.md` §10）；发布前仍缺 `ubuntu-latest`+`go.mod` Go 版本门禁基线、生产长期 shadow/观测、正式评审签核；`CHANGELOG.md` 已定稿为 v2.0.0（2026-12-24）并准备发布标签 `v2.0.0`。 |
| B21 / V2-11 / 发布流程 | mTLS/SNI 部署侧长稳观测 | 扩展矩阵已覆盖；部署侧长稳观测留发布流程 | `tls_mtls_sni_test.go` 已覆盖 SNI 多证书/`GetCertificate`/mTLS 真实握手/`RequireTLS`+可信代理/Reload 冲突/过期与错误证书/并发 `Start`，`tls_server.go` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`；部署侧观测留发布流程，不再列为代码未项。 |
| F9 / 待办 | `Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估已评估保持现状；专项 profile/FramePool GC profile 本地补证已完成（待评审确认）；迁移说明/回滚演练/正式评审 | 已评估（无需代码）/ 发布流程待办 | 评估见 [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md)：`Server.Task` 保持惰性单池、暂不接 `ShardedPool`；`LegacySelfCallDetection` 为 Deprecated 无行为字段、无需开/关 bench。专项 profile 本地证据见 `profiles/MANIFEST.txt` 2026-12-27 段（本地短采样非 CI 基线）；剩余迁移/回滚复核与正式评审见该文档 §6 签核清单，并与固定环境 benchstat、生产 shadow 一并推进。 |
| 2026-12-27 优化批次 | P1-1/P1-2/P1-3/P2-1/P2-2 本地可落地项 | 已实施（见 `next_optimization_plan_2026-12-24.md` §8 与 `CHANGELOG.md` Unreleased） | P1-1 security-scale 10k 自动验证实测通过 + `loadtest -dial-rate` + 服务端 `max_concurrent_upgrades`（默认 0 不限，超限 503+Retry-After）准入；P1-2 广播阶段观测 + `SetSpaceBroadcastBatchSize` opt-in 批处理 + Prometheus opt-in 导出 + `broadcast_batch` 基准（无稳定收益，默认保持 batchSize=1）+ 热路径优化（space/space_async/client 基准量化改善）；P1-3 `scripts/loadtest -role all\|server\|client` 独立进程观测 + 容量文档 + connect 正常上下文（含可取消/超时/signal）每连接 goroutine 3→2（AfterFunc）；P2-1 nightly loadtest smoke 门禁；P2-2 发布就绪评估；日志采样并发配额与 `TestCov100RemainingRootEdges` 死锁已修；专项 profile 本地补证完成（`profiles/MANIFEST.txt` 2026-12-27 段）。**仍待**：P1-2 架构级发送/唤醒模型改造（目标评审已完成并拆分 SLO）、`ubuntu-latest` 正式 benchstat 基线、生产长期 shadow、mTLS/SNI 部署侧长稳与正式签核。独立进程 10k/20k 复测已完成（性能 100→20,000、安全 100→10,000；server-only/driver-only 证据见 `testdata/bench/independent-ramp-{performance,security}-2026-12-27-*` 与 `docs/performance/independent_process_observation_2026-12-27.md` §4.3），阶段完整率 100%、0 错误；性能配置 50k 上限评估已完成（100→50,000 全部通过，结果见 `docs/performance/performance_config_50k_upper_bound_2026-12-27.md` 与 `testdata/bench/independent-ramp-performance-50k-2026-12-27-*`，生产长稳/延迟 SLA 仍需目标环境复核）。 |
| B23 / P8-3 | `NOTICE` 归档说明 | 已定稿（非阻塞） | `internal/pkg/pool`/`internal/pkg/idgen` 经核实无公开上游提交可追溯，按本地项目代码处理；上游来源无法核实，不再声称特定上游提交/tag/checksum；保留 MIT/版权文本与归档说明（待后续审计补充），不阻塞主线发布。 |

## 已完成项映射（B16–B23）

| 批次 | 状态 | 说明 |
|---|---|---|
| B16 | 已完成 | B16a（OutboxQueue 单一 owner/测试 helper 全量迁移/Phase 2b Lifecycle/StopState/StopProgress/Metrics/callbackcontrol 根包接入）、B16b（registry 根包接入）、B16c（lockgraph 工具与 CI、broadcaststate.Hub/clientstate.ConnState/Identity/serverstate.Metrics owner 抽取、字段/锁私有化与集中 helper）；`ServerMutex` 已真正拆锁为 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容），锁序与 `server_lock_split_test.go` 测试完成；lockgraph 基线 80 节点 / 42 边 / 143 未解析。 |
| B17 | 已完成 | B17a 多代任务池租约/旧池恰好一次释放/`TaskContextPool`；B17b 回调控制默认关闭 opt-in 根包接入、`ServerStats.Callback*`、`OnHandshake` 超时/拒绝中止升级（504/503）。 |
| B18 | 已完成 | B18a connect 重连 clock；B18b connect/root 日志采样与 trace 属性（默认关闭零包装）；B18c `internal/lograte`（根包/connect 限频迁移）+ `prometheus.Histogram`（独立 opt-in 包，未自动注册/不改导出文本）。 |
| B19 | 已完成 | B19a 分片/Map/Pool 基准；B19b Pool 锁采样 opt-in、shadow 观测与记录（`b19b-shadow-*` 证据）；B19c TLS 热更新评估与 B21c 实现；shadow 预检短路保持未启用。 |
| B20 | 已完成 | S0 访问器/快照；S1 shadow 适配；S2 SpaceManager 单一数据源（移除双写/包级 `spaceRelationMu`/`relMu`）、live Map 收紧、`SetClients/SetSpaces` no-op、字段/锁私有化、connect `ClientConnect` 私有化与 `SetOn*`/访问器；`SpaceManagerMode` 默认 `manager`。 |
| B21 | 已完成 | B21a 协议 v2 codec/根包+connect 接入/`auto` 首帧嗅探/混用拒绝/广播分组/心跳缓存/Legacy 类型 7 开关/V2-7 `unauth_control_frame_policy`（默认 reject + `allow_ping_pong` 错误码 1045）；B21b 根包 gin/Kratos 公开类型与依赖移除（核心 deps clean，gin 保留 `adapters/gin`）、RemoteAddr 规范化/`EndpointForRequest`、旧 Pool API/运行期 `SetTask` 移除；B21c TLS 热更新与 mTLS/SNI 扩展矩阵/深拷贝修复。**V2-5/V2-6 默认已切换**：根包/connect `ApplyDefaults` 将 `ProtocolVersion=""`→`"auto"`（服务端 auto 首帧嗅探 v1/v2、出站先发先锁 v2；connect 默认优先 v2/心跳 v2）、`MalformedFramePolicy=""`→`"strict"`（首帧/首个畸形断开）；显式 `"v1"`（保留 v1 黄金帧/`0x5753`）与 `"default"`/`"lenient"` 回退保留；`MapLegacyType7ToSYS` 默认 false 仅 v1 生效；默认 v2 与 v1 旧客户端↔auto server 端到端测试完成。严格 `wss` 仍范围外。 |
| B22 | 已完成 | 证据矩阵、B19a/B22 本地基准、Map.Range 回滚演练、固定环境 `-count=5` 基准/5 组 pprof/shadow 重复观测（`b22-final-*`、`profiles/MANIFEST.txt`）、`Map.Range` 内部缓冲优化默认启用（可回滚）、逐项评审结论：V2-5/V2-6 默认已切换，其余 opt-in 保持关闭。 |
| B23 | 已完成 | NOTICE 最终定稿（本地项目代码+归档说明）、P8-1 错误常量治理、P8-2 非根包测试治理、CI fetch-depth/diff 检查/lockgraph/releasecheck/release.yml/faultinject-stress；CHANGELOG/v2 兼容矩阵/README 门禁与索引/锁图基线（80 节点 / 42 边 / 143 未解析）同步。 |

## 评审结论（非残余）

- B22 结论：V2-5/V2-6 默认已按 B21 v2 主线目标切换；其余 opt-in 能力保持默认关闭（`LegacySelfCallDetection`、`ExtendedMetrics`、`LockSampleEnabled`、`SharedPayloadSingleCharge`、`SpaceBroadcastAsyncEnabled`、Stop async/自适应并发、connect `SendQueue`、`CallbackControlEnabled`、`LogSampleEnabled`、`HeartbeatScanMode=legacy`、`server_clients_shards=0`、所有权发送/`FramePool`、Map/Pool 分片等，均为证据/评审结论）；`Map.Range` 内部优化默认启用。
- `LegacySelfCallDetection` 保留为兼容字段且默认 `false`（旧 Pool API 与 GID 检测已于 B21b 移除，字段无行为影响）。
- §5 范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）未实现。
- B20/B21 已落地的 API/行为破坏性变更统一登记在 [`v2_breaking_changes.md`](v2_breaking_changes.md)；默认与回滚方式以该文件与 [`defaultization_evidence.md`](defaultization_evidence.md) 为准。

## 2026-12-28 追加状态（本地复核）

> 追加记录，不覆盖上方 2026-12-27 历史快照；逐项原始记录见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) 与 `testdata/bench/preprod-*2026-12-28*`。

| 项 | 状态 | 依据 / 说明 |
|---|---|---|
| 当前基线 / bench 基线文件 | `go.mod` Go 1.26.12；`testdata/bench/1.26.12-linux-amd64-wsx.txt`（N100 本地 provenance） | 结构兼容；`ubuntu-latest` 正式基线仍待办（历史 `1.25.0-linux-amd64-410ee6f.txt` 保留） |
| 本地 shadow ramp | **PASS** | `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-*`；生产长期 shadow 仍待办 |
| TLS 静态 + 热重载本地 soak | **PASS** | `testdata/bench/preprod-security-tls-static-*-2026-12-28-*`、`preprod-tls-reload-*-2026-12-28.txt`（16 次证书轮换；`server-duration` 口径问题非库缺陷）；部署侧 mTLS/SNI 长稳仍待办 |
| 迁移/回滚 §3 复跑（基线 `508eafd`） | **PASS** | 详见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) |
| 历史 50k 10 分钟 soak r3 | **PASS** | `docs/performance/writer_pool_soak_50k_r3_2026-12-27.md` |
| 当前 `508eafd` 50k 10 分钟 soak | **PASS** | 50,000 连接、echo/广播 100%、错误 0、清理完成；首轮因服务端提前到期无效；证据见 `release_signoff_preprod_gray_soak_2026-12-28.md` §3.8 |
| CI `faultinject`/`leak` 修复与远端 CI | **PASS**：run `52328910217` 9/9 job 通过 | 测试竞态/顺序修复（`callback_control_test.go`、`internal/pkg/pool/lock_sample_test.go`、`connect/connection_goroutines_test.go`，生产代码未改） |
| 发布签核记录 | 已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) | 记录 v2.1.0 本地门禁与残余/豁免；历史“缺 `release_signoff_v2.0.0.md`”已过期 |
| 生产长期 shadow / 部署侧 mTLS/SNI 长稳 / `ubuntu-latest` 正式基线 / 正式独立评审 | **仍待办** | 不构成生产签核或独立评审通过 |
