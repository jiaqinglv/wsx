# v2 发布前本地可落地评估与签核清单（2026-12-27）

> **2027-01-01 工作树后续实施备注（未提交；不伪造外部签核）**：PF-01/02/03/04/05/07/08/09/10/11/12 本轮实施与默认化已落地，后续补齐 PF-02 完整 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布）、connect 新 opt-in 模式（`AuthGateMode`/`WriteBatchMode` 仅 `single_frame` 拒绝 `framed_batch`/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor`）与 RCU 冲突修复、根包 `write_engine.go` P2（`writer_pool_enabled` 默认仍 false）、Round6 A1–A7、PRF-6c 模板 §4.6 生产/预发长期 shadow 与灰度清单；lockgraph 119/103/197（107/59/158 等为历史）。仍保留：FramePool 默认自动接入/默认 DecodeFrame view、P4 旧路径删除未执行、connect 默认 legacy/同步、各 opt-in 开关关闭/默认 Prometheus 扩展导出不变；外部生产 shadow/灰度/独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/正式独立评审签字 NOT EXECUTED；本地验证声明原始日志未归档。

> 范围：对应 `docs/performance/next_optimization_plan_2026-12-24.md` P2-2 与 `remaining_batches_blockers.md` 中可本地核实的评估/收尾项；本文只给出结论、依据（file:line）、后续命令与签核清单，不修改 README/CHANGELOG/中央状态文档。代码基线：`18d3db2`（原始评估记录基于 `03567a3`，后续已同步中央文档与 `example/README.md` 状态块；本文件保留评估结论与待办，不构成正式签核）。
> 判定口径：区分「需要代码改」「仅文档约束」「发布流程待办」，并标明对默认路径/代码合并与正式发布签核的阻塞性；不伪造基准/观测数值，缺失项一律标待办。
>
> **2026-12-29 缺口自动化进展**：慢消费者矩阵 16/16 PASS、pool16 50k 容量 PASS、SLO 内部基线定案、监控清单、mTLS/SNI harness 本地 soak PASS、Map.Range 代码级回滚演练、profile/lockgraph 仓库内评审与证据边界声明已落地（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md) 2026-12-29 块与 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) 顶部更新）；生产长期 shadow、部署侧 mTLS/SNI 长稳（本轮已补本地 reload harness）、正式独立评审与生产灰度仍为外部项；`ubuntu-latest` 基线已由 `bench-baseline.yml` 真实生成（run `52446986163`）并替换 `1.27.5` 本地 provenance，Nightly push 复核 run `52459486644` **success**（该项已关闭）。
>
> **2026-12-29 更新**：仓库 Go 版本声明统一为 **Go 1.27.5**（`go.mod` 为 `go 1.27.5`，固定环境结构兼容基线为 `testdata/bench/1.27.5-linux-amd64-wsx.txt`；历史 `testdata/bench/1.26.12-linux-amd64-wsx.txt` 与 `1.25.0-linux-amd64-410ee6f.txt` 保留作历史证据；`ubuntu-latest` 正式基线在该块记录时仍待办，**2026-12-29 后续已关闭**：`bench-baseline.yml` run `52446986163` 真实生成并替换 `testdata/bench/1.27.5-linux-amd64-wsx.txt`（sha256 `82b45bff...`），Nightly push 复核 run `52459486644` **success**，见 [`ubuntu_baseline_generation_2026-12-29.md`](ubuntu_baseline_generation_2026-12-29.md)）。
>
> **2026-12-28 本地复核更新（追加，不覆盖下方历史记录）**：当时 `go.mod` 为 Go 1.26.12，固定环境结构兼容基线为 `testdata/bench/1.26.12-linux-amd64-wsx.txt`（N100 本地 provenance，非 `ubuntu-latest` 正式基线；历史 `testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 保留作历史证据；`ubuntu-latest` 正式基线仍待办）。历史“缺 `docs/design/release_signoff_v2.0.0.md`”表述已过期：已有发布签核记录 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md)（v2.1.0 版本记录/发布签核记录已如实记录本地门禁、残余/豁免，不伪造外部签核；实际无 v2.0.0/v2.1.0 正式 tag，仅 gatecheck tags 与 v2.2.0/v2.2.1；正式独立评审仍待办）。本地生产前灰度/长稳验证：shadow ramp **PASS**、TLS 静态与证书热重载（16 次轮换）**PASS**、迁移/回滚 §3 复跑 **PASS**、历史 50k 10 分钟 soak r3 **PASS**；当前提交 `508eafd` 上的 50k 10 分钟 soak **PASS**（修正 `-server-duration 780s` 重跑，证据见 §3.8）；CI `faultinject` 死锁与 `leak` 基线竞态已修复，远端 CI run `52328910217` 全部 9 个 job 通过（`b1eb529`/`3c8e200`）。仍待办：生产长期 shadow、部署侧 mTLS/SNI 长稳观测、`ubuntu-latest` 正式基线、正式独立评审/签核。（**2026-12-29 后续**：`ubuntu-latest` 正式基线已由 run `52446986163` 生成、Nightly run `52459486644` success 而关闭；其余外部项仍待办。）逐项原始记录见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) 与 `testdata/bench/preprod-*2026-12-28*` 证据文件。

## 0. 结论总览

| 项目 | 结论 | 类别 | 当前状态 / 阻塞性 |
|---|---|---|---|
| `Server.Task` 接入评估 | 保持现状：任务池仅为惰性用户 API 池，内部热路径未接入且无性能证据需接入；**不接 `ShardedPool`** | 仅评估/文档约束 | 无需代码改；不阻塞发布 |
| `LegacySelfCallDetection` 开关评估 | 字段已 Deprecated 且无任何行为分支；`true` 为 no-op；guarded API 始终保护；保留字段到下一个主版本 | 仅文档约束 | 无需代码改；不阻塞发布 |
| `redactedError.Unwrap` 风险复核 | 确认存在 `errors.Unwrap` 泄露原始错误链风险；已实施最小修复（脱敏代理 + `Is`/`As` 转发）并补测试 | 代码已改（小改动） | `connect/safe.go` + 测试；不阻塞发布 |
| lockgraph `unresolved` 复核 | `-check` 通过：100 节点 / 56 边 / 157 未解析；均为跨函数/接口方法/泛型/回调保守标记，基线门禁会拦截未登记/过期项 | 仅文档约束 | 无代码改动；不阻塞发布（`example/README.md` 当时同步为历史值 143；当前基线为 119 节点 / 103 边 / 197 未解析（100/56/157 为历史），HEAD `e24faca`） |
| 固定环境 benchstat 基线兼容性 | `1.25.0-linux-amd64-410ee6f.txt` 包含 nightly 期望的全部 5 个基准名且每行含 `allocs/op`，结构/格式兼容，无缺项；但来源为 N100 + `410ee6f (+working tree)`，非真正 `ubuntu-latest` 基线。**2026-12-29 更新**：`go.mod` 已统一为 Go 1.27.5，当前基线文件为 `testdata/bench/1.27.5-linux-amd64-wsx.txt`（历史时点为 go.mod toolchain 本地生成、CPU `Intel(R) N100`，属 N100 本地 provenance；当前文件已替换为 ubuntu-latest/Xeon 基线，sha256 `82b45bff...`）。**2026-12-29 后续**：`ubuntu-latest` 正式基线已由 `bench-baseline.yml` run `52446986163` 真实生成（sha256 `82b45bff...`）并替换，Nightly run `52459486644` success（该项已关闭，见 [`ubuntu_baseline_generation_2026-12-29.md`](ubuntu_baseline_generation_2026-12-29.md)） | 证据/发布流程 | 结构不阻塞 nightly 门禁；`ubuntu-latest` 正式基线已关闭（历史 N100 provenance 保留） |
| 生产长期 shadow | 仅本地测试/短压测证据；无生产长期数据。**2026-12-28 更新**：本地 shadow ramp **PASS**（`testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-*`），生产长期 shadow 仍待办 | 发布流程待办 | 阻塞正式 release signoff（不阻塞代码/opt-in 保持关闭）；生产长期 shadow 仍未完成 |
| mTLS/SNI 部署侧长稳观测 | 扩展矩阵与深拷贝修复已完成；无部署侧长稳数据。**2026-12-28 更新**：本地 TLS static + reload soak **PASS**（16 次证书轮换，`testdata/bench/preprod-security-tls-static-*-2026-12-28-*`、`preprod-tls-reload-*-2026-12-28.txt`），部署侧 mTLS/SNI 长稳观测仍待办。**2026-12-29 后续**：`scripts/loadtest` 已支持 mTLS/SNI flags，本地 harness soak 与证书轮换 soak **PASS**（3/3 轮换生效，见 [`mtls_sni_reload_soak_2026-12-29.md`](../performance/mtls_sni_reload_soak_2026-12-29.md)）；**部署侧 mTLS/SNI 长稳仍待外部完成** | 发布流程待办 | 阻塞部署侧 signoff/正式发布中的 TLS 生产验证（不阻塞代码） |
| 专项 profile / FramePool GC profile | 本地专项 profile 已补齐（2026-12-27）：FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和基准与 profile 见 `testdata/bench/profiles/MANIFEST.txt` 2026-12-27 段及对应 `*-2026-12-27.txt`；均为本地短采样非 CI 固定门禁基线 | 发布流程/评审确认 | 非阻塞默认路径发布（相关能力保持 opt-in）；建议签核前评审确认或按签核单记录豁免 |
| 迁移说明/回滚演练/正式评审/签核 | 迁移与回滚文档、组合回滚演练已存在；2026-12-28 已在基线 `508eafd` 复跑回滚 §3 可执行命令 **PASS**（旧实现代码回退演练按只读约束未执行，**2026-12-29 已在临时 worktree 完成 `Map.Range` 旧实现代码级演练并恢复**，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5）；**已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 发布签核记录**（历史“缺 `release_signoff_v2.0.0.md`”表述已过期，已有 v2.1.0 发布签核记录；实际无 v2.0.0/v2.1.0 正式 tag）；正式独立评审签核仍待办 | 发布流程待办 | 正式独立评审/外部项阻塞正式生产签核（历史 v2.0.0 标签门禁表述保留）；标签推送/外部签核由发布执行者操作 |

## 1. `Server.Task` 接入评估

**结论**：`Server.Task` 已不是公开字段，而是私有惰性任务池 `task *pool.Pool` + `GetTask/SetTaskChecked/SubmitTask/RunTask` 辅助 API；服务端内部读循环、回调、心跳、异步广播均走各自 goroutine/队列，**没有内部调用点使用 `ws.task`**，因此当前不存在必须接入 `ShardedPool` 的热点，**本轮不需要也不建议接入**。

**依据**：
- 私有字段与代际租约：`server.go:163-172`（`task/taskMu/taskExplicit/taskLease/taskLeases/taskLeaseByPool/taskGen/taskFrozen`），`server.go:442-663`（`peekTask/GetTask/ensureTaskPool/installTaskLeaseLocked/SetTaskChecked/SubmitTask/RunTask/snapshotTaskPool`）。
- 惰性创建与配置映射：`server.go:490`、`server.go:3221-3232`（`poolOptionsFromConfig` 仅映射 `GoRoutineSize/GoRoutineBlockSize/Logger`，无分片配置）、`server.go:3368`（不在启动时急切创建）。
- Stop 冻结/等待/释放：`server.go:2663-2768`（`freezeTaskLeases/releaseTaskLeases/releaseTask/releaseTaskWithTask`）、`server.go:2999-3070`（`Stop` 自调用识别与冻结切点）。
- 分片池明确不替换默认池：`internal/pkg/pool/sharded.go:55-57`（注释“不替换 Server.Task 默认池”）；`NewShardedPool` 为独立 opt-in 类型（`internal/pkg/pool/sharded.go:93-96`）。
- 全仓生产代码检索：`ws.task`/`peekTask`/`SubmitTask`/`RunTask` 仅在 `server.go` 的任务池管理与 `Stop` 自调用检测中出现，无内部业务路径调用；测试覆盖见 `task_submit_test.go:41-689`、`lazy_task_pool_test.go:17-616`。

**为什么暂不接 `ShardedPool`**：
1. `GetTask()` 返回 `*pool.Pool`，若改为分片池需改公开返回类型或新增接口，属于 v2 后的 API 变更；
2. 需配套新增配置项、Stop 多分片释放/租约语义、自调用 `TaskContextPool` 识别与 lockgraph 基线更新；
3. 当前池仅由外部调用方通过 `SubmitTask/RunTask/GetTask` 使用，无生产热点 profile 证明分片收益（`p6_profiling.md` §10 仅证明分片池自身均匀 submit 收益，倾斜负载与 Stats 成本上升）；
4. 若未来确有外部高频提交需求，建议以独立 opt-in 配置（例如 `Server` 侧新开关）和内部适配层实现，不改变现有 `GetTask() *pool.Pool` 契约，并先补目标调用点 profile/benchstat。

**建议命令**（本轮核实/回归）：
```bash
go test -count=1 -run 'TestServerTask|TestServerSetTask|TestServerSubmitRunTask|TestLazyTaskPool' .
```
**阻塞性**：不阻塞；无需代码改动。若集成阶段需要，可把“保持单 Pool、暂不接入分片”写入 README/P2-2 状态说明。

## 2. `LegacySelfCallDetection` 开关评估

**结论**：`Options.LegacySelfCallDetection` 仅为源码兼容保留的 Deprecated 字段，默认 `false`，设为 `true` 不改任何行为（旧 Pool API 与 GID 自调用检测已在 B21b 移除）；自调用保护由始终生效的 guarded/checked API 提供。**不需要新增/删除开关，也不需要开/关 benchstat**（字段不存在运行时分支，开/关对比无性能意义）；保留到下一个主版本再评估移除。

**依据**：
- 字段定义/废弃说明：`internal/pkg/pool/pool.go:78-83`。
- 契约测试：`defaultization_contract_test.go:104-107`（默认必须 false）；`internal/pkg/pool/selfcall_gid_test.go:25-109`（`TestLegacySelfCallDetectionDefaultDisabled`、`TestLegacySelfCallDetectionTrueIsNoOpAndGuardedStillBlocks` 断言 true 为 no-op 且 guarded API 仍返回 `ErrReleaseFromTask`/`ErrTuneFromTask`）。
- 其余引用仅测试/文档：`internal/pkg/pool/extended_metrics_test.go:105,549,744`（构造选项覆盖）、`README.md:1125,1130`、`example/README.md:77`。
- 历史计划中“开/关 bench+pprof”缺口针对旧 GID 检测实现；当前代码已无该检测路径，故该缺口在 v2 已不适用，p6/defaultization 文档需在集成阶段同步表述。

**建议命令**：
```bash
go test -count=1 -run 'TestLegacySelfCallDetection' ./internal/pkg/pool
go test -count=1 -run 'TestDefaultizationContract' .
```
**阻塞性**：不阻塞；无需代码改动。集成阶段把 `defaultization_evidence.md` 中“缺固定环境开/关 benchstat与 profile”的旧描述改为“已废弃无行为字段，无需性能对比”。

## 3. `connect.redactedError.Unwrap` 复核与最小修复

**结论**：确认存在明确风险——修复前 `redactedError.Unwrap()` 直接返回原始 `err`，调用方一旦执行 `errors.Unwrap(err)` 或格式化解包结果/通过 `errors.As` 取出底层具体错误并打印，就可能绕过 URL/token/Authorization 脱敏。**已在 `connect/safe.go` 实施最小修复**：
- `redactedError` 保留 `Error()` 与 `Format()` 脱敏，并新增 `Is()` 直接对底层链做 `errors.Is` 匹配；
- `Unwrap()` 改为返回脱敏代理 `redactedCause{msg, err}`（`Error/Format` 只输出脱敏文本，`Is`/`As` 转发分类匹配），且代理**不实现 `Unwrap`**，标准库无法继续解包出原始链；
- `errors.Is`/`errors.As` 分类兼容保留；`errors.As` 到具体底层类型时仍会把原值写入 target（Go 标准库语义），调用方不应把该 target 的原始文本直接写入日志——这是文档约束/残余风险，不是本次可无破坏消除的问题。

**依据与改动**：
- 修复前风险代码/注释：原 `connect/safe.go:120-152`（`Unwrap` 返回 `e.err`）；F6 报告 `docs/design/design_issues_report_round5.md:125`、修复计划 `docs/design/design_issues_fix_plan_round5.md:153`。
- 修复后：`connect/safe.go:121-185`（`redactedError` + `redactedCause`）；`redactError` 保持原逻辑 `connect/safe.go:186-196`。
- 测试：新增 `connect/redact_unwrap_test.go:16-84`（脱敏文本/所有 fmt 动词、单层/多层 `errors.Unwrap` 防护、`errors.Is`/`errors.As` 分类保留、proxy 不可继续解包）；更新 `connect/lifecycle_round3_test.go:479-490` 的 unwrap 断言为安全代理断言。
- 兼容性：`errors.Is`/`errors.As` 语义保持；`errors.Unwrap(redactedError)` 返回值的身份由原始 cause 变为脱敏代理（原内部测试依赖 `Unwrap()==cause`，已同步调整），外层 `Error()`/`Format()` 与 `redactError` 未变化；上游 README `README.md:856` 与 `CHANGELOG.md`（Unreleased）需在集成阶段补充“安全解包代理/不要记录 errors.As 返回的具体底层错误文本”说明。

**建议命令**：
```bash
go test -count=1 -run 'TestRedactedError|TestF6RedactedError|TestF6RedactionExtendedPatterns|TestConnectErrorIsolationReentrantAndPanics|TestReconnectRedactionAndErrors' ./connect
go test -count=1 ./connect
```
**阻塞性**：已修复并通过测试；不阻塞。

## 4. lockgraph `unresolved` 复核

**结论**：`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` 通过（历史执行记录）：100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197）。`unresolved` 是扫描器对跨函数调用、接口/泛型/回调方法、`hooks`/`handler`/`fn` 等无法静态求锁摘要的保守标记，**不是新增锁或违规**，也不能声称 0 未解析；基线把未解析项纳入检查，任何新增/消失的未解析都会使 `-check` 失败触发人工复核。

**依据**：
- 基线分类统计（`docs/design/lock_graph.json`；**历史基线执行记录**，当前基线为 119 节点 / 103 边 / 197 未解析（100/56/157 为历史），HEAD `e24faca`；以下 143 项构成为当时记录，不伪造当前分解）：143 项 = 54 项 `unknown lock summary`（主要 `Map.Get/Len/Range/Del/Set`、`BroadcastTask.addOutcomeLocked`、`WSConfig.Validate` 等）+ 52 项 `unknown receiver type for method ...`（接口/非本地 receiver 如 `Clock.Now`、`ReleaseContext`、`Enqueue` 等）+ 36 项 `unknown callee ...`（`fail`/`addErr`/`unlock`/`hook`/`handler`/`fn` 等回调或辅助函数）+ 1 项 `unknown lock identifier heldSpaceMu`；按文件主要集中 `server.go:49`、`space_async.go:33`、`client.go:22`、`internal/broadcaststate/hub.go:8`。
- 检查语义：`internal/lockgraph/check.go:277-295`（未登记 `unregistered_unresolved` 与过期 `stale_unresolved` 均报错）；扫描原因生成 `internal/lockgraph/scan.go`；CLI 生成/校验用法 `scripts/lockgraph/main.go:1-18`。
- 处理说明：涉及新锁/跨函数调用路径的优化批次必须运行 `-check`；如确有合法新增，运行 `go run scripts/lockgraph/main.go -baseline docs/design/lock_graph.json` 刷新基线并**人工 diff 复核**节点/边/未解析差异；豁免只能写 `exemptions` 且必须带 `reason`，不得通过批量豁免绕过复核。
- 文档一致性：`example/README.md` 状态块当时同步为 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197），各状态文档保持一致。

**建议命令**：
```bash
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
```
**阻塞性**：检查已通过；不阻塞。无需代码改动。

## 5. 固定环境 benchstat 基线兼容性

**检查对象**：`testdata/bench/1.25.0-linux-amd64-410ee6f.txt`；`nightly.yml` 期望基准名与文件名规则见 `.github/workflows/nightly.yml:61-82`，期望列表：`BenchmarkCheckHeartbeat10000 BenchmarkSpaceSendAll100 BenchmarkMapRangeInto1000 BenchmarkClientConnectSendData BenchmarkPoolSubmit`。

> **2026-12-29 更新（当前基线与 provenance）**：`go.mod` 当前为 `go 1.27.5`，对应结构兼容基线文件为 `testdata/bench/1.27.5-linux-amd64-wsx.txt`（历史记录：当时文件头标注以 go.mod toolchain 生成、`cpu: Intel(R) N100`，属 N100 本地 provenance；当前文件已由 ubuntu-latest/Xeon 基线替换，sha256 `82b45bff...`）；历史 `1.26.12-linux-amd64-wsx.txt`、`1.25.0-linux-amd64-410ee6f.txt` 保留作历史证据。该块记录时 `ubuntu-latest` + 干净发布 commit 的正式基线仍待办，不得伪造；**2026-12-29 后续已关闭**：`bench-baseline.yml` run `52446986163` 真实生成并替换该基线文件（sha256 `82b45bff...`），Nightly run `52459486644` success，见 [`ubuntu_baseline_generation_2026-12-29.md`](ubuntu_baseline_generation_2026-12-29.md)。

**结论**：**结构/格式兼容，无缺项**：
- 5 个期望基准名全部存在，均为 6 次采样（`-count=6` 格式）；
- 每一条 `Benchmark...` 行均包含 `ns/op B/op allocs/op`，`allocs/op` 为行尾数值字段，满足 nightly awk（`nightly.yml:82-125`）对每条基准行必须有 `allocs/op` 的校验；
- 基线各期望项 allocs 值：`BenchmarkCheckHeartbeat10000` 0（`1.25.0-...txt:6-11`）、`BenchmarkSpaceSendAll100` 1（`:18-23`）、`BenchmarkMapRangeInto1000` 0（`:12-17`）、`BenchmarkClientConnectSendData` 7–8（最后一条 8，`:30-35`）、`BenchmarkPoolSubmit` 2（`:42-47`）；nightly awk 对基线按行覆盖取最后值（当前文件最后值均为对应最大值或相等），当前优化后实测值均不高于基线。
- 基线文件名中的 Go 版本与 `go.mod`（当前 `go 1.27.5`）一致，上传 runner `ubuntu-latest` 通过 `setup-go go-version-file: go.mod` 得到 `1.27.5` 可命中唯一基线文件 `testdata/bench/1.27.5-linux-amd64-wsx.txt`（`.github/workflows/nightly.yml:26-29,66-79`）；若本地自定义工具链 `go env GOVERSION` 带后缀（如 `go1.27.5-X:nodwarf5`），本地复跑 nightly 的 glob 可能找不到基线，这是预期（本地复跑需匹配 go.mod 版本字符串或临时指定基线）。
- 提交可达性：`git merge-base --is-ancestor 410ee6f HEAD` 通过（退出码 0），基线 commit 是 HEAD 祖先。
- **证据 provenance 限制（必须如实标注）**：文件头为 `# Go go1.25.0 linux/x86_64 commit 410ee6f (+working tree)`，第 4 行 `cpu: Intel(R) N100`（而非 `ubuntu-latest` 机器），且 commit 落后当前 HEAD；`nightly.yml` 以此文件做 `benchstat -alpha 0.05` 的 sec/op geomean 比较时，机器/工作区差异可能造成不可比的耗时 delta。**不得伪造新数值**；正式 release 签核前应由 CI（ubuntu-latest、同一 `go.mod` Go 版本、当前发布 commit、干净工作区）真实生成并替换/新增基线文件，同时保留当前文件作为历史证据或按流程更新。**当前状态（2026-12-29 后续）**：该历史 `1.25.0` 基线仅作历史证据；当前 `1.27.5-linux-amd64-wsx.txt` 已由 `bench-baseline.yml` run `52446986163` 在 ubuntu-latest 生成（cpu Xeon 8573C，sha256 `82b45bff...`），正式基线来源项已关闭。

**建议命令**（不伪造数值，仅校验/复现）：
```bash
# 结构核对（期望名与 allocs/op 行）
awk '/^Benchmark/ {name=$1; sub(/-[0-9]+$/, "", name); if ($0 !~ /allocs\/op/) {print "MISSING allocs/op:", $0; bad=1} seen[name]=1} END {for (n in seen) print n; exit bad}' testdata/bench/1.25.0-linux-amd64-410ee6f.txt
# 发布前在 ubuntu-latest 同 go.mod Go 版本干净工作区真实生成（示意；由 CI/发布执行者运行并提交，不伪造）
go env GOVERSION
GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^(BenchmarkCheckHeartbeat10000|BenchmarkSpaceSendAll100|BenchmarkMapRangeInto1000)$' -benchmem -benchtime=1s -count=6 . > /tmp/baseline-root.txt
GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkClientConnectSendData$' -benchmem -benchtime=1s -count=6 ./connect >> /tmp/baseline-root.txt
GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkPoolSubmit$' -benchmem -benchtime=1s -count=6 ./internal/pkg/pool >> /tmp/baseline-root.txt
# 归档为 testdata/bench/<goversion-sed-go->-linux-amd64-<commit>.txt 并核对 nightly awk 门禁
```
**阻塞性**：结构兼容不阻塞 nightly 名称/格式门禁；**正式 release signoff 的固定环境基线来源项阻塞**（时点记录：当时当前文件不是 ubuntu-latest 正式基线）。**2026-12-29 后续**：`ubuntu-latest` 正式基线已由 `bench-baseline.yml` run `52446986163` 生成（sha256 `82b45bff...`）并替换，Nightly run `52459486644` success，该阻塞项已关闭；历史 N100 provenance 保留为历史证据。

## 6. 发布流程可执行签核清单

> 约定：以下“证据路径”为本轮已有证据或建议新增的归档路径（**建议路径当前不存在，须由执行者真实运行后生成，不可占位伪造**）。所有发布流程项按 `remaining_batches_blockers.md` 与 `next_optimization_plan_2026-12-24.md` P2-2 保持记录，中央状态同步留给集成阶段。

| 签核项 | 当前状态 | 阻塞性 | 执行命令（可复现） | 证据路径 / 归档要求 |
|---|---|---|---|---|
| 生产长期 shadow（心跳 index/shadow、SpaceManager shadow、版本 shadow） | **未完成**：仅本地固定环境短采样/重复测试（steady 零失配、churn 良性失配）。**2026-12-28：本地 shadow ramp PASS**（`testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-{server,driver}-only.{txt,json}`）；生产长期 shadow 仍待办 | **阻塞正式 release signoff**（不阻塞代码；相关 shadow/index 默认仍关闭/只读） | 1) 本地回归：`go test -race -count=1 -run 'TestShadowObservation' .`；`for i in 1 2 3 4 5; do GIN_MODE=release go test -count=1 -run 'TestShadowObservationConcurrentChurnAndBroadcast|TestShadowObservationVersionInvariant' .; done`（单进程 `-count=5` churn 会因固定全局 Space 名冲突，按既有记录用独立进程）；2) 预发/生产影子流量：以生产等价配置（`heartbeat_scan_mode=shadow` 或 index 跟踪 + 必要的 `RecheckAuthOnSend`/`SpaceAuth` 版本影子路径）运行 `go run ./scripts/loadtest -profile performance -config <prod-like.json> -mode ramp -stages 100,300,1000,5000 -hold 60s -out <证据>.txt` 或有界小流量长期运行；采集 ServerStats `HeartbeatShadowChecks/HeartbeatShadowMismatches/SpaceManagerShadowMismatches` 与 `Space.MembershipShadowMismatches()` | 已有本地：`testdata/bench/b19b-shadow-2026-12-24-linux-amd64-go1.27.5-n100.txt`、`testdata/bench/config-load-*.txt`、`testdata/bench/config-ramp-*.txt`、`testdata/bench/profiles/MANIFEST.txt`；建议新增生产归档：`testdata/bench/shadow-prod-<YYYYMMDD>-<env>.txt` + 观测结论段落（记录环境/时长/流量/失配解释） |
| mTLS/SNI 部署侧长稳观测 | **未完成**：扩展矩阵测试已通过，缺部署侧长跑。**2026-12-28：本地 TLS static + reload soak PASS**（16 次证书轮换成功；`testdata/bench/preprod-security-tls-static-*-2026-12-28-linux-amd64-go1.26.12.{txt,json}`、`preprod-tls-reload-*-2026-12-28.txt`；loadtest `server-duration` 口径问题已定位并排除，非库缺陷）；部署侧 mTLS/SNI 长稳仍待办 | **阻塞部署侧/TLS 生产签核**（不阻塞代码；默认 TLS/RequireTLS 保持 opt-in/显式配置） | 1) 矩阵回归：`go test -race -count=1 -run 'TestCustomTLSConfigSNISelectionAndPriority|TestCustomTLSConfigMTLSVerification|TestRequireTLSWithTLSMTLSAndTrustedProxy|TestReloadTLSCertFileModeAndCustomMTLSSNIPriority|TestTLSHandshakeCertificateAndSNIEdgeCases|TestCustomTLSConfigMTLSAndSNIPreserved' .`；2) 部署侧长稳：以显式证书/mTLS/SNI 配置 + `tls_reload_interval_seconds>0`，用 security profile 与控制连接循环（`go run ./scripts/loadtest -profile security -config <prod-mtls.json> -cert <cert> -key <key> -mode ramp -stages 100,300,1000 -hold 300s -ramp-workers 16 -out <证据>.txt`）持续观测握手/认证错误、Reload 失败/回滚、goroutine/FD/RSS、证书过期窗口与重启恢复 | 已有矩阵：`tls_mtls_sni_test.go:268,514,556,657,798`、`tls_reload_test.go:431`、`testdata/bench/profiles/MANIFEST.txt`（`BenchmarkTLSReloadPaths` 见 p6 §10/`b22-final-*`）；建议新增部署归档：`testdata/bench/mtls-sni-soak-<YYYYMMDD>-<env>.txt` + 部署参数/时长/失败计数 |
| 专项 profile / FramePool GC profile | **本地已补齐（2026-12-27）**：2026-12-24 5 组本地短采样 pprof 基础上，补充 FramePool GC/内存（`framepool.*`、`framepool-gc-2026-12-27.txt`）、阻塞 `OnClosed`/超时残留（`stop_notify.*`、`stop_notify-profile-2026-12-27.txt`）、SendQueue Wait/慢网络（`connect_async_wait.*` 及对应汇总）、认证槽饱和（`auth_slot_saturation.*` 及对应汇总）与广播批处理对照（`broadcast_batch.*` 及汇总），均登记于 `profiles/MANIFEST.txt` 2026-12-27 段；均为本地短采样，非 CI 固定门禁基线；`Server.Task`/`LegacySelfCallDetection` 经评估无需专项 bench（见 §1/§2） | **非阻塞默认路径发布**（相关能力保持 opt-in；建议签核评审确认或在签核单记录豁免） | 已执行命令与证据路径见 `testdata/bench/profiles/MANIFEST.txt` 2026-12-27 段、`framepool-gc-2026-12-27.txt`、`stop_notify-profile-2026-12-27.txt`、`connect_async_wait-profile-2026-12-27.txt`、`auth_slot_saturation-profile-2026-12-27.txt`、`broadcast_batch-2026-12-27.txt`；对应新增基准/测试：`internal/framepool/gc_profile_bench_test.go`、`stop_notify_profile_bench_test.go`、`connect/async_send_wait_profile_test.go`、`space_async_auth_profile_bench_test.go`、`space_async_batch_profile_bench_test.go` |
| 迁移说明与回滚演练 | **部分完成**：`v2_breaking_changes.md` V2-1..13 迁移/回滚矩阵、`defaultization_evidence.md` §6 组合回滚演练命令与 `Map.Range` 独立回滚演练记录、`CHANGELOG.md` v2.0.0 行为迁移提示已存在；本轮已新增 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) 汇总现有资产并给出本地核对清单。**2026-12-28：基线 `508eafd` 按只读约束复跑 §3 可执行命令全部 PASS**（§3.3 旧实现代码回退演练当时未执行，仅基准命令通过；**2026-12-29 后续已完成代码级演练并恢复**；`TestPayloadLeaseFramepoolTerminalPaths` 在 `internal/framepool` 单独通过）；**2026-12-29：`Map.Range` 旧实现代码级回滚演练已在临时 worktree 真实执行（测试/race/覆盖率/基准对比）并恢复，证据 `testdata/bench/rollback-drill-2026-12-29-maprange-*`，见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5**；**已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 签核记录（本地门禁+豁免）**，正式独立评审仍待办 | **阻塞正式独立评审 signoff**（本地核对/文档主体已有，正式评审签核待办） | 回滚演练：复用 `docs/design/defaultization_evidence.md` §6 根包组合命令：`GIN_MODE=release go test -count=1 -run '^(TestDefaultizationContract.*|TestStopNotifySyncDefaultStatsAndPanicCount|...|TestSpaceOwnedBroadcastSharedPayload)$' .`（完整命令见该文档及 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md)）；配置回退核对 `TestDefaultizationContract`、`TestProtocolDefaultE2E`、`TestMalformedFramePolicies`；`go test -count=1 ./internal/protocol`；单文件回滚演练见 `p6_profiling.md` §9（`Map.Range` 旧实现/恢复） | 已有：`docs/design/v2_breaking_changes.md`、`docs/design/defaultization_evidence.md` §6、`docs/design/migration_rollback_review_2026-12-27.md`、`docs/performance/p6_profiling.md` §9、`CHANGELOG.md` v2.0.0、`testdata/bench/b22-maprange-2026-12-24-linux-amd64-go1.27.5-n100.txt`；建议新增正式评审/签核记录：`docs/design/release_signoff_v2.0.0.md`（历史建议路径，已由 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 发布签核记录取代；实际无 v2.0.0/v2.1.0 正式 tag，仅 gatecheck tags 与 v2.2.0/v2.2.1）。**2026-12-28 更正**：已有发布签核记录 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md)（含本地门禁执行记录、残余/豁免与 §5 生产前灰度/长稳进展；历史 v2.0.0 建议路径保留），正式独立评审仍需外部 reviewer 签核。**2026-12-29 后续**：`Map.Range` 代码级回滚演练已完成并归档（见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5） |
| 正式发布门禁与 release signoff | **未完成**：本地 `releasecheck`/lockgraph/单测可跑；正式 CI 全门禁、覆盖率/泄漏/漏洞检查与 release tag 签核未完成。**2026-12-28 更新**：已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 记录本地门禁通过（gofmt/vet/releasecheck/lockgraph/全量测试/race/faultinject）与残余豁免；历史 50k 10 分钟 soak r3 **PASS**（`docs/performance/writer_pool_soak_50k_r3_2026-12-27.md`）；当前 `508eafd` 50k 10 分钟 soak **PASS**（修正 `-server-duration 780s` 重跑）；CI `faultinject` 死锁与 `leak` 基线竞态已修复（`b1eb529`/`3c8e200`），远端 CI run `52328910217` 全部 9 个 job 通过；仍缺 `ubuntu-latest` 正式基线、生产长期 shadow、部署侧 mTLS/SNI 长稳与正式独立评审。**2026-12-29 后续更新**：`ubuntu-latest` 正式基线已由 `bench-baseline.yml` run `52446986163` 生成（sha256 `82b45bff...`）并替换，Nightly run `52459486644` success（该项关闭）；记录时点 `main` `e870888` 的 CI run `52461521612` 9/9 job success（**2026-12-29 后续当前 `main` `9f67227`、CI run `52474423961` 9/9 success**）；`Map.Range` 代码级回滚演练完成；慢消费者矩阵 16/16 PASS（含 loadtest 广播完整率窗口遮蔽修复后重跑 16/16 PASS）、pool16 50k 容量 PASS（Tier B wait 超阈值）；5–10% 大消息边界与批处理收益已评估、Prometheus opt-in 导出 API 已提供（默认输出不变，生产需显式挂载）；时点仍缺生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审与生产灰度；`release.yml` 后续已由 run `52514471246` 5/5 success（仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`）；30m/1h 后续本地 loopback 已 PASS，真实生产网络/目标硬件/独立 driver 仍待 | **阻塞正式独立评审/生产签核**（历史 `v2.0.0` 标签推送表述保留；本地 v2.1.0 已发布记录，远端 CI 需以 runner 实际结果复核） | 发布前本地等效：`gofmt -l .`、`go vet ./...`、`git diff --check`、`go test ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=3 -shuffle=on . ./connect ./internal/pkg/pool`、`go run scripts/releasecheck/main.go`、`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`、`go list -deps .`（核对无 gin/Kratos 根包依赖）；CI 侧由 `.github/workflows/release.yml` 的 `lockgraph/coverage/leak/vulncheck/release-gate` job 与 nightly 固定基线门禁覆盖；`go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...`。签核通过后再 `git push origin v2.0.0`（标签推送改为发布执行者操作，本任务不执行） | 证据：`CHANGELOG.md`（v2.0.0，2026-12-24）、`docs/design/v2_breaking_changes.md` §3/§4、`.github/workflows/release.yml`、`.github/workflows/ci.yml`、`.github/workflows/nightly.yml`、`testdata/bench/1.25.0-linux-amd64-410ee6f.txt`（历史证据；当前基线已由 `bench-baseline.yml` run `52446986163` 生成并替换，见顶部注记）；历史签核记录建议路径已由 `docs/design/release_signoff_v2.1.0.md` 取代 |

### 6.1 建议签核顺序（全部通过后勾选）

1. [ ] 本地/CI 代码门禁：`gofmt`、`go vet ./...`、`go test ./...`、关键包 `-race -count=3 -shuffle=on`、`ws_faultinject`、逐包 100% 覆盖、`goleak`、`govulncheck`、`releasecheck`、`lockgraph -check`（`release.yml` 全绿）。
2. [ ] 固定环境基线：在 `ubuntu-latest` + `go.mod` Go 版本 + 干净发布 commit 重新真实生成 `testdata/bench/<go>-linux-amd64-<commit>.txt` 并跑通 nightly benchstat/allocs 门禁（替换当前 N100/旧 commit 基线来源，保留历史证据，不伪造）。**2026-12-29 后续已关闭**：ubuntu-latest 真实生成 `1.27.5-linux-amd64-wsx.txt`（sha256 `82b45bff...`），Nightly run `52459486644` success；此处保留历史勾选项未改动。
3. [ ] 生产/预发 shadow 观察窗口完成并归档（含心跳 index/shadow、SpaceManager shadow、版本 shadow 失配解释）。
4. [ ] mTLS/SNI 部署侧长稳观察完成并归档（含 reload 失败/回滚、握手/认证错误、资源趋势）。
5. [ ] 专项 profile（FramePool GC/内存、阻塞 OnClosed/超时残留、SendQueue Wait/慢网络、认证槽饱和）本地证据已于 2026-12-27 补齐（见 §6 / `profiles/MANIFEST.txt`），待评审确认并在签核单记录结论或豁免。
6. [ ] 迁移说明/回滚演练复核完成，`release_signoff_v2.0.0.md` 记录评审结论、豁免与发布责任人/日期（历史建议路径；当前签核记录见 `release_signoff_v2.1.0.md`，正式独立评审仍待外部）；同步本轮 `redactedError` 安全解包说明、bench 基线来源与 `example/README.md` 状态块历史值（143；当前以 119/103/197 为准（100/56/157 为历史））。
7. [ ] 推送 `v2.0.0` 标签并确认 Release Gate 通过（历史计划；本任务不执行标签推送/commit；实际无 v2.0.0/v2.1.0 正式 tag，仅 `v2.1.0-gatecheck-20261229*` gatecheck tags 与 `v2.2.0`/`v2.2.1`；`release.yml` 已由 run `52514471246` 5/5 success，仅覆盖历史提交 `8d12b24`）。

> **2026-12-28 本地复核补充**：以上勾选项保持历史状态。本地 shadow ramp、TLS static+reload、回滚 §3 复跑、历史 50k r3 已 **PASS**；当前 `508eafd` 50k 10 分钟 soak **PASS**（修正 `-server-duration 780s` 重跑）；CI `faultinject`/`leak` 已修复，远端 CI run `52328910217` 全部 9 个 job 通过；生产长期 shadow、部署侧 mTLS/SNI 长稳、`ubuntu-latest` 正式基线、正式独立评审仍 **待办**。详见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) 与 `release_signoff_v2.1.0.md` §5。
>
> **2026-12-29 后续更新**：`ubuntu-latest` 固定环境基线已关闭（run `52446986163`，sha256 `82b45bff...`；Nightly run `52459486644` success），记录时点 CI run `52461521612` 9/9 success（`e870888`；**后续当前 `main` `9f67227`、CI run `52474423961` 9/9 success**）；`Map.Range` 代码级回滚演练已完成；本地 mTLS/SNI+证书轮换 harness soak 完成。**仍待办外部项**：生产长期 shadow、部署侧真实 mTLS/SNI 长稳、正式独立评审、生产外部部署与灰度、真实生产网络/目标硬件/独立 driver 长稳；`release.yml` 实跑已由 run `52514471246` 5/5 success（仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`），该项关闭；本地 30m/1h loopback soak 已 PASS（仅本地证据）；5–10% 大消息与批处理已评估、Prometheus opt-in 导出 API 已提供但生产接入未完成。

## 7. 本轮验证记录

- `gofmt -l connect/safe.go connect/lifecycle_round3_test.go connect/redact_unwrap_test.go`：无输出（通过）。
- `go test -count=1 -run 'TestRedactedError|TestF6RedactedError|TestF6RedactionExtendedPatterns|TestRound3' ./connect`：通过。
- `go test -count=1 ./connect`：通过。
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`：`lockgraph: OK (97 nodes, 53 edges, 157 unresolved)`。
- 集成阶段复验（2026-12-27）：`gofmt -l .` 无输出、`git diff --check` 通过；`go run scripts/releasecheck/main.go` 输出 `releasecheck: OK`；`go vet ./...` 通过；`go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=3 -shuffle=on . ./connect ./internal/pkg/pool` 全部通过。
- 评估项对应回归：`go test -count=1 -run 'TestServerTask|TestServerSetTask|TestServerSubmitRunTask|TestLazyTaskPool' .` 通过；`go test -count=1 -run 'TestLegacySelfCallDetection' ./internal/pkg/pool` 通过。

## 8. 集成阶段已同步的文档要点

1. 已同步 `defaultization_evidence.md` / `p6_profiling.md` / `remaining_plans_status.md`：将 `Server.Task` 与 `LegacySelfCallDetection` 评估项标注为“已评估：保持现状/废弃兼容字段无行为，无需专项 bench/profile”；删除“缺 `LegacySelfCallDetection` 开/关 benchstat”的过期表述。
2. 已同步 `README.md` 与 `CHANGELOG.md` Unreleased：说明 `connect` 脱敏错误 `Unwrap` 现返回不可继续解包的脱敏代理、`errors.Is/As` 兼容保留，调用方不要把 `errors.As` 取出的底层具体错误原文直接写日志。
3. `example/README.md` 状态块：当时同步 lockgraph 未解析数为历史值 143；当前基线为 119 节点 / 103 边 / 197 未解析（100/56/157 为历史；HEAD `e24faca`），以当前值为准。
4. 已同步 `remaining_batches_blockers.md` / `next_optimization_plan_2026-12-24.md` / `defaultization_evidence.md`：记录 bench 基线 `1.25.0-linux-amd64-410ee6f.txt` 结构兼容但来源为 N100/旧 commit(+working tree)，正式签核需在 `ubuntu-latest`+go.mod Go 版本重新生成；本节签核清单链接/摘要可回填中央状态。
5. 已同步 `CHANGELOG.md` Unreleased：追加本轮发布就绪评估文档与 `redactedError` 最小修复摘要。

## 9. 2026-12-28 本地复核状态（追加）

> 本节为 2026-12-28 在基线 `508eafd` 的本地复核追加状态，不覆盖前文历史结论；逐项原始记录见 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md) 与 `testdata/bench/preprod-*2026-12-28*`。

| 项目 | 2026-12-28 状态 | 证据 / 说明 |
|---|---|---|
| 固定环境 benchstat 基线 | 时点记录：当时基线为 `testdata/bench/1.27.5-linux-amd64-wsx.txt` N100 本地 provenance；当前已替换为 ubuntu-latest 正式基线 | 历史记录：文件头以 go.mod toolchain 生成、CPU 为 `Intel(R) N100`；当前文件头部为 ubuntu-latest、cpu Xeon 8573C、sha256 `82b45bff...`；历史 `1.26.12-linux-amd64-wsx.txt` / `1.25.0-linux-amd64-410ee6f.txt` 保留；**2026-12-29 后续**：`ubuntu-latest` 正式基线已由 `bench-baseline.yml` run `52446986163` 生成（sha256 `82b45bff...`）并替换，Nightly run `52459486644` success（该项关闭；历史 N100 记录保留） |
| 本地 shadow ramp | **PASS** | `testdata/bench/preprod-shadow-ramp-performance-2026-12-28-linux-amd64-go1.26.12-{server,driver}-only.{txt,json}` |
| TLS 静态 + 热重载本地长稳 soak | **PASS** | `testdata/bench/preprod-security-tls-static-*-2026-12-28-linux-amd64-go1.26.12.{txt,json}`、`preprod-tls-reload-*-2026-12-28.txt`（16 次证书轮换成功；`server-duration` 口径问题非库缺陷） |
| 迁移/回滚 §3 复跑 | **PASS** | 基线 `508eafd` 按只读约束复跑（§3.3 旧实现代码回退演练当时未执行，仅基准命令通过）；**2026-12-29 已在临时 worktree 完成 `Map.Range` 旧实现代码级演练并恢复**，证据 `testdata/bench/rollback-drill-2026-12-29-maprange-*`，详见 [`migration_rollback_review_2026-12-27.md`](migration_rollback_review_2026-12-27.md) §5 |
| 历史 50k 10 分钟 soak r3 | **PASS** | `docs/performance/writer_pool_soak_50k_r3_2026-12-27.md`（100% echo/广播、`WriteErrors/WriteCloseErrors=0`、RSS 稳定） |
| 当前 `508eafd` 50k 10 分钟 soak | **PASS** | 50,000 连接、echo/广播 100%、错误 0、清理完成；首轮因服务端提前到期无效；证据见 `release_signoff_preprod_gray_soak_2026-12-28.md` §3.8 |
| CI `faultinject`/`leak` 修复与远端 CI | **PASS**：run `52328910217` 9/9 job 通过 | 测试竞态/顺序修复（`callback_control_test.go`、`internal/pkg/pool/lock_sample_test.go`、`connect/connection_goroutines_test.go`，生产代码未改） |
| 发布签核记录 | 已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) | 记录 v2.1.0 本地门禁与残余豁免；历史“缺 `release_signoff_v2.0.0.md`”表述已过期 |
| 生产长期 shadow / 部署侧 mTLS/SNI 长稳 / 正式独立评审 | **仍待办**（`ubuntu-latest` 正式基线已于 2026-12-29 关闭） | 不构成生产签核或独立评审通过；本地 mTLS/SNI harness soak 已完成但不替代部署侧长稳 |

> **2026-12-29 后续补充（追加）**：`ubuntu-latest` 基线关闭（run `52446986163` / Nightly `52459486644` success）；记录时点 CI run `52461521612` 9/9 success（`e870888`）；慢消费者矩阵 16/16 PASS（含 loadtest 广播完整率窗口遮蔽修复后重跑 16/16 PASS，[`writer_pool_slow_consumer_matrix_2026-12-29.md`](../performance/writer_pool_slow_consumer_matrix_2026-12-29.md)）；pool16 50k 容量 PASS 但 Tier B wait 超阈值（[`writer_pool_pool16_50k_2026-12-29.md`](../performance/writer_pool_pool16_50k_2026-12-29.md)）；5–10% 大消息慢消费者边界已评估（默认配置隔离不成立、小队列配置有界隔离，[`slow_consumer_large_message_eval_2026-12-29.md`](../performance/slow_consumer_large_message_eval_2026-12-29.md)）；批处理收益已评估（默认保持 `SetSpaceBroadcastBatchSize=1`、`writer_pool_batch_size=32`、`writer_pool_enabled=false`，[`broadcast_batch_validation_2026-12-29.md`](../performance/broadcast_batch_validation_2026-12-29.md)）；Prometheus 已提供 opt-in 导出 API（28 项指标，默认输出不变，生产需显式挂载，[`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md)）；本地 mTLS/SNI+证书轮换 harness soak PASS（[`mtls_sni_reload_soak_2026-12-29.md`](../performance/mtls_sni_reload_soak_2026-12-29.md)）；`Map.Range` 代码级回滚演练完成。**2026-12-29 后续当前状态注记**：记录时点 `main` `9f67227`、CI run `52474423961` 9/9 success（不代表当前 HEAD）；`release.yml` 远端已由受控 tag 实跑 run `52514471246` **5/5 success**（head `8d12b24`，仅覆盖历史提交，不代表当前 HEAD `e24faca`），该项已关闭；**仍为外部未完成项**：生产长期 shadow、部署侧真实 mTLS/SNI 长稳、正式独立评审、生产外部部署与灰度、真实生产网络/目标硬件/独立 driver 长稳；本地 30m/1h loopback soak 已 PASS（仅本地证据）；范围外四项按 2026-12-29 口径已关闭、不计缺口。
