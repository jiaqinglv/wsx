# 性能架构问题整改方案（PRF-1 ~ PRF-6，含 PRF-4a/4b、PRF-6a/6b/6c）

> **方案状态（截至 2027-01-01 工作树实施（未提交），代码基线 `e24faca` / 正式版本 v2.2.1；2026-12-30/31 首批/第二三批与评审修复已提交）**：本方案为规划主体与实施进展记录；**2026-12-30/31 已实施首批与第二/三批低风险子集（见第 8/9/10 节）及评审后修复（见第 11 节）；2027-01-01 工作树（未提交，用户授权实施默认化/架构补齐，不伪造外部签核/测量）新增全部本轮实施**：PF-01 spacemanager 32 分片/CheckMembers/广播批量复核与版本回退精确路径；PF-02 心跳 compat 不可变快照 + token 耗尽重建 journal/锁外 build/写锁 swap，且 `heartbeat_scan_mode` 空值默认归一化为 `index`（显式 legacy/shadow 可回退）；PF-03/11 connect opt-in single_writer 单写引擎/WritePool/TimerScheduler/RCU 16 分片客户端集合/有界断线 outbox（默认 legacy/同步语义）；PF-04 全局预算 16 分片 + 64KiB 批量 credit，`shared_payload_single_charge` 默认 true（显式 false/`shared_payload_legacy_billing` 回退）；PF-05 `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片、Registry `mu -> tokensMu -> resMu` 多锁域；PF-07 auth 队列/结果收敛聚合/最小堆超时轮（默认 async 广播仍 false）；PF-08 writer_pool 启用时默认快慢队列/优先级/老化/慢写驱逐（`writer_pool_enabled` 默认仍 false）；PF-09/10 protocol `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`、FramePool 来源跟踪/防重复 Put、logsample 16 分片锁（默认 API 自动接入未启用）；PF-12 移除 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段、`SetOnBinaryMessage`/`BinaryRouter` 唯一路径、`on_connect_combined_quota` 默认开启、`client_error_report_mode` 默认 sync/显式 async；PRF-1/2/5/6b 周期门禁/启动诊断/矩阵/观测既有实现保留。**lockgraph 当前基线 119 节点 / 103 边 / 197 未解析**（上一轮 100/56/157、98/54/157、97/53/157 为历史）。**仍保留未实施/未启用/待外部**：PF-09/10 FramePool 默认自动接入与默认 DecodeFrame view、P4 旧路径删除按提案判据未执行、connect 新能力默认仍 legacy/同步、writer 池/异步广播默认关闭；生产长期 shadow、部署侧 mTLS/SNI 长稳、独立 driver/目标硬件复测/对外 SLA、外部正式评审签核（`prf6c_signoff_template_2026-12-31.md` 保持 NOT EXECUTED）。2026-12-31 的“全部 NO-GO”为历史决策，2027-01-01 用户授权工作树实施默认化见 §11.2；不编造 PASS/外部签核。

- 对应问题清单：[`design_issues_report_round6.md`](../design/design_issues_report_round6.md)（架构背景）与 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)（性能问题 PF-01 ~ PF-14）；评审跟进见 [`performance_implementation_review_2026-12-31.md`](performance_implementation_review_2026-12-31.md)（仓库内评审，非外部签核）
- 代码基线：`f097286`（tag `v2.2.1`）；当前 HEAD `e24faca`（2026-12-31，已提交；包含代码提交 `0b8fb82` 与评审后修复 `e24faca`、文档提交 `0764c74` 等前序批次）；当前工作树含本轮未提交实现（`server.go`/`startup_profile.go`、`.github/workflows/performance-periodic.yml`、`.github/scripts/run_perf_gate.py`、writer_pool 分片唤醒、metricsadmin callback 开关等，见 §11.1）
- 范围：性能架构整改的批次划分、改动点、验收/门禁、风险与回滚，以及已实施批次的进展记录（不含对外 SLA 承诺或外部签核）
- 路径约定：未带目录前缀的性能文档均位于 `docs/performance/`，设计文档位于 `docs/design/`

## 0. 总体策略

1. **先测后改**：先建立默认路径（per-conn/legacy/sync broadcast/单分片）与池路径（pool4）双基线；无实测数据的静态推断不得直接作为默认化/降级依据。
2. **默认化需评审**：writer 池、心跳索引、Map 分片、异步广播、共享负载计费、默认 Prometheus 导出等先出决策表（兼容/灰度/回滚/证据），通过评审后再切换；未过门禁不翻默认。
3. **小批次可回滚**：每批独立提交、独立开关/回退路径、独立验证；锁/关闭/所有权变化必须更新 `docs/design/lock_graph.json` 并重跑 lockgraph。
4. **不降级既有门禁**：`gofmt`、`go vet ./...`、`go test ./...`、`go test -race`、`faultinject`、lockgraph `-check`、`releasecheck`、逐包 100% 覆盖率；涉及协议帧改动需 golden/fuzz；涉及并发/生命周期需 race/faultinject/泄漏验证。
5. **证据与口径纪律**：既有 SLO 数值保持冻结，阈值变更必须留档并评审；N100 内部验收口径与对外 SLA 分离；独立 driver/真实网络/目标硬件签核前不得对外宣称 SLA。
6. **去重与降级原则**：PF-06 并入配置/基线治理；PF-04 仅在启用 `max_total_queued_bytes` 时成立并后置；PF-10 部分为微开销，实测无收益应关闭不改；PF-08 已有专项证据但按边界继续收敛；PF-14 的门禁部分前移到 PRF-1、导出与签核后置到 PRF-6。

## 1. 批次总览

| 批次 | 主题 | 覆盖问题 | 前置依赖 | 主要退出条件（建议） |
|---|---|---|---|---|
| PRF-1 | 性能基线、门禁与口径治理 | PF-13、PF-14（门禁/阈值/文档部分）、PF-06（基线与诊断） | 无 | 默认/池双基线可复现；PR/nightly/周期门禁分层落地（周期 10k/20k 默认/pool4 对照与慢消费者矩阵 workflow/脚本已在本轮工作树实现，见 §11.1；固定证据/CI 实跑留档仍是门禁要求）；阈值冻结并留档；SLO 口径统一（已完成，见 `slo_decision_2026-12-29.md` §8/§9）；未达标跟踪清单建立 |
| PRF-2 | 默认化与配置/开关治理 | PF-06 | PRF-1 | 特性默认化决策表评审通过（兼容/灰度/回滚）；profile 文档与启动诊断落地（启动诊断已在本轮工作树实现，见 §11.1；默认化决策未批准）；无证据不翻默认 |
| PRF-3 | 默认路径 O(N)/锁热点治理 | PF-01、PF-02、PF-05、PF-04（条件项） | PRF-1、PRF-2（默认化决策） | 广播/心跳/注册/Map 的锁等待与 p99 基线改善；lockgraph/race/faultinject/100% 覆盖；条件预算项无重漏账 |
| PRF-4a | 写路径、内存与协议热路径 | PF-03、PF-09、PF-10 | PRF-1 | 热路径锁/拷贝/分配与协议解析改善；alloc/B/GC/RSS；协议 golden/fuzz 不变；竞态/泄漏门禁通过 |
| PRF-4b | 回调、关闭、TLS 与配置热路径 | PF-03、PF-12 | PRF-1 | 热路径无持锁 I/O（保持既有同步语义）；握手/关闭延迟、锁等待、竞态与泄漏门禁通过 |
| PRF-5 | 异步广播与 Writer 池深化 | PF-07、PF-08 | PRF-1（可选参考 PRF-2 决策） | auth 槽位/拒绝语义保持与队列 O(1) 出队；慢消费者与 10k/20k 尾延迟达到冻结口径（未达标项显式跟踪披露）；默认仍保持 opt-in 关闭（分片独立 wake channel 已实现于本轮工作树，矩阵支持 `--write-model {pool,perconn,both}`） |
| PRF-6a | connect 客户端深化 | PF-11、PF-03（connect 深化） | PRF-1、PRF-4a/4b | connect 协程/重连/Stop 成本相对 PRF-1 基线改善或明确边界；无兼容回归 |
| PRF-6b | 观测默认导出 | PF-14（默认导出部分） | PRF-1、PRF-2 决策 | 经决策合入默认端点或 metricsadmin/显式挂载，关键 SLO 指标可见；开关/覆盖测试 |
| PRF-6c | 独立签核与文档收尾 | PF-14（签核/文档部分） | PRF-6a/6b | 独立 driver/目标硬件签核模板与原始证据归档（状态可为待外部签核）；文档索引/releasecheck 同步 |

依赖关系：PRF-1 为全部门禁/基线前置；PRF-2 的默认化决策影响 PRF-3/PRF-5/PRF-6b 的开关切换范围；PRF-3 与 PRF-4a/4b 共享 `client.go`/`server.go`，建议串行评审或锁变更单独提交；PRF-5 依赖 PRF-1 池基线（默认化结论可选参考 PRF-2）；PRF-6a/6b 依赖前序结构稳定，PRF-6b 观测导出不得先于基线冻结；PRF-6c 外部签核为独立轨，不作为 6a/6b 代码完成门禁。

---

## 2. 各批次方案

### PRF-1：性能基线、门禁与口径治理（PF-13 / PF-14 / PF-06 部分）

**目标**：让默认路径与池路径都具备可复现、可分层的性能门禁与证据，冻结阈值与口径，解决“目标只测 opt-in 池路径、默认路径无回归门禁”的核心缺口。

**涉及文件**：`.github/workflows/ci.yml`、`nightly.yml`、`bench-baseline.yml`、`performance-periodic.yml`、`.github/scripts/check_loadtest.py`、`.github/scripts/run_slow_consumer_matrix.py`、`.github/scripts/run_perf_gate.py`、`scripts/loadtest/main.go`、`scripts/releasecheck/main.go`、`docs/performance/slo_decision_2026-12-29.md` 及未达标跟踪文档。

**修改要点**：

1. **双基线脚本**：在现有 `loadtest` 独立进程模型上固定两类场景：默认路径（per-conn、legacy 心跳、同步广播、默认单分片、默认配置）与池路径（`-write-model pool -write-workers 4`）；输出统一 `server_bcast_*`、写/等待分位、alloc、goroutine、RSS，并保留原始产物与硬件指纹。
2. **门禁分层**：
   - PR：保留现有 5 个微基准 allocs/短 benchtime 检查，不引入不稳定时间门禁；
   - nightly：在现有 5 基准 + loadtest smoke/TLS ramp 基础上，增加 1k 规模的默认路径与池路径对照 smoke，硬门禁检查完整性/0 错误/清理归零/资源回落；
   - 周期/自托管 runner：承接 10k/20k 与慢消费者矩阵（0/1/5/10% × workers 1/4/8/16），设置运行时预算与失败 artifact 上传；目标必命中校验。**本轮工作树实现**：`.github/workflows/performance-periodic.yml`（`schedule` + `workflow_dispatch`，默认 `ubuntu-latest`，仅 `vars.PERF_RUNNER_ENABLED=true` 或 dispatch `self_hosted=true` 时使用自托管 runner，`if: always()` 上传 artifact）+ `.github/scripts/run_perf_gate.py`（10k/20k 默认 perconn/legacy/sync/单分片与 pool4 对照，慢消费者矩阵默认 16 组，runner/hardware 指纹写入 `hardware.json`/`hardware.txt`，输出 `summary.json`/`metrics.csv`/`report.md`，校验目标命中/清理回落，driver 报告用 `check_loadtest.py --role client`）；`run_slow_consumer_matrix.py` 支持 `--write-model {pool,perconn,both}`（默认 pool 16 组，both=32 组对照，summary/report 含 `write_model`）；`check_loadtest.py` 支持 `--role {all,server,client}`；nightly awk 按包分段校验 geomean/缺包/stderr 并对称校验 baseline/current allocs max；CI/release 覆盖率 `./test` 关键集成测试守卫与 `ws_faultinject` tagged-only 测试数量守卫。
3. **基准与统计稳定性**：固定 Go/runner 基线，使用 `-count=6~10` + benchstat 双侧/geomean+allocs 门禁，记录 CPU/噪声/离群口径；禁止单样本时间门禁。
4. **阈值与口径治理（2026-12-30 PRF-1 已实施部分）**：已在 `slo_decision` 增加阈值变更记录/冻结表，并统一 pool16 50k “Tier B wait 超阈值”与 50k N100 容量档参考达标口径（原行号已漂移，以 `slo_decision_2026-12-29.md` §2 Tier D 与 §8/§9 为准）；已维护未达标跟踪清单（Tier B pool4 20k wait p99≈125.8ms、Tier A pool16 10k 105ms/20k 279ms、Tier C pool4/pool16 部分超界、慢消费者 1.8–4.7s 瞬态、50k 仅容量证据）；不修改既有数值承诺。
5. **loadtest 自身干扰**：`scripts/loadtest/main.go` 的 `latencyStore` 单锁改为分片/每 worker 本地直方图再合并（或等价无锁/低锁结构），评估 driver 内存上限；保留与旧结果可比性说明。
6. **观测缺口清单**：明确当前 opt-in 导出与默认导出的差异：`prometheus/writer_pool_metrics.go` 已提供 WriterPool*/SpaceManagerShadow 的 opt-in 导出且 `metricsadmin` 已默认合并 WriterPoolMetrics，真正缺口是默认 `MetricsText/Handler` 中的这些指标；广播阶段耗时/队列指标已通过 `metricsadmin` 的 `broadcast_metrics` 开关（nil 默认开启，仅作用于显式启用的独立 metrics 服务，见 §9 第 7 项/§10）接入，默认端点未变；回调指标可通过 `metricsadmin` 新增的 `callback_metrics` 开关（`CallbackMetrics *bool`，nil 默认 false，显式 `true` 才合并 `CallbackMetricsText`，见 §11.1）选择性接入，默认端点与默认开关语义不变；作为 PRF-6b 的输入，本批不改变默认导出。

**验收/门禁**：默认/池双基线可复现；PR/nightly/周期任务在约定 job timeout/实测预算内（PR 多 job 总时长另计，bench job/ nightly 预算按实测校准）；失败可诊断且 artifact 可追溯；阈值/口径文档经评审与 releasecheck 文档检查（如需新增阈值校验项先评审）；不改变 SLO 数值承诺；不引入新的 flaky 时间断言。

**风险/回退**：CI 运行时长/成本上升——用分层与可选 runner 控制；loadtest 结构改动影响历史可比性——保留旧模式开关/对照输出；口径调整争议——只记录不改数值，需评审。

### PRF-2：默认化与配置/开关治理（PF-06）

**目标**：明确默认配置与性能模板的边界，建立开关决策表与启动诊断，避免“模板未启用 writer 池/默认路径未优化”被误读为默认性能承诺。

**涉及文件**：`internal/config/config.go`、`internal/config` 测试、`example/config.performance.json`、`example/config.security.json`、`example/config.security-scale.json`、`server.go` 启动诊断/Stats、`README.md`、`docs/performance/*`、`docs/design/defaultization_evidence.md`（只读关联）。

**修改要点**：

1. **决策表**：为 writer 池、heartbeat_scan_mode（legacy/index/shadow）、`server_clients_shards`/Map 分片、`space_broadcast_async_enabled`、`shared_payload_single_charge`、log sample、callback control 等列出当前默认、证据、候选默认、兼容性/回滚与负责人；默认化需 PRF-1 基线与兼容评审。
2. **profile 与诊断**：明确性能/安全模板是显式 profile（`config.security.json` 为 legacy 安全模板、`config.security-scale.json` 为规模安全模板，差异见 `prf2_defaultization_decision_2026-12-31.md` §3），不静默开启 `writer_pool_enabled`；启动输出关键性能形态诊断**已在本轮工作树实现**（`startup_profile.go` / `server.go` 启动日志 `server performance profile`，固定字段：`heartbeat_scan_mode`、`server_clients_shards`、`server_clients_shards_effective`、`space_broadcast_async_enabled`、`shared_payload_single_charge`、`writer_pool_enabled`、`writer_pool_workers`、`callback_control_enabled`、`log_sample_enabled`、`stop_notify_mode`、`profile`、`profile_diff`，仅配置派生、不含敏感信息；`startup_profile_diagnostics_test.go` 覆盖默认/显式配置；详见 `prf2_defaultization_decision_2026-12-31.md` §3），不改变默认行为；默认切换/灰度/回滚由决策通过的对应 PRF-3/5/6 批次携带独立提交，PRF-2 只负责决策不直接翻默认。
3. **配置契约**：为 profile 组合增加校验/示例说明，保留现有字段默认与 v2 语义；`defaultization_contract_test` 当前锁定 NewMap 单分片/`server_clients_shards=0`，默认化若涉分片需同步更新契约测试与决策文档；新增配置项需 100% 覆盖/config 契约测试与 releasecheck 文档同步。

**验收**：`go test ./internal/config ./...`、契约/defaultization 测试、releasecheck；`example/config.performance.json` 可加载且与文档一致；无默认行为变更；启动诊断已实现（见 §11.1），按 `prf2_defaultization_decision_2026-12-31.md` §3 字段清单验收（启动日志含全部字段、默认值与契约测试一致、不静默开启开关、不泄露敏感信息、覆盖测试与 releasecheck 通过）。

**风险/回退**：文档漂移/配置组合误判——用 releasecheck/契约测试与启动日志校验；纯配置/文档改动可独立回退。

### PRF-3：默认路径 O(N)/锁热点治理（PF-01 / PF-02 / PF-05 / PF-04 条件项）

**目标**：在保持默认/兼容语义前提下，优先消除广播、心跳、Map/注册表的高竞争点；PF-04 仅在启用全局预算时处理。

**涉及文件**：`heartbeat_index.go`、`internal/heartbeat`、`internal/pkg/concurrentmap/map.go`、`space.go`、`space_adapter.go`、`internal/spacemanager`、`server.go`、`internal/registry/registry.go`、`internal/serverstate/metrics.go`、`internal/budget/claims.go`、`client.go` 读路径、`docs/design/lock_graph.json`。

**修改要点**：

1. **PF-02 心跳**：先基于 index/shadow 证据决定默认化路径；优化读路径每消息 `SetReadDeadline`/activity（最终实现见 §9/§11：连接/状态/认证单次锁快照，读截止缓存仅用于未认证绝对认证截止去重与 `idle<=0` 清除路径，已认证 `idle>0` 每次读前重新下发 `now+idle`）；`RangeInto` 已先复制快照并在锁外回调，但其分片路径 `withAllShardsRLocked` 会同时持全部分片读锁——需在不破坏原子快照语义前提下评估新读锁粒度/批量接口，若提供非原子路线须显式命名并评审；index 注册/删除/健康检查降低全局 `heartbeatIndexMu` 持有并移出热路径；行为等价测试/race/faultinject。
2. **PF-01 广播**：批量成员快照、锁外分发/分批入队，保持空间版本/成员 token 复核不变量；Manager 按空间分片会破坏跨空间操作/叶锁约束，**不得直接分片**，须先设计全局协调锁域或只读代次视图并评审；严格遵守已有锁序（`relMu -> serverMutex -> ... -> Manager.mu`）；异步广播是否默认化按 PRF-2 决策，不在本批静默切换。
3. **PF-05 单分片/注册表**：评估 `concurrentmap` 默认分片或 `server_clients_shards` 自动值（保留 v2 语义）；`cleanupClosedClients` 分批/锁外删除；`reserveConnLocked`/准入/注册事务拆分锁域/合并多步 registry 操作；确保 Range 全分片快照的锁持有有界。
4. **PF-04 条件预算**：仅在 `max_total_queued_bytes>0` 时改进 `globalQueued` 分段/批量记账与异常检测（`budget.Claims.Release` 已是无锁位图 CAS，无需重做 claim 批量 CAS）；保持收支平衡/无重复漏计；`shared_payload_single_charge` 默认改为开启需 v2/defaultization 评审 + 内存/预算联测，不在本批直接改默认。

**验收**：广播/心跳/注册/Map 的锁等待与 p99 对比 PRF-1 基线改善；默认路径 10k/20k 无回归；lockgraph `-check` 基线更新、race/faultinject、逐包 100% 覆盖；PF-04 在启用条件下无重复/漏计费、BudgetAnomalies 为 0。

**风险/回退**：锁序/死锁风险——lockgraph 双审、锁变更单独提交并保留旧路径开关；默认行为变化——按 PRF-2 决策、灰度/回滚开关；Manager 分片可能引入成员不变量风险——以成员不变量测试/race 覆盖。

### PRF-4a：写路径、内存与协议热路径（PF-03 / PF-09 / PF-10）

**目标**：降低写路径、内存分配/拷贝与协议/事件解析成本，保持 wire、公开 API、默认同步语义与既有 golden/fuzz 行为。

**涉及文件**：`client.go`、`space.go`、`protocol_codec.go`、`internal/protocol/*`、`internal/clientstate/outbox_queue.go`、`internal/framepool/framepool.go`、`owned_payload.go`。

**修改要点**：

1. **PF-03 写路径**：根包合并/简化写循环在途预算锁与 `TryDequeue` 路径，减少每消息锁次数，保持队列满/排空/关闭语义；connect 默认同步发送是公开契约，不静默切异步，仅优化 deadline 设置复用、错误路径与控制帧隔离（Ping/Pong 已走 WriteControl）并将慢写行为纳入基准/SLO 说明；writer 池仍按 PRF-5。
2. **PF-09 内存/拷贝**：`enqueueQueuedLocked` 改返回值+ok 消除 `&msg` 逃逸；`Space.SendAll`/`SendData` 统一 `AppendJSON+SealFrame` 单次封帧，必须保留 `jsonMarshal` 注入、先编码后生成成员快照的错误顺序与 v1/v2 分组，跑 golden/fuzz；`DecodeFrame` 对外拷贝契约不变，内部只读 view 仅同步路径使用且所有回调/队列边界必须复制 payload；成员/Map/Outbox 缓冲按 len/高水位回收；`FramePool` 暂保持 API-only，除非 profile 证明收益且租约/ABA 风险可控；`PayloadLease`/闭包池化需生命周期/竞态验证后再做。
3. **PF-10 协议/事件/日志**：auto 锁定后直接走已锁 codec，仅在解码失败时用 `DetectCodec` 保留版本混用错误语义；事件解析单次 Decode + 尾随空白校验、白名单预建集合；日志采样字节匹配/分片锁仅在基准证明争用后进行；`lograte` 按调用点评估保持 per-counter 原子。微开销项无实测收益允许关闭不改。

**验收/门禁**：alloc/op、B/op、GC/RSS 与 10k/20k p99 回归；协议 golden/fuzz 不变；race/faultinject、100% 覆盖、泄漏门禁；`go test` 全通过。

**风险/回退**：空帧/编码顺序/错误语义兼容风险——golden/fuzz/契约测试与开关回退；零拷贝 view 风险——先内部 view + 复制边界单测/race，保留原拷贝路径开关；缓冲回收需内存基准；配置/API 默认不变。

### PRF-4b：回调、关闭、TLS 与配置热路径（PF-03 / PF-12）

**目标**：降低回调、关闭、TLS、配置快照与空间模式解析热路径的锁/阻塞/克隆成本，保持协议 wire、公开 API、默认同步语义与停止/关闭契约。

**涉及文件**：`client.go`、`server.go`、`callback_control.go`、`stop_notify.go`、`tls_server.go`、`internal/config/config.go`、`space_adapter.go`、`docs/design/lock_graph.json`。

**修改要点**：

1. **PF-12 回调/关闭/TLS/配置**：`callbackController` 改 `atomic.Pointer` 无锁快路径（仅初始化加锁，处理 close/初始化竞态）；OnConnect/OnAuth 超时残留 goroutine/residual 配额可控回收或隔离；stopNotify 终端/错误队列改 ring/分片、锁外派发降低 pickErrorLocked 搬运，必须保持同客户端串行、FIFO 与终端优先；reportError 500ms 等待改可配置/异步选项（保持默认语义评审）；`finishCloseAfterPanicLocked` 先快照空间后锁外退出，退出前复核 token/版本；`tls_server.go` 证书槽纯原子读；连接共享不可变配置快照/证书解析缓存（随 config generation/cert reload 失效）；空间模式固化原子值；`callbackCfgMu` 改原子指针；`JoinSpace` 全局 `relMu` 细化/缩短临界区并同步更新 lockgraph、确认 Manager 事务不变量。
2. **PF-03 关闭/写路径锁**：配合 PRF-4a 合并写循环在途预算锁与关闭路径持锁遍历问题（`finishCloseAfterPanicLocked` 等），保持停止/关闭/排空语义。

**验收**：握手/关闭延迟、锁等待、alloc/GC/RSS、10k/20k p99 回归；race/faultinject、lockgraph、100% 覆盖、泄漏门禁；关闭回调/错误上报语义与顺序测试。

**风险/回退**：关闭/回调顺序与锁序风险——faultinject/race/锁图回归；`atomic.Pointer` close 竞态测试；缓存失效版本号；回退可 revert 或内部开关（新增公开配置须定义默认值并 100% 覆盖）。

### PRF-5：异步广播与 Writer 池深化（PF-07 / PF-08）

**目标**：在 opt-in 路径上解决高频调度/认证/慢消费者隔离边界，默认仍保持关闭，不改变拒绝/超时/FIFO 语义。

**涉及文件**：`space_async.go`、`space_async_auth.go`、`writer_pool.go`、`internal/broadcaststate/hub.go`、相关配置/测试、慢消费者与池压测脚本。

**修改要点**：

1. **PF-07**：认证改固定 worker 池 + 集中定时/超时轮（保留默认 4 槽位、范围 1–64 与 `ErrSpaceBroadcastAuthCapacity` 语义或走变更评审）；分片队列改 ring/head 指针，单次出队 O(1)；批处理结果聚合减少锁/分配。
2. **PF-08**：writer 池采用快慢客户端队列/优先级与老化限额、慢写驱逐/排队隔离（避免简单独立慢池导致 worker 翻倍）；按分片独立 wake channel 减少共享唤醒（**已在本轮工作树实现**：`writer_pool.go` 每分片容量 1 wake channel、仅目标分片 worker 监听、弹出剩余 token 补唤醒、溢出 worker 存在时全局唤醒，保留 50ms 补位节拍与 maxOverflow 上限，`writer_pool_sharded_wake_test.go` 覆盖；默认仍关闭）；溢出从固定 50ms 轮询改事件驱动/按待处理比例补位（第三批已实现事件驱动单次 timer，仍保留 50ms 补位节拍）；阻塞写不可抢占，写入 writeTimeout/SLO 边界说明；默认仍 `writer_pool_enabled=false`，batch 默认值由基准决定（当前 32 保留）。
3. 批处理/慢消费者矩阵脚本补充默认/池对照，验证 CoalescedWakes、fast/slow p99、队列满/强制关闭/清理归零（**本轮工作树增强**：`run_slow_consumer_matrix.py --write-model {pool,perconn,both}`，默认 pool 16 组兼容，both=32 组默认/池对照，summary/report 记录 `write_model`；周期门禁 `run_perf_gate.py` 默认/pool4 10k/20k 对照）。

**验收**：慢消费者 0/1/5/10% × workers 1/4/8/16 矩阵 PASS；10k/20k Tier A/B 达到冻结口径，未达标项进入显式跟踪清单并披露边界（如 fast 瞬态 p99 1.8–4.7s），不得以记录边界替代强制门禁；fast cohort p99 不劣化、无错误/泄漏/关闭写错误；race/faultinject/100% 覆盖；默认路径回归检查通过。

**风险/回退**：队列公平/FIFO 饥饿、认证拒绝语义变化、溢出 worker 泄漏；保留原调度/旧 50ms watchdog 开关可回退；慢消费者语义需与产品/SLO 评审确认。

### PRF-6：connect 客户端、观测导出与签核收尾（PF-11 / PF-14 / PF-03 connect 深化）

**目标**：降低 connect 大规模连接/重连/管理锁成本，补齐默认观测与独立签核流程，完成文档一致性收尾。

**涉及文件**：`connect/client.go`、`connect/reconnect.go`、`connect/async_send.go`、`connect/clientServer.go`、`prometheus/*`、`scripts/loadtest/*`、`.github/workflows/*`、`docs/performance/*`、`README.md`、`docs/README.md`。

**修改要点**：

1. **PF-11（6a）**：`clientServer` 的 GID/pending 使用集合索引、Clients 分片（兼容导出 `Clients` 切片并处理 GID 复用清理，可回退单锁）；重连复用不可变配置快照（随 config generation/证书重载失效，每次重建会话但避免深拷贝/证书解析）；连接共享/集中时间轮与共享写池仅作为 `SendQueue` opt-in 增强；断线会话 outbox 若提供必须显式 opt-in 并说明重复/幂等语义；保持默认每连接读/心跳 2 协程与同步 Send 契约。
2. **PF-14 默认导出（6b）**：`metricsadmin` 已默认合并 WriterPoolMetrics，需明确默认 `MetricsText/Handler` 与 `metricsadmin` 的差异；按 PRF-2 决策评估将 `WriterPool*`、`SpaceManagerShadowMismatches`、广播阶段耗时合入默认端点或 metricsadmin/显式挂载，保留关闭开关与 unit/覆盖测试；广播阶段耗时/队列指标已接入 `metricsadmin` 的 `broadcast_metrics` 开关（见 §9 第 7 项/§10）；默认端点是否合入仍按 PRF-2 决策评审；输出字段文档与告警建议（更新 observability 文档）。
3. **签核与证据（6c）**：独立 driver 主机/真实网络/TLS/Nginx/目标硬件登记表与签核模板；保存命令、硬件指纹、原始报告；未签核不宣称外部 SLA。收尾更新 `CHANGELOG`（若需要）、文档索引、`releasecheck` 与阈值变更记录；签核作为独立轨，不作为 6a/6b 代码批次完成门禁。

**验收**：6a：连接 10k/50k 规模下 goroutine/RSS/重连风暴/Stop 耗时相对 PRF-1 基线改善或明确记录边界（不设无依据硬阈值）；lockgraph/race/faultinject/100% 覆盖通过。6b：经决策合入的默认端点或 metricsadmin/显式挂载可见关键 SLO 指标，开关/覆盖测试通过，默认导出范围与文档一致。6c：签核材料保存并分别标注待签核/已完成；`releasecheck` 通过；文档同步。

**风险/回退**：clientServer 分片复杂度/兼容风险——保留单锁回退与并发测试；默认导出新增指标可能影响兼容/开销——提供关闭开关并 benchmark 计数成本；签核依赖外部资源——先交付模板与本地证据，不将未完成项写成 PASS。

---

## 3. 验收与度量体系

| 领域 | 指标 | 验收方式 | 说明 |
|---|---|---|---|
| 默认路径性能 | 广播/端到端 p50/p95/p99、写等待/写完成、锁等待/扫描耗时 | PRF-1 双基线对比，周期任务/自托管 | 不设单样本时间门禁；N100 内部口径 |
| 写池/慢消费者 | Tier A/B/C 对应分位、fast/slow p99、拒绝率、CoalescedWakes、队列满/强制关闭 | 矩阵 0/1/5/10% × workers；关闭排空 | 50k 仅容量证据无延迟承诺 |
| 资源与分配 | alloc/op、B/op、GC/RSS、goroutine、timer 数、Fd、driver 内存 | benchmem/benchstat、长稳/压测、pprof | 与 PRF-1 基线/固定样本对比 |
| 正确性与并发 | race、faultinject、leak、协议 golden/fuzz、关闭/预算/所有权不变量 | 每批必跑 | 门禁不降级 |
| 配置/契约 | 默认值/校验/Clone/模板/profile 契约、100% 覆盖率 | 配置与契约测试、releasecheck | 默认化必须有书面决策 |
| 锁序 | lockgraph nodes/edges/unresolved、`-check` 基线一致 | 锁变化批次更新 JSON | 157 unresolved 为 L6 后基线需跟踪（历史基线 143） |
| 观测 | 默认指标导出字段、告警阈值、采集验证 | unit/e2e、文档同步 | 默认导出变更提供回退开关 |
| 签核 | 独立 driver/目标硬件/真实网络报告、阈值变更记录 | 模板+归档+评审 | 非本计划内自动完成，需外部资源 |

**原则**：无实测不算达成；未过门禁不翻默认；每批独立提交/回滚；证据随提交归档；静态报告数值仅作参考。

## 4. 风险与回退

- **兼容/默认行为**：v2 公开 API、协议 wire、默认同步发送/默认 opt-in 关闭状态保持；默认化仅在 PRF-2 决策后另行提交；每批预留开关或可 revert 提交。
- **锁与并发**：广播/心跳/空间/注册表/关闭路径改动严格遵循既有锁序；任何锁新增/变化更新 `docs/design/lock_graph.json` 并重跑 `-check`；race/faultinject/泄漏测试必须全过；无法解析的 157 unresolved 需持续跟踪，不将其当作证明。
- **100% 覆盖率**：新增/迁移测试跟随 owner 分层，不移除门禁；如遇不可达防御分支，需记录理由走既有覆盖率治理流程。
- **性能测量风险**：同机 driver/server 争用、采样锁、单样本/噪声、历史结果不可比；通过 PRF-1 的分层门禁/benchstat/独立 driver 降低；保留旧结果口径说明。
- **静态推断风险**：PF-01/02/03/04/09 等含静态分析结论，实测量级可能不同；PRF-1 基线先行；无收益项（尤其 PF-10 微开销/PF-04 条件项）允许关闭不改。
- **文档/证据漂移**：阈值/口径/索引/说明统一由 releasecheck + 文档评审同步；SLO 口径矛盾已于 2026-12-30 由 PRF-1 统一（见 `slo_decision_2026-12-29.md` §8/§9），后续阈值变更须按 SLO §8 流程留档评审；不将未签核证据写成外部承诺。

## 5. 待决策项

1. 默认路径战略：writer 池/心跳索引/Map 分片/异步广播是否以及何时默认化（需 PRF-1 证据 + 兼容评审）。
2. `shared_payload_single_charge` 是否默认开启（需预算/内存联测与 v2 默认化评审）。
3. 默认 Prometheus 导出是否合入默认端点（性能开销/兼容/告警）或仅 metricsadmin 默认开启。
4. 连接断线会话 outbox 是否作为 opt-in 能力、幂等/重复语义与存储上限。
5. 独立 driver/目标硬件/真实网络资源与正式签核负责人/窗口。
6. 阈值冻结基线、benchstat 样本与环境标准；SLO 口径统一已于 2026-12-30 由 PRF-1 完成（见 `slo_decision_2026-12-29.md` §8/§9）。

## 6. 问题追踪矩阵

| 问题 | 批次 | 主要涉及 | 验收指标/证据 | 状态 |
|---|---|---|---|---|
| PF-01 广播 O(N)/全局锁 | PRF-3 | `space.go`、`space_adapter.go`、`spacemanager` | 广播 p99/锁等待/成员不变量 | 已实施（2027-01-01 工作树未提交）：`internal/spacemanager` 32 分片（`Manager.mu` 协调跨空间/反向索引/父子关系，`spaceShard.mu` 承担读路径），新增 `CheckMembers` 批量复核，`space_adapter.go`/`space.go` 广播回调批量复核与版本回退精确路径；新增 `internal/spacemanager/pf01_sharding_test.go`、`pf01_batch_recheck_test.go` 等测试 |
| PF-02 心跳 legacy/读路径开销 | PRF-3 | `heartbeat_index.go`、`client.go` 读路径 | 扫描 O(1)/轮询成本/注册 p99 | 已实施/默认化（2027-01-01 工作树未提交）：`heartbeat_scan_mode` 空值默认归一化为 `index`（显式 `legacy`/`shadow` 仍可用，回退显式设 `legacy`）；add/remove 常规与 compat 均不可变快照 + 目标 shard 锁，token 耗尽重建使用 journal/锁外 build/写锁 swap；新增 `heartbeat_index_lock_opt_test.go`/`heartbeat_index_lock_split_test.go`/`heartbeat_index_lock_opt_test.go`；完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）；P4 旧路径删除按提案判据未执行（见 `design_reviews/pf02_heartbeat_lock_split_review_2027-01-01.md`） |
| PF-03 写路径锁链/阻塞 I/O | PRF-4a/4b（PRF-6a connect 深化） | `client.go`、`connect/client.go` | 写/等待分位、默认/池双轨、无持锁 I/O | 部分实施（2027-01-01 工作树未提交）：connect opt-in `WriteEngineMode=single_writer` 单写引擎（唯一 writer owner，同步 Send 等待真实写结果、AUTH 先于业务数据、Ping/Pong/心跳/owned 同队列，写失败关闭连接；ctx 取消区分未发送/可能已写 `ErrSendMayHaveBeenWritten`）、`WritePool`/`NewSharedWritePool` 与 `TimerScheduler`/`NewTimerScheduler` 已实现；默认仍 legacy/同步语义，未改默认写路径；新增 `connect/pf03_pf11_impl_test.go` 等 |
| PF-04 全局预算/共享计费 | PRF-3（条件项） | `metrics.go`、`claims.go`、`client.go` | 启用条件下 CAS/预算平衡与 anomaly | 已实施/默认化（2027-01-01 工作树未提交）：全局排队预算计数 16 分片 + 64KiB 批量 credit（`budgetMu`/`budgetShards`，精确 limit/守恒/异常语义）；`shared_payload_single_charge` 默认 true（JSON 显式 false 或 Go `SharedPayloadLegacyBilling=true` 回退旧逻辑；新增显式 `shared_payload_legacy_billing` 默认 false）；仅在 `max_total_queued_bytes>0` 时影响实际预算口径；新增测试/契约同步 |
| PF-05 单分片 Map/注册表 | PRF-3 | `concurrentmap`、`server.go`、`registry.go` | 注册/清理吞吐、锁等待 | 已实施/默认化（2027-01-01 工作树未提交）：`server_clients_shards` 默认 16（2 的幂 1..64；JSON 显式 0 或显式 1 回退单分片，Go 零值 0 不可区分请用 1）、`ws.NewMap` 默认 16 分片（`NewShardedMap(0/1)` 或零值 Map 回退单分片）；`internal/registry/registry.go` 固定锁序 `mu -> tokensMu -> resMu` 多锁域、`TokenInUse` 单锁读快路径；新增默认契约与 `internal/registry/registry_multilock_test.go` |
| PF-06 默认配置/开关治理 | PRF-1、PRF-2 | `internal/config`、profile、docs | 决策表/诊断/profile 契约 | 部分实施：PRF-2 启动性能形态诊断（`startup_profile.go`，仅诊断输出）已实现；2026-12-31 默认化候选 NO-GO 为历史决策，2027-01-01 用户授权工作树实施已翻转 `heartbeat_scan_mode=index`、`shared_payload_single_charge=true`、`server_clients_shards=16`/`NewMap` 16、`on_connect_combined_quota=true`（均提供显式回退，详见 §11.2 与 `prf2_defaultization_decision_2026-12-31.md`）；生产 shadow/外部签核与固定证据仍待补，不伪造 PASS |
| PF-07 异步认证/队列 | PRF-5 | `space_async_auth.go`、`space_async.go` | 拒绝率/认证延迟/O(1) 出队 | 已实施（2027-01-01 工作树未提交）：auth 请求固定 worker 池（FIFO）、结果收敛聚合/单次 settle 与按 deadline 的最小堆集中超时轮（单共享 timer），保留槽位/残留/容量拒绝/fail-closed 语义；默认 `space_broadcast_async_enabled` 仍 false；新增 `space_async_auth_pool_test.go`/`space_async_auth_opt_test.go` 等 |
| PF-08 Writer 池隔离/调度 | PRF-5 | `writer_pool.go` | 慢消费者矩阵/Tier A/B/清理 | 已实施（2027-01-01 工作树未提交）：`writer_pool` 启用时默认新快慢队列/优先级（连续 8 个快配额或慢队首老化 200ms）/老化/慢写驱逐（400ms 或慢队列容量 64 满驱逐排队 token，不抢占在途写；内部 `legacyPolicy` 保留旧 FIFO 回退，公开配置不暴露）；`writer_pool_enabled` 默认仍 false；新增 pf08/fairness/faultinject/activeMu 测试，`activeMu` 入 lockgraph |
| PF-09 分配/拷贝/缓冲 | PRF-4a | `client.go`、`space.go`、`protocol`、`clientstate` | alloc/op、B/op、RSS/GC、golden/fuzz | 部分实施（2027-01-01 工作树未提交）：`internal/protocol` 新增 `DecodeFrameView`、`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`（独占租约/重复 Release 防二次 Put/回退独立分配），`internal/framepool` 增加来源跟踪与防重复 Put；新增 `internal/protocol/pf09_view_pool_test.go`、`internal/framepool/hardening_test.go` 与基准；**默认 API 自动接入未启用**，安全拷贝边界保持 |
| PF-10 协议/事件/日志热路径 | PRF-4a | `protocol_codec.go`、`internal/protocol`、`logsample` | 微基准/事件延迟、fuzz；无收益可关闭 | 部分实施（2027-01-01 工作树未提交）：`internal/protocol` DecodeFrameView/池化 API 与 FramePool 加固已实现（默认自动接入未启用）；`internal/logsample` 采样状态改 16 分片锁（新增 `pf10_lock_bench_test.go`）；既有事件名/JSON/安全标记优化保留；默认 DecodeFrame 视图/FramePool 自动接入仍不启用 |
| PF-11 connect 协程/重连/clientServer | PRF-6a | `connect/*` | goroutine/RSS/重连风暴/Stop | 已实施/默认化（2027-01-01 工作树未提交）：`closingGID` 16 分片 + `clientIdx` O(1) 快路径（外部修改回退线性扫描）；新增 opt-in `ClientsRegistryMode=rcu` 16 分片 copy-on-write 不可变快照客户端集合（`AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，公开 `Clients` 保持兼容投影）、`SharedWritePool`/`TimerScheduler`/`disconnectOutbox`（默认 legacy/同步；outbox `Size` 64/`MaxBytes` 1MiB/reject/至少一次）；新增 connect 测试；默认仍 legacy |
| PF-12 回调/关闭/TLS/配置 | PRF-4b | `callback_control.go`、`stop_notify.go`、`tls_server.go`、`config` | race/faultinject/锁等待/握手延迟 | 已实施/breaking（2027-01-01 工作树未提交）：移除/私有化 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter.BindServer` 为唯一路径（全仓 Go 引用迁移）；`on_connect_combined_quota` 默认开启（JSON false 或 Go `on_connect_combined_quota_legacy=true` 回退旧分开检查；breaking：超时残留占用同一配额）；新增 `client_error_report_mode` 默认 sync、显式 async 复用服务端有界错误队列；`client_error_report_wait_timeout_ms` 默认 500；`joinSpace` relMu 细化保留；新增 binary/on_connect/report_error 测试 |
| PF-13 验证门禁/默认路径脱节 | PRF-1 | `.github/workflows`、loadtest、docs | 双基线与门禁可复现/预算 | 部分实施（2027-01-01 工作树未提交）：`performance-periodic.yml`+`run_perf_gate.py` 周期 10k/20k 默认/pool4 对照与慢消费者矩阵、`check_loadtest.py --role {all,server,client}`、矩阵 `--write-model both/perconn`、nightly awk 加固、CI/release 测试守卫、新默认契约断言；固定实跑证据/归档与外部评审仍待补 |
| PF-14 阈值/观测/loadtest/导出 | PRF-1、PRF-6b/6c | `slo_decision`、`scripts/loadtest`、`prometheus` | 口径统一/导出/签核模板 | 部分实施（口径统一与冻结/跟踪记录、loadtest 分片直方图与 `WriterPoolEnabled` 统计、metricsadmin `broadcast_metrics` 与可选 `callback_metrics`（nil 默认 false/显式 true）开关、可观测性/README 文档同步、PRF-6c 独立签核模板（`--role client`/`--role server`/0% none/§4.2–§4.5 跨主机拆分与 `SERVER_PID`/rc/perconn-pool4 对照/证书轮换/Nginx/manifest；生产 shadow/灰度执行清单已补至模板 §4.6（2027-01-01 文档修订））待外部签核；默认导出决策/实际外部签核未完成） |

## 7. 说明

- 本方案为静态审查与既有证据交叉核对形成的整改草案；所有批次均需在实施前补充 PRF-1 基线/实测数据并经过评审；不改变既有 SLO 数值承诺与对外签核边界。
- 相关架构背景与功能正确性问题见 [`design_issues_report_round6.md`](../design/design_issues_report_round6.md)；性能问题清单见 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)。


## 8. 实施进展（2026-12-30，首批 PRF-4a/4b 低风险子集）

**已完成（首批 2026-12-30，本地提交前验证通过；后续批次见 §9/§10/§11；不改变默认配置、公开 API、协议 wire 与锁图基线）**：

1. **PF-10 auto 锁定快路径**（PRF-4a）：根包 `protocol_codec.go` 与 `connect/protocol.go` 在 auto 已锁定 v2 后直接解码，仅在解码失败时回退 `DetectCodec`，保持短帧/版本混用/非法帧错误优先级；connect 增加覆盖成功/短帧/锁定 v1 解码错误测试。
2. **PF-09 入队去逃逸**（PRF-4a）：`enqueueQueuedLocked` 改为返回值 + `release` 标志，调用方按值归还预算，消除 `&msg` 导致 `outboundMessage` 逃逸；既有预算/队列/关闭/租约语义与测试保持不变。
3. **PF-12 TLS 证书槽原子读**（PRF-4b）：`serverCertificate` 直接 `atomic.Pointer.Load()` 读取证书槽，移除每次 TLS 握手 `tlsReloadMu.Lock()`；证书写路径仍由该锁串行化。
4. **PF-12 callback controller 无锁快路径**（PRF-4b）：`Server.callbackCtrl` 改为 `atomic.Pointer`，已创建后回调路径无锁读取；仅首次初始化/关闭标记持 `callbackControlMu`，Stats 同步改为原子读取。

**验证结果**：

- `go test -count=1 ./...`、`go test -race -count=1 -timeout=5m -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -timeout=12m ./...` 全部通过。
- 根包/connect 覆盖率 100%；`go vet ./...`、`gofmt`、lockgraph `-check`（历史批次当时基线 80 节点 / 42 边 / 143 未解析，基线未变化；当前工作树基线 119 节点 / 103 边 / 197 未解析（100/56/157 为历史））、`releasecheck` 通过。
- 本地微基准（单次 100ms，仅指示）：`BenchmarkSpaceSendAllLogicalEnqueue100` 从基线约 39,219 ns/op、101 allocs/op 降至约 32,651 ns/op、1 allocs/op（噪声/机器差异存在，非正式 benchmark 证据）。
- 以上验证均为本地验证声明，原始测试/覆盖率/基准日志未归档到仓库（L12）。

**截至首批（2026-12-30）未实施**：PRF-1 双基线/CI 门禁、PRF-2 默认化决策、PF-01/02/03/05、PF-09 其余项、PF-12 其余项、PRF-5、PRF-6；后续第二/三批与评审后进展见 §9/§10/§11，仍按本方案基线与评审推进。

## 9. 实施进展（2026-12-31，第二批并行子代理低风险子集）

**已完成（提交 `4dc95d4` / 文档 `27fe31d`，本地验证通过；不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线；所有改动均带新增测试）**：

1. **PRF-1 / PF-13/PF-14 门禁与口径治理**：`scripts/loadtest/main.go` 延迟存储改为 8 分片有界直方图并合并汇总（输出 JSON/分位口径不变）；`nightly.yml` 增加默认 perconn 与 pool4 的 1k 对照 smoke 及完整性/0 错误/空间与连接清理归零/goroutine 与 FD 回落检查（无延迟时间断言）；`check_loadtest.py` 增加可选清理回落检查参数；`slo_decision_2026-12-29.md` 统一 50k 口径并补充阈值冻结/变更记录与既有未达标边界跟踪清单（不修改既有 SLO 数值承诺、不新增测量）。
2. **PRF-3 / PF-02、PF-05**：`client.go` 读路径增加连接/状态/认证单次锁快照；读截止缓存仅用于未认证绝对认证截止去重与 `idle<=0` 清除路径，已认证 `idle>0` 每次读前重新下发 `now+idle`（§11 H1 修正缩短空闲窗口问题）；`server.go` `cleanupClosedClients` 扫描改读锁并按 64 条分批写锁删除，保持 owner 复核/CompareAndDelete/索引不变量；`space_adapter.go` 空间诊断模式原子缓存与单次 owner/name 快照。
3. **PRF-4a / PF-09、PF-10**：`space.go` `SendAll`/`SendData` 改为预留帧头单次编码封帧，保持 v1/v2 分组、jsonMarshal 注入、编码先于成员快照与错误顺序，成员快照缓冲按高水位收缩；`internal/protocol/event.go` 事件名校验改字节扫描；`internal/logsample/logsample.go` 安全日志标记改无分配 ASCII 折叠匹配（保留非 ASCII 语义）。
4. **PRF-4b / PF-12**：`stop_notify.go` 错误队列改环形缓冲/墓碑删除 O(1) 均摊并保持同客户端 FIFO 串行与终端优先；`client.go` `finishCloseAfterPanicLocked` 改为锁内快照、锁外退出空间并按 token 复核；`space_adapter.go` 模式缓存如第 2 项。
5. **PRF-5 / PF-07（opt-in）**：`space_async.go` 分片队列改头指针 O(1) 均摊出队（FIFO/批处理/清理语义保持）；`space_async_auth.go` 认证请求由 2 goroutine+timer 改为单回调 goroutine + `AfterFunc`/同步中止，经 `claimSettle` 保证单次收敛，保留认证槽位/拒绝/超时/残留/策略版本语义。
6. **PRF-6a / PF-11（connect）**：`connect/clientServer.go` GID/pending 改集合索引（O(1) 查询/去重，公开 `Clients` 直接修改时惰性重建，保持锁序与 Stop 语义）；`connect/session_config.go` + `reconnect.go` 重连复用不可变会话配置快照（每次仍创建独立会话状态；Dialer/TLS/握手头构造时深拷贝，配置/证书变更需重建 ReconnectClient）；`connect/client.go` 抽离 prepared 构造路径并同步 GID 索引。
7. **PRF-6b（部分）**：`prometheus/metricsadmin` 增加 `broadcast_metrics` 开关（nil 默认开启）并合并广播阶段耗时/队列 opt-in 指标；不改变默认 `prometheus.MetricsText/Handler` 导出边界。

**验证结果**：

- `go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=10m -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -timeout=15m ./...` 全部通过。
- 逐包 100% 覆盖率门禁全部通过（含根包、connect、internal/protocol、internal/logsample、prometheus、prometheus/metricsadmin、scripts/loadtest）。
- `gofmt`、`go vet ./...`、lockgraph `-check`（历史批次当时基线 80 节点 / 42 边 / 143 未解析，基线未变化；当前工作树基线 119 节点 / 103 边 / 197 未解析（100/56/157 为历史））、`releasecheck`、`git diff --check` 通过。
- 本地指示性基准：`BenchmarkSpaceSendAll*` 无 alloc 回归；`BenchmarkClientWriteLoopLoopback` 约 497–520 ns/op 降至 473–487 ns/op（单机噪声存在，非正式性能证据）。
- 以上验证均为本地验证声明，原始测试/覆盖率/基准日志未归档到仓库（L12）。

**截至第二批未实施（需评审/基线后推进，第三批进展见 §10）**：PRF-2 默认化决策、PF-01 广播锁链/Manager 分片、PF-02 心跳索引默认化与全局锁、PF-03 connect 同步写锁/超时策略、PF-04 条件预算、PF-05 默认分片/注册锁域拆分、PF-08 writer 池隔离、PF-09 零拷贝/缓冲池深化、PF-12 OnConnect/Auth 残留与 JoinSpace relMu 细化、PF-07 固定 auth worker 池/分片唤醒、PRF-6 其余观测导出决策与独立签核；默认值/公开语义/协议/锁结构变化均未在本批引入。

## 10. 实施进展（2026-12-31，第三批并行子代理检查与实施）

**已完成（代码提交 `fec2e84` / 文档 `b911f6f`，本地验证通过；不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线；所有代码改动均带测试）**：

1. **PF-01 / PF-12 空间广播与适配器**：`space.go` 广播按已统计 v1/v2 数量分流，全 v2 直接封帧且取消双分组切片分配，混合分组单次分配；成员快照与发送策略在同一 `SpaceMutex` 读锁内获取；`broadcastMemberState` 经 `adapter.memberStateFor` 在单次 `adapter.mu` 读锁内完成版本 shadow 比对与精确成员复核；`space_adapter.go` 快照仅清理收缩尾部/分离旧缓冲，单播校验在客户端锁内读取状态/认证。
2. **PF-02 心跳索引**：`heartbeat_index.go` legacy 清理目标按 64 条分批获取写锁删除（锁内 owner 复核/CAS 保持）；`heartbeatHealthCheck` 在 `heartbeatIndexMu` 读锁内快照索引结构/兼容集合后释放该锁，再在 `ServerMutex` 读锁内校验 live Map；`internal/heartbeat.SetDiff` 预分配结果 map。
3. **PF-08 Writer 池（opt-in）**：`writer_pool.go` 分片仅在 ready 空→非空时唤醒并在弹出一个后若仍有剩余补发唤醒；溢出 watchdog 改事件驱动单次 timer（仅 pending/基础 worker 全忙/接近或达到软时间片时设置），空闲与额度满时等待 enqueue/任务开始/溢出退出通知，保留原 50ms 逐个补位节拍与 maxOverflow 上限。
4. **PF-04 条件预算**：`internal/serverstate/metrics.go` 全局保留 CAS 路径将 `size>limit` 与 `limit-size` 边界提到循环外；`internal/budget/claims.go` `Release` 改单原子 `Or` 并据旧值判断重复释放，`Acquire` 容量为 0 快速返回；保持单计数器原子边界/异常语义与共享单次计费默认关闭。
5. **PF-09 / PF-10 协议编解码**：`internal/protocol/encode.go` `appendJSONString` 单遍直写 JSON 转义/HTML 安全转义/U+2028/U+2029 与安全 UTF-8，仅非法 UTF-8 回退标准库（逐字节 parity 测试）；`event.go` 单次 Decode 后用 `InputOffset` 快检尾随空白，仅存在非空白尾随内容才二次 Decode 保留原错误分类；`protocol_codec.go` `encodeJSONFrame` 按目标协议预留匹配帧头长度，消除 v1 左移拷贝。
6. **PF-03 / PF-11 connect**：默认同步写与 async 写路径移除写成功后冗余 `SetWriteDeadline(time.Time{})`（写前仍每次刷新截止，网络写仍在 sendMutex 内）；`connect/protocol.go` v1/v2 锁定协议状态与心跳帧在连接间不可变共享（auto 锁定仍按连接推进）；默认无状态回调改共享函数；新增 `pf03_connect_test.go` 覆盖 deadline、共享回调与协议状态复用。
7. **PF-12 回调/配置/关闭**：`callback_control.go`/`client.go` 入站 Sequencer 增加 `atomic.Pointer` 初始化后无锁快路径；OnConnect/OnAuth 槽位与在途计数改单 `atomic.Bool` CAS 幂等回收；`server.go` Start 曾发布 OnBinaryMessage 原子快照，评审 M1 后已撤销并恢复每消息 `callbackCfgMu` 读取（未发布非 nil `SetOnBinaryMessage` 快照时保持启动后直接更新字段语义；本轮工作树另增 `SetOnBinaryMessage` 原子快路径，混用语义见 §11.1 第 11 项）；`stop_notify.go` 终端队列同步改环形缓冲；`client.go` 客户端配置快照轻量克隆（复制公开切片、不重复克隆/解析客户端不读取的 TLSCert 缓存）。
8. **PF-09 缓冲与 FramePool**：`internal/clientstate/outbox_queue.go` 低水位自动收缩环形缓冲、去 `%` 取模、`Cap()` 加锁修复与 `Recv()` 惰性切换竞态；`internal/framepool/framepool.go` 新缓冲分配移至锁外并保持统计提交语义；`owned_payload.go` `abortOwnedCallback` 直接复用锁外 panic 隔离释放，去掉错误路径租约分配。
9. **PF-05 注册表与并发 Map**：`internal/registry/registry.go` `mu` 升级为 `RWMutex`（同一锁节点，只读路径 RLock，TokenInUse 保留排他锁），Snapshot/SnapshotState 锁内复制后锁外排序，Remove/CompareAndDelete 命中后才修复 token 索引；`internal/pkg/concurrentmap/map.go` `SnapshotInto` 直连实现、取锁前清理旧可见缓冲，保持原子快照与单分片默认语义。
10. **PRF-2 / PRF-6b / PRF-6c 治理文档**：新增 `docs/performance/prf2_defaultization_decision_2026-12-31.md`（默认化决策表草案，明确无默认翻转获批）与 `docs/performance/prf6c_signoff_template_2026-12-31.md`（独立 driver/真实网络/TLS/Nginx/目标硬件签核模板，状态待外部签核/未完成）；同步 `observability_monitoring_2026-12-29.md`（metricsadmin `broadcast_metrics` 开关与默认导出边界）、`evidence_boundaries_2026-12-29.md`、`README.md`/`docs/README.md` 索引与 `CHANGELOG.md` Unreleased。
11. **集成修正**：`scripts/loadtest/main.go` `recordBroadcastReceipt` CAS 重试分支改为 `else` 结构移除不可确定覆盖的 `continue` 语句，使 `scripts/loadtest` 逐包 100% 覆盖率门禁稳定。

**验证结果**：

- `go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=10m -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -timeout=15m ./...` 全部通过。
- 逐包 100% 覆盖率门禁全部通过（含根包、connect、internal/protocol、internal/registry、internal/pkg/concurrentmap、internal/clientstate、internal/framepool、scripts/loadtest 等）。
- `gofmt`、`go vet ./...`、lockgraph `-check`（历史批次当时基线 80 节点 / 42 边 / 143 未解析，基线未修改；当前工作树基线 119 节点 / 103 边 / 197 未解析（100/56/157 为历史））、`releasecheck`、`git diff --check` 通过。
- 本地指示性结果：`internal/protocol` JSON 字符串直写通过 256 单字节 + 多字节/非法 UTF-8 与 `encoding/json.Marshal` 的逐字节 parity 测试；短时 `go test -fuzz` 针对编解码/事件解析通过。此前无可复现 Benchmark/负载的 JSON 直写对比数值已移除（L9）。
- 以上验证均为本地验证声明，原始测试/覆盖率/fuzz 日志未归档到仓库（L12）。

**仍未实施（需基线/评审或产品语义确认）**：Manager/广播 Manager 分片与跨成员批量复核、心跳索引默认化与全局 `heartbeatIndexMu` 拆分、默认分片/注册表多锁域拆分、connect 持锁网络写与慢写策略与 `Clients` 分片、共享写池/集中时间轮/断线会话 outbox、全局预算计数分片/共享单次计费默认化、writer 池快慢隔离/慢写驱逐（分片独立 wake channel 已在 §11.1 工作树实现）、协议帧零拷贝与 FramePool 自动接入、OnConnect/OnAuth 超时残留 goroutine/residual 配额隔离、callbackCfgMu 全量移除（`SetOnBinaryMessage` 原子快路径已实施；需同步 `router.go`、公开字段私有化/API 迁移）、reportError 异步策略（可配置等待已完成但异步策略未做）、默认 Prometheus 端点导出决策、默认化评审与独立外部签核；`JoinSpace relMu` 细化、固定 auth worker 池、connect `closingGID` 分片、心跳 add/remove/rebuild 快照与 Registry `TokenInUse`/索引读路径已作为部分实施记录在 §11.1，仍有上述剩余项。

## 11. 评审后修复（2026-12-31，针对 `performance_implementation_review_2026-12-31.md`）

**前期评审修复已提交（代码 `0b8fb82` / 文档 `0764c74`）；本轮 L4 行为测试补强、L6 connect 纳入 lockgraph 与文档更新已提交于 `e24faca`（当前 HEAD）。当前工作树另含未提交的本轮实现/修复：PRF-2 启动性能形态诊断、PRF-1 周期性能门禁/脚本增强、PF-08 分片独立 wake channel、PRF-5 矩阵 `--write-model both/perconn`、PRF-6b `metricsadmin` 可选 `callback_metrics`、nightly 多包 geomean 校验加固、L2 panic 解锁回归测试、测试断言补强、loadtest `WriterPoolEnabled` 统计口径与文档同步等（见 §11.1），不将“工作树无待提交改动”作为状态断言；不改变默认配置、公开 API、协议 wire，L6 后锁图基线刷新为 97 节点 / 53 边 / 157 未解析（当时工作树随 `closingGIDShard.mu` 刷新为 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197））**：

| findings | 修复摘要 | 证据 |
|---|---|---|
| H1 读空闲超时缩短 | `client.go` 已认证 idle>0 路径每次读前重新下发 `now+idle`，去掉 `idle/2` 阈值复用；保留 auth 绝对截止去重与 idle<=0 清除缓存 | `review_fix_root_test.go` 真实 websocket 时序测试；root 定向 race/faultinject 通过 |
| H2 connect GID 索引兼容 | 索引未命中/签名变化/owner 缺失回退扫描并校正；索引命中校验仍属当前 `Clients`；外部移除后清理候选/归属，多 Server 仅清本 Server owner；新增场景 A/B、中间元素替换、GID 复用、多 Server、并发重建测试 | `connect/review_h2_l5_l7_l8_test.go`；connect 100% 覆盖、race/faultinject 通过 |
| M1 OnBinaryMessage 快照 | 撤销 Start 快照与 `callbackOnBinary` 快路径，恢复每消息 `callbackCfgMu` 读取，启动后替换/置 nil/从 nil 设置均生效；同步修正 plan/prf2/CHANGELOG 声明 | `callback_close_opt_test.go` 行为测试更新 |
| M2 space_async heads 兼容 | `ensureQueueHeadLocked` 按 shard 补零扩容，`setQueueHeadLocked` 各分支回写 head；新增 missing/short heads 双任务 worker 测试 | `space_async_opt_test.go`；root 100% 覆盖 |
| L1 SealFrame 前置条件 | 负值/小于 v1/v2 头长返回 `ErrInvalidMessage`，不 panic/截断；补合法/非法边界与 JSON/事件测试缺口 | `internal/protocol/fix_l1_protocol_sealframe_test.go`；protocol/root 100% |
| L2/L3 关闭防护 | `finishCloseAfterPanicLocked` 用 locked 标志 + defer 保障 panic 释放；关闭路径清空 `readDeadlineCache` | root 定向测试 |
| M5/M6 空间语义/缓存 | `SendAll` 超限 payload 成员快照前统一校验（空/非空空间一致），明确 v1 收紧；`cachedMode` 单次读取 raw | `space_broadcast_opt_test.go` 帧字节/边界测试 |
| L5/L7/L8 connect | deadline 测试改观察 gorilla 内部 writeDeadline 并补过期后二次写/Ping；重连快照 Dialer 边界注释/测试；未知 codec 显式连接本地状态 | connect 定向测试与 100% 覆盖 |
| L4 测试有效性 | 本轮补齐行为级测试：writer 池溢出多轮服务/回收、stop 错误语义与 pending 收敛、多轮启停无 goroutine 泄漏；广播 v1/v2/混合真实帧字节、错误聚合、owned onRelease、异步/认证重检与 M5 边界；callback BindServer 合并/拒绝与 OnBinaryMessage 运行时更新/禁用/并发替换；heartbeat shadow 失配/并发健康检查/跨界清理；registry 原子快照/Close-Reopen；connect 并发索引/owner/外部 Clients 修改/GID 复用/重入 Stop/真实 socket 写超时恢复。保留部分内部状态镜像测试，行为级覆盖已补齐 | `writer_pool_behavior_extra_test.go`、`space_broadcast_behavior_test.go`、`callback_lifecycle_behavior_test.go`、`heartbeat_behavior_extra_test.go`、`internal/registry/registry_behavior_extra_test.go`、`connect/pf11_behavior_test.go` |
| 文档/口径 M3/M4 | CHANGELOG 第三批+评审修复、fix_plan 头部/§9/§10 基线、PRF-2 §10、evidence/HEAD、SLO Tier D/指标数/日期、observability 50k 口径、PRF-6c shell 变量/真实 rc/source-ips/duration 修正；**本轮同步补充** PRF-6c §4.2/§4.4 server/driver 拆分、0% 慢消费者 `-slow-consumer-mode none`；工作树 `check_loadtest.py` 提供 `--role {all,server,client}`，模板 driver-only 校验改用 `--role client` 并注明慢矩阵 `--write-model both/perconn`。文档/脚本缺口已按 2027-01-01 修订完成（§4.2–§4.5 跨主机拆分与 `SERVER_PID`/rc、perconn/pool4 对照、check_loadtest `--role client`/`--role server`、固定 duration→0、证书轮换/Nginx/manifest/指纹等；本地脚本测试通过）；**2027-01-01 已补模板 §4.6 生产 shadow/灰度执行清单；仍未完成**：外部实跑/签核（见 external_validation_review §5），不得写“外部核对通过” | `releasecheck` OK；外部签核空栏保持未完成 |

**已处置/仍待评审**：L6 已修复（`connect/` 纳入 lockgraph 默认扫描，L6 后基线 97 节点 / 53 边 / 157 未解析，新增 14 项跨函数/接口/回调保守 unresolved 需持续复核；当时工作树随 `closingGIDShard.mu` 基线 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197））；L9 已处置（移除不可复现数值）；L12 已处置（所有本地验证均标注“本地验证声明、原始日志未归档”，`evidence_boundaries_2026-12-29.md` 已补充该边界）；报告 §7 中默认化/独立外部签核等架构级事项仍按原计划待评审。**验证**（本地验证声明、原始日志未归档）：`go test ./...`、`go test -race -shuffle=on ./...`、`-tags ws_faultinject -race ./...`、逐包 100% 覆盖率、lockgraph `-check`（L6 后 97/53/157；当前工作树 100/56/157）、`releasecheck` 全部通过。

### 11.1 本轮工作树未提交实现（2026-12-31 至 2027-01-01 早期子集，基于 `e24faca`；该时点不改变默认配置/公开 API/协议与默认同步语义；lockgraph 随 PF-05 Registry 多锁域拆分刷新为 100 节点 / 56 边 / 157 未解析（历史，当前 119/103/197 见 §11.2））

1. **PRF-2 / PF-06 启动诊断**：新增 `startup_profile.go`（配置派生结构，不读锁内运行态、不含敏感信息）并在 `server.go` 启动日志输出 `server performance profile`，字段为 `heartbeat_scan_mode`、`server_clients_shards`、`server_clients_shards_effective`、`space_broadcast_async_enabled`、`shared_payload_single_charge`、`writer_pool_enabled`、`writer_pool_workers`、`callback_control_enabled`、`log_sample_enabled`、`stop_notify_mode`、`profile`、`profile_diff`；空值按运行时语义归一化（heartbeat→legacy、stop_notify→sync、workers→4），默认配置 `profile=default/profile_diff=none`，否则 `custom` 并列差异项；新增 `startup_profile_diagnostics_test.go` 覆盖默认/显式配置/敏感字段不输出；默认值与契约测试不变。
2. **PRF-1 / PF-13 周期门禁与脚本**：新增 `.github/workflows/performance-periodic.yml`（`schedule` 周日 + `workflow_dispatch`，默认 `ubuntu-latest`、仅 `vars.PERF_RUNNER_ENABLED=true` 或 dispatch `self_hosted=true` 切换自托管 runner（labels 可用 `PERF_RUNNER_LABELS`），`if: always()` 上传 artifact，参数可配 targets/run_slow_matrix）与 `.github/scripts/run_perf_gate.py`（从 `example/config.json` 派生 pinned 默认路径（perconn/legacy/sync/单分片）与 pool4 配置并提升 `max_connections`，串联 server/client 独立进程、`check_loadtest.py --role client`、慢消费者矩阵脚本，校验目标命中与清理字段，写 `hardware.json`/`hardware.txt`（含 runner 指纹）、`summary.json`、`metrics.csv`、`report.md`；支持 `--dry-run`/`--self-test`）；`check_loadtest.py` 新增 `--role {all,server,client}`（client-only driver 报告跳过 server_stats/server 清理校验但保持 driver 严格检查）；`run_slow_consumer_matrix.py` 新增 `--write-model {pool,perconn,both}`（默认 pool 16 组兼容，both=32 组对照，summary/report 增加 `write_model`）；nightly benchstat awk 加固为按 `pkg:` 分段逐包校验 geomean（缺包/重复/未知包/`~`/`?`/空/无法解析/超 `+10%` 均失败）、捕获 stderr 关键告警、基线/当前 allocs max 对称校验；CI/release 覆盖率守卫校验 `./test` 关键集成测试存在，CI faultinject job 校验 `ws_faultinject` tagged-only 测试数量（>=8）防测试文件被误删。
3. **PF-08 / PRF-5**：`writer_pool.go` 分片独立容量 1 wake channel（仅对应分片 worker 监听，`ready` 空→非空定向唤醒、弹出后仍有剩余补唤醒、存在溢出 worker 时全局唤醒，保留 `waiters` 统计与 50ms 补位节拍/maxOverflow 上限）；默认仍 `writer_pool_enabled=false`；新增 `writer_pool_sharded_wake_test.go`。
4. **PRF-6b 观测与 loadtest 统计**：`prometheus/metricsadmin` 新增 `CallbackMetrics *bool`（`callback_metrics`，nil 默认 false，显式 `true` 才合并 `CallbackMetricsText`；`WriterPoolMetrics`/`BroadcastMetrics` 仍 nil 默认 true）；`scripts/loadtest` `selectedStats` 新增 `WriterPoolEnabled`（完整 28 项）并补强测试断言。
5. **测试/门禁补强**：新增 `l2_panic_unlock_test.go` 回归 `finishCloseAfterPanicLocked` 临界区 panic 后 `defer` 释放 `rwMutex` 且恢复后关闭/取锁正常；补强 `internal/goleakutil`、`internal/lograte`、`internal/pkg/concurrentmap` 测试断言（不再使用空断言/忽略返回值，补并发后状态自洽）；`scripts/loadtest` README/测试同步 `WriterPoolEnabled` 与统计项数量。
6. **文档同步**：PRF-2 决策表 / PRF-6c 签核模板（`--role client`、0% `-slow-consumer-mode none`、server/driver 拆分、`SERVER_PID` 保护、慢矩阵 `--write-model both/perconn`）/ 实施评审报告 / observability / `kratos_integration` / README / `docs/README` / CHANGELOG Unreleased 与设计文档过期表述同步。
7. **PF-11 部分（connect `closingGID` 分片）**：`connect/clientServer.go` 关闭 GID 索引按客户端指针哈希分为 16 个 `closingGIDShard`（每 shard 独立 `shard.mu`），`closingGIDMu` 改为 RWMutex 作为重建屏障（增量/查询持读锁 + 目标 shard 锁，外部修改公开 `Clients` 重建持写锁）；公开 `Clients` 仍单锁兼容，`Clients` 分片未完成；lockgraph 新增 `connect.closingGIDShard.mu` 节点及 `RWMutex/closingGIDMu/mu -> closingGIDShard.mu` 等边，基线当时刷新为 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197）；新增 `connect/clients_sharding_test.go`。
8. **PF-02 部分（心跳索引常规路径与重建；compat 不可变快照与 token 耗尽重建 journal/锁外 build/写锁 swap 已在第 14 项追加实施）**：`heartbeat_index.go` `addClientToIndexLocked`/`removeClientFromIndexLocked` 常规索引路径改为 `heartbeatIndexMu.RLock` 读取不可变快照 + 仅锁目标 shard（例外：token 耗尽回退与 compat/兼容集合路径仍持全局写锁）；`ensureHeartbeatIndex`/`rebuildHeartbeatIndex` 常规路径改为索引锁外构建新索引与兼容集合、`heartbeatIndexMu` 写锁内指针/集合 swap（例外：token 耗尽回退与 compat/兼容集合路径仍持全局写锁；`rebuildHeartbeatIndexLocked` 保留）；锁序不变；新增 `heartbeat_index_lock_opt_test.go`。
9. **PF-12 部分（错误上报等待配置与 `JoinSpace` relMu 细化）**：新增配置 `client_error_report_wait_timeout_ms`（默认 500，`0` 归一 500，合法范围 `0` 或 `1..60000`，非法值错误码 1054；仅配置/客户端同步错误上报等待路径生效，async NoWait 不变），并同步 README 配置表/默认契约测试/`internal/config/report_error_wait_test.go`、`report_error_wait_config_test.go`；`joinSpace` 仅未注册空间取全局 `unreg.relMu`，已注册空间按 namespace 稳定顺序取目标/所属 adapter `relMu`（跨 Server 按 namespace 排序并在迁移出未注册命名空间后立即释放全局锁），`DeleteSpace` 未动，新增 `join_space_lock_opt_test.go`。
10. **PF-07 部分（认证执行器）**：`space_async.go`/`space_async_auth.go` 认证请求改固定 worker 池（`auth_queue` FIFO、按 `auth_workers` 归一化上限 1..64、复用 worker、无在途/停止退出）+ 集中超时轮（按 deadline 有序登记、单一共享 timer、settle/abort 摘除），保留槽位上限/残留登记/容量拒绝/`claimSettle` 单次 settle/FIFO/fail-closed 语义，仍为 opt-in 关闭；新增 `space_async_auth_pool_test.go`。
11. **PF-12 `OnBinaryMessage` 原子快路径**：新增 `binary_handler.go` 的 `SetOnBinaryMessage`（原子发布不可变处理器快照，可在 Start 后调用）与热路径 `currentBinaryHandler`（快照命中不取 `callbackCfgMu`；未发布非 nil 快照时回退公开字段读锁，保持直接赋值旧语义）；混用语义：一旦经 `SetOnBinaryMessage`/`BindServer` 发布非 nil 快照，直接改公开字段会被静默忽略（非 nil 快照优先），须统一用 Setter 或先 `SetOnBinaryMessage(nil)`（同时清空快照与公开字段）再重新赋公开字段才回退；`router.BindServer` 改用同一发布路径，绑定后路由表仍可通过 `Use` 运行期更新；新增 `binary_handler_test.go` 覆盖 Setter 启动后替换/禁用、legacy 直接字段回退、并发读取与路由运行期更新。**未做**：公开字段私有化/彻底移除 `callbackCfgMu`（破坏性 API，继续延后）。
12. **PF-05 部分（Registry 读路径；多锁域拆分已在第 15 项追加实施）**：`internal/registry/registry.go` `TokenInUse` 常规路径仅持读锁快路径，零值/手工构造 Registry 的索引未初始化时升级写锁并发惰性初始化；注册路径 `RegisteredAt` 的 `time.Now()` 移到锁外；后续第 15 项已实施固定锁序 `mu -> tokensMu -> resMu` 多锁域拆分（默认分片仍 0）；新增 `internal/registry/registry_lock_opt_test.go`。
13. **测试/覆盖率补强**：除上述专项测试外新增 `coverage_root_extra_test.go` 覆盖新路径与错误分支；既有逐包 100% 覆盖率门禁与 `go test ./...`/race/faultinject 口径保持，本地验证声明且原始日志未归档（未编造新的测量数值）。

**2027-01-01 追加实现（基于上述工作树，覆盖对应子项的最新状态；均不翻默认、不改公开 API/协议）**：

14. **PF-02 最新（compat 不可变快照 + token 耗尽重建 journal/锁外 build/写锁 swap）**：`heartbeat_index.go` compat add/remove 改为不可变快照 + 目标 shard 锁；token 耗尽触发的重建使用构建 journal 记录期间重排并锁外构建新索引，最后在 `heartbeatIndexMu` 写锁内 swap（保留锁序与例外路径约束）；默认 `heartbeat_scan_mode` 仍为 legacy；新增 `heartbeat_index_lock_split_test.go`。
15. **PF-05 最新（Registry 固定锁序多锁域拆分）**：`internal/registry/registry.go` 实施 `mu -> tokensMu -> resMu` 固定锁序拆分：entries/容量/epoch/closed 归 `mu`，tokens/nextToken 归 `tokensMu`，reservations/nextResSeq 归 `resMu`；`TokenInUse` 等保留单锁读快路径，零值初始化并发安全、写事务持完整锁；新增 `internal/registry/registry_multilock_test.go`；默认分片仍为 0（不翻默认）。lockgraph 新增 `internal.registry.Registry.tokensMu`/`resMu` 节点及对应边，基线当时刷新为 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197）。
16. **PF-08 最新（Option A 只读公平性统计）**：`writer_pool.go` 仅新增快/慢写次数与累计耗时只读统计，无驱逐/优先级逻辑、默认配置不变；新增 `writer_pool_fairness_test.go`。
17. **PF-11 最新（`clientIdx` O(1) 快路径）**：`connect/clientServer.go` `clientInRegistryLocked` 增加内部 `clientIdx` O(1) 快路径，检测外部直接修改公开 `Clients` 时回退线性扫描并校正索引；不改变公开 `Clients` 形态/API；新增 `connect/clients_index_fastpath_test.go`。`Clients` 分片、共享写池、集中时间轮、断线 outbox 仍未实施。
18. **PF-12 最新（`on_connect_combined_quota` opt-in）**：新增配置 `on_connect_combined_quota`（默认 false）；启用后 `OnConnect`/`OnAuth` 的 active+residual 合并为单一 `max_concurrent_on_connect` 配额，默认保持旧行为；新增 `on_connect_combined_quota_test.go` 与 `internal/config/on_connect_combined_quota_test.go`，README 配置表已同步；`reportError` 异步策略仍未实施。
19. **PF-09/PF-10 说明**：本轮无生产代码改动（评估后 `internal/logsample` 保持单锁；不实施零拷贝/FramePool 自动接入），既有 NO-GO/延后结论不变。

**§11.1 时点后仍保留的未实施项（历史快照；最新状态见 §11.2 与 `remaining_items_disposition_2026-12-31.md`）**：§11.1 记录时 PF-01/03/04/07/09/10/11 等仍待实施，其中 PF-01/03/04/05/07/08/09/10/11/12 的 2027-01-01 工作树实施已补齐本轮用户授权项；**当前仍真正未实施/未启用/待评审**：PF-09/10 框架默认 API 自动接入 FramePool 与默认 DecodeFrame view（保持显式 opt-in/安全拷贝边界）、P4 旧路径删除按提案判据未执行、connect 新能力默认仍 legacy/同步（默认不开启单写/共享写池/RCU/outbox）、writer 池与异步广播默认仍关闭、PRF-6c 外部真实环境签核（独立 driver/真实网络/TLS/Nginx/目标硬件）与生产长期 shadow。以上验证均为本地声明（原始日志未归档），非外部签核。

> **剩余项处置（2026-12-31 历史决策 + 2027-01-01 工作树实施同步）**：2026-12-31 时点上述架构项进入延后设计评审、PRF-2 默认化候选全部 NO-GO（保持当时默认）、外部环境项 NOT EXECUTED；**2027-01-01 用户授权工作树实施（未提交）已按 §11.2 落地 PF-01/02/03/04/05/07/08/09/10/11/12 本轮实施与默认化，并保留上述显式回退路径**；外部环境项仍 NOT EXECUTED（待真实环境/目标硬件/人工签核），仍不伪造 PASS。处置总表见 [`remaining_items_disposition_2026-12-31.md`](remaining_items_disposition_2026-12-31.md)，分领域设计评审汇总见 [`deferred_design_review_2026-12-31.md`](deferred_design_review_2026-12-31.md)。

### 11.2 2027-01-01 工作树实施（未提交；用户授权默认化/架构实施，不伪造外部签核/测量）

> 本节为工作树最新事实，覆盖 §11.1 中“不翻默认/仍未实施”的时点状态；历史决策（2026-12-31 全部 NO-GO）保留在对应文档中，2027-01-01 用户授权实施按以下记录，不构成正式性能验收或外部 PASS。

1. **lockgraph**：当前基线 **119 节点 / 103 边 / 197 未解析**（100/56/157、98/54/157、97/53/157、80/42/143 均为历史）；相对 HEAD 新增 PF-01/02/03/04/05/08/10/11/12 锁节点并移除 `Server.callbackCfgMu`；`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` 通过。
2. **PF-01**：`internal/spacemanager` 32 分片（`Manager.mu` 协调跨空间/反向索引/父子关系，`spaceShard.mu` 读路径）；新增 `CheckMembers` 批量原子复核；`space_adapter.go`/`space.go` 广播回调批量复核与版本回退精确路径；新增 pf01 测试。
3. **PF-02**：`heartbeat_scan_mode` 空值默认归一化 `index`（显式 `legacy`/`shadow` 仍可用；回退显式设 `legacy`）；compat add/remove 不可变快照；token 耗尽重建 journal/锁外 build/写锁 swap；新增 `heartbeat_index_lock_split_test.go` 等；后续完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布，新增 `heartbeat_index_split_publication_test.go`）；Option B 完全移除全局锁仅保留为长期方向；P4 旧路径删除按提案判据未执行。
4. **PF-03/PF-11**：connect 新增 opt-in `WriteEngineMode=single_writer` 单写引擎、`WritePool`/`NewSharedWritePool`、`TimerScheduler`/`NewTimerScheduler`、`ClientsRegistryMode=rcu` 16 分片 RCU 不可变快照客户端集合（`AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，保留公开 `Clients` 兼容投影）与 `ReconnectConfig.Outbox` 有界断线 outbox（`Size` 默认 64/`MaxBytes` 1MiB/仅 reject/至少一次/Owned 不进入，`OutboxLen()`）；默认保持 legacy/同步语义；新增 connect 文件/测试与基准。后续补充 `AuthGateMode`（`legacy_compat`/`unified_gate`）、`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）、`CloseOwnerIndexMode=owner_token`、`ReconnectSupervisorMode=supervisor`（会话代际 fencing+集中定时器重连接入）与 RCU `AddClient`/公开投影冲突修复，默认仍 legacy/同步/opt-in；根包新增 `write_engine.go` P2（能力矩阵 + `writeDrainRequest`/`drainWriteQueue`/`writeQueuedItem`/`reportWriteFailure`/`discardQueuedMessage`/`convergeWriterExit`/`ensureWriterStarted` 统一 legacy/per-conn 与 writer_pool），`writer_pool_enabled` 默认仍 false。
5. **PF-04**：全局排队预算 16 分片 + 64KiB 批量 credit（精确 limit/守恒/异常语义）；`shared_payload_single_charge` 默认 true（JSON 显式 false 或 Go `shared_payload_legacy_billing=true` 回退旧逻辑），新增 `shared_payload_legacy_billing` 默认 false 且优先于 single charge；breaking/迁移/回滚见 `docs/design/v2_breaking_changes.md` 与 `defaultization_evidence.md`。
6. **PF-05**：`server_clients_shards` 默认 16（JSON 显式 0 或显式 1 回退单分片，Go 零值 0 不可区分请用 1）；`ws.NewMap` 默认 16 分片（`NewShardedMap(0/1)`/零值 Map 单分片）；Registry 固定锁序 `mu -> tokensMu -> resMu` 多锁域、`TokenInUse` 读快路径；新增测试/默认契约。
7. **PF-07**：auth 队列/结果收敛聚合/最小堆超时轮优化；`space_broadcast_async_enabled` 默认仍 false。
8. **PF-08**：`writer_pool` 启用时默认新快慢队列/优先级（连续 8 个快配额或慢队首老化 200ms）/老化/慢写驱逐（400ms 或慢队列容量 64 满驱逐排队 token，不抢占在途写）；内部 `legacyPolicy` 保留旧 FIFO 路径回退（公开配置不暴露）；`writer_pool_enabled` 默认仍 false；新增 pf08/fairness/faultinject/activeMu 测试。
9. **PF-09/PF-10**：`internal/protocol` 新增 `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`；`internal/framepool` 来源跟踪/防重复 Put；`internal/logsample` 16 分片锁；新增基准/测试。**默认 API 自动接入 FramePool/默认 DecodeFrame view 未启用**，安全拷贝边界保持。
10. **PF-12**：移除/私有化 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter` 为唯一路径（全仓 Go 引用已迁移）；`on_connect_combined_quota` 默认开启（JSON false 或 Go `on_connect_combined_quota_legacy=true` 回退旧分开检查）；新增 `client_error_report_mode` 默认 `sync`，显式 `async` 复用服务端有界错误队列；新增测试/README/breaking 同步。
11. **2027-01-01 后续实施（未提交）**：PF-02 完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布，token 耗尽/rebuild/journal/rearm/drop/fallback 保留，新增 `heartbeat_index_split_publication_test.go`）；connect 新 opt-in 模式 `AuthGateMode`/`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复（默认仍 legacy/同步/opt-in）；根包 `write_engine.go` P2（能力矩阵 + 排空/结算/关闭/lease/错误统一核心，`writer_pool_enabled` 默认仍 false，新增 `write_engine_p2_test.go`/`write_engine_p2_faultinject_test.go`）；Round6 A1–A7（架构单轨决策文档、`internal/protocol/negotiation.go` 共享协商与 `internal/config.ValidateProtocolConfig` 及 connect 错误码/畸形帧阈值对齐、`serverHooks/clientHooks/spaceHooks` 收敛、`registry.Epoch()`/`Pending()`/`stopState`/`state-lifecycle` 共享与公开 Client 身份只读同步、`space_adapter.go` 删除 5 张重复表且未注册空间不再取全局 `unreg.relMu`、`shadow_diff.go` 移至 `_test.go`、lockgraph A6 增强及 releasecheck 文档数字校验、新增 `state_ownership_external_test.go`）；PRF-6c 模板补 §4.6 生产/预发长期 shadow 与灰度清单/指标/判定/回滚/归档（外部项仍 NOT EXECUTED）；lockgraph 119 节点 / 103 边 / 197 未解析；本地验证声明（gofmt/build/vet、全量 test/race/faultinject、`-check` 通过，原始日志未归档）。
12. **仍保留的未实施/未启用/外部项**：上述 FramePool 默认自动接入/默认 DecodeFrame view；P4 旧路径删除按提案判据未执行；connect 新能力默认仍 legacy/同步；`writer_pool_enabled`/`space_broadcast_async_enabled`/`log_sample_enabled`/`callback_control_enabled`/`stop_notify_mode`/`SendQueue.Enabled`/默认 Prometheus 扩展导出仍关闭/opt-in；PRF-6c 外部真实环境签核（独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字；模板 §4.6 已补齐但未执行）仍 NOT EXECUTED，不得伪造 PASS/对外 SLA；范围外四项按业务/网关边界关闭。

### 11.3 2027-01-01 P0 前置交付进展（工作树未提交；不伪造 PASS/测量/外部签核）

> 本节仅同步 P0 前置交付进度，保留 §11.1/§11.2 既有记录与历史口径；不新增实测基线、不改变默认行为/公开 API/协议 wire，不新增 PASS 或外部签核。

1. **基线/环境固定**：新增 `.github/scripts/p0_baseline_manifest.py`（只读采集 git/Go/host/基线输入指纹，支持 `--self-test`/`--output`，不启动压测、不产生性能测量值）与 [`design_reviews/p0_reproducible_baseline_2027-01-01.md`](design_reviews/p0_reproducible_baseline_2027-01-01.md)；`.github/workflows/performance-periodic.yml` 在压测前生成 `baseline_manifest.json` 并纳入同一 artifact。**尚无新的实测基线**，历史基线文件/CI artifact 不冒充新基线。
2. **P0 状态机/差分/故障注入/线格式矩阵**：新增 [`design_reviews/p0_state_machine_validation_matrix_2027-01-01.md`](design_reviews/p0_state_machine_validation_matrix_2027-01-01.md)，固定状态机合法/非法边、必须一致不变量、有意差异、故障注入与抓包断言映射；P0 专项测试新增 `connect/p0_state_machine_edges_test.go`、`p0_state_machine_model_test.go`、`p0_state_space_model_test.go`、`p0_short_write_faultinject_test.go`、`p0_short_write_sweep_faultinject_test.go`、`p0_payload_timeout_faultinject_test.go`、`p0_custom_conn_test.go`、`p0_write_ownership_test.go`、`p0_wire_capture_test.go`、`p0_wire_fragmentation_test.go`、`p0_wire_loss_retransmit_test.go`、`p0_callback_reentry_faultinject_test.go`、`p0_owner_gid_stress_test.go`、`p0_payload_full_sweep_faultinject_test.go`、`p0_multiconn_interleave_test.go`、`p0_writer_callback_guard_test.go`、`p0_payload_tls_full_sweep_faultinject_test.go`、`p0_syscall_conn_test.go`、`p0_multiconn_faultinject_test.go`、`p0_slow_consumer_matrix_test.go`、`p0_payload_large_sweep_faultinject_test.go`、`p0_close_drain_race_test.go`、`p0_payload_all_sizes_sweep_faultinject_test.go`、`p0_reconnect_faultinject_test.go`、`p0_payload_129plus_tls_combo_faultinject_test.go`、`p0_state_space_combined_test.go`、`p0_server_stop_faultinject_test.go`（直接状态/非法边、有界确定性事件穷举、有限状态空间闭包、紧凑帧/TLS 全字节偏移短写、payload 边界尺寸/超时/半关闭、特殊自定义 conn、受检 conn 并发写、原始帧捕获/TCP/TLS 分片与保序丢包模拟）；`.github/scripts/p0_matrix_check.py` 校验矩阵测试/链接一致性并接入 CI；`.github/scripts/p0_network_fault_harness.py` 生成外部 netem/pcap 命令计划（未执行特权网络变更）。
3. **P0 阈值评审包草案**：已创建 [`design_reviews/p0_threshold_review_packet_2027-01-01.md`](design_reviews/p0_threshold_review_packet_2027-01-01.md)（DRAFT，未批准；全部阈值/采样窗口/四角色签字栏空白/TBD）。
4. **P0 仍开放**：§4.1 四角色阈值确认（TBD）、完整固定环境真实基线实测与原始样本/汇总表归档（2027-01-01 初始本地 10k default/pool4 冒烟因默认 `max_concurrent_on_connect=64` 突发 OnAuth 拒绝 FAIL；已修复 `run_perf_gate.py` 固定 `max_concurrent_on_connect>=1024` 并补自检，修复后单次 10k/20k default/pool4 冒烟 PASS/0 错误，但仅单次 10k/20k/5s hold/跳过慢矩阵，未作为完整基线证据）、矩阵 §6 剩余缺口（任意 goroutine 调度/多连接交错模型检查、所有 payload 尺寸 × 偏移组合与 TLS record 长度/超时重试组合、外部特殊 conn、真实 pcap/真实网络丢包乱序重传）、P4 旧路径删除判据未满足；P0/connect 相关默认翻转保持未切换，外部验证/签核仍 NOT EXECUTED。
5. **口径**：上述交付与 `connect/p0_*_test.go` 验证均为仓库内本地验证声明（原始日志未归档），不构成外部 PASS/签核或正式性能验收；默认行为/公开 API/协议保持不变。
