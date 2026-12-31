# PRF-2 默认化决策表（2026-12-31 草案）

> **状态：决策表草案 / 治理文档，尚未通过评审；本文件不批准任何默认值翻转（NO default flips approved）。** 所有候选默认均为**待评审建议**，必须满足 PRF-1 默认/池双基线与冻结口径、兼容/灰度/回滚演练及独立评审门禁后，才由对应 PRF-3/PRF-5/PRF-6 批次以独立提交携带开关切换。本文不新增任何性能测量或 SLO 数值承诺；引用的既有证据仅为交叉核对，未记录处明确标注“缺口/待补”。
>
> - 日期：2026-12-31
> - 代码基线：代码 `fec2e84` / 文档 `b911f6f`（2026-12-31，本地分支 `main`；对应整改方案 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) PRF-2 / PF-06 与性能审查 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md) PF-06/PF-13/PF-14；评审跟进见 [`performance_implementation_review_2026-12-31.md`](performance_implementation_review_2026-12-31.md)）
> - 关联证据与边界：[`../design/defaultization_evidence.md`](../design/defaultization_evidence.md)、[`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)、[`../design/evidence_boundaries_2026-12-29.md`](../design/evidence_boundaries_2026-12-29.md)
> - 适用范围：根包 `WSConfig` 中影响默认性能形态的开关、Map/`Server.clients` 分片、`prometheus`/`metricsadmin` 观测导出边界，以及性能/安全配置模板的定位。默认值以 `internal/config/config.go` 与 `defaultization_contract_test.go` 为准。

## 0. 结论摘要

1. **无默认翻转**：`writer_pool_enabled`、`heartbeat_scan_mode`（`legacy`/`shadow`/`index`）、分片相关开关（`server_clients_shards`、`ws.NewMap`/`NewShardedMap`）、`space_broadcast_async_enabled`、`shared_payload_single_charge`、日志采样（`log_sample_enabled` 及子配置）、回调边界控制（`callback_control_enabled` 及子配置）**全部保持当前默认（opt-in 关闭/legacy/单分片/false）**。
2. **部分路径已在 2026-12-30 / 2026-12-31 批次做低风险实现优化**（见 §2），但均不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线；优化进展以 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) §8/§9/§10 为准，本文不复述或编造新的测量数值。
3. **默认化前置门禁**：PRF-1 默认路径与池路径双基线可复现 + 冻结口径；固定环境 `benchstat`/pprof（或专项 profile）；适用项生产长期 shadow；行为/计费/API 差异迁移说明；回滚演练；契约测试与全量门禁；书面评审结论（`defaultization_evidence.md` §3 清单）。缺任一项保持当前默认。
4. **profile 与启动诊断仍为计划项**：性能/安全模板是**显式 opt-in profile**，不静默开启 writer 池；启动期性能形态诊断计划见 §3，尚未实施，不改变默认输出或行为。
5. **观测默认导出仍待决策**：`prometheus.MetricsText`/`Handler` 默认输出保持不变；`prometheus/metricsadmin` 的 `broadcast_metrics` 开关（nil 默认开启、显式 `false` 关闭）仅影响显式启用的独立 metrics 服务，不改变默认端点。是否将 WriterPool/SpaceManagerShadow/广播阶段指标合入默认端点，仍待本表评审结论。

## 1. 默认化决策表

> 列说明：“当前默认”以当前代码与契约测试为准；“已有证据”仅引用仓库既有文档/测试，不新增测量；“候选默认（未批准）”为供评审讨论的建议，不等于决定；“兼容/灰度/回滚”给出若未来切换需要保留的兼容与回滚路径；“负责人/决策门禁”为建议归属与前置门禁。

| 能力 / 开关 | 当前默认 | 已有证据（仓库既有，非新增） | 候选默认（未批准） | 兼容 / 灰度 / 回滚 | 负责人 / 决策门禁 |
|---|---|---|---|---|---|
| **Writer 池** `writer_pool_enabled`（及 `writer_pool_workers`、`writer_pool_batch_size`、`writer_pool_overflow_workers`） | `false`；启用时子默认 workers=4、batch=32、overflow=4（契约测试锁定） | `defaultization_evidence.md` §1/§1.2/§6（opt-in 关闭结论）；`slo_decision_2026-12-29.md`（默认 opt-in false、候选 workers=4；Tier A/B/C/D 口径与既有未达标项）；`writer_pool_workers_ab_2026-12-27.md`、`writer_pool_p3_50k_2026-12-27.md`、`writer_pool_soak_50k_1h_2026-12-29.md`、`slow_consumer_large_message_eval_2026-12-29.md`、`broadcast_batch_validation_2026-12-29.md`；review PF-03/PF-06/PF-08（默认路径写模型与模板落差） | **保持 `false`**（建议）。PRF-5 完成慢消费者快慢隔离/调度深化后，若 PRF-1 默认/池双基线与冻结 Tier 口径达标，再单独评审是否切换或按 profile 启用 | 兼容：默认每连接 writeLoop 路径保持不变，公开同步 `Send` 契约不变；灰度：可用配置/模板或 loadtest `-write-model pool -write-workers 4` 先灰度；回滚：配置 `writer_pool_enabled=false`（压测 `-write-model perconn`）立即回退，无需 API/协议迁移 | 负责人：PRF-2 决策评审组 + PRF-5（实现/证据）；门禁：PRF-1 池基线 + PF-08 未闭环项（Tier B pool4 20k 等）+ 慢消费者矩阵/回归 + 契约测试 + 回滚演练 + 评审结论 |
| **心跳扫描模式** `heartbeat_scan_mode`（`""`→`legacy` / `shadow` / `index`；`heartbeat_scan_shards`=64） | `""`（有效 `legacy`）；分片 64（契约测试锁定） | `defaultization_evidence.md` §1/§1.3/§6（本地 legacy/shadow/index 基准与 shadow 本地 5 轮观测，缺生产长期 shadow 与 CI benchstat）；`p6_profiling.md` §10；review PF-02/PF-06 | **保持 `""`/`legacy`**（建议）。可先按 profile/灰度开启 `shadow` 观察，确认零失配/可解释失配并补生产长期 shadow 与 CI benchstat 后，再评审 `index` 是否默认 | 兼容：legacy 扫描与超时语义不变；灰度：`shadow` 双扫只记录不改决策，异常可回退；回滚：配置切回 `""`/`legacy`（校验/重载路径已有测试） | 负责人：PRF-2 + PRF-3（PF-02 心跳锁热点）；门禁：默认/池双基线 + 生产长期 shadow 零失配/可解释 + index 回退演练 + 混合活跃/到期/关闭负载 + 评审 |
| **`Server.clients` 分片** `server_clients_shards` | `0`（`1` 等价单分片；契约测试锁定 `0`） | `defaultization_evidence.md` §1/§1.2/§6（Lookup 分片收益与 MixedReadWrite 历史回退形态，缺生产混合比例、CI benchstat 与 0/1/2/8/16 取舍评审）；`map_pool_sharding_plan.md`；review PF-05/PF-06 | **保持 `0`/单分片**（建议）。PRF-3 完成注册/清理锁域拆分并补混合负载长采样/CI benchstat 后再评审自动值或默认分片 | 兼容：仅内部锁粒度/内存变化，无外部语义变化；灰度：可先在 `example/config.performance.json`（16）等显式 profile 启用；回滚：置回 `0`（或 `1`），契约测试 `ServerClientsShards==0` 同步 | 负责人：PRF-2 + PRF-3（PF-05）；门禁：固定环境混合读写 benchstat + pprof 证明锁热点 + 生产流量观测/取舍评审 + 契约/回滚 |
| **Map 分片** `ws.NewMap` / `ws.NewShardedMap`（`Map.ShardCount`） | `NewMap` 与 `NewShardedMap(0)` 均为 1 分片（契约测试锁定）；公开 `Map.Range` 默认内部有界缓冲复用已启用（可独立回滚，无 API/行为/计费变化） | `defaultization_evidence.md` §1/§1.2/§1.3/§6；`p6_profiling.md` §8/§9/§10（Get/RangeInto/MixedReadWrite/ShardedMap 本地基准与 pprof）；review PF-05/PF-06 | **保持 opt-in API、`NewMap` 单分片**（建议）。不在 PRF-2 改动公开构造器语义；需要分片的调用点由显式 API/profile 选择 | 兼容：公开 API/语义不变；灰度：调用方显式 `NewShardedMap` 或内部按场景 profile；回滚：改用 `NewMap`（或 `ShardCount` 回 1）；`Map.Range` 内部优化可独立 revert | 负责人：PRF-2 + PRF-3；门禁：调用点热点 profile + 固定环境 benchstat + 生产观测价值评估 + 公开 API 兼容评审 |
| **空间异步广播** `space_broadcast_async_enabled`（及 7a/7b 子配置） | `false`；子默认 workers=4、queue_size=1024、queue_bytes=64MiB、max_spaces=64、max_error_samples=64、auth_workers=4、auth_timeout=2（契约测试锁定）；批处理 size 默认 1（opt-in） | `defaultization_evidence.md` §1/§1.2/§6；`slow_consumer_large_message_eval_2026-12-29.md`、`broadcast_batch_validation_2026-12-29.md`；review PF-01/PF-06/PF-07（异步广播 opt-in；auth 槽位/队列已有部分优化）；`performance_architecture_fix_plan_2026-12-30.md` §9 第 5 项/§10 第 7 项 | **保持 `false`**（建议）。同步广播仍为默认；异步广播继续作为显式 profile/opt-in，待顺序/失败/可见性语义迁移说明、认证槽饱和与生产 shadow 补齐后再评审 | 兼容：异步队列化会改变顺序/失败/可见性与时延语义，须迁移说明；灰度：模板/profile 显式开启，保持认证 fail-closed/队列预算语义；回滚：`space_broadcast_async_enabled=false`、子配置回默认 | 负责人：PRF-2 + PRF-5（PF-07/08）；门禁：同负载有/无等待对比 + 认证槽饱和 profile + 顺序/失败回归 + 生产 shadow + 迁移文档 + 评审 |
| **共享帧单次计费** `shared_payload_single_charge` | `false`（契约测试锁定）；默认 `BudgetMode=logical`（按收件人逻辑计费） | `defaultization_evidence.md` §1/§1.2/§6（本地 Logical vs SingleCharge 基准，计费口径变化；缺 CI benchstat、`GlobalQueuedBytes`/拒绝阈值口径差异说明、v2 迁移与回滚演练）；review PF-04/PF-06 | **保持 `false`**（建议）。计费口径变化归 v2 主线迁移轨道，需预算/内存联测与文档化口径差异后单独评审 | 兼容：开启后改变全局队列字节/拒绝阈值与预算观测口径；灰度：仅在显式 profile/评估环境开启；回滚：置回 `false`，预算守恒/强关/panic 测试回归 | 负责人：PRF-2 + PRF-3（PF-04 条件项，仅在启用 `max_total_queued_bytes` 时成立）；门禁：固定环境 benchstat + 内存/预算联测 + 计费口径差异文档 + v2 迁移说明 + 回滚演练 + 评审 |
| **日志采样** `log_sample_enabled`（`log_sample_first/thereafter/period_seconds/max_keys`） | `false`；根包默认 first=1、thereafter=0、period=1s、max_keys=1024；connect 启用时同默认归一化；安全/性能模板显式设置采样参数（如 first=10 或 1） | `defaultization_evidence.md` §1/§1.2/§6（默认关闭零包装；本地 0 alloc 基准；缺生产日志量/丢弃长期观察、CI benchstat/profile 与回调上下文覆盖评审）；review PF-06/PF-10；`performance_architecture_fix_plan_2026-12-30.md` §9 第 3 项/§10 第 5 项（日志标记字节折叠与协议直写优化，不改默认） | **保持 `false`**（建议）。可在显式 profile/灰度环境观察采样丢弃与日志量后再评审；不把模板开启误读为默认开启 | 兼容：默认同指针零包装，启用按 level+message 采样、Error 级保留、KeepAttr/AlwaysKeep 旁路；灰度：profile/配置显式启用并观察丢弃；回滚：`log_sample_enabled=false` | 负责人：PRF-2 + PRF-4a（PF-10）；门禁：生产日志量/丢弃观察 + 回调上下文覆盖评审 + 固定环境 profile/benchstat + 评审 |
| **回调边界控制** `callback_control_enabled`（`callback_timeout_seconds`、`callback_max_concurrency`） | `false`；默认 timeout=10s、max_concurrency=64（契约测试锁定）；安全/性能模板显式开启 | `defaultization_evidence.md` §1/§1.2/§6（启用后回调热路径开销上升；缺超时残留长尾/高并发饱和 profile、CI benchstat 与正式评审）；review PF-06/PF-12；`performance_architecture_fix_plan_2026-12-30.md` §9 第 4 项/§10 第 7 项（回调原子快路径/OnConnect/OnAuth 幂等回收等实现优化，不改默认） | **保持 `false`**（建议）。保留 opt-in；补超时残留长尾/高并发饱和 profile 与行为评估后再评审是否默认或仅 profile | 兼容：启用会改变回调超时/有界并发/槽位拒绝/残留语义；灰度：profile 显式开启；回滚：`callback_control_enabled=false` | 负责人：PRF-2 + PRF-4b（PF-12）；门禁：超时残留长尾/饱和 profile + 行为评估/迁移说明 + 固定环境 benchstat + 评审 |

**说明**：其余 opt-in 项（`stop_notify_mode` 默认 `sync`、`Server.StopAdaptiveConcurrency=false`、`connect.SendQueue.Enabled=false`、所有权发送/`FramePool`、`RequireTLS=false`、`tls_reload_interval_seconds=0`、`ExtendedMetrics`/`LockSampleEnabled`、未认证控制帧默认 `reject` 等）沿用 [`../design/defaultization_evidence.md`](../design/defaultization_evidence.md) §4.3/§6 的既有结论：**除已切换的 V2-5（`protocol_version="auto"` 优先 v2）、V2-6（`malformed_frame_policy="strict"`）与可独立回滚的 `Map.Range` 内部缓冲复用外，其余保持当前默认**；本表不重复改变它们。

## 2. 2026-12-30 / 2026-12-31 批次对候选路径的部分优化（不翻转默认）

以下改动由并行子代理在第二批与第三批低风险子集中完成，**均不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线**；具体变更与本地验证记录见 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) §8/§9/§10（当前代码 `fec2e84` / 文档 `b911f6f`），本文只做决策视角索引，不复述或编造测量数值：

**第二批（§9，2026-12-31）**：

- **默认路径（不依赖 opt-in 开关）**：`client.go` 读路径读截止缓存与单次锁快照（PF-02 部分）；`server.go` `cleanupClosedClients` 读锁扫描 + 分批写锁删除（PF-05 部分）；`space.go` `SendAll`/`SendData` 预留帧头单次编码封帧与成员缓冲收缩（PF-09 部分）；`internal/protocol/event.go` 事件名字节扫描与 `internal/logsample` 安全标记无分配折叠（PF-10 部分）；`stop_notify.go` 错误队列环形缓冲与 `client.go` 关闭路径锁外退出空间（PF-12 部分）；`connect/clientServer.go` GID/pending 索引与重连会话配置快照复用（PF-11 部分）。
- **opt-in 路径**：`space_async.go` 分片队列头指针出队与 `space_async_auth.go` 认证单回调收敛（PF-07 部分，仍 opt-in）；`prometheus/metricsadmin` 新增 `broadcast_metrics` 开关并合并广播阶段指标（PRF-6b 部分，仍不改变默认 `prometheus.MetricsText`/`Handler`）。
- **证据/治理**：`scripts/loadtest` 延迟直方图分片、nightly 默认/pool 1k 对照 smoke 与清理回落检查、`slo_decision_2026-12-29.md` 口径统一/阈值冻结/未达标跟踪（PRF-1 部分）。

**第三批（§10，2026-12-31）**：

- **默认路径（不依赖 opt-in 开关）**：`space.go` 广播按已统计 v1/v2 数量分流（全 v2 直接单次封帧、混合分组单次分配）、成员快照与策略同一 `SpaceMutex` 读锁获取、`broadcastMemberState` 经 `adapter.memberStateFor` 单次 `adapter.mu` 读锁复核；`space_adapter.go` 快照收缩尾部与单播锁内状态/认证读取（PF-01/PF-12 部分）；`heartbeat_index.go` legacy 清理分批写锁、`heartbeatHealthCheck` 释放 `heartbeatIndexMu` 后校验 live Map、`internal/heartbeat.SetDiff` 预分配（PF-02 部分）；PF-04 条件预算路径全局保留 CAS 边界外提、`budget.Claims.Release` 单原子位或与 `Acquire` 零容量快速返回（**PF-04 部分实施**，仅在启用 `max_total_queued_bytes` 时成立，共享单次计费默认仍关闭）；`internal/protocol` JSON 字符串单遍转义/事件尾随快路径/帧头预留（PF-09/PF-10 部分）；`connect` 同步/异步写 deadline 去冗余清零、锁定协议状态/心跳帧跨连接不可变共享、默认无状态回调共享（PF-03/PF-11 部分）；`callback_control.go` Sequencer 原子快路径、OnConnect/OnAuth 槽位/在途计数单 `atomic.Bool` CAS 幂等回收（超时残留 goroutine/residual 配额隔离仍未实施）、`stop_notify.go` 终端队列环形缓冲、客户端配置轻量克隆（PF-12 部分；OnBinaryMessage Start 快照已按评审 M1 撤销，恢复每消息 `callbackCfgMu` 读取）；`internal/clientstate/outbox_queue.go` 低水位收缩/取模/`Cap()`/`Recv()` 竞态、`internal/framepool` 锁外分配与 `owned_payload.go` `abortOwnedCallback` 复用（PF-09 部分）；`internal/registry` `RWMutex`/锁外排序/token 索引修复、`internal/pkg/concurrentmap` `SnapshotInto` 直连（PF-05 部分）。
- **opt-in 路径**：`writer_pool.go` 分片唤醒合并与事件驱动溢出 watchdog timer（PF-08 部分，默认仍 `writer_pool_enabled=false`）；异步广播/认证继承第二批优化（本批未改变 opt-in 默认）。
- **证据/治理**：本文件（PRF-2 决策表）与 [`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md) 签核模板、可观测性/证据边界/README/索引同步、`scripts/loadtest` CAS 重试分支结构修正（PRF-2/PRF-6b/PRF-6c 部分）。
- **更新后的仍未实施**：广播锁链/Manager 分片、心跳索引默认化与全局锁、connect 同步写锁/超时策略、默认分片/注册锁域拆分、writer 池慢消费者隔离、零拷贝/缓冲池深化、OnConnect/OnAuth 超时残留 goroutine/residual 配额隔离与 `JoinSpace` relMu 细化、固定 auth worker 池/分片唤醒、全局预算计数分片/共享单次计费默认化、默认导出决策与独立外部签核；这些均在 §1 中保持“待评审/未批准”。

## 3. Profile 与启动诊断计划（PRF-2 治理项，尚未实施/未改变默认）

1. **模板定位**：`example/config.performance.json`、`example/config.security.json`、`example/config.security-scale.json` 是**显式 opt-in profile**，不是默认配置。性能模板当前显式启用 `heartbeat_scan_mode=index`、`server_clients_shards=16`、`space_broadcast_async_enabled=true`、`shared_payload_single_charge=true`、`callback_control_enabled=true`、`log_sample_enabled=true`、`stop_notify_mode=async` 等，但**不启用 `writer_pool_enabled`**；安全模板仍为 `heartbeat_scan_mode=legacy`、`space_broadcast_async_enabled=false` 等。文档与验收不得把模板描述为“默认开启 writer 池”或“默认性能形态”。
2. **启动诊断（计划）**：在 `server.go` 启动日志/Stats 中输出生效性能形态摘要（默认 vs profile/模板差异、`heartbeat_scan_mode` 有效值、`server_clients_shards` 有效分片、`space_broadcast_async_enabled`、`shared_payload_single_charge`、`writer_pool_enabled`/workers、`callback_control_enabled`、`log_sample_enabled` 等），可选做日志限频；仅诊断输出，不静默启用任何开关，不改变默认行为。落地前需配置/契约测试与文档同步评审。
3. **配置契约**：保留现有字段默认与 v2 语义；`defaultization_contract_test` 继续锁定 `NewMap` 单分片/`server_clients_shards=0`/各 opt-in 默认；若未来默认化涉及分片或开关，必须同步更新契约测试、`v2_breaking_changes.md`（如行为/计费变化）与决策文档。
4. **默认切换流程**：PRF-2 只负责决策表与治理，不直接翻默认；默认切换/灰度/回滚由决策通过的对应 PRF-3/5/6 批次携带独立提交，并按 `defaultization_evidence.md` §3 checklist 逐项留档。

## 4. 决策门禁与流程（评审前必须满足）

1. **证据冻结**：固定环境（`ubuntu-latest` + `go.mod` Go 版本，或评审认可的独立目标硬件）baseline/current、`benchstat -alpha 0.05`、pprof、适用项生产长期 shadow；记录证据文件路径、commit 与硬件指纹；禁止以本地短采样或单次 smoke 替代门禁（`defaultization_evidence.md` §2.3）。
2. **PRF-1 基线先行**：默认路径（per-conn/legacy/sync broadcast/单分片）与池路径（pool4）双基线可复现；SLO 阈值保持冻结，变更走 `slo_decision_2026-12-29.md` §8 记录与评审。
3. **兼容与迁移**：行为/计费/API/可见性变化先写入 `v2_breaking_changes.md` 与迁移说明；默认保持同步/opt-in 语义，除非评审明确批准变更。
4. **回滚演练**：切换前按对应回滚方式演练一次并记录结果（配置回退、契约测试回归、预算/计费/关闭验证、无残留 goroutine/资源）。
5. **门禁**：`gofmt -l .`、`go vet ./...`、全量 `go test -count=1 ./...`、关键包 `-race`、`-tags ws_faultinject -race`、lockgraph `-check`（锁变更时更新基线 JSON）、逐包 100% 覆盖、`releasecheck`、`git diff --check`。
6. **评审结论**：记录评审人、风险接受范围、go/no-go 结论、灰度窗口与回滚责任人；涉及行为/计费变化的项明确 v2 迁移窗口。独立外部签核按 [`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md) 单独归档，可作为默认化评审的输入但不等同于默认化批准。

## 5. 未决项与参考

- **待决策/未关闭**：本表所有“候选默认（未批准）”项；PRF-1 双基线/CI 门禁尚未完全落地；`prometheus` 默认端点是否合入 WriterPool/SpaceManagerShadow/广播阶段指标；启动诊断实现；独立 driver/目标硬件/真实网络签核；生产长期 shadow 与目标硬件基线。第二批/第三批（`fix_plan` §9/§10，代码 `fec2e84` / 文档 `b911f6f`）已完成的部分路径优化（含 PF-04 条件预算部分实施、writer 池 watchdog、协议直写等）均未改变上述待决策项或任何默认值。
- **参考文档**：
  - [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md)（PRF-1~PRF-6 方案与 §8/§9/§10 实施进展）
  - [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)（PF-06/PF-13/PF-14 等问题清单）
  - [`performance_implementation_review_2026-12-31.md`](performance_implementation_review_2026-12-31.md)（2026-12-31 实施评审汇总，仓库内评审）
  - [`../design/defaultization_evidence.md`](../design/defaultization_evidence.md)（既有默认化证据矩阵、回滚演练与 §3 checklist）
  - [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)（冻结阈值、Tier A/B/C/D 口径、§8 阈值记录、§9 未达标/边界跟踪）
  - [`../design/evidence_boundaries_2026-12-29.md`](../design/evidence_boundaries_2026-12-29.md)（本地 loopback/N100 证据边界与非正式签核声明）
  - [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md)（监控字段/告警与 `metricsadmin` 开关说明）
  - [`prf6c_signoff_template_2026-12-31.md`](prf6c_signoff_template_2026-12-31.md)（独立 driver/真实网络/TLS/Nginx/目标硬件签核模板，状态待外部签核）
