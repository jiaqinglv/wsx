# 性能架构问题整改方案（PRF-1 ~ PRF-6，含 PRF-4a/4b、PRF-6a/6b/6c）

> **方案状态（截至 2026-12-31，代码基线 `f097286` / `v2.2.1`，当前代码 `fec2e84`、文档 `b911f6f`）**：本方案为规划主体与实施进展记录；**2026-12-30 已实施首批低风险子集（PRF-4a/4b 部分，见第 8 节），2026-12-31 已并行实施第二批与第三批低风险子集（PRF-1/3/4a/4b/5/6a/6b 部分，见第 9/10 节），其余高风险/需评审项仍未实施**。属仓库内评审草案，**非正式性能验收或独立评审签核**。默认值/公开 API/协议/停止关闭语义变更必须另行评审；性能数值与验收口径保持与既有 SLO 文档一致，不以本方案新增对外 SLA 承诺。

- 对应问题清单：[`design_issues_report_round6.md`](../design/design_issues_report_round6.md)（架构背景）与 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)（性能问题 PF-01 ~ PF-14）；评审跟进见 [`performance_implementation_review_2026-12-31.md`](performance_implementation_review_2026-12-31.md)（仓库内评审，非外部签核）
- 代码基线：`f097286`（tag `v2.2.1`）；当前 HEAD `b911f6f`（代码提交 `fec2e84`、文档提交 `b911f6f`，2026-12-31，均已提交）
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
| PRF-1 | 性能基线、门禁与口径治理 | PF-13、PF-14（门禁/阈值/文档部分）、PF-06（基线与诊断） | 无 | 默认/池双基线可复现；PR/nightly/周期门禁分层落地；阈值冻结并留档；SLO 口径统一（已完成，见 `slo_decision_2026-12-29.md` §8/§9）；未达标跟踪清单建立 |
| PRF-2 | 默认化与配置/开关治理 | PF-06 | PRF-1 | 特性默认化决策表评审通过（兼容/灰度/回滚）；profile 文档与启动诊断落地；无证据不翻默认 |
| PRF-3 | 默认路径 O(N)/锁热点治理 | PF-01、PF-02、PF-05、PF-04（条件项） | PRF-1、PRF-2（默认化决策） | 广播/心跳/注册/Map 的锁等待与 p99 基线改善；lockgraph/race/faultinject/100% 覆盖；条件预算项无重漏账 |
| PRF-4a | 写路径、内存与协议热路径 | PF-03、PF-09、PF-10 | PRF-1 | 热路径锁/拷贝/分配与协议解析改善；alloc/B/GC/RSS；协议 golden/fuzz 不变；竞态/泄漏门禁通过 |
| PRF-4b | 回调、关闭、TLS 与配置热路径 | PF-03、PF-12 | PRF-1 | 热路径无持锁 I/O（保持既有同步语义）；握手/关闭延迟、锁等待、竞态与泄漏门禁通过 |
| PRF-5 | 异步广播与 Writer 池深化 | PF-07、PF-08 | PRF-1（可选参考 PRF-2 决策） | auth 槽位/拒绝语义保持与队列 O(1) 出队；慢消费者与 10k/20k 尾延迟达到冻结口径（未达标项显式跟踪披露）；默认仍保持 opt-in 关闭 |
| PRF-6a | connect 客户端深化 | PF-11、PF-03（connect 深化） | PRF-1、PRF-4a/4b | connect 协程/重连/Stop 成本相对 PRF-1 基线改善或明确边界；无兼容回归 |
| PRF-6b | 观测默认导出 | PF-14（默认导出部分） | PRF-1、PRF-2 决策 | 经决策合入默认端点或 metricsadmin/显式挂载，关键 SLO 指标可见；开关/覆盖测试 |
| PRF-6c | 独立签核与文档收尾 | PF-14（签核/文档部分） | PRF-6a/6b | 独立 driver/目标硬件签核模板与原始证据归档（状态可为待外部签核）；文档索引/releasecheck 同步 |

依赖关系：PRF-1 为全部门禁/基线前置；PRF-2 的默认化决策影响 PRF-3/PRF-5/PRF-6b 的开关切换范围；PRF-3 与 PRF-4a/4b 共享 `client.go`/`server.go`，建议串行评审或锁变更单独提交；PRF-5 依赖 PRF-1 池基线（默认化结论可选参考 PRF-2）；PRF-6a/6b 依赖前序结构稳定，PRF-6b 观测导出不得先于基线冻结；PRF-6c 外部签核为独立轨，不作为 6a/6b 代码完成门禁。

---

## 2. 各批次方案

### PRF-1：性能基线、门禁与口径治理（PF-13 / PF-14 / PF-06 部分）

**目标**：让默认路径与池路径都具备可复现、可分层的性能门禁与证据，冻结阈值与口径，解决“目标只测 opt-in 池路径、默认路径无回归门禁”的核心缺口。

**涉及文件**：`.github/workflows/ci.yml`、`nightly.yml`、`bench-baseline.yml`、`.github/scripts/check_loadtest.py`、`.github/scripts/run_slow_consumer_matrix.py`、`scripts/loadtest/main.go`、`scripts/releasecheck/main.go`、`docs/performance/slo_decision_2026-12-29.md` 及未达标跟踪文档。

**修改要点**：

1. **双基线脚本**：在现有 `loadtest` 独立进程模型上固定两类场景：默认路径（per-conn、legacy 心跳、同步广播、默认单分片、默认配置）与池路径（`-write-model pool -write-workers 4`）；输出统一 `server_bcast_*`、写/等待分位、alloc、goroutine、RSS，并保留原始产物与硬件指纹。
2. **门禁分层**：
   - PR：保留现有 5 个微基准 allocs/短 benchtime 检查，不引入不稳定时间门禁；
   - nightly：在现有 5 基准 + loadtest smoke/TLS ramp 基础上，增加 1k 规模的默认路径与池路径对照 smoke，硬门禁检查完整性/0 错误/清理归零/资源回落；
   - 周期/自托管 runner：承接 10k/20k 与慢消费者矩阵（0/1/5/10% × workers 1/4/8/16），设置运行时预算与失败 artifact 上传；目标必命中校验。
3. **基准与统计稳定性**：固定 Go/runner 基线，使用 `-count=6~10` + benchstat 双侧/geomean+allocs 门禁，记录 CPU/噪声/离群口径；禁止单样本时间门禁。
4. **阈值与口径治理（2026-12-30 PRF-1 已实施部分）**：已在 `slo_decision` 增加阈值变更记录/冻结表，并统一 pool16 50k “Tier B wait 超阈值”与 50k N100 容量档参考达标口径（原行号已漂移，以 `slo_decision_2026-12-29.md` §2 Tier D 与 §8/§9 为准）；已维护未达标跟踪清单（Tier B pool4 20k wait p99≈125.8ms、Tier A pool16 10k 105ms/20k 279ms、Tier C pool4/pool16 部分超界、慢消费者 1.8–4.7s 瞬态、50k 仅容量证据）；不修改既有数值承诺。
5. **loadtest 自身干扰**：`scripts/loadtest/main.go` 的 `latencyStore` 单锁改为分片/每 worker 本地直方图再合并（或等价无锁/低锁结构），评估 driver 内存上限；保留与旧结果可比性说明。
6. **观测缺口清单**：明确当前 opt-in 导出与默认导出的差异：`prometheus/writer_pool_metrics.go` 已提供 WriterPool*/SpaceManagerShadow 的 opt-in 导出且 `metricsadmin` 已默认合并 WriterPoolMetrics，真正缺口是默认 `MetricsText/Handler` 中的这些指标与 `broadcast_metrics.go` 尚未接入 `metricsadmin`；作为 PRF-6b 的输入，本批不改变默认导出。

**验收/门禁**：默认/池双基线可复现；PR/nightly/周期任务在约定 job timeout/实测预算内（PR 多 job 总时长另计，bench job/ nightly 预算按实测校准）；失败可诊断且 artifact 可追溯；阈值/口径文档经评审与 releasecheck 文档检查（如需新增阈值校验项先评审）；不改变 SLO 数值承诺；不引入新的 flaky 时间断言。

**风险/回退**：CI 运行时长/成本上升——用分层与可选 runner 控制；loadtest 结构改动影响历史可比性——保留旧模式开关/对照输出；口径调整争议——只记录不改数值，需评审。

### PRF-2：默认化与配置/开关治理（PF-06）

**目标**：明确默认配置与性能模板的边界，建立开关决策表与启动诊断，避免“模板未启用 writer 池/默认路径未优化”被误读为默认性能承诺。

**涉及文件**：`internal/config/config.go`、`internal/config` 测试、`example/config.performance.json`、`example/config.security.json`、`example/config.security-scale.json`、`server.go` 启动诊断/Stats、`README.md`、`docs/performance/*`、`docs/design/defaultization_evidence.md`（只读关联）。

**修改要点**：

1. **决策表**：为 writer 池、heartbeat_scan_mode（legacy/index/shadow）、`server_clients_shards`/Map 分片、`space_broadcast_async_enabled`、`shared_payload_single_charge`、log sample、callback control 等列出当前默认、证据、候选默认、兼容性/回滚与负责人；默认化需 PRF-1 基线与兼容评审。
2. **profile 与诊断**：明确性能/安全模板是显式 profile，不静默开启 `writer_pool_enabled`；启动输出关键性能形态诊断（默认/模板差异、legacy/单分片/同步广播/开关状态），可选日志限频，避免默认行为变化；默认切换/灰度/回滚由决策通过的对应 PRF-3/5/6 批次携带独立提交，PRF-2 只负责决策不直接翻默认。
3. **配置契约**：为 profile 组合增加校验/示例说明，保留现有字段默认与 v2 语义；`defaultization_contract_test` 当前锁定 NewMap 单分片/`server_clients_shards=0`，默认化若涉分片需同步更新契约测试与决策文档；新增配置项需 100% 覆盖/config 契约测试与 releasecheck 文档同步。

**验收**：`go test ./internal/config ./...`、契约/defaultization 测试、releasecheck；`example/config.performance.json` 可加载且与文档一致；无默认行为变更；启动诊断可验证。

**风险/回退**：文档漂移/配置组合误判——用 releasecheck/契约测试与启动日志校验；纯配置/文档改动可独立回退。

### PRF-3：默认路径 O(N)/锁热点治理（PF-01 / PF-02 / PF-05 / PF-04 条件项）

**目标**：在保持默认/兼容语义前提下，优先消除广播、心跳、Map/注册表的高竞争点；PF-04 仅在启用全局预算时处理。

**涉及文件**：`heartbeat_index.go`、`internal/heartbeat`、`internal/pkg/concurrentmap/map.go`、`space.go`、`space_adapter.go`、`internal/spacemanager`、`server.go`、`internal/registry/registry.go`、`internal/serverstate/metrics.go`、`internal/budget/claims.go`、`client.go` 读路径、`docs/design/lock_graph.json`。

**修改要点**：

1. **PF-02 心跳**：先基于 index/shadow 证据决定默认化路径；优化读路径每消息 `SetReadDeadline`/activity（仅在临近截止或必要状态刷新、缓存配置/认证截止）；`RangeInto` 已先复制快照并在锁外回调，但其分片路径 `withAllShardsRLocked` 会同时持全部分片读锁——需在不破坏原子快照语义前提下评估新读锁粒度/批量接口，若提供非原子路线须显式命名并评审；index 注册/删除/健康检查降低全局 `heartbeatIndexMu` 持有并移出热路径；行为等价测试/race/faultinject。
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
2. **PF-08**：writer 池采用快慢客户端队列/优先级与老化限额、慢写驱逐/排队隔离（避免简单独立慢池导致 worker 翻倍）；按分片独立 wake channel 减少共享唤醒；溢出从固定 50ms 轮询改事件驱动/按待处理比例补位；阻塞写不可抢占，写入 writeTimeout/SLO 边界说明；默认仍 `writer_pool_enabled=false`，batch 默认值由基准决定（当前 32 保留）。
3. 批处理/慢消费者矩阵脚本补充默认/池对照，验证 CoalescedWakes、fast/slow p99、队列满/强制关闭/清理归零。

**验收**：慢消费者 0/1/5/10% × workers 1/4/8/16 矩阵 PASS；10k/20k Tier A/B 达到冻结口径，未达标项进入显式跟踪清单并披露边界（如 fast 瞬态 p99 1.8–4.7s），不得以记录边界替代强制门禁；fast cohort p99 不劣化、无错误/泄漏/关闭写错误；race/faultinject/100% 覆盖；默认路径回归检查通过。

**风险/回退**：队列公平/FIFO 饥饿、认证拒绝语义变化、溢出 worker 泄漏；保留原调度/旧 50ms watchdog 开关可回退；慢消费者语义需与产品/SLO 评审确认。

### PRF-6：connect 客户端、观测导出与签核收尾（PF-11 / PF-14 / PF-03 connect 深化）

**目标**：降低 connect 大规模连接/重连/管理锁成本，补齐默认观测与独立签核流程，完成文档一致性收尾。

**涉及文件**：`connect/client.go`、`connect/reconnect.go`、`connect/async_send.go`、`connect/clientServer.go`、`prometheus/*`、`scripts/loadtest/*`、`.github/workflows/*`、`docs/performance/*`、`README.md`、`docs/README.md`。

**修改要点**：

1. **PF-11（6a）**：`clientServer` 的 GID/pending 使用集合索引、Clients 分片（兼容导出 `Clients` 切片并处理 GID 复用清理，可回退单锁）；重连复用不可变配置快照（随 config generation/证书重载失效，每次重建会话但避免深拷贝/证书解析）；连接共享/集中时间轮与共享写池仅作为 `SendQueue` opt-in 增强；断线会话 outbox 若提供必须显式 opt-in 并说明重复/幂等语义；保持默认每连接读/心跳 2 协程与同步 Send 契约。
2. **PF-14 默认导出（6b）**：`metricsadmin` 已默认合并 WriterPoolMetrics，需明确默认 `MetricsText/Handler` 与 `metricsadmin` 的差异；按 PRF-2 决策评估将 `WriterPool*`、`SpaceManagerShadowMismatches`、广播阶段耗时合入默认端点或 metricsadmin/显式挂载，保留关闭开关与 unit/覆盖测试；广播阶段耗时接入需补 metricsadmin 入口；输出字段文档与告警建议（更新 observability 文档）。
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
| 锁序 | lockgraph nodes/edges/unresolved、`-check` 基线一致 | 锁变化批次更新 JSON | 157 unresolved 为历史基线需跟踪 |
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
| PF-01 广播 O(N)/全局锁 | PRF-3 | `space.go`、`space_adapter.go`、`spacemanager` | 广播 p99/锁等待/成员不变量 | 部分实施（广播按 v1/v2 计数分流单次封帧、成员快照与策略单次锁、adapter 成员状态复核合并、快照收缩尾部与单播锁内读取；Manager 分片/跨成员批量复核未实施） |
| PF-02 心跳 legacy/读路径开销 | PRF-3 | `heartbeat_index.go`、`client.go` 读路径 | 扫描 O(1)/轮询成本/注册 p99 | 部分实施（读路径截止缓存/活动快照、legacy 清理分批、健康检查释放索引锁后校验；心跳索引默认化与注册全局锁待实施） |
| PF-03 写路径锁链/阻塞 I/O | PRF-4a/4b（PRF-6a connect 深化） | `client.go`、`connect/client.go` | 写/等待分位、默认/池双轨、无持锁 I/O | 部分实施（默认写循环在途预算锁合并、connect 同步写 deadline 去冗余清空、共享不可变协议状态；connect 持锁网络写/慢写策略待评审） |
| PF-04 全局预算/共享计费 | PRF-3（条件项） | `metrics.go`、`claims.go`、`client.go` | 启用条件下 CAS/预算平衡与 anomaly | 部分实施（条件路径：CAS 边界外提、Claims Release 单原子位或；全局计数分片/批量与共享单次计费默认化未实施） |
| PF-05 单分片 Map/注册表 | PRF-3 | `concurrentmap`、`server.go`、`registry.go` | 注册/清理吞吐、锁等待 | 部分实施（cleanupClosedClients 读锁扫描+分批写锁删除、registry 读写分离/锁外排序、SnapshotInto 直连与取锁前清理；默认分片/注册锁域拆分未实施） |
| PF-06 默认配置/开关治理 | PRF-1、PRF-2 | `internal/config`、profile、docs | 决策表/诊断/profile 契约 | 部分实施（PRF-2 默认化决策表草案，无默认翻转获批；启动诊断/评审待实施） |
| PF-07 异步认证/队列 | PRF-5 | `space_async_auth.go`、`space_async.go` | 拒绝率/认证延迟/O(1) 出队 | 部分实施（出队 O(1) 头指针、单回调 goroutine+AfterFunc/同步中止；固定 worker 池/分片唤醒待实施，opt-in） |
| PF-08 Writer 池隔离/调度 | PRF-5 | `writer_pool.go` | 慢消费者矩阵/Tier A/B/清理 | 部分实施（opt-in：分片唤醒合并、事件驱动溢出 watchdog 去固定轮询；快慢隔离/慢写驱逐待评审，默认仍关闭） |
| PF-09 分配/拷贝/缓冲 | PRF-4a | `client.go`、`space.go`、`protocol`、`clientstate` | alloc/op、B/op、RSS/GC、golden/fuzz | 部分实施（入队去逃逸、Space 单次封帧、成员缓冲收缩、JSON 字符串单遍转义/事件尾随快路径/v1 帧头预留、Outbox 低水位收缩、FramePool 锁外分配、abort 回调去租约；零拷贝/缓冲池接入深化未实施） |
| PF-10 协议/事件/日志热路径 | PRF-4a | `protocol_codec.go`、`internal/protocol`、`logsample` | 微基准/事件延迟、fuzz；无收益可关闭 | 部分实施（auto 锁定快路径、事件名控制字符字节扫描、安全标记无分配折叠、事件单次 Decode+InputOffset 尾随校验、JSON 编码直写；帧级零拷贝与日志采样锁深化未实施/待实测） |
| PF-11 connect 协程/重连/clientServer | PRF-6a | `connect/*` | goroutine/RSS/重连风暴/Stop | 部分实施（GID/pending 索引、重连不可变会话快照、共享不可变协议状态/默认回调、clientServer 惰性重建；共享写池/时间轮/断线缓冲未实施） |
| PF-12 回调/关闭/TLS/配置 | PRF-4b | `callback_control.go`、`stop_notify.go`、`tls_server.go`、`config` | race/faultinject/锁等待/握手延迟 | 部分实施（TLS 原子读、callback 原子快路径、stopNotify 错误/终端环形队列、空间模式缓存、关闭路径锁外退空间、callbackSeq 原子快照、OnConnect/OnAuth 原子幂等回收、轻量客户端配置快照；OnBinaryMessage Start 快照已按评审 M1 撤销并恢复每消息 callbackCfgMu 读取；OnConnect/OnAuth 超时残留 goroutine/residual 配额隔离、callbackCfgMu 全量原子化、reportError 策略、JoinSpace relMu 细化未实施） |
| PF-13 验证门禁/默认路径脱节 | PRF-1 | `.github/workflows`、loadtest、docs | 双基线与门禁可复现/预算 | 部分实施（nightly 默认/pool 1k 对照 smoke 与资源回落检查、loadtest 分片直方图；PR/周期 10k/20k 门禁待实施） |
| PF-14 阈值/观测/loadtest/导出 | PRF-1、PRF-6b/6c | `slo_decision`、`scripts/loadtest`、`prometheus` | 口径统一/导出/签核模板 | 部分实施（口径统一与冻结/跟踪记录、loadtest 分片直方图、metricsadmin 广播指标开关、可观测性文档同步、PRF-6c 独立签核模板待外部签核；默认导出决策/实际外部签核未完成） |

## 7. 说明

- 本方案为静态审查与既有证据交叉核对形成的整改草案；所有批次均需在实施前补充 PRF-1 基线/实测数据并经过评审；不改变既有 SLO 数值承诺与对外签核边界。
- 相关架构背景与功能正确性问题见 [`design_issues_report_round6.md`](../design/design_issues_report_round6.md)；性能问题清单见 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)。


## 8. 实施进展（2026-12-30，首批 PRF-4a/4b 低风险子集）

**已完成（本地提交前验证通过；不改变默认配置、公开 API、协议 wire 与锁图基线）**：

1. **PF-10 auto 锁定快路径**（PRF-4a）：根包 `protocol_codec.go` 与 `connect/protocol.go` 在 auto 已锁定 v2 后直接解码，仅在解码失败时回退 `DetectCodec`，保持短帧/版本混用/非法帧错误优先级；connect 增加覆盖成功/短帧/锁定 v1 解码错误测试。
2. **PF-09 入队去逃逸**（PRF-4a）：`enqueueQueuedLocked` 改为返回值 + `release` 标志，调用方按值归还预算，消除 `&msg` 导致 `outboundMessage` 逃逸；既有预算/队列/关闭/租约语义与测试保持不变。
3. **PF-12 TLS 证书槽原子读**（PRF-4b）：`serverCertificate` 直接 `atomic.Pointer.Load()` 读取证书槽，移除每次 TLS 握手 `tlsReloadMu.Lock()`；证书写路径仍由该锁串行化。
4. **PF-12 callback controller 无锁快路径**（PRF-4b）：`Server.callbackCtrl` 改为 `atomic.Pointer`，已创建后回调路径无锁读取；仅首次初始化/关闭标记持 `callbackControlMu`，Stats 同步改为原子读取。

**验证结果**：

- `go test -count=1 ./...`、`go test -race -count=1 -timeout=5m -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -timeout=12m ./...` 全部通过。
- 根包/connect 覆盖率 100%；`go vet ./...`、`gofmt`、lockgraph `-check`（97 节点 / 53 边 / 157 未解析，基线未变化）、`releasecheck` 通过。
- 本地微基准（单次 100ms，仅指示）：`BenchmarkSpaceSendAllLogicalEnqueue100` 从基线约 39,219 ns/op、101 allocs/op 降至约 32,651 ns/op、1 allocs/op（噪声/机器差异存在，非正式 benchmark 证据）。
- 以上验证均为本地验证声明，原始测试/覆盖率/基准日志未归档到仓库（L12）。

**未实施**：PRF-1 双基线/CI 门禁、PRF-2 默认化决策、PF-01/02/03/05、PF-09 其余项、PF-12 其余项、PRF-5、PRF-6；均需按本方案基线与评审后推进。

## 9. 实施进展（2026-12-31，第二批并行子代理低风险子集）

**已完成（提交 `4dc95d4` / 文档 `27fe31d`，本地验证通过；不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线；所有改动均带新增测试）**：

1. **PRF-1 / PF-13/PF-14 门禁与口径治理**：`scripts/loadtest/main.go` 延迟存储改为 8 分片有界直方图并合并汇总（输出 JSON/分位口径不变）；`nightly.yml` 增加默认 perconn 与 pool4 的 1k 对照 smoke 及完整性/0 错误/空间与连接清理归零/goroutine 与 FD 回落检查（无延迟时间断言）；`check_loadtest.py` 增加可选清理回落检查参数；`slo_decision_2026-12-29.md` 统一 50k 口径并补充阈值冻结/变更记录与既有未达标边界跟踪清单（不修改既有 SLO 数值承诺、不新增测量）。
2. **PRF-3 / PF-02、PF-05**：`client.go` 读路径增加读截止缓存与连接/状态/认证单次锁快照，减少每消息 `SetReadDeadline` 与重复取锁；`server.go` `cleanupClosedClients` 扫描改读锁并按 64 条分批写锁删除，保持 owner 复核/CompareAndDelete/索引不变量；`space_adapter.go` 空间诊断模式原子缓存与单次 owner/name 快照。
3. **PRF-4a / PF-09、PF-10**：`space.go` `SendAll`/`SendData` 改为预留帧头单次编码封帧，保持 v1/v2 分组、jsonMarshal 注入、编码先于成员快照与错误顺序，成员快照缓冲按高水位收缩；`internal/protocol/event.go` 事件名校验改字节扫描；`internal/logsample/logsample.go` 安全日志标记改无分配 ASCII 折叠匹配（保留非 ASCII 语义）。
4. **PRF-4b / PF-12**：`stop_notify.go` 错误队列改环形缓冲/墓碑删除 O(1) 均摊并保持同客户端 FIFO 串行与终端优先；`client.go` `finishCloseAfterPanicLocked` 改为锁内快照、锁外退出空间并按 token 复核；`space_adapter.go` 模式缓存如第 2 项。
5. **PRF-5 / PF-07（opt-in）**：`space_async.go` 分片队列改头指针 O(1) 均摊出队（FIFO/批处理/清理语义保持）；`space_async_auth.go` 认证请求由 2 goroutine+timer 改为单回调 goroutine + `AfterFunc`/同步中止，经 `claimSettle` 保证单次收敛，保留认证槽位/拒绝/超时/残留/策略版本语义。
6. **PRF-6a / PF-11（connect）**：`connect/clientServer.go` GID/pending 改集合索引（O(1) 查询/去重，公开 `Clients` 直接修改时惰性重建，保持锁序与 Stop 语义）；`connect/session_config.go` + `reconnect.go` 重连复用不可变会话配置快照（每次仍创建独立会话状态；Dialer/TLS/握手头构造时深拷贝，配置/证书变更需重建 ReconnectClient）；`connect/client.go` 抽离 prepared 构造路径并同步 GID 索引。
7. **PRF-6b（部分）**：`prometheus/metricsadmin` 增加 `broadcast_metrics` 开关（nil 默认开启）并合并广播阶段耗时/队列 opt-in 指标；不改变默认 `prometheus.MetricsText/Handler` 导出边界。

**验证结果**：

- `go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=10m -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -timeout=15m ./...` 全部通过。
- 逐包 100% 覆盖率门禁全部通过（含根包、connect、internal/protocol、internal/logsample、prometheus、prometheus/metricsadmin、scripts/loadtest）。
- `gofmt`、`go vet ./...`、lockgraph `-check`（97 节点 / 53 边 / 157 未解析，基线未变化）、`releasecheck`、`git diff --check` 通过。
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
7. **PF-12 回调/配置/关闭**：`callback_control.go`/`client.go` 入站 Sequencer 增加 `atomic.Pointer` 初始化后无锁快路径；OnConnect/OnAuth 槽位与在途计数改单 `atomic.Bool` CAS 幂等回收；`server.go` Start 曾发布 OnBinaryMessage 原子快照，评审 M1 后已撤销并恢复每消息 `callbackCfgMu` 读取（保持启动后更新字段语义）；`stop_notify.go` 终端队列同步改环形缓冲；`client.go` 客户端配置快照轻量克隆（复制公开切片、不重复克隆/解析客户端不读取的 TLSCert 缓存）。
8. **PF-09 缓冲与 FramePool**：`internal/clientstate/outbox_queue.go` 低水位自动收缩环形缓冲、去 `%` 取模、`Cap()` 加锁修复与 `Recv()` 惰性切换竞态；`internal/framepool/framepool.go` 新缓冲分配移至锁外并保持统计提交语义；`owned_payload.go` `abortOwnedCallback` 直接复用锁外 panic 隔离释放，去掉错误路径租约分配。
9. **PF-05 注册表与并发 Map**：`internal/registry/registry.go` `mu` 升级为 `RWMutex`（同一锁节点，只读路径 RLock，TokenInUse 保留排他锁），Snapshot/SnapshotState 锁内复制后锁外排序，Remove/CompareAndDelete 命中后才修复 token 索引；`internal/pkg/concurrentmap/map.go` `SnapshotInto` 直连实现、取锁前清理旧可见缓冲，保持原子快照与单分片默认语义。
10. **PRF-2 / PRF-6b / PRF-6c 治理文档**：新增 `docs/performance/prf2_defaultization_decision_2026-12-31.md`（默认化决策表草案，明确无默认翻转获批）与 `docs/performance/prf6c_signoff_template_2026-12-31.md`（独立 driver/真实网络/TLS/Nginx/目标硬件签核模板，状态待外部签核/未完成）；同步 `observability_monitoring_2026-12-29.md`（metricsadmin `broadcast_metrics` 开关与默认导出边界）、`evidence_boundaries_2026-12-29.md`、`README.md`/`docs/README.md` 索引与 `CHANGELOG.md` Unreleased。
11. **集成修正**：`scripts/loadtest/main.go` `recordBroadcastReceipt` CAS 重试分支改为 `else` 结构移除不可确定覆盖的 `continue` 语句，使 `scripts/loadtest` 逐包 100% 覆盖率门禁稳定。

**验证结果**：

- `go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=10m -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -timeout=15m ./...` 全部通过。
- 逐包 100% 覆盖率门禁全部通过（含根包、connect、internal/protocol、internal/registry、internal/pkg/concurrentmap、internal/clientstate、internal/framepool、scripts/loadtest 等）。
- `gofmt`、`go vet ./...`、lockgraph `-check`（97 节点 / 53 边 / 157 未解析，基线未修改）、`releasecheck`、`git diff --check` 通过。
- 本地指示性结果：`internal/protocol` JSON 字符串直写通过 256 单字节 + 多字节/非法 UTF-8 与 `encoding/json.Marshal` 的逐字节 parity 测试；短时 `go test -fuzz` 针对编解码/事件解析通过。此前无可复现 Benchmark/负载的 JSON 直写对比数值已移除（L9）。
- 以上验证均为本地验证声明，原始测试/覆盖率/fuzz 日志未归档到仓库（L12）。

**仍未实施（需基线/评审或产品语义确认）**：Manager/广播 Manager 分片与跨成员批量复核、心跳索引默认化与全局 `heartbeatIndexMu` 拆分、默认分片/注册表锁域拆分、connect 持锁网络写与慢写策略、全局预算计数分片/共享单次计费默认化、writer 池快慢隔离/慢写驱逐与固定分片唤醒、协议帧零拷贝与 FramePool 自动接入、OnConnect/OnAuth 超时残留 goroutine/residual 配额隔离、callbackCfgMu 全量原子化（需同步 `router.go` 与共享白盒测试）、reportError 500ms 可配置/异步策略、`JoinSpace relMu` 细化（涉及锁图基线）、固定 auth worker 池、默认 Prometheus 端点导出决策与独立外部签核。

## 11. 评审后修复（2026-12-31，针对 `performance_implementation_review_2026-12-31.md`）

**前期评审修复已提交（代码 `0b8fb82` / 文档 `0764c74`）；本轮 L4 行为测试补强、L6 connect 纳入 lockgraph 与文档更新为当前工作树改动（未提交，待提交）；不改变默认配置、公开 API、协议 wire，L6 后锁图基线刷新为 97 节点 / 53 边 / 157 未解析**：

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
| 文档/口径 M3/M4 | CHANGELOG 第三批+评审修复、fix_plan 头部/§9/§10 基线、PRF-2 §10、evidence/HEAD、SLO Tier D/指标数/日期、observability 50k 口径、PRF-6c shell 变量/真实 rc/source-ips/duration 修正 | `releasecheck` OK |

**已处置/仍待评审**：L6 已修复（`connect/` 纳入 lockgraph 默认扫描，基线 97 节点 / 53 边 / 157 未解析，新增 14 项跨函数/接口/回调保守 unresolved 需持续复核）；L9 已处置（移除不可复现数值）；L12 已处置（所有本地验证均标注“本地验证声明、原始日志未归档”，`evidence_boundaries_2026-12-29.md` 已补充该边界）；报告 §7 中默认化/独立外部签核等架构级事项仍按原计划待评审。**验证**（本地验证声明、原始日志未归档）：`go test ./...`、`go test -race -shuffle=on ./...`、`-tags ws_faultinject -race ./...`、逐包 100% 覆盖率、lockgraph `-check`（97/53/157）、`releasecheck` 全部通过。
