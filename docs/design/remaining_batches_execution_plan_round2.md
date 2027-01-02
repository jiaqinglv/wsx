# 剩余实施批次执行规划（Round 2，B16–B23）

> **当前状态（2026-12-24，基线 `87e3c4a`，B16–B23 已完成）**：本规划 B16–B23 已全部完成并提交推送；以下各批“状态（2026-12-24，已完成）”为最终落地记录。当前残余/范围外见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)，v2 迁移与回滚见 [`v2_breaking_changes.md`](v2_breaking_changes.md)，默认化证据见 [`defaultization_evidence.md`](defaultization_evidence.md)。

- 日期：2026-12-23（2026-12-24 最终文档/状态/基线同步）
- 当前基线：代码 `e24faca`（2026-12-31 更新，已提交并推送 origin/main；Round 2 收尾时为 `35c88bc`）；B16–B23 实现与文档收尾已通过全量测试/gofmt/vet/releasecheck/lockgraph 门禁
- 依据：[`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)、[`defaultization_evidence.md`](defaultization_evidence.md)、[`unfrozen_plans_replan.md`](unfrozen_plans_replan.md)、[`../performance/remaining_plans_status.md`](../performance/remaining_plans_status.md)
- 适用范围：继续推进剩余兼容/opt-in 切片、v2 主版本破坏性变更、P7 默认化评审/切换与 P8 收尾。服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单仍属范围外，不纳入本规划。
- 核心约束：
  1. 默认行为/wire 按 v2 主线目标切换并保留显式回退：根包/connect `protocol_version=""`→`"auto"`（优先 v2；显式 `v1` 保留 v1 黄金帧/`0x5753` 兼容）、`malformed_frame_policy=""`→`"strict"`（显式 `default`/`lenient` 保留兼容）、未认证控制帧默认 reject、严格 `wss` 默认属范围外；B20/B21 已在主线落地的 API/行为破坏性变更（字段/锁私有化、live Map 收紧、根包 gin/Kratos 移除、旧 Pool API/`SetTask` 移除、SpaceManager 单一数据源、RemoteAddr/Endpoint 规范化）按 [`v2_breaking_changes.md`](v2_breaking_changes.md) 迁移。
  2. 除 V2-5/V2-6 默认切换与 `Map.Range` 内部优化外，其余 opt-in 能力（含零拷贝/帧池、分片、异步广播、Stop async、SendQueue、回调控制、日志采样、锁采样、TLS 热更新、`allow_ping_pong` 等）默认值保持关闭（证据/评审结论）；V2-5/V2-6 可分别通过显式 `protocol_version="v1"` 与 `malformed_frame_policy="default"`/`"lenient"` 回退。`LegacySelfCallDetection` 默认保持 `false`（v2/B21b 已移除旧 API/GID 检测，仅保留兼容字段）。
  3. 每批可独立提交/回滚；禁止把“实现”和“默认切换”混在同一批/提交；根包共享文件单 owner 串行修改。
  4. 每批完成定义（DoD）：`gofmt -l .`、`go vet ./...`、全量 `go test -count=1 ./...`、根包/`connect`/`internal/pkg/pool` `-race -count=3 -shuffle=on`、`ws_faultinject`、逐包 100% 覆盖、相关 benchmark/benchstat（性能/内存项）、契约/文档/示例同步；新阻塞写入 `remaining_batches_blockers.md`。

## 1. 剩余项分组

| 组 | 剩余内容 | 后续批次 |
|---|---|---|
| P1 状态归属/锁治理 | 完整 Outbox/`OutboxQueue` 根包单一 owner 替换与 1c 测试 helper 全量迁移；Phase 2b `Lifecycle/StopState/CallbackControl` 根包接入；`internal/registry` 接入 `Server.clients`/pendingConns/token/epoch；`ServerMutex` 拆锁、心跳协调器/纯索引抽取；`internal/broadcaststate.Hub`/`serverstate.Metrics`/`clientstate.ConnState/Identity` 等 owner 抽取；P0-1 锁节点/锁边脚本与机械检查 | B16 |
| P2 回调边界/任务池 | 全运行期多代任务池租约/旧池释放（P2-1 剩余）；`OnHandshake`/入站消息回调超时、有界并发、残留统计根包接入（P2-5，默认关闭） | B17 |
| P5 时钟/观测 | connect 重连退避注入 clock；日志上下文透传与 root/connect 默认日志接入；Prometheus 子模块策略/直方图等可选评估 | B18 |
| P6 性能证据 | `Server.clients` 读写混合 profile、Pool 分片接入评估、`Map.Range` 默认路径收益评估、版本 shadow 生产观测与短路启用评估、锁采样（opt-in）、证书热更新/轮换评估（P4-7 剩余，非默认） | B19 |
| v2-A：空间/字段/API | V2-1 `SpaceManager` 根包单一数据源并移除双写与 `spaceRelationMu`；V2-2/3/4 公共字段/锁私有化、live `*Map`/`SetClients`/`SetSpaces` 收紧、`connect.ClientConnect` 字段私有化；测试/示例/迁移层同步 | B20 |
| v2-B：协议/TLS/依赖/旧 API | V2-5 协议 v2 默认协商与旧类型 6/7 默认策略；V2-6 畸形帧默认严格；V2-7 未认证控制帧策略；V2-8 `RemoteAddr`/`Endpoint` 规范化；V2-10 根包移除 gin/Kratos 类型与依赖；V2-12 旧 Pool API/静默换池移除（V2-9 已移除，V2-11 严格 wss 默认仍范围外） | B21 |
| P7 默认化与 v2 发布 | 逐能力补齐 profile/shadow/benchmark/回滚/兼容迁移证据；逐项评估并独立切换默认值；v2 发布门禁与兼容矩阵 | B22 |
| P8 治理收尾 | NOTICE 定稿为本地项目代码+归档说明（不再阻塞发布）、未用错误常量逐项决策、剩余白盒/sleep 测试迁移、README/示例/迁移文档/基线最终同步 | B23 |

## 2. 批次明细

### B16：P1 状态归属根包接入与锁治理（兼容轨道）

- 状态（2026-12-24，已完成）：B16a 完成（`OutboxQueue` 成为根包发送队列单一 owner，`Client.sendCh` 切换为 `*clientstate.OutboxQueue[outboundMessage]`，1c 测试 helper 全量迁移到集中 helper；Phase 2b `Lifecycle/StopState/StopProgress/Metrics` 根包接入完成，`internal/callbackcontrol` 接入 `OnHandshake`/入站回调）；B16b 完成（`internal/registry` 接入根包预留/注册/token/epoch/删除/心跳清理/Stop 准入并同步只读投影，根包/registry 100% 覆盖）；B16c 完成（`internal/lockgraph` + `scripts/lockgraph/main.go` + `docs/design/lock_graph.json` 已接入 CI；owner 抽取完成：`internal/broadcaststate.Hub`、`internal/clientstate.ConnState/Identity`、`internal/serverstate.Metrics` 接入根包，Server/Client/Space 字段/锁私有化、兼容访问器与集中 helper 已落地；`ServerMutex` 已真正拆锁为 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容），锁序与 `server_lock_split_test.go` 测试完成）。当时最新基线 `76 节点 / 41 边 / 143 未解析`（2026-12-31 当时为 `100 节点 / 56 边 / 157 未解析`（历史；当前 2027-01-01 工作树 `119 节点 / 103 边 / 197 未解析`）；`-check` 通过，包含 `tlsConfigMu`/`tlsReloadMu`/`connProtocol.mu`/`serverstate.StopState.mu`/`spaceManagerAdapter.mu/relMu`/`broadcaststate.Hub.mu`/`Task.mu`/`clientstate.ConnState.mu/hbMu`/`Client.rwMutex/sendMutex`/`Server.serverMutex/spacesMu/heartbeatIndexMu/addrMu/callbackCfgMu`/`Space.spaceMutex` 等）。
- 目标：把已存在的内部状态容器接入根包默认路径，并补齐锁序机械检查；保持公开 API 与默认行为不变。
- 切片（按此顺序拆分提交，可分 B16a/B16b/B16c）：
  1. **B16a 关闭/发送状态**：完整 `Outbox`/`OutboxQueue` 根包单一 owner 替换（`inFlight*`/强关结算/预算边界）；1c `_test.go` 发送队列/预算/关闭 helper 全量迁移；Phase 2b `Lifecycle`/`StopState`/`CallbackControl` 根包接入（保留 sync 默认、停止顺序与 faultinject hook）。
  2. **B16b 注册表/锁**：`internal/registry` 接入 `Server.clients`/pendingConns/token/epoch（保留 `ServerMutex` 兼容薄包装与既有锁边）；`ServerMutex` 拆锁前的用途分离与锁序清单；心跳协调器/纯索引抽取。
  3. **B16c owner 与锁边检查**：`broadcaststate.Hub`、`serverstate.Metrics`、`clientstate.ConnState/Identity` 等目标 owner 抽取；新增锁节点/锁边生成与机械检查工具（AST/接口标记）并接入 CI。
- 前置：无（可在 B17/B18 之前或并行启动；根包共享文件单 owner 串行）。
- 验收：根包/`internal/*` 100% 覆盖、`-race -count=3 -shuffle=on`、faultinject 注入关闭/强关/panic/预算异常路径；公开 API/错误语义/同步关闭与回调行为回归；锁边检查无反向边；基准不回归。
- 不包含：SpaceManager 根包替换、公共字段私有化、任何默认值切换（归 B20/B22）。

### B17：P2 回调边界与任务池租约（兼容轨道）

- 状态（2026-12-24，已完成）：B17a 完成（多代任务池租约 `taskLease`/`taskLeaseByPool`、Stop 冻结切点与多池恰好一次释放、`pool.TaskContextPool` 跨代自调用识别，并修复手工赋值 `ws.task` 未登记/未登记池临时租约重试与 Gate 持锁 ctx.Err 审查问题）；B17b 完成（`internal/callbackcontrol` `Sequencer`/Gate/Controller 修复并接入根包：`WSConfig` 新增 `callback_control_enabled`/`callback_timeout_seconds`/`callback_max_concurrency`，默认关闭零行为变化；`OnHandshake` 经共享 `Controller` 超时/有界并发，四类入站消息回调经 per-client `Sequencer` 串行并共享 `Controller`，保持锁外执行、panic 隔离、顺序/背压，超时只提前返回并计残留，Close 关闭 Sequencer；`ServerStats` 新增 `CallbackActive`/`CallbackResidual`/`CallbackTimeouts`/`CallbackAcquired`/`CallbackRejected`）；修复 `OnHandshake` 超时/拒绝中止升级（504/503）与入站回调控制错误上报；根包 100% 覆盖。
- 目标：补齐 P2 剩余可实施切片，默认关闭新增回调控制能力并保证任务池多代租约安全收敛。
- 切片：
  1. **B17a 任务池租约**：`SubmitTask/RunTask` 绑定池代际/租约；`Stop` 等待所有绑定池、旧池只释放一次；运行期 `SetTask` 兼容语义与 v2 移除清单同步更新；换池/并发提交/Stop 重试/任务归属矩阵与 `round9` 行为契约。
  2. **B17b 回调边界**：`OnHandshake` 与入站消息回调的可配置超时/有界并发/残留统计接入根包，默认配置零行为变化；保持锁外执行、panic 隔离、入站顺序/背压；超时只提前返回并计残留，不承诺抢占运行中回调；Stats/契约/README 同步。
- 前置：B16a（关闭/状态容器）；B17b 依赖 `internal/callbackcontrol` 已完成基础。
- 验收：默认配置下全量回归零行为变化；超时/残留/并发上限/关闭/顺序/吞吐测试与基准；多代池/旧池释放/Stop 重试 race/faultinject；100% 覆盖与文档契约。

### B18：P5 时钟与默认日志/观测接入（兼容轨道）

- 状态（2026-12-24，已完成）：B18a 完成（`ReconnectConfig` 内部 clock 注入、退避/稳定期确定性测试，connect 100% 覆盖）；B18b 完成（`WSConfig`/`connect.ClientConfig` 日志采样配置字段默认关闭/校验/Clone/README 同步；`internal/logsample.NewLogger`/`KeepAttr` 包装工厂；connect/root 构造链单次包装且默认关闭同指针零分配，`connection closed`/关闭/重连/启动/未认证/panic 等关键日志保留非敏感 `trace_id`/`span_id` 属性）；B18c 完成（`internal/lograte` 独立包 + 根包 `log_rate.go`/connect `connect/lograte.go` 限频封装迁移至统一 CAS 时间窗决策；`prometheus.Histogram` 固定桶直方图、测试与文档/告警示例完成，作为独立 opt-in 包未自动注册、不改变既有导出文本/默认值）。
- 目标：完成逻辑时间与日志采样的根包/connect 默认集成，保持默认日志不丢错误/终态。
- 切片：
  1. **B18a connect 时钟**：`ReconnectClient` 重连退避/间隔 timer 注入 `Options.Clock`/`clock.Fake` 确定性测试；真实 dial/I/O deadline/性能耗时保持真实时间。
  2. **B18b 日志上下文**：`internal/logsample` 与 trace/回调上下文在 root/connect 默认日志接入；错误/终态/关闭日志永不采样丢弃；配置/默认行为与 README 同步。
  3. **B18c 可选观测深化**：`prometheus` 直方图/告警规则/子模块策略评估（未评审项保持独立 opt-in 包，不引入核心依赖）；日志限频风格统一。
- 前置：可与 B16/B17 并行；根包共享文件单 owner 串行。
- 验收：无 sleep 的确定性重连/退避测试；日志采样不丢 Error+/终态；race/覆盖率/基准无显著回退；`go.mod` 依赖审计。

### B19：P6 性能证据、shadow 与默认化前置评估（兼容/opt-in）

- 状态（2026-12-24，已完成）：B19a 完成（新增 `BenchmarkServerClientsMixedReadWrite`、`BenchmarkShardedMapRangeCompare`、`BenchmarkMapSnapshotCompare`、`BenchmarkShardedPoolSubmitParallelSkewed/Stats` 等并记录本地基准，见 `../performance/p6_profiling.md` §6/§8）；B19b 完成（`Options.LockSampleEnabled` opt-in 默认关闭、`Stats`/`ShardedStats` 新增 `LockAcquireCount/LockWaitCount/LockWaitNanos/LockWaitMaxNanos`，饱和累计/`clock.Fake` 确定性测试/100% 覆盖，仅覆盖 `Pool.mu`；`shadow_observation_test.go` 与 `BenchmarkMembershipShadowCheck` 完成，稳定广播零失配、并发 churn 计失配及版本不变精确复核不变式记录于 `../performance/p6_profiling.md` §7）；B19c 完成（证书热更新评估完成并在 B21c 落地 opt-in 实现；shadow 预检短路**仍保持未启用**：空间级版本在并发成员变更下产生预期失配、短路面向前缀收益有限，缺生产长期观测与评审，文档化理由）；B19a/B22 本地基准与 Map.Range 回滚演练见 `p6_profiling.md` §8/§9。
- 目标：补齐 P7 默认化所需的 profile/shadow/基准证据，仅评估/观测，不切换默认。
- 切片：
  1. **B19a 分片/缓冲证据**：`Server.clients` 读写混合 profile（`server_clients_shards` 0/1/2/8/16）；Pool 分片接入 `Server.Task` 的可行性评估（不默认接入）；`Map.Range` 默认路径接入收益评估（`MapBuffer` 保持 opt-in，除非证据与评审通过）。
  2. **B19b shadow/锁采样**：`Space.memberVersion` shadow 在压力/真实负载模型下的失配统计；仅在零失配证据、回滚开关与复核路径保持下评估预检短路；Pool 锁采样（`ExtendedMetrics` 诊断字段，默认关闭）。
  3. **B19c 证书/策略评估**：服务端证书热更新/轮换、mTLS/SNI 测试矩阵的可行性评估（P4-7 剩余，opt-in，不改严格 wss 默认）；评估结果写入 `p6_profiling.md` 与 `defaultization_evidence.md`。
- 前置：B16/B17/B18（避免在状态/锁重构前采集失效基线）。
- 验收：固定环境命令/结果、benchstat、rollback 开关、内存/GC 指标；不改变任何默认值。

### B20：v2-A 空间单一数据源与字段/锁私有化（主版本轨道）

- 状态（2026-12-24，已完成）：`internal/spacemanager` 纯数据 API 扩展完成（`JoinAllocated`/`MemberVersion`/`ReplaceMembers`/`ReplaceClientSpaces`/`SnapshotSpace(s)`/`RenameSpaceIfEmpty`/`Validate` 等，100% 覆盖）；S0 只读访问器/快照完成（`Client.GetPath/GetRealRemoteAddr`、`SpaceSnapshot`/`Space.Snapshot/IsDeleted/GetOwner/MemberVersion`、`ServerSnapshot`/`Server.Snapshot/SnapshotClients/GetID`、connect `HeartbeatTimeStamp` 等与 `whitebox_accessors_test.go` 集中 helper）；S1 shadow 适配/观测完成（`space_adapter.go` 按命名空间维护 Manager 适配器与诊断计数）；S2 完成（`Manager` 成为成员/token/版本/墓碑/父子/客户端空间关系单一数据源，移除旧字段双写与包级 `spaceRelationMu`，改由适配器 `relMu` 串行化；`GetClients/GetSpaces` 返回独立只读快照 Map，`SetClients/SetSpaces` 收紧为 Deprecated 安全 no-op；根包 `Client/Space/Server` 公共可变字段与锁私有化、兼容访问器/集中 helper 完成；`connect.ClientConnect` 字段/锁私有化并新增 `SetOn*`/访问器迁移）；`SpaceManagerMode` 默认 `manager`（`off`/`shadow` 仅诊断/兼容标签，Manager 始终权威）。
- 目标：应用 V2-1/V2-2/V2-3/V2-4，把兼容轨道登记的破坏性变更集中落地。
- 切片：
  1. **B20a SpaceManager 单一数据源**：`internal/spacemanager.Manager` 接入 `Space`/`Client`/`Server.spaces`；移除 `Space.clients`/`memberTokens`/`Client.spaces` 双写与包级 `spaceRelationMu`；未注册空间/无 `WSServer` 客户端归属按已冻结契约处理；成员不变量/并发 Join-Exit-Delete-Close/Rename/父子环路/广播 token 复核保持。
  2. **B20b 字段/锁与 live Map**：公共可变字段/锁私有化与访问器/快照替换；`GetClients()`/`GetSpaces()` 返回只读视图或快照；移除或收紧 `SetClients/SetSpaces/SetFatherSpace`；`connect.ClientConnect` 字段/锁私有化。
  3. **B20c 迁移面**：示例、README、`round4`/`round7` 等白盒测试迁移到访问器/快照/行为断言；`v2_breaking_changes.md` 迁移指南与兼容矩阵更新；必须保留的只读兼容方法标注 deprecated。
- 前置：B16（状态归属/锁治理基础）；B17 可并行但共享根文件串行。
- 验收：成员不变量/并发压力/race/faultinject/100% 覆盖；公开 API 迁移示例与 `go vet`/`go test` 全量通过；无锁反向边；`v2` 破坏清单与迁移文档一致。
- 风险：测试/示例耦合大，先迁移访问器与测试 helper，再删除字段；根包共享文件单 owner 串行，避免与 B21 并行改同一文件。

### B21：v2-B 协议 v2、TLS、依赖与旧 Pool API（主版本轨道）

- 状态（2026-12-24，已完成）：`internal/protocol` v1/v2 黄金帧互操作/Legacy 类型 1–19/版本协商矩阵/解码降级 fuzz/`DetectCodec`（无状态/并发安全/成功路径零分配，100% 覆盖）完成；B21a 完成（`ProtocolVersion`（`""`/`v1`/`v2`/`auto`，错误码 1044）与 `MapLegacyType7ToSYS`（默认 false）；根包 `protocol_codec.go`/connect `protocol.go` 接入 v1/v2 codec、`auto` 首帧锁定、混用拒绝、广播分组、心跳帧缓存；V2-7 `unauth_control_frame_policy` opt-in 默认 `reject`、`allow_ping_pong` 错误码 1045）；B21b 完成（根包移除 gin/Kratos 公开类型与依赖，核心包 `go list -deps .` 无 gin/Kratos，gin 保留给 `adapters/gin`；`internal/transport` 使用自有接口与标准库 `ServeHTTP`；`RemoteAddr` 规范化与 `EndpointForRequest` 落地；V2-12 旧 Pool `Submit/SubmitContext/Run/Release/ReleaseTimeout/Tune` 与运行期静默换池 `SetTask` 移除，保留 `SubmitTask/RunTask`、`SetTaskChecked` 与 guarded/checked API）；B21c 完成（TLS 证书热更新 opt-in：`ReloadTLSCert`/`tls_reload_interval_seconds`/watcher/失败保旧/测试矩阵；mTLS/SNI 扩展矩阵与 TLS 配置深拷贝修复完成：`tls_mtls_sni_test.go` 覆盖 SNI 多证书/`GetCertificate`/mTLS 真实握手/`RequireTLS`+可信代理/Reload 冲突/过期与错误证书/并发 Start，`tls_server.go` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`；部署侧长稳观测留发布流程）。**默认状态（2026-12-24）**：V2-5 默认已切换为根包/connect `ProtocolVersion=""`→`"auto"`（服务端 auto 首帧嗅探兼容 v1/v2、出站先发先锁 v2；connect 默认优先 v2/心跳 v2），显式 `v1` 保留 v1 黄金帧/`0x5753` 兼容；V2-6 默认已切换为 `MalformedFramePolicy=""`→`"strict"`（首帧/首个畸形断开），显式 `default`/`lenient` 回退保留；`MapLegacyType7ToSYS` 默认 false 仅 v1 生效；默认 v2 与 v1 旧客户端↔auto server 端到端测试完成；严格 wss 仍范围外。
- 目标：应用 V2-5/V2-6/V2-7/V2-8/V2-10/V2-12，并完成 TLS/协议兼容矩阵。
- 切片：
  1. **B21a 协议默认协商**：协议 v2 默认协商启用（`CodecV2`/Legacy 旧类型 6/7 处理），保留 v1 兼容/降级配置（显式 `protocol_version="v1"`）；畸形帧默认严格策略与兼容模式迁移说明（显式 `default`/`lenient`）；未认证控制帧策略按评审结果落定（当前实现默认拒绝非 AUTH 二进制帧，含 PING/PONG）。
  2. **B21b API/依赖清理**：根包移除公开 gin/Kratos 类型与 gin/Kratos 依赖，仅保留标准库入口与 `adapters/gin`、`adapters/kratos`；`RemoteAddr`/`Endpoint` 旧格式按 v2 统一；旧 Pool `Submit/SubmitContext/Run`、旧 `Release/ReleaseTimeout/Tune` 与静默换池行为按 V2-12 移除（保留迁移说明）；`SubmitGuarded/RunGuarded`/checked API 作为迁移目标。
  3. **B21c TLS/兼容矩阵**：自定义 `tls.Config`/`RequireTLS` 保持既有 opt-in 语义与测试；证书热更新若 B19 评估通过则作为独立 opt-in 切片实现（否则记录延后）；v1/v2 黄金帧互操作、fuzz、Legacy 映射、依赖审计（`go list -deps`）与发布示例同步。
- 前置：B20a/B20b 的 API 迁移层；协议/依赖切片可与 B20 并行但共享根包文件串行。
- 验收：v1/v2 互操作矩阵、黄金帧/fuzz、不受信任输入/畸形帧/未认证控制帧安全测试；`go list -deps` 确认核心包无 gin/Kratos；迁移文档/示例/契约全量通过；100% 覆盖与 race/faultinject。

### B22：P7 默认化评审与逐项切换（主版本/默认评审轨道）

- 状态（2026-12-24，已完成）：`defaultization_contract_test.go` 锁定全部 opt-in 默认关闭并同步新默认断言（`protocol_version="auto"`/`map_legacy_type7_to_sys=false`/`malformed_frame_policy="strict"` 及 connect 默认一致），并补充心跳分片/Stop 子配置/Space 广播/connect SendQueue/分片/Map.Range 内部优化边界；`defaultization_evidence.md` 证据矩阵/B19a 基准/B22 逐项评审结论与回滚演练记录完成（`p6_profiling.md` §8/§9；原始记录 `testdata/bench/b22-*.txt`、`b19b-shadow-2026-12-24-*.txt`、`profiles/MANIFEST.txt`，汇总见 p6 §10）；**最终结论：V2-5/V2-6 默认已按 B21 v2 主线目标切换（auto 优先 v2 + strict 畸形帧）；其余 opt-in 能力（未认证策略/LogSample/CallbackControl/锁采样/TLS 热更新/分片/异步广播/零拷贝等）全部保持 opt-in**；仅 `Map.Range` 默认路径内部 `sync.Pool` 有界缓冲复用作为无公开 API/行为/计费变化的内部优化默认启用且可独立回滚。
- 目标：在证据完整前提下逐项决定默认值；未达标项继续 opt-in。
- 规范：
  1. **P7-1 证据冻结**：对每个候选能力更新 `defaultization_evidence.md`：profile/shadow/benchmark、行为/兼容/计费差异、回滚开关、迁移说明、风险接受与门禁结论；候选包括心跳 `index`、共享帧单次计费、Stop async/自适应并发、空间异步广播 7a/7b、connect `SendQueue`、`Map`/`Server.clients`/`Pool` 分片、所有权发送/`FramePool` 默认化、畸形帧严格默认（随 B21）、默认 `OnClosed` 策略等。
  2. **P7-2 独立切换**：每个通过项独立提交/独立回滚，禁止与实现混合；涉及计费/行为/API 变化必须关联 `v2_breaking_changes.md` 与迁移说明；`LegacySelfCallDetection`、`ExtendedMetrics`、`RequireTLS` 等保持 opt-in，除非另有评审结论。
  3. **P7-3 发布准备**：v2 迁移指南、兼容矩阵、CHANGELOG/README/示例/契约测试同步；回滚/降级方案演练记录。
- 前置：B19（证据）、B20/B21（v2 变更落地）、`defaultization_evidence.md` 当前全部默认关闭基线。
- 验收：每项切换均有独立提交 + 回滚演练记录 + 兼容测试；任一回归立即回滚该项；不得以未完成证据切换默认。

### B23：v2 发布门禁与 P8 收尾（发布/持续治理轨道）

- 状态（2026-12-24，已完成）：NOTICE 已最终定稿：`internal/pkg/pool`/`internal/pkg/idgen` 经核实无公开上游提交可追溯，按本地项目代码处理；上游来源无法核实，不再声称特定上游提交/tag/checksum；保留 MIT/版权文本与归档说明（待后续审计补充），不阻塞发布。P8-1 常量治理完成（仅测试/兼容引用错误常量与广播分类别名逐项 Deprecated/v2 处置，`error_constants_contract_test.go` 契约断言，未改 v1 生产行为）。P8-2 非根包测试治理完成（connect/internal/example 等白盒字段访问、固定 sleep/轮询迁移为访问器/行为断言/条件同步；根包仅保留集中 helper 防御性内部注入点，压力/故障注入与 100% 覆盖保持）。CI/发布门禁完成：`.github/workflows/ci.yml` 修复干净 checkout 下 `git diff --check`（`fetch-depth: 0`、PR base.sha/push before 取 merge-base、回退 `HEAD^..HEAD`/根提交 `git show --check`，保留工作区/暂存区检查；新建分支无 before 时仅覆盖最近提交）、保留 lockgraph 检查、接入 `scripts/releasecheck/main.go`（只读离线文档基线/相对链接/gofmt/go.mod verify/vet/契约测试/diff）、新增 `faultinject-stress` job（30m job/15m 测试隔离）；新增 `.github/workflows/release.yml`（`v*` 标签/手动触发）；同步 `CHANGELOG.md`、`v2_breaking_changes.md` 兼容矩阵/迁移回滚、README 门禁/状态与 `docs/README.md` 索引；lockgraph 当时基线刷新并 `-check` 验证为 `76 节点 / 41 边 / 143 未解析`（2026-12-31 当时为 `100 节点 / 56 边 / 157 未解析`（历史；当前 2027-01-01 工作树 `119 节点 / 103 边 / 197 未解析`）） 且同步 plan/blockers/v2/README/status。残余/未决见 `remaining_batches_blockers.md`：范围外四项未实现；生产长期 shadow 观测、固定环境 `ubuntu-latest` benchstat、正式 release signoff 属发布流程项（`CHANGELOG.md` 已定稿 v2.0.0/2026-12-24、发布标签 `v2.0.0` 已准备）；mTLS/SNI 扩展矩阵已覆盖、部署侧长稳观测留发布流程；NOTICE 仅归档说明（非阻塞）。
- 目标：完成 v2 发布门禁与剩余治理收尾。
- 切片：
  1. **P8-1 常量/错误清理**：逐项决策剩余仅测试引用错误常量/分类（生产化/Deprecated/删除），同步测试/文档。
  2. **P8-2 测试治理残留**：迁移剩余固定 sleep/轮询/白盒私有字段访问（B15 已清除 `round9_stop_phase_test.go` 已知项）；保持压力/faultinject 与 100% 覆盖。
  3. **P8-3 文档/NOTICE**：`NOTICE` 已定稿为本地项目代码+归档说明（`internal/pkg/pool`/`internal/pkg/idgen` 无公开上游可追溯，不声称特定上游提交/tag/checksum，保留 MIT/版权文本；后续审计补充不阻塞发布）；README/example/`test/index.html`/迁移指南/基线已同步。
  4. **发布门禁**：v1 兼容回归/互操作矩阵、`go test -race -count=3 -shuffle=on` 关键包、`ws_faultinject`、逐包 100% 覆盖、benchmark/benchstat、`govulncheck`、`go mod tidy/verify`、`gofmt`/`vet`/`git diff --check`、文档/契约一致性检查；任一失败阻断发布。
- 前置：B22 全部通过项完成；B20/B21 迁移文档齐全。
- 验收：发布门禁全绿且状态文档/README/示例/NOTICE/兼容矩阵一致。

## 3. 推进波次与依赖

| 波次 | 批次 | 说明 |
|---|---|---|
| W0 | B16、B17、B18 | 兼容/opt-in 基础收尾；可并行，但根包共享文件按 owner 串行（推荐顺序 B16a → B17a → B16b/c，B17b/B18 按文件边界并行） |
| W1 | B19 | 依赖 W0 完成后的代码采集 profile/shadow/基准；只评估不切默认 |
| W2 | B20、B21 | v2 破坏性变更；B20 先建立 API/锁迁移，B21 协议/依赖部分可与 B20 并行但根包共享文件单 owner |
| W3 | B22 | 依赖 B19 证据与 B20/B21 落地；逐项默认切换 |
| W4 | B23 | v2 发布门禁与 P8 收尾 |

依赖主线：`B16 -> B17/B18 -> B19 -> B20/B21 -> B22 -> B23`（B16 内部 B16a 优先；B17b/B18 可与 B16b/c 并行；B20/B21 之间仅共享根文件串行）。

## 4. 执行与验证规则

1. **提交粒度**：每批每个可回滚切片独立提交；提交信息注明批次与目标（如 `feat: B16a ...`）；禁止在同一提交混入默认切换/无关文档。
2. **根文件所有权**：`server.go`/`client.go`/`space.go`/`space_async.go`/`stop_notify.go` 等根包共享文件任一时点单 owner；跨批共享文件改动先合并/后串行，避免并行冲突。
3. **门禁命令**：每批至少执行 `gofmt -l .`、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=3 -shuffle=1 ./...`（关键包）、`go test -tags ws_faultinject -race -count=1 ./...`、逐包覆盖率、相关基准/benchstat、`git diff --check`；v2 批次额外执行兼容矩阵与依赖审计。
4. **状态同步**：每批结束后更新 `../performance/remaining_plans_status.md`、本文件状态、必要时更新 `v2_breaking_changes.md`/`defaultization_evidence.md`/`remaining_batches_blockers.md`，并将实际提交/基线写入 README 状态段。
5. **失败处理**：任一批失败保留已完成切片、记录阻塞原因并回退未通过部分，不提交半成品；不得跳过钩子或降低覆盖率门槛。

## 5. 风险与缓解

| 风险 | 缓解 |
|---|---|
| P1 根包白盒测试迁移量大、回归风险高 | 先补访问器/行为 helper，分批迁移测试；每切片保持 100% 覆盖/race/faultinject；单 owner 串行 |
| v2 字段/锁/SpaceManager 与测试/示例耦合 | B20a 先完成成员不变量与访问器迁移，B20b 再删除字段/收紧 live Map；提供迁移 shim/文档与兼容矩阵 |
| 协议 v2 默认/旧类型处理破坏 v1 互通 | 黄金帧/互操作/fuzz/降级配置（显式 `protocol_version="v1"`）；v2 默认 `auto` 首帧嗅探兼容 v1 旧客户端，默认 v2 与 v1 旧客户端↔auto server 端到端测试覆盖 |
| 默认化导致性能/语义回归 | 固定环境 `-count=5` 基准/pprof/shadow 证据归档（p6 §10）；V2-5/V2-6 保留显式 `v1`/`default`/`lenient` 回退，其余 opt-in 保持关闭并演练回滚；发布前补 `ubuntu-latest` benchstat/生产 shadow |
| 回调超时/任务池多代租约引入死锁/竞态 | 默认配置不变；任务租约/代际与 Stop 等待矩阵、faultinject/race/压力测试；超时不抢占运行中回调并计残留 |
| 文档/状态再次漂移 | 每批交付包含文档/契约/状态更新；B23 发布门禁包含文档一致性检查；本文件与 blockers/status 互相链接 |

## 6. 明确不做（范围外）

- 服务端 AUTH ACK / 会话恢复（使用方业务协议责任）
- 每 IP 限流、严格 `wss` 默认、`Origin` 白名单（部署/网关/业务边界；`RequireTLS`/自定义 TLS 能力按既有 opt-in 语义保留）
- 未经过独立评审的默认值切换、未在 `v2_breaking_changes.md` 登记的破坏性行为变更
