# 当前架构设计审查报告（第六轮）

> **2027-01-01 后续实施备注（未提交工作树；以下为文档/进展同步，保留审查时点正文与结论）**：**A1 已落地** [`architecture_single_track_decision_2027-01-01.md`](architecture_single_track_decision_2027-01-01.md)（写路径单轨化方向、opt-in/诊断模式保留/转正/删除/待证据分类与条件、迁移回滚、责任与评审触发；未定项标注待评审，不改默认值）。**A2 已落地**：`internal/protocol/negotiation.go` 共享协议协商状态机 + `internal/config.ValidateProtocolConfig` 配置校验，根包与 connect 接入并修复 connect `protocolErr`/畸形帧阈值/错误码与根包不一致。**A3 已落地**：测试注入收敛至 `serverHooks`/`clientHooks`/`spaceHooks` 结构与访问器；测试专用代码（`internal/spacemanager/shadow_diff.go` 等）移至 `_test.go`。**A4 已落地**：删除 `registrationTokenSeq`；`registryEpoch`→`registry.Epoch()`/`legacyRegistryEpoch`；`pendingConns`→`registry.Pending()`/`legacyPendingConns`；生产 `stopRunning/stopDone/stopErr` 收敛到 `stopState`（测试兼容 `stopCompat` 保留）；`state/lifecycle` 共享原子存储（`lifecycle.BindState`）；公开 `Client` 身份字段改为只读同步点。**A5 已落地**：`space_adapter.go` 删除 5 张重复表（仅留 spaces/合并 index/memberClients 与失效规则），未注册空间不再取全局 `unreg.relMu`。**A6 已落地**：lockgraph 扫描器增强（别名/闭包/helper 固定点摘要、Map/MapBuffer/原子摘要表、may-held 边与 unresolved、豁免 reason/owner/deadline、新增 unresolved 默认失败 `unregistered_unresolved`、unresolved 趋势），`releasecheck` 校验 5 份权威文档 lockgraph 数字；基线 119 节点 / 103 边 / 197 未解析。**A7 已落地**：新增 `state_ownership_external_test.go` 公共契约测试（停止/关闭、空间一致性、重连）；本轮另落地 PF-02 完整 Option C、connect 新 opt-in 模式（默认仍 legacy/同步）、根包 `write_engine.go` P2（`writer_pool_enabled` 默认仍 false）、PRF-6c 模板 §4.6；P4 旧路径删除按提案判据未执行，FramePool 默认自动接入/默认 DecodeFrame view 仍未启用；外部验证/独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字仍 NOT EXECUTED；本地验证声明（gofmt/build/vet、test/race/faultinject、`-check` 通过，原始日志未归档）不构成外部签核。

> **审查状态（历史审查时点：代码基线 `f097286` / `v2.2.1`，2026-12-30；初次文档提交 `3477fc0` 当时位于本地 main、尚未推送；后续复核修订已提交为 `c18bbe4` 并已纳入 origin/main；当前 HEAD 为 `e24faca`）**：本轮为**只读架构审查记录**，属仓库内初步复核，非正式独立评审签核；未修改任何业务代码或测试，以下 9 项问题均为待处理建议项（**截至当前未实施/供评审**），整改方案与排期另行评审。审查期间 `go build ./...`、`go vet ./...`、`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`（审查时点 `f097286`：80 节点 / 42 边 / 143 未解析；当时 `e24faca` 纳入 `connect/` 后为 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析））、`go test -count=1 ./...`、`go test -race -count=1 -timeout=5m -shuffle=on ./...` 全部通过。本报告聚焦**架构结构、边界与治理**，不重复第五轮已修复的功能正确性/并发竞态问题（见历史记录 [`design_issues_report_round5.md`](design_issues_report_round5.md)）。本报告为审查时点历史快照，后续代码演进需以新基线复核为准。

- 日期：2026-12-30
- 审查时代码基线：`f097286`（tag `v2.2.1`）；审查时文档提交：`3477fc0`（当时位于本地 main、尚未推送；初次提交仅包含本报告与文档索引；后续复核修订已提交为 `c18bbe4`，当前 HEAD `e24faca`）
- 审查方式：依赖关系与规模静态分析、根包/connect/internal/adapters/prometheus 关键状态与锁路径只读核查、既有设计/性能文档一致性核对
- 审查范围：根包 `ws`、`connect`、`adapters/*`、`prometheus/*`、`internal/*`、`scripts/*` 的包边界、状态归属、扩展模式、兼容层、测试结构与门禁覆盖
- 说明：文中的行号与统计数字均基于审查时工作树；后续代码演进后应以最新基线为准

## 0. 结论概览

当前架构的**分层方向正确**：根包对外暴露 API，`internal/*` 提供纯数据与状态 owner（不反向依赖根包），`connect`、`adapters`、`prometheus` 作为外围包单向依赖根包，在 `go list` 依赖检查范围内未发现循环依赖；状态 owner 抽取、锁图门禁、逐包 100% 覆盖率与 race/faultinject 门禁已建立。

当前架构债务集中在**复杂度与边界收敛不彻底**，本轮共记录 9 项：

| 优先级 | 数量 | 主要风险 |
|---|---:|---|
| P1 | 3 | 根包上帝对象与双份状态投影；per-conn/池化双写模型并存；配置与模式组合矩阵膨胀 |
| P2 | 4 | 根包与 connect 协议状态机重复；生产结构体/生产包混入测试缝与测试专用代码；空间适配层未真正薄化；锁序机械门禁存在未解析盲区 |
| P3 | 2 | 白盒测试与 100% 覆盖率门禁强耦合；文档状态数字与基线漂移 |

关键规模指标：

| 指标 | 数值 | 说明 |
|---|---:|---|
| 根包生产代码 | 20,955 行 / 29 文件 | 全仓生产代码 52,971 行 |
| `Server` | `server.go` 4,243 行 / 160 字段 | 含 65 个 `sync`/`atomic`/`chan` 字段；根包 `*Server` 方法共 245 个（`server.go` 内 130 个）（`server.go:128`） |
| `Client` | 4,182 行 / 86 字段 | 含 47 个 `sync`/`atomic`/`chan` 字段（`client.go:470`） |
| 根包测试 | 115 文件 / 53,067 行 | 生产代码的约 2.5 倍；110 个白盒 `package ws`，5 个黑盒 `package ws_test` |
| `internal/*` 生产代码 | 17,664 行 | 单向依赖、无根包反向引用 |
| `connect` 生产代码 | 7,912 行 | 含独立协议状态机与重连模型 |
| `WSConfig` 字段 | 62 个导出字段 | 另有 2 个未导出字段；含 8 个布尔/模式开关（`EnableHeartbeat` 与 7 个名称带 `Enabled`/`Mode` 的字段）及多种策略枚举（`internal/config/config.go:61`） |
| lockgraph 基线（审查时点 `f097286`） | 80 节点 / 42 边 / 143 未解析 | 未解析分布在 67 个函数（`docs/design/lockgraph_unresolved_audit_2026-12-29.md`）；当时 `e24faca` 纳入 `connect/` 后为 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析） |

---

## 1. P1：高优先架构问题

### 1.1 根包仍是“上帝包 + 上帝对象”，状态 owner 抽取尚未收口

- **证据**：
  - 根包 29 个生产文件共 20,955 行；`Server` 160 字段，`server.go` 内 130 方法 / 根包 `*Server` 方法共 245 个（`server.go:128`），`Client` 86 字段（`client.go:470`），`space.go` 1,903 行（`Space` 定义于 `space.go:45`）；`server.go`、`client.go`、`space_async.go`（2,336 行）、`heartbeat_index.go`（2,042 行）仍承担大量跨域编排。
  - `Server` 内 65 个、`Client` 内 47 个同步原语（互斥锁、原子计数、channel、Once）。
  - 仍存在 owner 与旧兼容读写口、分区状态并存：`lifecycle` 与 `state` 经 `BindState` 共享同一原子存储（`server.go:182-183,383-384`）；`stopState` 为 Stop 权威 owner，但旧字段 `stopRunning`/`stopDone`/`stopErr` 仍作为无 attempt 时的兼容回退（`server.go:175-176,194,392-398,3106-3107`，源码注释说明为兼容旧测试直接注入语义）；`pendingConns`/`registry.Pending` 为手工同步投影（`server.go:198,1299-1304`）；`registryEpoch` 虽注释为只读投影（`server.go:236`），但无 registry 回退路径会直接 `Add(1)`（`heartbeat_index.go:756`）并被心跳索引读取，`registrationTokenSeq` 仅同步、生产代码无读取（`server.go:237,1201-1205`）；心跳状态按客户端分区落在 `heartbeatIdx` 或 `heartbeatCompat` 两份权威容器中（`server.go:231-232`），index 路径同时读取两者，legacy/shadow 走各自路径。`Client` 的公开身份字段与原子 `identity` 快照并存（`client.go:471-476,481`），且公开字段可被外部直接改写，存在与 `identity` 权威值漂移的风险。
  - 虽然 owner 已抽到 `internal/clientstate`、`internal/serverstate`、`internal/registry`、`internal/spacemanager`，但根包仍直接持有并手工同步投影，owner 的“唯一事实源”约束依赖纪律维持。
- **影响**：
  - 新增状态路径需要同时理解多份字段、多把锁与投影同步点，变更耦合面大。
  - 手工同步投影与回退字段存在不一致窗口，后续维护易引入回归；锁序机械检查存在 143 项静态不可解析（审查时点 `f097286`；当前 `e24faca` 为 157 项，见 2.4）。
  - 文件级维护与评审成本高（`server.go`/`client.go` 单文件均超 4,000 行）。
- **建议**：
  1. 以“**删除投影或让投影只读 owner**”为原则继续收敛：能由 owner 实时读取的投影改为只读访问器（如 `pendingConnectionsLocked` 已按 owner 读取，可推广）；必须缓存展示值的字段明确标注更新时机与一致性边界。
  2. 将内聚协调逻辑继续下沉到 `internal/*` 协调器：心跳扫描协调（index/legacy/shadow/校准）、Stop/Close 编排、回调准入与限流、空间广播调度；`Server`/`Client` 退化为组合根 + 公开配置/回调面 + 薄编排。
  3. 以指标驱动验收：`Server` 字段数、同步原语数、可拆协调器数量与单文件行数持续下降；新增字段需归属到明确 owner 或说明必要性。
  4. 私有投影可随 owner 收敛直接删除；公开字段投影（如 `Client.ID` 等）的删除属于公开 API 破坏性变更，应纳入下一主版本（v3）评估；当前版本先停止新增投影。

### 1.2 双写模型长期并存（per-conn `writeLoop` 与 opt-in `writer_pool`）

- **证据**：
  - 多处 `writerPoolMode` 直接判定（`client.go:1615,2016,2284,3097,3104`、`space_async.go:2206,2279`）与池模式相关间接路径（`client.go:1633,1638,2024,2037,2291-2299,3018,3213`、`space_async.go:2214,2226,2287,2301`、`server.go:2984,3874-3881`），`writer_pool.go` 内部判定如 `writer_pool.go:939,1007,1017`；9 个 `writerPool*` 专属字段（`client.go:510-518`）及 Server 侧 `writerPool`/`writerPoolMu`/`writerPoolView`（`server.go:279-281`），`writer_pool.go` 1,154 行，另含独立调度状态机、溢出 worker、去重、批处理、直方图观测与 Stats 字段。
  - 在共享 `sendCh`/`writerDone`/`writerGoroutine` 之外，`Client` 还需维护 `writerPoolSched/writerPoolState/writerPoolEpoch/writerPoolDirty/writerPoolQueuedAt` 等池调度状态（`client.go:470` 起）。
  - 设计文档记录：原 20ms/100ms 尾延迟目标未通过，并已于 2026-12-29 按新口径正式撤销/重定义（N100 基线分档）；当前池模式默认关闭、保持 opt-in，旧 `writeLoop` 路径保留用于回滚（[`writer_pool_architecture_2026-12-27.md`](writer_pool_architecture_2026-12-27.md)）。
- **影响**：
  - 预算结算、租约（claim/finish/settle）、写错误上报、慢消费者丢弃等主体逻辑共享，单条排空共用 `drainQueuedMessage` 与截止时间，但排空循环控制与终态收敛独立（`client.go:2171` 的 `drainSendQueue` 与 `writer_pool.go:1062` 的 `runPoolWriter` 分块排空/终态收敛），池模式还叠加了调度/唤醒/批处理分支，需要面向两套调度模型逐项验证等价；测试矩阵与验证成本随之增加。
  - 两套路径的分支散落在 `Client` 发送/关闭热路径，增加理解与修改成本；长期维持“实验实现 + 默认实现”会持续产生分叉风险。
- **建议**：
  1. 基于基准、灰度与回滚证据明确**生产单一路径**决策：若池化是长期方向，在性能模板/预设中启用并给出默认化时间表，然后收敛并删除旧 `writeLoop` 写路径（或收敛为同步直写兼容路径）；若收益无法稳定证明，将池化降级为内部实验实现（build tag 或独立子包），避免继续在两条路径上新增能力。
  2. 在决策前，继续共享关闭/排空/预算/租约等公共实现，避免在两套路径复制语义；任何新特性只实现于选定主路径。
  3. 验收：写路径分支点从 `Client` 热路径收敛到单一内部接口/调度层，关闭与预算语义只有一份实现。

### 1.3 配置与模式组合矩阵膨胀，且存在“名义模式”

- **证据**：
  - `WSConfig` 62 个导出字段（另有 2 个未导出字段，`internal/config/config.go:61`），含 8 个布尔/模式开关（`EnableHeartbeat` 与 7 个名称带 `Enabled`/`Mode` 的字段），叠加多组策略枚举（均接受空值；前四项由 `ApplyDefaults` 归一化，`heartbeat_scan_mode`/`unauth_control_frame_policy` 依赖运行时回退为 `legacy`/`reject`）：`protocol_version`（`""`/v1/v2/auto）、`malformed_frame_policy`（`""`/default/strict/lenient）、`space_manager_mode`（`""`/off/shadow/manager）、`heartbeat_scan_mode`（`""`/legacy/shadow/index，有效默认 `legacy`）、`stop_notify_mode`、`unauth_control_frame_policy`；另有多个 opt-in 配置项（异步广播、回调控制、writer 池、日志采样、共享帧单次计费、TLS 热更新/`RequireTLS`、全局排队字节上限 `max_total_queued_bytes`、慢消费者阈值、升级并发准入、`server_clients_shards` 分片、Legacy 类型映射等）及 opt-in API（FramePool/Owned send、分片 Map/Pool 等）。
  - `space_manager_mode` 的 `off`/`shadow` 语义已弱化：Manager 始终为权威数据源，`off` 仅影响配置应用时是否预创建适配器（仍会按需懒创建）与 Stats 模式展示（`server.go:751,3910`、`space_adapter.go:173-199`），`shadow` 仅累计不变量校验统计（`space_adapter.go:976-990`）。配置面仍对外暴露三种模式，易被理解为行为可选。
  - 多个 opt-in 子系统共享同一关闭/停止/广播/心跳生命周期，组合爆炸难以穷举验证。
  - `heartbeat_scan_mode` 的有效默认 `legacy` 来自 `internal/heartbeat.NormalizeMode` 对空值的映射（`ApplyDefaults` 不直接归一化该字段）。
- **影响**：
  - 配置组合与行为路径的正交测试难以覆盖全部组合，可能存在潜伏组合缺陷；文档、示例与运维配置矩阵持续膨胀。
  - 名义模式与仅诊断用途的开关增加认知负担，并保留大量分支与统计字段。
- **建议**：
  1. 定义少量**受支持 profile/预设**（如默认、性能、安全），并校验互斥/不支持组合；文档明确推荐组合。
  2. 对已结题的诊断模式制定退场计划：`space_manager_mode=off/shadow` 与 `heartbeat_scan_mode=shadow` 在证据归档后移除或降级为测试专用；`space_manager_mode` 保留默认 `manager`；`heartbeat_scan_mode` 的 `legacy`/`index` 去留由性能证据与默认化评审决定（当前默认 `legacy`）。
  3. 每个 opt-in 开关设定“转正或删除”的决策期限，避免永久双轨；新增开关需说明目标 profile 与回滚方式。
  4. 运维面通过 profile 模板暴露，而非要求使用方理解全部布尔/枚举字段。

---

## 2. P2：中优先架构问题

### 2.1 协议协商状态机在根包与 connect 重复实现，配置校验同步重复

- **证据**：
  - `protocol_codec.go`（251 行）与 `connect/protocol.go`（298 行）的状态机主体逐函数对应：模式归一、`newConnProtocol`/`newConnectProtocol`、`protocolState`、`outboundVersion`、`encodeFrame`/`encodeJSONFrame`、`lockedState`（`protocol_codec.go:102` / `connect/protocol.go:107`）、`validateOutboundFrame`、`decodeWithCodec`/`decodeConnectFrameWithCodec`、`lockAutoInbound`、`decodeInbound`（`protocol_codec.go:210` / `connect/protocol.go:247`）；差异主要为 connect 额外缓存心跳帧、`protocolState` 零值来源不同（根包经 `effectiveConfig` 可能带入 `MapLegacyType7ToSYS`，connect 零值固定 `""`/false）、根包共享 `defaultV1ConnProtocol`（`protocol_codec.go:68`）及 connect 拆出 `decodeUnlockedAuto`（`connect/protocol.go:191`）；两端错误类型/文案均复用共享底层。
  - 双端已出现语义分叉：第五轮报告记录根包与 connect 的 `protocolErr` 语义不一致并做了部分修复，但当前根包按 `protocolErr` 区分协议级错误与显式 v1 解码错误并套用畸形帧策略（`client.go:3930-3947`），connect 仍在 `connect/client.go:1967` 丢弃该标志并统一以 `DATA_SCHEMA_ERROR` 调用 `reportMalformed`（仅帧大小前置检查可报告 `MESSAGE_TOO_LARGE`）；结果是显式 v1 解码错误在根包始终立即关闭，而 connect 在 `default`/`lenient` 下继续读取，且根包 `default` 有 16 帧阈值而 connect 始终放行，错误分类也不一致。
  - `max_message_size`/协议版本校验在 `internal/config.Validate` 与 `connect.validateProtocolConfig` 各维护一份，主体规则与错误码一致但文案不同（`max_message_size` 与 `max message size`）；根包在 `internal/config/config.go:436` 直接拒绝负数，两端均校验 `>MaxFrameSize` 与 auto/v2 的 8 字节下限；connect 将 `<=0` 归一为默认 4MB，并在 `connect/client.go`/`connect/reconnect.go`/`connect/logsample.go` 拒绝小于最小帧长的配置。
- **影响**：协议规则变更（版本锁定、畸形帧策略、Legacy 类型映射、大小校验）需双端同步修改；当前已存在 `protocolErr`/畸形帧处理分叉，测试也需双份对照。
- **建议**：
  1. 将协议协商状态机下沉到 `internal/protocol`（单一份 `Negotiation`/`ConnProtocol` 实现，错误映射、零值配置来源与心跳帧缓存通过参数/选项注入），根包与 connect 只保留薄包装，并用对照测试锁定差异语义（含负数上限校验与错误文案）；注意 `internal/protocol` 当前仅依赖标准库且 `internal/config` 已依赖它，下沉时不得反向导入 `internal/config`/根包/connect，以免形成循环依赖。
  2. 配置校验收敛到 `internal/config`，`connect` 的 `ClientConfig` 复用公共校验函数与错误码映射。
  3. 先修复现有 `protocolErr` 分叉并对齐错误分类，再补双端同一状态机实例的对照测试，杜绝再次分叉。

### 2.2 生产结构体混入测试缝，生产包包含仅测试使用的代码

- **证据**：
  - `Server` 含 10 个可注入 Fn/Hook 字段：`listenFn`、`heartbeatCheckFn`、`nextClientIDFn`、`newClientUUIDFn`、`newSnowflakeFn`、`newPoolFn`、`frameBudgetReserveHook`、`heartbeatScanTimingFn`、`heartbeatRebuildFailHook`、`logNow`（`server.go:188-253`），另有仅测试使用的可替换时钟 `clock`（`server.go:216`），合计 11 个注入字段；`heartbeatClockBound`（`server.go:217`）为绑定检测派生状态，不是注入字段。`Client` 含 `sendEnqueueHook`、`logNow`（`client.go:500,552`）；`Space` 含 `jsonMarshal`（`space.go:58`）。
  - `internal/spacemanager/shadow_diff.go` 690 行（`CompareStates` 等，`internal/spacemanager/shadow_diff.go:176`）仅被 `shadow_test.go` 引用；`space_adapter.go:967` 的 `snapshotState` 无生产调用点。
  - `internal/faultpoint` 通过构建标签/空实现控制故障注入点，但部分测试专用 hook 字段仍常驻生产结构体。
- **影响**：
  - 测试关注点污染核心数据结构；其中 `sendEnqueueHook`、`frameBudgetReserveHook`、`jsonMarshal` 位于热路径，其余测试注入/Hook 字段主要增加结构体与分支审查/覆盖成本（`logNow`、扫描计时、重建及构造类 hook 不在热路径）。
  - 仅测试使用的生产包代码仍计入包构建与 100% 覆盖率统计，易诱发为覆盖而测试。
- **建议**：
  1. 测试注入统一收敛为构造期只读的 `hooks` 结构（或 build-tag 文件中的扩展字段），生产代码只通过单一访问器读取，避免散落字段。
  2. 纯测试支撑代码（如 `shadow_diff.go` 的差异比对/快照）移出生产包（改 `_test.go` 或独立测试辅助包）；保留生产需要的快照仅按真实调用点裁剪。
  3. 生产结构体中禁止新增“仅测试”字段与注释，评审时作为检查项。

### 2.3 空间适配层未真正薄化，单一数据源仍附带适配器级状态

- **证据**：
  - `space_adapter.go` 1,024 行，除 Manager 单一数据源外仍在适配器层维护非权威指针缓存 `spaces`/`spaceKeys`/`spaceNames`/`byName`/`byKey`/`clients`/`memberClients`（`space_adapter.go:77-83,115-147`，文件头声明其不构成成员关系权威），并含未注册命名空间特殊处理（`unregisteredSpaceAdapterForShadow`/`detachSpaceForRegister`/`registerSpaceWithMembers`/`dropSpaceMapsLocked` 等，`space_adapter.go:158-168,404-432,454-509`；`trackSpace`/`bindClient`/`resolveClient` 位于 324-354，生产无调用、仅测试使用）。未注册 Space（无 `WSServer` 归属）与已注册空间共用同一适配器实现，但使用不同命名空间的适配器实例，并在注册时迁移成员（`server.go:4018,4021,4075-4076`）。参数非空的 `Server.JoinSpace`（含已注册空间）都会先取全局 `unreg.relMu`（`server.go:4018`）再取本 Server 适配器 `relMu`（`server.go:4021`），因此跨 Server 串行化；`Client.JoinSpace`/`Space.Join` 不经过该全局锁。`Client.spaceRefs` 是由适配器在成员加入/迁移/退出时维护与清理的反向指针投影（`client.go:490`；`space_adapter.go:358-377,503,519,572`、`client.go:3033,3196`），并非只读视图。
- **影响**：Manager 已是权威成员表，但适配器层仍保留同锁域派生指针缓存与 `Client.spaceRefs` 反向投影，需要与 Manager 保持一致；适配层与 Manager 之间多出一层维护面，未注册命名空间的全局 `relMu` 还会串行化所有参数非空的 `Server.JoinSpace` 调用（含已注册空间）。
- **建议**：
  1. 明确适配器只做“根包类型 ↔ Manager 纯数据类型”的转换与加锁顺序协调，不再保存需要与 Manager 同步的第二份索引；确需指针缓存时明确失效与清理契约并补不变量测试。
  2. 保留未注册空间（`NewSpace`→`JoinSpace`）的公开契约与既有测试；若将其收敛为一等命名空间，需保留成员迁移语义并移除全局锁串行化，不应简单删除特例。
  3. 用成员不变量测试持续验证 `Manager`、`Space` 视图与 `Client.spaceRefs` 三者一致。

### 2.4 锁序机械门禁存在未解析盲区

- **证据**：
  - lockgraph 基线（审查时点 `f097286`）80 节点 / 42 边 / **143 unresolved**，分布 67 个函数；按原因分布：`unknown lock summary` 54（37.8%）、`unknown receiver type` 52（36.4%）、`unknown callee` 36（25.2%）、`unknown lock identifier` 1（0.7%）（[`lockgraph_unresolved_audit_2026-12-29.md`](lockgraph_unresolved_audit_2026-12-29.md)）。**当时 `e24faca` 基线（历史）**：纳入 `connect/` 后为 100 节点 / 56 边 / 157 未解析（当前 119/103/197）（新增 14 项 connect 保守 unresolved，见 `internal/lockgraph/README.md` 与 `performance_implementation_review_2026-12-31.md` §10 L6）。
  - 主要集中：`server.go` 49、`space_async.go` 33、`client.go` 22、`internal/broadcaststate/hub.go` 8。
  - 审计结论（2026-12-29，基线 `c5980c4`，非正式独立评审）称“截至该次复核均为保守标记、无真实锁风险”，但结论来自一次性人工复核；基线 JSON 已于 `f097286` 刷新（仅行号/表达式更新，节点与边集合不变），审计文档正文中的行号/表达式为历史快照。扫描器已能传播同包函数/方法调用与函数字面量（`internal/lockgraph/scan.go:392-447,574-595,1151-1195,1507`），未解析项主要是跨包/接口/外部类型方法、泛型 `Map.*` 与间接闭包/回调，且仅单层传播，函数字面量获取的锁不回传外层状态。更关键的是，未知调用解析路径的未解析记录与锁边都受 `len(st.must)>0`（确定持锁）限制（`internal/lockgraph/scan.go:1178,1188,1191`）：分支内仅可能持有（may-held）的锁时不会建边，也不会记录 `unresolved`（该结论为基于扫描器实现的静态推断，尚未做样本统计；`applyLockCall`/deferred/go 等其他路径仍可独立产生 `unresolved`，但覆盖不到该场景）；`unresolved` 条目不是已解析锁边，不产生锁边。
- **影响**：后续若在这些未解析调用内部新增取锁或回调，可能绕过反向边/未登记检查；锁序与环检查仅覆盖 42 条已解析边（门禁另校验节点/边/unresolved 的登记与过期），易被误读为完整锁序证明。
- **建议**：
  1. 扩展扫描器：支持跨包/多层 helper 摘要传播、为泛型 `Map`/已知 owner 类型方法建立锁摘要表、跟踪局部锁变量别名，并覆盖仅可能持锁分支下的已解析调用锁边与未知调用记录（当前被静默跳过）；以可解析调用覆盖率与新增未解析项趋势跟踪进展，而非要求“单调下降”。
  2. 对暂时无法解析的项引入显式豁免标注（含原因与责任人/期限），纳入基线并在变更时告警，而非仅靠人工审计文档。
  3. 在 CI 报告中输出 unresolved 趋势，新增未解析项默认失败或需评审确认。

---

## 3. P3：低优先与一致性项

### 3.1 测试结构与实现细节强耦合

- **证据**：根包 115 个测试文件中 110 个为白盒 `package ws`，仅 5 个为 `package ws_test`；根包测试 53,067 行 vs 生产 20,955 行（约 2.5 倍）；逐包 100% 覆盖率门禁（CI coverage job）。
- **影响**：白盒测试直接依赖未导出字段/helper/锁契约，重构（如继续下沉协调器）阻力大；100% 覆盖率存在为不可达防御分支编写或保留耦合测试代码的倾向。
- **建议**：
  1. 新增与重构优先写公共 API 行为测试与不变量测试；白盒测试随 owner 迁移逐步转为访问器/快照断言，而非一次性重写。
  2. 对确属不可达/平台防御的分支支持显式覆盖率排除并记录理由，避免驱动生产结构为测试让路。
  3. 将“测试只依赖公开契约”的比例作为长期改进指标。

### 3.2 文档状态数字与基线漂移

- **证据（审查时点 2026-12-30 历史记录）**：审查时 `docs/design/v2_breaking_changes.md` 与 `docs/design/state_ownership_refactor_plan.md` 仍写 lockgraph “76 节点 / 41 边”（正文多处），审查时实际基线（`f097286`）为 80 节点 / 42 边 / 143 未解析（`docs/README.md` 已更新为 80/42/143）；**2026-12-31 核对更新（历史）**：`e24faca` 纳入 `connect/` 后当时基线为 100 节点 / 56 边 / 157 未解析，`state_ownership_refactor_plan.md` 当时同步；当前 2027-01-01 工作树为 119 节点 / 103 边 / 197 未解析，`v2_breaking_changes.md` 当前无旧数字；大量设计/性能文档顶部快照横幅固定于不同历史 commit（`572fdbd`/`8cc6530`/`c14d6bf`/`18d3db2` 等），状态描述存在重复与过期风险。
- **影响**：读者难以判断哪份文档是当前权威状态；发布门禁与人工核对易被过期数字误导。
- **建议**：
  1. 保留一份权威“当前设计与发布状态”文档（或由脚本生成的状态摘要），其余历史报告/方案明确标注为历史快照。
  2. 建议将关键数字（lockgraph 节点/边/unresolved、当前版本、基线 commit）纳入 `releasecheck` 校验，与基线文件一致（当前 `releasecheck` 的文档项校验链接/关键词/基线 commit 一致性等，未校验节点/边数）。

---

## 4. 建议推进顺序（供评审，未实施）

| 阶段 | 主题 | 覆盖问题 | 优先级 | 退出条件（建议） |
|---|---|---|---|---|
| A1 | 方向性决策：写路径单轨化、opt-in 开关与诊断模式退场清单 | 1.2、1.3 | P1 | 形成书面决策（保留/转正/删除与时间表）；不再新增双轨能力 |
| A2 | 协议协商与配置校验收敛到 `internal` | 2.1 | P2 | 根包/connect 无重复状态机；双端对照测试通过；无行为变化 |
| A3 | 测试缝与测试专用生产代码清理 | 2.2 | P2 | 测试注入集中为构造期 hooks；`shadow_diff` 等移出生产包；覆盖门禁不降级 |
| A4 | 根包状态归属与投影收敛 | 1.1 | P1 | `Server`/`Client` 字段与同步原语数量下降；投影均由 owner 读取或明确边界；私有投影可直接删除，公开字段投影的删除留 v3 评估 |
| A5 | 空间适配层收敛（非权威指针缓存/未注册空间特例/模式退场） | 2.3 | P2 | 适配器只做类型转换与锁序协调；指针缓存有失效契约与不变量测试；未注册空间保留公开契约并收敛为一等命名空间/明确锁串行化处理 |
| A6 | 锁图门禁增强与文档单一真源 | 2.4、3.2 | P2/P3 | unresolved 趋势可追踪并有豁免机制；关键状态数字由门禁校验 |
| A7 | 测试架构演进（持续项） | 3.1 | P3 | 新增测试以公共契约为先；白盒测试随重构递减 |

依赖关系：A1 为方向性前置，其模式退场决策影响 A4/A5 的清理范围（未注册空间公开契约需保留，见 2.3）；A2 独立可并行；A3 与 A4 均触及根包结构与测试，建议同迭代并行并在评审中合并检查；A5 与 A4 可并行；A6 建议优先或并行推进以降低重构期间的锁序盲区；A7 贯穿后续迭代。

所有阶段均需保持现有门禁不降级：`gofmt`、`go vet ./...`、`go test ./...`、`go test -race`、`faultinject`、lockgraph `-check`、`scripts/releasecheck`、逐包覆盖率要求；涉及锁变化需更新 `docs/design/lock_graph.json` 基线；涉及默认行为/公开 API 变化需走版本与迁移评审。

---

## 5. 未纳入本报告范围

- 第五轮已修复的功能正确性、并发竞态与安全缺陷，不重复列出；如仍存在回归应单独跟踪。
- 性能 SLO 数值（如广播尾延迟、50k 容量、writer 池目标）不在本轮重新评估；仅把其架构含义纳入双轨决策输入。
- `scope_boundaries.md` 中的范围外四项（服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）保持不变，不因本报告重新纳入。

---

## 6. 附录：审查方法与可复现统计

审查命令（2026-12-30，基线 `f097286`，全部通过）：

```text
go build ./...
go vet ./...
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
# lockgraph: OK (80 nodes, 42 edges, 143 unresolved)  # 审查时点 f097286
# （当前 e24faca 纳入 connect/ 后为 97 nodes, 53 edges, 157 unresolved）
go test -count=1 ./...
go test -race -count=1 -timeout=5m -shuffle=on ./...
```

> 说明：race 门禁实际以 `go test -race -count=1 -timeout=5m -shuffle=on ./...` 执行，全部包通过。

统计口径：

- 生产/测试行数：按 `.go` 文件排除 `_test.go` 统计，根包取仓库根目录直属文件。
- 字段/方法数：对 `type Server struct`/`type Client struct` 块内字段行计数；`server.go` 内 130 个方法按 `server.go` 中 `*Server` receiver 统计，根包 `*Server` 方法 245 个按仓库根目录直属非测试 `.go` 文件统计。
- 白盒/黑盒测试：按 `*_test.go` 的 `package ws` 与 `package ws_test` 声明计数。
- 依赖关系：`go list -f '{{join .Imports "\n"}}'` 检查 `internal/*` 是否依赖根包（结果为零）。
- 文档/规模/配置数字：`grep`/`wc` 直接统计当前工作树文件。
