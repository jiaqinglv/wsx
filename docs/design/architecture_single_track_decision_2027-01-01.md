# 架构决策：写路径单轨化与 opt-in/诊断模式退场（2027-01-01）

> **状态：仓库内架构决策文档（方向性决策/待评审项已显式标注），不是正式独立评审或外部签核。** 本文依据第六轮架构审查 [`design_issues_report_round6.md`](design_issues_report_round6.md) §4 A1（写路径单轨化、opt-in 开关与诊断模式退场清单）编写；仅更新文档，不修改任何代码、脚本、测试、CI 或配置默认值，不编造测量值/生产证据/签名。代码基线 `e24faca` + 2027-01-01 工作树未提交实现；文中“当前默认”以 `internal/config/config.go`、`connect/` 配置结构与 `defaultization_contract_test.go` 为准，本节仅记录工作树时点状态。

## 1. 背景与范围

第六轮审查 §1.2/§1.3 指出：根包 per-conn 写路径与 opt-in `writer_pool` 双轨并存；connect 同步写、opt-in `single_writer`/`WritePool`/`SendQueue`/断线 outbox 等写/客户端模式叠加；配置与模式组合矩阵（`heartbeat_scan_mode`、`space_manager_mode`、`writer_pool_enabled`、`space_broadcast_async_enabled`、日志采样/回调控制/Stop async、TLS、FramePool/零拷贝、分片 Map/connect 模式等）膨胀，并存在仅诊断用途的名义模式。A1 要求形成书面决策：写路径单轨化方向、opt-in 开关与诊断模式退场清单（保留/转正/删除/待证据）、迁移回滚与责任/评审触发条件；A1 退出条件为“形成书面决策（保留/转正/删除与时间表）；不再新增双轨能力”。

范围与边界：

- **在范围内**：写路径与写调度方向的单一化方向；根包/connect opt-in 能力与诊断模式的分类、退场/转正条件、回滚与评审责任；与 A4/A5 清理范围的衔接。
- **不在范围内**：本次不切换任何默认值、不删除任何模式/字段/API、不修改性能数值承诺（SLO 口径见 [`slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md)）；范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）保持关闭（[`scope_boundaries.md`](scope_boundaries.md)）；外部生产 shadow/灰度/独立签核仍为 NOT EXECUTED（[`prf6c_signoff_template_2026-12-31.md`](../performance/prf6c_signoff_template_2026-12-31.md)）。
- **时间表口径**：本轮交付方向与清单；具体删除/转正版本号或日期尚未定案，统一标注 **待评审**，以 §5 的评审触发条件与证据门槛为准，不在本文编造日期。

当前工作树时点默认（只读记录，非本次更改）：

| 配置/模式 | 当前默认（工作树） |
|---|---|
| `heartbeat_scan_mode` | 空值归一化为 `index`（显式 `legacy`/`shadow` 可回退） |
| `space_manager_mode` | 空值归一化为 `manager`（`off`/`shadow` 仍可配置，属诊断模式） |
| `writer_pool_enabled` | `false`（opt-in；启用时默认 PF-08 快慢/驱逐策略，内部 `legacyPolicy` 可回退） |
| `space_broadcast_async_enabled` | `false`（opt-in；`SetSpaceBroadcastBatchSize` 默认 1） |
| `log_sample_enabled` / `callback_control_enabled` | `false` / `false` |
| `stop_notify_mode` | `""`/有效 `sync`（`async` 为 opt-in） |
| `client_error_report_mode` | `""`/`sync`（`async` 为 opt-in） |
| `shared_payload_single_charge` / `shared_payload_legacy_billing` | `true` / `false`（显式回退旧计费） |
| `on_connect_combined_quota` / `on_connect_combined_quota_legacy` | `true` / `false`（显式回退旧配额） |
| `server_clients_shards` / `ws.NewMap` | 默认 16 分片 / 默认 16 分片（显式 0/1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片） |
| `require_tls` / TLS 热更新 | `false` / opt-in（`ReloadTLSCert`/watcher） |
| `FramePool` / 所有权发送 / 协议 view/池化 API | 仅显式 opt-in API；默认安全拷贝路径，FramePool 自动接入与默认 `DecodeFrameView` 未启用 |
| connect `WriteEngineMode` | `""`/`legacy`（`single_writer` 为 opt-in） |
| connect `SendQueue.Enabled` | `false`（opt-in 异步队列） |
| connect `ClientsRegistryMode` | `""`/`legacy`（`rcu` 为 opt-in） |
| `SharedWritePool` / `TimerScheduler` / 断线 outbox | opt-in（outbox 默认关闭，至少一次语义需显式启用） |
| 默认 `prometheus.MetricsText`/`Handler` | 不含 WriterPool/SpaceManagerShadow/广播阶段/回调扩展指标（opt-in/metricsadmin） |

## 2. 写路径单轨化方向（方向性决策；未定时间表/默认切换待评审）

### 2.1 总方向

1. **单一执行路径 + 一份公共语义**：长期收敛为“一条默认可执行写路径 + 一份公共写调度/排空/预算/租约/关闭语义”。写错误、慢消费者、去重、预算结算、租约（claim/finish/settle）、排空与关闭终态等主体语义只能有一份实现（优先下沉到内部共享层），禁止在两套写路径中复制逻辑或各自新增能力。
2. **不再新增双轨能力**：自本决策起，新增写/广播/调度特性只实现于选定主路径或公共内部层；如需新增 opt-in，必须说明目标 profile、退出/转正条件与回滚方式，并经评审（A1 退出条件）。
3. **默认切换与删除均需证据门槛**：任何默认路径切换、回退路径删除或 opt-in 转正/删除，必须满足 §5 的证据与评审要求（含兼容/迁移说明、回滚演练、本地门禁、适用项生产 shadow/灰度与独立签核）；在此之前保持现有默认与显式回退，不静默改变语义。

### 2.2 根包（`ws`）写路径

- **当前形态**：每条连接 `sendCh` + `writeLoop`（perconn）为默认可执行路径；Server 级 `writer_pool` 为 opt-in（`writer_pool_enabled=false`），启用时走独立调度/worker 模型但共享预算/租约/排空主体语义。
- **方向决策**：
  - 单轨化目标为“统一内部写调度接口 + 单一主路径”，根包热路径不再长期维护两套并行调度状态机（`Client` 内的池调度状态与 `drainSendQueue`/`runPoolWriter` 两套排空循环）。
  - **`writer_pool` 分类：待证据（当前保留 opt-in，不转正、不立即删除）**。转正为唯一写路径的条件见 §3/§5（双基线可复现证据、慢消费者与公平性/驱逐验证、Tier 口径达标、兼容/迁移说明、回滚演练、适用项生产 shadow/灰度/独立评审）。既有记录显示 Tier B pool4 20k 写等待未达 ≤20k 100ms 目标（[`slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md) §9、[`writer_pool_workers_ab_2026-12-27.md`](../performance/writer_pool_workers_ab_2026-12-27.md)），因此**本轮不转正**。
  - 若评审认为池化收益无法稳定证明或长期维护不划算，则将其降级为内部实验实现（独立子包/build tag 或显式实验构建）并**删除**其默认注册与热路径分支（分类转为删除）；该取舍**待评审**，评审前保持 opt-in 并继续共享公共语义实现，避免分叉。
  - 在单轨化完成前，根包私有的池调度/兼容投影应随 A4 状态归属收敛逐步清理；公开 API/字段删除属主版本评估范围（v3 评估，不在本轮）。

### 2.3 connect 写路径与客户端模式

- 当前形态：同步发送为默认；`WriteEngineMode=""`/`legacy` 为默认，`single_writer` opt-in 提供单写引擎（统一 AUTH/Ping/Pong/心跳/owned 写顺序与同步等待真实写结果）；`WritePool`/`SharedWritePool`/`TimerScheduler`/断线 outbox 为 opt-in 子项；`SendQueue.Enabled=false` 为默认，显式启用时为有界异步发送队列（独立 API 语义）；`ClientsRegistryMode=""`/`legacy` 为默认，`rcu` 16 分片为 opt-in。
- **方向决策**：
  - **长期唯一写引擎候选为 `single_writer`（每连接单写所有权 + 可选共享写池）**：connect 的同步写、认证/控制帧/心跳/owned/关闭写顺序与终态收敛统一到该写引擎语义；`legacy` 写路径定位为兼容/回退路径。**`single_writer` 分类：待证据（保留 opt-in，默认不切换）**；转正条件为 Wait/慢网络 profile、兼容语义/公开同步 Send 契约对照、关闭/排空/租约/错误路径验证、回滚演练与评审；转正后计划删除 `legacy` 分叉写实现（该删除**待评审**）。
  - **`WritePool`/`SharedWritePool`**：仅在显式 opt-in 下保留；是否随 `single_writer` 转正成为唯一调度实现或作为独立 opt-in 保留，**待评审**（需共享写池公平性/隔离/慢网络/回滚证据与 API 兼容评估）。
  - **`SendQueue`（异步发送队列）**：属于公开异步发送 API/语义，不是同一同步写语义的重复实现；分类 **保留（opt-in API）**。是否默认开启或长期支持范围**待评审**（需 Wait/慢网络 profile、错误通知/关闭排空/兼容迁移说明、回滚演练）。
  - **断线 outbox**：分类 **待证据**（保留显式 opt-in，默认关闭；至少一次语义、容量/拒绝策略、重连代际与幂等边界需专项评审；未通过则删除或降级实验）。
  - **`TimerScheduler`**：作为公共定时器实现分类 **保留（内部/opt-in）**，若 `single_writer`/共享写池转正则随其收口，不单独作为对外模式。
  - **`ClientsRegistryMode=rcu`**：分类 **待证据**（保留 opt-in，默认 legacy；按 RCU 兼容投影/快照语义、重入/关闭/内存与性能证据评审；未通过则删除或保留为内部实验）。`legacy` 在 RCU 转正前保留为回退路径。
  - **`sendCh`/write 归 connect 既有默认路径**：在 `single_writer` 转正前不改变默认，也不新增第三种写引擎。

## 3. opt-in 开关与诊断模式退场清单

分类定义（每项给出主分类；括注说明保留/退场阶段）：

- **转正**：已/将作为默认路径并保留显式回退的既有能力；默认已转正者记录回退开关与后续清理评审。
- **保留**：长期支持（可为默认或显式 opt-in），不作为退场删除对象。
- **删除**：计划移除；须先满足条件、提供迁移/兼容说明并经评审，未满足前保持现状。
- **待证据**：方向未定，需按条件补齐证据后再由评审决定转正/保留/删除；**决策未定项统一标注待评审**。

| 能力/开关/诊断模式 | 当前默认/状态（工作树） | 分类 | 退场/转正/保留条件 | 回滚/迁移要求 | 负责与评审 |
|---|---|---|---|---|---|
| `heartbeat_scan_mode`（`index`） | 空值→`index`（已翻转，显式 `legacy`/`shadow` 可回退） | **转正**（`index` 主路径已实施）；旧 `legacy` 回退路径 **保留（回退）→待证据后评审清理**；`shadow` 诊断模式 **待证据（目标删除）** | `shadow` 删除条件：生产/预发长期 shadow 证据归档（[`prf6c_signoff_template_2026-12-31.md`](../performance/prf6c_signoff_template_2026-12-31.md) §4.6）、调用方/文档/测试无诊断模式依赖、迁移说明与评审通过；未满足前保留。`legacy` 仅在回退与 A4/锁拆分收敛证据齐备后另评是否删除 | 回退：显式 `heartbeat_scan_mode=legacy`；保留 `HeartbeatShadowChecks/Mismatches` 观测；删除 `shadow` 需版本/配置迁移说明（非法值或移除后的错误码/兼容行为待评审） | 根包心跳 owner；架构评审 + QA/门禁；删除/默认变更触发 §5 |
| `space_manager_mode`（`manager`/`off`/`shadow`） | 默认 `manager`；`off`/`shadow` 仅诊断（Manager 始终为权威数据源） | `manager` **保留（唯一权威默认）**；`off`/`shadow` 诊断模式 **待证据（目标删除）** | 删除条件：生产/预发长期 shadow 证据归档（`SpaceManagerShadowMismatches`/checks）、确认 `off`/`shadow` 无生产调用方、配置校验/兼容迁移与评审通过；删除后配置值兼容策略（报错/忽略映射）**待评审** | 回退：`space_manager_mode=manager`（关闭诊断为 manager）；迁移说明须明确 `off`/`shadow` 非行为开关、删除属配置兼容变更 | 根包空间/适配层 owner；A5 协同；评审触发 |
| `writer_pool_enabled` | `false`（opt-in；启用时 PF-08 默认策略，内部 `legacyPolicy` 可回退） | **待证据**（保留 opt-in；转正或降级/删除 **待评审**） | 转正条件：默认 vs pool 双基线可复现、慢消费者/公平性/驱逐验证、Tier B 等待等既有记录达标、生产 shadow/灰度、兼容迁移说明、回滚演练与评审；若收益不足则降级内部实验并删除热路径分支 | 回退：`writer_pool_enabled=false` 并重启/验证清理；删除需配置废弃说明与公开 API 评审 | 根包写路径 owner + 性能 owner；外部证据/独立评审触发 |
| `space_broadcast_async_enabled` | `false`（opt-in；`SetSpaceBroadcastBatchSize` 默认 1） | **待证据**（保留 opt-in；转正或删除 **待评审**） | 转正条件：顺序/失败/可见性语义迁移说明、认证槽饱和与有界队列证据、生产 shadow/灰度、回滚演练、评审；不满足则删除候选并保留同步广播唯一主路径 | 回退：`space_broadcast_async_enabled=false`；删除需公开配置/API 与行为迁移评审 | 根包广播 owner；评审触发 |
| `log_sample_enabled`（日志采样） | `false`（默认关闭零包装） | **保留（opt-in）**；是否转正/删除 **待评审**（待证据） | 转正/删除条件：生产日志量/丢弃/开销观察、profile、回调/上下文覆盖评审与迁移说明；未见证据前保持 opt-in | 回退：`log_sample_enabled=false`；采样参数恢复默认（同指针零包装） | 根包/connect 可观测性 owner；评审触发 |
| `callback_control_enabled`（回调超时/有界并发） | `false`（opt-in，默认关闭零行为变化） | **保留（opt-in）**；转正 **待证据/待评审** | 转正条件：超时残留/高并发饱和/panic 隔离证据、行为迁移说明、性能与回滚评审；未通过保持 opt-in | 回退：`callback_control_enabled=false`；已移除 `callbackCfgMu`/公开 `OnBinaryMessage` 字段属既有 breaking（见 `v2_breaking_changes.md`） | 根包回调 owner；评审触发 |
| `stop_notify_mode`（Stop async） | `""`/有效 `sync`（`async` opt-in） | **保留（opt-in）**；转正 **待证据/待评审** | 转正条件：异步通知语义/泄漏/关闭等待/队列满与丢弃/错误队列证据、迁移说明、回滚演练；未通过保持 sync 默认 | 回退：`stop_notify_mode=sync`/空值；`stop_notify_workers` 等仅在 async 生效需说明 | 根包关闭/Stop owner；评审触发 |
| `client_error_report_mode`（错误上报 async） | `""`/`sync`（`async` opt-in，复用服务端有界错误队列） | **保留（opt-in）**；转正 **待证据/待评审** | 转正条件：高并发错误/回调阻塞场景证据、错误队列容量/丢弃/关闭排空说明、兼容迁移与回滚演练；未通过保持 sync | 回退：`client_error_report_mode=sync`/省略；`client_error_report_wait_timeout_ms` 恢复变更前值 | 根包错误/关闭 owner；评审触发 |
| `shared_payload_single_charge` / `shared_payload_legacy_billing` | `true` / `false`（已翻转默认，保留显式回退） | `single_charge` **转正**；`legacy_billing` 回退开关 **保留（回退）→待证据后评审清理** | 仅 `max_total_queued_bytes>0` 时口径变化；清理回退开关需迁移完成、回滚演练与评审；未评审前保留 | 回退：JSON `shared_payload_single_charge=false` 或 Go `shared_payload_legacy_billing=true`；预算/内存联测与迁移说明见 `v2_breaking_changes.md` | 根包预算 owner；评审触发 |
| `on_connect_combined_quota` / `_legacy` | `true` / `false`（已翻转默认，保留显式回退） | `combined_quota` **转正**；`legacy` 回退开关 **保留（回退）→待证据后评审清理** | 清理条件：回调准入/配额语义验证、迁移说明与回滚演练；未评审前保留 | 回退：JSON `on_connect_combined_quota=false` 或 Go `on_connect_combined_quota_legacy=true` | 根包回调/准入 owner；评审触发 |
| `server_clients_shards` / `ws.NewMap` 分片 | 默认 16 / 默认 16 分片（显式 0/1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片） | **转正**（默认分片已实施，保留显式回退）；单分片回退路径 **保留（回退）待证据后评审** | 收口/清理条件：混合读写长采样/pprof/生产观测、边界契约评审；Pool 分片仍 **保留（opt-in）/待证据**，不默认接入 Server.Task | 回退：`server_clients_shards` 显式 0/1（JSON 显式 0 回退）、`NewShardedMap(0/1)`/零值 Map；Go 零值 0 与未配置不可区分时用 1 | 根包分片/Registry owner；评审触发 |
| TLS：`require_tls` / TLS 热更新（`ReloadTLSCert`/watcher） | `false` / opt-in | `require_tls` **保留**（部署边界，默认 false 不因本轮改变）；TLS 热更新 **保留（opt-in）/待证据**（转正待评审） | 热更新转正条件：部署侧证书链/代理/证书轮换/失败保旧/过期窗口外部验证与回滚证据（模板 §4.4/§4.6）；未完成前保持 opt-in；`require_tls` 默认策略变更需单独安全/发布评审 | 回退：`require_tls=false`/恢复变更前配置；热更新停用后使用静态证书并验证握手/已有连接 | 部署安全 owner + 评审/外部验证 |
| FramePool / 零拷贝 / 协议池化 API（`DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`/所有权发送） | API-only opt-in；默认自动接入与默认 DecodeFrame view 未启用（不批准默认接入） | **保留（显式 opt-in API）**；默认自动接入/默认 view **待证据（NO-GO/未启用，重评待评审）** | 自动接入/默认切换条件：租约/ABA/UAF/内存安全评审、GC/内存 profile、默认安全拷贝边界与回滚验证、评审通过；未满足前保持显式 opt-in，不得写成默认已接入 | 回退：调用方改用默认安全拷贝 API；FramePool 关闭/停用；池化 API 显式 opt-in 可回退 | 根包协议/内存 owner；安全/性能评审触发 |
| 默认 Prometheus 扩展导出（WriterPool/SpaceManagerShadow/广播阶段/回调） | 默认 `MetricsText`/`Handler` 不含扩展段；opt-in `metricsadmin` 开关 | **保留（opt-in/metricsadmin）**；默认合入 **待证据（保持不翻转）** | 默认合入条件：PRF-2 导出决策、兼容/开销/关闭开关证据与评审；未通过保持 opt-in | 回退：停用扩展导出/保持 metricsadmin 开关 false（`writer_pool_metrics`/`broadcast_metrics` 显式 false，`callback_metrics` 默认 false） | 可观测性 owner；PRF-2/评审触发 |
| 其他诊断/测试专用路径（`space_manager_mode=off`、`LogSample*` 检测辅助、内部 `legacyPolicy` 池策略、各类兼容投影/测试 hooks） | 诊断/测试/internal 兼容用途 | **待证据/删除候选**（`legacyPolicy` 部分 **保留（回退）**） | 随对应主功能转正/清理与 A3/A4/A5 收敛评审：确认无生产/调用方依赖、测试迁移完成、门禁不降级；未确认前保留 | 逐项登记回退/兼容方式；删除须有迁移与 breaking 评审 | 各模块 owner + A3/A4/A5 评审 |

> 说明：表中“待证据/待评审”项在评审结论前不改变默认值，不做删除；任何分类调整需按 §5 更新本文档并留下评审记录。

## 4. 迁移、回滚与兼容原则

- **默认不变**：本轮仅文档决策；当前工作树默认与显式回退保持现状，不在决策文档中承诺任何未评审的默认切换或删除时间表。
- **回退配置映射**（供未来变更/灰度回滚引用，均为既有显式开关，不新增开关）：
  - 心跳：`heartbeat_scan_mode=legacy`。
  - 空间管理：`space_manager_mode=manager`（关闭 shadow/off 诊断）。
  - 写路径：`writer_pool_enabled=false`；connect `WriteEngineMode=""`/`legacy`、`SendQueue.Enabled=false`、`ClientsRegistryMode=""`/`legacy`、断线 outbox 关闭。
  - 广播：`space_broadcast_async_enabled=false`；批处理恢复变更前值。
  - 计费/配额/分片：`shared_payload_single_charge=false` 或 `shared_payload_legacy_billing=true`；`on_connect_combined_quota=false` 或 `on_connect_combined_quota_legacy=true`；`server_clients_shards`/Map 分片按显式 0/1 或 `NewShardedMap(0/1)`/零值回退（登记实际值）。
  - 回调/日志/错误上报：`callback_control_enabled=false`、`log_sample_enabled=false`、`stop_notify_mode=sync`、`client_error_report_mode=sync`/省略。
  - TLS/零拷贝：`require_tls=false`/恢复变更前值，停用热更新；FramePool/所有权发送停用，回到默认安全拷贝。
- **兼容与破坏性变更**：删除公开配置/API/诊断模式或改变默认语义须走版本与迁移评审（公开 API 破坏性变更纳入 v3 评估，见第六轮 §1.1/§1.2）；配置值移除需明确错误码/兼容映射/迁移文档与 `defaultization_contract_test` 更新。
- **回滚演练**：涉及默认切换/转正/删除的变更，须在灰度/发布前完成代码级回滚演练与（适用时）预发/生产回滚演练并归档；回滚后复核错误/清理/资源（`Clients`/`Spaces`/`StopRemainingClients`/写池与队列清零、goroutine/FD/RSS 回落）。
- **与 A4/A5 的衔接**：A1 决定诊断模式与写路径去留后，A4（状态归属/投影收敛）与 A5（空间适配层收敛）按保留/删除分类清理分支与投影；公开契约（如未注册空间 `NewSpace`→`JoinSpace`）保留，不在 A1 中删除。

## 5. 责任与评审触发条件

### 5.1 责任角色（具体人员由发布/评审流程登记，不在此预填）

| 角色 | 责任 |
|---|---|
| 架构 owner | 维护本决策文档与分类；审核新增开关/双轨能力；组织评审与更新退出条件 |
| 根包/connect/适配层模块 owner | 按分类推进实现收敛、迁移/回滚文档与证据归档；保持公共语义单一实现 |
| 性能/可观测性 owner | 提供双基线/profile/shadow/灰度字段与证据边界，不把本地结果写成外部 PASS |
| QA/门禁 owner | 维持 `gofmt`、`go vet`、`go test ./...`、`-race`、`faultinject`、lockgraph `-check`、逐包 100% 覆盖、`releasecheck` 不降级；检查 `defaultization_contract_test` 与回滚契约 |
| 独立评审人/发布负责人 | 复核证据完整性、阈值口径、残余风险与回滚演练；正式签核前不得写成 PASS/对外 SLA（外部项按 PRF-6c 模板） |

### 5.2 评审触发条件（满足任一即须更新本文/发起评审）

1. 任一默认值翻转、默认 profile/预设调整或公开配置/API/错误码兼容性变化。
2. 任一 opt-in 能力申请转正为默认/唯一路径，或任一诊断模式/opt-in/回退路径申请删除（含 `heartbeat_scan_mode=legacy/shadow`、`space_manager_mode=off/shadow`、`writer_pool_enabled`、`space_broadcast_async_enabled`、日志采样/回调控制/Stop async/错误上报 async、connect `single_writer`/`SendQueue`/`WritePool`/`SharedWritePool`/RCU/outbox、TLS、FramePool/零拷贝、分片 Map/默认导出扩展）。
3. 取得生产/预发长期 shadow 或灰度放量证据，或外部验证/独立签核结果变化（按模板 §4.6 归档；未执行保持 NOT EXECUTED）。
4. 删除/修改公开 API、配置字段或迁移/回滚语义（含 v3 破坏性变更评估）。
5. lockgraph 锁域/锁序、覆盖率/race/faultinject/发布门禁出现回归或基线变更未完成评审。
6. 新增双轨实现、实验子包、诊断模式或仅测试生产代码（A3 约束），或 A4/A5 收敛影响本清单分类。
7. 性能/容量证据显示既有记录结论变化（如 Tier B 写等待、慢消费者/公平性、50k 容量/长稳、生产资源趋势）。

### 5.3 单轨化/转正的证据与门禁清单（缺一不得通过）

- 代码与语义：公共排空/预算/租约/关闭/错误语义单一实现对照或收敛证据；公开 Send/异步/关闭契约不变或已迁移说明；race/faultinject/覆盖率/`gofmt`/`go vet`/`go test`/lockgraph `-check`/`releasecheck` 通过（涉及锁变化更新 `docs/design/lock_graph.json` 基线）。
- 性能与资源：固定环境基线/pprof 或专项 profile、慢消费者/公平性/溢出/驱逐/长稳压测（适用项），与冻结口径对照；不得把本地 loopback 或未归档数据写成生产/SLA 结论。
- 证据与外部：适用项生产/预发长期 shadow 与灰度（模板 §4.6）零失配或可解释失配、失配台账与独立评审接受；外部独立 driver/真实网络/目标硬件/TLS/Nginx/正式签核项按模板保持未签核前不得宣称对外 SLA。
- 迁移与回滚：配置/行为迁移说明、breaking/兼容矩阵、回滚开关与演练记录、灰度阶段门禁与止损方案。

## 6. 未决项与待评审清单（不夸大、不预填结论）

以下均 **待评审/待证据**，本文不替评审作结论、不设未批准日期：

1. `writer_pool` 长期去留：转正为唯一写路径 vs 降级内部实验并删除热路径分支（当前保留 opt-in `false`）。
2. `single_writer` 转正时间表与 `legacy` 写路径删除范围；`WritePool`/`SharedWritePool` 是否随转正收口；`SendQueue` 是否保持 opt-in/默认开启范围；断线 outbox 与 RCU 客户端集合去留。
3. `heartbeat_scan_mode` 的 `shadow`/`legacy`、`space_manager_mode` 的 `off`/`shadow` 诊断模式删除版本与配置兼容策略。
4. `space_broadcast_async_enabled`、日志采样、回调控制、Stop async、错误上报 async、`shared_payload_single_charge`/`on_connect_combined_quota` 回退开关的最终收口。
5. FramePool 默认自动接入/默认 `DecodeFrameView` 是否重评及条件；默认 Prometheus 扩展导出是否合入。
6. TLS（`require_tls`/热更新）默认策略与部署侧验证结果；Pool/Map 分片最终默认与回退清理。
7. 外部生产长期 shadow/灰度、目标硬件/独立 driver/TLS/mTLS/SNI/Nginx 与正式独立签核（均保持 **NOT EXECUTED / 待外部签核**，本决策不改变其状态）。

## 7. 参考文档

- [`design_issues_report_round6.md`](design_issues_report_round6.md)（§1.2/§1.3/§4 A1 与 A2–A7）
- [`prf2_defaultization_decision_2026-12-31.md`](../performance/prf2_defaultization_decision_2026-12-31.md)（默认化决策与 2027-01-01 回退口径）
- [`remaining_items_disposition_2026-12-31.md`](../performance/remaining_items_disposition_2026-12-31.md)（PF-01..PF-12 实施/延后/未启用与外部项）
- [`prf6c_signoff_template_2026-12-31.md`](../performance/prf6c_signoff_template_2026-12-31.md)（外部签核与 §4.6 生产 shadow/灰度清单）
- [`slo_decision_2026-12-29.md`](../performance/slo_decision_2026-12-29.md)（Tier A/B/C/D 口径、阈值冻结与未达标跟踪）
- [`writer_pool_architecture_2026-12-27.md`](writer_pool_architecture_2026-12-27.md)、[`writer_pool_next_arch_evaluation_2026-12-27.md`](writer_pool_next_arch_evaluation_2026-12-27.md)
- [`design_reviews/connect_write_and_clients_review_2026-12-31.md`](../performance/design_reviews/connect_write_and_clients_review_2026-12-31.md)、[`pf03_pf11_refactor_proposal_2027-01-01.md`](../performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md)
- [`evidence_boundaries_2026-12-29.md`](evidence_boundaries_2026-12-29.md)、[`defaultization_evidence.md`](defaultization_evidence.md)
- [`scope_boundaries.md`](scope_boundaries.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)
