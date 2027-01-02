# PF-03 / PF-11 重构提案多子代理核对记录（2027-01-01）

> **2027-01-01 后续实施备注（未提交；历史核对原文保留）**：工作树已按放宽/收敛后的 opt-in 方案实现 `single_writer` 单写引擎、`WritePool`、`TimerScheduler`、`ClientsRegistryMode=rcu` 16 分片客户端集合（公开 `Clients` 兼容投影、Add/Remove/Snapshot/ForEach）与有界断线 `Outbox`（默认关闭）；默认仍 legacy/同步语义，新增测试；后续补充 `AuthGateMode`/`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU `AddClient`/公开投影冲突修复，根包新增 `write_engine.go` P2；P4 旧路径删除按提案判据未执行；历史核对中标记的需关闭项以当前代码/测试为准，外部签核仍未执行。**D1–D6 已于 §4.1 按用户指示关闭为“无需继续实施”；H/M 关联项状态同步见同节（关闭不改变默认/旧路径，不构成评审签核）。**

> **状态**：仓库内多子代理只读核对记录，不是实施批准、性能验收或外部签核。
> 核对对象：[`pf03_pf11_refactor_proposal_2027-01-01.md`](pf03_pf11_refactor_proposal_2027-01-01.md)（本轮未实施方案记录）。
> 核对方式：4 个并行只读子代理，分别负责 PF-03 现状/可行性、PF-11 现状/可行性、文档与既有结论一致性、安全/验证门禁评审；均未修改代码、默认配置、公开 API 或协议。基线：`e24faca` + 当前工作树未提交实现。

## 0. 总体结论

- **方向成立，原稿不足以直接实施**：单一写引擎、权威客户端集合 API/RCU、状态归位、共享定时器、统一生命周期方向合理；但需先补齐兼容映射、写所有权、AUTH/心跳/关闭/取消/批量写/lease/回调不变量，以及 RCU 兼容、活动关闭检测、定时器/重连代际、root 能力矩阵、验证阈值与回滚触发等前置条件。
- **核对通过项**：主要代码行号/函数引用与工作树一致；PF-11 既有落地项（closingGID 16 分片、clientIdx/pendingSet 与签名检测、重连会话配置快照）属实；lockgraph 静态文件计数 100 节点/56 边/157 未解析一致（核对时点；当前 2027-01-01 工作树 119 节点/103 边/197 未解析）（仅为静态计数核对，**未执行 `lockgraph -check`**）；文档相对链接有效，未出现把未实施项写成已实施/PASS/默认翻转/签核的虚假声明。
- **处置**：方案文档已按核对结果就地补充约束并修正行号/计数/表述；下文列出的高/中风险项在实施前仍需设计定稿与测试/证据闭环。

## 1. 高优先级发现（实施前必须关闭）

| # | 领域 | 发现 | 证据/依据 | 方案修订/要求 |
|---|---|---|---|---|
| H1 | PF-03 兼容 | 原 `Send=Submit(Wait)` 会改变旧 `SendQueue.Enabled=true` 下 `Send/SendContext` 的“返回 nil 仅表示已接受入队”契约，异步削峰意义被破坏 | `connect/client.go:1029-1031,1045-1047,1057-1059,1074-1076,1082-1093,1140-1142` | 增加兼容映射：旧异步模式旧 API 保持 Accepted 语义；同步等待由显式 Submit/Wait/新 API 提供；若统一则按破坏性变更+迁移期处理 |
| H2 | PF-03 取消/结果 | `Wait(ctx)` 在帧已出队/写入中取消时无法区分“确定未写/可能已写/失败”，重试可能重复发送；批量写放大；另需区分队列等待超时（`ErrSendWaitTimeout`，不关闭连接）与网络写超时（关闭连接） | 现状同步仅入队前检查 ctx（`connect/client.go:1082-1093` `writeOrEnqueueContext`；`SendContext` 在 `:1095-1105`）；异步仅未授权 waiter 可取消（`connect/async_send.go:792-855`） | future 定义 NotQueued/Canceled、Accepted/Queued、Written、Failed、Unknown/MayHaveBeenWritten；取消仅在出队前生效；分别定义队列等待超时与网络写超时的状态转移/关闭规则 |
| H3 | PF-03 写所有权 | “单 writer + 删除 sendMutex”未封闭现状旁路写：`Ping/Pong/Heartbeat/Auth/owned send` 直接调用 `WriteControl`/`writeMessage`；gorilla 内部 `c.mu` 会串行化写，单纯并发写即失败的 `net.Conn` 测试无法捕获 owner 绕过；deadline 仍可能互相干扰 | `connect/client.go:811-833,1649-1693,1964,988`；`connect/owned_send.go:65` | 增加写所有权封闭与迁移清单；所有 `net.Conn` 写归属同一 owner 或明确旁路串行化/deadline 规则；在统一 writer/仓内 API 层做顺序/AUTH/控制帧/deadline 断言（不能只靠 `net.Conn` 并发写测试） |
| H4 | PF-03 关闭语义 | 原稿“先 graceful drain 再发 Close”与现状不符：connect 不发写出站 Close 帧，同步 Close 不排空、仅异步有界排空；Close 插队数据与“先排空”自相矛盾；半关闭/对端 Close 未定义 | `connect/client.go:1353-1370,1839`；`connect/async_send.go:1365-1421` | 明确本地优雅关闭/对端 Close/强关与状态机 `Accepting→Draining→Closing→Closed`；出站 Close 帧/默认排空属线协议/时延变化须兼容或 opt-in；定义线性化点与强关打断阻塞写 |
| H5 | PF-03 默认同步背压 | 统一有界队列后同步 `Send` 可能新增满队列拒绝/阻塞，改变默认不建队列/无 ErrSendQueueFull 的边界；默认新增队列/writer 的分配与调度跳转可能劣化 p99 | `connect/session_config.go:251-252`；`connect/client.go:794-809,1022-1078` | 明确同步提交不受异步 SendQueue 满策略影响、不得新增 ErrSendQueueFull；定义同步等待队列/Close/ctx 退出；默认分配/RSS/p50-p99 纳入 P1 切换硬门禁 |
| H6 | PF-03 批量写/lease/回调 | 批量写跨 deadline 取最早 deadline 会放大失败甚至误杀整批；逐帧结果缺失；TLS/gorilla/writev 边界未定；lease 释放/取消/关闭规则与回调重入/panic 隔离未展开 | `connect/async_send.go:429-443`；`connect/owned_send.go:21-97`；现有回调隔离 `connect/async_send.go:1210-1292` | 仅同 deadline 分组且完整帧边界合并；逐帧结算；明确 gorilla/TLS fallback；lease 沿用 writer 退出屏障后恰好释放；用户回调永不在 writer/锁内执行并做 panic/重入处理 |
| H7 | PF-11 重入检测 | 仅把 closing 归位到 ClientConnect 原子状态/服务端仅留 Stop worker 集合，会漏掉外部 `ClientConnect.Close()` 的 `OnClose` 回调内重入 `Server.Stop()` 检测（含多 Server 共享客户端、GID 复用） | `connect/clientServer.go:204-214,565-600`；`connect/pf11_behavior_test.go:295-348` | 保留可查询“活动关闭 owner token/epoch → 客户端/会话”映射（替代裸 GID），补 GID 复用/共享 Server/陈旧清理测试；保留 Stop 生命周期/pending/错误聚合与 Add/Stop 线性化 |
| H8 | PF-11 RCU 兼容 | 公开可写 `Clients` 与内部权威集合“同步双写”不可同时成立：外部无锁读写产生数据竞争且无法可靠探测；现有大量测试直接改 `s.Clients` | `connect/clientServer.go:30-31,481-492`；connect 多个测试文件直接改 `s.Clients` | 二选一写清：（a）破坏性版本移除/废弃字段并迁移到 Add/Remove/Snapshot/ForEach；（b）仅保留只读兼容投影、明示禁止外部修改并废弃签名重建；不得承诺可写字段自动同步 |

## 2. 中优先级发现（设计要求补齐）

| # | 领域 | 发现 | 依据 |
|---|---|---|---|
| M1 | PF-03 AUTH | 现状同步 Send 不检查 `authReady`、异步拒绝未认证发送；方案需明确统一后行为是否改变、`NoAuth`/空 AuthData 例外、AUTH 前控制帧/心跳例外、AUTH 失败/超时后队列帧结算、门闸本地写成功释放而非服务端 ack | `connect/client.go:1022-1032,1082-1093,969-979`；`connect/async_send.go:616-636,875-927` |
| M2 | PF-03 心跳 | 心跳是协议层二进制数据帧（非 WS 控制帧），异步模式不占业务队列预算且需 authReady；按控制帧插队会破坏 AUTH 门闸/顺序/预算 | `connect/protocol.go:56,165-172`；`connect/async_send.go:930-976` |
| M3 | PF-03 写失败行为 | 方案要求写超时/失败关闭连接，改变现状同步写仅返回错误不主动关闭；需覆盖所有错误类别、future 结算顺序、重试契约 | `connect/client.go:794-809`；`connect/async_send.go:1101-1112,1148-1200` |
| M4 | PF-03 Future/兼容 | 删除聚合回调会让忽略 future 的异步调用者失去错误可见性；`OnAsyncSendError/SendQueueStats` 兼容、回调执行协程/重入/panic/有界队列需定义 | `connect/async_send.go:82-152,1210-1292` |
| M5 | root 统一 | root 已有默认每连接队列+writeLoop 及 opt-in WriterPool；方案未说明 WriterPool 保留/弃用/替换及广播批处理/预算/指标能力矩阵，P2 不能直接落地 | `client.go:1698-1720,2187-2230`；`writer_pool.go:3-12,92-142` |
| M6 | PF-03 门禁 | “新旧路径错误/顺序/关闭结果一致”与有意语义变更矛盾；缺确定性交错/线格式/逐偏移短写/future 守恒/锁环门禁 | 方案 §3.5；现状 lockgraph 157 未解析边 |
| M7 | PF-11 定时器 | 独立 `ReconnectClient` 不经 Server/Manager；注入 `clock.Clock` 对接未定义；timer 清单漏项（WaitTimeout/关闭排空/关闭等待/延迟关闭重试/通知 worker 收尾等）；缺 generation/取消竞态/停机 drain | `connect/reconnect.go:1322-1328,1561`；`connect/async_send.go:797,1355,1385`；`connect/client.go:364,1500` |
| M8 | PF-11 重连 | supervisor 未定义会话 generation/epoch fencing、旧会话回调/定时器/future 失效、断线 future 错误、终态通知槽位/背压/notify 顺序保留 | `connect/reconnect.go:441-535,1000-1116,1187-1290` |
| M9 | PF-11 统计/迁移 | 原方案计数口径未说明且与复算不一致；connect 多个现有测试直接改 `s.Clients`，迁移面未量化 | 方案 §6；本记录 §0 |
| M10 | 验证/回滚 | 缺可执行性能阈值/负载/统计方法、开关名称/作用域/灰度/回滚触发阈值与旧路径删除判据；P3 依赖 P1 开关独立回退未写 | 方案 §3.4/§3.5 |

## 3. 低优先级/文档类发现

- 关联文档补充 `performance_implementation_review_2026-12-31.md`、`internal/lockgraph/README.md` 与评审记录互链（已补）。
- “默认路径切换”与“已落地”表述易被误读，已分别加“须评审/门禁证据，不构成本轮默认翻转”与“既有工作树实现，非本提案新增”。
- 方案行号/计数已修正：`connect/async_send.go:162`（`normalizeSendQueueConfig`）、`connect/clientServer.go:49-51`/`:483-492`、`connect/reconnect.go:438-449`；影响面保留已核对基准值（非测试代码约 33 行 `s.Clients`、约 64 行 `closingGID`、8 行 `sendMutex`）并注明“实施前重新 grep 盘点”。
- 文档内相对链接已复核有效；lockgraph 仅核对静态计数，未声称 `-check` 通过；未修改代码/默认/公开 API/协议。

## 4. 二次复核后状态（2027-01-01）

> 二次复核仅确认方案文档已补充的约束与待决项记录；**未实施方案代码，未修改默认配置、公开 API 或协议**。下表“部分关闭”仅表示方案文本已补设计约束，仍需阈值评审确认、测试/证据闭环或对应决策项关闭；均不构成 PASS、门禁通过、默认翻转或外部签核。下表保留二次复核时点状态；H6/H7/H8/M1/M5 对应 D2/D3/D1/D4/D5 已后续关闭（见 §4.1）。

| 编号 | 二次复核后状态 | 说明/关闭依据 |
|---|---|---|
| H1 | 部分关闭（设计约束已补） | 方案 §3.2 已补 `SendQueue.Enabled` 旧 Accepted 语义映射与破坏性变更条件；最终 API/迁移窗口待评审定稿 |
| H2 | 部分关闭（设计约束已补） | 方案 §3.2/§3.5 已定义 future 状态、取消边界与队列等待/网络写超时区分；状态机/交错测试待补 |
| H3 | 部分关闭（设计约束已补） | 方案 §3.2/§3.5 已列写所有权封闭与旁路写迁移清单；实现与受检 conn/TLS 交错测试待补 |
| H4 | 部分关闭（设计约束已补） | 方案 §3.2 已定义关闭阶段与兼容/opt-in 约束；出站 Close/默认排空选择待评审 |
| H5 | 部分关闭（设计约束与门禁已补） | 方案 §3.2 明确同步提交不新增满队列语义，§4.1 纳入默认分配/RSS/p50-p99 硬门禁；基线实测待 P0 |
| H6 | 部分关闭（设计约束已补，仍待决） | 方案 §3.2 已补逐帧结算/lease/回调约束；批量写实现层仍待 D2（单帧 vs 自研 framing） |
| H7 | 仍待定 | 方案 §3.3 保留活动关闭 owner 映射要求，具体查询机制列为 D3；删除 `closingGID` 前须等效测试 |
| H8 | 仍待定 | 方案 §3.3 明确二选一且禁止可写字段同步；最终方案列为 D1（提案建议破坏性版本移除/废弃） |
| M1 | 仍待定 | 方案 §3.2 已保留 AUTH 门闸与例外约束，`NoAuth`/空 AuthData、AUTH 前控制帧与预认证发送差异列为 D4 |
| M2 | 部分关闭（设计约束已补） | 方案 §3.2/§3.3 已明确心跳为协议数据帧、受 AUTH 门闸约束且不抢占阻塞写；测试待补 |
| M3 | 部分关闭（设计约束已补） | 方案 §3.2 已要求列出写失败类别、关闭触发与上报顺序；实现与故障注入测试待补 |
| M4 | 部分关闭（设计约束已补） | 方案 §3.2/§3.5 已定义 future 生命周期、回调隔离/重入与 `OnAsyncSendError/SendQueueStats` 兼容边界；迁移决策待评审 |
| M5 | 仍待定 | 方案 §3.4/§4.4 要求先列 root/connect 能力矩阵，处置方案列为 D5；P2 前须关闭 |
| M6 | 部分关闭（门禁模板已补） | 方案 §3.5/§4.1 已补确定性交错/线格式/故障注入/lockgraph/覆盖率硬门禁模板；阈值确认与实测证据待 P0 |
| M7 | 部分关闭（设计约束已补） | 方案 §3.3 已补 timer 清单、代际/取消竞态/停机 drain 与独立 `ReconnectClient` 归属；实现与测试待补 |
| M8 | 部分关闭（设计约束已补） | 方案 §3.3 已补 supervisor/会话 generation fencing 与终态通知约束；测试待补 |
| M9 | 部分关闭（文档核对完成） | 方案 §6 已核对计数与影响面基准并注明实施前重盘；迁移面实施时更新 |
| M10 | 部分关闭（治理模板已补） | 方案 §4 已补阈值模板、每阶段开关名/默认值/灰度/回滚触发、旧路径删除判据与四类责任角色；阈值数值与开关命名/载体待评审确认 |
| §3 文档类发现 | 已关闭（文档修订） | 行号/计数/关联链接已在方案原稿与本次修订核对；本次复核确认两份文档相对链接有效 |

**仍需决策项（二次复核时点记录；D1–D6 已于 2027-01-01 后续按用户指示关闭为无需继续实施，见 §4.1）**

| 决策项 | 状态 | 最小前置概述 |
|---|---|---|
| D1 公开 `Clients` 二选一 | 仍待定 | P3 前定稿并给出迁移清单/文档；提案建议（a）破坏性版本移除/废弃 |
| D2 批量写单帧 vs 自研 framing | 仍待定 | P0 决策，P1 前关闭；提案建议先单帧串行写 |
| D3 `Server.Stop()` 活动关闭 token 查询机制 | 仍待定 | P3 前定稿，删除 `closingGID` 分片前须等效与陈旧清理测试 |
| D4 Auth `NoAuth`/空 AuthData 例外与预认证发送 | 仍待定 | P1 前定稿，需差异矩阵/迁移说明/线格式测试 |
| D5 root `writer_pool` 处置能力矩阵 | 仍待定 | P2 前定稿，矩阵与差分方案完成前保持现有 opt-in |
| D6 性能证据归档范围 | 仍待定 | P0 基线实测前定稿；仅声明仓库内本地/外部边界，本次未新增证据文件 |

**状态声明（2027-01-01 二次复核时点原文）**：截至本次二次复核，上述 P0 门禁/开关/回滚/责任设计与待决策项均为方案文本层面的待评审内容；实施、默认切换、旧路径删除均未发生，仍需独立评审、实测证据与四类角色签核。

### 4.1 后续状态同步与 D1–D6 关闭记录（2027-01-01 工作树实现记录；原二次复核表保留）

> 以下记录工作树已落地内容及按用户指示关闭“无需继续实施”项的结论；不构成外部评审签核、默认切换或旧路径删除，P0 其余前置/P4 判据仍需满足。

| 决策项 | 当前工作树状态 | 决策关闭状态与结论 |
|---|---|---|
| D1 公开 `Clients` 二选一 | 未修改公开 `Clients` 形态；`ClientsRegistryMode=rcu` 仅 opt-in，公开 `Clients` 作为兼容投影；默认仍 legacy | **已关闭（无需继续实施）**：采用（b）只读兼容投影方向，不做（a）v3 破坏性移除/废弃；`rcu` 下公开 `Clients` 仅只读兼容投影、外部不得修改，`legacy` 默认保留现有兼容与签名重建回退，不承诺外部写入自动同步 |
| D2 批量写单帧 vs 自研 framing | 已落地 `single_frame`：`WriteBatchMode` 仅接受 `single_frame`（默认），`framed_batch` 配置报错（`connect/write_engine.go`）；未实现自研 framing | **已关闭（无需继续实施）**：定为单帧串行写；`framed_batch` 保持拒绝；自研 framing 不立项、不再承诺 syscalls/帧下降收益；未来重启另立项并更新门禁适用范围 |
| D3 `Stop()` 活动关闭 token 机制 | 已实现 opt-in `CloseOwnerIndexMode=owner_token`（映射/陈旧清理/重入 `Stop`/多 Server 测试，`connect/close_owner.go`、`connect/pf03_pf11_remaining_test.go`）；默认仍 `legacy_gid`，`closingGID` 分片保留 | **已关闭（无需继续实施）**：机制定为 owner token/epoch 映射；默认仍 `legacy_gid`；删除 `closingGID` 仍须 §4.3 删除判据、等效/陈旧清理测试，不因关闭自动删除 |
| D4 AUTH 例外与预认证发送 | 已实现 `AuthGateMode=legacy_compat`（默认）/`unified_gate`（opt-in）：`NoAuth`/空 `AuthData` 就绪、AUTH 前控制帧白名单、心跳受门闸约束、预认证数据拒绝及兼容矩阵测试（`connect/write_engine.go`、`connect/pf03_pf11_remaining_test.go`）；默认契约未改 | **已关闭（无需继续实施）**：确认 `NoAuth=true`/空 `AuthData` 不发 AUTH 帧且本地直接就绪；AUTH 前仅允许合法 WS 控制帧；同步 `Send` 预认证保持现状并记入有意差异矩阵+迁移说明；默认仍 `legacy_compat`，`unified_gate` 保持 opt-in |
| D5 root `writer_pool` 处置 | `write_engine.go` 已有能力矩阵与统一排空/结算/关闭/lease/错误核心（P2）；根包默认 per-conn writeLoop 不变，`writer_pool_enabled` 默认 false、保留独立 opt-in | **已关闭（无需继续实施）**：保留 `writer_pool` 为独立 opt-in（不替换、不标记废弃、不切默认）；保持矩阵与公共核心；未来转正/废弃/替换另按提案 §4.1/§4.3 与单轨决策评审 |
| D6 证据归档范围 | `docs/design/evidence_boundaries_2026-12-29.md` 与 `docs/performance/prf6c_signoff_template_2026-12-31.md` §5 已述边界原则；未新增证据文件 | **已关闭（无需继续实施）**：仓库内仅保存可复现脚本/配置/负载参数/汇总表/脱敏样本（对应现有 `docs/`、`testdata/bench/`、`scripts/`），仓库外 CI 产物/监控/日志/大体积原始数据仅保留命令、提交/环境标识与校验和索引；密钥/主机/凭据不入库 |

**H/M 关联项说明**：上述二次复核表保留核对时点结论；对应实现现已以 opt-in/默认不变方式落地——H6↔D2、H7↔D3、H8↔D1、M1↔D4、M5↔D5；H1–H5/M2–M4/M6–M10 所涉若干 opt-in 能力（单写引擎、`WritePool`、`TimerScheduler`、RCU、重连 supervisor 等）已落地并有测试，但各条约束的正式关闭仍需逐项确认（提案顶部备注与 §4.4 关闭记录）。D1–D6 关闭不等同于 H/M 项全部关闭，默认切换/P4 删除/外部签核仍未发生。**2027-01-01 后续：P0 仓库内前置已补基线与环境固定说明（[`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)）、状态机/非法边与差分/故障注入/线格式测试矩阵（[`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md)）及 `connect/p0_state_machine_edges_test.go`、`p0_state_machine_model_test.go`、`p0_state_space_model_test.go`、`p0_short_write_faultinject_test.go`、`p0_short_write_sweep_faultinject_test.go`、`p0_payload_timeout_faultinject_test.go`、`p0_custom_conn_test.go`、`p0_write_ownership_test.go`、`p0_wire_capture_test.go`、`p0_wire_fragmentation_test.go`、`p0_wire_loss_retransmit_test.go`、`p0_callback_reentry_faultinject_test.go`、`p0_owner_gid_stress_test.go`、`p0_payload_full_sweep_faultinject_test.go`、`p0_multiconn_interleave_test.go`、`p0_writer_callback_guard_test.go`、`p0_payload_tls_full_sweep_faultinject_test.go`、`p0_syscall_conn_test.go`、`p0_multiconn_faultinject_test.go`、`p0_slow_consumer_matrix_test.go`、`p0_payload_large_sweep_faultinject_test.go`、`p0_close_drain_race_test.go`、`p0_payload_all_sizes_sweep_faultinject_test.go`、`p0_reconnect_faultinject_test.go`、`p0_payload_129plus_tls_combo_faultinject_test.go`、`p0_state_space_combined_test.go`、`p0_server_stop_faultinject_test.go` 专项测试，阈值评审包草案 `p0_threshold_review_packet_2027-01-01.md`；`.github/scripts/p0_matrix_check.py` 校验矩阵测试/链接一致性；§4.1 阈值四角色评审确认、矩阵 §6 剩余缺口（任意 goroutine 调度交错、所有 payload 尺寸 × 偏移组合、外部特殊 conn、真实 pcap/真实网络丢包乱序重传等）、真实基线实测、P4 删除判据与外部签核仍未完成。**

## 5. 关联

- [`pf03_pf11_refactor_proposal_2027-01-01.md`](pf03_pf11_refactor_proposal_2027-01-01.md)
- [`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md)
- [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)
- [`p0_threshold_review_packet_2027-01-01.md`](p0_threshold_review_packet_2027-01-01.md)
- [`connect_write_and_clients_review_2026-12-31.md`](connect_write_and_clients_review_2026-12-31.md)
- [`../deferred_design_review_2026-12-31.md`](../deferred_design_review_2026-12-31.md)
- [`../remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)
