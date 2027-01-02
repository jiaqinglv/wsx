# PF-03 / PF-11 方案评估与重构提案（2027-01-01）

> **2027-01-01 后续实施备注（未提交；历史提案原文保留）**：工作树已实现 opt-in 子集：`WriteEngineMode=single_writer` 单写引擎、`WritePool`/`NewSharedWritePool`、`TimerScheduler`/`NewTimerScheduler`、`ClientsRegistryMode=rcu` 16 分片 RCU 不可变快照客户端集合（`AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，公开 `Clients` 兼容投影）与 `ReconnectConfig.Outbox` 有界断线 outbox（默认关闭，Size 64/MaxBytes 1MiB/reject/至少一次）；默认仍 legacy/同步 `Send` 语义，新增 connect 文件/测试；后续补充 `AuthGateMode`（`legacy_compat`/`unified_gate`）、`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）、`CloseOwnerIndexMode=owner_token`、`ReconnectSupervisorMode=supervisor`（会话代际 fencing+集中定时器重连）及 RCU `AddClient`/公开投影冲突修复，根包新增 `write_engine.go` P2（writer_pool 默认仍 false，新增 P2 测试）；P4 旧路径删除按提案判据未执行。**D1–D6 已按用户指示关闭为“无需继续实施”（关闭结论见 §4.4 后续状态同步与决策关闭记录）；P0 仓库内前置已补：基线/环境固定脚本与说明（[`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)）、状态机/非法边与差分/故障注入/线格式测试矩阵（[`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md)）、阈值评审包草案（[`p0_threshold_review_packet_2027-01-01.md`](p0_threshold_review_packet_2027-01-01.md)）与 `connect/p0_*_test.go` 专项测试（含有界确定性事件穷举、紧凑帧/TLS 全字节偏移短写扫、原始 TCP/TLS 分片抓包），阈值四角色评审确认/真实基线实测仍未完成；不构成签核，默认与旧路径均未变更，P4 判据与外部签核仍未完成。**

> **状态**：仓库内方案记录，不是已批准的实施计划、性能验收或外部签核。
> 本文记录对 PF-03（connect 写路径同步/异步选择）与 PF-11（connect 客户端协程/定时器/注册表/outbox）的评估结论及放宽底线后的重构优化方案；**未修改任何代码、默认配置、公开 API 或协议**。
> 基线：`e24faca` + 当前工作树未提交实现。关联既有结论见 [`design_reviews/connect_write_and_clients_review_2026-12-31.md`](connect_write_and_clients_review_2026-12-31.md)、[`deferred_design_review_2026-12-31.md`](../deferred_design_review_2026-12-31.md)、[`remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)。

## 0. 结论摘要

1. **PF-03**：调用者决定同步/异步在**连接级已具备**（`SendQueue.Enabled` 构造期快照）；**单次调用级**可行，但直接给现有 `Send` 加开关会带来混用乱序、错误通道分裂与默认零开销契约破坏，不建议按原形态实施。
2. **PF-11**：并非整项可执行。内部索引细化、集中定时器等可执行；Server 级共享写池在原方案下可作 opt-in，但本重构提案不推荐把阻塞写搬进共享 worker（改用统一每连接写引擎，见 §3.2）；公开 `Clients` 完整分片、断线 outbox 需重构边界或产品决策。
3. **方案优化（放宽底线）**：在保留安全不变量、协议兼容和可回滚前提下，允许重构公开内部结构：以**单一写引擎**替代“同步直写/异步队列”双轨（PF-03 根因修复），以**权威集合 API + 分片 RCU + 状态归位 + 共享定时器**替代 `Clients` 双视图/闭合力索引复杂度（PF-11 收敛），并统一根包与 connect 的写/定时/生命周期抽象。
4. 落地按阶段推进，每阶段独立开关与回滚、基准/差分/故障注入门禁，证据齐备后才删除旧路径；门禁阈值、开关/回滚规则、责任角色与待决策项见 §4（均为待评审目标值/待定项；D1–D6 后续已按用户指示关闭为无需继续实施，见 §4.4）；本文不构成任何 PASS、默认翻转或外部 SLA。

## 1. PF-03 评估：调用者决定同步/异步

### 1.1 现状核对

- 异步模式是**每连接配置快照**：`connect/client.go:188` 的 `SendQueue` 配置字段（`Enabled` 见 `connect/async_send.go:131`），在构造时归一化并固化（`connect/session_config.go:100`、`connect/async_send.go:162` `normalizeSendQueueConfig`），不支持热切换。调用者通过为不同 Client 配置即可在连接级决定同步/异步。
- 单次调用级不存在：`Send/SendBytes/SendText/SendData` 及各 `Context` 版本均按 `c.sendQueue != nil` 二选一（`connect/client.go:1029,1045,1057,1074,1089,1140`）。
- 默认同步写仍在 `sendMutex` 内执行 `SetWriteDeadline` + `WriteMessage`（`connect/client.go:794-809`）；`SendContext` 同步路径只在入队前检查 ctx，不中断网络写（`connect/client.go:1080-1093`）。
- 默认路径不建队列/worker（`connect/session_config.go:251-252`），零额外协程/锁/分配是既有契约边界。

### 1.2 单次调用级直接实现的约束

1. **语义分化**：异步 `nil` 只表示已接受入队，同步返回写结果；错误上报分别走返回值与 `OnAsyncSendError`。
2. **混用乱序**：队列开启时同步调用直接抢 `sendMutex` 写，可能越过 worker 已排队帧。
3. **未开队列时请求异步**：需懒建队列/worker，破坏默认零开销边界，并引入上限、满策略、关闭排空整套语义。
4. **取消边界**：同步网络写不可中断；新增 per-call 模式不能顺带改变既有 `SendContext` 契约。

### 1.3 选项评估

| 选项 | 说明 | 结论 |
|---|---|---|
| 连接级选择（现状） | 构造时按 Client 配置 `SendQueue.Enabled` | 零改动、语义干净，适合多业务实例 |
| 直接给 `Send` 加 per-call 开关 | 复用现有 `sendMutex` 或队列分支 | 不建议：必然引入排序/错误通道问题 |
| 显式新增 `SendAsync/SendAsyncContext` | 要求构造时已启用队列，默认 `Send` 不动，文档声明跨模式顺序不保证 | 可作过渡，但仍是双语义 |
| 统一提交管道 + 完成凭证 | 单写管道，`Submit` 返回 future；同步=入队并等待，异步=不等待；ctx 控制等待/未出队取消 | **推荐（重构方向）** |
| 同步写可超时/可取消 | 新增严格 deadline 发送，将 ctx 截止映射到 `SetWriteDeadline`，不改既有 `SendContext` | 低风险增量改进，可先行 |

## 2. PF-11 评估：可执行范围

### 2.1 已落地（既有工作树实现，非本提案新增）

- `closingGID` 按客户端指针 16 分片（`connect/clientServer.go:55-67`），`closingGIDMu` 作重建屏障；
- `clientIdx`/`pendingSet` 惰性索引（`connect/clientServer.go:49-51`）与切片签名检测（`:483-492`）；
- 重连复用不可变会话配置快照（`connect/reconnect.go:438-449`）；
- `prepareAsyncSend` 预启动异步 worker、GID 索引等低风险子集；工作树另有 `connect/clients_sharding_test.go`、`connect/clients_sharding_coverage_test.go` 等测试。

### 2.2 剩余项拆分

| 子项 | 可行性 | 说明 |
|---|---|---|
| 共享写调度（Server 级、opt-in） | 原方案可执行；本提案不推荐 | 若把阻塞写搬入共享 worker 会有队头阻塞；优化方向见 §3.2 统一每连接 writer（集中调度仅用于定时器，见 §3.3） |
| 集中定时调度器（心跳/重连/关闭/看门狗） | 可执行（须先测量确认收益） | 替代每连接 timer/独立心跳协程，需保证取消/精度/重连语义；独立 `ReconnectClient` 不经 Server/Manager 的归属需单独定义 |
| 内部索引继续细化 | 可执行 | 低风险，但公开 `Clients` 仍是兼容边界 |
| 公开 `Clients []*ClientConnect` 完整分片 | 建议重构而非补丁 | 外部可直接改切片，双视图/签名回退兼容风险高 |
| 断线 outbox | 不可直接实施 | connect 当前无断线 outbox；核心保持“断线不补发”确定语义，可选 helper 置库外；注意与根包 `internal/clientstate` 的 `Outbox/OutboxQueue`（发送队列封装）不是同一概念 |

既有评审结论（延后 / NO-GO 改默认）不变；若执行，需同步更新 lockgraph 基线（评审时点 100 节点/56 边/157 未解析，历史；当前 2027-01-01 工作树 119 节点/103 边/197 未解析）、`pf11_*` 行为测试、race/goleak/100% 覆盖率门禁与处置口径。

## 3. 重构优化提案（放宽底线版）

### 3.1 新的底线

保留不可动项：
- 协议/线格式、TLS/mTLS 语义、认证先后顺序（数据绝不先于 AUTH）、每连接写序不交错；
- 无数据竞争、无死锁、无泄漏、内存有界、慢消费者不拖垮其他连接；
- 错误/超时/关闭可观测且不静默丢帧；
- 每阶段具备基准对比、差分/行为测试、race/faultinject/goleak/lockgraph/覆盖率门禁。

允许改动：公开字段形态、默认实现、内部锁模型、协程/定时器结构、根包与 connect 写路径统一，条件是迁移文档与回退路径清楚。

### 3.2 PF-03 重构：单一写引擎

- 每连接 `net.Conn` 仅由一个 writer owner 写，删除 `sendMutex`；同步/异步仅是提交者等待策略：

```
Submit(frame, opts) -> Future
  opts: Deadline, CancelableBeforeWrite, Lease/Copy, Class(Data|Control)
Send(m)        = Submit(m, Wait).Result()
SendAsync(m)   = Submit(m, NoWait)
SendContext(c) = Submit(m, Wait).Wait(ctx)
```

- **兼容映射（必须先定稿，否则属于破坏性变更）**：旧 `SendQueue.Enabled=false` 连接的 `Send/SendContext` 语义为“提交并等待写结果”；旧 `SendQueue.Enabled=true` 连接的 `Send/SendContext` 现有契约是“返回 nil 仅表示已接受入队”，统一引擎后应映射为等待至 `Accepted/Queued`（入队或已获授权）而非等待写完成；未来终态集合需补充 `Accepted/Queued`（或 `WaitAccepted`）并保持 `FullPolicy=Reject/Wait`、`WaitTimeout`、ctx 取消到既有错误（如 `ErrSendQueueFull`/`ErrSendWaitTimeout`）的映射。若统一为 Wait 写完成，则按破坏性变更+迁移期处理；显式同步等待由新 API/Future 提供。
- **写所有权封闭**：所有 `net.Conn` 写入口（数据帧、WebSocket Ping/Pong/Close、AUTH、心跳、owned send）必须收敛到同一 writer owner，或明确列出旁路写及其串行化与 deadline 协调规则；现状 `WriteControl`/`writeMessage`/owned send 直写路径需纳入迁移清单。注意 gorilla 内部 `c.mu` 会串行化 `WriteMessage/WriteControl`，单纯“并发写即失败”受检 `net.Conn` 无法捕获旁路 writer owner 的绕过；需在统一 writer/仓内 API 层做顺序、AUTH 校验、控制帧插入与 deadline 断言。
- **单 writer 串行化与 future**：连接内所有帧经有界队列串行化，天然无并发写；future 至少区分 `NotQueued/Canceled`、`Written`、`Failed`、`Unknown/MayHaveBeenWritten`，失败与取消结果不得让调用方误判为未发送。保留 `OnAsyncSendError`/统计的兼容映射或明确破坏性变更与迁移。
- **AUTH 门闸与通道优先级**：需 AUTH 的会话线上首个应用数据帧必须是 AUTH（**例外**：`NoAuth=true` 或空 `AuthData` 不发 AUTH 帧、本地直接就绪；合法 WebSocket 控制帧是否在 AUTH 前允许发送须显式定义）；AUTH 写成功即本地释放门闸而非服务端 ack；AUTH 成功前数据被拒绝或排队、AUTH 失败/超时后队列内已接受帧如何结算必须明确。现状同步 `Send` 不校验 `authReady`、异步拒绝未认证发送，统一引擎若改变同步预认证发送行为须写入“有意差异矩阵+迁移说明”。WebSocket 控制帧（Close/Pong/Ping）只在帧边界插入，不得在阻塞写中途抢占；心跳是协议层二进制数据帧，不是 WS 控制帧，须受 AUTH 门闸约束、独立于业务预算并定义与数据帧的有序插入及防饥饿规则。
- **关闭语义**：区分本地优雅关闭、对端 Close 与错误强关，状态至少覆盖 `Accepting → Draining → Closing → Closed`。现状 connect 不发送出站 Close 帧且同步 Close 不排空、仅异步有关闭排空；新增出站 Close 帧或默认排空属于线协议/时延可见行为变化，须保持兼容或显式 opt-in。明确 Close 与并发 Submit/Send 的线性化点、强关如何打断阻塞写、排队/在途 future 的结算顺序与回调重入防自等待。
- **批量写（P0 需先定稿实现层）**：gorilla 不提供多帧合并/`writev` API，绕过它需自研 framing（含掩码、压缩、写错误/close 状态）；非 TLS `writev` 也不适用于 TLS/自定义 `net.Conn`。P0 必须二选一：仅实现单帧串行写（优先）或自研 framing + 明确 TLS/自定义 conn fallback；若做合并，仅允许完整帧边界且按同 deadline 类别分组，逐帧结算已完整写出/未开始/不确定状态，避免单帧短 deadline 放大为整批失败或帧错位。
- **取消语义**：ctx 仅可在“未出队”前撤销帧并返回确定未发送错误；一旦出队/开始写，取消只影响等待方，返回值必须标识“可能已写出”。需区分**队列等待超时/ctx 截止**（保持 `ErrSendWaitTimeout`/取消错误，不使队列失败、不关闭连接）与**网络写超时/失败**（按写失败处理，半帧不可恢复须关闭连接）；两者状态转移与测试分别定义。
- **背压与内存**：帧数+字节双预算覆盖排队+在途+lease 字节，满策略 reject/wait 带 credit，保留 waiter 数/字节/超时上限；同步提交不得因异步队列满策略新增 `ErrSendQueueFull` 或永久等待，需单独定义等待队列/Close/ctx 退出与单帧超预算行为。控制帧队列有界、可合并（心跳/Pong），限制每批控制帧比例防饥饿与写放大 DoS。
- **零拷贝 lease 与回调**：opt-in lease 须沿用“写 syscall 返回前禁止释放、取消/关闭只转移所有权、writer 退出屏障后恰好释放一次”的规则；用户回调永不在 writer/调度锁/队列锁内执行，经有界通知通道派发并做 panic 隔离，明确回调内 `Send/Close/Stop` 的重入返回码与 future 生命周期。
- **慢写与写错误**：writer 写超时/错误导致关闭连接对现有同步 `Send`（当前仅返回错误、不主动关闭）属于行为变化，须列出所有错误类别（deadline、短写、conn closed、lease abort 等）的关闭触发、错误上报顺序与测试；slow write 由 write deadline 打断，心跳/控制帧无法在阻塞写中途抢占。
- **协程模型**：默认每连接 1 reader + 1 writer（心跳并入 writer 调度事件）与当前默认 2 协程持平或更少，但新增队列/调度对象与默认 `Send` 一次调度跳转，需将默认路径分配/RSS/p50-p99 纳入 P1 切换门槛；**不把阻塞写搬进共享 worker**（会引入队头阻塞），高连接数优化走减少协程/定时器对象与唤醒方向。

### 3.3 PF-11 重构：去掉为兼容而生的复杂度

1. **权威集合 API + 分片 RCU**：提供 `Add/Remove/Snapshot/ForEach`，每 shard 一个不可变快照原子发布，读路径无锁、写路径 shard 锁 copy-on-write。管理操作（Add/Remove/Stop）须有线性化点与“Stop 后拒绝 Add”等强一致语义，观察迭代可弱一致但必须容忍已关闭对象；弱一致快照不得用于漏停连接。公开可写 `Clients` 与内部权威集合不能双写同步（外部无锁改写会产生数据竞争且无法可靠探测）：二选一为（a）破坏性版本移除/废弃字段并迁移到新 API，或（b）只保留只读兼容投影并明示外部不得修改、废弃签名重建；禁止承诺可写字段自动同步。
2. **GID/owner/closing 状态归位**：owner/closing/关闭阶段收敛到 `ClientConnect` 原子状态/状态机（CAS）；但仅归位会漏掉“外部 `ClientConnect.Close()` 触发 `OnClose` 回调内重入 `Server.Stop()`”的检测，该场景依赖当前按 GID 查询正在关闭客户端的索引（多 Server 共享客户端也需各自识别）。`Server.Stop()` 无 token/owner 入参，因此需明确可查询机制：例如以 goroutine/context 标识映射活动关闭 owner token/epoch → 客户端/会话（不可复用 token 替代裸 GID），并为非 owner Server 维护 per-server 索引同步/清理；同时保留服务端 Stop 生命周期 `stopped/stopping/shutdown/pending/错误聚合` 状态及 Add/Stop 线性化点；`closingGID` 16 分片/rebuild 屏障是否可删以该映射的等效实现与测试为准。
3. **共享定时调度器**：每 Server/Manager 一个调度器（分层时间轮或最小堆，fake clock 可测）管理心跳、重连退避、关闭排空、watchdog，同 deadline 合并唤醒；需覆盖独立构造、不经 Server/Manager 的 `ReconnectClient` 归属及注入 `clock.Clock` 兼容，盘点全部 timer（WaitTimeout、关闭排空/强制关闭、关闭等待、延迟关闭重试、通知 worker 收尾等）；timer 携带 session generation/epoch 防过期回调，取消幂等、停机 drain 并纳入 goleak。回调不在调度锁内执行，投递到连接 writer/事件队列；心跳经 writer 事件写入但仍受 AUTH 门闸/协议次序约束，不能抢占阻塞中的数据写。先 pprof 量化再决定，避免为伪瓶颈引入复杂度。
4. **断线 outbox 边界**：connect 核心不提供断线 outbox，保持“断线不补发、失败明确返回”的确定语义；可选有界中继缓冲作为库外 helper/中间件，显式幂等键/排序边界/错误可观测契约，避免核心承担持久化/去重/上限产品语义；与根包 `internal/clientstate.Outbox/OutboxQueue`（发送队列封装）区分命名与文档说明。
5. **重连会话状态机**：复用现有不可变会话配置快照；把建连/握手/就绪/断线/退避/重建收敛为单一 supervisor 控制流，writer/reader 按 session 启停。每次会话分配 generation ID 做 epoch fencing（旧会话 reader/回调/定时器/future 全部失效、不跨会话重放），明确断线时已入队/已写出 future 的确定错误类别、认证/心跳/Pong waiter 重置、建连/退避/认证期间 Stop 取消与释放；保留终态通知槽位/背压（`ErrReconnectNotifyFull`）、notify 顺序与回调 panic 隔离语义。

### 3.4 统一架构与落地顺序

- 一份写引擎：root 与 connect 共用内部实现，收敛 `writer_pool`、connect `SendQueue`/同步/异步路径及指标，消除多套队列语义；开始前需列出 root/connect 能力矩阵（广播批处理/公平性、全局字节预算、Space 复核、payload lease、异步关闭通知、指标语义），明确现有 root `writer_pool` 是保留为独立 opt-in、弃用还是替换，不允许以 connect 语义直接推导 root。
- 一份定时器调度：心跳/超时/重连/关闭排空统一（独立 ReconnectClient 归属见 §3.3）。
- 一份连接生命周期状态机：连接状态、认证门闸、关闭阶段、owner 语义统一，回调隔离与 panic 保护统一。

推荐阶段：
1. **P0**：写引擎/连接生命周期状态机形式化（状态边与非法边矩阵）、可复现基准与阈值、差分/故障注入框架、连接数基线（量化 goroutine/timer/锁占比）；先给出 go/no-go 门槛，未达阈值时各子项可独立放弃。
2. **P1**：统一写引擎落地 connect（须经独立评审与 P0 门禁证据方可将默认路径切换，不构成本轮默认翻转；保留旧实现开关）。按 §3.2 兼容映射保持旧 `SendContext`/`SendQueue.Enabled` 语义，移除 `sendMutex` 持锁 I/O 与每帧 deadline；默认路径分配/RSS/p50-p99 纳入切换硬门禁。
3. **P2**：root 包按能力矩阵接入同一引擎，收敛 writer_pool/SendQueue 逻辑与指标；现有 WriterPoolEnabled 行为与测试有差分/迁移方案后再改。
4. **P3**：客户端集合 RCU + 状态归位 + 共享定时器（依赖 P1 的 writer 事件投递，P1/P3 开关需分别可回退）；删除 `closingGID` 分片/rebuild 与签名重建复杂度前须验证活动关闭 token 映射/Stop 生命周期等效。
5. **P4**：删除旧路径与兼容层（按迁移窗口与证据清单），断线缓冲 helper 置库外。

### 3.5 安全验证与迁移控制

- **差分口径拆分**：并列比较“必须一致的不变量”（帧顺序、AUTH 先于需认证数据、单写不交错、每帧 future 恰好结算一次、预算/lease 计数守恒、关闭后无数据帧、错误类别/是否可能已写状态）与“有意差异矩阵”（等待策略、写失败关闭连接、取消语义、Close 行为、同步预认证发送行为等，含 `NoAuth`/空 `AuthData` 例外），不比较非确定并发顺序。
- **状态机与交错验证**：状态机可达边/非法边测试 + 确定性调度或模型检查（single-writer/close/cancel/auth 状态机全交错探索）；`-race` 多种子压力；受检 `net.Conn`（并发写即失败）与 `WriteControl`/TLS/自定义 Dialer 交错测试。
- **故障注入与线格式**：faultinject 覆盖每个写偏移短写、阻塞写、TLS/非 TLS、对端 Close/EOF/半关闭、AUTH 短写/失败/超时、回调 panic/重入 Send/Close/Stop、定时器触发/取消竞态、GID 复用；线格式 golden/抓包断言无帧错位、AUTH 前无数据帧、关闭后无数据帧；goleak 与 goroutine/FD/RSS 长稳曲线断言。
- **性能门禁与阈值**：P0 固化可复现负载/基线/统计方法与阈值（写延迟 p50/p99 不回归、syscalls/帧、锁等待、alloc/B、10k/20k/50k RSS/goroutine、慢消费者矩阵、关闭延迟上限）；未达阈值不切换默认且子项可独立放弃；只记录实测，不外推。100% 行覆盖不能替代并发交错验证；lockgraph 门禁须禁止新增环并给未解析边归属。
- **回滚与开关**：每阶段明确开关名称/作用域/默认值/灰度方式与回滚触发阈值（写错误率、p99 回退、RSS/goroutine/FD 回归、慢消费者失败率、race/goleak/覆盖失败）；新旧实现可并存并做行为测试；旧路径删除前需固定判据与责任人，P1/P3 开关可独立回退。
- **破坏性变更**：公开字段（`Clients` 直接读写）、`OnAsyncSendError/SendQueueStats`、`WriterPool/SendQueue` 语义变化走明确版本、迁移指南与兼容/废弃窗口，不伪装兼容；协议与线上行为保持兼容。

## 4. P0 门禁与切换治理（待评审目标值）

> 本节所有阈值均为**待评审目标值（TBD）**，不是实测数值，不得作为已达成结论引用；基线必须由 P0 在当前默认旧实现上按同机同环境复测并归档后再填入。任一硬门禁未通过时，对应子项放弃或保持旧默认，不得切换默认、不得删除旧路径、不得对外宣称性能收益或 SLA。本节仅定义治理规则，不修改默认配置、公开 API 或协议。
>
> **2027-01-01 仓库内 P0 前置进展**：基线/环境固定已落地 `.github/scripts/p0_baseline_manifest.py`（只读采集工作树/工具链/主机/基线输入哈希与固定命令，CI 周期 workflow 纳入 artifact）及 [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)；状态机/非法边与差分/故障注入/线格式测试矩阵已落地 [`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md)（含现有测试映射与显式缺口），并新增 P0 专项测试（`connect/p0_state_machine_edges_test.go`、`connect/p0_state_machine_model_test.go`、`connect/p0_state_space_model_test.go`、`connect/p0_short_write_faultinject_test.go`、`connect/p0_short_write_sweep_faultinject_test.go`、`connect/p0_payload_timeout_faultinject_test.go`、`connect/p0_custom_conn_test.go`、`connect/p0_write_ownership_test.go`、`connect/p0_wire_capture_test.go`、`connect/p0_wire_fragmentation_test.go`、`connect/p0_wire_loss_retransmit_test.go`、`connect/p0_callback_reentry_faultinject_test.go`、`connect/p0_owner_gid_stress_test.go`、`connect/p0_payload_full_sweep_faultinject_test.go`、`connect/p0_multiconn_interleave_test.go`、`connect/p0_writer_callback_guard_test.go`、`connect/p0_payload_tls_full_sweep_faultinject_test.go`、`connect/p0_syscall_conn_test.go`、`connect/p0_multiconn_faultinject_test.go`）覆盖直接状态/非法边、有界确定性事件穷举、有限状态空间闭包、紧凑帧/TLS 全字节偏移短写、payload 边界尺寸/超时/半关闭、特殊自定义 conn、受检 conn 写并发、原始帧捕获/TCP/TLS 分片与保序丢包模拟；`.github/scripts/p0_matrix_check.py` 校验矩阵测试/链接一致性并接入 CI；阈值评审包草案见 [`p0_threshold_review_packet_2027-01-01.md`](p0_threshold_review_packet_2027-01-01.md)。**上述脚本/矩阵/测试/评审包不产生有效性能实测数值或外部签核，§4.1 阈值、采样窗口与四角色评审确认仍为 TBD/未完成；2027-01-01 初始本地 10k 冒烟曾因默认 `max_concurrent_on_connect=64` 突发 OnAuth 拒绝失败，已在 `run_perf_gate.py` 固定 `max_concurrent_on_connect>=1024`；修复后单次 10k/20k default/pool4 本机冒烟 PASS（0 错误，仅单次 10k/20k/5s hold/跳过慢矩阵，非完整基线/外部签核），完整真实基线实测仍未完成、未切换默认、未删除旧路径、未伪造外部 PASS/签核；其余缺口见矩阵 §6。**

### 4.1 性能与安全验收阈值模板

**基线、负载与统计口径（P0 固化）**

- **基线**：当前默认旧实现（关闭本节全部新开关；基于 `e24faca` + 工作树中已落地的既有低风险子项，具体提交与工作树差异在 P0 证据中固定并记录哈希）。基线数值须由 P0 实测写入证据文件，不在本文编造。
- **环境**：同一物理机/虚拟机规格、内核、Go 版本、`GOMAXPROCS`、GC 参数与负载生成器；TLS/非 TLS、回环/真实网卡分别记录；不得跨环境拼接结果。
- **采样**：基准测试每项至少 10 轮独立采样，用 `benchstat` 报告中位数/均值、95% 置信区间及 p50/p99；压测先预热（10k/20k/50k 连接各自预热 ≥ 30s），再取至少 2 个稳态窗口（各 ≥ 5 分钟）；延迟以 HDR histogram 记录并保留原始样本；syscall 计数与延迟测量分开运行，避免 tracer 干扰。
- **比较方式**：仅在同一负载、同一连接数档位下做旧/新差分；只记录实测，不外推其他规模；所有脚本、配置、负载参数、原始样本与汇总表按 §4.4 D6 的归档边界保存。

| 门禁项 | 基线 | 建议目标值（待评审目标值，非实测） | 统计/采集方法 | 未达处置 |
|---|---|---|---|---|
| 默认同步写延迟 p50/p99 | 旧默认同步 `Send` 同负载 | p50 回归 ≤ +5%，p99 回归 ≤ +10%；默认路径不新增每帧堆分配 | HDR histogram；`benchstat` 10 轮；分别覆盖 TLS/非 TLS、payload 小/中/大 | 子项放弃或保持旧默认，不得切默认 |
| 异步/统一提交延迟 p50/p99 | 旧 `SendQueue.Enabled=true` 入队路径同负载 | 入队/授权（Accepted/Queued）延迟 p50 ≤ +5%、p99 ≤ +10%；显式同步等待契约不得劣化基线同步 p99 目标 | 同上；区分 Accepted 延迟与 Written 延迟，不混报 | 同上 |
| 写 syscalls/帧 | 旧默认单帧写路径 | 非 TLS 每帧写 syscall ≤ 基线（单帧 ≤ 1 次写 syscall/帧）；若启用批处理，非 TLS 合并帧写次数 ≤ 帧数且不得为每帧增加额外 syscall；TLS 按 TLS record 写，不得额外倍增 | 独立运行用 counting `net.Conn` 包装器或 `strace -c -f` 计数；同时断言无并发写（单 writer 归属） | 同上（批量子项可独立放弃） |
| alloc/op、B/op | 旧默认同步/异步路径 | 默认同步 `Send` 不新增每帧堆分配（`allocs/op` ≤ 基线，`B/op` 回归 ≤ +5%）；异步/批处理路径 `allocs/op`、`B/op` 回归 ≤ +5% | `testing.B -benchmem`、`testing.AllocsPerRun`；固定 GOMAXPROCS/GC | 同上 |
| RSS / goroutine / FD（10k/20k/50k 连接） | 旧默认（含异步模式分别对照） | 稳态 RSS 较基线 ≤ +5% 且 30 分钟无单调增长；goroutine/连接 ≤ 2（默认不高于基线，异步由现状 3 降为 ≤ 2）；FD 每连接 ≤ 1 个 conn FD + 固定基线，关闭后回落到基线（泄漏 = 0） | `/proc/<pid>/status` VmRSS、`runtime.NumGoroutine`、`/proc/<pid>/fd` 计数；每档独立进程，预热后稳态 2 个 ≥5min 窗口取中位数/最大值 | 同上 |
| 慢消费者矩阵 | 旧默认/旧异步对应策略 | 其他健康连接 p99 回归 ≤ +10%；慢连接按策略在预算内失败/关闭且无静默丢帧；内存不超过预算上限；失败率 = 0（无异常超时、panic、goroutine/FD 泄漏）；恢复读取后行为符合策略且无残留 | 组合矩阵：{停止读取, 1KB/s, 暂停 10s/60s} × {默认同步, 异步 Reject, 异步 Wait} × {TLS, 非 TLS}；每种组合 ≥ 30 轮；故障注入阻塞写与真实 socket 各一组 | 同上 |
| 关闭延迟 | 旧 `Close` / `Server.Stop` 同场景 | 空闲本地关闭 p99 回归 ≤ +10%（建议绝对上限 10ms，待评审）；有界排空关闭 p99 不超过配置排空超时且相对基线 ≤ +10%；强关打断阻塞写 ≤ write deadline + 50ms；`Server.Stop` 10k 连接 p99 回归 ≤ +10% 且无泄漏 | 在 `Close`/`Stop` 前后打点与阻塞写故障注入；校验关闭后无数据帧发出 | 同上 |
| 锁等待 / 锁定图 | 旧默认及 `docs/design/lock_graph.json` 基线（评审时点 100 节点/56 边/157 未解析，历史；当前 119 节点/103 边/197 未解析） | 不新增锁环；新增/变更临界区锁等待 p99 不高于基线（目标 ≤ +10%，待评审）；未解析边须给出归属与解释 | `lockgraph -check`（实施门禁实际执行，不能只看静态计数）；pprof mutex/block 采样 | 阻断，不得切默认 |
| 安全/正确性硬门禁 | 旧默认与既有不变量 | `-race` 0 失败；goleak 0 泄漏；每写偏移短写/阻塞写/对端 EOF/半关闭故障注入 0 失败；线格式 golden 断言 AUTH 前无数据帧（`NoAuth`/空 AuthData 例外按最终决策）、关闭后无数据帧、无帧错位；写所有权旁路检出 0；非法状态边 0；future 每帧恰好结算一次且预算/lease 守恒；回调解耦/panic 隔离 0 失败；变更代码行覆盖 100%（不得替代并发交错验证） | 单元/差分/确定性交错/模型检查/faultinject/线格式 golden/受检 `net.Conn`；TLS 与自定义 Dialer 交错覆盖 | 任一失败即阻断发布并回滚/放弃子项 |

**Go / No-Go 规则**

- **Go**：P0 完成状态机与非法边矩阵、基线可复现并归档、上表阈值经设计/实现/评审/发布四角色确认、测试与故障注入框架可运行，且阻塞下一阶段的最小前置（§4.4）已关闭；后续每次切换默认前，对应阶段全部硬门禁在最终代码上重新通过。
- **No-Go**：任一硬门禁未通过、基线不可复现、阈值未经评审确认或存在未归属 lockgraph 新增环/未解析边；不得以“部分通过/其他负载更好”切默认。
- **子项独立性**：任一门禁失败只放弃对应子项（例如自定义 framing 批处理、共享定时器），其他子项仍须各自满足门禁后单独评审；不得因某子项通过而推断整项可默认切换。

### 4.2 每阶段内部开关/配置名与灰度/回滚

以下均为**建议内部开关/配置名**（最终命名、载体——内部配置/env/测试选项——与暴露方式由实施评审定稿；本提案不新增公开 API 或改变默认值）。默认值一律保持旧实现；开关按连接/Server 构造期快照生效，不做单连接热切换；灰度只允许内部实例/少量连接先行。

| 开关/配置名（建议） | 阶段 | 作用域 | 默认值（旧实现） | 可选值/灰度方式 | 回滚方式 |
|---|---|---|---|---|---|
| （无运行时开关，仅基准/测试配置） | P0 | 基准/差分/故障注入/状态机验证 | 旧实现 | 测试进程/脚本级 opt-in；不进入发布默认 | 无默认变化；测试失败即 No-Go |
| `connect_write_engine_mode` | P1 | connect 写路径（Client 构造期快照，按 Client/Server 配置） | `legacy`（同步直写 + 现有 SendQueue 双轨） | `single_writer` opt-in；灰度按内部实例 → 少量 Client 子集 → 分批扩大 | 配置回退到 `legacy`，新连接沿用旧实现；必要时按会话重建/重启；保留旧路径代码 |
| `connect_write_batch_mode` | P1 | connect 单连接写批处理（仅在 `single_writer` 下可用） | `single_frame`（单帧串行写） | `framed_batch` 不立项（D2 已关闭）；默认永不开启 | 回退 `single_frame` 或随写引擎回退 `legacy` |
| `connect_auth_gate_mode` | P1 | connect AUTH 门闸/预认证发送行为 | `legacy_compat`（保留现有同步预认证/异步拒绝差异，显式记录差异矩阵） | `unified_gate` 保持 opt-in（D4 已关闭，按关闭记录确认差异矩阵/迁移口径） | 回退 `legacy_compat` 或写引擎 `legacy` |
| `root_write_engine_mode` | P2 | root 包写路径（按内部实例/配置） | `legacy` | `unified` opt-in；先内部实例，再分批 | 回退 `legacy`；保留 root 现有 queue/writeLoop 与 `WriterPoolEnabled` 行为 |
| `root_writer_pool_mode` | P2 | root 可选 WriterPool 处置 | `keep_optin`（保持现有 opt-in 行为） | D5 已关闭：保持独立 opt-in，不替换/不标记废弃；未来变更另走评审/破坏性变更流程 | 回退 `keep_optin`，不得隐式改默认 |
| `connect_clients_registry_mode` | P3 | Server/Manager 客户端集合实现 | `legacy`（公开切片 + 既有索引） | `rcu` 保持 opt-in；D1 已关闭为只读兼容投影方向，按 Server 内部实例灰度并校验权威 API 行为 | 回退 `legacy`；保留旧集合实现直至删除判据满足 |
| `connect_close_owner_index_mode` | P3 | 活动关闭 owner token/epoch 索引 | `legacy_gid`（既有 `closingGID` 分片） | `owner_token` 为 opt-in（D3 已关闭为采用该机制）；删除分片前须等效测试与二次评审 | 回退 `legacy_gid`；删除分片前须二次评审 |
| `connect_timer_scheduler_mode` | P3 | Server/Manager 心跳/重连/关闭/看门狗定时器 | `legacy`（每连接/每任务现有定时器） | `shared` opt-in；先内部实例与 fake clock 验证，再分批 | 回退 `legacy`；独立 `ReconnectClient` 归属单列开关验证 |
| `connect_reconnect_supervisor_mode` | P3 | 重连 supervise/会话代际管理 | `legacy` | `supervisor` opt-in；灰度分批并监控会话错误/重建失败率 | 回退 `legacy`；旧会话按关闭语义结算 |
| （P4 删除，无开关） | P4 | 旧路径/兼容层删除 | — | 仅在 §4.3 判据全部满足后执行 | 删除前保留上一版本可作为代码回退点；未满足判据不得删除 |

**回滚触发阈值（建议，待评审；任一触发即回滚到对应旧开关并阻断扩大灰度）**

| 触发项 | 建议阈值 | 检测来源 | 动作 |
|---|---|---|---|
| 写/连接错误率 | 任一 5 分钟统计窗口写错误率或连接失败率较基线上升 > 0.1 个百分点，或相对上升 > 20% | 指标/日志/差分测试与灰度观测 | 立即回滚；保留现场证据 |
| 延迟回归 | p50 回归 > +5% 或 p99 回归 > +10%，连续 2 个采样窗口/≥10 分钟 | HDR 指标/benchmark 复测 | 回滚并定位，不得只解释“噪声”后继续 |
| RSS | 稳态较基线 > +5%，或 30 分钟曲线单调增长超出预热噪声 | 进程 RSS 监控 | 回滚并检查泄漏/预算 |
| goroutine | goroutine/连接 > 2，或总 goroutine 持续增长/停机后不回落 | `runtime.NumGoroutine`/pprof | 回滚并作为 goleak 失败处理 |
| FD | 关闭后 FD 不回落至基线（泄漏 > 0）或高于基线 | `/proc/<pid>/fd` 周期采样 | 立即回滚 |
| 慢消费者 | 任一矩阵组合出现静默丢帧、他连接 p99 > +10%、内存超预算、异常失败率 > 0 | 慢消费者矩阵/灰度压测 | 回滚对应子项 |
| race / goleak / 故障注入 / 线格式 | 任意一次失败（0 容忍） | CI/门禁/灰度复现 | 阻断发布并回滚 |
| lockgraph / 覆盖 | 新增锁环、未归属未解析边，或变更代码行覆盖 < 100% | `lockgraph -check`、覆盖率门禁 | 阻断，不得切默认 |
| 协议/安全不变量 | AUTH 前出现数据帧（合法例外除外）、关闭后仍发数据帧、写所有权旁路、回调 panic 外泄 | golden/faultinject/受检 `net.Conn` | 立即回滚并按 P0 缺陷处理 |

### 4.3 旧路径删除判据与责任角色

**旧路径删除判据（全部满足才可进入 P4；任一不满足则保留旧路径）**

1. 对应阶段开关已完成灰度并在默认值稳定运行建议 ≥ 2 个发布窗口且 ≥ 14 天（窗口长度待评审确认），期间无回滚、无 §4.2 触发项越线；
2. §4.1 全部硬门禁在最终代码上复测通过，原始证据按归档边界保存并可复现；
3. 公开行为决策（D1 `Clients`、D2 批量写、D3 Stop token、D4 NoAuth 例外等）已定稿并落地，公开破坏性变更完成版本/废弃/迁移窗口与文档发布；
4. 仓库内调用方与测试已全部迁移，旧路径无残留引用；lockgraph 基线更新且无新增环/未归属未解析边；race/goleak/覆盖率/行为测试通过；
5. 无未关闭 P0/P1 缺陷，已验证旧开关回退演练；P1 与 P3 开关可独立回退（P3 不得依赖 P1 不可回退），P4 删除顺序在两者之后；
6. 设计、实现、评审、发布日期四类角色共同确认删除清单与回退点。

**责任角色（只写角色，不写人名）**

| 角色 | 职责 | 关键签字/否决点 |
|---|---|---|
| 设计负责人 | 状态机与非法边矩阵、兼容映射、开关作用域/默认值、待决策项收敛、阈值方案 | 设计冻结、D1-D6 决策关闭、破坏性变更与迁移窗口 |
| 实现负责人 | 开关与旧路径并存实现、差分/故障注入/基准脚本、回滚演练、证据产出 | 门禁证据完整可复现、性能/安全自测通过 |
| 评审负责人 | 独立评审正确性/安全性/并发交错/性能门禁/锁定图/覆盖率，核对未达阈值处置 | 门禁通过确认；对切默认、删旧路径有一票否决 |
| 发布负责人 | 灰度配置与观测、回滚执行、发布窗口与运维沟通、外部证据边界管理 | 生产灰度/回滚执行确认、最终 Go/No-Go 发布签核 |

### 4.4 仍需决策项与最小前置

以下决策项原为待评审项；**2027-01-01 按用户确认将“无需继续实施”的 D1–D6 全部关闭**（逐项关闭结论与依据见本节表后“后续状态同步与决策关闭记录”）。建议项仅为提案推荐；关闭不改变当前默认、公开 API 或旧路径，不替代外部评审签核，也不豁免 P0 其余前置与 P4 删除判据。

| # | 决策项 | 选项与提案建议 | 影响 | 最小前置/关闭时点 |
|---|---|---|---|---|
| D1 | 公开 `Clients` 最终方案（二选一） | （a）破坏性版本移除/废弃公开可写字段，迁移到 `Add/Remove/Snapshot/ForEach`；（b）仅保留只读兼容投影、明示外部不得修改并废弃签名重建。**建议（a）**以消除双写/数据竞争与弱一致风险；若外部兼容为硬约束则退回（b），但不得承诺外部写入自动同步 | （a）外部编译破坏，需版本与迁移指南，仓库内约 33 行 `s.Clients` 访问及多个测试文件需改；（b）保持源码兼容但语义弱化且需持续文档约束 | P3 实施前定稿；迁移清单、文档与测试更新方案就绪 |
| D2 | 批量写实现层：单帧串行 vs 自研 framing | **建议 P0 先定为单帧串行写**；自研 framing 作为独立可放弃子项延后，仅在明确线格式/TLS/自定义 conn fallback、掩码/压缩/错误/关闭状态与逐帧结算方案后另立项；若不采用 framing 则不再承诺 syscalls/帧下降收益 | 单帧方案风险低、不改 gorilla/线格式边界；framing 需额外安全/兼容评审与测试，失败可独立放弃 | P0 决策，P1 实施前；需同步更新 syscalls/帧门禁适用范围 |
| D3 | `Server.Stop()` 活动关闭 token 查询机制 | 建议采用 **owner token/epoch 映射**（由 goroutine/context 标识映射活动关闭 owner token/epoch → 客户端/会话，按 Server 维护索引同步与陈旧清理，禁止复用裸 GID）；备选为新内部 API 显式传递 token + 兼容旧公开 `Stop()` 适配层 | 决定能否等效替代 `closingGID` 分片/rebuild；影响外部 `ClientConnect.Close()` 的 `OnClose` 重入 `Server.Stop()`、多 Server 共享客户端、GID 复用场景 | P3 前定稿；删除 `closingGID` 分片前须通过等效测试与陈旧清理测试 |
| D4 | AUTH `NoAuth` / 空 `AuthData` 例外与预认证发送 | 需明确：`NoAuth=true` 或空 `AuthData` 不发 AUTH 帧且本地直接就绪；AUTH 前是否允许合法 WebSocket 控制帧（建议仅允许帧边界控制帧并显式列出允许/拒绝清单）；同步 `Send` 预认证行为是否保持现状（建议写入“有意差异矩阵+迁移说明”，不隐式改变既有契约） | 影响线格式 golden、AUTH 门闸实现、同步/异步兼容与故障注入断言 | P1 实施前定稿；需差异矩阵、迁移说明及 AUTH 前/后线格式测试 |
| D5 | root `writer_pool` 处置能力矩阵 | 先列能力矩阵：广播批处理/公平性、全局字节预算、Space 复核、payload lease、异步关闭通知、指标语义、错误/关闭语义，逐项对比 root `writer_pool`、root 默认排队/writeLoop 与 connect `SendQueue`；建议矩阵完成前保持 `WriterPoolEnabled` 现有 opt-in 行为不变，再在“保留独立 opt-in / 标记废弃 / 由统一引擎替换”中决策，禁止用 connect 语义直接推导 root | 决定 P2 是否统一接入、是否改默认/公开行为，以及差分测试与迁移范围 | P2 前定稿；能力矩阵、差分方案与 `WriterPoolEnabled` 兼容测试通过 |
| D6 | 性能证据归档范围（仅声明边界） | **仓库内**：仅放可复现脚本、配置、负载参数、汇总表、脱敏原始样本（具体目录与保留策略由 P0 定稿，本次不新增文件）；**仓库外**：CI 产物、监控面板、日志、机器本地大体积原始数据，仅在仓库内保留可复现命令、提交/环境标识与校验和索引；密钥/主机信息/凭据不得入库。本提案不包含任何实测证据文件 | 决定基线/门禁证据可复核性与仓库体积/脱敏边界；不得把外部监控数据表述为仓库内已存证 | P0 基线实测前定稿；每次门禁归档按此边界执行 |

> **2027-01-01 后续状态同步与决策关闭记录（按用户指示关闭“无需继续实施”项；不构成外部评审签核、默认切换或旧路径删除）**：以下保留当前工作树实现状态，并记录 D1–D6 的关闭结论；默认值、公开 API 与旧路径均未变更。

| # | 当前工作树实现状态（2027-01-01 未提交） | 决策关闭状态与结论 |
|---|---|---|
| D1 | 未修改公开 `Clients` 形态；`ClientsRegistryMode=rcu` 仅为 opt-in 的 16 分片 RCU 集合，公开 `Clients` 作为兼容投影；默认仍 `legacy` 路径 | **已关闭（无需继续实施）**：采用（b）只读兼容投影方向，不做（a）v3 破坏性移除/废弃公开字段；`rcu` 下公开 `Clients` 仅由组件维护、外部不得修改，`legacy` 默认保留现有兼容与签名重建回退，不承诺外部写入自动同步 |
| D2 | 已按提案建议落地 `single_frame`：`WriteBatchMode` 仅接受 `single_frame`（默认），`framed_batch` 返回配置错误（`connect/write_engine.go` `validateWriteBatchMode`）；未实现自研 framing | **已关闭（无需继续实施）**：批量写实现层定为单帧串行写；`framed_batch` 保持拒绝；自研 framing 不立项，不再承诺 syscalls/帧下降收益（未来重启须另立项评审并更新门禁适用范围） |
| D3 | 已实现 opt-in `CloseOwnerIndexMode=owner_token`：owner token/epoch 映射、陈旧清理、重入 `Stop` 与多 Server 测试（`connect/close_owner.go`、`connect/pf03_pf11_remaining_test.go`）；默认仍 `legacy_gid`，`closingGID` 16 分片保留 | **已关闭（无需继续实施）**：活动关闭查询机制定为 owner token/epoch 映射；默认仍 `legacy_gid`；删除 `closingGID` 分片仍须满足 §4.3 旧路径删除判据、等效测试与陈旧清理验证，不因本条关闭自动删除 |
| D4 | 已实现 `AuthGateMode=legacy_compat`（默认）/`unified_gate` opt-in：`unified_gate` 下 `NoAuth=true`/空 `AuthData` 按无认证就绪、AUTH 前仅允许合法控制帧、心跳受门闸约束、预认证数据拒绝，并有兼容矩阵测试（`connect/write_engine.go`、`connect/pf03_pf11_remaining_test.go`）；默认契约未改 | **已关闭（无需继续实施）**：确认 `NoAuth=true`/空 `AuthData` 不发 AUTH 帧且本地直接就绪；AUTH 前仅允许合法 WS 控制帧；同步 `Send` 预认证行为保持现状并记入有意差异矩阵+迁移说明；默认仍 `legacy_compat`，`unified_gate` 保持 opt-in |
| D5 | 已在根包 `write_engine.go` 落地能力矩阵说明与统一排空/结算/关闭/lease/错误核心（P2），根包默认 per-conn writeLoop 不变，`writer_pool_enabled` 默认 false、保留独立 opt-in；未用 connect 语义反向套用 root | **已关闭（无需继续实施）**：`writer_pool` 保留为独立 opt-in（不替换、不标记废弃、不切默认）；保持能力矩阵与统一排空/结算/关闭/lease/错误核心；未来转正/废弃/替换须按提案 §4.1/§4.3 与架构单轨决策另评审 |
| D6 | 归档边界原则已在 `docs/design/evidence_boundaries_2026-12-29.md` 与 `docs/performance/prf6c_signoff_template_2026-12-31.md` §5 说明；本次未新增证据文件 | **已关闭（无需继续实施）**：归档边界按现有文档执行——仓库内仅保存可复现脚本、配置、负载参数、汇总表与脱敏样本（对应现有 `docs/`、`testdata/bench/`、`scripts/`），仓库外 CI 产物/监控面板/日志/大体积原始数据仅保留可复现命令、提交/环境标识与校验和索引；密钥/主机信息/凭据不入库 |

> 关闭口径说明：本次仅关闭 D1–D6 的“无需继续实施”决策，工作树实现保持现状（D2/D3/D4/D5 的 opt-in 能力保留、D1 未改 API、D6 无代码）；**仓库内 P0 前置已补：可复现基线脚本/环境固定（`.github/scripts/p0_baseline_manifest.py` + `p0_reproducible_baseline_2027-01-01.md`）、状态机/非法边矩阵及差分/故障注入/线格式测试矩阵（`p0_state_machine_validation_matrix_2027-01-01.md`）与 P0 专项测试（`connect/p0_*_test.go`）**；**§4.1 阈值评审确认（四角色签署、窗口/绝对上限等）与 P4 删除判据（灰度窗口/实跑证据/角色确认/外部签核）仍未完成**；未满足前仍不得切换默认、删除旧路径或对外宣称收益/SLA。

**P0 最小前置清单**：可复现基线脚本/环境固定；§4.1 阈值评审确认（特别是绝对上限与窗口长度）；状态机/非法边矩阵与差分/故障注入/线格式测试矩阵；D2、D4、D6 在 P1 前关闭；D5 在 P2 前关闭；D1、D3 在 P3 前关闭。未关闭或门禁未过，不构成默认翻转、删除旧路径或对外收益声明。（2027-01-01 后续：D1–D6 已按用户指示全部关闭为“无需继续实施”，见本节关闭记录；仓库内可复现基线脚本/环境固定与状态机/差分/故障注入/线格式测试矩阵已落地（含 `connect/p0_*_test.go` 专项测试），见两份 P0 说明文档；矩阵 §6 的剩余缺口、§4.1 阈值四角色评审确认、P4 删除判据与外部签核仍未完成，上述限制继续有效。）

## 5. 关联文档

- [`connect_write_and_clients_review_2026-12-31.md`](connect_write_and_clients_review_2026-12-31.md)
- [`../deferred_design_review_2026-12-31.md`](../deferred_design_review_2026-12-31.md)
- [`../remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)
- [`../performance_architecture_fix_plan_2026-12-30.md`](../performance_architecture_fix_plan_2026-12-30.md)
- [`../performance_architecture_review_2026-12-30.md`](../performance_architecture_review_2026-12-30.md)
- [`../prf2_defaultization_decision_2026-12-31.md`](../prf2_defaultization_decision_2026-12-31.md)
- [`../performance_implementation_review_2026-12-31.md`](../performance_implementation_review_2026-12-31.md)
- [`../../design/lock_graph.json`](../../design/lock_graph.json)
- [`internal/lockgraph/README.md`](../../../internal/lockgraph/README.md)
- [`pf03_pf11_refactor_proposal_review_2027-01-01.md`](pf03_pf11_refactor_proposal_review_2027-01-01.md)（多子代理核对记录）
- [`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md)（P0 状态机/非法边与差分/故障注入/线格式测试矩阵）
- [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)（P0 可复现基线与环境固定说明）
- [`p0_threshold_review_packet_2027-01-01.md`](p0_threshold_review_packet_2027-01-01.md)（P0 §4.1 阈值四角色评审包草案，未批准）


## 6. 方案核对记录（2027-01-01）

- **代码引用核对**：`Send/SendBytes/SendText/SendData` 及 `Context` 版本按 `c.sendQueue != nil` 分支的行号已与当前工作树对齐（`connect/client.go:1029,1045,1057,1074,1089,1140`）；`writeMessage`（`:794` 定义，`:794-809` 含持锁写与 deadline）与 `writeOrEnqueueContext`（`:1082-1093`，`SendContext` 在 `:1095-1105`）引用有效；`SendQueue` 构造期归一化/快照（`connect/session_config.go:100`、`connect/async_send.go:162` `normalizeSendQueueConfig`）与默认不建队列（`connect/session_config.go:251-252`）核对一致。
- **PF-11 现状核对**：`closingGID` 16 分片（`connect/clientServer.go:55-67`）、`clientIdx`/`pendingSet`（`:49-51`）与切片签名检测（`:483-492`）、重连会话配置不可变快照（`connect/reconnect.go:438-449`）均与当前实现一致；lockgraph 静态文件计数与 `internal/lockgraph/README.md`、`docs/design/lock_graph.json` 一致（评审时点 100 节点/56 边/157 未解析，历史；当前 119 节点/103 边/197 未解析），**本次仅核对静态计数，未执行 `lockgraph -check`**。
- **协程模型核对**：当前默认每连接为读循环 + 心跳协程共 2 个常驻协程（正常 context 使用 `context.AfterFunc`，无常驻 watch 协程）；启用异步 `SendQueue` 额外增加 1 个 worker。提案中“1 reader + 1 writer（心跳并入 writer）”与现状 2 协程持平，异步场景由 3 降为 2；但新增队列/调度对象与默认 Send 调度跳转需另行计入性能门禁。
- **影响面提示（已核对基准值，实施前须重算）**：`connect` 非测试代码目前约 33 行访问 `s.Clients`、约 64 行涉及 `closingGID`、8 行涉及 `sendMutex`；connect 多个现有测试直接修改 `s.Clients`（如 `optimization_test.go`、`review_h2_l5_l7_l8_test.go`、`pf11_behavior_test.go`、`close_batch_test.go`、`clients_sharding_test.go` 等），是 P3 迁移必改面；外部调用方对公开 `Clients`/同步 `Send` 的契约依赖需按阶段盘点。
- **文档一致性**：方案文档内相对链接全部存在；已修正“共享写调度可执行”与“不推荐搬运阻塞写到共享 worker”的表述冲突，并同步 `docs/README.md`、`deferred_design_review_2026-12-31.md`、`remaining_items_disposition_2026-12-31.md` 引用。本次核对未修改代码、默认配置、公开 API 或协议。

## 7. 多子代理核对结论（2027-01-01）

- 4 个并行只读子代理分别核对 PF-03、PF-11、文档一致性与安全/验证门禁；详细记录见 [`pf03_pf11_refactor_proposal_review_2027-01-01.md`](pf03_pf11_refactor_proposal_review_2027-01-01.md)。
- **总体结论**：方向成立，但原稿不足以直接实施；已按核对结果补齐兼容映射（`SendQueue.Enabled` 旧语义）、写所有权封闭、AUTH/心跳/关闭/取消/批量写/lease/回调不变量，以及 RCU 兼容二选一、活动关闭 token 映射、定时器/重连代际、能力矩阵、验证阈值与回滚触发等要求。
- **仍未关闭的前置项（二次复核确认）**：P0 基准与 go/no-go 阈值、开关配置名/作用域/默认值/灰度/回滚阈值与旧路径删除判据/责任人、状态机/交错/线格式测试矩阵、公开行为破坏性变更与迁移窗口决策、`Clients` 公开字段最终方案、root `writer_pool` 处置与能力矩阵、批量写实现层（单帧 vs 自研 framing）、AUTH 门闸 `NoAuth`/空 AuthData 例外与同步预认证发送差异矩阵。§4 已补充阈值/开关/回滚/角色模板并将待决策项列为 D1-D6，但这些均为**待评审目标值/待定项**，未因此视为已关闭；未满足前不得切换默认、删除旧路径或对外宣称收益/SLA。（2027-01-01 后续：D1–D6 已按用户指示关闭为“无需继续实施”，见 §4.4 关闭记录；仓库内 P0 基线/环境固定与状态机/差分/故障注入/线格式测试矩阵已落地（见 §5 两份 P0 文档），§4.1 阈值四角色评审确认、P4 删除判据与外部签核仍未关闭，本段保留二次复核时点记录。）
