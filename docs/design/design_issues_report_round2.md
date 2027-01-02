# 当前设计问题审查报告（第二轮）

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：本报告为 **2026-12-19 第二轮审查历史快照（审查时 HEAD `38ab78c`，历史基线）**，正文问题/建议/行号保持历史原样。截至 2026-12-24，后续 B1–B23 已收尾：重连显式 `Start`/状态机/回调隔离/终态通知/真实 Ping-Pong/`AuthProvider` 与 `NoAuth`、SpaceManager 单一数据源（V2-1）、字段/锁私有化与 live Map 收紧（V2-2/V2-3/V2-4）、协议 v2/Legacy 与 V2-5 默认 `auto`/V2-6 默认 `strict`/V2-7 默认 reject、TLS/可信代理/`RequireTLS`/热更新 opt-in、gin/Kratos 根包移除（V2-10）、旧 Pool API/`SetTask` 移除（V2-12）、状态 owner/拆锁、日志采样/限流/traceparent/Prometheus（含 Histogram）均已完成；`NOTICE` 定稿、lockgraph 当时基线 76 节点 / 41 边 / 143 未解析（2026-12-31 当时 100 节点 / 56 边 / 157 未解析为历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）。**仍保持范围外**：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单；**发布流程项**：生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)）。

- 日期：2026-12-19
- 审查快照：`HEAD = 38ab78c`，并包含工作树中尚已提交的 `connect/reconnect.go`、`connect/reconnect_test.go`、`example/reconnect/` 与 README 重连文档
- 审查方式：8 个专项只读子代理并行审查（重连、核心生命周期、空间模型、协议/配置/API、安全资源、connect/依赖/传输、性能/可观测性、测试/文档/工程）
- 说明：本轮只做设计审查与记录，未修改代码；以下行号基于审查时工作树。
- 最新状态（2026-12-24 更新）：本报告为 2026-12-19 历史审查记录（历史基线 `38ab78c`）；2026-12-22 时点已实施最小 Health API、Map/Pool opt-in 分片、心跳 opt-in 索引、共享帧 opt-in 单次计费、空间异步广播/7b 认证执行器、Connect Phase 2、Stop 阶段 0/1/2、状态归属切片（ReportQueue/Outbox/LocalBudget 等）、HTTP `UpgradeHTTP/ServeHTTP` 与认证读截止时钟边界修正。**截至 2026-12-24，B16–B23 已全部收尾**：`OutboxQueue` 单一 owner/Phase 2b 生命周期与 Stop 状态、registry/拆锁/owner 抽取（B16）、多代任务池租约（B17a）、回调控制（B17b）、connect 重连退避 clock/日志采样/限流（B18）、SpaceManager 单一数据源/字段锁私有化/live Map 收紧/connect 字段私有化（B20）、协议 v2 默认 `auto`/畸形帧默认 `strict`/TLS 热更新 opt-in/gin-Kratos 根包移除/旧 Pool API 移除（B21/B22）、NOTICE 定稿与测试治理（B23）均完成；当前待办/发布流程项（不限于范围外四项：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff；范围外四项为服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单），见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)、[`unfrozen_plans_replan.md`](unfrozen_plans_replan.md) 与 [`remaining_plans_status.md`](../performance/remaining_plans_status.md)。

## 0. 结论概览

本轮新增的重连机制方向正确，但实现层面存在若干高风险缺陷；与此同时，上一轮修复后仍残留的生命周期、空间一致性、协议兼容性、安全默认值与工程门禁问题依然存在。

优先风险集中在：

1. **重连状态机与回调契约不完整**：断线期间 `current` 过期、`ErrReconnectNotConnected` 不可达、认证未确认即报告重连成功、回调内 `Close` 死锁、重试次数可被绕过。
2. **Stop/Close 生命周期仍有竞态与完成语义问题**：Stop ctx 超时后可能误报成功/遗留 worker、OnConnect 未被 Stop 跟踪、Close 等待超时返回 nil、drain deadline 不一致。
3. **空间双数据源仍是主要不变量风险**：Join/Exit/Delete 非单一事务、`FatherSpace` 锁域不一致、`DeleteSpace` 与 Stop/Join 竞态、Space 生命周期与注册表脱节。
4. **协议/错误/配置兼容性缺口**：消息类型重排破坏 wire 兼容性、错误码数值碰撞、最大帧限制口径不一致、connect 无读上限、配置指针可变、内部池类型泄漏到公共 API。
5. **安全默认值与资源边界仍不足**：无 TLS/wss、TrustProxy 无条件信任 XFF、已认证连接默认无空闲超时、连接配额非原子、慢消费者/全局内存预算缺失。
6. **可观测性与测试证据不足**：无连接/队列/重连/慢消费者指标，100% 语句覆盖依赖测试钩子与白盒状态，重连关键失败路径（真实断网、认证拒绝、立即断开、回调 Close）未充分测试。

---

## 1. P0：重连设计问题（ReconnectClient）

### 1.1 断线期间 `current` 仍指向已关闭连接，Send 错误语义与文档不符

- **证据**：`connect/reconnect.go:135-149,291-299,477-528`、`connect/client.go:286-291`、`README.md:515`
- **问题**：
  - 底层连接关闭后，重连循环等待 `closedCh`，但没有清空 `c.current`；重连退避期间 `Current()` 仍返回已关闭会话。
  - `conn()` 只检查 `stopped` 与 `current == nil`，不检查底层连接状态，因此 `Send*` 实际返回 `"connection is closed"`，而不是文档承诺的 `ErrReconnectNotConnected`。
  - 断线期间消息直接被丢弃/写入失败，没有明确的补发/丢弃/可靠投递语义。
- **建议**：
  - 会话 `OnClose` 在锁内按会话身份原子清空 `current`（CAS/版本比对）。
  - `conn()` 检查当前会话状态，断线/重连中统一返回 `ErrReconnectNotConnected`。
  - 明确断线消息策略（直接丢弃、可选内存队列重放、或由业务层负责重发），并在 README 标注。

### 1.2 认证无服务端确认，OnReconnect 提前报告成功

- **证据**：`connect/reconnect.go:178-190,249-260`、`connect/client.go:390-406`、`client.go:1153-1165`
- **问题**：
  - `SendAuthData` 发送 AUTH 后立即本地置 `IsAuth=true`，不等待服务端确认。
  - `connectSession` 成功返回后重连循环立即调用 `OnReconnect`；若服务端认证拒绝并关闭连接，业务会先收到“重连成功”再断开，无法区分网络抖动与永久认证失败，导致无限重放失效 token。
  - 认证失败/不可重试错误没有分类，仍按普通网络失败重试到 `MaxRetries`。
- **建议**：
  - 增加认证确认协议（服务端 AUTH ack / RES_CONNECT），确认后才进入 connected 状态并触发 `OnReconnect`。
  - 区分可重试错误与不可重试认证/被踢错误；后者立即停止重连并触发失败回调。
  - 为认证握手设置独立超时。

### 1.3 建连后立即关闭会绕过 MaxRetries，attempt 计数语义偏差

- **证据**：`connect/reconnect.go:217-263,309-317`、`connect/reconnect_test.go:243-281`
- **问题**：
  - 服务端升级成功但随后立即关闭（认证失败、过载、重复连接被踢）时，`connectSession` 已返回成功，`OnReconnect` 触发后 `attempt` 因进入下一轮外层循环重置为 0，`MaxRetries` 永远用不完。
  - `attempt` 在判断 `attempt > MaxRetries` 前自增，`MaxRetries=2` 时失败回调收到 `attempt=3`；实际只重试 2 次，但计数/文案不一致。
  - `OnReconnectFailed` 注释称“重连流程终止时回调”，但 ctx 取消/`Close` 直接 `stop()`，不触发该回调。
- **建议**：
  - 只有会话稳定存活达到最小稳定时长后才重置 attempt；短命连接关闭也计入失败预算。
  - 修正 attempt 计数与 `MaxRetries` 语义；区分“重试耗尽失败”与“主动关闭/ctx 取消”的通知路径。

### 1.4 回调内调用 Close 会自死锁

- **证据**：`connect/reconnect.go:249-260,309-348`、`connect/client.go:515-584`
- **问题**：
  - `OnReconnect`/`OnReconnectFailed` 在 `reconnectLoop` 协程内同步执行；回调内调用 `rc.Close()` 会执行 `reconnectWg.Wait()` 等待当前正在执行回调的 `reconnectLoop` 自身，永久死锁。
  - `OnClose` 在发出 `sessionClosed` 前调用用户回调；回调内 `rc.Close()` 也可能与 `stop() -> current.Close()` 形成等待环。
  - `ClientConnect.Close` 在 closeDone/回调顺序上也存在可重入风险。
- **建议**：
  - 用户回调异步派发（独立通知 goroutine/队列），或提供明确 reentrant-safe 的 `Close`（检测当前 goroutine/非阻塞 stop）。
  - 先发出内部关闭完成信号/更新状态，再调用用户 `OnClose`；不要把等待逻辑放在回调同协程内。

### 1.5 RES_CONNECT/会话/空间/ID 恢复未实现，也无旧连接接管

- **证据**：`connect/reconnect.go:127-190`、`message.go:17`、`client.go:1181-1187`、`connect/client.go:752-760`、`server.go:250-264`
- **问题**：
  - `ReconnectClient` 从不发送 `RES_CONNECT`，也不暴露 `OnReConnect`；服务端收到 RES_CONNECT 只调用回调，不恢复 ID/认证/空间。
  - 服务端每次升级重新生成客户端 ID/UUID；connect 的 `ClientConfig.ID` 只是本地值，不保证与服务端 ID 一致。
  - 重连后原空间、客户端数据、订阅（部分已恢复）、会话状态不恢复；旧连接未被及时接管，可能新旧两条连接同时在线/重复收到广播。
- **建议**：
  - 服务端按稳定 session key/token 查找并接管旧连接（关闭旧连接或原子替换），回发 RES_CONNECT 认证/会话恢复结果。
  - 客户端在确认前保持 Reconnecting 状态；暴露服务端分配的客户端 ID；明确哪些状态自动恢复、哪些需业务层处理。
  - 若暂不支持会话恢复，README/API 必须明确禁止依赖 `ClientConfig.ID`/空间跨重连稳定。

### 1.6 重连期间 On/Off 事件快照竞态

- **证据**：`connect/reconnect.go:151-176,398-432`
- **问题**：
  - `connectSession` 在锁内复制事件表后解锁，随后再逐个绑定到新连接。若在此期间 `On` 写入新事件，只会绑定旧 `current`，新连接使用旧快照，事件在新连接上丢失；`Off` 删除后新连接仍绑定旧快照，事件残留。
  - `On`/`Off` 在重连窗口仍可能作用于已关闭旧连接。
- **建议**：
  - 事件表在“安装新连接”的同一临界区（或版本校验）下原子提交；先替换 current 再同步最新事件，或使用逻辑事件代理转发到当前 session。
  - 保证 On/Off 对下一连接可见且不绑定到已关闭旧连接。

### 1.7 退避/抖动策略存在语义偏差，默认重连风暴风险

- **证据**：`connect/reconnect.go:41-48,85-98,268-288`
- **问题**：
  - `Jitter` 默认 0，大量客户端会在固定退避间隔同步重连；`MaxRetries <= 0` 默认无限重连，AuthData 静态重放，认证永久失败时形成重连/认证风暴。
  - 抖动算法先计算偏移再钳制回 `[Min,Max]`；当 `Min==Max` 时抖动完全无效，且首轮正向/负向偏移被边界截断，分布偏斜；使用全局 `math/rand` 难以注入确定性源。
  - 每次重连新建 `ClientConnect`，启动 watch/read/heartbeat 协程，重绑事件；缺少最小重连间隔/并发重连上限/失败计数与日志。
- **建议**：
  - 默认启用 full jitter（建议 0.2~0.5），默认合理 MaxRetries 或最长重连窗口；认证失败停止重放/要求 AuthProvider 刷新凭据。
  - 使用注入的随机源；仅在稳定会话后重置退避；增加重连并发限制、指标与失败日志。

---

## 2. P0：核心生命周期与并发问题

### 2.1 未认证超时可能被 IdleTimeout/畸形帧续期，认证超时不一致

- **证据**：`client.go:1083-1085,1096-1101,1114-1118`、`server.go:524,549-554`
- **问题**：
  - Upgrade 设置的认证读截止时间在任意一次成功读取后被 `reciveData` 按 `IdleTimeout` 覆盖；未认证客户端发送畸形帧（解析失败后跳过认证检查）即可周期续期，长期占用未认证连接。
  - `AUTH` 回调返回 nil 但未 `SetAuth(true)` 时也会刷新为 IdleTimeout；`CheckHeartbeat` 的未认证超时使用 `HeartbeatTimeSeconds` 而不是 `AuthTimeoutSeconds`。
- **建议**：
  - 未认证阶段保留独立绝对认证截止时间，禁止被 IdleTimeout 或任何成功读取刷新；只有认证成功（且 `IsAuth` 为 true）后切换到空闲超时。
  - 畸形帧/AUTH 失败计入错误并断开；`OnAuth` 成功后框架强制校验/设置 `IsAuth`；CheckHeartbeat 使用 `AuthTimeoutSeconds`。

### 2.2 Stop 在 ctx 取消时可能误报成功并跳过关闭客户端

- **证据**：`server.go:640-682,737-755,800-807`
- **问题**：
  - `closeClients` 的 feeder 在 `jobs <- client` 与 `<-ctx.Done()` 同时就绪时随机选择；ctx 取消后 feeder 可能关闭 jobs，外层 select 又可能选择 `done` 分支返回 nil，导致 Stop 在客户端未全部关闭时当作成功，随后 `Task.Release()`/`clearSpaces()`。
  - 超时后已启动的 worker 仍在 `client.Close()`/`OnClosed` 中运行，Stop 已经清理共享资源；多次重试会累积 worker。
  - `waitGroup` 等待 goroutine 可能在 Stop 返回后继续泄漏到回调结束。
- **建议**：
  - Stop 成功必须与实际客户端关闭数量/状态绑定；ctx 取消后显式记录未完成工作并返回 ctx 错误，不得清空资源。
  - Server 跟踪所有关闭 worker/OnClosed 完成（独立 WaitGroup/阶段状态）；Close 完成信号应与“连接关闭”和“回调完成”分阶段。
  - 将 OnConnect/Upgrade 生命周期纳入 Stop 的等待范围（见 2.4）。

### 2.3 Client.Close 并发等待/完成信号语义不完整

- **证据**：`client.go:769-779,907-914,969-976`
- **问题**：
  - 第二个并发 `Close()` 看到 CLOSEING 后最多等待 1 秒，超时直接返回 nil；此时连接可能仍在 CLOSEING，首个清理尚未完成。
  - 首个流程在调用 `Server.OnClosed` 之前发出 `closeDone`，并发等待者在 OnClosed 尚未执行时返回；调用方可能提前释放依赖。
- **建议**：
  - 明确 Close 完成边界（是否包含 OnClosed）；若包含则 `closeDone` 移到回调之后。
  - 等待超时应返回超时/未完成错误（或提供 context 版本），不能静默返回 nil。

### 2.4 Upgrade/OnConnect 不在 Stop 跟踪范围内

- **证据**：`server.go:181-306,424-431,737-754`
- **问题**：
  - Upgrade 完成后连接已被 hijack，net/http Shutdown 不等待该处理器；OnConnect 在注册前同步执行，连接尚未进入 `clients` 快照，读取协程 wg.Add 也只在注册时发生。OnConnect 阻塞较久时 Stop 可完成 Shutdown/wg/Task 释放/Spaces 清理，随后 OnConnect 返回造成停止后副作用。
- **建议**：
  - Upgrade/OnConnect 进入 Server 的独立 wg/在途计数，Stop 等待其收敛；或先预留连接配额/注册占位。
  - OnConnect 提供超时 context/并发限制，避免无界外部调用。

### 2.5 写排空 deadline/强制关闭与 Close 错误处理不一致

- **证据**：`client.go:561-571,576-592,852-869,944-956`
- **问题**：
  - closedCh 关闭后 writeLoop 的 select 仍可能反复走 `sendCh`，writeMessage 使用完整 writeTimeout，不受 drainDeadline 约束；只有 drainSendQueue 使用总截止时间。
  - `waitWriterDrain` 超时强关 conn 后，closeInternal 再次 `conn.Close()` 可能返回“use of closed network connection”，把正常排空超时当作 Close 错误上报；超时后不等待 writerDone，Close 可能在 writer 收尾时返回。
- **建议**：
  - 从 Close 开始所有写路径统一使用 drainDeadline；记录“已由排空超时强制关闭”状态，避免二次关闭错误误报。
  - 强制关闭后等待 writerDone（或将其纳入关闭完成条件）。

### 2.6 用户回调在锁内执行，OnError panic 隔离不完整

- **证据**：`client.go:481-496,620-631,1060-1068,726-731,1114-1118`、`server.go:357-366`
- **问题**：
  - `enqueue` fallback 持 `SendMutex` 写错误时调用 `reportError`；`writeMessageWithDeadline` 持锁期间调用 `reportError`/`triggerAsyncClose`；回调重入 `Send` 可自死锁，慢回调阻塞所有写。
  - `reportError` 直接调用用户 OnError，无 recover；read/heartbeat/Close 的 recover 路径再次调用 reportError，OnError panic 可击穿 goroutine 导致进程崩溃。
- **建议**：
  - 持锁时只完成底层 I/O 并保存错误，释放锁后再上报/关闭。
  - 统一 `safeInvoke` 包装所有用户回调/recover 分支；Server.OnError 也隔离 panic。

---

## 3. P1：空间与领域模型问题

### 3.1 Client.Spaces / Space.Clients 双数据源仍存在，非单一事务

- **证据**：`space.go:98-205,460-486`、`client.go:406-421`
- **问题**：
  - `joinOnly` 仅写空间侧，后续 `Join` 可能因空间侧已存在而返回 “space already joined”，客户端侧永远缺失；`DeleteClient` 先取指针再分步加锁，并发重加入时旧删除可能误删新成员。
- **建议**：
  - 引入正式 SpaceManager/Registry 作为唯一成员写入口；删除 `joinOnly` 或纳入同一事务；删除带成员版本/令牌校验。

### 3.2 FatherSpace 锁域不一致、退出语义错误、无级联规则

- **证据**：`client.go:414-417`、`space.go:74-84`、`server.go:1079-1084`
- **问题**：
  - `exitSpaceLocked` 无锁读取 `space.FatherSpace`，与 `clearFatherIf` 写存在数据竞争；退出子空间无条件把客户端从父空间删除，破坏独立父空间成员语义。
  - 删除父空间只清理当前 Server 注册表内的子空间；跨 Server/未注册子空间悬挂；没有明确级联删除/保留规则。
- **建议**：将 FatherSpace 纳入 SpaceManager 锁域并私有化；明确 JOIN/EXIT/DELETE 的父子语义与级联选项；删除时在同一临界区清理所有可达子引用。

### 3.3 DeleteSpace 非原子，和 Join/Stop 存在 TOCTOU

- **证据**：`server.go:1054-1104`
- **问题**：
  - `markDeleted`、逐客户端清理在 ServerMutex 之外，最后才加锁；并发 Join/Exit/Stop 可插入新成员、产生陈旧删除、与 clearSpaces 交错。
- **建议**：整个 DeleteSpace 在统一 ServerMutex/管理器事务中完成；成员删除带版本校验；Stop 与空间管理共用生命周期状态机。

### 3.4 SpaceAuth 只在加入时校验，未认证/权限撤销问题

- **证据**：`space.go:108-131,87-93,248-431`、`client.go:118-122`
- **问题**：
  - Join 不要求客户端已认证；`SpaceAuth==nil` 时未认证连接可直接加入；权限撤销后成员仍可收发广播/单播；SpaceAuth 字段导出且无锁。
  - SpaceAuth callback panic 无隔离。
- **建议**：默认要求已认证或显式开放；发送/广播前可配置授权复核/策略；SpaceAuth 私有化并加锁，回调无锁且 recover。

### 3.5 Space 生命周期与注册表/Stop 脱节，Name 可变

- **证据**：`server.go:1029-1087`、`space.go:14,248-431`
- **问题**：
  - `Server.JoinSpace` 未拒绝已 deleted 空间；Stop 只 Del map，不 markDeleted；外部保留 Space 引用仍可 Join/Send；Name 导出可变，直接改会造成 Server/Client 索引与删除名称不一致；无 Rename API/唯一性/父子归属校验。
- **建议**：Space 持有所属管理器/Server 与生命周期状态；Join/Delete/Stop 统一 markDeleted；Name 只读化并提供事务性 Rename；创建/注册校验唯一性与父子同域。

### 3.6 广播/单播/慢消费者语义不一致

- **证据**：`space.go:248-431`、`client.go:465-527`
- **问题**：
  - 广播对关闭客户端静默跳过，单播返回错误；`SendAllBytes(nil)` 的错误数量取决于成员数；快照后退出/删除的客户端仍可能收到消息；慢客户端队列满只收集错误，不剔除/不计数；共享 payload 依赖隐式只读约定。
- **建议**：统一返回契约（前置参数校验、逐收件人聚合结果）；明确慢消费者处理策略（断开/丢弃/计数）；成员快照带版本；共享 payload 只读文档化或引用计数。

---

## 4. P1：协议、错误、配置与 API

### 4.1 消息类型重排破坏 wire 兼容性（SYS_MESSAGE 7→6）

- **证据**：`message.go:11-19`、`client.go:1188-1216`、`test/index.html:13-20`
- **问题**：移除 BL_MESSAGE 后 SYS_MESSAGE 重排为 6；旧客户端类型 6/7 会分别被误当 SYS_MESSAGE/自定义类型，无版本/兼容层；仓库 test/index.html 仍是旧值。
- **建议**：线上保持旧枚举值或提供 Legacy 解码/协议版本协商；更新 test/index.html 与迁移文档。

### 4.2 max_message_size 口径不一致，connect 无读上限

- **证据**：`server.go:231-234`、`message.go:34-49`、`connect/client.go:706-711`
- **问题**：服务端 `SetReadLimit` 限制整帧（含 4 字节头），解析器只限 payload；`MaxMessageSize=1..3` 无法容纳头；connect 客户端读取未设置 ReadLimit/NewClientMessageWithLimit。
- **建议**：统一按整帧或 payload（并明确 +4）并补边界测试；校验 MaxMessageSize>=4；connect 两侧都限制。

### 4.3 错误模型未真正统一，错误码数值碰撞

- **证据**：`error.go:22-47,118-210`、`client.go:1203-1215`、`space.go:433-440`
- **问题**：`WRITE_MESSAGE_ERROR`(EventError=9) 与 `CLIENT_ERROR_RED_MESSAGE`(ClientErrorType=9) 数值冲突；旧错误类型无 Unwrap/Is/As；大量公共 API 返回临时 errors.New；`Space.GetClient` 返回 `(nil,nil)`；未知二进制类型未配置 handler 时静默丢弃；业务回调错误统一归为 DATA_SCHEMA_ERROR。
- **建议**：错误类别独立编码空间/显式 Category 字段；统一 `errors.Is`；补齐资源/未知类型/业务错误语义。

### 4.4 配置零值语义、共享指针与废弃字段

- **证据**：`config.go:21-22,37-65,114-137`、`server.go:47-48,403,945`、`client.go:1040-1046`
- **问题**：`ApplyDefaults` 原地修改调用方配置、0 值与负数语义不一致（无法显式关闭限制）；`Server.Config` 导出指针运行期可被外部修改；`EnableTextCustom` 未实现仍出现在配置/README；`Task` 暴露 internal pool 类型，外部不可构造。
- **建议**：明确 0/-1 语义并支持显式关闭；NewServer 保存配置快照；废弃字段给迁移周期或移除；Task 接口化/移除。

### 4.5 空 payload/EventMessage/MessageID/BinaryRouter 契约

- **证据**：`message.go:59-64`、`event.go:4-8`、`client.go:1188-1245`、`router.go:12-52`
- **问题**：接收允许 4 字节空帧，发送构造器拒绝空 payload；heartbeat 被迫发 `{20}` 魔法字节；EventMessage data base64 契约不清晰；MessageID 未传入回调；BinaryRouter.Events 导出 map+私有锁，外部直接改可并发 panic，且未接入 Server 分发。
- **建议**：区分控制帧允许空 payload 与业务 JSON；去除魔法字节；明确 EventMessage data 编码；暴露或删除 MessageID；Events 私有化并提供受控 API/key 类型统一；路由器接入或明确定位。

### 4.6 TLS/Transport 语义缺失

- **证据**：`server.go:238,864-873`、`transport.go:24-84`
- **问题**：仅 net.Listen 明文，Endpoint 硬编码 ws://；ReplyHeader 写入不生效；SetOperation 未在服务端调用，Transport 只注入握手请求上下文；反代 TLS/wss 场景没有 scheme/Proto 支持。
- **建议**：增加 TLS/wss 配置或明确反代契约并支持 X-Forwarded-Proto；完整实现 Transport 或删除；统一 Endpoint 语义。

---

## 5. P1：安全、资源与背压

### 5.1 无 TLS/wss，TrustProxy 无条件信任 XFF

- **证据**：`server.go:156-161,238,267-279,864-873`、`config.go:25`
- **问题**：认证 token 明文传输；TrustProxy 开启后任意客户端可伪造 X-Forwarded-For 最左元素，绕过 IP 限流/白名单/审计。
- **建议**：TLS 配置或强制反代 TLS；可信代理 CIDR + 从右向左解析、netip 校验，保留真实对端。

### 5.2 已认证连接默认无空闲超时，半开连接耗尽配额

- **证据**：`config.go:37-65`、`client.go:1158-1164`、`server.go:434-440,923-924`
- **问题**：IdleTimeout 默认 0、认证后清读截止；EnableHeartbeat 默认 false，半开连接永久残留；重连叠加幽灵连接，最终占满 MaxConnections。
- **建议**：安全默认 IdleTimeout（如 60s）并对已认证连接设置读截止；服务端周期 Ping/Pong 探测；心跳清理不能完全依赖可选开关。

### 5.3 连接配额非原子，OnConnect 未计入/无限流

- **证据**：`server.go:204-208,282-327`、`config.go:12-33`
- **问题**：升级前 `clients.Len()` 无锁预检，OnConnect 在注册/占配额前执行且无超时；并发握手可绕过 MaxConnections，慢 OnConnect 可耗尽 goroutine/fd；无每 IP/速率限制。
- **建议**：原子预留配额槽位；OnConnect 带超时/有界并发；增加每 IP/认证尝试速率限制。

### 5.4 慢消费者/全局内存预算缺失

- **证据**：`client.go:425-441,497-516,567`、`space.go:262-280`
- **问题**：默认每连接 64MB，MaxConnections × MaxQueuedBytes 可达数百 GB；队列满只返回错误，不断开/不隔离慢消费者；入队先复制再预留配额；正在写出的帧不计入预算。
- **建议**：全局/空间级排队预算，先预留再复制，写中帧计数；连续满队策略明确并指标化。

### 5.5 重连风暴/静态认证/事件 JSON 限制/日志泄露

- **证据**：`connect/reconnect.go:41-48,183-188,202-263`、`client.go:1188-1246`、`connect/client.go:102-105`
- **问题**：重连默认无抖动/无限次数，AuthData 静态重放，认证永久失败无限风暴；事件 JSON 无严格字段/深度/大小/事件白名单，connect 入站无上限；连接失败日志输出完整 URL/原始错误可能含 token。
- **建议**：默认抖动+最大窗口/重试；认证失败分类停止；严格事件解析/白名单；日志脱敏并补安全审计指标。

---

## 6. P1：connect 职责、依赖与日志

### 6.1 三种客户端入口职责不一致，ClientConnect 必须显式 Listen

- **证据**：`connect/client.go:81-94,611-664`、`example/connect/main.go:29-104`、`README.md:452-461`
- **问题**：`NewWebSocketClient` 不自动 Listen，示例/README 未说明或调用；`WebSocketClientServer`/`ReconnectClient` 内部代为 Listen，行为不一致；按示例使用独立客户端不会读取/心跳。
- **建议**：构造函数自动启动或提供明确 Start；统一入口生命周期；文档/示例同步。

### 6.2 WebSocketClientServer Stop 超时丢失跟踪，Start/Stop 语义模糊

- **证据**：`connect/clientServer.go:35-140`
- **问题**：Stop 在关闭前置 stopped 并清空 Clients；Close/waitContext 超时后 defer 清理，后续 Stop 直接 nil；closeClientWithContext goroutine 不可取消；Start 在 Stop 后可 reset stopped，契约不清。
- **建议**：全部客户端真正关闭后才清空/置 stopped；超时保留快照供重试；Start/Stop 明确状态机与错误。

### 6.3 导出 internal pool 类型，Dispatcher 目标未落地

- **证据**：`server.go:48,69,148-153,876-887`、`connect/client.go:30,82-94`、`connect/clientServer.go:20,176-180`
- **问题**：Server.Task/ClientConnect.Task/WebSocketClientServer.Task/构造函数均暴露 `internal/pkg/pool.Pool`，外部无法构造/注入；connect task 未使用也未释放；根包长连接不使用任务池，NewServer 仍无条件创建，Stop Release 不等待；Dispatcher 未实现。
- **建议**：抽象公开 Dispatcher 接口或移除 Task；明确释放/等待；文档标注。

### 6.4 核心包仍耦合 gin，Transport 不完整，日志未统一

- **证据**：`server.go:19,38,181,236-247,864-873`、`transport.go:25-84`、`connect/client.go:15,105,158,565`
- **问题**：Server 暴露 `Router *gin.Engine`/`Upgrade(*gin.Context)`；Transport 只注入握手请求上下文，ReplyHeader/Operation/SetOperation/TLS 不完整；connect 使用 Kratos 全局 log，无实例 logger，字段不统一。
- **建议**：拆 gin/HTTP 适配层；完整实现或删除 Transport；为 connect 注入 `*slog.Logger`。

### 6.5 internal/pkg 治理与依赖残留

- **证据**：`NOTICE:9-44`、`internal/pkg/pool/pool.go:1-7,206-254,360-366`、`go.mod:28`
- **问题**：NOTICE 仅本地快照/手工同步，未记录上游 tag/校验/本地补丁；pool 自建准入/重试/Release 不等任务；go.mod 仍有未使用的 grep crypto 间接依赖（请核实当前 go.mod 实际行）。
- **建议**：go mod tidy 清理未用依赖；NOTICE 记录上游版本/校验/补丁；简化 Pool 或 ReleaseTimeout 与 Stop 对齐。

---

## 7. P1：性能、扩展性与可观测性

### 7.1 广播 O(n) 串行、慢消费者隔离/计数不足

- **证据**：`space.go:208-357`、`client.go:465-517`
- **问题**：每次广播全量快照，在调用协程逐客户端 RLock/入队；SpaceMutex.RLock 阻塞成员增删；慢消费者静默丢帧；错误随失败数线性增长。
- **建议**：空间广播队列/分片 worker，快路径减少重复锁与分配；慢消费者策略/指标；聚合错误。

### 7.2 每连接资源配额过宽、关闭/停机成本线性放大

- **证据**：`client.go:17-23,104-139,465-507,852-869,917-942`、`server.go:618-683`
- **问题**：默认队列 64MB/256 条，无全局预算；MaxConnections 10000 最坏约 2 万 goroutine；Stop 16 并发逐连接 close 每连接最多 1s 排空，万连接可能数分钟；丢弃帧不可追踪。
- **建议**：下调默认队列/全局预算；Stop 全局时间预算+可配置并发；统计 drain 丢弃/耗时。

### 7.3 心跳 O(n) 扫描 + 串行关闭

- **证据**：`server.go:454-591`
- **问题**：每秒全表扫描、逐客户端锁；超时客户端串行 Close 可能等待写队列，单次心跳被拖长。
- **建议**：原子心跳时间/分片扫描；超时进异步关闭队列/有界 worker。

### 7.4 panic recover 不一致、丢栈；可观测性/基准缺失

- **证据**：`client.go:548-557,886-905,1060-1068`、`connect/reconnect.go:135-176`、`benchmark_test.go:10-67`
- **问题**：recover 丢栈、非 error panic 不上报、用户回调未统一隔离；无连接/队列/丢帧/写超时/重连/池指标、无 health；benchmark 仅 3 个解析微基准。
- **建议**：safeInvoke+栈日志；指标/health/trace 透传；补广播/队列/心跳/池/重连基准。

---

## 8. P2：测试、文档与工程治理

### 8.1 100% 覆盖依赖钩子/白盒状态，重连关键路径未真实验证

- **证据**：`space.go:244-245`、`connect/reconnect.go:68,193-199`、`connect/reconnect_test.go:340-460`、`coverage_client_test.go:81-150`
- **问题**：包级 `spaceJSONMarshal` 可变、私有 `sendAuthData` 仅测试注入；大量伪造 `RWMutex=nil`/非法状态/手建 client；ErrReconnectNotConnected、事件恢复等真实路径未验证；重连抖动测试 Min==Max 恒真，MaxRetries 非阻塞 default 掩码。
- **建议**：依赖注入替代全局钩子；关键路径用公开 API+真实 WS；重连补真实断网/认证拒绝/立即断开/回调 Close/并发 Send-Close 测试；抖动用 Min<Max 断言分布。

### 8.2 固定 sleep/flaky/固定等待与协程泄漏

- **证据**：`coverage_server_test.go:705-711,1065-1066,1337-1338`、`connect/coverage_test.go:817-829,957-967`、`connect/reconnect_test.go:288-301`
- **问题**：5~40ms sleep、1s drain 等待/900ms 阈值、无超时 channel、超时后后台 goroutine 仍在 wait；CI 高负载下不稳定。
- **建议**：注入 clock/ticker/writer timeout，channel/条件/带 deadline 轮询，t.Cleanup 清理。

### 8.3 README/设计文档与实现不一致，重连文件已提交

- **证据**：`README.md:240-241,255,259,402-420,515`、`docs/design/design_issues_report.md:4,208`、`docs/design/design_refactor_plan.md:262-282`
- **问题**：帧大小/空 payload 口径不清、API 文档遗漏 Send/SendAllSpaceBytes/SendAllSpaceText/SendClient/Space.Send/ReconnectClient.Wait/Current/IsConnected 等；示例 connect 未说明 Listen，example/basic 无 news 发送方但 README 称演示事件恢复；设计报告仍把自动重连列为待处理、审查快照旧 HEAD；reconnect.go/test/example/reconnect 仍已提交。
- **建议**：统一口径、补齐 API/重连默认值表；示例修正/补事件演示；更新设计文档进度；提交时纳入重连源文件/测试/示例/README。

### 8.4 CI 门禁/基准/fuzz/遗留测试不足

- **证据**：`.github/workflows/ci.yml:35-47`、`benchmark_test.go:16,29`、`test/bf_test.go:27-59`（**历史失效引用**：当前仓库及历史提交均无 `test/bf_test.go`，正文保留审查时原文不伪造；有效参考 `test/message_test.go:18-39` 与 `test/server_test.go`）、`test/message_test.go:18-39`
- **问题**：CI 覆盖率只打印不设阈值；fuzz 仅 root 两目标各 2s，未覆盖 connect/reconnect/文本；无 benchmark/泄漏检查；benchmark 依赖 coverage 测试常量 `covBinaryType`；test 中仍有 1MB/无断言/panic/fixture 未被引用。
- **建议**：覆盖率阈值/脚本、fuzz 扩展、benchmark/leak、清理 test 演示与常量依赖。

---

## 9. 建议修复顺序

1. **重连正确性**：current 断线清理/状态机、认证确认、attempt/稳定期、回调异步化、事件原子绑定、默认抖动/重试上限。
2. **核心生命周期**：Stop ctx/worker 跟踪、Upgrade/OnConnect 纳入等待、Close 完成边界、auth/idle deadline 修复、write drain deadline、回调无锁/panic 隔离。
3. **空间一致性**：引入 SpaceManager/单一写入口、FatherSpace 统一锁域、DeleteSpace 原子化、Space 生命周期与 Name 只读。
4. **协议/错误/配置**：保持 wire 兼容/版本化、统一 max message 口径、错误类别/哨兵、配置快照/零值语义、internal 类型下沉/Dispatcher。
5. **安全与资源**：TLS/wss、可信代理、默认空闲超时、原子连接配额、全局排队预算、慢消费者策略、重连认证失败分类、日志脱敏。
6. **测试/文档/CI**：去掉全局钩子/白盒依赖、真实断网/认证拒绝/并发重连测试、覆盖率阈值、fuzz/benchmark/leak、README/设计文档同步、纳入已提交重连文件。

---

## 10. 子代理覆盖范围

| 子代理 | 审查角度 | 主要发现 |
|--------|----------|----------|
| 1 | 自动重连 | current 过期、认证未确认、MaxRetries 重置/计数、回调 Close 死锁、事件快照、抖动/风暴 |
| 2 | 核心生命周期并发 | auth/idle 超时、Stop ctx 竞态、Close 等待、Upgrade 未跟踪、drain 不一致、回调锁/panic |
| 3 | 空间领域模型 | 双数据源、FatherSpace、DeleteSpace 原子性、SpaceAuth、生命周期/Name、广播语义 |
| 4 | 协议/错误/配置/API | SYS_MESSAGE 重排、max message 口径、错误码碰撞、配置零值/共享指针、空 payload/MessageID、BinaryRouter/TLS |
| 5 | 安全/资源/背压 | TLS/XFF、空闲超时、认证绕过、配额非原子、慢消费者、重连风暴/事件 JSON/日志 |
| 6 | connect/依赖/传输 | 入口 Listen 不一致、WebSocketClientServer Stop、internal Pool、gin/Transport、日志、NOTICE/go.mod |
| 7 | 性能/可观测性 | 广播 O(n)、资源配额、心跳扫描、重连成本、panic recover、指标/基准、Task 池 |
| 8 | 测试/文档/工程 | 100% 覆盖质量、flaky、README/设计文档不一致、已提交重连文件、CI/基准/fuzz |
