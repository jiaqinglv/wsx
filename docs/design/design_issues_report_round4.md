# 当前设计问题审查报告（第四轮）

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：本报告及第 10/11/13 节为 **2026-12-20 第四轮审查/修复历史时点记录（审查时 HEAD `96aa480`，历史基线）**，正文问题与行号保持历史原样。截至 2026-12-24，后续 B1–B23 已收尾：重连/connect 生命周期与真实 Ping-Pong/`NoAuth`/终态通知、SpaceManager 单一数据源（V2-1）、字段/锁私有化与 live Map 收紧（V2-2/V2-3/V2-4）、协议 v2/Codec/Legacy 与 V2-5 默认 `auto`/V2-6 默认 `strict`/V2-7 默认 reject、TLS 热更新 opt-in + mTLS/SNI、gin/Kratos 根包类型与依赖移除（V2-10）、旧 Pool API/运行期 `SetTask` 移除（V2-12）、多代任务池租约（B17a）、回调控制（B17b）、日志采样/限流/traceparent/Prometheus（含 Histogram）、Pool 锁采样、owner 抽取与 `ServerMutex` 拆锁（B16）、`NOTICE` 定稿均已完成；lockgraph 当时基线 76 节点 / 41 边 / 143 未解析（2026-12-31 当时 100 节点 / 56 边 / 157 未解析为历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）。**仍保持范围外**：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单；**发布流程项**：生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)）。

- 日期：2026-12-20
- 审查快照：`HEAD = 96aa480`，并包含工作树中尚已提交的第三轮修复（connect 显式生命周期、根包并发/错误模型/代理严格化、pool sync.Cond、文档/CI/示例同步等）
- 审查方式：8 个专项只读子代理并行审查（connect/重连、根包生命周期并发、空间/Map、协议/错误/配置/API、安全/资源/背压、pool/测试/CI/文档、性能/可观测性、跨模块集成一致性）；本轮只做审查与记录，未修改业务代码
- 说明：行号基于审查时工作树；`docs/design/design_issues_report_round3.md` 作为对照，已修复项不重复展开，重点记录当前仍存在及本轮修复引入的新问题
- 最新状态（2026-12-24 更新）：本报告及第 10/11/13 节为 2026-12-20 修复历史时点记录（历史基线 `96aa480`）；2026-12-22 时点已实施心跳 opt-in 索引、共享帧 opt-in 单次计费、空间异步广播/7b 认证执行器、Connect Phase 2、Stop 阶段 1/2 异步通知与自适应并发、Map/Pool opt-in 分片、最小 Health API、状态归属切片（ReportQueue/Outbox/LocalBudget 等）、HTTP `UpgradeHTTP/ServeHTTP` 与认证读截止时钟边界修正。**截至 2026-12-24，B16–B23 已全部收尾**：SpaceManager 单一数据源（V2-1）、字段/锁私有化与 live Map 收紧（V2-2/V2-3/V2-4）、协议 v2/Codec/Legacy 与 V2-5 默认 `auto`/V2-6 默认 `strict`/V2-7 默认 reject、V2-8 RemoteAddr/Endpoint、TLS 热更新 opt-in + mTLS/SNI、gin/Kratos 根包移除（V2-10）、旧 Pool API/`SetTask` 移除（V2-12）、多代任务池租约（B17a）、回调控制（B17b）、日志采样/限流/traceparent/Prometheus（含 Histogram）、Pool 锁采样、owner 抽取与 `ServerMutex` 拆锁（B16）、`NOTICE` 定稿与测试治理（B23）均已完成；当前待办/发布流程项（不限于范围外四项：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff；范围外四项为服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单），见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)、[`unfrozen_plans_replan.md`](unfrozen_plans_replan.md) 与 [`remaining_plans_status.md`](../performance/remaining_plans_status.md)。

## 0. 结论概览

第三轮大量修复已落地（connect 显式 Start/Listen、用户回调 panic 隔离、Stop/Close 重入检测、慢消费者阈值、pool 重试/通知改造、错误模型、XFF/XFP 严格默认、事件解析统一、文档/CI 加固等），但本轮仍发现若干需要优先处理的严重问题：

1. **connect 关闭链路仍有 P0 死锁/竞态**：外部调用 `ClientConnect.Close()` 触发用户 `OnClose`，回调内调用 `WebSocketClientServer.Stop(context.Background())` 会自等待当前客户端的 `closeDone` 永久阻塞；`Start` 与 `Close`、`ReconnectClient.Start` 并发、远端关闭与 `ReconnectClient.stop` 存在竞态/语义缺口；通知回调可能丢失或泄漏 goroutine。
2. **慢消费者丢弃路径可造成 goroutine/日志风暴（P0）**：默认不隔离慢消费者，每条丢弃消息都 `go c.reportError(QUEUE_FULL_ERROR, ...)`，默认 `OnError` 为日志回调，高频率广播给慢客户端可致 goroutine 无界增长与日志刷屏。
3. **用户回调阻塞仍可使 Stop 无法收敛（P1）**：`OnClosed`/`OnError`/`OnAuth`/`OnHandshake`/入站消息回调无超时/隔离；阻塞回调可卡住 `closeDone`、`reportMu`、心跳 goroutine 与 `Stop` 重试；OnConnect 超时后的残留协程仍占用并发信号量槽位，64 个后服务永久拒绝新连接。
4. **基础契约仍有多处不一致**：`NoAuth`/空认证客户端无法与根包默认服务端互通；connect 未安装真实 Ping/Pong 控制帧处理器；`Server.Stop` 首轮超时后立即重试会跳过已在途关闭 worker 并提前失败；`notifyInProgress` 全局 bool 误判并发 Close；`Space.Join` 无锁读 `Space.Name` 与 `Rename` 数据竞争；`WSConfig.Validate` 的 `trusted_proxies` 错误不满足 `errors.Is(ErrConfigInvalid)`；`ServerOption` 重算配置快照不完整。
5. **pool/测试/性能遗留**：`Nonblocking` 在准入后底层过载路径失效且默认无限重试可能永久阻塞；`sync.Cond` 全量 Broadcast 惊群；`TestPoolRunCancelWhileBlocked` 依赖 ants 1s 空闲回收，`-race` 下可失败；`FuzzResolveRemoteAddr` 断言自相矛盾会随机失败并污染 `testdata`；`BenchmarkNewClientMessageWithLimit` 传入错误 limit 直接失败；心跳扫描、Stop 固定并发、广播 O(n) 锁/双重计费、`runtime.Stack` 每回调开销、Map 快照分配、空间全局锁清理等性能问题仍在（第五轮已部分优化，见第 13 节）。
6. **兼容/文档细节**：`ws.Map` 替代第三方 hashmap 导致公共字段类型变更且缺少原集合方法说明；`connect/safe.go` 遗留死代码与测试；错误类型/哨兵不统一导致分类随入口变化；旧错误 `As(*ws.Error)` 的 Code 与通用错误码碰撞；`README`/设计文档/`test/index.html` 仍有若干不一致（OnConnect 并发错误描述、test/index.html 重连竞态与 Origin 校验、SYS_MESSAGE payload 测试、静态 AuthData 示例等）。

---

## 1. P0：严重正确性/死锁/资源耗尽问题

### 1.1 `WebSocketClientServer.Stop` 在外部 `ClientConnect.Close()` 的 `OnClose` 回调内调用会自等待死锁

- **证据**：`connect/clientServer.go:120-175,193-219,221-228`、`connect/client.go:835-850`
- **问题/场景**：
  - 用户对 `NewClientConnect` 返回客户端设置 `OnClose = func(...){ return server.Stop(ctx) }`，随后从外部调用 `client.Close()`。外部 `Close` 在 `finishClose` 中先执行用户 `OnClose`，此时客户端尚未被 hook 从 `server.Clients` 移除，且 `server.closeWorkerGID` 为 0（关闭 owner 不是 `Stop` 启动的 worker）。
  - `OnClose` 内调用 `server.Stop(context.Background())`：`Stop` 快照仍含当前客户端，`closeClientWithContext` 发现其已 `CLOSEING` 等待 `closeDone`；`closeDone` 要等用户 `OnClose` 返回才关闭，永久死锁。
- **建议**：在 Stop/客户端关闭路径登记“当前正在执行关闭回调”的 goroutine/客户端标识（检查 `client.closingGID == current`），识别重入立即返回明确错误或跳过自等待；补充“外部 Close 的 OnClose 内调用 Stop(Background)”回归测试。

### 1.2 慢消费者默认不隔离，且每条丢弃消息启动一个 goroutine 上报错误（goroutine/日志风暴）

- **证据**：`client.go:630-660`（`recordDroppedWithError` → `reportQueueDropError` 中 `go c.reportError(...)`）、`config.go:57-58`（`SlowConsumerMaxDrops` 默认 0）、`space.go` 广播逐成员调用、`client.go:173-180` 默认 `OnError` 日志
- **问题/场景**：
  - 默认 `slow_consumer_max_drops=0` 不隔离慢消费者；队列满/字节超限每丢弃一条消息即启动新 goroutine 上报 `QUEUE_FULL_ERROR`，默认 `OnError` 写 Error 日志；这些 goroutine 还会排队在 `reportStateMu`/`reportMu` 上。
  - 单个慢客户端在高速广播下即可导致无界 goroutine 堆积、内存增长和日志刷屏；达到阈值后后续丢弃仍会逐条启动 goroutine（`consecutive == limit` 仅触发一次关闭，后续丢弃仍走普通上报）。
- **建议**：丢弃错误上报改为按连接限频/合并/单 worker 批量聚合（禁止每消息 `go`），暴露丢弃速率/总量指标；默认提供更保守的慢消费者策略或至少默认限频告警；修复阈值判断为 `>=` 并使用 once/CAS 防止重复触发与动态下调阈值失效。

---

## 2. P1：connect / 重连与客户端

### 2.1 远端关闭与 `ReconnectClient.stop` 竞态导致用户 `SetOnClose` 丢失

- **证据**：`connect/reconnect.go:291-315,749-791,526-564`
- **问题**：会话 `OnClose` 代理在锁内清空 `current` 并标记 `closeNotified=true`，解锁后准备入队回调时，另一 goroutine 调用 `Close()`；`stop` 看到 `current==nil` 不再派发，而代理入队又因 `stoppedAtomic`/`notifyClosed` 被丢弃，用户永远收不到 `OnClose`。
- **建议**：在锁内原子完成“决定派发并登记待派发回调”，stop 与代理共用关闭通知状态机；补并发远端关闭/Close 压测，断言每会话恰好一次 OnClose。

### 2.2 `ReconnectClient.Start` 并发调用与失败状态语义缺口

- **证据**：`connect/reconnect.go:230-267`、`README.md:675-676`
- **问题**：
  - `started=true` 在 `connectSession()` 之前设置；并发第二次 `Start()` 直接返回 nil，而首个调用可能仍在拨号或随后失败；调用方误以为启动成功。文档称幂等并返回首次建连错误，与实际不符。
  - 首次建连失败调用 `stop()` 后客户端永久 stopped/`Done` 关闭，无法再次 `Start`；瞬时网络失败后服务恢复也无法重试，README 未明确该生命周期限制。
- **建议**：增加 starting/started 状态机与 `startDone/startErr`，并发 Start 等待首个结果并返回相同错误；区分不可重试认证错误与瞬时网络错误（瞬时错误可进入重连循环或允许再次 Start），或明确文档化“失败后必须重建实例”并测试。

### 2.3 `ClientConnect.Start` 与 `Close` 非原子，Stop 可提前认为监听已退出

- **证据**：`connect/client.go:319-348,359-372,747-771,998-1020`、`connect/clientServer.go:212-215`
- **问题**：`Start` 在 `RWMutex` 下读取状态后释放锁再执行 `listenOnce.Do(startListeners)`；期间另一 goroutine `Close()` 完成关闭后，`Start` 仍会启动监听协程并返回 nil。`startListeners` 在 `listenDone` 初始化前，`waitContext` 观察到 `listenDone==nil` 直接返回 nil，`Stop` 可能移除客户端后监听协程才启动；`wg.Add(3)` 与并发 `wait()` 也存在边界风险。
- **建议**：引入显式生命周期状态机，将“校验未关闭/ctx → 记录 listenDone/启动 → 协程启动”放在同一锁域；`Close` 后禁止启动，`waitContext` 区分“从未启动/正在启动/启动完成”；补并发 Start/Close 与 Stop 等待测试。

### 2.4 `WebSocketClientServer.Stop` 超时关闭 goroutine 泄漏、Background ctx 无单客户端超时与 `stopErr` 固化

- **证据**：`connect/clientServer.go:96-109,147-171,195-203`、`connect/client.go:775-795,872-897`
- **问题**：
  - `Stop(ctx)` 超时后 owner 关闭 goroutine 仍阻塞在用户 `OnClose`/`conn.Close` 中无法回收；`Stop(context.Background())` 对单客户端关闭无默认上限（与 `CloseContext` 默认 1s 不一致）。
  - 最后一个客户端已关闭但循环顶部恰逢 ctx 到期时，`closeTrackedClients` 返回 ctx 错误；`Stop` 仍把 `stopErr=ctx.Err()` 与 `stopped=true` 固化，后续用 Background 重试也永久返回旧错误；多次重试错误不跨调用聚合。
- **建议**：为单客户端关闭/Stop 增加默认或可配置上限、超时后记录未完成项并允许重试收敛；`remaining==false` 时优先以关闭成功为准，不固化 ctx 错误；跨重试聚合客户端关闭错误；补阻塞回调+超时重试测试。

### 2.5 `ReconnectClient` ctx 取消与 `OnReconnectFailed`/`OnReconnect` 入队仍存在 TOCTOU

- **证据**：`connect/reconnect.go:725-744,512-523,534-536`
- **问题**：`failReconnect`/`fireOnReconnect` 先检查 `stoppedOrDone()` 再调用 `enqueueCallback`；ctx 在中间取消时 `stoppedAtomic` 仍 false，回调成功入队并在 stop drain 时执行，违背“主动 Close/ctx 取消不触发”语义。
- **建议**：把“检查停止/ctx + 入队回调”放入同一同步域（notifyMu 内复查 ctx/closed），或 ctx 取消时先执行与 stop 一致的原子状态切换；补确定性取消窗口测试。

### 2.6 认证/Ping-Pong/NoAuth/空闲语义残留

- **证据**：`connect/client.go:247,1137-1158,1188`、`client.go:214-270`、`README.md:341,763`；`connect/client.go:310-312,655-668`；`connect/reconnect.go:278-279,344-350`；`connect/clientServer.go:375-379`；`connect/client.go:89-91`、`README.md:79,596-597,769`
- **问题**：
  - connect 未安装 `SetPingHandler`/`SetPongHandler`；真实连接中 gorilla `ReadMessage` 内部消费控制帧，`OnPing`/`OnPong` 不触发且 `HeartbeatTime` 不更新，`handleMessage` 中 Ping/Pong 分支仅白盒测试可达，与 README/根包行为不一致。
  - `SendAuthData(nil/空)` 在已关闭客户端上返回 nil 并把 `IsAuth` 置 true；`NoAuth=true` 与 `AuthData/AuthProvider` 同时配置时仍会发送 AUTH（Reconnect/NewClientConnect 均未阻止），优先级不清。
  - `connect` 的 `NoAuth`/空认证客户端连接根包默认 Server 时，服务端只有收到 AUTH 帧才认证；`default_accept_auth` 仅默认接受 AUTH 帧，不会接受未发送 AUTH 的连接；客户端发出 HEARTBEAT 即被服务端关闭，文档易误导。
- **建议**：为 connect 安装真实 Ping/Pong handler 并更新心跳/触发回调（补真实控制帧集成测试）；`SendAuthData` 空数据分支先校验状态；明确 `NoAuth` 优先级并统一 Reconnect/NewClientConnect；在服务端增加无认证连接显式契约或文档明确根包服务端配合方式（如 OnConnect SetAuth/专用选项）并补端到端测试。

### 2.7 重连错误分类、OnError 重入/脱敏、通知队列与遗留解析副本

- **证据**：`connect/client.go:430-449`、`connect/reconnect.go:996-1017,329-342`、`connect/client.go:1044,283-285`；`connect/reconnect.go:146-153,526-564,619-634,793-801`；`connect/reconnect.go:317-328,300-315`；`connect/client.go:1106-1115,1088-1104,1120-1136`；`connect/safe.go:142-198`、`connect/lifecycle_round3_test.go:438-514`
- **问题**：
  - `reportError` 重入保护为客户端级全局 CAS，不同 goroutine 并发错误被当作重入丢弃且无计数；重入日志/用户 `OnError` 透传路径未统一脱敏（Reconnect 有 handler 时直接给原始 error）。
  - 通知队列满时丢最旧且 `notifyDropped` 私有无日志/访问器，可能静默丢弃 `OnClose`/`OnReconnectFailed` 终态回调；`Close()` 不等待通知协程，阻塞回调永久泄漏 notifyLoop。
  - `lastErr` 成功建连后未清空，耗尽时可能把旧拨号错误当最终原因；Reconnect 代理 `OnBinaryMessage`/事件 panic 被归类 `CALLBACK_ERROR` 而非 `RECOVER_ERROR`，与直接路径不一致。
  - `connect/safe.go` 本地严格解析/白名单函数已无生产调用（生产路径已用 `ws.ParseEventMessage`/`ws.EventNameAllowed`），仅被测试调用维持覆盖率；本地 `eventNameAllowed` 不 TrimSpace 与根包规则有差异；`ClientConfig.EventNameWhitelist` 无根包同等 trim/空白校验，`ReconnectConfig.Client.EventNameWhitelist` 未深拷贝。
- **建议**：重入保护改为按 goroutine、并发错误串行不丢并计数；统一脱敏边界；终态回调走不可丢弃通道并暴露丢弃指标/Close 等待选项；成功建连清空 `lastErr`；统一 panic 分类；删除 `connect/safe.go` 死代码并更新测试；规范化/深拷贝白名单；修正心跳写失败事件分类（当前误报 `WS_READ_MESSAGE_ERROR`）。

### 2.8 `ReconnectClient` 其他边界

- **证据**：`connect/reconnect.go:639-691`（`Multiplier`/`Jitter` 为 NaN 时退避循环不 break、O(attempt) 放大）；`connect/reconnect.go:283,793-800`（dial 仅依赖 HandshakeTimeout 默认 45s，父 ctx 取消不能中断 HTTP/TLS 握手，`Close` 等 reconnectWg 可能卡 45s/无限）；`connect/reconnect.go:386-405,793-800`（`AuthProvider` 内调用 `Close()` 自等待 reconnectLoop）
- **建议**：规范化配置拒绝 NaN/Inf；为拨号/握手/认证提供明确可取消超时并让 ctx 取消主动关闭底层连接；`ReconnectClient.Close` 支持超时/ctx 或限制等待；`AuthProvider` 中调用 Close 检测自重入或异步化；补 goroutine 泄漏测试。

---

## 3. P1：根包生命周期、并发与资源

### 3.1 用户回调阻塞导致 Stop 永久停滞/重试无法收敛

- **证据**：`client.go:1291-1296,1311-1320,364-373`、`server.go:1039-1049,1105-1213,1329-1427`
- **问题**：`OnClosed`/`OnError` 同步执行且无超时；阻塞回调使 `client.Close()` 无法到达 `signalCloseDone()`，Stop 的 close worker 阻塞、`closingClients` 标记不释放；首次 Stop 超时后状态 `serverStateStopping`、`stopRunning=false`，重试再次等待同一 worker，永久失败。`reportMu` 跨用户 OnError 回调，也会阻塞 Close 路径。心跳 goroutine 同步 `CheckHeartbeat`→`client.Close()` 同理。
- **建议**：用户关闭/错误通知移入有界 worker 或带超时隔离；Stop 超时后能释放/隔离阻塞 worker 记账使重试可收敛；避免 `reportMu` 跨越 Close/Stop 依赖链；补阻塞 OnClosed+Stop 重试/心跳回归测试。

### 3.2 `notifyInProgress` 全局 bool 误判并发 Close

- **证据**：`client.go:102,1226-1232,1291-1296,1077-1082`
- **问题**：`notifyInProgress` 只表示“有 OnClosed 正在执行”，未记录 goroutine；任何其他 goroutine 在 OnClosed 执行期间调用 `c.Close()` 都会被返回 `ErrCloseInProgress`，而非按契约等待关闭完成。
- **建议**：记录执行 OnClosed 的 goroutine ID（或复用 goroutine 跟踪），仅同 goroutine 重入返回 `ErrCloseInProgress`，其他调用等待 `closeDone`；补阻塞 OnClosed 期间并发 Close 应等待并返回结果的测试。

### 3.3 OnConnect 超时后仍占用并发槽位，长期阻塞回调耗尽服务

- **证据**：`server.go:532-573,575-593,127-129`
- **问题**：超时分支仅释放 `inFlight`，信号量 `<-sem` 要等回调真正返回才释放；忽略 ctx 永久阻塞的回调累计占满默认 64 个槽位后，所有新连接立即 `ErrOnConnectConcurrency` 且无恢复；`acquireOnConnectSlot` 在读取 `r.Context()` 前获取且缺少异常释放保护（nil request/panic 可能漏槽位）。
- **建议**：把获取槽位后的清理改为 defer 保护并先校验请求；暴露超时残留回调计数/指标；明确超时后槽位策略（独立池/上限/熔断文档）；补槽位耗尽与 nil request/panic 测试。

### 3.4 `Server.Stop(nil)` 在 `BaseContex` 已取消时永久停在 stopping

- **证据**：`server.go:1368-1376,1330-1366,1405-1427`
- **问题**：`Stop(ctx)` 在 `ctx==nil` 时回退到 `ws.BaseContex`；若启动上下文已被 cancel，stopAttempt 立即返回 `context.Canceled`，state 已置 `serverStateStopping` 且不恢复，连接/监听/任务池保持；重复 `Stop(nil)` 永久失败。
- **建议**：`Stop(nil)` 使用 `context.Background()`（或独立停服默认超时）而非可能已取消的启动 ctx；进入停服前检查 ctx，补 Start(ctx)+cancel+Stop(nil) 测试。

### 3.5 `Server.Stop` 首轮超时后立即重试跳过在途关闭 worker 并提前失败

- **证据**：`server.go:1125-1143,1163-1191,1195-1211,1368-1428`、`README.md:95,414`
- **问题**：首轮超时后客户端仍在 `closingClients` 中且 worker 在跑；立即重试 `Stop` 时新 worker 对已标记客户端直接 `continue`，`closeTracker` 无对应计数，随后校验看到 `Status != CLOSED` 立即返回 `stop: client ... not closed` 并跳过 Shutdown/waitGroup/releaseTask/clearSpaces，未实现“重复调用继续清理”。
- **建议**：已有在途关闭应纳入等待/聚合（等其 closeDone/worker 结束后再校验），仅在 worker 真正退出后移除标记；校验阶段区分“等待中”与“未关闭”错误；补首次超时+新 ctx 重试收敛测试。

### 3.6 OnAuth/OnHandshake/入站回调无超时与取消；OnConnect 耗时侵蚀认证预算

- **证据**：`client.go:1595-1616,1673-1706,1738-1745`、`server.go:668-671,714-726,1357-1359`、`config.go:127-132`
- **问题**：`OnAuth`、`OnHandshake`、`OnBinaryMessage`/`OnTextMessage`/`OnSystemMessage` 等同步执行无超时/取消；慢回调阻塞读/握手协程使 Stop 在无超时 ctx 下等待 `wg`/`inFlight`/`Shutdown` 无法收敛。`authDeadline` 在 OnConnect 之前固定，合法慢 OnConnect 耗尽默认 10s 认证窗口，认证完成后按新截止校验时被误拒。
- **建议**：认证截止在 OnConnect 成功返回后设置/刷新，或扣除 OnConnect 耗时；为 OnAuth/握手/入站回调提供受截止约束 ctx、可选超时/有界并发；补慢 OnConnect 后正常 AUTH 与阻塞 OnAuth+Stop 测试。

### 3.7 其他根包 P1/P2 细节

- **证据与问题**：
  - `server.go:1630-1640,1504-1532,165-190,856-867`：`ServerOption` 后重算配置快照不完整——任务池已按旧 `GoRoutineSize/BlockSize` 创建；option 中直接设置的 `MaxConcurrentOnConnect`/`TimeOut` 被快照覆盖；手工 `Start` 未同步派生字段（CheckOrigin/IdleTimeout/MaxConcurrent）；`start(ws)` panic 泄漏已创建 Task；`MaxConcurrentOnConnect` 字段实际保持 0 与 README“默认 64”表述不一致；`go_routine_size=-1` + `go_routine_block_size>0` 通过 Validate 但 ants PreAlloc 失败。
  - `client.go:1007-1024,1226-1233,1297-1317`：并发/后续 `Close` 不共享首个关闭聚合错误（第二个返回 nil）；`Server.Stop` 吞掉单客户端 Close/OnClosed 错误，与 connect Stop 聚合不一致（`server.go:1177-1189`、`round3_core_test.go:879-912` 固化）。
  - `client.go:1046-1092`：`finishCloseAfterPanicNotify` 中途 panic 会跳过注册表删除、预算释放与 OnClosed，但 closeDone 仍关闭；`coverage_100_test.go:1537-1541` 无清理断言。
  - `safe.go:156-168`：`flightTracker.wait` 在 `t.n==0` 时先于 ctx 检查返回 nil，与取消竞态时错误类型不稳定（`coverage_100_test.go:1489-1504` 依赖 sleep/select）。
  - `client.go:99,216-240,466-476,1626-1642`：`pongReplySent` 为客户端级共享原子，用户并发调用 `Pong` 可能让某次 Ping 跳过自动回复；业务 `PING` 分支未更新 `HeartbeatTime`（与 PONG/HEARTBEAT 不一致）。
  - `client.go:1483-1491,1519-1536,202-211`：异常断连 `CloseError{1006,unexpected EOF}` 被伪造为合法 Close 帧负载交给 OnClose，不报 WS_READ_MESSAGE_ERROR；默认 OnClose 与 notifyPeerClose 对同一错误可能重复上报。
  - `client.go:1235-1237,1243-1258,1262-1265`：`drainDeadline` 在退出空间前开始计时，空间清理耗时消耗排空预算。
  - `server.go:1378-1404`：仅按当前 goroutine ID 判定 ErrStopFromCallback；回调内启动子 goroutine 调用 Stop 并等待仍会死锁（文档需明确或增加有界返回）。
  - `safe.go:73-91,99-125`：每消息回调执行 `runtime.Stack`+分配解析 goroutine ID 并加全局 map 锁，高吞吐开销大；解析失败返回 0 可能共享键 0。
  - `client.go:1617-1620`：`OnAuth` 返回 nil 无条件 `SetAuth(true)` 为未文档化行为变化（旧行为依赖回调控制状态需迁移说明）。
  - `server.go:628-634,750-775`：`pendingConns` 在 tryRegisterClient 内先扣减、Upgrade 后置 reserved=false，注册后半段 panic 可能重复扣减配额。
  - `client.go:663-726,901-915`：入队在客户端读锁内做预算 CAS+payload 拷贝；SendData 拥有一份 frame 仍二次拷贝；广播共享 payload 按收件人数重复计费且全局预算关闭仍做原子记账。
  - 慢消费者阈值 `consecutive == limit`（`client.go:630-643`）导致运行时下调阈值或并发跳过无法触发；Malformed 文本/SYS 帧持续上报 Error 日志无断开阈值/限速。

---

## 4. P1：空间领域模型与 `ws.Map`

### 4.1 `Space.Join` 无锁读取 `Space.Name`，与 `Space.Rename` 并发数据竞争

- **证据**：`space.go:396`（快速重复检查 `c.Spaces.Get(s.Name)` 未持 SpaceMutex）、`space.go:251`（Rename 写 Name）、`space.go:380`（其他路径已用 `currentName()`）
- **问题**：Rename 在空空间路径下可并发执行，Join 在 SpaceAuth 之后最终插入前也可能无锁读 Name，`-race` 可检测；快速检查名称与锁内名称不一致。`space.go:17-18` 注释仍称“当前未提供 Rename 事务 API”，与已实现 `Rename`/README 矛盾。
- **建议**：Join 开头通过锁读取一次名称快照并在最终锁内重新读取校验；禁止无锁直接访问 `s.Name`；更新注释；补 Rename+Join `-race` 测试。

### 4.2 `ws.Map` 替换 `*hashmap.Map` 的兼容性缺口

- **证据**：`map.go:8-107`、`server.go:70`、`client.go:73`、`space.go:20`、`README.md:543`
- **问题**：公共字段类型由 `*hashmap.Map` 变为 `*ws.Map`，下游使用原类型/方法（`GetOrInsert`/`String`/`SetHasher`/`FillRate`/`Grow` 等）会编译失败；`Range` 语义变为全量快照+锁外回调；README 仅列基本方法，无迁移说明。`Map.Range` 每次全量分配 `[]item`，高吞吐路径与内层 RWMutex 双重加锁存在性能开销（`map_test` 缺少并发读写测试）。
- **建议**：在 `ws.Map` 补齐常用兼容方法（至少 `GetOrInsert`/`String`；其余提供明确降级/文档说明），README 增加破坏性变更/迁移说明与 `Range` 语义；补充并发测试与 benchmark。

### 4.3 空间其他 P1/P2 问题

- **广播关闭竞态跳过不完整**：`space.go:694-699` 只检查 `isClosedStatus`，但 `enqueue` 在 `asyncCloseStarted==true` 且 Status 仍 CONNECTED 时也返回 `ErrClientClosed`，会被作为广播错误聚合而非静默跳过（`client.go:672,738-751`）。建议统一 `isClosingOrClosed` 判定并测试慢消费者异步关闭窗口。
- **单播 recheck TOCTOU**：`space.go:895-919` 在 `policy.verify`（SpaceAuth 回调）后未再次 `isCurrentMember`/deleted 复核，广播路径有复核；回调内 Exit/删除空间时单播仍发送。建议与广播对齐并补测试。
- **`Server.SendAllSpace` 跳过 ID=0 成员**：`server.go:1897` 用 `SendAll(0,...)` 跳过 `client.ID==0`，与“不排除任何成员”文档矛盾。建议内部增加无排除广播路径或用明确 exclude 标志。
- **`Space.Join` 错误哨兵不一致**：`space.go:377-394,415-430` 快速路径/最终路径对 deleted/closed/unauth 有的未包装 `ErrSpaceDeleted`/`ErrClientClosed`/`ErrNotAuthenticated`，导致 `errors.Is` 结果依赖分支/时序。建议统一包装。
- **`SetFatherSpace` 对已删除空间跳过校验**：`space.go:117-133,292-302` 删除后 owner 清空，`SetFatherSpace` 校验被跳过可写入新父引用；`SetFatherSpaceChecked` 却拒绝。建议先检查 `s.deleted`/owner nil 至少拒绝自引用/父已删除并忽略设置。
- **`Rename` 幂等分支不一致**：`space.go:231-240` 先拒绝有成员再比同名，导致有成员时 `Rename(原名)` 报错而空空间返回 nil；建议同名判断前置或文档明确。
- **`spaceRelationMu` 包级全局锁/清理持锁过久**：`space.go:13`、`server.go:1250-1293,1830-1851` 全局锁串行所有 Server 父子/删除/白盒 Rename，大空间清理在持锁期间逐成员获取 Client/Space 锁，阻塞其他 Server 与无关操作。建议按 Server/管理器分片锁，锁内只标记/摘除，成员清理移锁外分批。
- **文档/测试/示例**：`space.go:17-19` 注释过期；`round3_space_protocol_test.go:270-274` 空断言（`if err == nil { _ = ghostChild2 }`）；`coverage_client_test.go:494` 未持锁调用 `LockExitSpace` 违反契约；`example/space/main.go:52` 硬编码 `"lobby"` 未用 `h.room.Name`；`example/space/main_test.go:65-77` 实际未验证广播投递，文档示例仅给一条 connect 命令/启动时序依赖。建议修正并补真实两客户端广播集成测试。

---

## 5. P1：协议、错误、配置、API 与传输

### 5.1 `WSConfig.Validate` 的 `trusted_proxies` 错误不满足 `errors.Is(err, ErrConfigInvalid)`

- **证据**：`config.go:144-147,213-216`、`error.go:173`、`README.md:580`
- **问题**：`trusted_proxies` 解析失败时 `*Error.Cause` 是底层 parse error，而不是 `ErrConfigInvalid`，导致 `errors.Is(err, ErrConfigInvalid)` 为 false，与 Validate 注释和统一配置错误模型不符（README 虽注明了例外，但与注释矛盾）。
- **建议**：使用 `errors.Join(ErrConfigInvalid, err)` 作为 Cause 同时保留底层错误与哨兵匹配；统一注释/README 并补单测。

### 5.2 `ServerOption` 后配置快照重算不完整、手工 Start 派生字段未同步

- **证据**：`server.go:1630-1640,1504-1532,165-190,856-867,67`、`config.go:157-162`、`server.go:1629-1640`
- **问题**：任务池在 ServerOption 之前按旧 `GoRoutineSize/BlockSize` 创建，option 修改配置后池不生效；`applyConfigSnapshot` 无条件覆盖 option 中直接设置的 `MaxConcurrentOnConnect`/`TimeOut`；手工构造 Server 的 Start 未同步派生字段（CheckOrigin/IdleTimeout/MaxConcurrent/TimeOut）；`start(ws)` panic 泄漏已创建 Task；`GoRoutineSize=-1`+`GoRoutineBlockSize>0` 通过 Validate 但 NewServer/ants PreAlloc 失败。
- **建议**：先执行 ServerOption 再计算 poolOpts/创建池；统一派生字段同步路径并明确 option/直接字段优先级；给 start 加 panic recover+释放；Validate 拒绝不兼容组合或修正 PreAlloc 映射；补配置组合/option 测试。

### 5.3 `BinaryRouter.BindServer` 运行期写 `Server.OnBinaryMessage` 存在数据竞争并静默覆盖

- **证据**：`router.go:118-130`、`server.go:58`、`client.go:1698-1700`、`router.go:104`
- **问题**：`BindServer` 直接赋值公开回调字段，服务启动后调用与读循环并发读写产生数据竞争，且覆盖用户已有 `OnBinaryMessage`；`Emit` panic 日志用 `slog.Default()` 而非 Server logger。README 未限定调用时机。
- **建议**：文档明确仅 Start 前可绑定，或改为受锁/原子且运行期拒绝修改/返回错误/合并处理器；`Handler/Emit` 支持 Server logger 或使用 client 所属 Server logger；补并发/覆盖测试。

### 5.4 错误模型与错误类型仍不统一

- **证据**：
  - `space.go:923-985`（nil 空间返回 `*ClientError` 而非 space 类别）、`server.go:1708-1719`（`LookupSpace` 返回 `*SpaceError` 而 `LookupClient`/`Space.LookupClient` 返回 `*ws.Error`）、`client.go:511-525`、`space.go:49-57,136-204`
  - `connect/client.go:207,218,240,674,683,692`、`connect/reconnect.go:192-202`、`connect/clientServer.go:59,287,323-348`（临时 errors.New/fmt.Errorf、未导出 errConnectionClosed 无法 errors.Is(ws.ErrClientClosed)）
  - `error.go:70-77,269-279,365-373,460-468`（旧错误 `As(*ws.Error)` 直接把旧 Type 写入 Code，与通用 `ErrorCode*` 数值碰撞：UNKNOWN_MESSAGE_TYPE(2)=ErrorCodeNotFound(2) 等）
  - `event.go:46-49`（空输入错误文案 `"event name is empty"` 误导）
- **问题**：同类语义错误在不同入口返回 `*Error`/`*SpaceError`/`*ClientError`/裸 sentinel，`errors.Is/As`/Category 分类随入口变化；旧错误 Code 碰撞易误分类；connect 错误未接入根包模型。
- **建议**：统一公共 API 错误类型/Category/Cause/哨兵；`LookupSpace`/nil Space 修正；旧错误 Code 使用独立高位空间或要求结合 Category；connect 复用 `ws.ErrClientClosed`/配置错误码/`ErrInvalidMessage`；修正空事件输入文案；补 errors.Is/As 矩阵测试。

### 5.5 `NewClientMessageWithLimit` 仍未校验 `max<4`/负数边界

- **证据**：`message.go:73-87`、`config.go:163-168`、`connect/client.go:213-219`、`README.md:73,270-271`
- **问题**：`max=1..3` 会把合法最小 4 字节帧判为 ErrMessageTooLarge；`max<0` 被当作不限，与配置校验负数失败口径不一致；`type=0` 与超限错误优先级未说明。
- **建议**：入口校验 `max<0`/`0<max<4` 返回明确参数/配置错误，`max==0` 不限；文档说明错误优先级；补边界单测。

### 5.6 配置/事件/Transport/代理/文档细节

- **配置/事件**：
  - `config.go:208-212,254-271`：Validate 每次 `LoadX509KeyPair` 读盘，`Start`/listen 又重复读，存在校验/监听 TOCTOU 与副作用；`LoadConfig` JSON 解析/尾随错误未包装 ErrConfigInvalid/`*Error`；TLS 配置缺自定义 TLSConfig/最低版本/客户端证书；默认无严格 wss 模式。
  - `event.go:46-49` 空输入文案；`MessageID` 解析保留但回调不传递；connect 二进制畸形帧上报错误后继续连接，而根包断连，策略不一致；connect `EventNameWhitelist` 无 trim/空白校验，Reconnect 未深拷贝。
  - `test/index.html` 在已有连接时点击重连，旧 socket `onclose` 会异步清理新连接的 `heartbeatTimer`/置空 `socket`/禁用按钮；默认连接示例 basic 时 Origin 校验会拒绝从 `file://`/其他端口打开的页面；`test/server_test.go:301-335` 用非 EventMessage JSON 发 SYS_MESSAGE 掩盖与 connect 协议不兼容。
- **Transport/代理/文档**：
  - `server.go:495-524` `ensureTransport` 复用已有 Transport 时只更新 operation/request，不刷新 RequestHeader/Endpoint/PathTemplate，后续中间件改写请求后字段不一致。
  - `server.go:416-461,368-378,380-395`：`RemoteAddr` 命中 XFF 为纯 IP、未命中保留 `ip:port` 格式不一致；手工/绕过校验时 `parseTrustedProxyPrefixesFromConfig` 失败返回 nil 会被当作“默认信任回环”（fail-open）；默认 TrustProxy=true 空列表信任回环，同机不受信进程可伪造 XFF/XFP，需文档强调或默认不信任。
  - `config.go:235-249`：TrustedProxies CIDR 分支未对 IPv4-mapped 前缀 Unmap，`::ffff:x.x.x.x/N` 无法匹配 IPv4；`server.go:628-634,750-775` pendingConns panic 双扣减。
  - `README.md:88,393` 称 OnConnect 并发超限在握手返回 ErrOnConnectConcurrency，但 Upgrade 已成功 101 后才执行 OnConnect，错误仅记录日志并关闭连接；`README.md:596` 白名单“精确匹配”与 trim 行为不一致；`README.md:723-726` 空间客户端只列一条命令；`docs/design/design_refactor_plan.md:298` 仍称 connect 默认自动 Listen，与当前显式 Start/Listen 矛盾。
- **connect 事件严格解析**：`connect/safe.go:142-198` 死代码与测试仅覆盖死副本；根包/connect 规则差异（本地白名单不 trim）需清理。

---

## 6. P1：安全、资源与背压

### 6.1 资源默认值与慢消费者策略

- **证据**：`config.go:46-58,105,136-140`、`client.go:630-660,695-725`、`README.md` 配置表
- **问题**：默认 `MaxConnections=10000` + `MaxQueuedBytes=64MB` + `MaxTotalQueuedBytes=0`（关闭）+ `SlowConsumerMaxDrops=0`（默认不隔离），理论排队字节无全局上限；0 字节消息不占字节预算；`reportQueueDropError` 每丢弃消息 `go` 上报（见 P0-1.2）且默认日志刷屏；全局预算关闭仍执行全局原子记账。
- **建议**：提供更保守默认值或自动钳制全局预算；默认慢消费者隔离/限频告警；合并/限速丢弃错误上报；计费考虑消息对象/共享 payload；全局预算关闭时跳过原子记账。

### 6.2 认证/重连/畸形帧/日志安全面

- **证据**：`client.go:1673-1706,1727-1749,178-180`、`connect/reconnect.go:72-79,95-97,344-350,386-405,454-490`、`server.go:621-644`、`config.go:14-58`
- **问题**：
  - 已认证连接发送畸形文本/SYS/未知类型帧只上报 Error 日志并继续，默认逐帧日志可被刷屏且无断开阈值/限速；根包与 connect 二进制畸形处理不一致。
  - 自动重连默认无限重试+静态 AuthData 重放，未实现 AUTH=1 双向确认/认证拒绝分类（协议约定见第 12 节）、无每 IP 连接/握手/认证限速；失效 token 持续冲击认证路径。
  - connect `redactError`/重入日志/用户 OnError 透传存在未统一脱敏路径；connect dial 默认 45s HandshakeTimeout 且 ctx 取消失效，`ReconnectClient.Close` 可能卡 45s/无限。
  - 未认证连接仍响应 Ping/Pong 并触发 OnPing/OnPong（虽不续期认证截止，但可被认证前滥用回调/回复流量）。
  - OnAuth/OnHandshake 无超时（已列 3.6）；心跳写失败误报 `WS_READ_MESSAGE_ERROR`（`connect/client.go:984-988`, `1243-1245`）。
- **建议**：畸形帧按连接累计阈值/配置化断开并限速日志；重连默认有限窗口/认证拒绝分类/AuthProvider 刷新；服务端可选每 IP 限流；统一脱敏；未认证阶段限制控制帧回调与频率；补齐 connect 超时与取消；心跳错误分类修正。

### 6.3 性能与可观测性遗留（P1/P2）

> **后续状态（2026-12-20）**：以下证据为审查时快照；第五轮性能优化已部分更新（Stop 并发可配/Stats、心跳原子 lastSeen+快照复用/按需清理/Stats、空间快照复用与错误上限、Map `SnapshotInto`/`RangeInto`、connect `CloseConcurrency`/`clientIdx`/心跳帧、pool waiter/timer/wrapper 复用），但仍保留结构性限制（心跳 O(n) 全表扫描、空间同步 O(n)/逻辑计费、connect 同步写、pool 单锁/O(n) 取消、回调 `goroutineSet` 全局锁等），详见第 13 节。

- **证据**：
  - `server.go:916-1057`：心跳每 tick 全表 `Map.Range` 快照 + 每连接两级 RLock，`cleanupClosedClients` 每 tick 持全局 ServerMutex 写锁再全表 Range/Del；超时客户端串行 Close（排空/OnClosed 慢回调拖住心跳）。
  - `server.go:1105-1213,1297-1327,1329-1366`：Stop 固定 16 并发、无总预算；超时后 `closingClients` 标记可能永久卡住重试；`releaseTask` 一次性 goroutine 内部 `waitActive(Background)` 可能永久泄漏。
  - `space.go:704-890,482-507`：广播 O(n) 串行 + 双快照（`Map.Range` 内部分配 + `[]spaceMember`）+ 每成员两次 `isCurrentMember` 读锁 + 多次 Client 锁；`RecheckAuthOnSend` 用户回调逐成员同步；错误 `[]error` 线性增长无成员 ID；共享 payload 按收件人数重复计字节预算。
  - `map.go:88-107`：Range 每次全量快照分配；`server.go:1061-1078,1108-1123,1246-1293,1826-1852,1855-1875` 全局 ServerMutex/spaceRelationMu 内全表遍历/逐项 Del/逐成员加锁，跨 Server 阻塞。
  - `connect/clientServer.go:193-219,293-315`：Stop 串行关闭 + removeClient O(n²) 扫描平移；`connect/client.go:902-924` 阻塞 OnClose 永久占用 owner goroutine；Reconnect 通知队列无界/丢弃计数未导出/Close 不等通知协程。
  - `safe.go:73-91,99-125`：每消息回调 `runtime.Stack`+分配+全局 map 锁；`client.go:663-726,901-915` 入队锁内 CAS/拷贝、SendData 双拷贝；全局排队计数 CAS 热点。
  - `internal/pkg/pool/pool.go:283-382`：`sync.Cond` 全量 Broadcast 惊群、每轮重试 `time.AfterFunc`+`context.AfterFunc` 分配、无 FIFO/饥饿；`OverloadRetryWindow<=0` 默认无限重试，`Submit(context.Background())` 无取消；`Nonblocking` 准入后过载路径仍阻塞重试；任务内调用 Release 自死锁；`Server` 无条件创建不使用任务池；`Running()` 含 idle worker 语义易误解。
  - 可观测性：仅少量计数（`GlobalQueuedBytes`/`DroppedMessageCount`/`ConsecutiveDroppedCount`/`DroppedErrorCount`），仍无统一 `Stats()`/health/trace/Prometheus/重连指标/池指标（准入/重试/过载/超时）/广播耗时/Stop 阶段进度；高频 Info/Error 日志无限流；trace 只在握手请求上下文，业务回调无 ctx 透传。
  - benchmark/fuzz：`benchmark_test.go:29-46` `BenchmarkNewClientMessageWithLimit` 传 `limit=payload`（1024）但帧 1028，直接失败；`fuzz_test.go:148-161` `FuzzResolveRemoteAddr` 对含 NUL 输入自相矛盾（real==remoteAddr 与禁止 NUL 同时断言），fuzz smoke 会随机失败并写 `testdata/fuzz`；fuzz oracle 普遍偏弱、仅 root 5 目标、无基准回归/泄漏检测。
- **建议**：心跳原子时间戳/分片/最小堆+异步关闭；Stop 并发可配置/总预算、closingClients 回收与阶段指标；广播快照一次性收集、减少重复锁/用户回调解耦、错误摘要/成员 ID；Map 批量接口/分片、空间生命周期锁外清理；connect 客户端集合改 map/批量重建、有界并发关闭、通知指标；goroutine ID 无分配解析/快速路径/分片；入队锁外拷贝/单播零拷贝/全局预算关闭跳过记账/共享 payload 计费口径；pool 分离准入与重试队列、Signal/FIFO、有限默认重试窗口、Nonblocking 修复与真实指标；补 Stats/health/trace 与热路径 benchmark，修正 fuzz/benchmark 断言，CI 增加 benchmark smoke/泄漏检查。

---

## 7. P2：测试、工程、文档与示例

### 7.1 测试质量/稳定性

- **证据**：
  - `internal/pkg/pool/run_test.go:112-113`：`TestPoolRunCancelWhileBlocked` 等 `Running()==0` 依赖 ants 1s 空闲回收，`waitFor` 超时也 1s，`-race` 下可失败。
  - `connect/safe.go:142-198` 死代码被 `connect/lifecycle_round3_test.go:438-514`、`coverage_test.go:605-607` 覆盖，掩盖真实生产路径；`connect/reconnect_test.go:282-299` `OnReconnectFailed` 弱断言（default 接受未收到）；`connect/design_test.go:434-485` 过期测试名/描述。
  - 固定 sleep/轮询/负向断言：`connect/lifecycle_round3_test.go:1022,1057`、`connect/design_lifecycle_test.go:371,608`、`connect/reconnect_test.go:1153`、`connect/design_test.go:416-432`、`example/space/main_test.go:160-187`、`coverage_100_test.go:1475-1504,1537-1541`、`round3_core_test.go:211-289,451-536,808-912` 等依赖私有字段/零值对象/忽略错误断言，掩盖 P1 问题（用户回调阻塞、取消竞态、慢消费者 goroutine、finishCloseAfterPanic 清理、OnClosed 吞错等）。
  - `space.go:685-686` 包级可变测试钩子 `spaceJSONMarshal` 无锁替换存在竞态；`round3_space_protocol_test.go:270-274` 空断言；`coverage_client_test.go:494` 未持锁调用 `LockExitSpace` 违反契约。
  - `test` 包仅 `_test.go`，CI 对 `[no statements]` 包直接放行，即使测试被删除也通过；集成场景有限（无连接认证超时/预算/慢消费者/TLS/代理/真实 Reconnect）。
- **建议**：改用公开 API/真实 WebSocket/真实 ants 池+channel 同步断言，删除死代码测试/空断言/临时钩子，修正 flaky 测试与过期命名；CI 对无 statements 包检查存在测试函数；补跨包端到端集成/泄漏检测。

### 7.2 CI / NOTICE / 示例 / 文档

- **证据**：
  - `.github/workflows/ci.yml`：fuzz 目标硬编码 5 个 root 目标且各 2s、无 `-race`；`FuzzResolveRemoteAddr` 会随机失败；无 benchmark 步骤（故 benchmark 编译运行错误未被发现）；逐包覆盖率脚本尚未验证 `test` 包无测试保护。
  - `NOTICE:14-18,30-31,62-77`：pool 上游 tag/checksum 仍待补充，idgen provenance 更少，仅列直接依赖、无间接模块许可证清单；LICENSE 为 MIT。
  - 示例/文档：`example/reconnect/main.go:93-115` 仍使用启动时静态 `AuthData`（时间戳不刷新，未演示 `AuthProvider`）；`example/space/main.go:52` 硬编码 lobby 名称；`README.md:723-726` 只给一条 connect 命令，两客户端广播依赖启动时序；`test/index.html` 重连旧 onclose 覆盖新 socket/默认 Origin 被 basic 拒绝；`test/server_test.go:301-335` SYS_MESSAGE 非 EventMessage payload；`docs/design/design_refactor_plan.md:298` 仍称 connect 默认自动 Listen；`README.md:596` 白名单“精确匹配”与 trim；`README.md:88,393` OnConnect 并发描述错误；`README.md:391-393` MaxConcurrentOnConnect 默认值表述；`docs/design/design_issues_report_round3.md` 部分“已解决”需按本轮发现补充保留项。
- **建议**：CI 自动枚举 fuzz 目标/增加 benchmark smoke/修正 fuzz oracle/对无 statements 包要求存在测试；补全 NOTICE 来源与间接依赖许可清单或生成脚本；示例改用 `AuthProvider`/动态房间名/按消息重发；修正 README/docs/test/index.html 与测试 payload；报告状态按本轮发现更新。

---

## 8. 建议修复顺序

1. **P0 阻断项**：修复 `WebSocketClientServer.Stop` 外部 Close 回调重入死锁；重写慢消费者丢弃错误上报为限频/聚合/单 worker（禁止每消息 goroutine），并明确默认策略。
   - **后续状态（2026-12-20）**：已解决（外部 Close/OnClose/OnError 回调内 `Stop` 返回 `ErrStopFromClientCloseCallback`；丢弃上报改为 1s 限频合并 + 单错误上报 worker + 阈值 CAS/`>=`/重置；默认 `SlowConsumerMaxDrops=0` 未改，见第 11 节 6.1）。
2. **connect 生命周期/重连**：Start/Close 状态机与并发 Start 等待首个结果、Remote Close 与 Stop 的 OnClose 原子派发、ctx 取消入队 TOCTOU、ClientServer Stop 超时/stopErr、NoAuth/空认证与根包互通、真实 Ping/Pong handler、错误分类/脱敏/通知队列/删除 safe.go 死代码。
   - **后续状态（2026-12-20）**：主体已解决（状态机/并发 Start/`OnClose` 恰一次/TOCTOU/`CloseTimeout`+pending 重试/`NoAuth` 优先级/真实 Ping-Pong/错误分类与脱敏/终态通知不丢与 `DroppedNotifyCount`/本地解析副本删除/心跳 `HEARTBEAT_ERROR`）；根包仍默认拒绝未认证连接，无认证互通仍需服务端在 `OnConnect`/`OnAuth` 显式配合，未新增专用协议选项。
3. **根包生命周期与资源**：用户回调阻塞下的 Stop 收敛、notifyInProgress 按 goroutine、OnConnect 槽位耗尽与清理、Stop(nil)/Stop 重试在途 worker、OnAuth/Handshake 超时与认证预算刷新、Config 快照/option/manual Start 完整同步、Close 错误共享/Stop 错误契约、finish panic 清理、Ping/Pong/CloseError/预算细节。
   - **后续状态（2026-12-20）**：大部分已解决（按 goroutine 的 `OnClosed` 识别与并发 `Close` 共享结果、OnConnect/OnAuth 槽位释放+残留上限、`Stop(nil)`/`StopTimeout`、在途关闭 worker 等待与错误聚合、认证截止移到 OnConnect 后、OnAuth 截止/并发/残留、Config/Option/手工 Start 同步、finish 分段清理、Ping/Pong 局部标记与业务 PING 心跳、1006 CloseError、排空计时起点、慢消费者/畸形帧阈值）；仍部分保留：`OnClosed` 等用户回调同步执行（阻塞回调只能靠 `Close`/`Stop` 超时与重试有界收敛，未异步隔离）、`OnHandshake`/入站消息回调仍无超时/ctx 取消、goroutine ID 热路径开销。
4. **空间/集合**：`Space.Join` 无锁 Name 竞态、单播 recheck/广播关闭竞态、ID=0 广播、Join 错误哨兵、SetFatherSpace 删除态、Rename 幂等、指针清理/全局关系锁与成员清理移锁外、Map 兼容方法与迁移说明/性能。
   - **后续状态（2026-12-20）**：已解决所列正确性/兼容性项（Name 快照+锁内重读、单播 recheck、广播异步关闭跳过、`Server.SendAllSpace` 不排除 ID=0、Join 哨兵统一、已删除空间/未注册 SetFatherSpace 校验、Rename 同名幂等、按 Server 关系锁与成员清理移锁外、`Map.GetOrInsert`/`String` 与文档/测试）；第五轮补充 `Map.SnapshotInto`/`RangeInto` 快照复用与广播成员快照复用/错误上限（仍同步 O(n)，详见第 13 节）；未完成主要为 `Map.Range` 全量快照分配/Map 分片与未注册空间仍共用包级关系锁。
5. **协议/错误/配置**：`trusted_proxies` errors.Is 修复、`NewClientMessageWithLimit max<4`、错误模型/Category/Cause 统一与旧错误 Code 碰撞、BinaryRouter.BindServer 竞态、Transport 字段刷新、RemoteAddr/代理 fail-closed/CIDR Unmap、LoadConfig/Validate TLS 副作用、测试页/文档。
   - **后续状态（2026-12-20 时点；截至 2026-12-24 TLSConfig/MessageID 透传、错误模型/RemoteAddr 规范化等已由 B21 落地，严格 wss 默认与范围外项除外，见顶部状态块）**：基本解决（`trusted_proxies` Cause 使用 `errors.Join(ErrConfigInvalid, err)`、`NewClientMessageWithLimit` 负值/`0<max<4`/优先级、`LookupSpace`/nil Space/connect 错误接入根包模型、旧错误 `As(*Error)` 高位码 `3000+/4000+/5000+`、空事件文案、`BindServer` 返回错误且 Start 前/合并、Transport 复用字段刷新、代理 fail-closed、CIDR mapped Unmap、TLS Validate 缓存、`LoadConfig` JSON 错误 `ConfigErrorCodeJSON=1022`、test/index.html 重连竞态与 Origin 说明、test/server_test.go SYS_MESSAGE 改用 EventMessage）；当时仍保留：个别内部防御分支仍返回普通 `errors.New`、`RemoteAddr` 命中 XFF 纯 IP/未命中 `ip:port` 格式差异、无自定义 TLSConfig/严格 wss、`MessageID` 不传回调、根包/connect 二进制畸形帧策略差异（其中自定义 TLSConfig/MessageID/RemoteAddr 规范化已在 B21 落地；严格 wss 默认仍范围外）。
6. **安全与性能**：根包/connect 畸形帧阈值与日志限流、重连有限窗口/认证拒绝分类/每 IP 限流、连接/队列默认值调优与全局预算、心跳分片异步关闭、Stop 并发/总预算/阶段指标、广播 O(n) 与共享 payload 计费、goroutine ID 热路径开销、入队锁内拷贝、pool 惊群/Nonblocking/有限重试/指标、统一 Stats/health/trace/Prometheus。
   - **后续状态（2026-12-20）**：部分解决（畸形帧累计阈值 16、心跳异步关闭、connect 拨号 `ConnectTimeout`/取消与脱敏、`Server.Stats()`/`Client.Stats()`/`pool.Stats()`、全局预算关闭时跳过原子记账、入队拷贝移锁外与 `SendData` 单次拷贝、pool 改为 FIFO channel handoff/默认 `OverloadRetryWindow=1s`/负数无限/`Nonblocking` 准入后过载立即返回/重试与统计指标）；第五轮已更新：心跳原子 `lastSeenNano`/快照复用/按需清理（10k 扫描 1.95–2.16ms/819B/0 alloc，仍 O(n) 全表扫描）、`Server.StopClientConcurrency`（默认 16 可配）与 Stop Stats（`OnClosed` 仍同步）、空间快照复用/错误上限 64+汇总（仍同步 O(n)/共享 payload 逻辑计费）、connect `CloseConcurrency`/`clientIdx`（仍同步写）、回调长期 goroutine 缓存 gid（仍 `goroutineSet` 全局锁）。仍保留：默认 `SlowConsumerMaxDrops=0` 不自动隔离、默认 `MaxTotalQueuedBytes=0` 与队列默认值未调优、每 IP 限流/严格 wss/默认重连无限窗口（`MaxRetries<=0`）、心跳未分片/时间轮、Stop 自适应并发/OnClosed 异步通知队列/细分阶段指标、广播分片队列/结构化错误（含 client ID）/共享 payload 引用计数、connect 有界发送队列、Map 分片且 `Map.Range` 仍全量快照、pool 单锁/O(n) 取消/分片、无 health/trace/Prometheus、未认证阶段控制帧限制未加。（2026-12-22 更新：上述多数已后续实施——Batch 3 心跳 opt-in 索引/共享帧 opt-in 单次计费/空间异步广播/结构化错误/Stop 阶段 0-2/connect Phase 2、Map/Pool opt-in 分片、最小 Health API、状态归属切片；当前剩余/已解冻重规划/范围外见 `remaining_plans_status.md` 与 `unfrozen_plans_replan.md`。）
7. **测试/CI/文档治理**：修正 flaky/Running 测试、fuzz oracle、benchmark limit、白盒测试/全局钩子、CI 枚举/基准/无测试保护、NOTICE 合规、示例 AuthProvider/空间广播、README/docs/index.html 同步。
   - **后续状态（2026-12-20）**：主体已解决（真实 ants 饱和/FIFO/重试窗口/Nonblocking/Stats 测试，`Running` 语义明确定义为含 idle、benchmark limit 修正与 CI benchmark smoke、fuzz oracle 修正并自动枚举 smoke、无 statements 包要求至少存在 Test 函数、`example/reconnect` 改用 `AuthProvider`、`example/space` 动态房间名与真实两客户端广播测试、README/example README/设计文档/test 页同步、`test/config` 已删除）；仍保留：部分白盒/私有字段测试与测试内固定 sleep、无 goroutine 泄漏检测/性能回归基线、NOTICE 中 pool 上游 tag/checksum 仍如实待补充。

---

## 9. 子代理覆盖范围

| 子代理 | 审查角度 | 主要发现 |
|--------|----------|----------|
| 1 | connect/重连 | ClientServer Stop 外部 Close 回调死锁、OnClose 竞态丢失、Start 并发/Close 竞态、Stop 超时泄漏/stopErr、ctx 取消 TOCTOU、NoAuth/空认证、ping/pong、通知队列/死代码/文档 |
| 2 | 根包生命周期并发 | 用户回调阻塞 Stop、notifyInProgress 全局 bool、OnConnect 槽位耗尽、finish panic 清理、Close 错误/Stop 吞错、Ping/CloseError/drain 细节、白盒测试 |
| 3 | 空间/Map | Join 读 Name 竞态、ws.Map 兼容/性能、广播关闭竞态/单播 recheck、ID0 广播、Join 错误哨兵、SetFatherSpace 删除态、Rename 幂等、全局关系锁、注释/测试/示例 |
| 4 | 协议/错误/配置/API/传输 | trusted_proxies errors.Is、ServerOption/手工 Start 配置同步、BinaryRouter 竞态、错误类型/Code 碰撞、max<4、TLS/LoadConfig、Transport 刷新、RemoteAddr/代理、README/test/index 不一致 |
| 5 | 安全/资源/背压 | Stop(nil) 取消、OnAuth/OnHandshake 无超时、OnConnect 槽位、慢消费者 goroutine 风暴、畸形帧日志、重连风暴/每 IP、全局预算默认、connect 超时、CIDR mapped、默认回环信任、共享 payload 计费 |
| 6 | pool/测试/CI/文档 | Nonblocking 失效/无限重试、sync.Cond 惊群、Running 1s flaky、fuzz oracle 矛盾、benchmark limit 错误、死代码测试/白盒、CI 覆盖盲区、NOTICE、示例 AuthProvider/广播、文档矛盾 |
| 7 | 性能/可观测性 | 慢消费者 goroutine P0、pool Broadcast/定时器分布、心跳全表锁 + 串行关闭、Stop 固定并发/清理锁、广播 O(n)/重复计费、runtime.Stack 热路径、入队锁内拷贝、connect O(n²)/通知泄漏、指标/health/trace/benchmark/fuzz 缺口 |
| 8 | 跨模块集成 | NoAuth 与根包服务端不互通、connect 真实 Ping/Pong 处理器缺失、Stop 首轮超时重试跳过在途 worker、畸形/超限帧错误分类、Space.Name 竞态、Space.Join/错误模型/通知/示例文档一致性 |

---

## 10. 复核记录（2026-12-20）

已对上述记录逐项对照当前代码代码与测试进行复核，结论如下：

### 10.1 复核确认成立的关键问题

- **P0 1.1（外部 Close 的 OnClose 内调用 `WebSocketClientServer.Stop` 死锁）**：确认。外部 `ClientConnect.Close()` 在 `finishClose` 先执行用户 `OnClose` 后才执行内部 hook 移除客户端；此时 `closeWorkerGID` 仍为 0，`Stop` 快照包含当前客户端并等待其 `closeDone`，而 `closeDone` 要等 `OnClose` 返回；Background ctx 下无超时，形成自等待。建议按报告在 Stop 路径识别客户端 `closingGID` 或回调 goroutine。
- **P0 1.2（慢消费者每丢弃一条消息启动 goroutine 上报）**：确认。`recordDroppedWithError` 每条丢弃调用 `reportQueueDropError`；默认 `OnError` 路径在 `reportQueueDropError` 中执行 `go c.reportError(QUEUE_FULL_ERROR, err)`，且阈值判断为 `consecutive == limit`、默认 `SlowConsumerMaxDrops=0`，仍存在每消息 goroutine 与日志放大风险。
- **P1 2.1（远端关闭与 ReconnectClient.stop 竞态丢 OnClose）**：确认当前代理 `OnClose` 先清 `current`/标记 `closeNotified` 后解锁入队，而 `enqueueCallback` 会被 `stoppedAtomic`/`notifyClosed` 丢弃；存在丢失窗口。
- **P1 2.2（ReconnectClient.Start 并发/失败状态）**：确认 `started=true` 在 `connectSession` 之前设置，并发第二次 Start 返回 nil；首次失败后 `stop()` 使实例永久 stopped。
- **P1 2.3（ClientConnect.Start/Close 竞态）**：确认 `Start` 在释放 `RWMutex` 后执行 `listenOnce.Do(startListeners)`，`startListeners` 内才设置 `listenDone`；存在与 Close/Stop 的窗口。
- **P1 2.6（connect 无真实 Ping/Pong handler / NoAuth 组合）**：确认 connect 未调用 `SetPingHandler`/`SetPongHandler`；根包 `Client` 的 `handleMessage` 仍会拒绝未认证非 AUTH 消息，且 `NoAuth=true` 与 `AuthData` 同时配置时 Reconnect/NewClientConnect 仍可发送 AUTH；`SendAuthData(nil/空)` 未检查关闭状态。
- **P1 3.1-3.5（根包生命周期）**：确认 `OnClosed`/`OnError` 同步执行且 `reportMu` 跨用户回调；`notifyInProgress` 为全局 bool（`client.go:1229` 直接据此返回 `ErrCloseInProgress`）；OnConnect 信号量在超时分支未释放（仅回调返回 deferred 释放）；`Stop(nil)` 回退 `ws.BaseContex`；`Stop` 重试在 `closingClients` 标记存在时跳过已标记客户端。
- **P1 4.1（Space.Join 无锁读 Name）**：确认 `space.go` 快速重复检查仍直接读取 `s.Name`（未持 `SpaceMutex`），与 `Rename` 写竞争；`space.go` 顶部注释仍称“未提供 Rename 事务 API”。
- **P1 5.1（trusted_proxies 错误不匹配 ErrConfigInvalid）**：确认 `config.go` 中该分支 `NewError(..., err)` 的 Cause 为底层解析错误，不是 `ErrConfigInvalid`，与 Validate 注释不一致。
- **P1 5.2/5.3（ServerOption 快照与 BinaryRouter）**：确认 `poolOpts` 在 ServerOption 之前计算并创建；`applyConfigSnapshot` 无条件覆写派生字段；手工 Start 未同步派生字段且 `start(ws)` panic 无 Task 释放；`BinaryRouter.BindServer` 直接赋值 `s.OnBinaryMessage` 无同步。
- **P1 6.3/pool/测试类**：确认 `Pool.Nonblocking` 未传入 `deps.submit` 过载重试分支（忽略 nonblocking）；`TestPoolRunCancelWhileBlocked` 的 `waitFor(..., time.Second, ... Running()==0)` 与 ants 1s 空闲回收存在竞态；`FuzzResolveRemoteAddr` 对含 NUL 输入自相矛盾；`BenchmarkNewClientMessageWithLimit` 实跑确认失败：`message too large: frame size 1028 exceeds limit 1024`。
- **connect/safe.go 死代码**：确认其中 `validateEventName`/`parseEventMessage`/`eventNameAllowed` 无生产调用（生产路径使用 `ws.ParseEventMessage`/`ws.EventNameAllowed`），仅被测试引用；本地 `eventNameAllowed` 不 trim 白名单项。
- **空间/测试/示例细节**：确认 `round3_space_protocol_test.go` 存在空断言、`coverage_client_test.go` 未持锁调用 `LockExitSpace`、`example/space/main.go` 仍硬编码 `"lobby"`、`example/reconnect/main.go` 仍静态 `AuthData`、`docs/design/design_refactor_plan.md:298` 仍残留“默认自动 Listen”旧表述、`test/index.html` 旧 socket onclose 逻辑与默认 Origin 问题。

### 10.2 复核补充说明

- 性能/竞态类条目（心跳扫描、Stop 关闭成本、goroutine ID 开销、Map 分配、广播锁竞争等）基于当前实现静态路径复核，未新增基准/压测数值；其中 fuzz/benchmark 缺陷已通过源码与实跑确认。
- `README.md:87/596` 将白名单描述为“精确匹配”但未说明匹配前 trim 规则：实际 `EventNameAllowed` 会对白名单项 `TrimSpace` 后匹配，根包配置还会在 ApplyDefaults 中 trim；该条应理解为文档表述不够明确，而非功能错误。
- 本报告行号基于复核时工作树，后续修改代码后行号可能漂移；问题本身以对应函数/调用链描述为准。

---

## 11. 后续修复状态（2026-12-20）

以下按报告条目记录后续批次实际落地的代码/测试/文档/CI/示例状态（以当前最终代码为准，不夸大）：

> 时点说明（2026-12-24 更新）：本节为 2026-12-20 修复批次记录；后续 Batch 3（#1/#2/#3/#5/#6/#7a/#7b）、Map/Pool opt-in 分片、最小 Health API、状态归属切片（ReportQueue/OutboxQueue/LocalBudget/EncodeFrame 等）与认证读截止时钟边界修正已实施；截至 2026-12-24 B16–B23 已收尾（SpaceManager 单一数据源、字段/锁私有化、协议 v2 默认 `auto`/畸形帧默认 `strict`、TLS 热更新 opt-in、gin/Kratos 根包移除、旧 Pool API/`SetTask` 移除、多代任务池租约、日志采样/限流、traceparent/Prometheus（含 Histogram）、Pool 锁采样、owner 抽取与拆锁、NOTICE 定稿）。下文仍保留当时表述的历史条目，当前完整状态/剩余项见文档开头“最新状态（2026-12-24 更新）”与 [`remaining_plans_status.md`](../performance/remaining_plans_status.md)、[`remaining_batches_blockers.md`](remaining_batches_blockers.md)。

### 11.1 已解决

- **P0 1.1（外部 Close 的 OnClose/OnError 内调用 `WebSocketClientServer.Stop` 死锁，已解决）**：`ClientConnect.runClose` 记录执行关闭回调的 goroutine 标识 `closingGID`，`WebSocketClientServer.Stop` 在锁内检查当前 goroutine 是否正在执行已跟踪客户端的关闭流程，命中时返回 `ErrStopFromClientCloseCallback`，避免等待自身 `closeDone`；补充外部 Close 的 `OnClose`/`OnError` 重入测试。
- **P0 1.2（慢消费者丢弃 goroutine/日志风暴，已解决）**：`recordDroppedWithError` 不再每条消息启 goroutine；`reportDropError` 按连接 1s 窗口限频合并（首条/阈值立即上报并携带 suppressed 计数），错误上报由每连接单 worker 串行派发（`OnError` 同 goroutine 重入抑制、跨 goroutine 不丢、最多等待 500ms、写协程不等待）；连续丢弃阈值改为 `>=` + CAS 单次触发（成功入队后清零/重置），运行时下调阈值仍可触发；`Client.Stats()` 暴露 `DropErrorReports`/`SuppressedDropReports`/`ReportTimeouts`。
- **2.1（远端关闭与 ReconnectClient.stop 竞态丢 OnClose，已解决）**：会话 `OnClose` 代理与 `stop` 在 `c.mu -> notifyMu` 同步域内原子决定并登记终态关闭通知，`closeNotified` 去重且终态回调不受通知队列丢弃影响；并发远端关闭/Close 测试断言每会话恰好一次 `OnClose`。
- **2.2（ReconnectClient.Start 并发/失败语义，已解决）**：新增 `startState`/`startAttempt`，并发 `Start` 等待首个启动结果并返回同一错误；瞬时网络/拨号失败回到未启动状态可再次 `Start()`；`AuthProvider` 失败/panic 包装 `ErrReconnectAuthFailed`（保留 cause）并永久停止，后续 `Start` 返回 `ErrReconnectClientClosed`；显式 Close/父 ctx 取消中止启动返回明确错误。
- **2.3（ClientConnect.Start/Close 竞态，已解决）**：`listenState`/`listenDone` 与状态校验/启动放在同一 `RWMutex` 临界区，关闭后禁止启动，`waitContext` 区分未启动/启动中/已启动；补充 Start/Close/Stop 并发循环测试。
- **2.4（WebSocketClientServer.Stop 超时/stopErr/聚合，已解决，受限于回调不能强制终止）**：新增 `CloseTimeout`（默认 10s）、`pendingClients` 保留未完成客户端及错误跨重试收集；`remaining==false` 时以关闭成功为准不被取消 ctx 覆盖；成功收敛后固化聚合错误，后续 Stop 返回同一结果；并发 Stop 等待当前停止流程并在超时后继续重试；`closeClientWithContextInternal` 避免重复启动关闭协程。用户阻塞回调本身无法被 Go 强制取消，但 Stop 等待有界且释放后可通过重试收敛。
- **2.5（ReconnectClient ctx 取消/入队 TOCTOU，已解决）**：`fireOnReconnect`/`failReconnect` 在 `c.mu` 内检查停止/取消并入队，队列回调执行前再次校验 `stopped/ctx`；补充确定性取消窗口测试。
- **2.6（认证/Ping-Pong/NoAuth/空闲语义残留，核心已解决）**：connect 安装真实 Ping/Pong 控制帧处理器（更新心跳、触发回调、自动回复 Pong、panic 隔离）；`SendAuthData` 先检查关闭状态；`NoAuth=true` 在 `NewClientConnect` 与 `ReconnectClient` 中优先跳过 `AuthData`/`AuthProvider`；文档明确根包默认仍拒绝未认证连接，无 AUTH 互通需服务端配合（未新增专用协议选项）。
- **2.7（重连错误分类/OnError 重入/脱敏/通知队列/遗留解析副本/心跳错误，已解决）**：`OnError` 按 goroutine 重入抑制并串行不丢、统一脱敏并保留错误链；通知队列 256 满仅丢最旧非终态，终态不丢并暴露 `DroppedNotifyCount`，`Close` 有界等待通知协程；成功建连清空 `lastErr`；代理回调 panic 统一 `RECOVER_ERROR`；删除 `connect/safe.go` 本地解析副本并统一复用 `ws.ParseEventMessage`/`ws.EventNameAllowed`；`EventNameWhitelist` trim/空白校验/深拷贝；心跳写失败上报 `HEARTBEAT_ERROR`。
- **2.8（ReconnectClient 边界，已解决）**：拒绝 `NaN`/`Inf` 的 `Multiplier`/`Jitter`；新增 `ClientConfig.ConnectTimeout`（默认 10s，受 Dialer.HandshakeTimeout 更小值约束，ctx 取消立即返回并回收迟到连接/响应）；新增 `ReconnectConfig.CloseTimeout`（默认 5s）与 `CloseContext` 有界等待，重连循环/通知回调内自调用跳过自等待；补充 AuthProvider 内 Close 与认证写阻塞 Close 超时测试。
- **3.2（notifyInProgress 全局 bool，已解决）**：`onClosedGID` 按 goroutine 记录，非 OnClosed 协程并发 Close 等待共享结果；同 goroutine 或写协程重入返回 `ErrCloseInProgress`。
- **3.3（OnConnect 槽位耗尽/清理，已解决）**：先校验 request 再取槽位；超时立即释放槽位与 inFlight 并计入残留计数，残留达到上限拒绝新连接；panic 隔离并释放槽位；`Server.Stats()` 暴露活跃/残留/超时计数。
- **3.4（Stop(nil) 受已取消 BaseContex 影响，已解决）**：`Stop(nil)` 使用 `context.Background()` 并受 `StopTimeout`（默认 30s）约束。
- **3.5（Stop 首轮超时后重试跳过在途 worker，已解决）**：等待 `closingClients` 通道与 `closeTracker`/`closeDone`，仅在 worker 真正退出后取消标记；重试契约与错误聚合测试已补。
- **4.1（Space.Join 无锁读 Name，已解决）**：Join 读取 `currentName()` 快照并在最终锁内重读校验，与 `Rename` 并发 `-race` 测试稳定；注释已更新。
- **4.2（ws.Map 兼容性，已解决兼容项）**：补齐 `GetOrInsert`/`String` 与并发测试/README 迁移说明（`SetHasher`/`FillRate`/`Grow` 不提供并已注明）；第五轮新增公开 `SnapshotInto`/`RangeInto`（锁内快照、锁外可重入回调、复用调用方切片，条目类型 `mapEntry` 未导出）供热路径复用，但 `Map.Range` 仍保持全量快照分配，Map 仍未分片。
- **4.3 正确性/一致性项（已解决）**：广播使用 `isClosingOrClosed`（含 `asyncCloseStarted`）静默跳过关闭竞态；单播 `SpaceAuth` 后复核删除/成员/连接状态；`Server.SendAllSpace` 使用不排除路径包含 ID=0；`Space.Join` 错误统一包装哨兵；已删除/未注册 `SetFatherSpace` 校验忽略非法关系；`Rename` 同名幂等；关系锁按 Server 分片，成员清理移出关系锁/ServerMutex；示例动态房间名与真实广播测试、注释/空断言/文档问题已修正。
- **5.1（trusted_proxies errors.Is，已解决）**：Cause 使用 `errors.Join(ErrConfigInvalid, err)` 保留底层解析错误并匹配 `ErrConfigInvalid`。
- **5.2（ServerOption/配置快照/手工 Start，已解决）**：Option 执行后再生成快照与创建任务池；Option 直接设置的正数 `MaxConcurrentOnConnect`/`TimeOut` 优先；手工 Start 同步派生字段；Option panic 返回错误；`go_routine_size=-1` + `go_routine_block_size>0` 校验失败。
- **5.3（BinaryRouter.BindServer 竞态/覆盖，已解决）**：`BindServer` 返回 error，仅允许 Start 前（创建态）在 `ServerMutex` 下绑定，与已有 `OnBinaryMessage` 合并（未注册类型回退原处理器），`Emit` 使用 client 所属 Server logger。
- **5.4（错误模型统一，核心已解决）**：`LookupSpace`/nil Space 统一类别与哨兵；connect 配置错误使用 `ws.NewError` + `ErrConfigInvalid`，连接关闭错误包装 `ws.ErrClientClosed`，发送参数错误包装 `ErrInvalidMessage`；旧错误 `As(*Error)` 使用高位码 `3000+/4000+/5000+`；空事件输入文案改为 `event message is empty`。个别内部防御分支仍为普通 `errors.New`。
- **5.5（NewClientMessageWithLimit 边界，已解决）**：校验 `max<0` 返回 `ErrInvalidMessage`，`0<max<4` 同时包装 `ErrInvalidMessage` 与 `ErrMessageTooLarge`，并固定 nil/短帧 → max → 类型 0 → 超限优先级；`NewSendMessageWithObject` 类型错误优先于 JSON 错误。
- **5.6 中多项（已解决）**：`Validate` 缓存 TLS 证书供监听复用（TOCTOU 收敛）；`LoadConfig` JSON/尾随错误包装 `ConfigErrorCodeJSON=1022` 并匹配 `ErrConfigInvalid`；Transport 复用刷新 RequestHeader/Endpoint/PathTemplate/Request 并保留 Operation/ReplyHeader；代理配置解析失败 fail-closed、CIDR IPv4-mapped Unmap、XFP 仅可信直连代理；`test/index.html` 修复旧 socket onclose 清理新连接并补充 Origin 说明；`test/server_test.go` 使用合法 EventMessage 验证 SYS_MESSAGE；README OnConnect 并发/白名单/空间命令/设计文档过时表述已修正。
- **3.7 中多项（已解决）**：并发/后续 Close 共享聚合错误；`Stop` 聚合单客户端关闭错误；`finishCloseAfterPanicNotify` 分阶段隔离清理；`flightTracker.wait` 取消优先；Ping/Pong 使用局部 `pingOwnerGID`/`pingReplied` 避免并发 Pong 干扰且业务 PING 更新心跳时间；1006 CloseError 不伪造 Close 负载；排空截止时间在退出空间后开始计时；`parseGoroutineID` 零分配解析且忽略 0；`SetAuth(true)` 拒绝关闭/过期连接；全局排队预算关闭时跳过原子记账；入队拷贝移出客户端读锁、`SendData` 不再二次拷贝；慢消费者阈值 `>=`/CAS/动态下调；畸形帧累计阈值 16。
- **pool 相关（已解决）**：准入等待改为可取消 FIFO channel handoff，重试队列独立并按代际唤醒（非 sync.Cond 全量 Broadcast）；`Options.OverloadRetryWindow` 默认 1s，负数显式无限；`Nonblocking` 准入后底层过载立即返回 `ErrPoolOverload` 不重试；新增 `Stats/Active/Waiting/RetryWaiting/Running`（`Running` 含未过期 idle worker）与 `Tune`/`IsClosed` 校验；`ReleaseTimeout<=0` 非阻塞语义；任务内禁止调用 `Release/ReleaseTimeout` 已在代码/NOTICE/README 明确（未运行时检测）；`test/config` 遗留文件已删除。

### 11.2 部分解决 / 保留

- **3.1（用户回调阻塞 Stop/心跳，部分解决）**：`OnError` 改为独立单 worker + 调用方最多 500ms 等待 + 写协程不等待；`CheckHeartbeat` 异步关闭不阻塞 ticker；`Close`/`Stop` 等待受 1s/ctx/`StopTimeout` 约束并可重试。**剩余**：`OnClosed` 默认仍同步执行，阻塞回调仍会占住 `closeDone`/关闭 worker 直到返回（无法强制终止），用户回调必须非阻塞/快速返回；后续 Batch 3 已提供 opt-in `StopNotifyMode=async` 有界异步通知/终端槽预准入/两阶段等待（默认 sync 边界不变，见 `next_batch_plan.md` §7.13）。
- **3.6（OnAuth/OnHandshake/入站回调超时与认证预算，部分解决）**：认证截止时间已改为 `OnConnect` 成功后设置；`OnAuth` 增加认证截止定时器与有界并发/残留上限，超时/过期拒绝认证并关闭连接。**剩余**：`OnHandshake` 与入站消息回调仍同步执行，无独立超时/ctx 取消；`OnAuth` 回调本身仍不能强制中断，只能提前返回超时并计入残留。
- **3.7（剩余性能/观测细节）**：goroutine ID 解析已零分配优化；第五轮进一步为长期 goroutine 缓存 gid（消息回调不再每回调 `runtime.Stack`，5.4–6.6µs→60–65ns/0 alloc），但仍每次经过 `goroutineSet` 全局互斥锁与 map 登记；默认广播共享 payload 仍按收件人数重复计逻辑字节预算（opt-in `SharedPayloadSingleCharge`/`frameBudget` 已实现物理单次计费，异步广播 7a/认证执行器 7b 已实现）；回调内启动子 goroutine 调用 `Stop` 无法识别来源，仅受 `StopTimeout` 有界；`Server` 仍无条件创建兼容任务池（长连接不使用）。
- **4.3（剩余性能/范围）**：未注册空间关系变更仍共用包级 `spaceRelationMu`；第五轮已新增 `Map.SnapshotInto`/`RangeInto` 并让心跳/空间广播复用快照缓冲、广播错误聚合上限改为前 64 条样本 + 汇总错误（`space broadcast: N more recipient errors omitted`）、发送前在客户端锁内复核成员版本；后续已提供 opt-in `NewShardedMap`/`ShardedPool`（默认路径不变）、同步广播统一锁域校验与 `*BroadcastRecipientError` 结构化错误（含 client ID 分类）；但 `Map.Range` 仍每次全量快照分配、默认 Map 未分片，默认同步广播仍 O(n) 串行、共享 payload 默认按逻辑收件人计费（opt-in 单次计费/异步广播已提供）。
- **5.6（剩余协议/安全能力，2026-12-20 时点；截至 2026-12-24：`ClientConfig` 握手头/TLS 选项、服务端自定义 `tls.Config`、客户端证书与 opt-in `RequireTLS`、TLS 热更新 opt-in、`MessageID` 事件回调透传、`RemoteAddr`/`EndpointForRequest` 规范化均已落地（B21a/B21c/B21b）；V2-6 默认 `strict` 已切换，严格 wss 默认仍范围外）**：未提供自定义 TLSConfig/客户端证书/强制 wss 模式；`EventMessage.MessageID` 仍不传回调；根包与 connect 对二进制畸形帧（断开 vs 上报继续）策略差异仍在（已文档化）；`RemoteAddr` 命中 XFF 为纯 IP、未命中保留 `ip:port` 的格式差异仍在；`trust_proxy` 当前默认 `false`；仅当显式 `trust_proxy=true` 且 `trusted_proxies` 为空时默认仅信任回环（已文档化）。
- **6.1（默认资源策略，未改默认值）**：慢消费者默认 `slow_consumer_max_drops=0` 不自动隔离；默认 `MaxConnections=10000`/`MaxQueuedBytes=64MB`/`MaxTotalQueuedBytes=0` 未调优；0 字节消息仍不占字节预算。
- **6.2（安全面，部分解决）**：畸形文本/SYS 帧累计阈值 16 断开；心跳错误分类修正；脱敏统一；重连示例改用 `AuthProvider`；拨号超时/取消修复。**剩余**：无每 IP 连接/握手/认证限流；默认 `MaxRetries<=0` 仍不限且服务端拒绝认证仍按短命连接消耗预算；未实现 AUTH=1 双向确认/认证拒绝分类（协议约定见第 12 节）；未认证阶段仍响应 Ping/Pong 控制帧（不续期认证截止但可触发回调）；严格 wss 未做。
- **6.3（性能/可观测性，部分解决）**：新增 `Server.Stats()`/`Client.Stats()`/`pool.Stats()`、心跳异步关闭、pool 重写、入队拷贝优化、全局预算关闭跳过记账、benchmark/fuzz 修复与 CI smoke。后续（2026-12-22）已实施心跳 opt-in 索引、共享帧 opt-in 单次计费、空间异步广播/认证执行器、connect 异步发送/Phase 2、Stop 阶段 0/1/2、Map/Pool opt-in 分片、最小 Health API、goleak/pprof/benchstat/benchmark 基线与泄漏门禁；**截至 2026-12-24 已收尾**：traceparent/Prometheus（含 Histogram）/`internal/logsample`/`internal/lograte` 日志采样与限流已实现并接入（默认关闭零包装/独立 opt-in），Pool 锁采样 opt-in（B19b）、`Map.Range` 默认内部有界缓冲复用（B22）、`NOTICE` 定稿（B23）、lockgraph 当时基线 76 节点 / 41 边 / 143 未解析（2026-12-31 当时 100 节点 / 56 边 / 157 未解析为历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）；当前仅余范围外四项与发布流程项（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)）。
- **7.1（测试质量，部分保留）**：新增大量真实 WebSocket/ants 饱和/并发/取消/错误聚合测试，fuzz oracle 修正，示例 space 增加真实两客户端广播测试、reconnect 增加 AuthProvider 重连测试；仍存在部分白盒私有字段测试、测试内固定 sleep/轮询与直接操纵内部状态，`spaceJSONMarshal` 已改为实例级 `jsonMarshal`（仍为测试注入入口），`coverage_client_test.go` 仍有未持锁直接调用 `LockExitSpace` 的白盒用例（生产契约要求调用方持锁，该测试单线程调用不影响正确性但不够严格）。
- **7.2（NOTICE/CI/示例/文档，2026-12-20 时点；截至 2026-12-24 B20/B21/B23 已完成 SpaceManager/gin 适配拆分/字段私有化、NOTICE 定稿与测试治理）**：CI 已增加 benchmark smoke、自动枚举 fuzz 目标、无 statements 包要求至少存在 Test 函数；README/example README/设计文档/test 页面/示例已同步；`example/space` 使用动态房间名并提供真实广播测试与两条客户端命令/时序说明；`example/reconnect` 使用 `AuthProvider` 每次生成当前时间戳认证数据并说明静态 `AuthData` 限制。**当时仍需人工确认**：`NOTICE` 中 `internal/pkg/pool` 上游 tag/归档 checksum 当时仍无法从本地快照确认，保持“待补充/未确认”（B23 已定稿）；间接依赖许可证未逐项列举（已在 NOTICE 说明从模块缓存核验）；AUTH ACK/会话恢复不属于本项目实现范围（使用方定义/客户端处理，见第 12 节）；完整 `SpaceManager`、gin/HTTP 适配拆分、公共字段全面私有化等长期架构项当时未在本轮处理（后由 B20/B21b 完成）。

## 12. 认证数据与会话恢复的范围修订（2026-12-20 文档修订）

根据项目边界调整，第四轮报告中关于 AUTH ack/会话恢复的建议修订如下：

- **认证数据结构由使用方定义**：`AUTH=1` 只是传输类型；payload 为调用方自定义原始字节，库不做业务字段解析。`ClientAuthMessage`/`ParseClientAuthMessage` 仅为示例/兼容便利类型，不是强制协议。
- **AUTH ACK/DENY 可选且由使用方定义**：如需服务端确认，复用 `AUTH=1`，由使用方自定义 ACK/DENY payload（错误码、可重试标志等）并自行实现状态机；本项目不新增消息类型，也不固定 ACK/DENY 数据结构。当前实现不自动发送服务端 ACK。
- **会话恢复不做**：`ReconnectClient` 只负责重新建连与重新认证；服务端 ID/UUID、空间/订阅/服务端数据/未发送消息恢复由客户端/业务处理。`RES_CONNECT=5` 仅保留消息常量与回调入口，不承载框架级恢复。
- 因此第四轮及之前报告中“无服务端 AUTH ack/会话恢复”应视为**使用方实现的范围**，不作为本项目待实现缺陷；`AUTH ACK` 若实现仍必须复用 `AUTH=1`。

## 13. 性能优化实施状态（2026-12-20）

第五轮性能优化已落地并同步文档/CI/NOTICE（详见 [`docs/performance/performance_optimization_analysis.md`](../performance/performance_optimization_analysis.md) 顶部“实施状态（2026-12-20）”与第 9/11 节）。本报告第 6.3、11.2 节及历史证据中的部分表述为审查时快照，状态更新如下：

- **已实施**：根包长期 goroutine 缓存 goroutine ID 的回调快路径（5.4–6.6µs→60–65ns/0 alloc，仍保留 `goroutineSet` 全局锁与 `Stop`/`Close` 重入语义）；心跳内部原子 `lastSeenNano`（无公开 API）+ `Map.RangeInto` 复用快照缓冲 + 仅在发现无效/关闭/超时条目时清理 + 4 个心跳 Stats 字段（10k 扫描 2.7–2.85ms/327KB→1.95–2.16ms/819B/0 alloc，仍 O(n) 全表扫描）；全局排队预算关闭零原子操作与正常释放 `Add`/边界 CAS 钳制；`Server.StopClientConcurrency`（`<=0` 默认 16）与 `ServerStats.StopCloseDurationNanos`/`StopDurationNanos`/`StopRemainingClients`；`Map.SnapshotInto`/`RangeInto`（锁内快照、锁外可重入回调、复用调用方切片，条目类型 `mapEntry` 未导出；`Range` 仍全量快照）；空间广播成员快照缓冲复用/发送前成员版本复核/错误样本上限 `maxBroadcastErrorSamples=64` + 汇总错误 `space broadcast: N more recipient errors omitted`（空间删除仍追加 `ErrSpaceDeleted`）；connect `WebSocketClientServer.CloseConcurrency`（`<=0` 默认 16）有界并发 Stop、`clientIdx` 指针索引 O(1) 定位 + swap-remove（`Clients` 顺序不保证，外部直接修改 `Clients` 时惰性重建索引）、关闭 worker GID 集合、心跳帧预计算只读共享（协议仍 `HEARTBEAT`+`{20}`）、发送帧与通知队列分配优化（SendData 11→8 alloc、SendBytes 3→2 alloc、notifyDrain 5→3 alloc）；pool waiter/timer/taskWrapper 复用、`notifyGen` 原子化与队列容量复用（Submit ~780→~664–711ns/1 alloc、SlotHandoffWake 11→6 alloc，Stats 不变）；CI 新增 root 关键基准/connect/pool benchmark smoke。
- **与新契约/字段的旧描述修正**：Stop 不再“固定 16 且无指标”（现为默认 16 可配 + Stop Stats）；`Map` 不再仅“Range 每次分配无复用 API”（新增 `SnapshotInto`/`RangeInto`，但 `Map.Range` 仍全量快照）；空间广播错误不再“无上限线性累积”（前 64 条样本 + 汇总错误；若空间发送中删除末尾再追加 `ErrSpaceDeleted`）；connect `WebSocketClientServer.Stop` 不再串行关闭、`removeClient` 不再 O(n²) 平移（有界并发 + O(1) 索引 swap-remove，顺序不保证）；全局预算关闭时不再执行原子记账。
- **剩余/未实施（2026-12-20 历史时点记录；截至 2026-12-24 除范围外项外均已实施）**：心跳分片扫描/时间轮/独立扫描 worker（2026-12-20 时仍 O(n) 全表扫描；后已提供 opt-in `HeartbeatScanMode=shadow/index`，默认 legacy、B22 保持 opt-in）；回调无锁活动计数（已实现 `ActiveCallbacks()` 无锁观测，仍保留 `goroutineSet` 精确判定）；空间异步分发队列/分片 worker、共享 payload 引用计数/单次物理计费（后已提供 opt-in 异步广播 7a/7b 与 `SharedPayloadSingleCharge`/`frameBudget`，默认仍按逻辑收件人计费）、结构化错误含 client ID（已实现 `*BroadcastRecipientError`）、`RecheckAuthOnSend` 仍逐成员同步回调；`OnClosed`/`OnError` 异步通知队列与 Stop 自适应并发（已提供 opt-in `StopNotifyMode=async`/`StopAdaptiveConcurrency`，默认 sync/关闭）；connect 有界异步发送队列/写 worker（已提供 opt-in `SendQueue`，默认同步）；pool 分片等待队列/单锁优化与取消 O(n) 清理、任务内 `Release` 运行时检测（已提供 opt-in `ShardedPool`/`LegacySelfCallDetection` 历史兼容字段；B21b 已移除旧 Pool API 与运行期 `SetTask`）；`Map` 分片（opt-in `NewShardedMap`，默认单分片）；health/trace/Prometheus（含 Histogram）/日志采样/benchstat 阈值/泄漏检测（B18c/B19b/B23 已实现）；NOTICE 中 pool 上游 tag/checksum 已于 B23 定稿（按本地项目代码处理，不声称上游 tag/checksum）。
- **仍需人工确认**：`BenchmarkWebSocketClientServerStop` 含每轮重建客户端与 goroutine 调度噪声，不承诺固定时间加速比（仅反映有界并发与 O(1) 索引结构变更）；`docs/performance/performance_optimization_analysis.md` 中优化前/后微基准为 N100 单机数据，生产网络端到端性能与 10k 真实连接 Stop/心跳压测需在目标环境复测。
- **2026-12-22 追加实施与当前状态（2026-12-24 收尾更新）**：Map/Pool opt-in 分片、状态归属切片（ReportQueue/OutboxQueue/budget.Claims/CloseResult/LocalBudget/serverstate）、删除 helper 收敛/只读快照/访问器、框架无关 HTTP、最小 Health API、限频日志 `logNow`、`protocol.EncodeFrame`、认证读截止时钟边界修正及第三轮缺陷修复已实施；截至 2026-12-24 后续 B16–B23 已收尾（owner 抽取与拆锁、多代池租约、回调控制、SpaceManager 单一数据源、字段/锁私有化、live Map 收紧、协议 v2 默认 `auto`/畸形帧默认 `strict`、TLS 热更新 opt-in + mTLS/SNI、gin/Kratos 根包移除、旧 Pool API/`SetTask` 移除、日志采样/限流、traceparent/Prometheus（含 Histogram）、Pool 锁采样、NOTICE 定稿），当前剩余仅范围外四项与发布流程项；完整清单见 [`remaining_plans_status.md`](../performance/remaining_plans_status.md)、[`remaining_batches_blockers.md`](remaining_batches_blockers.md) 与 [`v2_breaking_changes.md`](v2_breaking_changes.md)（原冻结/主版本项已解冻，重规划见 [`unfrozen_plans_replan.md`](unfrozen_plans_replan.md)；上两条“剩余/未实施/部分解决”为 2026-12-20 时点记录）。

