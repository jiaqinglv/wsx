# 当前设计问题审查报告

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：本报告为 **2026-12-19 第一轮审查历史快照（审查时 HEAD `74d7565`，历史基线）**，正文问题/建议/行号保持历史原样；文末“修复状态更新”亦为 2026-12-19/22 时点记录。截至 2026-12-24，后续 B1–B23 已收尾：公共字段/锁与 live Map 私有化/收紧（B20 S2）、`SpaceManager` 单一数据源（B20）、协议 v2/Codec/Legacy 与 V2-5 默认 `auto`/V2-6 默认 `strict`（B21/B22）、TLS 1.2+/`RequireTLS`+热更新 opt-in/mTLS-SNI（B21c）、gin/Kratos 根包类型与依赖移除（B21b）、旧 Pool API/`SetTask` 移除（V2-12）、状态归属 owner 与 ServerMutex 拆锁（B16）、traceparent/Prometheus（含 Histogram）/日志采样与限流（B18b/B18c）、健康检查与可观测/测试治理（B23）均已完成；`internal/lograte`/`internal/logsample` 已接入且默认关闭零包装；`NOTICE` 定稿、lockgraph 当时基线 76 节点 / 41 边 / 143 未解析（2026-12-31 当时 100 节点 / 56 边 / 157 未解析为历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。**仍保持范围外**：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单；**发布流程项**：生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)）。

- 日期：2026-12-19
- 审查对象：`github.com/jiaqinglv/wsx` 当前 HEAD（`74d7565`，含 `cf6f280`、`f876f94`）
- 审查方式：8 个专项只读子代理并行审查（架构与生命周期、并发与锁、空间领域模型、协议/错误/配置、安全与资源、connect/依赖/传输、性能与可观测性、测试与兼容性）
- 说明：本轮仅记录问题与建议，未修改代码；行号基于审查时的当前代码。

> 后续状态标注（2026-12-20）：本报告为第一轮审查历史快照（`HEAD 74d7565`），以下结论保持原样不改写。第二轮审查已基于后续快照（`HEAD 38ab78c` 及工作树）完成，详见 [`docs/design/design_issues_report_round2.md`](design_issues_report_round2.md)。第 6 节当时列出的“connect 自动重连”已在工作树新增实现，第二轮审查指出其仍存在状态机/回调/认证确认等问题；第三轮审查及后续修复批次（详见 [`docs/design/design_issues_report_round3.md`](design_issues_report_round3.md) 的“处理状态更新”与 [`docs/design/design_issues_report_round4.md`](design_issues_report_round4.md) 的第 11 节）已完成自动重连显式 `Start` 生命周期、回调 panic 隔离、关闭语义/超时/聚合错误、空认证/`NoAuth`、`CloseTimeout`/通知终态、真实 Ping/Pong、根包回调重入与资源/错误模型/空间一致性修复；2026-12-22 时点曾仍无 trace/Prometheus/通用日志采样（**截至 2026-12-24 已由 B18b/B18c 实现并接入 traceparent/Prometheus（含 Histogram）/`internal/logsample`/`internal/lograte`，默认关闭零包装**）；服务端 AUTH ack/会话恢复、每 IP 限流、严格 wss 默认、Origin 白名单仍为范围外/部署边界；最小 Health API、Map/Pool opt-in 分片、状态归属切片（含 `OutboxQueue`/`LocalBudget`/`EncodeFrame`）、SpaceManager 单一数据源（B20）、协议 v2 默认（B21/B22）等已实施/收尾；原冻结/暂缓/主版本项已于 2026-12-22 解冻并按 [`docs/design/unfrozen_plans_replan.md`](unfrozen_plans_replan.md) 统一重新规划（P0–P8，B16–B23 已完成）；完整汇总见 `docs/performance/remaining_plans_status.md` 与 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)。其余待办项修复状态以最终代码与测试为准。

## 0. 结论概览

整体重构方向（显式 Start/Stop、发送队列、默认同源校验、内部依赖本地化、100% 语句覆盖测试）是正确的，但设计上仍集中在以下高风险缺口：

1. 关闭/停止生命周期不可控，超时后状态与真实资源状态不一致。
2. 公共状态、锁、map、回调全部导出，并发不变量依赖调用方自律；Upgrade/Close/Listen/Space/FatherSpace 存在多个竞态窗口。
3. 默认安全策略（默认接受认证、无读空闲超时、无连接/速率上限、Origin/XFF/TLS 防护偏弱）不适合直接暴露到生产。
4. 发送队列有界策略、慢消费者、广播内存/吞吐与写协程容错仍不完整。
5. connect 模块上下文、关闭等待、重连、事件清理与日志体系不完整。
6. 协议帧无版本/长度设计，双套保活冲突，统一错误模型与配置项未真正落地。
7. `internal/pkg` 导出类型泄漏到公共 API、移植代码缺少许可/来源治理；测试为达成 100% 覆盖引入了全局可变测试钩子与白盒状态操纵。
8. 文档、提交粒度、CI 门禁、fuzz/benchmark/泄漏测试仍未达到设计文档描述的目标。

---

## 1. P0：高优先级设计问题

### 1.1 Stop/Close 生命周期不可控，超时语义失真

- **证据位置**：`server.go:588-625`、`client.go:413-445,594-638`、`server.go:600-624`、`client.go:586-594`、`client.go:586-650`、`server.go:497-516`
- **问题**：
  - `Server.Stop` 逐客户端串行同步调用 `Close`，忽略传入的 `ctx`；`Client.Close` 最多固定等待写协程 1 秒，且同步执行用户 `OnClosed`/`OnClose` 回调，无超时。N 个客户端最坏可阻塞 N 秒，慢/阻塞回调可导致 Stop 永久挂起。
  - `writeLoop` 关闭后通过 `drainSendQueue` 逐条排空队列，每条消息使用默认 10s `writeTimeout`；256 条队列最坏可阻塞极长时间。
  - Stop 的 `ctx` 超时后仍把状态置为 `Stopped`、关闭 `stopDone`、释放 `Task` 池并清空 `Spaces`，但后台读协程、写协程和回调可能仍在运行，形成“已停止但资源仍在访问”的状态。
  - 并发调用 `Client.Close` 时后来者看到 `CLOSEING` 直接返回 nil，Stop 可能误认为所有客户端已清理完成。
  - `closeInternal` 的 recover 吞掉 panic 后返回零值 nil，可能停在 `CLOSEING` 且未从 `clients`/空间移除，后续 Close 也无法再次清理。
  - `waitGroupWithContext` 超时后用于等待的 goroutine 可能永久泄漏。
- **建议**：
  - 将 `ctx` 贯穿 `Client.Close`/`Server.Stop`，对 writer 排空、回调等待统一使用剩余 deadline。
  - Close 使用“首个调用者清理，其他调用者等待完成”的状态机（完成信号 channel），Stop 等待全部 Close 真正结束。
  - 仅在资源/协程真正排空后进入 `Stopped`；超时保留可重试状态，不提前释放共享资源。
  - 用户回调提供超时/异步化策略，避免阻塞关闭主路径。

### 1.2 并发状态机存在真实竞态窗口

- **证据位置**：
  - `server.go:212-229`、`client.go:641-643`、`server.go:482-486`
  - `client.go:674-690`、`server.go:224-229,607-611`
  - `client.go:344-360`、`server.go:855-885`、`space.go:37-63,315-331`
  - `client.go:44-73`、`server.go:32-65`、`space.go:13-19`
  - `client.go:412-431`
- **问题**：
  - `Upgrade` 在 `ServerMutex` 内检查客户端未关闭后插入并 `Listen`，但 `Close` 不遵循同一锁协议；并发 `Close` 后仍可能重新插入已关闭客户端，且 `CheckHeartbeat` 遇到 `CLOSED` 只 Close 不 Delete，造成永久残留。
  - `Client.Listen` 无 `sync.Once`/状态校验：外部或 `OnConnect` 调用后 `Upgrade` 再次调用，会启动两个读协程读取同一 websocket 连接；`wg.Add` 可与 `Stop` 的 `Wait` 并发。
  - `FatherSpace` 由 `ServerMutex` 和 `Client.RWMutex` 两套不同锁保护；`DeleteSpace` 写 `child.FatherSpace=nil` 与 `exitSpaceLocked` 读取存在数据竞争。
  - `Client.Spaces` 与 `Space.Clients` 双数据源：Join/Exit/Delete 跨两把锁分步执行，非原子；并发 `DeleteSpace` + `JoinSpace` 可留下指向已删除空间/成员的悬挂关系。
  - `SpaceAuth` 回调虽移出锁，但 `Space.Join` 仍分两段写 `Space.Clients` 与 `Client.Spaces`，失败/关闭回滚只能部分修复；重复 Join 会重复执行 SpaceAuth。
  - 所有锁指针、状态字段、map、回调导出；外部可直接反转锁序（如持 `Client.RWMutex` 调 `GetClientStatus`）、绕过锁改 `Status/Conn/Spaces`、置空锁指针造成 panic；`Status` 被改回 `CONNECTED` 后再次 Close 会对已关闭 `closedCh` 二次 close。
  - `writeLoop` 没有 recover 且不在 `Server.wg` 跟踪范围内；写路径 panic 或写失败后连接可能保持 `CONNECTED`，后续发送持续入队直至队列满。
  - `Upgrade` 的 recover 仅记录日志不通知 `OnError`；`closeInternal`/`ClientConnect.Close` 的 recover 掩盖错误。
- **建议**：
  - 私有化状态/锁/map/回调，提供受控方法/只读快照；建立并文档化唯一锁顺序，禁止外部持锁调用库方法。
  - `Listen` 增加 once/状态保护并内部化；`wg.Add` 与停止状态切换共用同步屏障或使用自建计数器。
  - 引入统一 `SpaceManager` 作为成员关系单一写入口，`FatherSpace` 纳入同一锁域与显式父子规则。
  - 修复 `Upgrade`/`Close` 插入-删除的原子性；`writeLoop` 增加 recover 并统一走幂等关闭入口。

### 1.3 默认安全策略与资源防护不足

- **证据位置**：`server.go:728-734`、`client.go:780-792`、`client.go:789-791`、`server.go:337-343,711`、`server.go:179-190`、`server.go:95-106,135-147,689`、`space.go:74-96,132-165`、`server.go:193-209`
- **问题**：
  - 默认 `OnAuth` 不校验凭据直接 `SetAuth(true)`；已认证连接可重复 AUTH，不清理旧身份/空间；AUTH 回调返回错误只上报不关闭连接，可反复尝试直到超时。
  - 认证成功后清除读截止时间，之后没有读空闲超时；`IdleTimeout` 只存 `Server.TimeOut` 且被默认 `WriteTimeoutSeconds=10` 覆盖，实际未用于读路径；默认 `EnableHeartbeat=false` 时不启动保活，半开连接可长期占用 goroutine/FD/队列内存。
  - HTTP Server 未配置 ReadHeaderTimeout/IdleTimeout/MaxHeaderBytes。
  - 无总连接数、每 IP/用户连接数、握手/消息速率限制；Stop 逐连接串行关闭缺少有界并发策略。
  - 默认同源校验允许缺失 `Origin` 且只比较 Host 不校验 scheme；仅支持明文 `ws://`，无 TLS/wss 或可信 `X-Forwarded-Proto` 校验；自定义 `Upgrader.CheckOrigin` 非空时静默覆盖统一策略。
  - `TrustProxy` 无条件信任任意来源 `X-Forwarded-For` 最左值覆盖 `RemoteAddr`，可伪造 IP 绕过限流/审计；错误日志可能记录含认证信息的 err。
  - `OnConnect` 在升级 Handler 内同步执行，认证超时在 `OnConnect` 返回后才设置，慢回调可绕过认证超时并阻塞 goroutine。
  - `SpaceAuth` 仅加入时检查，权限撤销/过期不生效；未认证客户端可加入 `SpaceAuth==nil` 空间。
  - `EventMessage` 的 `event_name/message_id` 长度无上限，JSON 无严格字段/深度约束，入站无速率限制，出站无最大尺寸限制；队列满不断开慢消费者。
- **建议**：
  - 默认拒绝认证（显式 `DefaultAcceptAuth` 才放行），认证失败固定回滚关闭，禁止/重置重复认证。
  - 独立认证超时，配置 ReadHeaderTimeout/IdleTimeout；实现读空闲超时或服务端 WS Ping 探测。
  - 增加连接配额、每 IP/用户限制、速率限制；`Stop` 并发有界关闭。
  - 收紧 Origin（拒绝缺失/校验 scheme/白名单），支持 TLS/wss；`TrustProxy` 配置可信代理 CIDR 并从右向左解析；默认不记录敏感载荷。
  - 为事件字段/JSON 深度/出站大小设上限，队列满策略明确（断开/丢弃并记录指标）。

### 1.4 发送队列、背压与广播设计不完整

- **证据位置**：`client.go:85-93,362-405,413-445`、`space.go:99-213`、`connect/client.go:212-224,335-372,678-727`
- **问题**：
  - 队列满直接返回 `ErrSendQueueFull`，慢客户端不断开/不降级，业务可能收到不连续消息却仍在线；队列只按条数限制，`256 × 4MB` 理论可达约 1GB/连接。
  - `SendAllBytes/SendAllText` 仍逐客户端复制 payload；`SendAll` O(n) 顺序投递并累积 O(n) 错误切片；共享大 payload 被各连接队列长期持有。
  - `Space.SendAll` 向已满队列继续投递并反复报错，无慢消费者统计；广播调用线程可能是读协程，逐客户端投递会阻塞读路径。
  - `connect` 客户端没有发送队列与写 deadline，`WriteMessage` 持 `SendMutex` 无限阻塞时会卡死心跳和业务发送；心跳每轮 `NewTimer` 分配。
  - 写错误被归类为 `WS_READ_MESSAGE_ERROR`，读/写错误难区分。
- **建议**：
  - 队列增加按字节上限与显式背压策略（阻塞超时/丢弃/关闭慢连接），记录队列水位/丢帧指标并返回聚合广播结果。
  - `SendAllBytes/Text` 统一编码一次+只读共享 payload；物理分批或异步投递，返回成功/跳过/失败聚合结果。
  - connect 引入有界发送队列/写协程/写超时，心跳复用 ticker/timer 并在失败时关闭携带原因。

---

## 2. P1：中高优先级设计问题

### 2.1 connect 模块生命周期与协议能力不完整

- **证据位置**：`connect/client.go:57-90,316-332,374-481,635-727`、`connect/clientServer.go:33-79,114-185`
- **问题**：
  - 拨号未用 `DialContext`，ctx 只影响心跳，无法取消拨号或关闭读循环；ctx 取消后心跳退出但连接仍 `CONNECTED`。
  - `ClientConnect.Close` 不等待监听协程退出（仅 `WebSocketClientServer.Stop` 调 `wait`）；`Stop(ctx)` 忽略 ctx。
  - `Start` 每次重置 `stopped=false`/ctx，无明确状态机，可与 Stop 并发“复活”。
  - `NewClientConnect` 在锁外 Dial/认证，Stop 不等在途创建；在途连接可在 Stop 返回后完成握手和发送认证帧。
  - `bindCloseCallback` 通过覆盖导出 `OnClose` 注入移除逻辑，外部重赋值后客户端残留 `Clients`；事件表关闭不清理。
  - 无重连/退避机制；`SendAuthData` 单方面置 `IsAuth=true`，不等待服务端确认。
  - 事件系统双轨：固定回调字段 + `On/Off/Emit` map；`emit` 回调字段导出无锁读取。
  - `ClientConnect` 的 Task 参数/字段完全被忽略，`connect` 侧无释放约定。
- **建议**：引入明确状态机，`DialContext` 与 ctx 取消联动，`Close`/`Stop` 带超时回收读/写/心跳协程；内部关闭移除钩子与公开回调分离；补齐重连/认证确认协议；统一事件系统与清理；明确 Task/Dispatcher 生命周期。

### 2.2 协议、保活与错误模型未闭环

- **证据位置**：`message.go:9-67,123-126`、`client.go:251-267,768-813,897-925`、`event.go:4-8`、`error.go:21-207`、`space.go:216-296`、`server.go:921-929`
- **问题**：
  - 帧格式只有 4 字节 type + 裸 payload，无版本/flags/长度/校验/压缩，无法平滑演进；服务端 `SetReadLimit`（含 4 字节头）与 `NewClientMessageWithLimit`（仅 payload）上限口径不同，connect 客户端未用限制；`IsKnownMessageType` 未投入路由校验。
  - 双套保活冲突：gorilla `ReadMessage` 内部消费 Ping/Pong/Close 控制帧，`handleMessage` 中对应分支不可达；默认 PongHandler 不更新 `HeartbeatTime`；二进制 `PING` 不更新心跳而 `PONG` 更新，`HEARTBEAT` 又是一套语义。
  - `EventMessage.Data []byte` 经 JSON 隐式 base64，二进制/文本路径共享结构但线上契约未文档化；空 payload 在构造/发送 API 间规则不一致。
  - 统一 `Error` 基本只在 config 使用，多数代码返回临时字符串错误；旧错误类型无 `Unwrap/Is/As`；`GetType()` 都为 int32 存在跨类别同值碰撞；错误常量从 9/11 重编为 1.. 破坏既有数值兼容；`Space.GetClient` 缺失返回 `(nil,nil)`，`SendData` 与 `Send*` 状态/错误语义不一致。
- **建议**：协议头增加版本/长度/flags 并保留 LegacyCodec；统一服务端/客户端载荷限制口径与未知类型处理；统一保活方案并基于真实 gorilla 控制帧测试；明确 `EventMessage.Data` 线上编码；全面落地类型化错误并保留旧常量数值/别名兼容。

### 2.3 配置、公共 API 与文档契约不一致

- **证据位置**：`config.go:9-92`、`server.go:711-784`、`router.go:12-43`、`transport.go:22-74`、`README.md:49-58,137,314-328`、`server.go:628-629`
- **问题**：
  - `IdleTimeout` 实际无效、`EnableTextCustom` 全仓库无读取；`Validate` 不校验 `GoRoutineSize/BlockSize/ServerID`；`GoRoutineBlockSize` 含义被映射为 ants `MaxBlockingTasks` 而非队列大小；`LoadConfig` 未用 `DisallowUnknownFields`，拼写错误静默回落默认；`ApplyDefaults` 直接修改调用方配置且无法区分“缺省”与显式 0；无受控热更新。
  - README 仍称“默认允许所有跨域请求”“心跳检测自动运行”“idle_timeout 空闲断连”，与实现/配置表矛盾；新增导出 API 未录入文档；`GetClientWithId` 注释误写 `GetClientWithName`。
  - 核心包仍直接依赖并暴露 gin（`Server.Router`、`Upgrade(*gin.Context)`），未拆分 HTTP 适配层；`Transport` 仅注入握手 request context，`SetOperation` 未调用、`replyHeader` 无用、消息/出站链路未使用 Transport，`Endpoint` 硬编码 `ws://` 不支持 TLS。
  - `BinaryRouter.Events` 导出但锁私有，外部直接改 map 绕过并发保护；key 类型 uint32 与 ClientMessageType 不一致；`Use` 接受 nil；`SetOperation` 非 `*Transport` 时静默 no-op。
- **建议**：实现或移除 `IdleTimeout/EnableTextCustom`；补齐配置校验、严格 JSON 字段、不可变配置快照/受控更新；校订 README/API 文档；拆分 gin 适配层；完整实现 Transport 或删除该抽象；路由器私有化内部 map 并提供受控遍历/删除 API。

### 2.4 依赖分层、导出签名与内部包治理

- **证据位置**：`server.go:49,612-614,769-784`、`connect/client.go:29,62-74`、`connect/clientServer.go:20,114-118`、`internal/pkg/pool/pool.go:1-16,65-99,164-236`、`server.go:175,712-725`、`go.mod`、根目录 `LICENSE`
- **问题**：
  - `Server.Task`、`ClientConnect.Task`、`WebSocketClientServer.Task` 使用 `*internal/pkg/pool.Pool`：外部包因 Go internal 规则无法构造/传入该类型，导出 API 实质不可用；长连接已不使用该池但 `NewServer` 仍无条件创建，`Stop` 用不等待的 `Release()`，connect 侧从未释放。
  - `internal/pkg/{pool,idgen,crypto}` 移植代码仓库无 LICENSE/NOTICE、源文件无上游来源/版本/版权记录；`crypto` 生产代码无引用仅测试使用；`pool` 在 ants 非阻塞之上自建准入并在过载时 100ms `runtime.Gosched` 自旋重试，语义复杂。
  - `ServerID` 未校验 Snowflake Node 范围；`NextID()` 时钟回拨/序号耗尽静默返回 0；`NewUUIDString()` 熵源失败返回空串，升级/构造路径未检查错误。
  - 日志三轨：根包注入 `slog`，connect 使用 Kratos v3 全局 log，默认 `OnError` 使用 `fmt.Printf`；缺少统一 server_id/client_id/space/remote_addr 与指标/trace/健康检查。
- **建议**：移除无实际用途的池字段/参数，或定义公开 `Dispatcher` 接口并注入；补全许可证/来源记录并明确上游同步策略，删除无用 crypto；pool 取消忙等重试并明确阻塞/取消语义；校验 ServerID，使用 `NextIDWithError`/`NewUUIDStringWithError`；统一 logger 与观测接口，移除 `fmt.Printf`。

---

## 3. P2：测试设计与工程健康问题

### 3.1 测试钩子与 100% 覆盖率质量

- **证据位置**：`server.go:81-85`、`space.go:128-129`、`connect/client.go:56-59`、`internal/pkg/pool/pool.go:58-60`、`internal/pkg/idgen/snowflake.go:13`、`coverage_client_test.go`、`coverage_server_test.go`、`coverage_support_test.go`、`connect/coverage_test.go`、`internal/pkg/idgen/idgen_extra_test.go`
- **问题**：
  - 生产代码包含包级可变测试钩子（`listenTCP`、`checkHeartbeatHook`、`spaceJSONMarshal`、`dialWebSocket`、`newAntsPool`、`timeNowMillis`），测试直接改写且部分未用 `t.Cleanup`，并发（`t.Parallel`）或失败时会污染全局状态。
  - 100% 语句覆盖率依赖操纵私有状态/半初始化对象（`RWMutex=nil`、非法 `ClientStatus=99`、跳过 writer 的 `sendOnce.Do(func(){})` 等），未能替代分支/契约/并发/协议畸形输入验证；部分测试 `time.Sleep`/轮询/无超时 channel，存在 flaky 或挂死风险；`test/server_test.go` 依赖相对路径 fixture。
  - 缺少 fuzz 测试（帧解析、认证解析、消息分发）、benchmark、goleak/泄漏断言、CI 门禁（race/vet/gofmt/fuzz/coverage）。
- **建议**：将钩子改为 `ServerOption`/依赖注入（Listener、Dialer、Clock、Marshaller、Dispatcher），测试通过局部接口替身；所有阻塞等待加超时，关键并发路径使用 channel/条件同步而非 sleep；补充 fuzz/benchmark/泄漏检查与 CI 门禁；关键用例改为公开 API + 真实协议交互断言。

### 3.2 文档现状与提交历史

- **证据位置**：`README.md:49-58,137,314-328`、`docs/design/design_refactor_plan.md:248,252,256-274`、提交 `cf6f280`（648 files，+43375/-80626）、`f876f94`（1229 files，+1222/-453786）、`74d7565`（14 files，+5593）
- **问题**：
  - 设计文档 Phase 4/5 的 SpaceManager、Dispatcher 接口、gin 适配拆分、协议 v2、fuzz/benchmark/泄漏测试尚未实现；进度表述容易被理解为已全部落地。
  - 文档中“默认安全/自动心跳/空闲断连”等描述与实现不一致；README 仍引导直接写导出字段 `c.IsAuth=true`。
  - 提交粒度过大且混合机械 vendor 迁移、行为重构、测试与文档，不利于 `git bisect` 和按关注点回滚。
- **建议**：明确区分“代码已实现/手工验证/自动化门禁”，未完成 Phase 项显式标注；后续按主题拆分提交（依赖迁移/行为重构/测试补充/文档更新）；补充迁移与兼容说明。

---

## 4. 建议修复路线图

1. **生命周期与关闭可靠性**：重构 Stop/Close 状态机，ctx 贯穿，writer/回调纳入等待与超时，修复并发 Close 与 Stop 超时后状态错乱。
2. **并发不变量修复**：Upgrade/Close/Listen 原子性、SpaceManager 单一数据源、FatherSpace 锁域统一、状态/锁/回调私有化。
3. **安全默认值与资源上限**：默认拒绝认证、独立认证/读空闲超时、连接/IP/速率限制、Origin/TLS/TrustProxy 可信代理、事件/JSON/出站大小限制。
4. **背压与广播模型**：队列按字节限流与慢消费者策略、广播统一预编码与聚合结果、connect 发送队列/写超时。
5. **connect 生命周期与重连**：状态机、DialContext、关闭等待、认证确认、重连退避、事件统一与清理。
6. **协议/错误/配置/API 收口**：版本化帧格式、统一载荷限制、错误类型全面落地与数值兼容、配置实现或移除、README/API 文档校订、拆适配层/去 internal 类型泄漏。
7. **测试与工程门禁**：替换全局钩子为注入、补 fuzz/benchmark/goleak/CI、关键路径改公开契约测试、按主题整理提交记录。

---

## 5. 审查子代理覆盖范围

| 子代理 | 审查角度 | 主要输出 |
|--------|----------|----------|
| 1 | 整体架构与生命周期 | Stop/Close 超时、状态机、Task 池、回调路径 |
| 2 | 并发模型与锁 | 锁序、导出锁、Close/Send/Upgrade/Listen 竞态、回调并发 |
| 3 | 空间领域模型 | 双数据源、FatherSpace、SpaceAuth、广播语义、SpaceManager 缺口 |
| 4 | 协议/错误/配置/API | 帧格式、双套保活、错误模型、配置漂移、README 契约 |
| 5 | 安全与资源限制 | 默认认证、空闲/认证超时、Origin/TLS/XFF、连接/速率/事件限制 |
| 6 | connect/依赖/传输 | 拨号与取消、Stop 等待、事件包装、internal 类型泄漏、许可证/日志 |
| 7 | 性能/扩展性/可观测性 | 写队列/慢消费者、广播 O(n)、writer recover、Task 池空转、指标缺失 |
| 8 | 测试与兼容性 | 测试钩子、覆盖率质量、flaky、fuzz/CI 缺失、文档与提交粒度 |

---

## 6. 修复状态更新（2026-12-19）

后续提交已完成以下主要修复，详细实现见对应提交与最新设计文档：

- 生命周期与并发：`Stop` ctx 超时/可重试、有界并发关闭；`Client.Close` 并发等待与 panic 清理、writer 总排空超时/recover、`Listen` once、队列字节上限、空闲超时、真实 Ping/Pong 保活。
- 安全：默认认证改为拒绝（`default_accept_auth` 显式开启）、认证超时/连接上限/队列字节上限、HTTP 超时、重复认证关闭、`WRITE_MESSAGE_ERROR` 等错误分类。
- 空间：`Join` 原子化、`deleted` 标记、`clearFatherIf`、`DeleteClient` 双侧同步、广播共享 payload；`test` 增加并发与竞态用例。
- connect：`DialContext`、ctx 取消关闭连接、内部关闭 hook、`Stop(ctx)` 状态机、写超时、事件清理、`waitContext`。
- 工程：移除未使用 `internal/pkg/crypto`，补充 LICENSE/NOTICE、移植来源说明、fuzz/benchmark/CI；移除 `OnBLMessage`、`OnCustomizeMessage` 及 Customize 路由命名，统一为 `OnBinaryMessage`、`BinaryFn`、`BinaryRouter`。
- 文档与示例：更新 `README.md`、设计进度文档，新增 `example/basic`、`example/space`、`example/connect`。

仍待后续处理（2026-12-19 历史时点；截至 2026-12-24 上述除范围外项外均已落地：公共状态/锁/回调私有化 B16c/B20、SpaceManager 单一数据源 B20、协议版本化/Codec v2/Legacy 与 V2-5/V2-6 默认 B21/B22、TLS/wss 与可信代理解析 B21c/V2-8、统一指标/trace/健康检查 B18c/B23、connect 自动重连 B12 系列、日志体系统一 B18b/B18c；AUTH ACK/会话恢复、每 IP 限流、严格 wss 默认、Origin 白名单仍范围外）：公共状态/锁/回调私有化、完整 `SpaceManager` 单一数据源与父子级联语义、协议版本化/Codec v2、TLS/wss 与可信代理 CIDR、统一指标/trace/健康检查、connect 自动重连、日志体系完全统一等。

> 进展标注（2026-12-20，不改变上方历史结论）：`connect/reconnect.go`、`connect/reconnect_test.go`、`example/reconnect/` 与 README 自动重连章节已在工作树新增并持续修复；第二轮审查 [`docs/design/design_issues_report_round2.md`](design_issues_report_round2.md) 记录的问题状态与第三/四轮后续修复批次结果统一见 [`docs/design/design_issues_report_round3.md`](design_issues_report_round3.md) 的“处理状态更新”及 [`docs/design/design_issues_report_round4.md`](design_issues_report_round4.md) 第 11 节。已解决自动重连生命周期/回调隔离/显式关闭 `OnClose`/空认证语义/`NoAuth` 优先级/`CloseTimeout`/终态通知/真实 Ping-Pong、根包回调重入 `Stop`/`Stop(nil)`/`StopTimeout`/Stats/OnAuth 超时/错误模型高位码/`Map` 兼容/空间一致性/代理 fail-closed、pool FIFO/默认 1s 重试窗口/Nonblocking/Stats、CI benchmark smoke/自动 fuzz/无测试保护、示例 `AuthProvider`/动态房间名/真实广播、`test/index.html` 重连竞态与 Origin 说明/测试页与文档同步等；TLS/wss、可信代理 CIDR 与自动重连已实现。在第四轮报告基础上，2026-12-22 后续提交（`a1ca29e`/`920be12`）已追加实施 Map/Pool opt-in 分片、状态归属切片（ReportQueue/budget.Claims/CloseResult/Outbox/LocalBudget/serverstate）、删除 helper 收敛与只读快照/访问器、框架无关 HTTP、最小 Health API、限频日志 `logNow`、`protocol.EncodeFrame`、认证读截止时钟边界修正及第三轮缺陷修复。原冻结/暂缓/主版本项已于 2026-12-22 解冻并按 `docs/design/unfrozen_plans_replan.md` 统一重新规划（公共状态/锁/回调全面私有化、完整 `SpaceManager`、协议版本化/Codec v2/Legacy、gin/Kratos 拆分、trace/Prometheus/通用日志采样、`OnHandshake`/入站回调超时、`EnableTextCustom` 移除、可选性能/基准与测试治理项、公开零拷贝/帧池等均纳入 P0–P8）；服务端 AUTH ack/会话恢复、每 IP 限流/严格 wss 仍为范围外/部署边界。完整梳理见 `docs/performance/remaining_plans_status.md` 与 `docs/design/unfrozen_plans_replan.md`。上一轮该处的“尚不能视为完成”仅指第二轮审查时的实现状态，后续修复以最终代码与第三/四轮报告为准。
