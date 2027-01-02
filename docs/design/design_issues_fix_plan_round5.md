# 第五轮设计问题修改方案（Round 5 Fix Plan）

> 对应问题清单：[`design_issues_report_round5.md`](design_issues_report_round5.md)（2026-12-24，代码基线 `572fdbd`，文档提交 `f07fd24`）。
> 本方案只规划修改，不直接改代码；执行时按批次提交，每批独立通过门禁。

> **执行状态（2026-12-24，历史计划已完成）**：F1–F9 已按本方案修复并提交推送，测试与 `CHANGELOG.md`「第五轮设计问题修复」已记录；下方“执行清单与完成定义”勾选为事后回填，方案正文保留历史原样（2026-12-31 核对补注，未伪造未做项）。

## 0. 总体策略

- **顺序**：先 P1 正确性/安全/门禁，再 P2 生命周期与并发原语，最后 P3 清理与文档证据；同批次内按“核心修复 + 共享 helper → 回归测试 → 文档同步”三步走。
- **兼容性**：不改变已发布的默认策略结论（`protocol_version=auto` 优先 v2、`malformed_frame_policy=strict`、未认证控制帧 reject/1045、`space_manager_mode=manager`、其余 opt-in 保持关闭）；修复以收敛契约、消除竞态与 fail-open 为目标，涉及语义调整的项（如超限帧 lenient、`protocolErr`）需同步 README/CHANGELOG 与迁移说明。
- **每批门禁**：`gofmt`、`go vet ./...`、`go test ./...`、`go test -race`（改动模块）、`go test -tags ws_faultinject`（涉及故障注入/所有权/停止路径）、`go run scripts/releasecheck/main.go`、`go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`；涉及锁变化的批次需重新生成/更新 `lock_graph.json`。
- **批次提交**：每批一个 commit，commit message 标注批次号（如 `fix: F1 握手与回调安全边界`），便于回滚与评审核对。

## 1. 批次总览

| 批次 | 主题 | 覆盖问题（round5 编号） | 优先级 |
|---|---|---|---|
| F1 | 握手、回调与入口安全边界 | 1.1、2.2（OnHandshake panic/timeout）、2.6（checkSameOrigin、ReplyHeader、Health、根日志、logs sample）、2.4（gin Abort） | P1 |
| F2 | 配置与协议编解码契约 | 1.2、1.9、2.3 全部、2.4（RequireTLS/redact/auto 锁版本）、2.5（设置/错误码类） | P1/P2 |
| F3 | 关闭、停止与重连生命周期 | 1.3、1.4、1.5、1.6、2.2（stop_notify/reportCallbackGID/releaseStopCallback/invokeAuth/heartbeat）、2.4（beginCloseContext/writeAsyncFrame/CloseContext） | P1/P2 |
| F4 | 所有权发送、异步广播与 Space 一致性 | 2.1 全部、2.2（writeMessageWithDeadline/leaseHandedOff）、2.4（hbWaiters）、3.1（Join/空白名/父名快照） | P1/P2 |
| F5 | internal 并发原语与状态容器 | 2.5（registry/ConnState/lograte/broadcaststate/CloseResult/PayloadLease/local_budget/safecall/idgen）、2.6（callbackcontrol gate）、3.1（snowflake） | P2/P3 |
| F6 | TLS / 代理 / 日志脱敏深化 | 2.6（IPv4-mapped 代理前缀、TLS 重载/签名/MinVersion/Leaf、ReplyHeader 保留头，F1 已做入口部分） | P2 |
| F7 | 监控、门禁与工具链 | 1.7、1.8、2.7 全部、2.8（coverage/vulncheck/faultinject/CI/release.yml）、3.2（lockgraph/test/index.html/CI 加固） | P1/P2 |
| F8 | 测试稳定性与有效断言 | 2.8（耗时上界/Sleep 负断言/Dial 错误/allocs 门禁/慢消费者测试）、3.2（弱测试/共享状态） | P2/P3 |
| F9 | 文档、证据与索引同步 | 1.9（若 F2 完成后再统一）、2.9 全部、3.2（文档类） | P2/P3 |

依赖关系：F1 独立；F2 与 F1 无代码冲突可并行；F3 依赖 F2 的集中错误/配置 helper；F4 依赖 F3 的停止通知与写租约修复；F5 可并行；F6 依赖 F1 的入口改造点；F7 可与代码批次并行；F8 在 F3/F4 落地后补测试；F9 收尾并更新所有状态块。

## 2. 各批次修改方案

### F1：握手、回调与入口安全边界（P1）

**目标**：保证“先校验请求合法性，再消耗配额/执行用户回调”，回调异常 fail-closed，入口响应头不可被用户覆盖。

**涉及文件**：`server.go`、`callback_control.go`、`callback_context.go`、`internal/callbackcontrol/*`、`http.go`、`health.go`、`safe.go`、`internal/safecall/safe.go`、`internal/transport/transport.go`、`adapters/gin/gin.go`、`internal/logsample/logsample.go`。

**修改要点**：

1. **调整 `Server.Upgrade` 顺序**（`server.go:1410-1466`）：先执行请求方法/`Connection`/`Upgrade`/`Sec-WebSocket-*` 头与 `CheckOrigin` 的预校验（复用 gorilla `Upgrader` 的校验语义，不重复实现协议细节），通过后再做 `RequireTLS`、配额预占、`inFlight` 计数、`ensureTransport` 与 `OnHandshake`，最后 `up.Upgrade`；校验失败不预留配额、不触发回调。注意保持代理前缀/远程地址解析在 `CheckOrigin` 前完成。
2. **`OnHandshake` panic fail-closed**（`server.go:1451`、`callback_control.go:81-100`）：`runServerCallback` 返回的 panic 错误不得被 `_` 丢弃；默认/启用控制模式均转为错误并返回 503（不返回 101）；补充自定义错误码或使用现有回调错误分类。
3. **`OnHandshake` 超时后禁止继续写共享对象**（`callback_control.go:89-99`）：超时分支取消回调 context 并阻止后续写入；改造 `Transport` 握手头写入边界——回调只能操作独立 header 副本，超时后不合并该副本；若启用 `callbackcontrol`，等待回调退出或安全丢弃其结果。补充“慢回调超时后立即返回并反复请求”的压测。
4. **`checkSameOrigin` 严格化**（`server.go:779-789`）：解析 `Origin` URL，仅接受 `http/https/ws/wss`；拒绝空 Host、`null` Origin；比较时归一化默认端口并校验 Host（含可选白名单来源配置，保持默认同源语义）；补充 DNS rebinding 风格 Host/Origin 不一致用例。
5. **`ReplyHeader` 保留头过滤**（`server.go:1449-1466`、`transport.go:100-104`）：拷贝用户 header，剔除 `Sec-WebSocket-Accept`、`Upgrade`、`Connection`、`Sec-WebSocket-Protocol`、`Sec-WebSocket-Extensions` 等保留头及非法 header 名；保留控制字符过滤。
6. **健康检查端点加固**（`health.go:37-56`）：添加 `Cache-Control: no-store`、`X-Content-Type-Options: nosniff`；保持默认只返回最小状态（不新增敏感字段），文档说明是否需外置鉴权。
7. **根包日志脱敏**（`safe.go:16-22`、`internal/safecall/safe.go:25-44`）：复用 connect 的脱敏思路抽取公共 helper（或 internal/safecall 内部实现），对 err/panic 值做 URL/token/Authorization/Bearer 脱敏与长度截断，栈信息仅保留调试所需深度；避免把用户鉴权数据写入默认日志。
8. **日志采样抗洪泛**（`internal/logsample/logsample.go:127-130,206-217`）：采样 key 加入来源标识（或对安全/错误事件 `AlwaysKeep`），避免单一消息耗尽全部配额；有界状态上限保持。
9. **gin 适配器**（`adapters/gin/gin.go:16-24`）：升级完成后调用 `c.Abort()`，避免后续中间件写已劫持响应。

**测试**：新增 `fix_f1_handshake_security_test.go`（非法 Upgrade/Origin 不占配额不触发 OnHandshake、null Origin、panic/超时回调、保留响应头注入、健康头、日志脱敏断言、日志采样洪泛；原计划名 `handshake_security_test.go`，实际落地文件名为前者）；保留并更新现有 Origin/TLS/回调测试。

**验收**：非法请求不触发任何用户回调；配额计数在失败路径无泄漏；`OnHandshake` panic/超时返回 5xx；`go test -race` 覆盖相关用例通过；`lockgraph -check` 通过（无新增锁或已登记）。

### F2：配置与协议编解码契约（P1/P2）

**目标**：消除配置上限与 codec 硬上限矛盾，统一 v1/v2 默认化行为与错误分类。

**涉及文件**：`internal/config/config.go`、`internal/protocol/codec.go`、`version.go`、`detect.go`、`event.go`、`protocol_codec.go`、`connect/protocol.go`、`internal/apierror/error.go`、`server.go`（读上限）、`connect/client.go`（读上限）。

**修改要点**：

1. **统一 `max_message_size` 上限**：`Validate` 拒绝 `> internal/protocol.MaxFrameSize`（或导出可配置上限给 codec，首版选校验拒绝更简单安全）；保留 `>=4`；对 `ProtocolVersion` 为 `""`、`"auto"`、`"v2"` 均要求 `max_message_size >= 8`（0 表示默认值仍按默认配置计算）；`connect` 侧保持同一规则。
2. **auto 锁定后置**：`protocol_codec.go`/`connect/protocol.go` 首帧先尝试解码/校验，成功后再 `lockAutoInbound`；`DetectCodec` 对空帧、短于 v1 头长度、无法判定的帧返回未识别/错误而非默认 v1；出站 `validateOutboundFrame` 先校验帧再锁 v2，仅实际发送成功/入队帧参与版本锁定。补充空帧/短帧/类型 0 首帧用例与 v1/v2 互操作矩阵。
3. **lenient 超限帧语义**：明确方案——gorilla `SetReadLimit` 设为 `MaxMessageSize + 帧头/协议余量`（有界，例如 +64B），让超限帧进入 `handleMessage`/codec；strict 直接断开，lenient/default 按畸形帧策略丢弃/排空并上报。若评估认为放宽读上限内存风险不可接受，则反向调整 README/错误语义并明确“超限总是断链”，二选一在实现前由评审确认并在 CHANGELOG 记录。
4. **事件消息严格 UTF-8**：`ParseEventMessage` 解码前校验原始 JSON 字节 `utf8.Valid`，或对字段做原始字节扫描；非法 UTF-8 返回现有校验错误；补 `\xff` 字符串字段用例。
5. **`protocolErr` 语义统一**：根包与 connect 统一：显式 `v1` 之外的解码失败返回 `protocolErr=true`（按 malformed policy 处理）；同步根包 lenient/default 行为与 connect 一致；补双端同场景对照测试。
6. **配置错误码收敛**：为 `space_manager_mode`、`log_sample_*` 等新增/复用稳定 `ConfigErrorCode*` 并返回 `ErrConfigInvalid`；`errors.Is` 兼容现有错误；同步 README 的 1001 等说明（若代码改为专用码需更新文档表）。
7. **`*Error.GetCategory`**：为 `apierror.Error` 增加 `GetCategory()`；`BroadcastRecipientError.GetCategory` 优先 `errors.As` 到 `*Error`/分类接口；`ClassifyBroadcastError` 先按哨兵 `errors.Is` 精确分类再做文本兜底（从 F5/F2 移入统一在 F2 做，或留 F5 并登记依赖）。
8. **数值边界**：配置秒级/毫秒级字段增加合理上界，或转换处做溢出检查；`RequireTLS` 非法 URL 返回 `ErrConfigInvalid`；重连退避浮点转 Duration 前钳制到 `math.MaxInt64`。

**测试**：`internal/config` 增加边界测试（>4MB、auto+4..7、非法 URL、溢出）；`internal/protocol` 增加 UTF-8、auto 锁定失败后再成功、frame 超限；根包/connect 互操作矩阵与 `protocolErr` 对照；错误分类表测试。

**验收**：配置允许的 `max_message_size` 均可被 codec 接受；auto 下首帧非法不污染连接版本；双端默认配置互通矩阵通过；`fuzz` 用途目标在 `internal/protocol` 重新跑通。

### F3：关闭、停止与重连生命周期（P1/P2）

**目标**：关闭/停止/重连路径严格单次定型、无自等待、无泄漏。

**涉及文件**：`client.go`、`stop_notify.go`、`internal/stopnotify/*`、`heartbeat_index.go`、`internal/callbackcontrol/controller.go`、`router.go`、`connect/reconnect.go`、`connect/client.go`、`connect/clientServer.go`、`connect/async_send.go`、`connect/protocol.go`。

**修改要点**：

1. **Close finalize 串行化**（`client.go:3020-3023,2730`、`stop_notify.go:473-478`）：抽出单一关闭执行器（sync.Once/单飞状态机），保证 `OnClosed` 恰好一次且在其返回后才 `CommitFinalize`/关闭 `closeDone`；异步 worker 与同步路径共享该执行器；`releaseStopCallback` 与 `CommitFinalize` 顺序调整为先提交结果再释放槽位/关闭 `entry.done`。
2. **stop_notify stopping 状态**（`stop_notify.go:103-131,181-211,235-256,445-452,495-526`）：`admitStopCallback`/`submitStopTerminal`/懒创建 notifier 均检查 `stopping`；shutdown 后提交返回明确错误并立即释放资源；`prepareStopNotifier` 在锁内判定 stopped/stopping 后决定是否创建 worker；补“shutdown 后再调用 Stop/Close”用例。
3. **`reportCallbackGID` 改为 goroutine 集合或单派发**（`client.go:535,880-887`）：按多 gid 集合/计数器跟踪（或限制同一客户端 OnError 单路派发），避免互相覆盖与并发重入；补双 worker 并发的 `OnError` 回归测试。
4. **`invokeAuth` 竞态**（`client.go:3563-3591`）：发送结果前在锁内提交 `finished`；timeout 与完成通过同一临界区/状态机裁决；补 Fake clock 下临界窗口测试。
5. **心跳索引两处边界**（`heartbeat_index.go:1026-1038,1980-1986`）：pending 写回按 epoch 合并，不覆盖更新请求；`due` 分支即使并发新条目已插入也按最新状态决定是否关闭；补并发 `SetAuth`/到期扫描用例。
6. **reconnect 泄漏与 WaitGroup**（`connect/reconnect.go:403-414,496,1435-1437,1480-1483`、`connect/client.go:1560-1568`）：`reconnectWg.Add(1)` 移到发布 `current`/启动 loop 之前并在锁内校验 stopped；`stop()` 处理 `ErrCloseInProgress`（延迟/重试/移交关闭），会话 OnError 改由 reconnect notifier 派发；补异步 OnError 内 Close 用例。
7. **`ClientServer.Stop` 重入**（`connect/clientServer.go:163-189`）：把 `hasClientClosingByGIDLocked` 检查放到 waiting 分支前，重入直接返回明确错误/跳过自等待；补 OnClose 内重入 Stop 回归测试。
8. **connect `beginCloseContext`**（`connect/client.go:1356-1368,1378,1569-1580`）：先登记 `closingGID`、关闭 `closed` 通道，再锁外调用 onRelease；析构顺序保证回调内 Close 不阻塞 owner。
9. **`CloseContext` goroutine 泄漏**（`connect/reconnect.go:1496-1503`）：复用单次等待 channel/可取消等待（`wg.Wait` 包一层只启动一次）或改为状态轮询加 channel；补反复短超时调用用例。
10. **其余 connect 边界**：`writeAsyncFrame` panic 时以错误状态调用 `WriteDone`（`connect/async_send.go:889-900`）；异步日志/错误通知 goroutine 纳入生命周期或有界等待；`hbWaiters` 增加上限与预算（归 F4 也可）；`router` 零值加 once/锁、`BindServer` 状态检查与 Start 同锁（`router.go:32-43,120-141`）。

**测试**：新增/扩充关闭并发矩阵（同步/异步 Close、多个调用同时 OnClosed、OnClose 内 Stop/Close）、stop notifier shutdown 后提交、reconnect 并发 Close/Start、ClientServer.Stop 重入、Fake clock 超时窗口；使用 `goleakutil` 验证关闭后无残留 goroutine。

**验收**：`-race -count=3` 下关闭/重连矩阵稳定通过；`go test -tags ws_faultinject` 通过；无 goroutine 泄漏；每会话 OnClosed 恰好一次且结果完整。

### F4：所有权发送、异步广播与 Space 一致性（P1/P2）

**目标**：所有权移交无双重释放/UAF/泄漏，异步广播提交与 Stop 原子，Space 适配器无丢成员/无界引用。

**涉及文件**：`client.go`、`owned_payload.go`、`space_async.go`、`space_async_auth.go`、`space_adapter.go`、`space.go`、`internal/broadcaststate/*`、`internal/clientstate/*`。

**修改要点**：

1. **所有权写租约安全**（`client.go:2071-2086,2124-2133,1602-1609,1714-1727`）：`writeMessageWithDeadline`/`writeRawSyncOwned` 检查 `StartWrite()` 返回值，失败时跳过网络写并释放；使用 defer 保证 `WriteDone/Release` 在所有路径执行；入队成功立即置 `leaseHandedOff=true`，把 `faultpoint.Trigger` 移到移交完成之后或确保 defer 幂等；补中止后发送、panic 注入用例。
2. **`SendAllSpace*OwnedAsync` nil onRelease**（`space_async.go:354-427`）：`submitSpaceBroadcast` 增加显式 owned 标志（或用独立参数结构），`ownedOnRelease==nil` 且 `isRaw` 为 owned 时仍走 `ownedRaw` 并构造无回调 owner；同步 `onRelease` 恰好一次契约；补 nil 回调发送成功/失败用例。
3. **`task.hubTask` 竞态与提交/Stop 竞态**（`space_async.go:475,492,493-500,670-695,1383`）：构造 task 时绑定 `hubTask` 或用 `task.mu` 保护；`startWorkersLocked` 在 `h.mu` 内再次检查 `stoppingFlag`/stopped，与 `beginStop` 共用停止裁决；`DrainWithResult` 等路径加锁读取；补提交与 Stop 并发压测。
4. **Space 适配器**（`space_adapter.go:227-243,288-344,574-592,751-759`）：
   - 未注册同名 Space 代际判定改为按 `*Space` 指针独立 key（或明确禁止同名多指针并在创建处返回错误），消除读路径重建并清理另一空间成员。
   - `a.clients`/`a.spaces` 在成员关闭/空间删除路径删除条目，确保无强引用滞留；可用测试统计 map 长度。
   - `shadowEnabled` 增加 `SpaceManagerMode == shadow` 判定，避免默认/off 模式全量 `Validate()`。
5. **Space 方法一致性**（`space.go:1553,625-627,73-85,555-558,617-619,232-272,358-416`）：`SendData` 改用 `s.marshalJSON`；`Join` 按 `mapSpaceManagerError` 映射真实错误；空间名 `strings.TrimSpace` 校验非空；跨适配器父子关系统一按父空间所属适配器加锁或使用 Manager 原子解析名/键。
6. **`hbWaiters` 有界**（`connect/async_send.go:852-864`）：增加 waiter 上限并计入 Close 等待/超时预算，超限返回明确错误。

**测试**：`owned_send_*`/`space_async_*` 增加 nil onRelease、Stop 并发提交、task 字段竞态（`-race`）、适配器 map 长度/同名未注册 Space、空白空间名、Join 错误映射；faultinject 注入租约中止与提交路径 panic。

**验收**：`go test -race -tags ws_faultinject ./...` 关键套件通过；所有权用例在发送失败/取消/Stop/panic 下 `onRelease` 恰好一次；默认 manager 模式无每操作全量校验开销（基准/计数断言）。

### F5：internal 并发原语与状态容器（P2/P3）

**目标**：修正原语层的边界错误，降低上层竞态放大风险。

**涉及文件**：`internal/registry/registry.go`、`internal/clientstate/{conn_state,close_result,payload_lease,local_budget}.go`、`internal/lograte/lograte.go`、`internal/broadcaststate/hub.go`、`internal/callbackcontrol/gate.go`、`internal/safecall/safe.go`、`internal/pkg/idgen/snowflake.go`。

**修改要点**：

1. `registry.Register` 容量判定计入未决 reservations（或按预留扣减可用额度），补 cap=1 竞态用例。
2. `ConnState.SetAuthDeadline`：`!hasMono` 时清 `authDeadlineMonoSet`；deadline/rel/set 在锁内一次提交或使用版本快照，补并发读写测试。
3. `lograte`：重试时若 `nano < cur` 且 CAS 期间 `cur` 被并发推进，不得向后覆盖；区分真实回拨（可配置阈值）与并发竞争，补多 goroutine 同窗口单胜测试。
4. `broadcaststate.Reset`：存在活跃/残留认证时拒绝或保留计数；`finalizeLocked` 清空 `samples`。
5. `CloseResult.SetFirst` 增加 `recorded bool`，保证首个成功结果不被后续错误覆盖。
6. `PayloadLease.ForceAbort` 分离“abort 通知”与“最终完成等待”；`Wait` 在 InFlight 时仍等待 `WriteDone/Release`（或显式返回 aborted 状态），避免忙旋与误判；补超时/重试用例。
7. `LocalBudget` 使用 `cur > limit-size`/先校验 size，防溢出。
8. `callbackcontrol.Gate/Controller` 在授予锁内复检 ctx/stop；`safecall.Wait` 在 `ch` 就绪后复检 `ctx.Err()` 保持取消优先。
9. `idgen` 回拨等待累计截止时间/次数，持续偏慢或停滞返回 `ErrClockRollback` 而不是永久 sleep。

**测试**：`internal/...` 各包增加并发/边界单测，`-race` 运行；对 `lograte`/`PayloadLease`/`Gate` 用确定性同步（channel/Fake clock）替代 Sleep。

**验收**：上述包单测覆盖率保持/提升，`-race -count=3` 通过；无新增 goroutine 泄漏。

### F6：TLS / 代理 / 脱敏深化（P2/P3）

**目标**：补齐入口层之外的 TLS 与代理边界。

**涉及文件**：`tls_server.go`、`internal/config/config.go`（代理前缀）、`internal/traceparent`（如涉及）、`connect/safe.go`、`connect/client_tls.go`、根包日志 helper（F1 已建）。

**修改要点**：

1. **可信代理 IPv4-mapped 前缀**（`internal/config/config.go:557-563`）：`bits < 96` 直接报配置错误（或按显式 IPv6 语义解析，禁止夹到 0）；补 `::ffff:x/64` 拒绝用例。
2. **TLS 重载一致性**（`tls_server.go:175-199,242-265,139-161`）：`Start` 记录实际加载证书的内容签名，不用校验后磁盘签名；证书槽读写与 `ReloadTLSCert` 同持 `tlsReloadMu`；重载失败不记录坏签名或签名含内容哈希，恢复后能再次重试；复杂场景改为 `LoadX509KeyPair` 后 `Leaf` 深拷贝。
3. **TLS 最低版本与 Leaf 深拷贝**（`tls_server.go:66-68,88-96`、`internal/config/config.go:199-211`）：强制最低 TLS1.2（即使用户显式配置更低也拒绝或提升并记录警告，二者评审定）；Leaf 深拷贝 `Raw/Extensions` 或清空 Leaf 重新解析。
4. **connect TLS 校验**（`connect/safe.go:147-159`、`connect/client_tls.go:42-46`）：`RequireTLS` 下拒绝 `InsecureSkipVerify`、自定义 `VerifyPeerCertificate` 绕过语义（或文档明确允许清单）；非法 URL 返回配置错误。
5. **connect 脱敏链**（`connect/safe.go:91,128-137`、`connect/client.go:233-244`）：补 Authorization/Bearer/冒号/编码形式规则；审计 `Unwrap` 暴露原文的调用方，改为脱敏错误包装，不向调用方返回未脱敏链（兼容性风险需在 CHANGELOG 说明）。

**测试**：`tls_reload_test.go`、`tls_mtls_sni_test.go`、`internal/config` 代理前缀、connect `require_tls_test.go`/脱敏用例扩充；增加证书替换/删除/重载失败恢复用例。

**验收**：Reload 与 Start 并发无旧证书覆盖；弱 TLS 配置被拒绝；RequireTLS 无法通过客户端选项绕过；代理前缀边界用例通过。

### F7：监控、门禁与工具链（P1/P2）

**目标**：让门禁真正能发现回归，指标并发一致。

**涉及文件**：`prometheus/histogram.go`、`.github/workflows/{ci,nightly,release}.yml`、`scripts/releasecheck/main.go`、`internal/lockgraph/*`、`scripts/lockgraph/main.go`、`docs/design/lock_graph.json`。

**修改要点**：

1. **Histogram 原子快照**：`Observe` 与导出统一更新/读取顺序，或加最小开销的锁/序列号（如双 `atomic` 版本或 RWMutex）；确保导出满足桶累计 ≤ `+Inf`/`_count`、`sum` 与 `count` 一致；补并发导出不变式测试。
2. **CI fuzz 全包枚举**：`ci.yml`/`nightly.yml` 改为 `go list ./...` 动态枚举含 Fuzz 目标的包（至少覆盖 `internal/protocol`、`internal/traceparent`），保留 root 必须有目标的断言。
3. **泄漏门禁**：关键生命周期测试（root Close/Stop、space async、pool、connect/reconnect）接入 `goleakutil.VerifyNone`；leak job 断言匹配测试数 >0，避免改名空过。
4. **契约门禁**：`releasecheck.checkContractTests` 使用 `go test -json -run ...` 断言每个前缀至少一个 PASS，覆盖 `internal/apierror` 同名测试。
5. **`releasecheck` 增加 `go.mod/go.sum` 未修改校验**（`git diff --exit-code -- go.mod go.sum`，支持 `-base` 范围）；同步 `checkGoMod` 说明。
6. **`vulncheck` 异常退出失败**：区分“发现漏洞（退出码 3）”与工具/网络/编译错误（其他非 0 一律失败）；`release.yml` 补 lockgraph/coverage/leak/govuln 或通过 `needs` 串行依赖 `ci.yml`。
7. **lockgraph 加固**：`analyzeFuncLit` 继承父 held 或记录 unresolved；跨函数调用传播锁摘要/无法解析持锁时记录 unresolved；`Check` 要求 `Order` 覆盖全部 baseNodes；`main.go` 基于 `-root` 解析 baseline 路径、读取失败显式报错；`connect` 已纳入默认扫描范围并刷新基线（**已完成，2026-12-31 `e24faca`**：当时基线 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析），新增 connect 14 项保守 unresolved；`adapters` 纳入与否仍为可选评估项，需评审成本）。
8. **CI 治理**：添加 concurrency 取消旧构建、分支过滤；actions 评估/锁定 SHA；记录依赖陈旧项升级计划（gin/validator 等以兼容性测试为前提）。

**测试**：`prometheus` 并发测试；`internal/lockgraph` 新增闭包/跨函数/多文件夹具测试；`releasecheck` 单测或脚本级用例（注入修改的 go.mod/删除契约测试验证门禁失败）；本地跑通 CI 等效命令。

**验收**：故意删测试/改 go.mod/fuzz 目标失败场景下门禁确实失败；`lockgraph -check` 新基线通过；release workflow 无法在 CI 失败时发布。

### F8：测试稳定性与有效断言（P2/P3）

**目标**：消除 flaky 与空断言，使测试能真实覆盖关键分支。

**涉及文件**：根包/connect/`test/` 相关 `*_test.go`、`testdata/bench/*`。

**修改要点**：

1. **耗时/Sleep 替换**：`round6_root_safety_test.go`、`client_design_test.go`、`round2_test.go`、`stop_notify_edge_test.go`、`round4_core_test.go`、`callback_control_test.go` 等改为 channel/条件等待/Fake clock 同步；无法同步的外部行为放宽上界或独立慢测任务。
2. **空断言测试补语义断言**：`client_design_test.go:950`、`space_async_cover2_test.go:164`、`space_round6_test.go:157`；`connect/reconnect_test.go:582` 补断言与超时。
3. **Dial 错误检查**：`coverage_server_test.go:1249` 等改为断言 `err` 并检查目标状态。
4. **allocs 门禁**：基线生成/对比改为取稳定最大值或 `-count>=3` 同环境重生成 `testdata/bench/` 基线，标注 Go 版本/commit 漂移处理。
5. **故障注入覆盖**：为关闭/停止、重连、协议切换、所有权释放关键错误路径增加 `faultpoint` 注入用例，纳入 `-tags ws_faultinject` 门禁。
6. **慢消费者测试**：`test/server_test.go` 调整 `MaxQueuedBytes`/`SendQueueSize` 使写入真正触发 `ErrSendQueueFull`，断言隔离与健康连接存活。
7. **覆盖率空转**：coverage job 要求断言型测试覆盖关键包，避免仅为覆盖率增加无断言调用。

**验收**：`go test -race -count=3 ./...`（CI 资源允许范围内）无 flaky；删除关键断言的变异测试能被发现；faultinject 套件覆盖新增路径。

### F9：文档、证据与索引同步（P2/P3）

**目标**：文档与代码/证据一致，不再夸大完成度或引用过期 API。

**涉及文件**：`README.md`、`CHANGELOG.md`、`docs/README.md`、`docs/design/*.md`、`docs/performance/*.md`、`testdata/bench/*`、`profiles/MANIFEST.txt`、`NOTICE`、`internal/pkg/idgen/*.go` 注释、`test/index.html`。

**修改要点**：

1. 按 F1/F2 结果更新 README 帧结构（v1/v2 头分述、默认 auto 优先 v2）、心跳示例、未认证策略默认值精确表述（`""` 等价 `reject`）。
2. 删除/更新已移除 Pool API 描述（`Tune` → `TuneContext`，旧 `Submit/Run` 令牌说明）；更新“心跳索引/Map/Pool 分片默认化待评审”等过期建议为 B22 结论。
3. 收敛“残余仅范围外四项与发布流程项”表述：把 `p6_profiling.md` 的 `Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审等明确列为待办或归入发布流程，同步 `docs/performance/remaining_plans_status.md`、`defaultization_evidence.md`、`docs/README.md` 状态块。
4. 证据基线统一：修正 `testdata/bench/b22-*/b19b-shadow-*`、`profiles/MANIFEST.txt` 的 HEAD/未提交说明，或更新 `p6_profiling.md`/`defaultization_evidence.md` 为实际采集状态（二者以真实记录为准，不修改证据原始数据）。
5. `prometheus.Histogram` 统一表述为独立 opt-in 包、未接入根包/connect；`idgen` 注释/文档按 NOTICE 撤回 Kratos 来源声明；基线表述区分代码基线 `572fdbd` 与文档提交 `f07fd24`；README 示例标注“示例非默认”。
6. `test/index.html` `type: 2` 与注释/服务端 `ClientType` 对齐。
7. 在 `docs/README.md` 索引中加入本方案与第五轮报告；修复完成后回填各报告状态（遵循既有“历史时点记录 + 顶部当前状态”格式）。

**验收**：`go run scripts/releasecheck/main.go` 通过；README/索引行号、命令、默认值与代码/grep 核对一致；不存在已移除 API 的现在时描述。

## 3. 风险与回滚

| 项 | 风险 | 缓解/回滚 |
|---|---|---|
| F1 握手顺序调整 | 代理场景/CheckOrigin 语义变化 | 保留现有 Origin 测试与代理前缀测试；新增用例先红灯后绿灯；单 commit 可回滚 |
| F2 超限帧 lenient 与 `protocolErr` | 行为语义变化影响兼容 | 先评审确认方案，CHANGELOG 记录迁移；保留 strict 默认；增加 v1/v2 双端互操作矩阵 |
| F2 `max_message_size` 上限校验 | 已有部署配置 >4MB 启动失败 | CHANGELOG/README 明确上限与迁移；如产品需要 >4MB，改走“上限传入 codec”设计而非硬拒绝 |
| F3 关闭单飞与 notifier stopping | 关闭回调时序变化 | 断言每会话回调恰好一次；race/faultinject 全跑；出问题按批次回滚 |
| F4 Space 未注册 key 机制 | 未注册同名 Space 行为调整 | 新增多指针测试；必要时先禁用同名多指针并给明确错误 |
| F6 RequireTLS 拒绝自定义校验 | 自定义 TLS 场景被拒 | 文档说明安全边界；如确需自定义，仅允许显式白名单选项并在 CHANGELOG 记录 |
| F7 lockgraph 范围扩大 | 基线节点大量增加、门禁可能先红 | 先修扫描规则再重新生成基线，单独 commit 审核变更 |
| F9 文档历史记录 | 改动历史报告正文违背“历史时点”约定 | 只更新顶部状态块/索引，历史正文保持原样 |

## 4. 执行清单与完成定义

- [x] F1 握手/回调/入口安全边界 + 回归测试
- [x] F2 配置/协议契约 + 双端互操作测试
- [x] F3 关闭/停止/重连生命周期 + leak/race 验证
- [x] F4 所有权/异步广播/Space 一致性 + faultinject 验证
- [x] F5 internal 并发原语 + 单测/race
- [x] F6 TLS/代理/脱敏深化 + 用例
- [x] F7 监控/门禁/工具链加固 + 变异验证
- [x] F8 测试稳定性与断言补齐
- [x] F9 文档/证据/索引同步
- [x] 全量门禁：`gofmt`、`go vet ./...`、`go test ./...`、`go test -race`、`-tags ws_faultinject`、`releasecheck`、`lockgraph -check`
- [x] 在 `design_issues_report_round5.md` 顶部追加修复状态与提交映射
