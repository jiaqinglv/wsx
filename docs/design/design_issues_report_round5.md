# 当前设计问题审查报告（第五轮）

> **修复状态（2026-12-24，已按 F1–F9 修复，已提交推送并随 v2.0.0 版本记录定稿；**历史口径**：当时记录为“发布标签 `v2.0.0` 已准备”，但仓库实际无 `v2.0.0`/`v2.1.0` 正式 tag，仅 `v2.1.0-gatecheck-20261229*` gatecheck tags 与 `v2.2.0`/`v2.2.1`）**：本报告所列问题已按 [`design_issues_fix_plan_round5.md`](design_issues_fix_plan_round5.md) 的 F1–F9 批次完成修复（F1 握手/回调/入口安全、F2 配置/协议契约、F3 关闭/停止/重连、F4 所有权/异步广播/Space、F5 internal 并发原语、F6 TLS/代理/脱敏、F7 监控/门禁/工具链、F8 测试稳定性、F9 文档/证据/索引）；修复已提交并推送，v2.0.0 版本/日期已定稿；2026-12-31 当时 lockgraph 基线 100 节点 / 56 边 / 157 未解析为历史（当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析；2026-12-24 当时为 76 节点 / 41 边 / 143 未解析；`unresolved` 为新增跨函数/泛型调用保守标记，用于人工复核，不再声称 0 未解析）。**待办/发布流程项（2026-12-24 历史时点清单）**：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff；范围外四项不变。**2026-12-29 后续状态**：前五项（评估/专项 profile 本地补证/Map.Range 回滚演练/ubuntu 基线）已关闭或补齐；仍待外部项为生产长期 shadow、部署侧真实 mTLS/SNI 长稳、正式独立评审签核（详见 `remaining_batches_blockers.md` 顶部注记）。以下审查时状态与第 0–4 节正文为历史记录，保持原样。

> **审查时状态（2026-12-24，代码基线 `572fdbd`，文档提交 `f07fd24`）**：本轮为 **只读审查记录**，未修改任何业务代码；所有问题均为待处理项。审查时 `go vet ./...` 无输出，`scripts/releasecheck` 与 lockgraph `-check`（76 节点 / 20 边 / 0 未解析）通过。

- 日期：2026-12-24
- 审查快照：`HEAD = f07fd24`（代码基线 `572fdbd`，B16–B23 已完成）
- 审查方式：10 个只读子代理并行审查（服务端/空间核心、根包客户端/回调/所有权、协议/编解码/默认化、connect 与适配器、internal 并发原语、TLS/HTTP/安全、prometheus/example/test/scripts、文档与实现一致性、测试与 CI 门禁、跨模块边界鲁棒性）
- 说明：行号基于审查时工作树；`design_issues_report_round4.md` 及更早报告为历史时点记录，本轮只记录当前仍存在或新发现的问题；标注“多代理确认”的条目由 2 个以上子代理独立报告
- 修改方案：见 [`design_issues_fix_plan_round5.md`](design_issues_fix_plan_round5.md)（F1–F9 批次与验收/回滚）

## 0. 结论概览

本轮共汇总去重后约 70 条：P1 9 条、P2 约 25 条、P3 约 30 条。主要风险集中在：

1. **握手/安全边界顺序错误**：配额预占与 `OnHandshake` 早于握手头/Origin 校验，回调 panic 被吞并放行 101，Origin 校验与代理前缀解析存在绕过。
2. **配置与编解码契约冲突**：`max_message_size` 允许超过 codec 固定 4MB 上限、默认 `auto` 允许 `4..7` 导致 v2（8 字节头）必失败、lenient 实际被 `SetReadLimit` 提前断链、事件消息非法 UTF-8 被替换后接受。
3. **关闭/重连生命周期竞态**：异步与同步 Close 的 finalize 竞争丢失 `OnClosed` 结果；connect 在异步 OnError 内 Close 泄漏连接、`ClientServer.Stop` 重入自等待、reconnect `WaitGroup.Add` 晚于发布。
4. **并发原语边界缺陷**：registry 容量忽略 reservations、`ConnState` 认证 deadline 残留 mono 标志、lograte 并发乱序误判回拨、广播 Reset 清空活跃认证计数、`PayloadLease.ForceAbort` 过早关闭等待。
5. **门禁形同虚设**：CI 遗漏 `internal/protocol`/`internal/traceparent` 的 fuzz 目标；泄漏门禁仅 1 个测试真正接入；契约测试零匹配仍通过；`vulncheck` 异常退出仍绿；`releasecheck` 不校验已修改的 `go.mod/go.sum`；lockgraph 漏闭包与跨函数锁传播。
6. **文档与证据不一致**：README 帧结构仍写 4 字节头（默认 v2 为 8 字节）、仍描述已移除 Pool API；证据文件头 `HEAD=a7528e0+未提交` 与文档 `572fdbd` 矛盾；“残余仅范围外四项”漏列专项 profile/评审项；`idgen` 来源注释与 NOTICE 矛盾。

---

## 1. P1：高优先问题

### 1.1 握手配额预占与 `OnHandshake` 早于握手校验

- **证据**：`server.go:1410-1466`（配额预占 1414、`OnHandshake` 1451、`up.Upgrade` 1466 内才校验方法/Connection/Sec-WebSocket-*/CheckOrigin）
- **问题**：任意带 `Upgrade: x` 的请求或跨域页面即可触发 `OnHandshake` 副作用并占用连接配额/inFlight，恶意请求可耗尽配额。
- **建议**：先完成握手头与 Origin 校验，再预占配额与执行回调。

### 1.2 `max_message_size` 与 codec 固定 4MB 上限冲突（多代理确认）

- **证据**：`internal/config/config.go:393-405`、`internal/protocol/codec.go:35,82,101`、`internal/protocol/version.go:63,97`、`protocol_codec.go:154`、`connect/protocol.go:169`
- **问题**：配置只校验 `>=4`，编解码始终按 `MaxFrameSize=4MB` 拒绝。`MaxMessageSize=6MB` 时 5MB 帧报 `exceeds limit 4194304` 并断连。
- **建议**：校验上限 `<= MaxFrameSize`，或把配置上限传入 codec。

### 1.3 异步/同步 Close 并发丢失 `OnClosed` 结果

- **证据**：`client.go:3020-3023,2730`、`stop_notify.go:473-478`
- **问题**：`closeNotified` CAS 只阻止重复执行 `OnClosed`，不阻止另一路径提前 `finalizeCloseOutcome`；若异步 worker 先 finalize，会在同步路径 `OnClosed` 返回前关闭 `closeDone`，错误/panic 丢失。
- **建议**：`OnClosed` 执行与 finalize 严格串行（共享单飞执行器），仅由真正结束的那条路径 finalize。

### 1.4 重连异步 `OnError` 回调内 `Close` 导致资源泄漏

- **证据**：`connect/reconnect.go:496,1435-1437`、`connect/client.go:1560-1568`
- **问题**：`stop()` 调 `current.Close()` 时命中 `asyncNotifyGID` 返回 `ErrCloseInProgress`，错误被忽略，底层连接、单写 worker、读循环均未关闭。
- **建议**：检测 `ErrCloseInProgress` 后延迟/重试关闭，或让会话 `OnError` 经 reconnect notifier 派发。

### 1.5 `ClientServer.Stop` 在 `OnClose` 内重入自等待死锁

- **证据**：`connect/clientServer.go:163-189`
- **问题**：Stop 已执行时，非 Stop-worker 的 OnClose 回调重入 Stop 会等待 `stopDone`；Stop#1 的 `closeTrackedClients` 正等待该 client 的 `closeDone`，而 `closeDone` 等待 OnClose 返回，卡死至默认 10s/CloseTimeout。
- **建议**：将 `hasClientClosingByGIDLocked` 检查提前到 waiting 分支之前。

### 1.6 reconnect `WaitGroup.Add` 晚于发布 `current`

- **证据**：`connect/reconnect.go:403-414,1480-1483`
- **问题**：`doStart` 先 `adoptSession` 发布 `current` 再 `reconnectWg.Add(1)`；并发 Close 或 ctx 取消时 `Wait` 以 0 计数开始等待，可触发 WaitGroup misuse panic 或 Close 提前返回并残留 reconnectLoop。
- **建议**：发布 `current`/`Listen` 前完成 `Add`，并在锁内校验 stopped。

### 1.7 CI fuzz 门禁漏跑

- **证据**：`.github/workflows/ci.yml`、`nightly.yml` 只枚举 `. ./connect ./internal/pkg/pool`
- **问题**：`internal/protocol`（3 个）与 `internal/traceparent`（1 个）的 Fuzz 目标从未执行。
- **建议**：按 `go list ./...` 枚举全部包 Fuzz 目标。

### 1.8 泄漏门禁与契约测试门禁可空过

- **证据**：`ci.yml` leak job（只跑 `Test.*(Leak|Goroutine|Goleak)`，全库仅 `space_async_test.go:325` 调用 `goleakutil`）、`scripts/releasecheck/main.go` `checkContractTests`
- **问题**：生命周期路径普遍无泄漏检查；契约测试被删/改名后零匹配，`go test` 仍返回 0，且未覆盖 `internal/apierror` 同名测试。
- **建议**：关键生命周期接入 `VerifyNone` 并断言匹配测试数 >0；契约门禁使用 `-json` 断言每个前缀至少一个 PASS。

### 1.9 README 帧结构文档与默认 v2 矛盾

- **证据**：`README.md:362-401`（第 406 行心跳示例仍写 4 字节帧）、`internal/protocol/version.go:7-14`、`client.go:2224`、`space.go:1557`、`connect/client.go:1126`
- **问题**：文档称二进制帧“统一 4 字节头”，实际默认 `protocol_version="auto"` 优先 8 字节 v2 头。
- **建议**：按 v1/v2 分述并标注默认 v2。

---

## 2. P2：模块问题

### 2.1 服务端 / Space / 适配器

- **未注册同名 Space 互相重置成员** — `space_adapter.go:331-343,751-759`：未注册 Space 共用同一 namespace；存在两个同名指针时，对旧指针的读/操作判定“新代”，`DeleteSpace` 清理另一空间成员 `spaceRefs` 并重建空空间，导致成员静默丢失。建议按指针独立 key 或禁止同名多指针并存。
- **适配器强引用表无界增长** — `space_adapter.go:288,344,427,480,574-592`：`a.clients`/`a.spaces` 只写不删，已关闭 Client/已删除 Space 永久驻留。建议删除路径同步清理或改用弱引用。
- **`manager`/`off` 模式仍每操作全量校验** — `space_adapter.go:227-243`：`shadowEnabled` 未检查 `SpaceManagerMode`，默认模式下每次 Join/Exit/Delete/广播/Close 均 O(总状态) `manager.Validate()`。建议仅 `shadow` 模式门控。
- **异步所有权发送传 `nil onRelease` 被误报** — `space_async.go:369-375,406-427`（多代理确认）：`SendAllSpaceBytesOwnedAsync/TextOwnedAsync(..., data, nil)` 落入 `rawData` 空路径返回 `ErrInvalidMessage`，与同步版及 README 允许 nil 的说明不一致。建议用显式 owned 标志区分。
- **`task.hubTask` 并发读写** — `space_async.go:492,1383`：`SubmitWithValue` 暴露 task 后才无锁写 `task.hubTask`，并发收敛/删除路径会无锁读。建议提交前绑定或用 `task.mu`。
- **`Space.SendData` 忽略实例 JSON 编码器** — `space.go:1553`：使用 `json.Marshal` 而非 `s.marshalJSON`，与广播/异步路径不一致。
- **Stop 与提交竞态** — `space_async.go:475,493-500,670-695`：提交通过 `stoppingFlag` 检查后被挂起，Stop 完成 `Drain`/`waitWorkers` 后提交再启动 worker。建议 `h.mu` 内二次检查 stopping。

### 2.2 根包客户端 / 回调 / 停止

- **`stop_notify` 关闭后仍可入队/懒建泄漏** — `stop_notify.go:103-131,181-211,235-256,445-452,495-526`：`admitStopCallback/submitStopTerminal` 不检查 `stopping`，任务滞留且等待方只能超时；`prepareStopNotifier` 只判断 stopped，shutdown 后懒建的新 notifier worker 永不退出。
- **`reportCallbackGID` 单值原子竞争** — `client.go:535,880-887`、`stop_notify.go:482-488`：异步通知 worker 与 ReportQueue worker 并发执行同一客户端 `OnError` 时互相覆盖/清零 gid，重入抑制失效，可能并发触发 `OnError`。建议按 goroutine 集合跟踪。
- **`OnHandshake` 超时残留回调写共享对象** — `callback_control.go:89-99`：超时返回 `ErrTimeout` 后回调 goroutine 继续运行并写 `tr.ReplyHeader()`/使用 `req`，HTTP 处理返回后并发访问。建议超时后取消并等待，或拷贝 header 禁止写共享对象。
- **`OnHandshake` panic 被吞并放行 101** — `server.go:1451`、`callback_control.go:81-100`：`runServerCallback` 的 panic 错误被 `_` 丢弃，默认/启用控制模式均放行，鉴权场景 fail-open。建议转错误并中止升级。
- **`writeMessageWithDeadline` 忽略 `StartWrite()` 失败（UAF）** — `client.go:2071-2086,2124-2133`：租约中止/释放后仍写已归还复用的 data；同步路径 panic 还使租约停在 InFlight、`onRelease` 永不触发。建议检查返回值并 defer 保证 `WriteDone/Release`。
- **`leaseHandedOff` panic 窗口** — `client.go:1602-1609,1714-1727`：入队成功后、置位前存在 `faultpoint.Trigger`，panic 时 defer 释放已移交 payload。建议入队成功立即置位。
- **`cbErr` 与 `panicErr` 并存只上报前者** — `client.go:2592-2601`。
- **`releaseStopCallback` 早于 `CommitFinalize`** — `stop_notify.go:259-290`、`client.go:2583-2610`：等待 `entry.done` 的一方可能观察到“已 finalize”却拿不到结果。
- **`invokeAuth` 超时竞态** — `client.go:3563-3591`：结果已发送但 `finished` 未置位时定时器触发，误记 timeout/提前释放槽位，返回超时但认证实际成功。
- **`router` 零值并发与 `BindServer` 约束窗口** — `router.go:32-43,120-141`：零值 `BinaryRouter{}` 并发 `Use` 未加锁初始化；`BindServer` 先查状态后锁，可在 Start 完成后绑定。
- **心跳索引边界** — `heartbeat_index.go:1026-1038`（`drainPendingAuthRearms` TryLock 失败覆盖新 epoch 请求）、`heartbeat_index.go:1980-1986`（`due` 分支因新条目已存在返回 false 被跳过关闭）。
- **`ClassifyBroadcastError` 子串误分类** — `internal/apierror/error.go:676-701`：先按 `"deleted"/"auth"/"write"` 子串匹配，可能把其他关闭/取消错误误分类。建议先 `errors.Is` 哨兵，再文本兜底。

### 2.3 协议 / 编解码 / 配置

- **auto 在校验前永久锁 v1** — `protocol_codec.go:185-198`、`connect/protocol.go:203-216`、`internal/protocol/detect.go:22-24`：空帧、短帧、类型 0 均被 `DetectCodec` 判为 v1 并立即 `lockAutoInbound`；auto+lenient 首帧非法后连接永久锁 v1。建议校验成功后再提交锁定。
- **`auto`/`""` 未限制 `max_message_size >= 8`** — `internal/config/config.go:403`、`connect/protocol.go:242`（多代理确认）：仅显式 `v2` 校验，默认 auto 锁 v2，`4..7` 通过校验后首个 v2 帧（含心跳 8B）即报错/断连。建议 `""/auto/v2` 一律要求 `>=8`。
- **lenient/default 对超限帧失效** — `server.go:1473-1474`、`connect/client.go:468,1777-1785`、`client.go:3824`：gorilla `SetReadLimit` 在进入 `handleMessage` 前以读错误断链，`reportMalformed` 宽松策略无法生效，与 README 声称不符。
- **事件消息非法 UTF-8 被静默接受** — `internal/protocol/event.go:54-59,84`：`encoding/json` 将非法字节替换为 U+FFFD，后续 `utf8.ValidString` 检查失效。建议解码前校验原始 JSON 字节 `utf8.Valid`。
- **根包与 connect 的 `protocolErr` 语义不一致** — `protocol_codec.go:178,198-210`、`client.go:3639-3653`、`connect/protocol.go:216-228`：根包解码失败返回 `protocolErr=false` 并忽略 lenient/default，connect 返回 `true` 并在宽松策略继续。建议统一。

### 2.4 connect 客户端 / 适配器

- **`RequireTLS` 未拒绝跳过证书校验** — `connect/safe.go:147-159`、`connect/client_tls.go:42-46`：允许 `InsecureSkipVerify` 或自定义验证函数，MITM 下可绕过。建议 RequireTLS 下拒绝。
- **auto 出站校验失败也锁 v2** — `connect/protocol.go:143-156,99-120`：`validateOutboundFrame` 先 `lockedState()` 锁 v2 再 `DetectCodec`；NoAuth 心跳与首帧入站竞争版本，可能随机拒绝 v1 入站。建议先校验后锁，仅对实际发送帧锁版本。
- **`beginCloseContext` 同步执行 `onRelease` 可自等待** — `connect/client.go:1356-1368,1378,1569-1580`：回调内调用 Close 时以非 owner 等待 `closeDone` 到默认 1s，返回 `ErrCloseTimeout` 并阻塞 owner。建议先设置 `closingGID`/关闭 `closed` 或锁外异步执行。
- **日志/错误通知 goroutine 未纳入关闭等待** — `connect/client.go:292`、`connect/async_send.go:1126`：阻塞的 OnError/slog Handler 可在 Close 返回后继续运行并泄漏。
- **脱敏规则不完整且 `Unwrap` 暴露原文** — `connect/client.go:233-244`、`connect/safe.go:91,128-137`：正则只匹配 `key=value`，漏 Authorization/Bearer/冒号形式与编码变体；`redactedError.Unwrap` 仍返回原始错误链。
- **`writeAsyncFrame` panic 时 `WriteDone(nil)`** — `connect/async_send.go:889-900`：defer 展开时 err 仍为 nil，租约被标记 Written 并立即释放。
- **`hbWaiters` 无界** — `connect/async_send.go:852-864`：不占队列预算，并发心跳请求可无限堆积并拖慢 Close。
- **gin 适配器未 `Abort`** — `adapters/gin/gin.go:16-24`：升级后后续 handler/日志中间件仍执行，可能写已劫持响应。

### 2.5 internal 并发原语 / 状态容器

- **registry 容量忽略 reservations** — `internal/registry/registry.go:203`：`cap=1` 时 `Reserve()` 后 `Register()` 仍成功，`RegisterReserved()` 报 `ErrCapacityExceeded`。建议按 `len(entries)+len(reservations)` 判满。
- **`SetAuthDeadline` 残留 mono 标志** — `internal/clientstate/conn_state.go:262-271`：`hasMono=false` 不清 `authDeadlineMonoSet`；deadline/rel/set 分步写入非原子，并发可见错配。
- **lograte 并发乱序误判回拨** — `internal/lograte/lograte.go:53-60`：B 读到旧 `cur` 后 CAS 失败，重试见 `nano<cur` 误判回拨并 CAS 回退，同窗口 A/B 都返回 true。建议禁止向后覆盖并区分真实回拨。
- **广播 `Reset` 清空活跃认证计数** — `internal/broadcaststate/hub.go:943-959`：认证槽占用/残留回调时重置后可超额 `TryAcquireAuthSlot`，旧回调 `ReleaseAuthSlot` 扣错计数。
- **`CloseResult.SetFirst` 首结果 nil 被覆盖** — `internal/clientstate/close_result.go:12-17`：用 `err==nil` 判断未记录，首个成功结果会被后续错误覆盖。建议增加 `recorded bool`。
- **`PayloadLease.ForceAbort` 过早关闭 done** — `internal/clientstate/payload_lease.go:201-230`：`LeaseInFlight` 时关闭 `done` 并置 `doneClosed`，后续 `Wait` 立即返回但仍 InFlight，重试易忙旋。建议分离 abort 通知与最终释放等待。
- **`finalizeLocked` 未清 `samples`** — `internal/broadcaststate/hub.go:501-508`：先 `RecordOutcome` 未 `SetRecipients` 时计数归零但保留旧样本，`Omitted` 失真。

### 2.6 安全 / TLS / 入口 / 日志

- **`checkSameOrigin` 校验薄弱** — `server.go:779-789`：只比对 Host 不校验 scheme；`Origin: null` 解析 Host 为空与空 `r.Host` 相等；信任任意 Host，易受 DNS rebinding。建议只接受 http/https/ws/wss、拒绝 null/空 Host。
- **IPv4-mapped 可信代理前缀被夹成 `/0`** — `internal/config/config.go:557-563`：`bits<96` 被夹到 0，`::ffff:x/64` 变成 `0.0.0.0/0`，开启 TrustProxy 后任意 IPv4 可信，可伪造 XFF/XFP 绕过 RequireTLS/身份。
- **TLS 重载缓存/签名 TOCTOU** — `tls_server.go:175-199,242-265`：`Start` 复用 Validate 缓存证书却记录当前磁盘签名，证书替换后继续服务旧证书且 watcher 认为未变；证书槽判空/Store 未持 `tlsReloadMu`，并发 `ReloadTLSCert` 可被旧缓存覆盖。
- **根包日志不脱敏** — `safe.go:16-22`、`internal/safecall/safe.go:25-44`：原样输出 err、panic 值与完整栈，OnAuth/OnConnect/事件错误可能泄漏 token/URL/凭证（connect 已有 redact）。
- **`ReplyHeader` 可覆盖保留响应头** — `server.go:1449-1466`、`internal/transport/transport.go:100-104`：仅过滤值内控制字符，未禁止 `Sec-WebSocket-Accept`/`Upgrade`/`Connection` 等保留头。
- **健康端点无鉴权/无缓存头** — `health.go:37-56`：暴露运行/停止状态，缺 `Cache-Control: no-store` 与 `X-Content-Type-Options`。
- **日志采样键可被洪泛** — `internal/logsample/logsample.go:127-130,206-217`：键仅 level+message，洪泛同一 Info/Warn 消息可耗尽配额并静默丢弃其他连接安全日志。

### 2.7 监控 / 门禁 / 证据脚本

- **`prometheus.Histogram` 快照非原子** — `prometheus/histogram.go:76-78,114-135`：导出先读 `count` 再累加桶、最后读 `sum`，与 `Observe` 更新顺序相反，并发导出可出现桶累计大于 `+Inf`/`_count`、`sum` 与 `count` 不匹配。建议统一顺序或 RWMutex/seqlock。
- **lockgraph 漏闭包锁上下文** — `internal/lockgraph/scan.go:1264-1290`：`analyzeFuncLit` 新 state 丢弃父 held，闭包/`go func()` 内加锁不与调用方建边，也不记 unresolved。
- **lockgraph 不传播跨函数锁效果** — `internal/lockgraph/scan.go:975-986`：普通跨函数调用不传播锁且不记 unresolved，持锁调 helper 锁 Y 可漏边/漏环。
- **`releasecheck` 不检测已修改 `go.mod/go.sum`** — `scripts/releasecheck/main.go:315-333`：只比较自身快照前后，本地修改后单跑仍 OK，与文档门禁不符。建议加 `git diff --exit-code -- go.mod go.sum`。

### 2.8 测试质量 / CI 门禁

- **100% 覆盖催生空断言测试** — `client_design_test.go:950`、`space_async_cover2_test.go:164` 仅调用不断言；coverage job 对 `test/` 及集成测试未真正约束。
- **耗时上界与 Sleep 负断言易 flaky** — `round6_root_safety_test.go:407/447/602`（>200ms）、`client_design_test.go:295`（>300ms）、`round2_test.go:410`（>300ms）、`stop_notify_edge_test.go:1026`（>100ms）、`round4_core_test.go:512`（sleep 1200ms 对 1s 超时）、`callback_control_test.go:284/455`（50/100ms）；全库 47 处 `time.Sleep`。建议改用信道屏障/注入时钟。
- **忽略 Dial 错误** — `coverage_server_test.go:1249` 等 `conn, _, _ := Dial(...)`，失败时未执行目标分支仍可能通过。
- **allocs 门禁脆弱** — `testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 的 `BenchmarkClientConnectSendData` 有 7/8 allocs 波动、awk 取最后一行、PR 用 `-count=1`，且基线 commit 与 Go 版本旧于当前门禁。
- **`vulncheck` 异常退出仍绿** — `ci.yml` 对非 0/3 退出码只打印 warning 并 `exit 0`，扫描失败/网络错误被掩盖。
- **故障注入覆盖薄** — 仅 `owned_send_faultinject_test.go`、`connect/faultinject_test.go`、`pool/faultinject_test.go` 注册 hook，关闭/重连/协议切换等错误路径缺少注入覆盖。
- **慢消费者集成测试未命中 queue-full 路径** — `test/server_test.go:195-197,239-245`：`MaxQueuedBytes=1` 下首条 `SendData` 因字节预算直接触发 drop，不验证队列满隔离。

### 2.9 文档与实现一致性

- **README 仍描述已移除的 Pool API** — `README.md:1117,1130`：`Tune(size)`/旧 `Submit/Run` 令牌行为实际已移除（仅 `TuneContext`），与 V2-12/CHANGELOG 矛盾。
- **“残余仅范围外四项与发布流程项”夸大** — `docs/README.md:3`、`p6_profiling.md:3,243`、`defaultization_evidence.md:149`、`remaining_plans_status.md:3`：仍缺 `Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、多类专项 profile、迁移说明/回滚演练/FramePool GC profile 等。
- **证据基线自相矛盾** — `testdata/bench/b22-*.txt`、`b19b-shadow-*.txt`、`profiles/MANIFEST.txt:3` 头写 `HEAD=a7528e0 + 未提交改动`，而 `p6_profiling.md:6`、`defaultization_evidence.md:228` 称 `HEAD=572fdbd`“提交内容一致”；MANIFEST 称 pprof 未提交但已被跟踪。
- **`idgen` 来源声明与 NOTICE 矛盾** — `docs/README.md:95`、`internal/pkg/idgen/snowflake.go:3`、`uuid.go:3` 仍写 Kratos 来源，NOTICE 与 CHANGELOG 已撤回该归属。
- **夸大 `prometheus.Histogram` 接入范围** — `state_ownership_refactor_plan.md:3` 称“已落地并接入根包/connect”，实际为独立 opt-in 包未埋点/未注册。

---

## 3. P3：边界与治理项

### 3.1 根包 / connect

- `server.go:1726-1745`：`Start` 失败未关闭 `ln`，端口/描述符泄漏，且 `ws.addr` 已更新为未启动地址（多代理确认）。
- `space.go:625-627`：`Join` 吞掉 Manager 真实错误，统一改写为 `"space already joined"`。
- `space.go:232-272,358-416`：跨适配器设置父子关系时父名快照可能过期（并发 Rename）。
- `space.go:73-85,555-558,617-619`：空白空间名（如 `"   "`）仍可创建/加入。
- `connect/safe.go:151-153`：`RequireTLS` 遇非法 URL `url.Parse` 失败直接返回 nil，不返回配置错误。
- `connect/reconnect.go:1496-1503`：`CloseContext` 超时每次新起 goroutine 等待，短超时反复调用泄漏 goroutine。
- `connect/reconnect.go:1286-1304`：重连退避浮点转 `Duration` 上界可溢出为负，导致立即重试风暴。
- `internal/config/config.go:409-431`：秒级配置无上界，乘法可溢出为负禁用超时。
- `internal/config/config.go:455,504-513`：`space_manager_mode`/`log_sample_*` 非法返回 `ErrorCodeInvalidArgument(1)`，与文档 1001/稳定 `ConfigErrorCode*` 不符。
- `internal/apierror/error.go:157-204,652-660`：`*Error` 缺 `GetCategory` 方法，`BroadcastRecipientError.GetCategory` 委托返回空串。
- `internal/clientstate/local_budget.go:31-36`：`cur+size` 可能溢出为负绕过 limit。
- `internal/callbackcontrol/gate.go:120-123`、`controller.go:130`：授予槽位前后未在锁内复检 ctx，取消与授予竞态仍执行 `fn`。
- `internal/safecall/safe.go:168-175`：`Wait` 的 select 中 `ch` 与 `ctx.Done` 同时就绪可能返回 nil，违背取消优先。
- `internal/pkg/idgen/snowflake.go:119-127`：回拨阈值未累计，持续偏慢/停滞时可永久 sleep。
- `tls_server.go:139-161,242-259`：文件签名仅 size+mtime，重载失败记录坏签名，恢复为同 size/mtime 有效证书后永不重试。
- `tls_server.go:66-68`：仅 `MinVersion==0` 提升 TLS1.2，显式 TLS1.0/1.1 仍被接受。
- `internal/config/config.go:199-211`、`tls_server.go:88-96`：Leaf 解析失败/无 Raw 时浅拷贝，Raw/Extensions 与调用方共享切片。

### 3.2 测试 / CI / 工具 / 文档

- `.github/workflows/release.yml`：未运行 lockgraph/coverage/leak/govulncheck，未通过 `needs` 依赖 `ci.yml`。
- `connect/reconnect_test.go:582` 无断言无超时；`space_round6_test.go:157` 丢弃全部返回值；`close_batch_test.go:18` 用 `NumGoroutine<=baseline` 易误判；全库无 `t.Parallel`。
- `ci.yml` push/PR 无 concurrency/分支过滤，同提交跑两遍；actions 未锁 SHA；gin v1.8.1、validator v10.11.1 等间接依赖陈旧。
- `test/index.html:167-172`：`type: 2` 注释 `PHONE`，实际 `PC_WEB=2`、`PHONE=3`。
- `internal/lockgraph/check.go:220-248`：`Check` 不要求 `Order` 覆盖全部 baseNodes，遗漏节点导致相关 reverse_edge 被静默跳过。
- `scripts/lockgraph/main.go:38,56-58`：`-root` 仅用于 Scan，baseline 读写相对 cwd；生成模式忽略旧基线解析错误。
- `internal/lockgraph/types.go:23-29`：默认仅扫根包与 internal，`connect`/`adapters` 的互斥锁不受门禁覆盖。
- `README.md:1167`：仍称心跳索引与 Map/Pool 分片“默认化仍待 profile/评审”，B22 已完成并保持 opt-in。
- `docs/README.md:3`、`README.md:1146`：未认证控制帧默认写 `reject`，实际 `ApplyDefaults` 保留 `""`（语义等价 reject）。
- 多份文档基线写 `572fdbd`，仓库实际 `HEAD=f07fd24`（代码基线 `572fdbd` + 文档提交）。
- `README.md:59,79`：配置示例 `heartbeat_time_seconds=10`、`max_connections=1000` 与表格默认 5/10000 不一致，未标注为示例值。

---

## 4. 建议修复顺序

1. **P1 全部项**：握手顺序、帧上限/auto 最小头、Close finalize 串行、connect_close/Stop 重入/WaitGroup、CI fuzz/leak/契约门禁、README 帧结构。
2. **P2 安全与生命周期项**：Origin/代理前缀、TLS 重载与 RequireTLS、`OnHandshake` 超时/panic、停止通知 stopping、所有权写 UAF、reconnect/connect 关闭、`stop_notify`、回调控制。
3. **P2 协议/并发原语/门禁/文档项**：UTF-8、lenient、registry/lograte/broadcaststate/clientstate、Histogram、lockgraph/releasecheck、测试 flaky 与文档证据修正。
4. **P3 治理项**：按模块批量清理并补回归测试。

> 本轮仅记录问题，未修改业务代码；修复实施后请在本文件或后续轮次报告追加状态。
