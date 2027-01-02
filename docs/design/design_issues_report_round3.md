# 当前设计问题审查报告（第三轮）

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：本报告为 **2026-12-20 第三轮审查历史快照（审查时 HEAD `38ab78c`，历史基线）**，“处理状态更新/后续修复批次状态”为 2026-12-20/22 时点记录，正文问题与行号保持历史原样。截至 2026-12-24，后续 B1–B23 已收尾：SpaceManager 单一数据源（V2-1）、公共字段/锁私有化与 live Map 收紧（V2-2/V2-3/V2-4）、协议 v2/Codec/Legacy 与 V2-5 默认 `auto`/V2-6 默认 `strict`/V2-7 默认 reject、V2-8 RemoteAddr/Endpoint、TLS 热更新 opt-in + mTLS/SNI、gin/Kratos 根包类型与依赖移除（V2-10）、旧 Pool API/运行期 `SetTask` 移除（V2-12）、多代任务池租约（B17a）、回调控制（B17b）、日志采样/限流/traceparent/Prometheus（含 Histogram）、Pool 锁采样、owner 抽取与 `ServerMutex` 拆锁（B16）、`NOTICE` 定稿均已完成；lockgraph 当时基线 76 节点 / 41 边 / 143 未解析（2026-12-31 当时 100 节点 / 56 边 / 157 未解析为历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）。**仍保持范围外**：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单；**发布流程项**：生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff（见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)）。

- 日期：2026-12-20
- 审查快照：`HEAD = 38ab78c`，并包含工作树中尚已提交的第二轮修复、覆盖率测试/示例测试等改动；审查时工作树曾包含本地 `third_party/hashmap` 补丁（该 fork 已在后续处理中移除，详见“处理状态更新”）
- 审查方式：8 个专项只读子代理并行审查（自动重连/connect 客户端、根包生命周期/并发、空间领域模型、协议/错误/配置/API、安全/资源/背压、依赖/工程/测试/文档、性能/可观测性、跨模块集成一致性），本轮只做审查与记录，未修改业务代码
- 说明：行号基于审查时工作树；上一轮报告 `docs/design/design_issues_report_round2.md` 作为对照，已修复项不重复展开，重点记录仍存在及新引入的问题
- 最新状态（2026-12-24 更新）：本报告正文为 2026-12-20 审查历史记录（历史基线 `38ab78c`）；2026-12-22 时点已实施最小 Health API、Map/Pool opt-in 分片、心跳 opt-in 分桶索引、共享帧 opt-in 单次计费、空间异步广播/7b 认证执行器、Connect Phase 2、Stop 阶段 0/1/2、状态归属切片（ReportQueue/Outbox/LocalBudget 等）、HTTP `UpgradeHTTP/ServeHTTP` 与认证读截止时钟边界修正。**截至 2026-12-24，B16–B23 已全部收尾**：SpaceManager 单一数据源（V2-1）、字段/锁私有化与 live Map 收紧（V2-2/V2-3/V2-4）、协议 v2/Codec/Legacy 与 V2-5 默认 `auto`/V2-6 默认 `strict`/V2-7 默认 reject、V2-8 RemoteAddr/Endpoint、TLS 热更新 opt-in + mTLS/SNI、gin/Kratos 根包移除（V2-10）、旧 Pool API/`SetTask` 移除（V2-12）、多代任务池租约（B17a）、回调控制（B17b）、日志采样/限流/traceparent/Prometheus（含 Histogram）、Pool 锁采样、owner 抽取与 `ServerMutex` 拆锁（B16）、`NOTICE` 定稿与测试治理（B23）均已完成；当前待办/发布流程项（不限于范围外四项：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff；范围外四项为服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单），见 [`remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`v2_breaking_changes.md`](v2_breaking_changes.md)、[`unfrozen_plans_replan.md`](unfrozen_plans_replan.md) 与 [`remaining_plans_status.md`](../performance/remaining_plans_status.md)。

## 处理状态更新（2026-12-20）

以下项目在本报告生成后已完成处理，其余条目仍按原审查记录保留：

- **1.1 / 1.2 本地 hashmap fork 补丁与 `replace`（原 P0，已解决）**：
  - 已删除 `third_party/hashmap/`，移除 `go.mod` 中的 `replace github.com/cornelk/hashmap => ./third_party/hashmap`；`go mod tidy` 后 `github.com/cornelk/hashmap` 依赖及 `go.sum` 条目均已移除，不再内嵌或修改第三方包。
  - 根包不再依赖第三方 hashmap，改用项目自有并发安全泛型集合 `ws.Map`（`map.go`：`Insert/Set/Get/Del/Len/Range`，读写锁保护、零值可用、`Range` 使用快照并锁外执行回调）。
  - `Server`/`Client`/`Space` 及全部测试中的 `*hashmap.Map` 已迁移为 `*ws.Map`（注意：相关公共字段类型由 `*hashmap.Map` 变为 `*ws.Map`）；新增 `map_test.go`。
  - 原先由上游 hashmap 并发 `Del`/异步扩容导致的 `Space` 成员一致性 flaky 问题不再存在；`TestSpaceDesignDeleteClientConcurrentWithJoinExitClose` 在 `-race -count=200` 下稳定通过。
- **7.7 / 9.1 / 9.4 / 9.5 中与 hashmap fork、嵌套 module 相关的条目（已解决部分）**：
  - fork 及其无测试、嵌套 module 绕过 CI、NOTICE 中 hashmap 本地补丁说明等均随 fork 移除而关闭；`NOTICE` 中对应 `github.com/cornelk/hashmap` 依赖条目已删除。
  - 仍保留的问题：`NOTICE` 中 `internal/pkg/pool` 上游 tag/校验信息“待补充”等（见第 9.5 节其余部分）、CI 逐包门禁/嵌套模块已不存在但逐包检查与 `go mod tidy/verify` 等仍待补（见第 9.4 节）。
- **10. 建议修复顺序第 1 项（hashmap fork 正确性与分发）**：已按“移除本地 fork/不修改第三方包 + 使用自有 `ws.Map`”方式处理完成。
- 本轮处理后验证：`go test -count=1 -coverprofile=... ./...` 所有包语句覆盖率 **100.0%**（含 example），`go test -race -count=1 ./...`、`go vet ./...`、`gofmt -l .` 均通过。

### 后续修复批次状态（2026-12-20，代码/文档/CI/示例同步后复核）

以下按报告条目记录后续批次状态；只标记当前代码与测试可验证的内容，保留的协议/性能/观测缺口不夸大：

**已解决（P0）**

- **1.3 connect 自动 Listen 与回调写入竞态（已解决）**：`NewWebSocketClient`/`NewWebSocketClientWithContext` 构造只拨号与初始化默认回调，不再自动 Listen，也不在构造期启动 `watchContext`；`NewClientConnect` 不再自动 Listen；`NewReconnectClient` 构造只校验/规范化配置，不拨号、不认证、不监听。调用方先设置回调/事件再调用 `Start()`/`Listen()`，`example/connect`、`example/reconnect` 已同步为先注册再 `Start()`。
- **1.4 connect 回调/OnError/AuthProvider panic 未隔离（已解决）**：`connect/safe.go` 提供 `safeInvoke`/`safeInvokeErr` 统一 recover+栈日志；ClientConnect/ReconnectClient 所有用户回调、`OnError`（同 goroutine 重入抑制）、`AuthProvider` panic 均隔离为错误/日志，不再穿透 goroutine。
- **1.5 ClientConnect 关闭后处理在途消息/RES_CONNECT 回写（已解决）**：`handleMessage` 入口及分发前校验关闭状态；`transitionToConnected` 在关闭态拒绝迁移；关闭流程使用 `finishOnce` 单次终态清理。
- **1.6 根包回调内重入 `Server.Stop` 自死锁（已解决）**：`Server.Stop` 检测当前 goroutine 是否在用户回调集合内，直接返回 `ErrStopFromCallback`；回调 goroutine 通过 `goroutineSet` 跟踪，避免自等待。

**已解决（P1 connect/自动重连）**

- **2.1 显式 Close/ctx 取消不触发 OnClose（已解决）**：`ReconnectClient.stop` 在存在当前会话且未通知关闭时按 `closeNotified` 去重、异步派发一次用户 `SetOnClose`，与远端关闭一致。
- **2.2 关闭/取消竞态与认证发送错误分类（已解决）**：`stop` 先置 `stopped` 并关闭通知入口再关闭底层连接；重连循环在 `failReconnect`/`Listen`/`fireOnReconnect` 前重新检查 stopped/ctx；仅 `AuthProvider` 失败（含 panic）判为不可重试 `ErrReconnectAuthFailed`，认证帧网络写失败按可重试处理；主动关闭/取消不触发 `OnReconnectFailed`。
- **2.4 ClientConnect.Close 并发/超时/回调错误（已解决）**：新增 `CloseContext(ctx)`/`Close()`，等待首个关闭流程（含用户 `OnClose` 与内部 hook）完成，默认 1 秒超时返回 `ws.ErrCloseTimeout`，关闭回调内重入返回 `ws.ErrCloseInProgress`；底层关闭错误、`OnClose` error/panic、hook error 通过 `errors.Join` 聚合返回，并发调用共享同一结果。
- **2.5 无 AuthData/空认证数据语义（已解决）**：新增 `ClientConfig.NoAuth`；`SendAuthData(nil/空)` 不发送 AUTH 帧仅标记本地就绪；`NewClientConnect` 对 nil/空 authData 按无认证模式处理；心跳等待认证就绪（NoAuth/空认证立即就绪）；connect 入站分发不再以本地 `IsAuth` 拒绝服务端消息；`ReconnectConfig.AuthData` 为空自动按无认证模式。
- **2.6 NewReconnectClient/NewClientConnect 构造期监听导致首消息丢失（已解决）**：`NewReconnectClient` 不在构造期拨号/认证/监听，`Start()` 在注册事件/回调后建立初始连接并启动监听；`NewClientConnect` 不自动 Listen；示例与 README 已同步。
- **2.7 NewClientConnect 未绑定 hook 即关闭的僵尸客户端竞态（已解决）**：认证前先绑定内部关闭 hook，登记前在锁内重新检查 Server 状态、ctx 与客户端状态（`validateNewClientState`），已关闭/取消不再登记并返回错误。
- **2.8 WebSocketClientServer.Stop 忽略单客户端 Close 错误（已解决）**：`closeTrackedClients` 聚合单客户端关闭错误并通过 `errors.Join` 返回；ctx 超时保留未完成客户端供后续 Stop 重试关闭，成功前校验客户端已 `CLOSED` 且 `closeDone` 完成。

**已解决（P1 根包生命周期）**

- **3.1 OnConnect 超时后 inFlight/回调 goroutine 不收敛（已解决）**：新增有界并发信号量（`MaxConcurrentOnConnect` 配置 `max_concurrent_on_connect`，默认 64，超限返回 `ErrOnConnectConcurrency`）；超时后立即释放在途记账（`releaseInFlight`），残留回调协程仍受信号量约束，`Stop` 不再被阻塞回调无限阻塞。
- **3.2 写协程 panic 漏释放排队字节预算（已解决）**：`writeQueuedMessage`/`drainQueuedMessage` 通过 `defer releaseQueuedBytes` 在正常/失败/panic 路径归还本地与全局预算。
- **3.3 认证成功未重置心跳时间（已解决）**：AUTH 成功回调后调用 `updateHartBeat()` 刷新心跳时间，并在回调返回后校验关闭状态与绝对认证截止时间，超时拒绝提交认证。
- **3.4 Ping/Pong 控制帧不刷新读截止（已解决）**：已认证连接的 gorilla Ping/Pong handler 及消息分支通过 `refreshReadDeadlineAfterControl` 刷新读空闲截止；未认证阶段仍保持绝对认证截止（不被控制帧续期）。
- **3.5 releaseTask 带 deadline ctx 提前取消不响应（已解决）**：`releaseTask` 使用 `taskReleaseOnce` 启动一次释放 goroutine 并 `select` 竞争 `ctx.Done()`；取消/超时后可换 ctx 重试等待。

**已解决（P1 空间）**

- **4.1 LockExitSpace 重复加锁（已解决）**：`LockExitSpace` 仅调用 `exitSpaceLocked`（调用方持锁），`ExitSpace` 负责加锁；补充持锁调用回归测试。
- **4.2 FatherSpace 绕过校验与 JoinSpace 非原子（已解决）**：引入 `spaceRelationMu` 串行化父子图变更；已注册空间的 `SetFatherSpace` 执行校验，新增 `SetFatherSpaceChecked` 返回校验错误（自引用/已删除/成环/跨 Server/未注册父空间）；`JoinSpace` 校验与注册在同一锁域完成；`DeleteSpace` 在事务内清理子空间父引用。未注册空间允许先记录父引用，由 `JoinSpace` 严格校验。
- **4.3 Space.Name 可变与索引不一致（已解决，保留兼容导出字段）**：新增事务性 `Space.Rename`（拒绝 nil/空名/已删除/有成员/重名，已注册空间同步更新 `Server.Spaces` key）；客户端侧退出/清理按“指向该空间指针的所有 key”删除；`Space.Name` 仍为兼容导出字段，README 明确不要直接写、改用 `Rename`。
- **4.4 空 Name Join/悬挂 key（已解决）**：`Space.Join` 校验空间名非空；`removeClientSpaceKeys` 按空间指针清理所有 key（含空名/别名/改名遗留）。
- **4.6 Close/panic 清理 nil Spaces 条目与版本校验（已解决）**：Close 遍历清理值为 nil 的悬挂条目；panic 清理复用 `removeMemberIfMatch` 成员版本校验，避免误删同 ID 新成员。
- **4.7 发送 API 状态与 Type==0 校验不一致（已解决）**：`NewSendMessage`/`Client.SendData`/`Space.SendData`/`Server.SendClient`/`Server.SendAllSpace`/`connect.SendData` 统一拒绝 `Type == 0`；单播区分 `NO_CONN`/非连接（`ErrClientNotConnected`）与 `CLOSED`/`CLOSEING`（`ErrClientClosed`）；广播静默跳过关闭成员并处理关闭竞态。

**已解决（P1/P2 协议、错误、配置、API）**

- **5.2 Server.Config 运行期无效/ServerOption 被忽略（已解决）**：`NewServer` 执行 `ServerOption` 后通过 `applyConfigSnapshot` 重新 Clone/ApplyDefaults/Validate 生成内部不可变快照并同步派生字段；构造后运行期修改 `Server.Config` 不再影响内部快照（已文档化）。
- **5.3 错误模型未统一/旧错误码兼容（已解决主要项）**：`*ws.Error` 实现旧 `WebsocketError`（`GetType`/`GetInfo`）并带稳定类别/通用码；新增配置稳定码 `ConfigErrorCode*`（1001..1021，后续补充 `JSON=1022`）与哨兵 `ErrClientNotFound`/`ErrClientNotConnected`/`ErrSpaceNotFound`/`ErrSpaceDeleted`/`ErrSpaceConflict`/`ErrConfigInvalid`/`ErrNotAuthenticated` 等；旧 `WSEventError/ClientError/SpaceError` 增加 `Cause`、`Unwrap/Is/As`（转发 cause），后续将 `As(*Error)` 改为独立高位码 `3000+/4000+/5000+` 避免碰撞；新增 `Server.LookupClient`/`Space.LookupClient`/`Server.LookupSpace` 返回包装 not-found 错误，旧 `GetClient*` 保留兼容契约；connect 配置/关闭/参数错误已接入根包 `*ws.Error`/哨兵模型。残留：个别内部防御分支仍为普通 `errors.New`，空事件输入文案已修正为 `event message is empty`。
- **5.4 idle_timeout 默认与 -1 语义（已解决并文档标注迁移）**：`idle_timeout=0` 保持安全默认 60s（该默认变更已在 README 配置说明与 0/-1 语义表标注），`-1` 禁用读空闲且 `http.Server.IdleTimeout=0`；配置校验与测试覆盖。
- **6.1 配置校验/空白项/0/-1 语义（已解决）**：`Validate` 加载校验 TLS 证书/私钥；`TrustedProxies` 空白项忽略、`EventNameWhitelist` 去首尾空白但空白项校验失败；0/-1 语义统一写入 `config.go` 注释与 README；补校验单测。
- **6.5 EventMessage 严格解析两端不一致/空白事件名（已解决，MessageID 仍不传回调）**：根包导出 `ParseEventMessage`/`ValidateEventName`/`EventNameAllowed`，拒绝空/空白/超长/非法 UTF-8/控制字符事件名；connect 生产路径已改为复用根包 `ws.ParseEventMessage` 与 `ws.EventNameAllowed`（后续已删除 `connect/safe.go` 中遗留的本地严格解析副本），根包应用 `event_name_whitelist`、connect 应用 `ClientConfig.EventNameWhitelist`（已补 trim/空白校验/深拷贝）；`MessageID` 被严格解析保留但回调签名仍不传递（已在 README/event.go 明确）。
- **6.7 BinaryRouter API 与接入入口（已解决）**：`Events` 私有化并保留迁移说明（`Use/Get/Snapshot/Range`）；新增 `Handler()` 与 `BindServer(s)` 可直接接入 `Server.OnBinaryMessage`，未注册类型返回包装 `ErrEventNotFound` 的错误；README 已更新。
- **6.10 文档/示例/test 页面一致性（已解决，本次同步）**：README/example README/设计文档按当前代码更新；`test/index.html` 重写为当前协议可用示例（合法 JSON AUTH、base64 EventMessage、心跳单字节 `{20}`、onclose 不再 send、无硬编码内网地址）；旧错误 Is/Unwrap 说明、`OnReconnectFailed` 语义、`go_routine_size` 默认值、MessageID 说明均已修正。

**已解决（P2/工程）**

- **7.7/9.5 遗留资源与 NOTICE（已解决，pool tag/checksum 仍如实待补充）**：`test/index.html` 已更新为可用协议示例；经 grep 确认无测试引用后删除 `test/config/config.json` 与 `test/config/log.json`；`test/server_test.go` 已扩展为覆盖认证/消息/心跳/空间的集成测试；NOTICE 保留 pool 上游来源与本地修改说明，无法确认的上游 tag/归档校验和仍标注“待补充/未确认”，未编造；已无失效依赖引用。
- **9.3 Pool.Submit 准入后 100ms 固定重试窗口（已解决）**：`internal/pkg/pool` 已改为可取消 FIFO channel handoff 准入等待与独立重试队列（代际唤醒），不再使用固定 100ms 窗口；`Options.OverloadRetryWindow` 默认 1s（负数显式不设总时限），等待可被 ctx 取消/池关闭/Tune 唤醒；`Nonblocking` 准入后过载立即返回，新增 `Stats/Active/Waiting/RetryWaiting/Running` 与真实 ants 饱和/语义测试。
- **9.4 CI 门禁绕过/缺模块校验/超时（已解决，后续继续加固）**：`.github/workflows/ci.yml` 增加 job `timeout-minutes`、`go mod verify` + `go mod tidy` + `git diff --exit-code -- go.mod go.sum`、按 `go list ./...` 逐包 100% 覆盖率门禁（无 statements 包要求至少存在 `Test` 函数，有语句无测试包 0% 失败）、race `-timeout=5m -shuffle=on`；fuzz smoke 自动枚举全部 root 目标并逐项执行，另增加 `BenchmarkNewClientMessageWithLimit` benchmark smoke。
- **4.8 示例直接写 Client.Name（示例部分已解决）**：`example/basic`、`example/space` 及测试已改用/校验 `c.ReName(...)`；测试中其他白盒私有状态写法仍与 9.1 一并保留为改进项。

**部分解决/仍未解决（保持如实记录）**

- **2.3 服务端拒绝认证仍触发 OnReconnect、默认无限重连（未解决，协议限制）**：认证数据结构与 ACK/DENY 由使用方自定义（AUTH 确认若实现也复用 `AUTH=1`，见 `docs/design/design_refactor_plan.md` 第 14 节）；会话恢复由客户端/业务处理，认证帧发送成功即触发 `OnReconnect`；`AuthProvider` 与 `MaxRetries` 可用（示例已演示 `AuthProvider` 每次建连刷新时间戳），但默认 `MaxRetries<=0` 仍不限且在短命连接达到 `StableDuration` 前消耗重试预算。
- **4.5 广播/单播 TOCTOU 与错误契约（部分解决）**：已补成员版本 token 复核、发送后 deleted 复核、关闭竞态 `ErrClientClosed` 静默跳过；`[]error` 仍不带客户端 ID/结构化结果，逐成员同步调用仍存在窄窗口。
- **5.1 消息枚举 wire 兼容（部分解决）**：新增 Deprecated 源码别名 `BL_MESSAGE`/`LegacySYSMessage`/`UNKNOWN..LOG_UPLOAD` 与迁移说明，但 `BL_MESSAGE(6)` 与 `SYS_MESSAGE(6)` 冲突、旧类型 6 会被严格解析，无协议版本协商/Legacy 解码；旧错误码数值变更也仅文档说明，无兼容层。
- **6.2/6.3 可信代理/XFF/XFP（已解决，保留两项说明性差异）**：`resolveRemoteAddr` 在默认回环信任与显式 `trusted_proxies` 路径下，XFF 链全部为可信代理时均回退真实对端地址，不再返回最左值；`endpointScheme` 仅在直连对端为可信代理时采信 `X-Forwarded-Proto`，支持多值/逗号/大小写不敏感解析并取最右非空值；后续补充 `trusted_proxies` 配置解析失败 fail-closed、IPv4-mapped CIDR Unmap；`RemoteAddr` 命中 XFF 为纯 IP、未命中保留 `ip:port` 的格式差异仍未统一；`Server.Endpoint()` 无请求上下文时仍只能反映 TLS 配置，不能感知反代 TLS。
- **6.4 协议边界细节（已解决主要项）**：`Type=0` 拒绝、控制帧空 payload、`MESSAGE_TOO_LARGE` 映射（含根包文本超限）、心跳 `{20}` 约定已统一/文档化；`NewClientMessageWithLimit` 已校验 `max<0`/`0<max<4` 并固定错误优先级；根包/SYS 文本畸形帧增加累计阈值 16 后断开，二进制畸形帧仍立即断开（差异已文档化）。
- **6.6 错误事件分类（部分解决）**：`QUEUE_FULL_ERROR`/`MESSAGE_TOO_LARGE`/`UNSUPPORTED_MESSAGE_TYPE`/`SPACE_ERROR_EXIT`/`ErrorCategoryServer` 已实际使用，connect 回调错误分类与 `ErrEventNotFound` 包装已统一；`CLIENT_ERROR_RED_MESSAGE` 与 `ErrorCategoryMessage` 仍无生产使用，广播错误仍无成员 ID。
- **6.8 Transport 竞态/适配层（部分解决；2026-12-20 时点，截至 2026-12-24 B21b 已移除根包 gin/Kratos 类型与依赖并完成适配拆分）**：`Transport.mu` 已保护 `Request`/`Operation`/`setRequest` 并注明仅服务端握手阶段可用，复用已有 Transport 时按当前请求刷新 RequestHeader/Endpoint/PathTemplate/Request 并保留 Operation/ReplyHeader；核心包当时仍直接依赖 gin/Kratos 并暴露 `Router`/`Upgrade(*gin.Context)`，适配层拆分当时未做（B21b 已完成，见顶部状态块）。
- **6.9 connect 握手头/TLS 选项与服务端认证预算（认证预算已解决，Header/TLS 选项未解决）**：认证截止时间已改为 `OnConnect` 成功返回后设置，慢 `OnConnect` 不再侵蚀认证预算；`ClientConfig` 仍无独立 Header/TLS 配置项（可注入 `Dialer`），后续新增 `ConnectTimeout` 与 ctx 取消/迟到连接回收。
- **7.1/7.2 队列默认值与慢消费者（部分解决）**：新增 `slow_consumer_max_drops`/`SetSlowConsumerMaxDrops`（默认 0 禁用）、连续丢弃/被抑制错误计数与 `QUEUE_FULL_ERROR` 上报；后续修复将丢弃上报改为 1s 限频合并+单 worker、阈值 `>=`/CAS 单次触发并补充 `Client.Stats()`（`DropErrorReports`/`SuppressedDropReports`/`ReportTimeouts`）；默认 `MaxConnections=10000`/`MaxQueuedBytes=64MB`/`MaxTotalQueuedBytes=0`（全局预算默认关闭）保持不变，0 字节消息不占字节预算，慢消费者默认不隔离，广播仍会尝试慢成员直至阈值触发关闭。
- **7.3 每 IP 并发/速率限制（未解决）**；**7.4 默认明文 ws/无严格 wss 模式（部分解决：支持并校验 TLS/wss，默认仍明文）**；**7.5 脱敏（基本解决）**：connect 对 URL userinfo/敏感 path 段/query 与错误文本做结构化脱敏，`redactError` 保持类型与 `errors.Is`，Reconnect 日志与用户 `OnError` 统一脱敏并保留错误链，示例注入 Logger；脱敏为启发式规则，注释/README 已说明返回错误与日志边界。
- **7.6 OnAuth 无超时约束（部分解决→已增加超时/并发限制）**：`OnAuth` 返回后校验连接状态与绝对认证截止时间，超时拒绝提交认证并刷新成功心跳；后续新增认证截止定时器与有界并发/残留计数（复用 `MaxConcurrentOnConnect` 默认 64），超时提前释放槽位并关闭连接；`OnAuth` 回调本身仍不能强制中断（仅提前返回超时并计入残留），`OnHandshake`/入站回调仍无独立超时。
- **8.1 心跳全表扫描+串行关闭（部分解决：超时客户端改异步关闭，不阻塞心跳 ticker；全表扫描与清理锁仍保留）**；**8.2 广播 O(n)/锁与错误聚合（部分解决：快照携带 token、减少重复成员查询、关闭竞态跳过与单播复核已补；仍串行且错误无成员 ID）**；**8.3 Stop 固定并发/总预算（部分解决：已有 ctx 超时、重试、closeDone 校验、`StopTimeout` 与在途 worker 等待/错误聚合，并发仍固定 16 且无阶段指标）**；**8.4 connect 锁争用（部分解决：SendMutex 仅包网络写、Ping/Pong 不取锁、事件/回调独立锁；仍为同步写无有界发送队列）**；**8.5 WebSocketClientServer.Stop 串行/O(n²)（部分解决：新增 `CloseTimeout`（默认 10s）、pending 重试与错误聚合、外部 Close 回调重入保护；仍串行关闭且 removeClient 线性 O(n)）**。
- **8.6 OnConnect 并发上限（已解决，见 3.1；后续已通过 `Server.Stats()` 暴露 `OnConnectActive/OnConnectResidual/OnConnectTimeouts`）**；**8.7 可观测性（部分解决：新增 `Server.Stats()`/`Client.Stats()`/`pool.Stats()`，覆盖连接/队列/丢弃/超时残留/关闭进度与池准入重试指标；后续已补 Stop/心跳/预算/异步广播/connect Stats 与最小 Health API，仍无 trace/Prometheus/通用日志采样；广播耗时与 Stop 阶段细分已由后续 Stats 覆盖）**；**8.8 全局字节 CAS 热点/共享 payload 重复计费（部分解决：全局预算关闭时跳过原子记账；共享 payload 默认按收件人数重复计字节，后续已提供 opt-in `SharedPayloadSingleCharge`/`frameBudget` 单次计费）**；**8.9 空间管理持 ServerMutex 清理（部分解决：关系锁按 Server 分片且成员清理移出关系锁/ServerMutex；未注册空间仍共用包级锁）**；**8.10 入队拷贝在客户端读锁内（已解决主要项：写锁外拷贝、`SendData` 不再二次拷贝；共享广播计费口径仍保留）**；**8.11 通知队列与 Close 等待（已解决主要项：通知队列上限 256 满时仅丢弃最旧非终态、终态回调不丢并导出 `DroppedNotifyCount()`，`CloseContext`/`Close` 支持 ctx/`CloseTimeout` 有界等待通知协程）**；**8.12 日志级别/trace 透传（未解决）**；**8.13 池通知惊群/无条件建池（部分解决：池改为 FIFO channel handoff/独立重试队列与代际唤醒，无 sync.Cond 全量 Broadcast；Server 仍无条件创建兼容任务池，长连接不使用）**；**8.14 Benchmark/Fuzz（部分解决：benchmark 解耦测试常量并修复 limit 参数，fuzz 扩展为 5 个根包目标并修正 oracle；CI 增加 benchmark smoke 与自动枚举 fuzz smoke；后续已补 goleak/pprof/benchstat/固定基线与 `internal/faultpoint` 门禁）**。
- **9.1 白盒测试/测试钩子（部分解决）**：新增 round3 测试覆盖持锁 `LockExitSpace`、Rename/Lookup、慢消费者阈值、Config 快照、关闭竞态等真实 API/并发路径；仍保留 `spaceJSONMarshal` 及部分直接操纵私有状态的覆盖测试。
- **9.2 固定 sleep/时序（部分解决）**：示例测试改用服务端消息 channel 触发取消、CI 增加 `-shuffle=on`；部分池/connect/覆盖测试仍有 sleep/轮询。
- **9.6 文档一致性（已同步，示例已改用 AuthProvider）**：README/example README/设计文档已按当前实现更新；`example/reconnect` 已改用 `AuthProvider` 在每次建连/重连时生成带当前时间戳的认证数据，并说明静态 `AuthData` 会重放旧载荷/时间戳的限制；`example/space` 改用动态房间名并提供真实两客户端广播测试。
- **仍明确未完成项（2026-12-20 时点记录；2026-12-22 更新见开头说明与 `remaining_plans_status.md`：最小 Health API、心跳 opt-in 索引、共享帧 opt-in 单次计费、connect 异步发送/有界关闭、Stop 异步通知/自适应并发、空间异步广播/认证执行器、Map/Pool opt-in 分片等已实施；截至 2026-12-24，B16–B23 已收尾：SpaceManager 单一数据源与移除兼容双写、gin/HTTP 适配层拆分与根包依赖移除、协议版本/Codec v2/Legacy 与 V2-5/V2-6 默认、公共导出字段全面私有化、MessageID 回调透传、trace/Prometheus（含 Histogram）/日志采样/限流、OnHandshake/入站回调超时、NOTICE 定稿均已完成；仍范围外的仅认证数据与 ACK/DENY 由使用方自定义、会话恢复由客户端/业务处理、每 IP 限流、严格 wss 与 Origin 白名单）**：正式 `SpaceManager` 单一数据源与移除兼容双写（主版本候选）、gin/HTTP 适配层拆分（主版本候选）、协议版本/Codec v2/Legacy、认证数据与 ACK/DENY 由使用方自定义、会话恢复由客户端/业务处理（范围外，边界见 `docs/design/design_refactor_plan.md` 第 14 节）、公共导出字段全面私有化（主版本候选）、消息 ID 回调透传、每 IP 限流、统一 trace/Prometheus（最小 Health API 已实施）、OnHandshake/入站回调超时（用户回调责任边界）、严格 wss、可选性能/观测项（默认心跳 legacy、共享 payload 默认逻辑计费、默认 Map/Pool 单分片/单池等）与 NOTICE 中 pool 上游 tag/checksum 人工补全。
- **第四轮后续修复补充（2026-12-20）**：第四轮报告 `docs/design/design_issues_report_round4.md` 第 11 节按条目记录了本轮后续修复（外部 Close 回调重入 Stop、慢消费者限频/单 worker、Reconnect 状态机/通知终态/CloseTimeout、`NoAuth` 优先级、真实 Ping/Pong、认证截止后移与 OnAuth 超时/并发、Stop(nil)/StopTimeout/在途 worker、错误模型高位码、`NewClientMessageWithLimit` 边界、Map 兼容、空间竞态、代理 fail-closed/CIDR、pool FIFO/默认 1s 重试窗口/Stats、示例/测试页/CI 同步等）；本文件中被上述改动取代的旧状态（如 sync.Cond/无限默认重试、connect 本地解析副本、OnConnect 认证预算、静态 AuthData 示例、OnAuth 无超时等）已按当前代码更新标注，剩余缺口见第四轮报告第 11.2 节。

## 0. 结论概览

第二轮大量修复已落地（未认证绝对超时、Stop/Close 完成边界、空间事务化、整帧大小口径、TLS/可信代理、配置快照、覆盖率 100% 等），但本轮发现若干**严重正确性/兼容性缺陷**：

1. **本地 hashmap fork 补丁不完整且不可传递（原 P0，已处理）**：审查时仅修了 `Get`/`Del` 的一部分，其余路径仍可能把已删元素当有效元素，且 `replace` 不传递给下游；已通过移除 fork 并改用自有 `ws.Map` 解决（见“处理状态更新”）。
2. **connect 自动 Listen 引入新回归（P0）**：构造器立即启动读循环，而用户只能返回后设置导出回调字段，存在数据竞争、首条消息/回调丢失；`watchContext` 在回调绑定前即可关闭连接；`OnError`/`AuthProvider` 持续 panic 可直接击穿 goroutine 导致进程崩溃；关闭后仍处理在途 `RES_CONNECT` 帧可把状态写回 `CONNECTED`。
3. **回调重入 `Server.Stop` 可自死锁（P0）**：`OnConnect`/`OnClosed` 等回调在受跟踪的协程内同步执行，回调中调用 `Stop(context.Background())` 会等待自身完成。
4. **资源边界仍存在泄漏/默认风险（P1）**：OnConnect 超时后回调 goroutine 与 inFlight 计数不收敛；写协程 panic 泄漏本地/全局排队字节；全局排队预算默认关闭；慢消费者只丢弃不隔离；默认明文 ws 与无限重连+静态 token 重放。
5. **协议/API 兼容性破坏**：消息类型重排、错误常量改值、`BinaryRouter.Events` 私有化、`idle_timeout` 默认由禁用改 60s、`Server.Config` 可变但运行期无效。
6. **跨模块契约不一致**：connect 与根包在认证（空 AuthData）、Close 完成语义、错误模型、事件严格校验、发送模型（同步直写 vs 异步队列）等方面不一致；`LockExitSpace` 实际重复加锁与文档相反；`FatherSpace` 可绕过校验成环；显式 `ReconnectClient.Close` 不触发 `SetOnClose`。
7. **测试与文档**：100% 语句覆盖率大量依赖白盒私有状态/零值对象/测试钩子，掩盖了写协程 panic 预算泄漏、预算未归零、双倍关闭超时、真实 Close 帧路径等问题；示例首条 `news` 存在竞态，`test/index.html` 仍不可运行。

---

## 1. P0：严重正确性/兼容性问题

### 1.1 本地 hashmap 补丁不完整，仍可能破坏空间/客户端成员一致性（已处理：fork 已移除）

> 状态：已解决。本地 `third_party/hashmap` 与 `go.mod replace` 已删除，根包改用项目自有并发安全 `ws.Map`（`map.go`），不再修改/内嵌第三方包，也不再依赖上游 hashmap。以下为审查时记录，保留作历史依据。

- **证据（审查时快照）**：`third_party/hashmap/hashmap.go:47-65,70-98,109-128,134-198,284-301,342-354`、`third_party/hashmap/list.go:32-36,78-112`、`third_party/hashmap/store.go:24-45`、`space.go:289-291`、`server.go:1597,1604`、`space_round2_test.go:427` 等
- **问题**：
  - `Get` 已跳过 deleted，但 `GetOrInsert` 直接从 `store.item(hash)` 匹配且不检查 `deleted`；`Insert`/`Set` 经 `store.item(hash)` 得到 `searchStart` 后进入 `List.search`，同样可能命中已标记 `deleted` 的元素：`Insert` 误报已存在、`Set` 写入已删元素导致随后 `Get` 读不到、`GetOrInsert` 返回已删旧值。
  - `fillIndexItems` 遍历链表时不检查中途被删除的元素；`deleteElement` 忽略 CAS 失败结果，只要 store 未变化就 `break`，可能残留已删索引；`Del` 未检查 `linkedList.Delete` 的 CAS 返回值，双删可能都返回 true。
  - `Space.Join`/`Server.JoinSpace`/`tryRegisterClient` 忽略 `Insert` 返回值，可能出现 `memberTokens` 已写入而一侧成员表写入失败，造成悬挂/不一致成员关系。
- **建议**：统一所有查找/更新路径跳过或替换 `deleted != 0` 元素（`GetOrInsert`/`Insert`/`Set`/`List.search`/`fillIndexItems`）；修正 `deleteElement` 重试与 `Del` 返回值；检查 `Insert` 返回值并回滚；为 fork 恢复上游测试并新增并发 `Del/Set/Insert/GetOrInsert/Grow` 压测。

### 1.2 `go.mod replace` 对下游不生效，使用者得不到本地 hashmap 补丁（已处理：fork 与 replace 已移除）

> 状态：已解决。已删除本地 fork 与 `replace`，并随 `go mod tidy` 移除 `github.com/cornelk/hashmap` 依赖；公共集合字段改为 `*ws.Map`，不存在下游忽略 replace 的问题。

- **证据（审查时快照）**：`go.mod:38`（`replace github.com/cornelk/hashmap => ./third_party/hashmap`）、`third_party/hashmap/go.mod:1`、`server.go:46,61`、`space.go:17`、`client.go:71-72`、`NOTICE:75-78`
- **问题**：Go 的 `replace` 仅对当前主模块生效；下游以 `github.com/jiaqinglv/wsx` 为依赖构建时会忽略该 replace，解析到未打补丁的 `github.com/cornelk/hashmap v1.0.8`。本地副本为嵌套 module，被 `go list ./...`/`go vet ./...`/CI 覆盖率排除，既无法分发也无法自动验证。
- **建议**：将 fork 改为独立可 `require` 的模块路径并在代码中引用，或把补丁纳入主模块包并更新公共类型引用；至少删除嵌套 `go.mod` 将其纳入 CI vet/race/覆盖率，并恢复 fork 的单元/并发测试。

### 1.3 connect 自动 Listen 与导出回调字段写入竞态，首条消息/回调可能丢失

- **证据**：`connect/client.go:307-311,38-45,341-353,708,932,985`、`connect/reconnect.go:220-267`、`example/connect/main.go:88-107`、`connect/coverage_test.go:79-82`
- **问题**：
  - 构造器在返回前已启动 `go watchContext` 与自动 `Listen`，用户按正常写法在返回后直接赋值 `OnBinaryMessage`/`OnError`/`OnClose`，读循环并发读取这些导出字段且写入方无锁，构成数据竞争；早到消息会丢失回调或走默认行为。
  - `connectSession` 在绑定 `OnClose`/`OnError` 等回调前已创建连接；若 `ctx` 在此期间取消，`watchContext` 可能先关闭连接，随后代理回调未正确绑定。
  - `NewClientConnect` 在返回前 `Listen`，用户同样无法在首批消息前安装回调/事件。
- **建议**：取消默认自动 Listen，提供显式 `Start/Listen`（在回调与事件注册完成后启动）；或为所有导出回调提供受控 setter 并把 `watchContext` 延迟到绑定完成之后；补充 `-race` 下“构造后立即推送消息并同时设置回调”的测试。

### 1.4 connect 用户回调/OnError/AuthProvider panic 未隔离，可导致进程崩溃

- **证据**：`connect/client.go:341-353,1055-1064,775-801,321-328`、`connect/reconnect.go:260-267,301-313,361`、`connect/coverage_test.go:1037-1060`
- **问题**：`ClientConnect.reportError` 直接调用用户 `OnError`，读/心跳/`watchContext` 的 recover 路径再次调用 `reportError`；若 `OnError` 持续 panic，会在 defer 中再次抛出并逃出 goroutine，使进程崩溃。`ReconnectClient` 包装的 `OnError` 直接调用用户 handler 无 recover；`AuthProvider` 在重连循环中调用也无 recover。`OnBinaryMessage`/`OnAuth` 等也未逐个隔离。
- **建议**：connect 复用根包 `safeInvoke` 模式统一隔离所有用户回调（recover + 栈日志 + 有限重入保护），`reportError` 增加重入保护且上报路径本身不可递归；测试改为 `OnError` 每次必 panic 仍不崩溃。

### 1.5 ClientConnect 关闭后仍处理在途消息，`RES_CONNECT` 可把状态写回 `CONNECTED`

- **证据**：`connect/client.go:1066-1093,954-957,646-726`
- **问题**：`Close` 已置 `CLOSEING/CLOSED` 并关闭底层连接时，读协程仍可能对已读出的帧继续 `handleMessage`；收到 `RES_CONNECT` 时无条件写 `Status = CONNECTED`。之后出现“已连接但 Conn=nil”的矛盾状态，第二次 `Close()` 重新走完整关闭流程，导致 `OnClose`/内部 hook 重复执行；其它类型消息也会在关闭后被继续分发。
- **建议**：`handleMessage` 入口/分发前在锁内校验状态，关闭中/已关闭直接丢弃并返回 false；`RES_CONNECT` 仅在允许的状态迁移下更新；增加单向终态与 `finish` 一次性保护。

### 1.6 根包用户回调内重入 `Server.Stop` 会自等待死锁

- **证据**：`server.go:432-449,1169-1172,1212-1226,1012,1183`、`client.go:1124-1144,1186-1190,1301`
- **问题**：
  - `OnConnect` 运行在受 `inFlight` 跟踪的 goroutine 内；`Stop` 先 `inFlight.wait(ctx)`，若回调内调用 `srv.Stop(context.Background())`，Stop 等待该回调返回、回调等待 Stop，永久死锁。
  - `OnClosed` 在 `Stop` 的关闭 worker/读协程中同步执行；回调内调用 `Stop` 会使内层 Stop 等待 `stopDone`，外层 Stop 等待回调返回；读/心跳协程内同理会被 `wg` 等待形成自锁。
- **建议**：用户回调改为异步独立通知队列/worker，避免在受 `wg`/`closeTracker`/`inFlight` 跟踪的协程内同步执行；或识别重入 Stop 并返回明确错误/立即返回，避免自等待。

---

## 2. P1：自动重连与 connect 客户端

### 2.1 显式 `ReconnectClient.Close()`/ctx 取消不会触发用户 `SetOnClose`

- **证据**：`connect/reconnect.go:596-615,228-247`、`connect/reconnect_test.go:866-895`
- **问题**：`stop()` 先把 `c.current=nil` 再关闭连接，会话 `OnClose` 代理判定 `wasCurrent=false`，用户 `SetOnClose` 永不回调；而直接关闭 `Current()` 会触发，行为不一致且与 README 说明不符。
- **建议**：明确 OnClose 语义并在 `stop` 中显式派发（保证只触发一次、顺序确定），或区分连接断开回调与客户端关闭回调。

### 2.2 关闭/取消竞态仍可能触发 `OnReconnectFailed`/`OnReconnect`，认证发送错误分类过宽

- **证据**：`connect/reconnect.go:270-273,361-383,583-593,596-622`
- **问题**：`Close`/ctx 取消与认证发送并发时，取消导致的写错误会被包装成“不可重试认证错误”触发 `OnReconnectFailed`；`stop` 先入队失败回调后关闭通知入口，抢在 `stopNotifier` 前执行会让主动关闭也收到失败回调；`setCurrent` 后未再检查 stopped 即 `Listen`/`fireOnReconnect`，可能在 Close 后派发重连成功。认证帧写失败可能只是瞬时网络错误，一律不可重试会让一次竞态终止自动重连。
- **建议**：`stop` 置 `stopped=true` 后立即关闭通知入口再关连接；循环在 `failReconnect`/`Listen`/`fireOnReconnect` 前重新检查 stopped/ctx；仅将 `AuthProvider` 返回错误/配置错误等确定性错误判为不可重试，网络写失败按可重试处理。

### 2.3 服务端拒绝认证仍触发 `OnReconnect`，默认无限重连 + 静态 token 重放

- **证据**：`connect/reconnect.go:20-23,92-98,158-171,301-313,332-383`、`connect/client.go:524-547`、`README.md:641-653`
- **问题**：认证帧发送成功即回调 `OnReconnect`，随后服务端拒绝关闭连接；默认 `MaxRetries<=0` 无限重试且静态 `AuthData` 原样重放。永久失效 token 会无限冲击认证路径；业务先看到“重连成功”再断线，无法区分网络抖动与永久认证失败。
- **建议**：增加服务端 AUTH ack/拒绝分类（或利用关闭码/错误消息），确认后才进入 connected 并触发 `OnReconnect`；认证拒绝/被踢设置不可重试终止；默认有界重连窗口或认证失败停止策略，支持 `AuthProvider` 刷新凭据。

### 2.4 `ClientConnect.Close` 并发第二次调用提前返回、无超时、回调错误被吞，与根包语义不一致

- **证据**：`connect/client.go:646-750`（655-667、701-725）、`client.go:881-900,1024-1151`、`connect/design_lifecycle_test.go:324-351`、`connect/clientServer.go:102-114`
- **问题**：`finish` 先把 `Status=CLOSED`，之后才同步执行用户 `OnClose`/内部 hook；并发第二次 `Close` 见 `CLOSED` 直接返回 nil，调用方可能在清理完成前释放资源；`CLOSEING` 等待 `closeDone` 无超时/ctx，而根包返回 `ErrCloseTimeout`；用户 `OnClose` 返回的普通 error 被吞掉（仅 panic error 返回）。覆盖率测试虽名为验证并发等待，但没有断言第二次 Close 阻塞。
- **建议**：统一根包/connect 完成边界：`CLOSED/CLOSEING` 均等待 `closeDone`（带超时/ctx 错误），`closeDone` 在回调与 hook 完成后关闭；普通回调错误按统一策略合并返回；修正测试断言第二次 Close 必须等待。

### 2.5 无 `AuthData`/空认证数据路径不可用且各入口行为矛盾

- **证据**：`connect/reconnect.go:72-73,269-274,301-313`、`connect/client.go:527-547,803-852,910-918,995-1001`、`connect/clientServer.go:297-302`、`message.go:67-77`、`client.go:1333-1342,1362-1391`
- **问题**：`ReconnectConfig.AuthData` 为空时跳过 `SendAuthData`，`IsAuth` 永为 false：心跳永久等待不启动，收到服务端任意非 AUTH 消息主动关闭并触发重连；而 `NewClientConnect(conf, nil, ...)` 无条件调用 `SendAuthData(nil)` 因 AUTH 空 payload 非法直接失败。根包 `default_accept_auth=true` 仍要求收到 AUTH 帧才标记已认证，语义易误解。
- **建议**：明确并统一是否需要认证的契约（显式 `NoAuth/RequireAuth` 或空数据跳过并标记本地就绪）；客户端不应以本地 IsAuth 拒绝服务端下发的合法消息；心跳条件与本地认证标记解耦；`NewClientConnect` 对 nil/空 `authData` 跳过发送；同步文档/示例。

### 2.6 `NewReconnectClient`/`NewClientConnect` 返回前已启动监听，首批服务端消息丢失

- **证据**：`connect/reconnect.go:193-202,208-276`、`connect/clientServer.go:288-315`、`connect/client.go:308-311,513-522`、`example/basic/main.go:38-45`、`example/reconnect/main.go:104-132`、`README.md:553,674`
- **问题**：`example/basic` 在 `OnAuth` 中立即发送 `news`；`NewReconnectClient` 构造期间发送 AUTH 并 `Listen`，用户只能在返回后 `On("news", ...)`，事件可能先到并因无处理器被静默丢弃；示例首次连接可能收不到 `news`。README 声称内部调用方延迟到回调安装完成后再 Listen，与实际时序不符。
- **建议**：构造器完成拨号但不认证/不 Listen，由显式 `Start` 在事件/回调注册后发送 AUTH 并监听；或在构造配置中接受初始事件/回调并在 Listen 前原子安装；文档与示例同步。

### 2.7 `WebSocketClientServer.NewClientConnect` 存在“未绑定关闭钩子即关闭”竞态，僵尸客户端仍被登记

- **证据**：`connect/clientServer.go:268-316`、`connect/client.go:307,316-339`
- **问题**：`Start(ctx)` 的 ctx 在拨号/认证期间取消时，`watchContext` 可能先关闭已完成构造的客户端（此时 `onCloseHook` 未绑定），随后 `NewClientConnect` 只检查 `stopped/stopping/shutdown`，仍把已关闭客户端登记进 `Clients` 并 `Listen`，返回 nil；该僵尸客户端不会被 hook 移除，长期占用列表。
- **建议**：登记前在锁内检查 `ctx.Err()` 与客户端状态（CLOSED/CLOSEING），已关闭直接返回错误且不加入 `Clients`；将关闭钩子绑定提前到任何可能触发关闭的路径之前，或在登记后发现已关闭立即移除并返回错误。

### 2.8 `WebSocketClientServer.Stop` 忽略单客户端 Close 错误并标记成功

- **证据**：`connect/clientServer.go:102-114,152-165`、`connect/coverage_test.go:1221-1237`
- **问题**：`Close()` 返回非 nil 仅记录日志，`Stop` 仍返回 nil 并清除全部跟踪；调用方无法感知部分客户端回调失败/关闭异常。测试明确接受该吞错行为。
- **建议**：聚合/返回首个小错误（或明确区分“连接已关闭但回调报错”），更新测试期望。

---

## 3. P1：根包核心生命周期与并发

### 3.1 `OnConnect` 超时后回调 goroutine 与 `inFlight` 计数不收敛，阻塞后续 Stop

- **证据**：`server.go:422-450,560-565,1169-1172`、`round2_test.go:354-394`
- **问题**：`invokeOnConnect` 超时后只关闭连接并返回，但回调仍在 goroutine 中运行且继续持有 `inFlight`；忽略 ctx 的阻塞回调会持续泄漏 goroutine，且 `Stop` 每次卡在 `inFlight.wait`，Background ctx 下永久无法完成；超时返回后连接配额已释放，可被持续触发累积大量 goroutine。
- **建议**：对 OnConnect 增加有界并发/信号量；明确超时后回调隔离/回收策略，避免无限期阻塞停止；向回调传递可取消 ctx 并纳入指标；补测超时后 `Stop` 收敛和 goroutine 数量。

### 3.2 写协程 panic 时漏释放本地/全局排队字节预算

- **证据**：`client.go:661-665,688-695,643-680,903-915`
- **问题**：`writeLoop` 从 `sendCh` 取出消息后只有 `writeMessage` 正常返回才 `releaseQueuedBytes`；若写路径 panic，`recoverWriteLoop` 只上报并触发异步关闭，当前正在写出的消息已不在 `sendCh`，`releaseRemainingQueuedMessages` 扫不到，本地 `queuedBytes` 与 `Server.globalQueued` 永久泄漏；`drainSendQueue` 同理。配置 `MaxTotalQueuedBytes` 时多次 panic 后所有客户端将永久 `ErrQueuedBytesExceeded`。
- **建议**：取出消息后用 `defer`/统一路径归还字节，panic/Close 路径核对在途帧预算；补充 panic 后预算归零测试。

### 3.3 认证成功未重置心跳时间，慢认证连接会被立即判定心跳超时

- **证据**：`client.go:144-145,1384-1390`、`server.go:861-870`
- **问题**：`HeartbeatTime` 初始化为连接创建时间，AUTH 成功只 `SetAuth(true)` 与刷新读截止，不更新心跳时间；若认证耗时超过 `HeartbeatTimeSeconds`，认证成功后下一轮 `CheckHeartbeat` 立即以心跳超时关闭连接。
- **建议**：认证成功时 `updateHartBeat()` 或记录认证完成时间；`CheckHeartbeat` 以认证完成/最近心跳为基准；补“慢认证后心跳不误杀”测试。

### 3.4 Ping/Pong 控制帧刷新心跳但不刷新读截止，纯控制帧保活会被 `IdleTimeout` 断开

- **证据**：`client.go:202-242,1260-1270,1293-1296`、`README.md:323,706`
- **问题**：gorilla `ReadMessage` 内部消费控制帧不返回外层循环，`applyReadDeadlineBeforeRead` 只在初始设置一次读截止；即使 Ping/Pong handler 持续 `updateHartBeat`，到达原 `IdleTimeout`（默认 60s）仍会读超时断开；默认 `EnableHeartbeat=false` 时纯控制帧长连接受影响。
- **建议**：已认证连接的 Ping/Pong handler 中刷新读截止（未认证仍保持绝对认证截止）；补仅发送控制帧的集成测试。

### 3.5 `releaseTask` 带 deadline ctx 被提前取消时不响应 `ctx.Done()`

- **证据**：`server.go:1110-1135`
- **问题**：带 Deadline 的 ctx 直接调用 `Task.ReleaseTimeout(remaining)`，内部使用 `context.WithTimeout(context.Background(), remaining)`，不响应外层 ctx 的提前 cancel；调用方 cancel 后仍阻塞到原 deadline 或任务结束；与无 deadline 分支的 `select` 语义不一致。
- **建议**：任务池释放支持传入 context 或在 deadline 分支用 `select` 竞争 `ctx.Done()` 与释放完成；保留可重试完成信号；补提前 cancel 立即返回测试。

---

## 4. P1：空间领域模型

### 4.1 `Client.LockExitSpace` 实际重复加锁，按文档持锁调用会自死锁

- **证据**：`client.go:448-457`、`README.md:461-463`
- **问题**：README 说明调用方已持有 `c.RWMutex` 时调用 `LockExitSpace` 内部不再重复加锁，但实现仍执行 `c.RWMutex.Lock()`，与 `ExitSpace` 相同；按文档先持锁调用立即死锁。
- **建议**：`LockExitSpace` 只调用 `exitSpaceLocked`，由 `ExitSpace` 负责加锁；补持锁调用测试。

### 4.2 `FatherSpace` 可绕过同 Server/删除/自引用/成环校验，`JoinSpace` 校验与注册非原子

- **证据**：`space.go:111-120`、`server.go:1572-1610,1633-1638`、`README.md:498-500`
- **问题**：`SetFatherSpace` 只加锁赋值，不做校验；注册后可设置跨 Server、已删除父空间、自引用或 A↔B 环，`JoinSpace` 校验被完全绕过，`DeleteSpace` 也不清理跨 Server/未注册子引用。`JoinSpace` 校验完父指针后释放父空间锁再获取子空间锁注册，期间并发 `SetFatherSpace` 可替换父引用。
- **建议**：父子校验/设置收口到统一锁域；`SetFatherSpace` 校验非自引用、父未删除且同 Server/已注册（或注册后冻结拒绝修改）；注册时在临界区重新读取校验；补跨 Server/删除/成环测试。

### 4.3 `Space.Name` 可变导致注册表/客户端索引不一致并可误删其他空间关系

- **证据**：`space.go:13-16,423-456`、`server.go:1553-1608,1631-1639,1093-1106`
- **问题**：Name 仍导出可写且无 Rename 事务；客户端同时加入 A、B，把 A.Name 改为 "b" 后退出 A 时 `removeClientLocked` 会额外 `c.Spaces.Del(s.Name)` 误删 B 的关系；`DeleteSpace(旧名)` 按新 `space.Name` 清理会留旧 key；`JoinSpace` 提前捕获 name 并发修改后注册表 key 不一致。
- **建议**：提供事务性 Rename（重建所有索引或校验无成员），或只读化 Name；清理客户端关系时按“指向该空间指针的所有 key”删除。

### 4.4 `Space.Join` 未拒绝空 `Name`，空名成员删除时客户端残留悬挂 key

- **证据**：`space.go:212-291,423-427`、`client.go:435-437`、`server.go:1553-1554`
- **问题**：`Client.JoinSpace`/`Server.JoinSpace` 拒绝空名，但直接调用 `Space.Join` 或手工构造 `&Space{}` 可把成员写入 `c.Spaces[""]`；`removeMemberIfMatch` 因 `if s.Name != ""` 跳过客户端侧删除，留下悬挂 key。
- **建议**：`Space.Join` 校验 `s.Name != ""`；删除路径也清理空 key 或禁止空名空间进入成员关系。

### 4.5 广播/单播快照校验与入队之间仍有 TOCTOU，错误契约不稳定

- **证据**：`space.go:530-578,619-634,674-689,707-727,776-795,809-826`
- **问题**：`isCurrentMember`、`getStatus`、`policy.verify` 与发送分步执行，成员检查后退出/关闭仍可能收到帧；关闭竞态会把 `ErrClientClosed` 作为广播错误聚合，而契约要求关闭成员静默跳过；空间在 `isDeleted` 检查后并发删除时 `isCurrentMember` 返回 false，广播返回 nil 而非已删除错误；`[]error` 无成员 ID，无法定位慢消费者/失败目标。
- **建议**：明确窄竞态窗口或版本复核；循环结束后再校验 deleted；错误聚合携带 client ID（或返回结构化结果）。

### 4.6 `Client.Close`/panic 清理跳过值为 nil 的 `Spaces` 条目，panic 删除不校验版本

- **证据**：`client.go:941-962,1077-1088`
- **问题**：两处 `c.Spaces.Range` 只在 `space != nil` 时记录待退出 key，值为 nil 的 key 永不删除；panic 分支 `deleteClientOnly(c.ID)` 不按成员版本校验，极端 ID 复用时可误删同 ID 新成员。
- **建议**：遍历时同时清理 nil 值 key；panic 清理复用 `removeMemberIfMatch` 版本校验。

### 4.7 发送 API 状态与 `Type==0` 校验不一致

- **证据**：`space.go:720-727,754-761,788-795,821-831`、`client.go:779-791`
- **问题**：`Space.Send/SendBytes/SendText` 只拒绝 `CLOSEING/CLOSED`，对 `NO_CONN` 继续发送，而 `Space.SendData` 只允许 `CONNECTED`；`Space.SendData`/`Server.SendClient` 拒绝 `Type==0`，但 `Client.SendData`/`connect.SendData`/`NewSendMessage` 允许 `Type==0` 构造发送，接收端必然判非法。
- **建议**：统一所有发送入口状态机与 `NO_CONN` 错误语义；`NewSendMessage` 与所有 `SendData` 前置拒绝 `Type==0`。

### 4.8 示例与空间测试直接写 `Client.Name`/内部 map

- **证据**：`example/basic/main.go:35`、`example/space/main.go:38`、`space_design_test.go:242,410`、`space_round2_test.go:427`
- **问题**：示例认证回调直接 `c.Name = ...`，与框架 `/Close`/`ReName` 的加锁读写存在竞态；测试大量直接向 `Clients`/`Spaces`/`FatherSpace`/`deleted` 写入绕过不变量，未覆盖并发成员增删重插、持锁 `LockExitSpace`、注册后 `SetFatherSpace` 等路径（原上游 hashmap 并发问题已通过 `ws.Map` 消除，上述真实 API 路径测试仍待补）。
- **建议**：示例改用 `ReName`；补充真实 API + 并发回归测试，减少直接操纵内部 map。

---

## 5. P1：协议、错误、配置、公共 API 与传输

### 5.1 消息类型重排与常量删除破坏 wire/编译兼容

- **证据**：`message.go:11-19,127-130`、`test/index.html:13-18`、`docs/design/design_refactor_plan.md:280`
- **问题**：旧版 `BL_MESSAGE=6`、`SYS_MESSAGE=7` 及 8..19 公开常量被移除/重排；旧客户端类型 6 会被新服务端按 `SYS_MESSAGE` 严格解析并丢弃，类型 7 落入自定义二进制分支被误路由；引用旧常量的外部代码编译失败；无版本协商/兼容解码。
- **建议**：线上保持旧枚举值或增加协议版本协商/旧版解码适配；保留 deprecated 常量别名一个迁移周期，或在 README 给出明确破坏性变更与迁移表。

### 5.2 `Server.Config` 可变但运行期无效，`ServerOption` 修改被静默忽略

- **证据**：`server.go:53,122-130,695-706,1344-1352,1387,1403`、`README.md:82,369`
- **问题**：`NewServer` 先建立内部 `ws.cfg` 规范化快照，再把独立 clone 赋给导出 `Server.Config`；`configSnapshot()` 永远优先内部 `ws.cfg`。用户在 `ServerOption` 中修改 `s.Config.TLSCertFile/MaxConnections/MaxMessageSize` 或运行期修改均不生效，`Start` 也只校验旧快照；可能误以为启用了 TLS/限额。
- **建议**：私有化内部配置或导出只读快照；若保留 `Server.Config`，在 `ServerOption` 执行后重新 Clone/ApplyDefaults/Validate 生成最终快照，或在 Start 前检测不一致并报错。

### 5.3 错误模型未真正统一，旧错误码数值变更破坏兼容

- **证据**：`error.go:21-53,69-110,171-175,249-253,327-331`、`server.go:672,693,708,1550-1558,1618-1629,1669-1683,1691-1705`、`client.go:433,436,451,462,475,479,802,813,824,835`、`space.go:50,214-282,699-830,834-842`
- **问题**：旧 `CLIENT_ERROR_*` 9/10、`SPACE_ERROR_*` 11..14 改为 100/101、200..203，外部比较 `GetType()`/日志分类失配；大量公共 API 仍返回临时 `errors.New`，不包装哨兵/不实现 `errors.Is`；配置 `*Error` 全部 Code=0；`WSEventError/ClientError/SpaceError.Is` 注释称转发底层 cause 但 `Unwrap()` 恒 nil 且无 cause 字段；`*Error` 未实现旧 `WebsocketError`；`Space.GetClient` 未找到返回 `(nil,nil)`。
- **建议**：提供旧错误码迁移说明/兼容层；统一公共 API 返回 `*ws.Error` 或哨兵（含稳定 Code/Cause）；修正 Is/Unwrap 注释与实现；新增 `Lookup/FindClient` 返回 not-found 错误。

### 5.4 `idle_timeout` 默认从禁用改为 60s，升级后可能静默断开长连接

- **证据**：`config.go:19,61-65,90-92`、`server.go:1356-1359,1414-1424`、`client.go:1209-1215,1260-1270`
- **问题**：旧 `IdleTimeout=0` 表示无读空闲超时，当前 0 变为默认 60s；未开启 heartbeat 且不发业务 HEARTBEAT 的既有客户端升级后会周期断开。`IdleTimeout=-1` 文档称禁用，但 `http.Server.IdleTimeout` 仍设为 60s。
- **建议**：在版本说明/迁移指南醒目标注该安全默认变更或提供兼容开关；统一 `http.Server.IdleTimeout` 与业务 -1 语义并补测试。

---

## 6. P2：协议/配置/API/传输细节

### 6.1 配置校验与语义细节遗漏

- **证据**：`config.go:102-168,171-194`、`server.go:221-239,69-99`
- **问题**：TLS 只校验文件成对配置，不校验文件存在/可读/匹配，错误延迟到 Start；`TrustedProxies` 静默跳过空白项而 `EventNameWhitelist` 拒绝空白项，且白名单只 TrimSpace 判空但保存原值（`" news "` 校验通过但无法精确匹配 "news"）；除 IdleTimeout=-1 外其他限制无法显式禁用，0/-1 语义不统一；`Validate` 允许 MaxMessageSize=0 但未 ApplyDefaults 时其他路径可能按无限制理解。
- **建议**：校验 TLS 文件可加载或在文档明确 Start 阶段校验；统一集合空白项处理与白名单 trim；定义并文档化 0/-1 语义表；补校验单测。

### 6.2 `trusted_proxies` 全可信链回退最左值可伪造，`RemoteAddr` 格式不一致

- **证据**：`server.go:306-350`（尤其 349）、`server.go:270-285,548-552`
- **问题**：XFF 链全部为可信代理时最终返回最左侧（最易伪造）地址；攻击者构造 `X-Forwarded-For: 127.0.0.1` 且直连可信代理时可伪造回环地址用于绕过基于 IP 的审计/限流。解析命中 XFF 时 `RemoteAddr` 变为纯 IP 无端口，未命中保留 `ip:port`，同一字段格式随配置变化。
- **建议**：全可信链时不要回退最左值（使用真实对端或拒绝/忽略）；明确 `RemoteAddr` 统一格式或文档记录差异。

### 6.3 `X-Forwarded-Proto`/`Endpoint` 未校验直连对端是否可信

- **证据**：`server.go:173-187,384-396,1302-1311`
- **问题**：`endpointScheme` 在 `TrustProxy=true` 时只读 `X-Forwarded-Proto: https`，不校验 RemoteAddr 是否为可信代理，任意直连客户端可伪造使 `Transport.Endpoint` 变 wss；`Endpoint()` 无请求上下文时无法反映反代 TLS；多个 XFP 值/大小写/列表未按代理链解析。
- **建议**：复用 `resolveRemoteAddr` 的可信代理校验，按代理链解析 XFP；明确 `Endpoint()` 反代场景规则或提供外部 scheme/host 配置。

### 6.4 发送/解析边界校验缺口与心跳 payload 不一致

- **证据**：`message.go:39-53,67-89`、`client.go:780-791`、`connect/client.go:577-586,1129-1133`、`test/index.html:42-55`、`client.go:1325-1331,1488-1491`
- **问题**：`NewSendMessage`/`Client.SendData`/`connect.SendData` 不拒绝 Type=0；`NewClientMessageWithLimit(cmd,1/2/3)` 未校验 max>=4，可能把合法 4 字节帧报 TooLarge 且错误优先级不一致；旧版本 max 解释为 payload 现改整帧是静默语义变更；connect 心跳固定发 `{20}`，`test/index.html` 发空格，协议未定义心跳 payload 约定；二进制解析失败会断开，而文本/SYS_MESSAGE 解析失败仅上报继续；文本超限报 DATA_SCHEMA_ERROR 而二进制 gorilla 读限制报 WS_READ_MESSAGE_ERROR。
- **建议**：构造器与 SendData 统一拒绝 Type=0；校验 max>=4 并固定错误优先级；统一心跳空 payload 或保留字节约定；统一畸形/超限帧关闭策略与错误分类（MESSAGE_TOO_LARGE 等）。

### 6.5 `EventMessage` 严格解析根包/connect 不一致，MessageID 未暴露

- **证据**：`event.go:17-21,28-70`、`client.go:1432-1461,1480-1519`、`connect/client.go:965-982,1007-1023`、`README.md:331`
- **问题**：根包严格拒绝未知字段/尾随 JSON/非法事件名并应用白名单，connect 仍直接 `json.Unmarshal`，无未知字段/长度/控制字符/白名单校验；`EventMessage.MessageID` 线路存在但回调签名不传递；`DisallowUnknownFields` + base64 `[]byte` 对旧客户端是行为收紧（旧数值 message_id/原始字符串 data 会报错）且无版本协商；`validateEventName` 允许空白事件名；`handleMessage` 中事件名为空分支在解析之后不可达。
- **建议**：抽出公共严格事件解析供根包与 connect 共用；回调传递 MessageID 或增加带完整 EventMessage 的 API；严格化作为协议版本变更或兼容开关；统一空白事件名/白名单规范化。

### 6.6 错误事件分类覆盖不足，部分已定义错误码从不产生

- **证据**：`error.go:27,37-38,43,52,64-66`、`client.go:585-613,1442-1449,1451-1461,1507-1519`、`connect/client.go:930-937,965-1023,1048-1050`
- **问题**：`UNSUPPORTED_MESSAGE_TYPE`、`QUEUE_FULL_ERROR`、`MESSAGE_TOO_LARGE`、`CLIENT_ERROR_RED_MESSAGE`、`SPACE_ERROR_EXIT`、`ErrorCategoryServer`、`ErrorCategoryMessage` 全仓库无实际使用；队列满/超预算只返回错误和计数，不触发 `OnError` 的 QUEUE_FULL_ERROR；OnSystemMessage/OnTextMessage 为 nil 时静默丢弃不报错；超限文本报 DATA_SCHEMA_ERROR；connect 回调错误分类与根包不一致（OnAuth 失败报 DATA_SCHEMA_ERROR、Emit/未知二进制未包装 `ErrEventNotFound`）。
- **建议**：将队列满/超限/无处理器映射到已定义错误码并触发 OnError；统一根包/connect 回调错误分类；connect 包装统一哨兵错误。

### 6.7 `BinaryRouter` API 破坏且未接入 Server 分发

- **证据**：`router.go:12-52,95-111`、`README.md:211-226`
- **问题**：旧导出 `BinaryRouter.Events` map 私有化为编译破坏且 README 无迁移示例；路由器不接入 `Server.OnBinaryMessage`，注册后不会自动接收连接消息；`Emit` 用 `slog.Default()` 且 handler 错误未包装统一类别；key 类型 uint32 与 ClientMessageType 不一致。
- **建议**：提供兼容迁移说明/方法；提供 Server 接入入口或明确降级定位；统一 logger 与错误类型。

### 6.8 核心包强耦合 gin/Kratos，`Transport.Request` 存在数据竞争

- **证据**：`server.go:19,44,375,453`、`transport.go:28-85`、`server.go:400-419,499-519`
- **问题**：公共 API 暴露 `Router *gin.Engine`/`Upgrade(*gin.Context)`，必须引入 gin 与 Kratos http.Header；`Transport.Request()` 无锁读 `tr.request`，而 `ensureTransport` 在 411 行无锁写、`Upgrade` 另一处加锁写；并发访问存在数据竞争；`PathTemplate` 直接取 URL.Path；`buildTransport` Endpoint 含 path 而 `Server.Endpoint()` 不含 path。
- **建议**：拆分 gin/HTTP 适配层；request 读写统一加锁或构造后只读；明确 Endpoint/PathTemplate 语义并文档注明 Transport 仅服务端可用。

### 6.9 `connect` 配置缺少握手头/TLS 选项，服务端两个超时相互挤占

- **证据**：`connect/client.go:71-87,177-187`、`server.go:226-238,371-373,504-514,554-569`、`config.go:33-34,84-89`
- **问题**：`ClientConfig` 无 Header/TLS 配置，`dialWebSocket` 固定 `DialContext(ctx,url,nil)`，无法直接发送 Authorization 等握手头；服务端认证截止时间在 OnConnect 之前设置且默认 connect/auth timeout 均 10s，OnConnect 合法耗时接近 10s 会耗尽认证预算导致握手后几乎无时间发送 AUTH。
- **建议**：为 ClientConfig 增加 Header/TLS 配置并文档化；服务端在 OnConnect 成功后再设置/刷新认证截止时间，或把 connect 超时计入认证预算并文档化超时关系。

### 6.10 文档/示例/`test/index.html` 剩余不一致

- **证据**：`test/index.html:20,42-55,59-62,64-69`、`README.md:55,649,713,642`、`connect/reconnect.go:799-806,583-593`、`docs/design/design_refactor_plan.md:262-267,299`、`docs/design/design_issues_report.md:210`
- **问题**：`test/index.html` 仍连接硬编码内网地址、AUTH 发送裸字符串、EventMessage 示例数值 message_id/非 base64 data、onclose 内继续 send；README 声称关闭错误统一映射 `ErrReconnectNotConnected`，但 `mapReconnectSendError` 只映射本地 `errConnectionClosed`；旧错误 Is “转发底层 cause” 与实现不符；MessageID 不传回调未说明；`go_routine_size=0` 默认 `4*GOMAXPROCS` 未说明；`OnReconnectFailed` err 在 lastErr nil 时是合成错误非原始错误；设计文档仍有过期“待完成”与“已同步”表述。
- **建议**：修正/移除 `test/index.html`；补全 README 语义说明；修正重连错误映射/失败原因保留；同步设计文档进度。

---

## 7. P1/P2：安全、资源与背压

### 7.1 全局排队预算默认关闭，默认队列上限过高

- **证据**：`config.go:29-38,69-98`、`client.go:19-24,554-615`、`server.go:1448-1498`、`README.md:75-76,716-720`
- **问题**：默认 `MaxConnections=10000`、`MaxQueuedBytes=64MB`、`MaxTotalQueuedBytes=0`（不限制），理论排队内存约 640GB；0 字节消息不占字节预算；慢消费者队列满/超预算只 `recordDropped` + 返回错误，不关闭/隔离/日志/服务级聚合；调用方忽略广播 `[]error` 时故障静默。
- **建议**：下调单连接默认队列并给 `MaxTotalQueuedBytes` 安全默认（或按连接数自动钳制）；提供慢消费者策略（连续满队断开/标记/踢出）与丢弃日志/指标；计费考虑消息对象成本。

### 7.2 慢消费者无隔离，广播持续重复失败

- **证据**：`client.go:545-551,585-614`、`space.go:576-578,632-634,687-689`
- **问题**：队列满只丢帧不降级/移除；空间广播每次继续对慢成员加锁、检查预算、尝试入队，错误集合按 N 线性增长；只有 per-client DroppedMessageCount 可静态查询。
- **建议**：可配置慢消费者处理策略与聚合计数/指标；广播路径对持续失败成员建议隔离。

### 7.3 缺少每 IP 并发/速率与认证尝试限制

- **证据**：`config.go:14-44`、`server.go:352-371,303-350`
- **问题**：只有全局 `MaxConnections`，无基于可信代理解析后地址的每 IP 并发上限、握手/认证速率限制与失败退避；单 IP 可占满配额或持续尝试认证。
- **建议**：增加可选每 IP 并发连接上限与令牌桶限速（建连/认证失败），以有效地址为键并指标化拒绝数。

### 7.4 默认明文 ws 与认证 token 明文传输

- **证据**：`config.go:39-41`、`server.go:226-238`、`connect/client.go:177-187`
- **问题**：默认无 TLS，connect 默认拨号不强制 wss，ClientAuthMessage/AuthData 明文传输。
- **建议**：文档/示例默认展示 TLS/wss 配置；可提供严格模式强制 wss 或启动告警；说明客户端证书校验配置。

### 7.5 日志/错误脱敏不完整

- **证据**：`connect/client.go:89-135,221-228`、`connect/reconnect.go:361-370,583-591`
- **问题**：脱敏仅用于首次 dial 失败日志；返回的原始 err 与 `OnReconnectFailed` cause 可能含完整 URL/token；`redactURL` 不脱敏 path 中 token；`redactLogError` 无边界 `ReplaceAll` 短 query 值（如 `token=1`）会破坏错误文本；Reconnect 无用户 OnError 时底层错误直接丢弃、无重连日志；example/connect 未注入 Logger。
- **建议**：统一脱敏错误构造，按 URL 结构脱敏 userinfo/path/query；结构化日志替换；Reconnect 默认用 conf.Logger 记录重连/失败原因；示例注入 logger。

### 7.6 `OnAuth`/未认证阶段回调无超时约束

- **证据**：`client.go:1259-1270,1362-1391`、`server.go:827-858`
- **问题**：认证截止时间只作用于读，`OnAuth` 在读协程同步执行无超时，慢回调可超过 auth deadline 后仍 SetAuth(true)；未认证清理依赖可选心跳开关。
- **建议**：为 OnAuth 等回调提供受认证截止约束的 ctx/超时和并发上限；回调返回后校验连接状态再提交 IsAuth；心跳/超时清理与可选开关解耦。

### 7.7 本地 fork 缺测试与 CI 覆盖，NOTICE 归属不完整（已处理：fork 已移除）

- **状态**：本地 `third_party/hashmap` 已删除、`github.com/cornelk/hashmap` 依赖与 NOTICE 对应条目已移除，上述 fork 测试/嵌套 module/补丁归属问题随之关闭。
- **仍待处理（NOTICE 其余部分，2026-12-20 时点；截至 2026-12-24 B23 已最终定稿，按本地项目代码处理并保留归档说明、不声称上游 tag/checksum）**：`NOTICE` 中 `internal/pkg/pool` 上游 tag/校验信息当时仍为“待补充/未确认”，`test` 页面/遗留资源问题见第 9.5 节。

---

## 8. P2：性能、可观测性与资源效率

### 8.1 心跳全表扫描 + 超时客户端串行阻塞关闭

- **证据**：`server.go:754-809,812-895`（扫描 828-874，串行关闭 877-892）、`client.go:989-1022,1070`
- **问题**：每 1s 单 goroutine 全表 `Range`，每连接两次 RLock 与写锁竞争；超时/未认证连接同步逐个 `Close`，每个可能等排空 1s+writer 1s+无超时 OnClosed，批量超时拖长心跳周期并延迟其他连接清理。
- **建议**：心跳时间原子时间戳/分片扫描/最小堆；超时连接改有界异步关闭 worker，不阻塞 ticker。

### 8.2 空间广播 O(n) 串行 + 每成员重复加锁 + 错误线性聚合

- **证据**：`space.go:526-693,303-343,380-396,483-514`
- **问题**：每次广播调用方串行遍历，快照后逐成员再取空间锁 `isCurrentMember` 及多次客户端锁；`snapshotClients` 二次分配；开启 `RecheckAuthOnSend` 时用户回调在发送协程逐成员同步执行；错误按失败数线性增长。
- **建议**：快照内一次性携带状态/token 避免二次空间锁；每成员一次客户端锁批量读取/入队；大空间用空间级分发队列/分片 worker；错误聚合截断/计数；慢回调与发送解耦。

### 8.3 Stop 关闭成本/并发固定，万级连接下不可控

- **证据**：`server.go:922-1029`（`stopClientCloseConcurrency=16`）、`client.go:1070,989-1022`、`server.go:1156-1191`
- **问题**：关闭并发固定 16 不可配，单 Close 最坏 1s 排空+1s writer，已关闭等待 closeDone 再 1s；万级连接停止可达数百秒，超时后 worker 后台运行且 closingClients 标记遗留；Stop 多阶段串行无总体预算/阶段耗时观测。
- **建议**：关闭并发可配置/自适应；可配排空超时；增加总关闭预算与阶段进度/耗时指标；超时记录剩余客户端数。

### 8.4 connect 读写共用 `SendMutex`，慢写阻塞入站分发与控制帧

- **证据**：`connect/client.go:160-175,409-426,429-446,923-985`
- **问题**：`SendMutex` 同时保护网络写（最长 WriteTimeout 10s）和回调字段可见性 barrier；对端不读/网络拥塞时读协程处理入站消息、心跳、On/Off、Send、Ping/Pong 全部阻塞；Ping/Pong 本可并发却走 barrier；barrier 也无法消除外部直接赋值回调字段的竞态。connect 无根包式有界发送队列/背压。
- **建议**：回调字段用独立锁/atomic/不可变快照；SendMutex 只包 WriteMessage；控制帧不取写锁；评估 connect 有界队列或明确同步写阻塞语义。

### 8.5 `WebSocketClientServer.Stop` 串行关闭且移除客户端 O(n²)

- **证据**：`connect/clientServer.go:170-189,231-253,192-220,102-114`
- **问题**：逐客户端串行 Close+waitContext，一个慢回调拖住全部；每次 removeClient 在切片线性扫描并 copy 平移，一轮 n 个为 O(n²)；每客户端额外 goroutine，用户 OnClose 永久阻塞时 goroutine 无法回收；ClientConnect.Close 等待 closeDone 无超时。
- **建议**：快照后有界并发关闭；客户端集合改 map/索引或批量重建；Close 支持 ctx/超时；限制关闭 goroutine 生命周期。

### 8.6 `OnConnect` 无并发上限，超时回调泄漏/阻塞 Stop

- **证据**：`server.go:421-450,1169-1172`
- **问题**：每次握手新建 goroutine 无并发限制；超时不取消回调，忽略 ctx 的回调持续泄漏并占用 inFlight，Stop 被阻塞；高并发握手可堆积大量 goroutine。
- **建议**：有界并发/信号量；明确超时回调隔离；将握手/OnConnect 超时、并发、活跃数指标化。

### 8.7 可观测性体系缺失

- **证据**：`server.go:1448-1498,1253-1294`、`client.go:270-276`、`internal/pkg/pool/pool.go:348-359`、`connect/reconnect.go`、`README.md:15`
- **问题**：仅有 `GlobalQueuedBytes` 与单客户端 `DroppedMessageCount`，无服务级连接数/活跃连接/队列深度/排队字节分布/写超时/慢消费者丢弃总数/广播失败耗时/Stop 进度/重连尝试成功失败退避/池 Running Waiting；无 health/就绪探针；`Server.clients` 无计数/枚举 API；`reportError` 在 reportingError 已置位时丢并发错误无计数。
- **建议**：增加原子计数的 `Stats()` 快照覆盖关键指标，提供可选指标回调/Prometheus 与健康检查；`reportingError` 丢弃计数；重连状态迁移日志/计数。

### 8.8 全局排队字节 CAS 热点与共享广播 payload 重复计费

- **证据**：`server.go:1448-1490`、`client.go:486-535,584-615`、`space.go:603-607,658-662`
- **问题**：即使全局预算关闭，每条消息入队仍做全局 atomic 操作、出队 CAS 自旋，持有客户端读锁期间加剧竞争；广播共享一份 payload 时每个收件人仍按完整 len 预留本地+全局预算，实际物理内存一份却按 N 倍计费，大空间广播易被过早拒绝，GlobalQueuedBytes 语义偏差大。
- **建议**：预算关闭时跳过/轻量记账；释放侧避免 CAS 自旋；明确逻辑字节 vs 物理内存口径，共享 payload 可引用计数/摊销计费。

### 8.9 空间管理持全局 `ServerMutex` 写锁做 O(成员数) 清理

- **证据**：`server.go:1062-1107,1617-1641,1644-1664,1549-1610`
- **问题**：DeleteSpace/clearSpaces/ExitSpace 在全局 ServerMutex 写锁内遍历成员并获取 Client/Space 锁，大空间删除/Stop 清理长时间独占服务器写锁，阻塞无关 GetSpace/Send/Join/连接注册。
- **建议**：全局锁内只做 markDeleted 与注册表摘除/状态切换，成员清理移到锁外按空间粒度分批；ExitSpace 不持全局写锁。

### 8.10 单播/发送路径重复拷贝，入队拷贝发生在客户端读锁内

- **证据**：`client.go:779-791,596-599,755-777`
- **问题**：SendData 先构造 JSON/帧再入队复制一次，大 payload 双份分配 + 持 Client.RLock memcpy，阻塞 Close 写锁与状态写者；广播已优化共享帧，单播未复用。
- **建议**：内部"已拥有内存"入队路径避免二次复制；必须复制时在锁外完成再校验状态，缩小临界区。

### 8.11 通知队列无界、Close 不等待回调，connect Close 等待无超时

- **证据**：`connect/reconnect.go:135-142,399-469,480-496,625-632`、`connect/client.go:655-663`、`connect/clientServer.go:102-114`
- **问题**：notifyQueue 无上限，抖动重连+慢回调内存增长；Close 只等 reconnectWg 不等通知协程，Close 后回调仍可能执行；阻塞回调遗留 goroutine；ClientConnect.Close 无超时。
- **建议**：通知队列容量上限/合并策略与指标；可选 Close ctx/等待通知收尾或明确文档边界；ClientConnect.Close 支持超时。

### 8.12 日志级别/字段与 trace 透传不足

- **证据**：`client.go:481,1148,1337`、`server.go:646-657,1390-1400,500-515`、`transport.go:28-84`
- **问题**：未认证发消息/退出空间/关闭连接等可被客户端频繁触发 Info 日志，无采样限流与 remote_addr/path/trace_id 字段；Transport 只在握手请求上下文注入，Upgrade 返回后上下文取消，Client 不保存连接级 ctx/Transport，业务回调无 ctx 参数无法透传 traceparent。
- **建议**：可预期客户端错误降级/限流；统一日志字段；为 Client 保存连接级 ctx/trace 并在回调/Client.Context() 提供传播。

### 8.13 任务池每任务关闭/重建 notify 通道惊群与无条件建池

- **证据**：`internal/pkg/pool/pool.go:323-333,281-321,209-266`、`server.go:1434-1444`
- **问题**：每次任务完成 close+make channel，产生每任务分配与全体等待者惊群；Server 内部长连接不使用池却无条件建 ants 池并 Stop 释放；池指标未接入 Server。
- **建议**：仅 waiting>0 时唤醒，使用 sync.Cond/信号量或容量直达队列；closed 原子读；惰性创建池或允许禁用；暴露池指标。

### 8.14 Benchmark/Fuzz 覆盖不足且耦合测试常量

- **证据**：`benchmark_test.go:10-68`（引用 `covBinaryType`）、`coverage_client_test.go:385`、`fuzz_test.go:10-88`、`.github/workflows/ci.yml`
- **问题**：仅 3 个解析微基准且依赖测试文件常量；未覆盖广播、队列/预算、写协程/drain、心跳、Stop/批量 Close、重连退避、pool、EventMessage 解析等；fuzz 仅 root 两目标各 2s，无 parseEventMessage/XFF/redactURL/重连配置等；无 benchmark 回归/泄漏检查。
- **建议**：基准解耦本地常量并补关键路径基准；fuzz 扩展目标并增加 CI smoke 步骤；引入 goroutine 泄漏检测（goleak/计数断言）。

---

## 9. P2：测试、工程、CI 与文档治理

### 9.1 100% 覆盖率大量依赖白盒/私有状态/零值对象/测试钩子，掩盖真实缺陷

- **证据**：`coverage_100_test.go:590-653,1196-1265,1323,1339,1364-1375,1470,1486,1523-1574`、`coverage_support_test.go:524-529`、`space.go:516-517`、`internal/pkg/pool/coverage_100_test.go:12-63`、`internal/pkg/pool/release_test.go:192-235`、`internal/pkg/pool/second_round_test.go:13-205`、`connect/coverage_test.go:79-82,1037-1060`、`round2_test.go:354-394,483-510`、`connect/reconnect_test.go:283-290`、`connect/design_lifecycle_test.go:324-351`
- **问题**：
  - 覆盖率测试直接操纵私有字段/零值对象/伪造对象触发或绕开分支，无充分行为断言；例如“写 panic 测试”实际仅关闭 `closedCh` 正常退出，且直接塞 `sendCh` 绕过预算预留，掩盖 P1-3.2 预算泄漏；“并发 Close 等待”测试未断言第二次 Close 阻塞，掩盖 P1-2.4；“OnError 仅第一次 panic”掩盖持续 panic 崩溃；`round2` OnError 重入 Send 测试因 `sendCh==nil`/`asyncCloseStarted` 未覆盖真实队列写失败路径；超时断言只用单边 `>=900ms` 无上界。（注：Map 替换后 `finishCloseAfterPanic` 的 panic 覆盖测试已改用零值 websocket 连接触发，仍属白盒注入。）
  - 生产代码仍保留包级可变测试钩子 `var spaceJSONMarshal = json.Marshal`；pool 通过未导出 `newWithDeps`/直接改私有重试参数测试，未走真实 ants 池饱和；example 测试广泛用 `*Deps`/全局 `exitFunc`/`os.Args`/已取消 ctx/fake client。
- **建议**：将 `spaceJSONMarshal` 改为依赖注入/实例选项；关键路径改用公开 API + 真实 WebSocket/真实 ants 池 + 显式 channel/条件断言；增加预算归零、注册表清空、goroutine 收敛、OnConnect 超时 Stop 重试、控制帧 IdleTimeout、写协程 panic、回调内 Stop、真实 Close 帧等回归测试；减少私有白盒依赖。

### 9.2 固定 sleep 与时序敏感断言存在 flaky 风险

- **证据**：`example/connect/main_test.go:125-142`（50ms sleep 后 cancel）、`internal/pkg/pool/unlimited_test.go:20-26`、`internal/pkg/pool/extra_test.go:25-38`、`coverage_server_test.go:1390,1411,1465,1494`、`coverage_100_test.go:1323,1339,1470,1486,1574`、`connect/coverage_100_test.go:133,154`、`connect/design_lifecycle_test.go:340-343,602-604`、`client_design_test.go:267-270`
- **问题**：大量 10~50ms sleep 轮询/判断“尚未发生”，并发 runner/race/覆盖率高负载下可能偶发失败或假阳性，覆盖率门禁可能偶发低于 100%。
- **建议**：使用 channel/WaitGroup/可取消等待与显式阻塞点；example 测试以服务端收到消息 channel 触发 cancel（本次部分已改仍存在其他 sleep）；CI 加 `-shuffle=on`/超时设置暴露时序问题。

### 9.3 Pool.Submit 准入成功后的 100ms 重试窗口可能误报过载

- **证据**：`internal/pkg/pool/pool.go:29,209-266,213-215,323-328`
- **问题**：`acquire` 占 `active` 后调用底层非阻塞 submit；`wrapped` 返回时先 `releaseSlot`，ants worker 归还更晚，存在瞬态窗口；仅重试固定 100ms（hardcode），高负载/调度延迟超 100ms 会向调用方误报 ErrPoolOverload；测试只通过伪造 deps.submit 覆盖，无真实 ants 饱和测试。
- **建议**：等待直到 ctx/关闭/底层真正可用（或延后释放名额到 worker 归还），重试窗口可配置；补真实 ants 容量=1 连续提交/并发取消/关闭压力测试。

### 9.4 CI 门禁可绕过、缺模块/超时/扩展检查

- **证据**：`.github/workflows/ci.yml:38-53,57-61`
- **问题**：仅校验 `coverage.out` 的 total 百分比，无逐包检查；新增无测试包不进入 profile、不拉低 total 可绕过门禁（原 `third_party/hashmap` 嵌套 module 问题已随 fork 移除解决）；无 `timeout-minutes`、`go mod tidy -diff`/`go mod verify`；fuzz 仅 root 两目标各 2s。
- **建议**：枚举 `go list ./...` 逐包校验覆盖率/要求有测试；对嵌套模块单独跑测试；增加 `go mod tidy -diff`、`go mod verify`、`timeout-minutes`、`-shuffle` 与扩展 fuzz 目标。

### 9.5 NOTICE/第三方归属与测试页/遗留资源

- **证据**：`NOTICE:16-18`、`test/index.html:20,64-69`、`test/config/config.json`、`test/config/log.json`、`test/server_test.go:27-105`
- **问题**：pool 上游 tag/校验“待补充”；`test/index.html` 硬编码内网地址、AUTH 裸字符串、EventMessage 示例字段不合法、onclose 继续 send；`test/config/*` 无引用且 log 路径已移除；`test/server_test.go` 仅连接/关闭不验证认证/消息/心跳且用 md5 占位。（原 hashmap fork 归属问题已随 fork 移除解决。）
- **建议**：补全 NOTICE/许可/CHANGES 与来源校验；更新或删除 `test/index.html`；清理未用 config 与 md5 占位，扩展集成测试或删除。

### 9.6 文档进度/一致性仍有夸大或矛盾

- **证据**：`docs/design/design_refactor_plan.md:262-267,299,213-215`、`docs/design/design_issues_report.md:210`、`README.md:55,331,553,642,649,674,713`、`example/README.md:8`
- **问题**：设计文档一边列“模糊/基准待完成”一边称已补充；旧报告仍把 TLS/可信代理/自动重连列为待处理；README 声称内部调用方延迟 Listen 与实现不符；`OnReconnectFailed` 保留原始错误语义不完整；`go_routine_size=0` 默认值未说明，示例 max_connections 值差异未说明；示例首条 news 可能丢失；`example/reconnect` 静态 AuthData 重放未演示 AuthProvider 刷新；space 示例需两个客户端但文档未给命令。
- **建议**：按当前实现更新进度与“已实现/剩余缺口”；修正重连错误语义、Listen 时序、默认值说明；示例改 AuthProvider/补 space 多客户端运行说明；补齐测试页问题。

---

## 10. 建议修复顺序

1. **hashmap fork 正确性与分发（已完成，见首轮处理状态）**：已移除本地 fork 与 `replace`，不再修改第三方包，改用项目自有 `ws.Map`。
2. **connect 客户端回归与崩溃风险（主体已完成，协议项保留）**：已完成显式两阶段 `Start/Listen`、统一 panic 隔离、Close 后 `RES_CONNECT` 不再复活、ClientConnect `CloseContext`/聚合错误/超时/重入错误、空 `AuthData`/`NoAuth`（后续明确 `NoAuth=true` 优先跳过 `AuthData`/`AuthProvider`）、显式 Close 触发一次 `OnClose`、通知队列上限 256（后续终态回调不丢并导出 `DroppedNotifyCount`、`CloseContext` 有界等待通知协程）、认证写失败可重试、NewClientConnect 钩子/状态竞态与 Stop 错误聚合（后续新增 `CloseTimeout`/pending 重试/外部 Close 回调重入返回 `ErrStopFromClientCloseCallback`、真实 Ping/Pong、`ConnectTimeout`、`ReconnectClient.Start` 并发等待/瞬时失败可重试/认证失败永久停止、本地解析副本删除）；**仍保留** 2.3 服务端 AUTH ack/拒绝分类与默认无限重连策略（协议限制）。
3. **根包回调重入与资源泄漏（已完成）**：已完成回调内重入 `Stop` 返回 `ErrStopFromCallback`、OnConnect 并发上限与超时 inFlight 立即释放、写 panic 预算归还、慢认证刷新心跳时间、Ping/Pong 控制帧刷新读截止、releaseTask 响应 ctx 取消；Close 错误聚合与写入器重入返回 `ErrCloseInProgress`。
4. **空间一致性（主体已完成，细节保留）**：已完成 `LockExitSpace` 持锁调用、`SetFatherSpaceChecked`/成环/跨 Server/删除校验、`JoinSpace` 校验注册原子化、`Space.Rename` 与按指针清理客户端索引、空名 Join 拒绝、nil Spaces 清理、panic 版本校验、Type=0 与单播 NO_CONN/关闭状态统一；**部分保留** 4.5 广播错误无客户端 ID/结构化结果与 `Name` 兼容导出字段。
5. **协议/API/配置兼容（部分完成）**：已完成消息 Deprecated 别名与迁移说明、`Server.Config` 在 `ServerOption` 后重算快照、`*ws.Error` 兼容 `WebsocketError`/`ConfigErrorCode*`/哨兵/`Lookup*` 与旧错误 `Cause/Is/As`、`ParseEventMessage`/`ValidateEventName` 两端严格解析、`BinaryRouter.Handler/BindServer`（后续 `BindServer` 返回 error、Start 前绑定并合并已有处理器）、`Transport.Request` 加锁（后续刷新复用字段）、`idle_timeout=-1` 与 HTTP 空闲超时一致、0/-1 语义文档、`NewClientMessageWithLimit` 当边界校验、旧错误高位码、`LoadConfig` JSON 错误模型、代理 fail-closed/CIDR Unmap、TLS 缓存校验、`Map.GetOrInsert/String`；**仍未完成** 5.1 wire 兼容/协议版本协商、6.9 ClientConfig 握手头/TLS 选项、MessageID 回调透传与部分协议细节。
6. **安全与资源默认值（部分完成）**：已完成 TLS 配置校验（后续缓存证书）、显式可信代理 XFF/XFP 校验与全可信链回退真实对端（后续 fail-closed/CIDR Unmap）、connect 结构化脱敏、慢消费者可配置隔离与计数（后续丢弃上报限频/单 worker/阈值 CAS）、`max_concurrent_on_connect` 默认 64、认证成功截止校验（后续 OnConnect 后设置认证截止、OnAuth 超时/有界并发/残留计数、畸形帧累计阈值 16）；**仍未完成** 全局排队预算安全默认（仍 `0` 关闭）、默认队列调优/慢消费者默认隔离、7.3 每 IP 限流、7.4 严格 wss 模式、前端控制帧限制等（`OnAuth` 已有超时/并发约束但回调不能强制中断）。
7. **性能与可观测性（部分完成）**：已完成 pool 的 FIFO channel handoff 准入/独立重试队列/代际唤醒与默认可取消重试窗口（`OverloadRetryWindow` 默认 1s、负数无限）、`Nonblocking` 准入后过载立即返回、`Stats/Active/Waiting/RetryWaiting/Running`；新增丢弃/连续丢弃/被抑制错误计数与 `Server.Stats()`/`Client.Stats()`；修复 benchmark 并加 CI smoke、修正 fuzz oracle 并自动枚举 5+ fuzz 目标；**仍未完成** 心跳分片（已异步关闭但全表扫描仍在）、广播与 Stop 进一步优化、connect 有界发送队列/`WebSocketClientServer` 串行关闭优化、统一 health/trace/Prometheus、benchmark 回归与泄漏检查（8.1/8.2/8.3/8.4/8.5/8.7/8.8/8.9/8.12 部分或全部）。
8. **测试/CI/文档（主要门禁与同步已完成，质量项部分保留）**：CI 已加 `timeout-minutes`、`go mod verify`/`go mod tidy` 校验、按包 100% 覆盖率（无 statements 包要求至少存在 Test 函数）、race `-timeout`/`-shuffle`、自动枚举 fuzz smoke 与 `BenchmarkNewClientMessageWithLimit` smoke；README/example README/设计文档/test 页面已同步，`test/config` 遗留文件已删除，`example/reconnect` 已改用 `AuthProvider`、`example/space` 已用动态房间名与真实两客户端广播测试，NOTICE pool 来源保持如实“待补充”；**仍保留** 9.1 部分白盒覆盖测试/实例级 `jsonMarshal` 注入、9.2 部分固定 sleep、更多行为/并发/泄漏回归测试。

---

## 11. 子代理覆盖范围

| 子代理 | 审查角度 | 主要发现 |
|--------|----------|----------|
| 1 | 自动重连与 connect 客户端 | 自动 Listen 回调竞态、panic 穿透、Close 后 RES_CONNECT 复活、OnClose 语义、回退/认证竞态、空 AuthData、Stop 吞错、通知队列 |
| 2 | 根包核心生命周期并发 | 回调重入 Stop 死锁、OnConnect 超时泄漏、写 panic 预算泄漏、认证心跳误杀、控制帧 IdleTimeout、releaseTask 取消、Close 语义细节 |
| 3 | 空间领域模型 | hashmap 补丁不完整（已通过移除 fork 并改用 ws.Map 解决）、FatherSpace 绕过/TOCTOU、LockExitSpace 死锁、Name 可变、空名 Join、TOCTOU、发送状态一致性 |
| 4 | 协议/错误/配置/API/传输 | wire 兼容、Server.Config 无效、错误模型/数值兼容、idle 默认变更、配置细节、XFF/XFP、事件解析、Transport 竞态、文档不一致 |
| 5 | 安全/资源/背压 | connect panic、OnConnect 泄漏、全局预算默认关闭、重连风暴、XFP/XFF、入站校验不一致、无每 IP 限流、明文 ws、脱敏、慢消费者 |
| 6 | 依赖/工程/测试/文档/CI | hashmap replace 不传递/补丁缺口与 fork 无测试（已解决）、NOTICE 其余合规项、覆盖率白盒与 flaky、pool 重试窗口、CI 门禁绕过、文档夸大 |
| 7 | 性能/可观测性/资源效率 | 心跳串行扫描、广播 O(n) 重复锁、默认预算过宽、Stop 成本、connect 锁争用、通知队列无界、指标/health/trace 缺失、benchmark/fuzz |
| 8 | 跨模块集成一致性 | 构造期认证/监听首消息丢失、认证语义不一致、Close 语义不一致、hashmap 下游不生效（已解决）、重连无毒连接/稳定身份、发送模型差异、示例文档 |
