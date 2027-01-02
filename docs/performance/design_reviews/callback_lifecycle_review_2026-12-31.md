# PF-12 延后项仓库内设计评审（2026-12-31）

> **2027-01-01 后续实施备注（未提交；历史评审原文保留，非外部签核）**：本轮工作树已移除/私有化 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter.BindServer` 为唯一路径（全仓 Go 引用已迁移）；`on_connect_combined_quota` 默认开启（JSON false 或 Go `on_connect_combined_quota_legacy=true` 回退旧分开检查）；`client_error_report_mode` 默认 sync，显式 async 复用服务端有界错误队列（回退 sync/省略）；`client_error_report_wait_timeout_ms` 默认 500。历史评审中“全量移除 NO-GO/混用直接字段语义/回调锁回退”等为评审时点记录，不作为当前状态；外部签核仍 NOT EXECUTED。**2027-01-01 后续补充**：Round6 A3 测试注入收敛至 `serverHooks`/`clientHooks`/`spaceHooks`；A4 删除 `registrationTokenSeq`、`registryEpoch`→`registry.Epoch()`/`legacyRegistryEpoch`、`pendingConns`→`registry.Pending()`/`legacyPendingConns`、生产 stop 状态收敛 `stopState`（测试兼容 `stopCompat` 保留）、`state/lifecycle` 共享原子存储、公开 Client 身份字段只读同步点；A7 新增 `state_ownership_external_test.go`；根包 `write_engine.go` P2 已落地（`writer_pool_enabled` 默认仍 false）。

> 状态：仓库内设计评审，不改变既有默认行为/不破坏既有公开 API，不是外部签核。基线 HEAD `e24faca` + 未提交工作树。
>
> 后续实施备注（2026-12-31）：本轮新增 `SetOnBinaryMessage` 原子快路径（`binary_handler.go`）及配置项 `ClientErrorReportWaitTimeoutMs`；`BinaryRouter.Use` 运行期更新/读表在 HEAD 已存在（路由表仍由 RWMutex 保护，并非原子快照）；本轮改为 `BindServer` 使用 `publishBinaryHandlerLocked` 发布处理器快照并补测试。全量移除该锁/私有化字段仍维持 NO-GO。
>
> 2027-01-01 多子代理核对修订：混用 Setter 与公开字段直接赋值时，非 nil 快照优先，直接改公开字段会被静默忽略；`SetOnBinaryMessage(nil)` 会同时把公开字段置 nil，之后需重新赋公开字段才走回退读锁（实现与 `binary_handler.go:13-14` 注释不一致，属于代码注释缺陷待修）；详见 [`deferred_design_reviews_verification_2027-01-01.md`](deferred_design_reviews_verification_2027-01-01.md) §1.4。

## 1 当前实现核对

- **callbackCfgMu**：`server.go:162` 为 RWMutex；`client.go:4278` 调 `currentBinaryHandler()`：非 nil 原子快照走无锁快路径，仅快照为 nil 时在 `binary_handler.go:44-54`（RLock 在 `:51-53`）持 `callbackCfgMu.RLock` 回退读取公开字段 `OnBinaryMessage`；`router.go:157-183` `BindServer` 持 `serverLock -> callbackCfgMu`，仅 Created 可绑定并合并旧 handler；`router.go:57-68,120-149` 的 `Use/Get/Emit` 仍由 `internal/router/table.go` 的 `sync.RWMutex` 保护，非原子快照。M1 语义仅在未使用 `SetOnBinaryMessage`/`BindServer` 发布快照的直接赋值模式下保持；混用模式下非 nil 快照优先，直接赋值无效；`SetOnBinaryMessage(nil)` 会同时清空快照与公开字段，之后重新赋公开字段才回退。
- **残留**：`server.go:1354-1416` `invokeOnConnect` 超时归还槽位/inFlight 并记 residual，回调退出减 residual；`server.go:1428-1437` 准入 `residual>=limit` 拒绝。`client.go:4012-4074` `invokeAuth` 同类，复用 `MaxConcurrentOnConnect`。超时后 goroutine 仍运行，槽位已释放，active 与 residual 分别计数，非严格总和隔离。
- **reportError**：`server.go:1866-1885` 同步调用 OnError；`client.go:988-1052` 有界队列串行、默认等待 500ms 可配（`client.go:554,619-631`，`internal/config/config.go:84-86,326,471`），写协程及 stopNotify async 路径 NoWait（`client.go:1005,1043,2977-2982`）。
- **JoinSpace**：`server.go:4024-4149` 已注册取 owner/target adapter `relMu` 按 namespace 排序；未注册取 `unreg.relMu -> adapter.relMu`，迁移后释放 unreg。`space.go:29-40,239-266` 父子和关系锁按 owner 重试；`DeleteSpace`（`server.go:4154-4204`）与 `clearSpaces`（`server.go:2686-2721`）关系锁仅 adapter `relMu`，另持 `spacesMu`。

## 2 设计选项

**callbackCfgMu**（锁序现为 `serverLock->callbackCfgMu` 叶子）：①现状混合路径（未发布快照/快照 nil 时 `callbackCfgMu.RLock` 回退读取公开字段；已通过 Setter/BindServer 发布非 nil 快照时无锁命中）——收益：无快照路径保持 M1 旧语义，Setter 路径热路径无锁；成本：回退路径每消息读锁；风险：混用直接赋值会被快照静默忽略；兼容/回滚：完全兼容，无需回滚。②Setter+原子快照——收益：热路径无锁；成本：新增 Setter/BindServer 改道；风险：直接赋值绕过 Setter 致快照陈旧、重演 M1，全量原子化需字段私有化+访问器，破坏公开 API；锁序可保持叶子；兼容/回滚：Setter 可回退，字段私有化不可兼容回滚。③双写发布——收益：Setter 路径无锁；成本：双写与校验；风险：直接赋值仍失效；锁序不变；兼容/回滚：Setter 可回退，语义不完整。结论：保留①现状兼容路径 + 已提供的 Setter 原子快路径（opt-in），不做全量原子化。

**残留隔离**（无新增业务锁；沿用槽位/计数原子与回调 gid 锁）：①有界执行器/队列准入——收益：限制并发；成本：队列与拒绝路径；风险：改变同步返回/超时语义，阻塞回调仍占槽，Go 不能强杀；兼容/回滚：改变语义，仅 opt-in 可回退，不宜默认。②合并 active+residual 原子配额——收益：限制总 goroutine、改动小；成本：少量原子/拒绝；风险：更早拒绝新回调但残留仍运行，保持不强抢占；配置值 `MaxConcurrentOnConnect` 不变但有效准入上限由约 `2*limit`（active+residual 分别检查）收紧为 `limit`，属行为变化，需补观测指标、超时残留场景测试与回滚验证。③可取消回调——收益：ctx 通知协作退出；成本：契约与测试；风险：忽略 ctx 仍残留；兼容/回滚：仅 opt-in。建议②最小独立改动，①③延后。

**reportError 异步**（沿用客户端队列锁、同客户端串行）：①配置 `sync`(默认)/`async`——收益：上层不等待 OnError；成本：配置/队列/关闭排空；风险：顺序、丢失、关闭等待语义变化；兼容/回滚：仅 opt-in，可切回 sync。②仅内部非关键路径 NoWait（现状）——收益：零公开语义变化；成本：覆盖有限；风险：调用方仍需容忍丢弃；兼容/回滚：已实现。③独立 worker/队列——收益：隔离错误回调；成本高且与 stopNotify 重叠；风险：多队列顺序；兼容/回滚：仅 opt-in。建议保持默认同步，异步仅后续 opt-in 评审。

**JoinSpace relMu**（锁序：namespace 稳定顺序 `relMu -> spacesMu -> SpaceMutex -> adapter.mu -> Manager`，unreg 命名空间排前）：①现状分锁域——收益：已注册不触全局锁；成本：未注册仍全局串行；风险：DeleteSpace 不与 unreg 同域，依赖 owner 事务与重试，需 lockgraph 确认；兼容/回滚：已实现且不改善 API，保留即可。②每空间/分片关系锁——收益：降低串行；成本/风险：父子跨空间排序与 owner 迁移复杂；锁序需重建；回滚难。③DeleteSpace 兼锁 unreg——收益：形式对称；成本：全局阻塞；风险：死锁；回滚易但不建议。建议保留①，②延后，③不做。

## 3 必须保持不变量

未使用 Setter/BindServer 时启动后直接赋值/置 nil 生效；使用非 nil 快照后须通过 Setter 更新（或置 nil 清快照回退）；OnConnect/OnAuth 超时、并发上限、残留计数、panic 隔离、不强抢占不变；错误上报同 goroutine 抑制仅适用于客户端 `reportError`（服务端 `reportErrorWithGID` 无该抑制）、单客户端顺序、不阻塞、关键优先不变；空间成员/父子/墓碑/owner 原子性不变；既有公开 API/默认值与等待 500ms 不变（新增配置项默认 500ms）。

## 4 验证

行为级：SetOnBinaryMessage 自身替换/禁用、`SetOnBinaryMessage(nil)`（同时清空公开字段）后重新赋字段回退、非 nil 快照下直接改公开字段被忽略的混用语义/race 断言（当前测试尚未覆盖后者，属待补）；超时残留与合并配额有效上限、错误顺序/队列满、JoinSpace/DeleteSpace 并发与墓碑；并发测试+race/faultinject/goleak；lockgraph `-check`；100% 覆盖；回滚演练（先清快照或移除 Setter 调用、恢复默认、关闭 opt-in、复跑 M1 回归）。

## 5 决策

- `callbackCfgMu` 全量原子化：**NO-GO/继续延后**；公开字段直接赋值无法拦截（混用现有 Setter 快照会静默忽略直接赋值），全量需破坏 API；已提供 Setter 快路径作为 opt-in 替代。
- 残留隔离：合并配额可做最小独立改动；有界执行器与可取消回调继续延后。
- `reportError` 异步：默认化 NO-GO，继续延后，保留可配置等待；后续若重评，需与既有 `stop_notify_mode=async` 的 `enqueueStopNotifyError` 路径明确优先级/队列顺序/关闭排空/回滚（避免重复配置），或限定为复用/扩展 `stop_notify_mode`。
- `JoinSpace relMu`：现状保留并补测试，进一步分片延后，`DeleteSpace` 不改。

相关文档：[处置表](../remaining_items_disposition_2026-12-31.md)、[实施评审](../performance_implementation_review_2026-12-31.md)、[修复计划](../performance_architecture_fix_plan_2026-12-30.md)、[状态](../remaining_plans_status.md)、[锁图](../../design/lock_graph.json)。
