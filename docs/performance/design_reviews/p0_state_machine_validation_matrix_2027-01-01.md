# P0 状态机/非法边矩阵与差分/故障注入/线格式测试矩阵（2027-01-01）

> **状态**：仓库内 P0 前置交付文档（方案形式化与现有测试映射），**不是测试执行结果、门禁 PASS 或外部签核**。
> 本文仅固定状态机合法/非法边、差分不变量与有意差异、故障注入/线格式断言及对应仓库测试；不修改默认配置、公开 API、协议或旧路径。§4.1 性能/安全阈值仍为待评审目标值，P4 删除判据与外部验证仍未完成。
> 基线：`e24faca` + 当前工作树未提交实现；关联提案 [`pf03_pf11_refactor_proposal_2027-01-01.md`](pf03_pf11_refactor_proposal_2027-01-01.md) §3.5/§4、基线固定说明 [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)。

## 0. 范围与口径

- **目标**：为 P0“状态机/非法边矩阵与差分/故障注入/线格式测试矩阵”提供可核对、可执行映射；每条断言指向当前工作树文件/测试名或明确标为缺口。
- **不包含**：真实性能数值、外部环境验证、独立评审签字、默认切换或旧路径删除；不把“测试存在”写成“已通过”。P0 硬门禁命令的原始 stdout/stderr、rc 与环境/工作树指纹已归档于 `testdata/bench/p0-hard-gate-2027-01-01-r3/`（summary/logs/manifest.sha256；r2/首版为历史）；P0 专项测试仅为本地执行声明，未将各自原始日志入库。
- **状态来源**：以下常量/字段均来自当前工作树源码；行号可能随后续改动漂移，以符号名/测试名为准。
- **模式快照**：`WriteEngineMode`、`AuthGateMode`、`WriteBatchMode`、`SupervisorMode` 在构造期校验/快照；`ClientsRegistryMode`、`CloseOwnerIndexMode` 在 Server 构造/启动校验。默认值全部保持旧实现：`legacy`、`legacy_compat`、`single_frame`、`legacy`、`legacy`、`legacy_gid`。

## 1. 状态机清单与合法/非法边

### 1.1 配置模式准入（构造期，不可热切换）

| 维度 | 合法值（空值等价默认） | 默认 | 非法输入/非法边 | 现有测试映射 |
|---|---|---|---|---|
| `WriteEngineMode` | `""` / `legacy` / `single_writer` | `legacy` | 其他值 → `ErrConfigInvalid`；`Client.Validate`/`NewWebSocketClient`/`NewReconnectClient` 三入口一致拒绝；运行期不可切换 | `TestWriteEngineConfigValidationAndModes`、`TestProtocolConnectConfigEntryPointsConsistent` |
| `AuthGateMode` | `""` / `legacy_compat` / `unified_gate` | `legacy_compat` | 非法值三入口拒绝；`unified_gate` 不改 `NoAuth`/空 `AuthData` 本地就绪例外 | `TestAuthGateModesAndCompatMatrix`、`TestProtocolConnectConfigEntryPointsConsistent` |
| `WriteBatchMode` | `""` / `single_frame` | `single_frame` | `framed_batch` 及其他值 → `ErrConfigInvalid`（D2 关闭：不立项自研 framing） | `TestAuthGateModesAndCompatMatrix`、`TestWriteEngineConfigValidationAndModes` |
| `ReconnectConfig.SupervisorMode` | `""` / `legacy` / `supervisor` | `legacy` | 非法值 → 配置错误；`supervisor` 为 opt-in 代际 fencing | `TestReconnectSupervisorGenerationFencing`、`TestAuthGateModesAndCompatMatrix` |
| Server `ClientsRegistryMode` | `legacy` / `rcu` | `legacy` | 其他值构造/启动拒绝；`rcu` 下公开 `Clients` 仅只读兼容投影，外部修改不承诺自动同步 | `TestRCUPublicProjectionConflictAndConcurrency`、`TestClientsRegistryModesAndApis` |
| Server `CloseOwnerIndexMode` | `""` / `legacy_gid` / `owner_token` | `legacy_gid` | 其他值构造/启动拒绝；`owner_token` 登记/清理陈旧候选，不复用裸 GID | `TestCloseOwnerIndexModeValidationAndBranches`、`TestCloseOwnerIndexReentrantStop` |

### 1.2 统一单写引擎同步提交 `syncOp`

源码：`connect/write_engine.go`（`syncOpState`、`submitSingleWriterSync`、`waitSyncGrant`、`waitSyncResult`、`cancelSyncOp`）。

状态：`syncOpQueued`（正在排队或等待额度）→ `syncOpWriting`（已出队、持有写归属）→ `syncOpDone`（成功/失败/关闭结算）；`syncOpCanceled`（仅未出队撤销）。

| 当前状态 | 事件/动作 | 目标状态 | 返回值/副作用 | 非法边与断言 |
|---|---|---|---|---|
| 初始 | `submitSingleWriterSync` 入队或挂 waiter | `syncOpQueued` | 入队触发 `PointEnqueueAfter`/`PointBudgetReserve`/`PointWorkerWake` | ctx 已取消在入口返回 ctx 错误，不进队列 |
| `syncOpQueued`（在 ring） | worker `popFrameLocked` | `syncOpWriting` | 置 `inFlightOp`，进入网络写 | 写期间不得再有第二写者（`beginEngineWrite` 互斥） |
| `syncOpQueued` | `cancelSyncOp`（出队前 ctx 取消） | `syncOpCanceled` | 返回 ctx 错误；worker 遇到 canceled 帧跳过并 `abortConnectLease` + `PointBudgetRelease` | 不得返回 `ErrSendMayHaveBeenWritten` |
| `syncOpQueued`（waiter） | queue/ctx 等待取消 | waiter→`canceled`，op 由关闭路径结算 | 返回 ctx 错误并释放 waiter/lease | 不得泄漏 waiter 或租约 |
| `syncOpWriting` | 写成功 | `syncOpDone` | `finishInFlightLocked`、result 通道投递 `nil`、`PointBudgetRelease` | 不得重复投递结果（容量 1 非阻塞） |
| `syncOpWriting` | 写失败/关闭 | `syncOpDone`（由 `asyncWorkerFail`/`failLockedWithError` 结算） | 返回写/关闭错误；fatal 写失败上报并关闭连接 | 不得误报“确定未发送”；不得双结算 |
| `syncOpWriting` | 调用方 ctx 取消 | 仍为 `syncOpWriting` | 返回 `ErrSendMayHaveBeenWritten` 包装 ctx 错误 | 禁止把 writing 改为 canceled 并返回确定未发送 |
| 已结算后 | 再次取消/等待 | 终态不变 | 读到既有结果 | 终态不可回退 |

测试映射：`TestWriteEngineSingleWriterSyncSendAndControl`、`TestWriteEngineSingleWriterCancelAndFailure`、`TestWriteEngineSingleWriterWriteFailureCloses`、`TestWriteEngineSingleWriterWaiterGrantAndQueueFailBranches`、`TestWriteEngineHelperBranches`、`TestSingleWriterSlowWriteCloseAndSerialPath`、`TestWriteEngineNoLockHeldIOAndPrestartAuthClose`、`TestWriteEnginePrestartAuthFailureNonClosingBranch`；P0 专项边测试 `TestP0SyncOpStateTransitionsAndSettlement`；确定性事件穷举 `TestP0StateModelSyncOpExhaustive`；有限状态空间闭包 `TestP0StateSpaceClosure`、`TestP0StateSpaceReachablePaths`；writer 回调自等待保护 `TestP0WriterCallbackGuardDirect`、`TestP0CallbackReentryOwnedReleaseWriterSelfWaitGuard`。

### 1.3 异步/统一写队列与等待者

源码：`connect/async_send.go`（`sendQueue`、`asyncWaiter`、`enqueueFrameLocked`、`popFrameLocked`、`grantWaitersLocked`、`cancelWaiter`、`waitForGrant`、`asyncWorkerLoop`、`asyncWorkerFail`）。

队列/worker 状态：`started=false → started=true`（`prepareAsyncSend`/Start）；`closing=false → true`（`beginCloseContext`）；`fatalErr` 首次写入后终止；`drainErr` 关闭排空失败；`drainCanceled`。

等待者状态：`waiterStateWaiting → Granted | Canceled | Closed`（单向一次）。

| 当前状态 | 事件/动作 | 目标状态 | 合法结果 | 非法边/断言 |
|---|---|---|---|---|
| 队列未启动 | 入队 | 不变 | `errAsyncNotStarted` | 不得隐式启动 worker |
| 未认证（统一门闸/异步） | 数据入队 | 不变 | `ErrNotAuthenticated` | 不得先写数据后 AUTH；`NoAuth`/空 `AuthData` 本地就绪例外除外 |
| 队列关闭/致命 | 入队 | 不变 | 连接关闭错误 | 关闭后无新数据帧进入 ring |
| 容量超限 | `enqueueFrameLocked` | 不变 | `ErrSendQueueFull`（帧数）或 `ErrQueuedBytesExceeded`（字节，含 in-flight+waiters） | 触发 `PointQueueFull`；不得静默丢弃或超额计费 |
| `Waiting` | 队列额度释放 | `Granted` | 帧进入 ring、`enqueued++`、关闭 `done` | 队首放不下时后续 waiter 不得插队（FIFO 防饥饿） |
| `Waiting` | `WaitTimeout` 到期 | `Canceled` | `ErrSendWaitTimeout`，`waitTimeouts++`，不关闭连接 | 仅 waiting 可取消；不得使队列 fatal |
| `Waiting` | ctx 取消 | `Canceled` | ctx 错误；释放 waiter 预算/租约 | `granted` 后的取消按结果读取，不得重复结算 |
| `Granted` | 取消/超时到达 | 保持 `Granted` | `cancelWaiter` 返回 `nil`，由队列继续写并结算 | 不得从 ring 抽帧或释放已转队列预算 |
| `Waiting` | 关闭/失败 | `Closed` | 关闭错误，唤醒全部 waiter 并释放租约 | 不得遗留 waiter/预算；租约在锁外 abort |
| 入队成功 | 写失败 | `fatalErr`（普通）或 `drainErr`（关闭排空） | `asyncWorkerFail` 清队列/在途/waiter，连接关闭，聚合 `SendFailure` | 关闭排空失败不得污染 `fatalErr`；每会话失败只上报一次 |
| `authPending` | AUTH 帧成功写出 | 本地 `markAuthReady` | AUTH 帧优先于数据；成功后释放等待者 | AUTH 未成功不得标记就绪；失败/关闭不得残留 authPending |
| `hbPending` | 心跳合并/写入 | 成功/失败均清理 | 心跳占独立等待者列表且受 AUTH 门闸约束；失败按策略收敛 | 心跳不得绕过 AUTH 门闸或占用业务帧预算导致数据窃取 |

测试映射：`TestAsyncSendQueueConfigValidationAndDefaults`、`TestAsyncSendQueueBeforeStartAndAuthOrder`、`TestAsyncSendQueueStartAuthFailureAndDuplicateInProgress`、`TestAsyncSendQueuePreStartAuthSyncSuccessAndFailure`、`TestAsyncSendQueueQueueFullBudgetAndCopyDrain`、`TestAsyncSendQueueWriteFailureClearsStateAndCallbacks`、`TestAsyncWorkerPanicIsolatedAndSafeClose`、`TestAsyncHeartbeatFullQueueInsertionCoalesceAndTimer`、`TestAsyncHeartbeatWriteFailureAndCloseCancelsPending`、`TestAsyncPingPongBypassQueueAndSendMutex`、`TestAsyncCloseDrainTimeoutContextAndErrors`、`TestAsyncConcurrentSendCloseStopAndReconnectIsolation`、`TestPhase2SendQueueConfigValidationAndDefaults`、`TestPhase2WaitModeFIFOAndBudgets`、`TestPhase2WaitCloseAndFatalWake`、`TestPhase2WaitModeAuthAndHeartbeatUnaffected`、`TestPhase2WaitInternalBranches`、`TestPhase2WaitGrantAfterCancelRaceInvariant`、`TestPhase2AsyncWorkerFailDedupAndBranch`、`TestPhase2CloseClearEmitsSingleAggregateFailure`、`TestFixF3HeartbeatWaitersBounded`、`TestFixF3WriteAsyncFramePanicReleasesLease`、`TestFixF3AsyncWorkerLifecycleBounded`；P0 专项边测试 `TestP0AsyncWaiterGrantFIFO`、`TestP0AsyncWaiterCancelTransitions`、`TestP0CloseWaitersReleasesLeases`、`TestP0QueueCapacityAndBudgetEdges`、`TestP0AsyncWorkerSkipsCanceledSyncOp`；确定性事件穷举 `TestP0StateModelWaiterExhaustive`；有限状态空间闭包 `TestP0StateSpaceClosure`、`TestP0StateSpaceReachablePaths`。

### 1.4 连接生命周期与关闭阶段

源码：`connect/client.go`（状态 `ws.CONNECTING/OPEN/CLOSEING/CLOSED`、`beginCloseContext`、`runCloseContext`、`finishClose`、`finishOnce`、`closeDone`）、`connect/async_send.go`（`asyncCloseSession`、`forceAsyncDrain`、`waitAsyncWorkerDoneBounded`）。

| 当前状态/条件 | 事件 | 目标/结果 | 不变量 | 测试映射 |
|---|---|---|---|---|
| 任意非关闭 | 首个 `Close` | 置 `CLOSEING`、`beginClose` owner=true、登记 closing owner | `closeDone` 晚于 async worker 退出；仅首调用方执行首轮清理 | `TestDesignClientServerStartStopStateMachine`、`TestDesignCloseIdempotenceHooksAndEvents`、`TestDesignClosePanicFinalizesState` |
| `CLOSEING` | 并发/重入 `Close` | 非 owner；等待或在回调重入返回 `ErrCloseInProgress` | `finishOnce` 保证 `OnClose`/hook/清理只一次；回调 panic 隔离并仍收敛 | `TestFixF3BeginCloseOnReleaseReentrantCloseFast`、`TestFixF3ReconnectCloseFromAsyncOnError`、`TestClientConcurrentCloseAndSend` |
| `CLOSEING`（异步排空） | 队列已清空且 worker 退出 | worker 退出后 `finishClose` → `CLOSED` | `drainDeadline` 前正常排空；不得在写完前关闭 conn | `TestAsyncCloseDrainTimeoutContextAndErrors`、`TestAsyncBoundedCloseWaitTimeoutRetryAndConvergence` |
| `CLOSEING`（异步排空超时/ctx 取消） | `drainDeadline` 到期或 ctx done | `forceAsyncDrain` 中断阻塞写 → 有界等待 worker | 强关后 `Close` 可有界返回错误，后续 Close 重试可收敛；排队/在途 future 恰好结算一次 | `TestSingleWriterSlowWriteCloseAndSerialPath`、`TestWriteEngineNoLockHeldIOAndPrestartAuthClose`、`TestFixF3ReconnectCloseContextWaitChannelReuse` |
| 同步 legacy `Close` | 调用 `Close` | 保持旧行为（不排空发送队列；异步才排空） | 不新增默认出站 Close 帧/默认排空 | `TestConnectCovClosePaths`、`TestDesignCloseIdempotenceHooksAndEvents`、`TestP0WireCaptureCloseNoDataAfterClose`、`TestP0WireFragmentationCloseNoExtraData`、`TestP0PeerHalfCloseCombos`、`TestP0PayloadTimeoutWriteTimeoutData`、`TestP0PayloadTimeoutWriteTimeoutAuth`、`TestP0CustomConnDeadlinePropagationAndTimeout`、`TestP0CustomConnCombinedTLSAndClose` |
| `CLOSED` | 再次 `Close` / 发送 | 幂等返回已有关闭结果/关闭错误 | 关闭后不得再写数据帧；`closeDone` 已关闭 | `TestSendAuthDataMarksAuthAndSendAfterClose`、`TestClientConcurrentCloseAndSend` |

### 1.5 AUTH 门闸

源码：`connect/write_engine.go`（`checkDataAuthGate`、`unifiedAuthGateEnabled`）、`connect/async_send.go`（`sendAuthAsync`、`validateDataEnqueueLocked`）、`connect/client.go` 预认证同步路径（保持现状）。

| 模式/输入 | 事件 | 合法行为 | 非法边 | 测试映射 |
|---|---|---|---|---|
| `legacy_compat`（默认） | legacy 同步 `Send*` 认证前 | 保持既有允许发送（写入有意差异矩阵+迁移说明） | 不得隐式改为拒绝 | `TestAuthGateModesAndCompatMatrix` |
| `legacy_compat` | 异步队列或 `single_writer` 认证前数据 | `ErrNotAuthenticated` | 不得入队/写出 | `TestWriteEngineSingleWriterAuthGate`、`TestAsyncSendQueueBeforeStartAndAuthOrder` |
| `unified_gate` | legacy 同步认证前数据 | `ErrNotAuthenticated` | 控制帧不触发此错误 | `TestAuthGateModesAndCompatMatrix` |
| 任意统一门闸 | `NoAuth=true` 或空 `AuthData` | 不发 AUTH 帧，本地直接就绪 | 不得假发空 AUTH 帧 | `TestAuthGateModesAndCompatMatrix` |
| 任意统一门闸 | 认证前 WS Ping/Pong 控制帧 | 允许（合法 WS 控制帧，帧边界插入/由写归属串行化） | 认证前数据帧仍拒绝 | `TestAuthGateModesAndCompatMatrix`、`TestAsyncPingPongBypassQueueAndSendMutex` |
| 任意统一门闸 | 心跳（协议数据帧）认证前 | `ErrNotAuthenticated` | 心跳不得绕过门闸 | `TestAuthGateModesAndCompatMatrix`（`requestAsyncHeartbeat`） |
| 认证中 | AUTH 写失败/超时/关闭 | 不标记就绪、按关闭/错误收敛 | 不得释放数据帧或标记 authReady | `TestWriteEnginePrestartAuthFailureNonClosingBranch`、`TestAsyncSendQueueStartAuthFailureAndDuplicateInProgress`、`TestWriteEngineNoLockHeldIOAndPrestartAuthClose`、`TestP0ShortWriteAuthFailure`、`TestP0ShortWriteSweepAuthFrame`、`TestP0PayloadTimeoutShortWriteAuthSweep`、`TestP0PayloadTimeoutWriteTimeoutAuth`、`TestP0WireCaptureAuthOrdering`、`TestP0WireCaptureNoAuthAndEmptyAuth`、`TestP0WireCaptureAuthGateDifference`、`TestP0WireFragmentationAuthOrdering`、`TestP0WireFragmentationNoAuthAndEmptyAuth` |

### 1.6 `Clients` 注册表 / 活动关闭 owner / Server Stop

源码：`connect/clients_registry.go`、`connect/close_owner.go`、`connect/clientServer.go`。

| 状态机 | 合法边 | 非法边/不变量 | 测试映射 |
|---|---|---|---|
| Server Stop 生命周期：运行 → `stopping=true` + `shutdown=true` → `stopped=true`/`stopping=false`/`shutdown=false`；超时/取消保留 `shutdown/pendingClients` 可重试 | 停止开始拒绝新注册；已有客户端按 worker 关闭；超时保留 pending 等待收集错误 | 不得在 `stopping/shutdown` 下接受 `NewClientConnect`；不得重复完成/丢失聚合错误；panic worker 隔离 | `TestDesignClientServerStartStopStateMachine`、`TestClientServerStopBatchCtxCancelAndRetry`、`TestClientServerStopBatchShortDeadlineAndRetry`、`TestClientServerStopBatchConcurrentRetryConverges`、`TestClientServerStopBatchPanicWorkerIsolatedAndRetry`、`TestPF11BehaviorStopCancelPendingRetryAndLifecycle`、`TestPF11BehaviorStopAggregatesCloseErrorAndRetries`；P0 专项：`TestP0ServerStopFaultMultiClientCloseNoPostCloseFrames`、`TestP0ServerStopFaultBlockedWriteTimeoutRetry`、`TestP0ServerStopFaultContextCancelAndPanicIsolation`、`TestP0ServerStopFaultReentrantStopFromCallbacks`、`TestP0ServerStopFaultFaultpointsNoDuplicateClose`、`TestP0ServerStopFaultSharedSpaceBroadcastDuringStop`、`TestP0ServerStopFaultRealServerMultiClientFDAndGoroutines` |
| 公开 `Clients`：legacy 切片+签名重建；`rcu` 内部权威 16 分片快照 + 只读投影 | `rcu` Add/Remove/ForEach/Snapshot；读路径无锁加载不可变快照 | 外部不得修改 `rcu` 投影以避免双写/竞争；不得把弱一致快照用于漏停连接；重建/签名回退仅在 legacy | `TestClientsRegistryModesAndApis`、`TestRCUPublicProjectionConflictAndConcurrency`、`TestPF11ClientServerManualClientsAndRegistrySignature`、`TestPF11ClientServerRemoveClientRegistryChangedBranches`、`TestClientsShardingConcurrentUpdatesQueriesAndRebuild`、`TestClientsShardingGIDIndexAcrossShards` |
| owner token/epoch（`owner_token`）：关闭登记 gid+token；重入 Stop 按 goroutine 查询 owner token；候选发现后校验/清理陈旧 | 新 epoch 覆盖旧 epoch；`removeCandidate` 仅匹配 (gid, token) 才摘除 | 不得误删并发新 epoch；不得复用裸 GID 当 token；陈旧条目必须清理 | `TestCloseOwnerIndexModeValidationAndBranches`、`TestCloseOwnerIndexReentrantStop`、`TestPF11BehaviorReentrantStopInServerCloseCallback`、`TestPF11BehaviorConcurrentNewClientConnectAndStop`、`TestP0OwnerGIDReuseAndTokenIsolation`、`TestP0OwnerGIDSharedClientMultiServerReentrantStop`、`TestP0OwnerGIDReentrantStopRetryAndLifecycle`、`TestP0OwnerGIDConcurrentCloseQueryCleanup` |
| `legacy_gid`（默认）：closingGID 16 分片 + 重建屏障 | 保持现有索引与签名回退 | 未满足 P4 判据不得删除分片 | `TestClientsShardingLockedGuardBranches`、`TestClientsShardingSameClientMultipleServers`、`TestClosingGIDLookupIndexFastPathAndMiddleReorderFallback` |

### 1.7 重连会话代际

源码：`connect/reconnect.go`（`ReconnectSupervisorLegacy/Supervisor`、`generation.Add(1)`、`adoptSession`、`supervisorEnabled`、`reserveSessionTerminalSlot`）。

| 事件 | `legacy` | `supervisor` | 不变量/非法边 | 测试映射 |
|---|---|---|---|---|
| 新会话建立 | generation 恒 0（保持既有语义） | 每次会话分配递增 generation | 旧会话迟到错误/回调/通知不得作用于新会话 | `TestReconnectSupervisorGenerationFencing`、`TestPF11ReconnectPreparedConfigReuseAndValidation`；P0 专项：`TestP0ReconnectFaultSupervisorFencing`、`TestP0ReconnectFaultOutboxFlushReconnect`、`TestP0ReconnectFaultOutboxFailureLoggedRetried`、`TestP0ReconnectFaultNotifyBackpressureCancel`、`TestP0ReconnectFaultFaultpointCoordination`、`TestP0ReconnectFaultAuthIsolation` |
| 断线/重建/停止 | 既有重连/终止通知语义 | 旧会话按关闭/结算语义失效，不跨会话重放 | 终态通知槽位/背压（`ErrReconnectNotifyFull`）保留；旧会话回调隔离 | `TestReconnectLifecycleCoverageAndSemantics`、`TestReconnectRetryNetworkAuthAndEmptyAuth`、`TestNotifyFailReconnectBackpressureWaitsOutsideLock`、`TestReconnectTerminalFullStopCloseContextRace`、`TestReconnectAdoptCanceledSessionKeepsReservedSlotForOnClose` |
| Outbox（默认关闭） | 核内不启用断线补发 | 启用时成功会话清空/失败按配置策略 | 默认必须保持“断线不补发”确定语义 | `TestOutboxReconnectFlushAndErrorBranches`、`TestOutboxReconnectFlushFailureLogged` |

## 2. 差分口径：必须一致的不变量 vs 有意差异矩阵

### 2.1 必须一致的不变量（旧/新路径与统一引擎共同断言）

| 不变量 | 断言方式/测试映射 |
|---|---|
| 帧顺序：同一连接提交成功的数据帧按接受顺序写出，不交错不重排 | `TestWriteEngineSingleWriterSyncSendAndControl`、`TestConnectOwnedFramePoolSyncAndAsync`、`TestConnectOwnedAsyncStressRace`、`TestPhase2WaitModeFIFOAndBudgets` |
| AUTH 先于需认证数据：需认证数据在 AUTH 前不得上线（`NoAuth`/空 `AuthData` 例外） | `TestAuthGateModesAndCompatMatrix`、`TestWriteEngineSingleWriterAuthGate`、`TestAsyncSendQueueBeforeStartAndAuthOrder`、`TestConnectV1GoldenFramesAndHeartbeat`、`TestConnectV2SyncAndAsyncFramesAndHeartbeat` |
| 单写归属/无并发写：每连接网络写串行化；控制帧在帧边界插入；TLS/自定义 Dialer 同样覆盖 | `TestWriteEngineNoLockHeldIOAndPrestartAuthClose`、`TestSingleWriterSlowWriteCloseAndSerialPath`、`TestAsyncPingPongBypassQueueAndSendMutex`、`TestConnectOwnedFramePoolSyncAndAsync`、`TestP0WriteOwnershipSingleWriterConcurrentPaths`、`TestP0WriteOwnershipLegacyDefaultConcurrentPaths`、`TestP0WriteOwnershipTLSSingleWriterConcurrentPaths`、`TestP0WriteOwnershipSharedWritePoolConcurrentPaths` |
| 每帧 future/结果恰好结算一次；预算/lease 计数守恒且锁外释放 | `TestPhase2WaitGrantAfterCancelRaceInvariant`、`TestPhase2AsyncWorkerFailDedupAndBranch`、`TestPhase2CloseClearEmitsSingleAggregateFailure`、`TestFaultInjectConnectOwnedSendCallbacksExactlyOnce`、`TestFixF3WriteAsyncFramePanicReleasesLease`、`TestP0CallbackReentryOwnedReleasePanicExactlyOnce`、`TestP0CallbackReentryOwnedReleaseReenters`、`TestP0CallbackReentryOwnedReleaseWriterSelfWaitGuard`、`TestP0OwnerGIDConcurrentCloseQueryCleanup`、`TestP0MultiConnInterleaveCloseIsolation` |
| 取消边界：出队前确定未发送（ctx 错误）；出队后 `ErrSendMayHaveBeenWritten`；队列等待超时不 fatal、不关连接 | `TestWriteEngineSingleWriterCancelAndFailure`、`TestPhase2WaitCloseAndFatalWake`、`TestAsyncCloseDrainTimeoutContextAndErrors`、`TestClientConnectAsyncWaitCancelTimeoutCloseNoLeak` |
| 关闭后无数据帧、关闭幂等、`closeDone` 晚于 worker 退出；错误聚合/回调 panic 隔离 | `TestDesignCloseIdempotenceHooksAndEvents`、`TestDesignClosePanicFinalizesState`、`TestFixF3AsyncWorkerLifecycleBounded`、`TestFixF3BeginCloseOnReleaseReentrantCloseFast`、`TestAsyncBoundedCloseWaitTimeoutRetryAndConvergence` |
| 协议线格式/版本协商/边界与降级兼容 | `TestCodecGoldenFrameInteropMatrix`、`TestCodecFrameSizeBoundaries`、`TestNegotiateVersionMatrix`、`TestConnectV1GoldenFramesAndHeartbeat`、`TestConnectV2SyncAndAsyncFramesAndHeartbeat`、`TestRootV1GoldenAndLegacyType7`、`TestProtocolConnectNegotiationParityAndMalformedPolicy`、`TestP0WireCaptureNoFrameMisalignment`、`TestP0WireCaptureAuthOrdering`、`TestP0WireCaptureCloseNoDataAfterClose`、`TestP0WireFragmentationReassembly`、`TestP0WireFragmentationVariedPayloads`、`TestP0WireFragmentationTLS`、`TestP0CustomConnChunkedReadReassembly`、`TestP0CustomConnFragmentWrite`、`TestP0CustomConnCombinedTLSAndClose`、`TestP0WireLossRetransmitFrames`、`TestP0WireLossRetransmitSustained`、`TestP0WireLossRetransmitTLS`、`TestP0MultiConnInterleaveConcurrentSends`、`TestP0MultiConnInterleaveSharedServerBroadcastEcho`、`TestP0MultiConnInterleaveServerSideGateOrder` |
| 背压/慢消费者：其他连接不被慢写拖垮；不静默丢帧；预算有界 | `TestClientConnectAsyncWaitSlowReaderBackpressure`、`TestClientConnectAsyncWaitSlowReaderBackpressure`、`TestSingleWriterSlowWriteCloseAndSerialPath`、`run_slow_consumer_matrix.py`（真实进程矩阵，结果不作为仓库内已执行证据） |

### 2.2 有意差异矩阵（必须显式记录，不伪装“一致”）

| 领域 | 旧默认行为 | opt-in/新行为 | 状态/关闭依据 | 测试/文档映射 |
|---|---|---|---|---|
| 写路径默认 | legacy 同步直写 + 可选 SendQueue，不建队列/worker | `single_writer`（仅 opt-in）统一提交；默认 `WriteEngineMode=legacy` | 提案 P1 未切默认；D1–D6 关闭不改变默认 | `TestWriteEngineConfigValidationAndModes`、`TestP2WriteEngineDefaultsAndOptIn`、`TestAuthGateModesAndCompatMatrix` |
| 预认证同步发送 | `legacy_compat` 下同步 `Send*` 允许先于 AUTH | `unified_gate` 下同步数据帧返回 `ErrNotAuthenticated` | D4 关闭：保持默认，差异矩阵+迁移说明 | `TestAuthGateModesAndCompatMatrix`、提案 §4.4 D4 |
| 批量写 | 单帧串行写 | `framed_batch` 不立项，配置报错 | D2 关闭 | `validateWriteBatchMode`、`TestAuthGateModesAndCompatMatrix` |
| 写失败/超时关闭 | 同步 legacy 写失败仅返回错误，不主动关闭连接 | 异步/统一引擎写失败按 `asyncWorkerFail` 关闭连接并聚合上报 | 提案 §3.2/§3.5 有意差异；默认路径未切换 | `TestWriteEngineSingleWriterWriteFailureCloses`、`TestAsyncSendQueueWriteFailureClearsStateAndCallbacks` |
| 取消语义 | 同步写不可中断；异步仅未授权 waiter 可取消 | 统一引擎出队前可撤销、出队后 `ErrSendMayHaveBeenWritten`；队列等待超时 `ErrSendWaitTimeout` 不关连接 | 提案 §3.2/§3.5 | `TestWriteEngineSingleWriterCancelAndFailure`、`TestPhase2WaitModeFIFOAndBudgets` |
| Close 行为 | legacy 同步 `Close` 不排空、不发写出站 Close 帧 | 异步按 `CloseDrainTimeout` 有界排空，等不到则强关；未新增出站 Close 帧 | 提案 §3.2；默认未改 | `TestAsyncCloseDrainTimeoutContextAndErrors`、`TestSingleWriterSlowWriteCloseAndSerialPath` |
| `Clients` 语义 | legacy 公开可写切片 + 签名重建回退 | `rcu` 内部权威快照 + 公开只读兼容投影，外部修改不自动同步 | D1 关闭为（b）只读投影 | `TestRCUPublicProjectionConflictAndConcurrency`、`TestClientsRegistryModesAndApis` |
| 关闭 owner 查询 | `legacy_gid` closingGID 分片 | `owner_token` epoch 映射，陈旧清理 | D3 关闭机制方向；默认仍 legacy_gid、分片保留 | `TestCloseOwnerIndexModeValidationAndBranches`、`TestCloseOwnerIndexReentrantStop` |
| 重连会话管理 | `legacy` 既有重连语义 | `supervisor` 会话 generation fencing，旧会话迟到回调/错误失效 | opt-in，默认 legacy | `TestReconnectSupervisorGenerationFencing` |
| root `writer_pool` | 默认 per-conn `writeLoop`；`writer_pool_enabled=false` | 保留独立 opt-in，不替换/不废弃 | D5 关闭 | 根包 `TestP2WriteEngineDefaultsAndOptIn`、`TestP2FaultInjectionCoreSettlement`、提案 §4.4 D5 |
| 断线 outbox | 断线不补发、失败明确返回 | `ReconnectConfig.Outbox` opt-in 有界缓冲（默认关闭） | 提案 §3.3 边界 | `TestOutboxReconnectFlushAndErrorBranches`、`TestOutboxReconnectFlushFailureLogged` |

## 3. 故障注入覆盖矩阵

故障点定义：`internal/faultpoint/points.go`（`state_transition`、`enqueue_before`、`enqueue_after`、`budget_reserve`、`budget_release`、`close`、`worker_wake`、`queue_full`）；触发仅测试构建标签 `ws_faultinject` 生效，生产默认 noop。

| 故障注入场景 | 期望断言 | 当前覆盖 | 缺口/说明 |
|---|---|---|---|
| 队列满拒绝（Reject）与关闭路径 | 触发 `queue_full` 等全部点、无泄漏、预算释放 | `TestFaultInjectConnectAsyncSendQueueFullAndClose`、`TestFaultInjectConnectOwnedSendCallbacksExactlyOnce` | 仅覆盖部分点触发计数，未对每个点注入延迟/panic 变体 |
| 写失败/阻塞写/关闭强制中断 | 写失败释放 in-flight/排队预算、唤醒 waiter、连接关闭/有界返回 | `TestFaultInjectConnectAsyncSendQueueFullAndClose`（gate 阻塞写 + `PointBudgetRelease`）、`TestSingleWriterSlowWriteCloseAndSerialPath`、`TestWriteEngineNoLockHeldIOAndPrestartAuthClose`、`TestFixF3WriteAsyncFramePanicReleasesLease`；P0 专项：`TestP0ShortWriteDataPaths`、`TestP0ShortWriteSingleWriterBlockedThenFail`、`TestP0ShortWriteChosenCallAndMidFrameOffset`、`TestP0ShortWriteSweepDataFrame`（plain 14B、TLS 36B 校准后逐字节偏移 0..len-1 扫，legacy/single_writer）、`TestP0PayloadTimeoutShortWriteDataSweep`（payload 0..1024 边界尺寸 × plain/TLS × legacy/single_writer × 0/mid/len-1 偏移）、`TestP0PayloadTimeoutWriteTimeoutData`、`TestP0CustomConnFragmentWrite` | **已补**：选定偏移/紧凑帧与 TLS 全字节偏移扫、19 档 payload 边界尺寸（232 子测试）、写超时、custom conn 分片写；**仍非全穷举**：未遍历每个 payload 尺寸 × 每个字节偏移组合及全部 TLS record 长度；AUTH payload=0 按无认证就绪例外跳过 |
| 严格超限帧关闭 | 触发 `state_transition` + `close`，关闭后不再发数据帧 | `TestF8FaultInjectConnectStrictOverLimitClosePoints`、`TestF8ConnectStrictOverLimitFrameCloses`、`TestF8ConnectLenientOverLimitFrameContinues` | lenient 路径仅行为测试，未统计 faultpoint 触发 |
| Owned send 回调恰好一次 | 异步写/关闭/故障下租约回调恰好一次，回调不在写锁内 | `TestFaultInjectConnectOwnedSendCallbacksExactlyOnce`、`TestConnectOwnedFramePoolSyncAndAsync`；P0 专项：`TestP0CallbackReentryOwnedReleasePanicExactlyOnce`、`TestP0CallbackReentryOwnedReleaseReenters`、`TestP0CallbackReentryOwnedReleaseWriterSelfWaitGuard`、`TestP0PayloadTimeoutShortWriteDataSweep` | **已补**：onRelease panic 隔离/恰好一次、重入 Send/SendBytes/Owned/Close/Ping 有界、single_writer writer 回调内同步提交返回 `ErrWouldBlock` 防自等待；仍为代表性模式/路径，未覆盖所有回调嵌套深度/Stop 组合 |
| 回调 panic/重入 | 用户回调 panic 隔离、不持锁、状态仍收敛 | `TestAsyncWorkerPanicIsolatedAndSafeClose`、`TestDesignClosePanicFinalizesState`、`TestFixF3ReconnectCloseFromAsyncOnError`、`TestFixP03AsyncFullQueueRejectDoesNotAllocate`；P0 专项：`TestP0CallbackReentryOnError`、`TestP0CallbackReentryOnAsyncSendError`、`TestP0CallbackReentryFaultpointCoordination` | **已补**：OnError/OnAsyncSendError panic/重入 Send/Close/Stop、回调阻塞时入队/关闭继续、faultpoint 协调；单写 worker 自等待由 `ErrWouldBlock` guard 关闭（`TestP0WriterCallbackGuardDirect`）；仍未注入所有回调类型的 panic/嵌套 |
| AUTH 短写/失败/超时 | AUTH 未成功不得标记 authReady，不写数据帧，等待者收敛 | `TestWriteEnginePrestartAuthFailureNonClosingBranch`（整体写失败）、`TestWriteEngineNoLockHeldIOAndPrestartAuthClose`（阻塞写+关闭）、`TestAsyncSendQueueStartAuthFailureAndDuplicateInProgress`；P0 专项：`TestP0ShortWriteAuthFailure`、`TestP0ShortWriteSweepAuthFrame`（custom Dialer + TLS、legacy + single_writer，AUTH 帧逐字节偏移扫）、`TestP0PayloadTimeoutShortWriteAuthSweep`（18 档 payload 边界尺寸 × 3 偏移，216 子测试）、`TestP0PayloadTimeoutWriteTimeoutAuth`、`TestP0PayloadFullSweepAuth`（AUTH payload 1..16 全字节偏移 296 子测试） | **已补**：AUTH 失败不标记就绪、后续数据不写 conn、连接收敛、边界尺寸短写与写超时；AUTH payload=0 为空 AuthData 例外不产生 AUTH 帧（已显式跳过）；未覆盖每个尺寸 × 每个字节偏移与超时后重试矩阵 |
| 对端 Close/EOF/半关闭 | 关闭/重连按会话收敛，旧会话不重放数据 | `TestContextCancelWaitsForCloseBeforeListenDone`、`TestReconnectLifecycleCoverageAndSemantics`、`TestConnectCovClosePaths`；P0 专项：`TestP0PeerHalfCloseCombos`（plain/TLS × legacy/single_writer × before-auth/after-auth/during-data-write × full/half-close）、`TestP0CustomConnDeadlinePropagationAndTimeout` | **已补**：本地 plain/TLS full/half-close 组合与有界清理断言；真实网络双向 EOF/半关闭长尾仍属外部验证范围 |
| 定时器触发/取消竞态、重连 generation | 取消幂等、过期回调被 generation 屏蔽、无泄漏 | `TestReconnectSupervisorGenerationFencing`、`TestTimerSchedulerHeartbeatIntegration`、`TestTimerSchedulerReconnectIntegration`、`TestAsyncCloseDrainTimeoutContextAndErrors`；P0 专项：`TestP0CloseDrainRaceDeadlineVsWriterCompletion`、`TestP0CloseDrainRaceWaitTimeoutVsGrant`、`TestP0CloseDrainRaceLateEnqueueCloseRetryAndMultipleClients` | **已补**：drain deadline 前后/边界、waiter WaitTimeout vs grant/ctx cancel、late enqueue/close retry 多轮竞态；仍未做全定时器 fake-clock 全枚举，现有为小时间窗确定性压力 |
| GID 复用/多 Server/陈旧清理 | owner token 精确清理不误删新 epoch，多 Server 共享正确 | `TestCloseOwnerIndexModeValidationAndBranches`、`TestCloseOwnerIndexReentrantStop`、`TestClientsShardingGIDReuseAndOwnerSemantics`、`TestClientsShardingSameClientMultipleServers`、`TestClientsShardingStaleNilCandidateCleanup`；P0 专项：`TestP0OwnerGIDReuseAndTokenIsolation`、`TestP0OwnerGIDSharedClientMultiServerReentrantStop`、`TestP0OwnerGIDReentrantStopRetryAndLifecycle`、`TestP0OwnerGIDConcurrentCloseQueryCleanup` | **已补**：24 轮 GID 复用/多 Server/重入 Stop/并发清理 × legacy_gid/owner_token；仍为进程内测试，未做生产长期长尾/GID 全空间压力 |

## 4. 线格式（golden/抓包）断言矩阵

| 断言 | 期望 | 现有测试映射 | 缺口/说明 |
|---|---|---|---|
| v1/v2 帧编码逐字节 golden | 所有消息类型/自定义类型/空/二进制 payload 与黄金字节一致，v2 严格拒绝 v1 帧，v1 对 v2 按旧语义解释 | `internal/protocol/TestCodecGoldenFrameInteropMatrix`、`TestCodecFrameSizeBoundaries`、`TestCodecV2DecodePriorityAndDowngrade`、`TestDecodeLegacyFrameTypeBoundaries`、`TestEncodeFrameV1Golden` | 部分边界由 `TestNegotiateVersionMatrix` 覆盖 |
| 协商/降级/畸形策略 | v1/v2 协商矩阵一致；严格超限关闭、宽松继续；畸形阈值一致 | `TestNegotiateVersionMatrix`、`TestConnectProtocolConfigAndValidation`、`TestProtocolConnectNegotiationParityAndMalformedPolicy`、`TestConnectInboundErrorClassificationAndMalformedThreshold`、`TestConnectAutoPrefersV2AndReconnectRebuilds` | 捕获真实网络抓包对比（pcap 级）不在仓库内 |
| AUTH 前无数据帧（`NoAuth`/空 `AuthData` 例外） | 需认证会话线上首帧为 AUTH；`NoAuth`/空 `AuthData` 不产生 AUTH 帧且本地就绪；AUTH 前仅允许合法 WS 控制帧 | `TestAuthGateModesAndCompatMatrix`（含控制帧/空 auth/NoAuth）、`TestConnectV1GoldenFramesAndHeartbeat`、`TestConnectV2SyncAndAsyncFramesAndHeartbeat`、`TestAsyncSendQueueBeforeStartAndAuthOrder`、`TestWriteEngineSingleWriterAuthGate`；P0 抓包层：`p0WireCapture` + `TestP0WireCaptureAuthOrdering`、`TestP0WireCaptureNoAuthAndEmptyAuth`、`TestP0WireCaptureAuthGateDifference`；P0 TCP/TLS 分片抓包：`TestP0WireFragmentationAuthOrdering`、`TestP0WireFragmentationNoAuthAndEmptyAuth`；P0 丢包/延迟释放模拟：`TestP0WireLossRetransmitAuthOrdering`、`TestP0WireLossRetransmitNoAuthAndEmptyAuth`、`TestP0WireLossRetransmitTLS` | **已补**：按顺序捕获并逐帧解码断言，覆盖 v1/v2 × legacy_sync/legacy_async/single_writer_sync/single_writer_async，以及原始 TCP/TLS 字节流 1/2/3/5/7 字节与不规则/延迟分片；确定性 withhold/release 模拟 TCP 重传延迟（保序、不丢字节）；仍无真实 pcap 文件、真实网络丢包/重传/乱序/重复投递 |
| 关闭后无数据帧、无帧错位 | `Close` 后后续发送返回关闭错误且不写出；写入失败/强关不产生残帧或续写错位 | `TestSendAuthDataMarksAuthAndSendAfterClose`、`TestDesignCloseIdempotenceHooksAndEvents`、`TestSingleWriterSlowWriteCloseAndSerialPath`、`TestAsyncCloseDrainTimeoutContextAndErrors`；P0 抓包层：`TestP0WireCaptureCloseNoDataAfterClose`、`TestP0WireCaptureNoFrameMisalignment`；P0 TCP/TLS 分片抓包：`TestP0WireFragmentationCloseNoExtraData`、`TestP0WireFragmentationReassembly`、`TestP0WireFragmentationVariedPayloads`、`TestP0WireFragmentationTLS`；P0 丢包/延迟释放与半关闭：`TestP0WireLossRetransmitCloseNoExtraData`、`TestP0PeerHalfCloseCombos` | **已补**：关闭后观察窗口零新增帧、多样 payload 逐字节 canonical 对比、运行中/延迟/关闭下 TCP/TLS 字节分片重组、保序 withhold/release 延迟释放、plain/TLS 对端 full/half-close before-auth/after-auth/during-write；仍未对短写后“半帧已在服务端形成”做所有 payload 尺寸穷举，也无真实网络 pcap/丢包/乱序/重复投递 |
| 心跳帧/协议类型 | 心跳为协议二进制数据帧（非 WS Ping/Pong），编码符合 golden，受 AUTH 门闸约束 | `TestSendDataAndHeartbeatFrameEncoding`、`TestConnectV1GoldenFramesAndHeartbeat`、`TestConnectV2SyncAndAsyncFramesAndHeartbeat`、`TestAuthGateModesAndCompatMatrix` | 真实网络丢包/重排下抓包未归档 |
| 写所有权旁路 | 所有网络写（数据/AUTH/心跳/控制/owned）经统一写归属或明确串行化；受检 conn 并发写即失败 | `TestWriteEngineNoLockHeldIOAndPrestartAuthClose`（写归属等待+控制帧串行）、`TestAsyncPingPongBypassQueueAndSendMutex`、`TestConnectOwnedFramePoolSyncAndAsync`；P0 专项：`TestP0WriteOwnershipSingleWriterConcurrentPaths`、`TestP0WriteOwnershipLegacyDefaultConcurrentPaths`、`TestP0WriteOwnershipTLSSingleWriterConcurrentPaths`、`TestP0WriteOwnershipSharedWritePoolConcurrentPaths`、`TestP0CustomConnChunkedReadReassembly`、`TestP0CustomConnFragmentWrite`、`TestP0CustomConnDeadlinePropagationAndTimeout`、`TestP0CustomConnCombinedTLSAndClose`、`TestP0PeerHalfCloseCombos` | **已补**：统一受检 `net.Conn` 跟踪 in-flight/max-in-flight/并发标志与写记录，覆盖 single_writer、legacy、TLS（TLSClientConfig 与外部 TLS conn 边界）、共享 WritePool、AUTH/心跳/Ping/Pong/owned 竞争；另覆盖 chunked read、分片 inner write、deadline 传播/超时、combined/TLS conn 与对端 full/half-close；仍为测试进程内包装器，未覆盖所有外部特殊 `syscall.Conn`/代理 conn 语义 |

## 5. 差分/状态机测试执行入口与门禁映射

仓库内固定命令（仅执行与报告，不伪造结果；环境指纹见 [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md)）：

- `go test -count=1 ./...`
- `go test -race -shuffle=on ./...`
- `go test -tags ws_faultinject -race ./...`
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`
- `go run scripts/releasecheck/main.go`
- P0 专项（新增矩阵执行测试）：`go test ./connect -run 'TestP0' -count=1`、`go test -race ./connect -run 'TestP0' -count=1`、`go test -tags ws_faultinject -race ./connect -run 'TestP0' -count=1`

P0 新增测试文件：`connect/p0_state_machine_edges_test.go`（生产内部状态/非法边直接断言）、`connect/p0_state_machine_model_test.go`（确定性有界事件序列穷举）、`connect/p0_state_space_model_test.go`（有限状态空间闭包 BFS，覆盖 3992 状态/18334 转移）、`connect/p0_short_write_faultinject_test.go`（`ws_faultinject`，选偏移短写/AUTH/TLS/自定义 Dialer）、`connect/p0_short_write_sweep_faultinject_test.go`（`ws_faultinject`，plain/TLS 紧凑帧全字节偏移短写扫）、`connect/p0_payload_timeout_faultinject_test.go`（`ws_faultinject`，payload 边界尺寸短写/写超时/对端半关闭）、`connect/p0_custom_conn_test.go`（chunked read/分片写/deadline/combined/TLS 自定义 conn）、`connect/p0_write_ownership_test.go`（受检 `net.Conn` 并发写检测）、`connect/p0_wire_capture_test.go`（原始帧捕获与逐帧解码/字节断言）、`connect/p0_wire_fragmentation_test.go`（原始 TCP/TLS 字节分片代理与重组断言）、`connect/p0_wire_loss_retransmit_test.go`（确定性保序 withhold/release 重传延迟模拟）、`connect/p0_callback_reentry_faultinject_test.go`（回调 panic/重入与 writer 自等待 guard）、`connect/p0_owner_gid_stress_test.go`（GID 复用/多 Server/重入 Stop/并发清理）、`connect/p0_payload_full_sweep_faultinject_test.go`（plain payload 0..64 全偏移 + AUTH 1..16 全偏移）、`connect/p0_multiconn_interleave_test.go`（多连接/共享 Server 交错与隔离）、`connect/p0_writer_callback_guard_test.go`（writer 回调同步提交 guard 直接测试）、`connect/p0_payload_tls_full_sweep_faultinject_test.go`（TLS payload 0..64 全偏移 data 13,780 子测试 + AUTH 1..16 全偏移 1,888 子测试 + TLS 超时重试）、`connect/p0_syscall_conn_test.go`（syscall.Conn/代理/custom net.Error/TLS/部分可选接口）、`connect/p0_multiconn_faultinject_test.go`（多连接故障隔离/owner 清理/共享广播）、`connect/p0_slow_consumer_matrix_test.go`（plain/TLS × Reject/Wait × 慢读者/暂停/关闭矩阵）、`connect/p0_payload_large_sweep_faultinject_test.go`（payload 65..2048 全偏移，20,448 子测试）、`connect/p0_close_drain_race_test.go`（drain deadline/waiter timeout vs grant/close 重试竞态）、`connect/p0_payload_all_sizes_sweep_faultinject_test.go`（payload 65..128 全偏移，17,979 子测试）、`connect/p0_reconnect_faultinject_test.go`（supervisor 代际/outbox 重放/通知背压/auth 隔离）、根包 `p0_server_stop_faultinject_test.go`（多客户端 Stop/超时重试/重入/panic/faultpoint/共享广播/真实 FD-goroutine）。`.github/scripts/p0_baseline_archive.py` 归档/sanitize 本地 summary/report/metrics/hardware，生成 checksum/manifest（不执行压测、不构成签核）；`p0_baseline_runs.py` 多轮基线编排（默认 dry-run）；`p0_p4_readiness.py` 只读 P4/默认切换/签核阻断检查；`run_perf_gate.py --tls` 提供 opt-in wss 门禁（默认关闭）。新增 `connect/p0_state_space_combined_test.go`（queue size 2/3 组合状态空间 418,214 状态/1,872,273 转移）与 `connect/p0_payload_129plus_tls_combo_faultinject_test.go`（48,096 offset 子测试 + TLS 超时重试）。`.github/scripts/p0_scheduler_stress.py` 提供 GOMAXPROCS/-cpu 调度变化脚本（self-test/dry-run 安全，不构成模型检查）；`.github/scripts/p0_network_fault_harness.py` 生成外部 netem/pcap/loadtest 命令计划（`--self-test`/`--dry-run`，不执行特权网络变更）。

P0 文档/脚本一致性由 `.github/scripts/p0_matrix_check.py` 校验（检查矩阵引用测试存在/相对链接有效/必需章节与 P0 文件存在/阈值评审包存在；`--self-test` 与 CI 周期 workflow 已接入）。

门禁口径（提案 §4.1 硬门禁，阈值/窗口仍待四角色评审确认）：

- 0 失败：race/goleak/faultinject/线格式 golden/非法状态边/写所有权旁路/future 恰好结算/预算与 lease 守恒/回调解耦 panic 隔离。
- 覆盖：变更代码行覆盖 100% 作为补充，不替代并发交错/确定性调度验证。
- 锁：不新增锁环；未解析边须归属解释（当前工作树 lockgraph 119 节点/103 边/197 未解析；历史 100/56/157 仅作历史记录）。

## 6. 仍存在的显式缺口（P0 待补齐，不构成通过）

> 2027-01-01 后续实施备注：已继续补 P0 专项测试（有限状态空间闭包、payload 边界尺寸/写超时/半关闭、自定义 conn、保序丢包/延迟释放模拟）并将矩阵一致性校验接入 `.github/scripts/p0_matrix_check.py` 与 CI 周期 workflow；以下缺口按收窄后的剩余范围保留，不将“已补测试”写成全量模型验证/评审通过。

1. **任意 goroutine 调度交错**：已有有限生产状态空间闭包 BFS（`TestP0StateSpaceClosure`/`TestP0StateSpaceReachablePaths`，3992 状态/18334 转移）、扩展组合状态空间（`TestP0StateSpaceCombined` queue size 2/3：418,214 状态/1,872,273 转移/500k 安全上限）、多连接/共享 Server 场景交错测试、场景级竞争/抓包测试，以及 `p0_scheduler_stress.py` 的 GOMAXPROCS×`-cpu` 调度变化脚本；本地完整 9/9 组合 stress PASS（报告 `testdata/bench/p0-scheduler-stress-2027-01-01.json`）；仍未实现无界/任意 goroutine 调度器模型检查，stress 与有限状态空间闭包不等于全交错模型检查；提案 §3.5 范围需评审确认。
2. **所有 payload 尺寸 × 偏移组合**：plain data 0..64、TLS 0..64、65..128、65..2048 边界、129..256 plain single_writer 全偏移（legacy 129..160 全偏移，161..256 代表偏移）、TLS 129..160 全偏移、AUTH 1..16/65..80/129..160 全偏移；合计大量子测试（如 129+ 组合 48,096 offset 子测试）及 TLS 超时重试；仍未覆盖所有 257+ 尺寸全偏移、所有 TLS record 长度与全部超时后重试组合（4096 因 gorilla 4KiB 写缓冲拆分不作单写偏移样本）。
3. **特殊 conn 语义**：已补 chunked read、分片 inner write、deadline 传播/超时、combined/TLS conn、对端 full/half-close、`syscall.Conn` wrapper、代理式 custom net.Error conn、仅 net.Conn 部分可选接口与 TLS wrapper；仍未覆盖所有真实外部代理/中间盒/syscall 语义（外部脚本仅生成命令计划，不执行特权网络变更）。
4. **真实网络丢包/乱序/重传**：已补确定性保序 withhold/release 模拟（plain/TLS、v1/v2、AUTH/NoAuth/关闭/持续流）；`.github/scripts/p0_network_fault_harness.py` 提供 netem/pcap/loadtest 命令计划与 self-test/dry-run，但未执行特权网络变更；仍无真实 pcap 文件/真实网络丢包乱序重复投递矩阵与外部签核。
5. **阈值评审确认**：历史草稿 [`p0_threshold_review_packet_2027-01-01.md`](p0_threshold_review_packet_2027-01-01.md) 保留；2027-01-01 负责人最终阈值批准记录 [`p0_threshold_final_approval_2027-01-01.md`](p0_threshold_final_approval_2027-01-01.md) 已批准 T-01..T-09/Q-1..Q-7 口径（不构成实测 PASS/外部签核）。`.github/scripts/p0_threshold_packet_check.py` 仍校验历史包 draft-only/签核/链接；阈值批准不解除 B12–B22 证据/P4 阻断。
6. **完整固定环境真实基线实测**：修复 `run_perf_gate.py` 的 `max_concurrent_on_connect>=1024`、50k driver `-max-goroutines` 上限、server ramp 瞬态峰值阈值、driver 退出后 drain grace 与 `--skip-pool4` 后，本地已有 10k/20k/50k(default)/TLS 10k 各 10/10 轮短 hold gate 摘要（归档 `testdata/bench/p0-baseline-runs-{10k,20k,50k,tls-10k}-10r-2027-01-01/`）与慢矩阵 pool/perconn 各 16/16（`p0-slow-consumer-matrix-{2027-01-01,perconn-2027-01-01}/`）；50k pool4 + legacy 同步广播 5s hold 客户端关闭窗口存在写错误，未纳入默认路径基线（历史 pool4 50k 长稳使用 async broadcast 配置）。本地另以 `run_perf_gate.py --skip-pool4 --hold 11m` 执行 default 路径 10k/20k/50k/TLS 10k 各 1 轮 full-window（无 30min 单调增长窗），`p0_window_analysis.py` 校验两个 300s 稳态窗口均满覆盖、RSS 窗口中位漂移 ≤1.33%、goroutine/FD 稳定（归档 `testdata/bench/p0-full-window-*-11m-2027-01-01/` 与 `p0-full-window-analysis-2027-01-01/`）；仍需 ≥10 轮全窗口（含 30min 无单调增长）、完整 TLS/非 TLS 组合、50k pool4 口径、T-06 扩展慢矩阵与外部签核；B19 保持阻断，详见 [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md) §4 与 [`p4_blocker_progress_summary_2027-01-01.md`](p4_blocker_progress_summary_2027-01-01.md)。
7. **P4 删除判据与外部签核**：灰度窗口/实跑证据/删除评审/外部环境验证仍 `NOT EXECUTED`；旧路径/兼容层均未删除，默认未切换。`.github/scripts/p0_p4_readiness.py` 只读检查当前仓库并报告阻断（2027-01-01 live: BLOCKED 6 项；B01–B11/B15/B16/B20/B21/B22 已按负责人签名、最终阈值批准、硬门禁归档与基线状态更新解除）；阻断逐项解除条件导出见 [`p4_readiness_blockers_2027-01-01.md`](p4_readiness_blockers_2027-01-01.md)；该脚本/清单不执行删除/切换/签核。
8. **旧开关回退演练（§4.3 #5 本地测试级）**：新增 `.github/scripts/p0_rollback_drill.py` 执行 10 组既有回退测试并归档 `testdata/bench/p0-rollback-drill-2027-01-01/`（10/10 PASS，`-count=1 -v`，含实际 PASS 用例名）；覆盖根包默认化契约/原 opt-in 默认、heartbeat legacy、shared payload legacy billing、config 显式回退、clients/Map 分片回退、on_connect combined quota legacy、client_error_report_mode、protocol v1/lenient、connect opt-in legacy、PF01 spacemanager。仅为本地测试级证据，不替代灰度窗口、外部验证/签核或 P4 删除评审；B12 等阻断保持。
