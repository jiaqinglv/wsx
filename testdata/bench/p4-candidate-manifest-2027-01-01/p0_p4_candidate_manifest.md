# P4 deletion/default-switch candidate manifest (READ-ONLY)

- kind: `p4-deletion-default-switch-candidate-manifest`
- mode: `read-only`
- dry_run: `false`
- deletion_performed: `false`; default_switched: `false`; actions_taken: `[]`
- proposal: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` (§4.3 旧路径删除判据与责任角色)
- blockers doc: `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md`

## Summary

- candidates: 8
- READY: 0; NOT_READY: 8
- rollback_point_required: 8
- with lockgraph nodes: 8
- total test-file references (per candidate sum): 228
- B12/B15 focus: B12=P4 §4.3 G-8 deletion criteria not evidenced / not met; keep legacy paths; B15=Final-code §4.1 hard-gate evidence/archival missing; no deletion/default switch
- active blocker IDs: B12, B13, B14, B17, B18, B19
- resolved blocker IDs: B01, B02, B03, B04, B05, B06, B07, B08, B09, B10, B11, B15, B16, B20, B21, B22

## Proposal §4.3 deletion prerequisites

- §4.3-1 [NOT VERIFIED] 对应阶段开关已完成灰度并在默认值稳定运行建议 ≥ 2 个发布窗口且 ≥ 14 天（窗口长度待评审确认），期间无回滚、无 §4.2 触发项越线；
- §4.3-2 [NOT VERIFIED] §4.1 全部硬门禁在最终代码上复测通过，原始证据按归档边界保存并可复现；
- §4.3-3 [NOT VERIFIED] 公开行为决策（D1 `Clients`、D2 批量写、D3 Stop token、D4 NoAuth 例外等）已定稿并落地，公开破坏性变更完成版本/废弃/迁移窗口与文档发布；
- §4.3-4 [VERIFIED] 仓库内调用方与测试已全部迁移，旧路径无残留引用；lockgraph 基线更新且无新增环/未归属未解析边；race/goleak/覆盖率/行为测试通过；
- §4.3-5 [VERIFIED] 无未关闭 P0/P1 缺陷，已验证旧开关回退演练；P1 与 P3 开关可独立回退（P3 不得依赖 P1 不可回退），P4 删除顺序在两者之后；
- §4.3-6 [VERIFIED] 设计、实现、评审、发布日期四类角色共同确认删除清单与回退点。

## Blockers (gray window / final gate / external / signoff)

- **gray_window**: status=BLOCKED blocked=true blocker_ids=B14,B12,B13 — missing >=2 release-window / >=14-day stable gray-window evidence without rollback/trigger breach
- **final_gate**: status=BLOCKED blocked=true blocker_ids=B19,B12 — missing complete reproducible P0 baseline evidence and final-code §4.1 gate closure
- **external**: status=BLOCKED blocked=true blocker_ids=B17 — external validation NOT EXECUTED (independent driver/real network/TLS/mTLS/SNI/Nginx/target hardware/production shadow/gray)
- **signoff**: status=BLOCKED blocked=true blocker_ids=B18,B12,B13 — missing independent external sign-off record and four-role deletion/rollback-point confirmation

## Candidates

### P4-C01 — connect legacy synchronous write path / sendMutex (status: NOT_READY)

- phase/scope: P1 / connect
- switch/default: `connect_write_engine_mode=legacy`
- files: `connect/client.go`, `connect/async_send.go`, `connect/session_config.go`, `connect/write_engine.go`
- fields: `ClientConnect.sendMutex`, `ClientConnect.SendQueue`, `ClientConnect.WriteEngineMode`, `ClientConnect.AuthGateMode`
- code evidence: `connect/client.go:60` (ClientConnect.sendMutex); `connect/client.go:820` (ClientConnect.sendMutex); `connect/client.go:199` (ClientConnect.SendQueue); `connect/client.go:202` (ClientConnect.WriteEngineMode); `connect/write_engine.go:106` (lockWritePath); `connect/session_config.go:39` (writeEngineMode snapshot); `connect/session_config.go:104` (writeEngineMode snapshot)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §1.1 / §3.2 / §4.2 connect_write_engine_mode / §4.3; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B13 / B15 / B18 / §2; `docs/design/defaultization_evidence.md` §4.1 #10 / §7; `docs/design/migration_rollback_review_2026-12-27.md` §3.3 / §4 / §5
- tests referencing (44 files): `client_design_test.go`(4 matches), `connect/async_send_hardening_test.go`(3 matches), `connect/async_send_phase2_test.go`(1 matches), `connect/async_send_test.go`(5 matches), `connect/benchmark_test.go`(1 matches), `connect/close_batch_test.go`(3 matches), `connect/coverage_test.go`(3 matches), `connect/design_lifecycle_test.go`(3 matches), `connect/fix_f3_connect_lifecycle_test.go`(3 matches), `connect/lifecycle_round3_test.go`(2 matches), `connect/lograte_test.go`(1 matches), `connect/optimization_test.go`(4 matches) … +32 more
- lockgraph nodes affected (3): `connect.ClientConnect.engineWriteMu`:61, `connect.ClientConnect.rwMutex`:59, `connect.ClientConnect.sendMutex`:60
- lockgraph edges touching selected nodes: 16
- migration dependencies: 定稿 §3.2 兼容映射：SendQueue.Enabled=false 的 Send/SendContext 语义映射为提交并等待写结果，Enabled=true 映射为等待 Accepted/Queued 而非写完成。 | 封闭 net.Conn 写所有权：AUTH、WebSocket Ping/Pong/Close、心跳与 owned send 收敛到唯一 writer owner 或列出旁路串行化/deadline 规则。 | D4 AUTH 门闸：legacy_compat 与 unified_gate 的有意差异矩阵及 NoAuth/空 AuthData 例外迁移说明。 | 迁移直接访问 sendMutex/Conn 的 connect 测试与仓库内调用方，保留旧实现开关直至 P4。
- rollback dependencies: 保留 connect_write_engine_mode=legacy 旧路径与回退开关，直至 §4.3 全部满足。 | P3 开关不得依赖不可回退的 P1；回退演练需覆盖旧同步写路径。 | 删除前固定上一发布版本/commit 作为代码回退点。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C02 — connect SendQueue async dual-track / full_policy=wait path (status: NOT_READY)

- phase/scope: P1 / connect
- switch/default: `connect_write_engine_mode=legacy + SendQueue.Enabled/FullPolicy=wait (opt-in)`
- files: `connect/async_send.go`, `connect/session_config.go`, `connect/client.go`, `connect/write_engine.go`
- fields: `SendQueueConfig.Enabled`, `SendQueueConfig.FullPolicy`, `SendQueueConfig.WaitTimeout`, `SendQueueConfig.MaxWaiters`, `SendQueueConfig.MaxWaiterBytes`, `SendQueueStats`
- code evidence: `connect/async_send.go:129` (SendQueueConfig); `connect/async_send.go:43` (SendQueueConfig.FullPolicy=wait); `connect/async_send.go:44` (SendQueueConfig.FullPolicy=wait); `connect/async_send.go:143` (SendQueueConfig.WaitTimeout); `connect/async_send.go:162` (normalizeSendQueueConfig); `connect/client.go:1217` (SendQueueStats); `connect/client.go:1218` (SendQueueStats); `connect/write_engine.go:47` (single_writer syncOp wait); `connect/write_engine.go:48` (single_writer syncOp wait)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §1.1 / §1.2 / §3.2 / §4.1 异步/统一提交延迟 / §4.3; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B15 / B17 / §2; `docs/design/defaultization_evidence.md` §4.1 #10 / §6 connect 异步发送队列 / §7
- tests referencing (76 files): `broadcast_batch_validation_bench_test.go`(2 matches), `cleanup_regression_test.go`(2 matches), `client_design_test.go`(5 matches), `client_send_test_helpers_test.go`(16 matches), `client_write_path_profile_test.go`(2 matches), `connect/async_send_bench_test.go`(7 matches), `connect/async_send_hardening_test.go`(18 matches), `connect/async_send_phase2_test.go`(228 matches), `connect/async_send_test.go`(118 matches), `connect/async_send_wait_profile_test.go`(60 matches), `connect/close_batch_test.go`(2 matches), `connect/coverage_extra_test.go`(15 matches) … +64 more
- lockgraph nodes affected (5): `connect.ClientConnect.asyncErrMu`:112, `connect.ClientConnect.asyncLifecycleMu`:124, `connect.ClientConnect.asyncLogMu`:119, `connect.ClientConnect.sendMutex`:60, `connect.sendQueue.mu`:252
- lockgraph edges touching selected nodes: 15
- migration dependencies: 统一写引擎下保留 FullPolicy=Reject/Wait、WaitTimeout、MaxWaiters/MaxWaiterBytes 与 ErrSendQueueFull/ErrSendWaitTimeout 映射。 | 保留 OnAsyncSendError / SendQueueStats 兼容映射或明确破坏性变更与迁移窗口。 | 区分队列等待超时（不关闭连接）与网络写超时/失败（关闭连接、可能已写出）。 | 慢消费者矩阵与 Wait 模式长尾/回退演练证据。
- rollback dependencies: 保留 SendQueue.Enabled=false 默认零开销路径及统一引擎回退 legacy。 | 回退时沿用既有 SendQueue 配置快照，旧连接逐步重建。 | 删除前保留上一版本代码回退点与兼容测试。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C03 — connect closingGID legacy_gid 16-shard index (status: NOT_READY)

- phase/scope: P3 / connect
- switch/default: `connect_close_owner_index_mode=legacy_gid`
- files: `connect/clientServer.go`, `connect/close_owner.go`, `connect/client.go`
- fields: `ClientConnect.closingGID`, `WebSocketClientServer.closingGIDMu`, `WebSocketClientServer.closingGIDShards`, `WebSocketClientServer.CloseOwnerIndexMode`
- code evidence: `connect/clientServer.go:71` (closingGIDMu); `connect/clientServer.go:74` (closingGIDShards); `connect/clientServer.go:459` (rebuildClosingGIDIndexLocked); `connect/clientServer.go:48` (CloseOwnerIndexMode); `connect/close_owner.go:14` (CloseOwnerIndexOwnerToken); `connect/close_owner.go:16` (CloseOwnerIndexOwnerToken); `connect/client.go` (ClientConnect.closingGID)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §2.1 / §3.3 #2 / §4.2 connect_close_owner_index_mode / §4.3 / §6; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B15 / §2; `docs/design/defaultization_evidence.md` §7
- tests referencing (10 files): `connect/clients_index_fastpath_test.go`(1 matches), `connect/clients_sharding_coverage_test.go`(5 matches), `connect/clients_sharding_test.go`(14 matches), `connect/p0_multiconn_faultinject_test.go`(14 matches), `connect/p0_multiconn_interleave_test.go`(2 matches), `connect/p0_owner_gid_stress_test.go`(31 matches), `connect/pf03_pf11_remaining_test.go`(22 matches), `connect/pf11_behavior_test.go`(7 matches), `connect/pf11_connect_test.go`(9 matches), `connect/review_h2_l5_l7_l8_test.go`(20 matches)
- lockgraph nodes affected (5): `connect.ClientConnect.sendMutex`:60, `connect.WebSocketClientServer.closingGIDMu`:71, `connect.WebSocketClientServer.mu`:54, `connect.closeOwnerTokenIndex.mu`:45, `connect.closingGIDShard.mu`:85
- lockgraph edges touching selected nodes: 13
- migration dependencies: D3 owner token/epoch 映射等效替代 closingGID 分片/rebuild：覆盖外部 ClientConnect.Close() 的 OnClose 重入 Server.Stop()、多 Server 共享客户端与 GID 复用。 | 陈旧 token 清理测试、活动关闭查询等效测试；close_owner_index_mode=owner_token 行为测试。 | lockgraph 基线更新且无新增环/未归属未解析边。
- rollback dependencies: 删除前保留 closingGID 分片及 connect_close_owner_index_mode=legacy_gid 回退路径。 | P3 回退不得依赖 P1 不可回退；删除前须二次评审与等效测试。 | 回退点需覆盖 old_gid 索引恢复及 owner_token 数据清理。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C04 — connect public Clients projection / legacy clients registry (status: NOT_READY)

- phase/scope: P3 / connect
- switch/default: `connect_clients_registry_mode=legacy`
- files: `connect/clientServer.go`, `connect/clients_registry.go`
- fields: `WebSocketClientServer.Clients`, `WebSocketClientServer.ClientsRegistryMode`, `WebSocketClientServer.clientsRegistry`, `clientRegistryShard.mu`, `clientRegistry`
- code evidence: `connect/clientServer.go:45` (ClientsRegistryMode); `connect/clientServer.go:30` (WebSocketClientServer.Clients); `connect/clientServer.go:43` (WebSocketClientServer.Clients); `connect/clients_registry.go:15` (ClientsRegistryRCU); `connect/clients_registry.go:16` (ClientsRegistryRCU); `connect/clients_registry.go:37` (clientRegistryShard); `connect/clients_registry.go:172` (AddClient)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §2.2 / §3.3 #1 / §4.2 connect_clients_registry_mode / §4.3 / §4.4 D1 / §6; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B13 / B15 / B18 / §2; `docs/design/defaultization_evidence.md` §7
- tests referencing (25 files): `accessors_test.go`(8 matches), `connect/clients_index_fastpath_test.go`(12 matches), `connect/clients_sharding_coverage_test.go`(5 matches), `connect/clients_sharding_test.go`(4 matches), `connect/close_batch_test.go`(6 matches), `connect/coverage_test.go`(1 matches), `connect/design_lifecycle_test.go`(1 matches), `connect/lifecycle_round3_test.go`(2 matches), `connect/optimization_test.go`(13 matches), `connect/p0_callback_reentry_faultinject_test.go`(2 matches), `connect/p0_multiconn_faultinject_test.go`(2 matches), `connect/p0_multiconn_interleave_test.go`(4 matches) … +13 more
- lockgraph nodes affected (5): `connect.WebSocketClientServer.RWMutex`:31, `connect.WebSocketClientServer.closingGIDMu`:71, `connect.WebSocketClientServer.mu`:54, `connect.clientRegistryShard.mu`:38, `connect.closingGIDShard.mu`:85
- lockgraph edges touching selected nodes: 13
- migration dependencies: D1 已关闭为只读兼容投影方向：rcu 下公开 Clients 仅组件维护、外部不得修改，legacy 保留兼容与签名重建回退。 | 盘点并迁移仓库内 s.Clients 直接修改调用点/测试（optimization_test.go、review_h2_l5_l7_l8_test.go、pf11_behavior_test.go、close_batch_test.go、clients_sharding_test.go 等）。 | Add/Remove/Snapshot/ForEach 权威 API 行为、Stop 后拒绝 Add 线性化点与弱一致快照安全边界测试。
- rollback dependencies: 删除前保留 connect_clients_registry_mode=legacy 旧集合实现与公开切片兼容投影。 | 兼容投影废弃/迁移窗口文档发布，不承诺外部写入自动同步。 | 回退点需保留上一版本公开 Clients 语义。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C05 — connect reconnect legacy supervisor/session path (status: NOT_READY)

- phase/scope: P3 / connect
- switch/default: `connect_reconnect_supervisor_mode=legacy`
- files: `connect/reconnect.go`, `connect/session_config.go`
- fields: `ReconnectConfig.SupervisorMode`, `ReconnectClient.sessionGeneration`, `ReconnectSupervisorLegacy`, `ReconnectSupervisorSupervisor`
- code evidence: `connect/reconnect.go:74` (ReconnectSupervisorSupervisor); `connect/reconnect.go:75` (ReconnectSupervisorSupervisor); `connect/reconnect.go:160` (ReconnectConfig.SupervisorMode); `connect/reconnect.go:1484` (supervisorEnabled); `connect/reconnect.go:526` (ReconnectClient.sessionGeneration); `connect/reconnect.go:534` (ReconnectClient.sessionGeneration); `connect/reconnect.go:78` (validateReconnectSupervisorMode); `connect/reconnect.go:79` (validateReconnectSupervisorMode)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §3.3 #5 / §4.2 connect_reconnect_supervisor_mode / §4.3; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B15 / §2; `docs/design/defaultization_evidence.md` §7
- tests referencing (2 files): `connect/p0_reconnect_faultinject_test.go`(4 matches), `connect/pf03_pf11_remaining_test.go`(9 matches)
- lockgraph nodes affected (3): `connect.ReconnectClient.mu`:195, `connect.ReconnectClient.notifyMu`:220, `connect.ReconnectClient.reportMu`:217
- lockgraph edges touching selected nodes: 3
- migration dependencies: supervisor 模式会话 generation/epoch fencing 行为、旧会话迟到回调/错误屏蔽与重连通知槽位/背压测试。 | 独立 ReconnectClient 不经 Server/Manager 的归属与定时器语义验证。 | 断线时已入队/已写出 future 结算、认证/心跳/Pong waiter 重置、Stop 取消释放覆盖。
- rollback dependencies: 保留 connect_reconnect_supervisor_mode=legacy 会话路径与开关。 | 回退时旧会话按关闭语义结算，不跨会话重放。 | 删除前保留上一版本回退点与迁移文档。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C06 — connect per-connection legacy timer path (TimerScheduler opt-in) (status: NOT_READY)

- phase/scope: P3 / connect
- switch/default: `connect_timer_scheduler_mode=legacy`
- files: `connect/timer_scheduler.go`, `connect/client.go`, `connect/clientServer.go`, `connect/reconnect.go`
- fields: `ClientConnect.TimerScheduler`, `WebSocketClientServer.TimerScheduler`, `TimerScheduler`, `ScheduledTimer`
- code evidence: `connect/timer_scheduler.go:14` (TimerScheduler); `connect/timer_scheduler.go:90` (NewTimerScheduler); `connect/client.go:211` (ClientConnect.TimerScheduler); `connect/clientServer.go:42` (WebSocketClientServer.TimerScheduler); `connect/reconnect.go:759` (ReconnectClient TimerScheduler)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §2.2 / §3.3 #3 / §4.2 connect_timer_scheduler_mode / §4.3; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B15 / §2; `docs/design/defaultization_evidence.md` §7
- tests referencing (1 files): `connect/pf11_impl_test.go`(29 matches)
- lockgraph nodes affected (5): `connect.ClientConnect.rwMutex`:59, `connect.ClientConnect.sendMutex`:60, `connect.TimerScheduler.mu`:16, `connect.WebSocketClientServer.closingGIDMu`:71, `connect.closingGIDShard.mu`:85
- lockgraph edges touching selected nodes: 21
- migration dependencies: 盘点全部 timer（WaitTimeout、关闭排空/强制关闭、延迟关闭重试、通知 worker 收尾等）并验证集中调度替换或保留归属。 | fake clock 可测、session generation/epoch 防过期回调、取消幂等、停机 drain 与 goleak。 | 独立 ReconnectClient 归属单列开关验证；不抢占阻塞数据写。
- rollback dependencies: 保留 connect_timer_scheduler_mode=legacy / TimerScheduler=nil 每连接定时器回退路径。 | 回退不依赖 P1 不可回退；保留旧 timer 行为测试。 | 删除前保留上一版本回退点与回退演练。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C07 — root per-connection default writeLoop / sendMutex legacy write path (status: NOT_READY)

- phase/scope: P2 / root
- switch/default: `root_write_engine_mode=legacy`
- files: `client.go`, `write_engine.go`, `internal/config/config.go`
- fields: `Client.sendMutex`, `Client.sendCh`, `Client.writeLoop`, `Client.writerPoolMode`, `Config.WriterPoolEnabled`
- code evidence: `client.go:506` (Client.sendMutex); `client.go:659` (Client.sendMutex); `client.go:75` (Client.sendCh); `client.go:256` (Client.sendCh); `client.go:2205` (Client.writeLoop); `client.go:638` (Client.writerPoolMode); `write_engine.go:48` (drainWriteQueue); `write_engine.go:108` (drainWriteQueue); `internal/config/config.go:263` (Config.WriterPoolEnabled)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §3.4 / §4.2 root_write_engine_mode / §4.4 D5 / §4.3; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B15 / §2; `docs/design/defaultization_evidence.md` §6 / §7
- tests referencing (41 files): `broadcast_batch_validation_bench_test.go`(1 matches), `client_design_test.go`(7 matches), `client_hotpath_opt_test.go`(6 matches), `client_send_test_helpers_test.go`(2 matches), `client_write_path_profile_test.go`(3 matches), `connect/async_send_hardening_test.go`(3 matches), `connect/async_send_phase2_test.go`(1 matches), `connect/async_send_test.go`(5 matches), `connect/benchmark_test.go`(1 matches), `connect/close_batch_test.go`(3 matches), `connect/coverage_test.go`(3 matches), `connect/design_lifecycle_test.go`(3 matches) … +29 more
- lockgraph nodes affected (3): `Client.rwMutex`:505, `Client.sendMutex`:506, `Server.writerPoolMu`:295
- lockgraph edges touching selected nodes: 10
- migration dependencies: root/connect 能力矩阵（广播批处理/公平性、全局字节预算、Space 复核、payload lease、异步关闭通知、指标语义）定稿。 | P2 统一写引擎接入后保持 WriterPoolEnabled 默认 false、SpaceBroadcastAsyncEnabled 默认 false、OutboxQueue 既有语义与差分/迁移方案。 | 迁移直接依赖 writeLoop/sendMutex/drainWriteQueue 的根包测试与性能门禁。
- rollback dependencies: 保留 root_write_engine_mode=legacy 默认路径与旧 per-conn writeLoop/OutboxQueue 代码。 | 保留 WriterPoolEnabled 独立 opt-in 回退，不隐式改默认。 | 删除前保留上一版本回退点与回退演练。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false

### P4-C08 — root opt-in writer_pool scheduler path (status: NOT_READY)

- phase/scope: P2 / root
- switch/default: `root_writer_pool_mode=keep_optin (writer_pool_enabled=false default)`
- files: `writer_pool.go`, `write_engine.go`, `client.go`, `server.go`, `internal/config/config.go`
- fields: `Config.WriterPoolEnabled`, `Client.writerPoolMode`, `Client.writerPoolSched`, `writerPoolScheduler`, `writerPoolShard`, `Server.writerPoolMu`
- code evidence: `writer_pool.go:121` (writerPoolScheduler); `writer_pool.go:97` (writerPoolShard); `writer_pool.go` (ensureWriterPool); `client.go:522` (Client.writerPoolSched); `client.go:2363` (Client.writerPoolSched); `server.go:295` (Server.writerPoolMu); `internal/config/config.go:263` (Config.WriterPoolEnabled)
- doc evidence: `docs/performance/design_reviews/pf03_pf11_refactor_proposal_2027-01-01.md` §3.4 / §4.2 root_writer_pool_mode / §4.4 D5 / §4.3; `docs/performance/design_reviews/p4_readiness_blockers_2027-01-01.md` B12 / B15 / §2; `docs/design/defaultization_evidence.md` §7 writer_pool_enabled
- tests referencing (29 files): `broadcast_batch_validation_bench_test.go`(3 matches), `coverage_root_extra_test.go`(4 matches), `coverage_wsx_extra2_test.go`(63 matches), `coverage_wsx_extra3_test.go`(11 matches), `coverage_wsx_extra_test.go`(6 matches), `l2_panic_unlock_test.go`(7 matches), `p0_server_stop_faultinject_test.go`(6 matches), `prometheus/metricsadmin/metricsadmin_test.go`(8 matches), `prometheus/writer_pool_metrics_test.go`(33 matches), `scripts/loadtest/coverage_extra_test.go`(27 matches), `scripts/loadtest/loadtest_test.go`(13 matches), `startup_profile_diagnostics_test.go`(9 matches) … +17 more
- lockgraph nodes affected (5): `Client.sendMutex`:506, `Server.writerPoolMu`:295, `writerPoolScheduler.activeMu`:132, `writerPoolScheduler.mu`:138, `writerPoolShard.mu`:98
- lockgraph edges touching selected nodes: 1
- migration dependencies: D5 已关闭：writer_pool 保留为独立 opt-in，不替换、不标记废弃；未来转正/废弃/替换须另评审。 | 保持 PF-08 快慢队列/优先级/老化/慢写驱逐与内部 legacyPolicy FIFO 回退语义测试。 | 若未来收敛到统一引擎，须提供能力矩阵差分、指标/预算/lease/关闭语义等价测试。
- rollback dependencies: 保持 writer_pool_enabled=false 默认与 loadtest -write-model perconn 回退。 | 保留内部 legacyPolicy 旧 FIFO 回退与 writer_pool 独立开关。 | 删除前保留上一版本回退点与回退演练。
- deletion prerequisites §4.3: §4.3-1=NOT_VERIFIED, §4.3-2=NOT_VERIFIED, §4.3-3=NOT_VERIFIED, §4.3-4=verified, §4.3-5=verified, §4.3-6=verified
- blockers: B12, B13, B14, B17, B18, B19
- rollback point required: `true` (code rollback point mandatory before any P4 action)
- deletion action: `NONE_READ_ONLY_MANIFEST`; code_deleted=false
