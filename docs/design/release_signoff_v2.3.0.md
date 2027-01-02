# v2.3.0 发布记录（2027-01-02）

> 版本：**v2.3.0（2027-01-02）**；发布依据：用户于 2027-01-02 明确指示“检查核对，无问题后进行提交，新版本发布”。本记录如实列明本地门禁结果与已知残余/豁免，**不伪造外部生产环境验证、外部独立评审或 P4 阻断解除**。发布标签推送后由 `.github/workflows/release.yml` 触发远端 Release Gate，结果以远端 runner 实际记录为准。

## 1. 发布范围

`v2.3.0` 包含 `v2.2.1` 之后的全部 `Unreleased` 变更（已定稿为 `CHANGELOG.md` `## [v2.3.0] - 2027-01-02`）：

- **2026-12-31 性能架构整改/评审修复**：PRF-1/2/3/4a/4b/5/6a/6b 低风险子集与后续修复（启动性能形态诊断 `startup_profile.go`、周期性能门禁 `performance-periodic.yml`、benchstat geomean 逐包校验、广播观测/批处理、`Map.Range` 默认内部有界缓冲复用等）；第二批/第三批性能整改（分布式延迟直方图、缩容/热路径优化、广播 v1/v2 分流等）；独立评审 findings 处置与 L4/L6 行为测试/锁图/证据边界补强。
- **2027-01-01 架构实现与默认化（用户授权）**：PF-01/02/03/04/05/07/08/09/10/11/12 本轮子项，包括 PF-02 完整 Option C（独立 `heartbeatCompatMu` / compat 不可变 COW 快照 / `heartbeatPublished` 成对发布）、PF-03/11 connect opt-in 模式（`single_writer`/`WritePool`/`TimerScheduler`/RCU 16 分片客户端集合/有界 outbox、`AuthGateMode`/`WriteBatchMode=single_frame`/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor`）、根包 `write_engine.go` P2、Round6 A1–A7 架构收敛、PRF-6c 模板 §4.6；默认化：`heartbeat_scan_mode=index`、`shared_payload_single_charge=true`、`server_clients_shards=16`/`ws.NewMap` 16 分片、`on_connect_combined_quota=true`、`client_error_report_mode=sync`（均保留显式回退）。
- **消息路由 API**：`BinaryRouter.Handle`（`Use` 同语义别名）、`BinaryRouter.Merge`、`TextRouter`、`MessageRouter`（二进制按消息类型、文本按 `EventMessage.event_name` 路由，不引入 URL path 消息路由）。
- **Kratos 设计规范对齐**：根包 `Server.StartHandlerOnly`（不绑定监听的 handler-only 生命周期；`Addr()` 为空、`Endpoint()` 返回状态错误）；`isTLSConfigured` 纳入自定义 TLS；`adapters/kratos` `MountedServer`/`StandaloneServer` 与 `Handler` 明确 WS 升级意图 Hijacker 预检查；`example/kratos-separate` 改为 `kratos.App` + `StandaloneServer`；新增 `example/kratos-http` 混合挂载示例；示例配置同步当前默认。
- **P0/P4 本地证据与治理工具**：P0 状态机/差分/故障注入/线格式测试矩阵与 `connect/p0_*_test.go`；P0 基线/门禁脚本、10 轮短 hold/full-window 本地摘要与慢矩阵 pool/perconn 16/16；P4 候选清单/外部证据/灰度证据模板与只读校验器、旧开关回退演练、P4 本轮测试/非测试文档拆分；lockgraph 刷新为 **119 节点 / 103 边 / 203 未解析**（重构 `Server.start` 后重新生成）。
- **文档/示例**：`docs/kratos_integration.md`、`docs/design/kratos_conformance_2027-01-01.md`、`README.md`、`docs/README.md`、`example/README.md` 等同步；修复旧文档/索引表述。

## 2. 默认值与兼容边界

- 默认翻转（带显式回退）：
  - `heartbeat_scan_mode` 默认 `index`（显式 `legacy`/`shadow` 回退）；
  - `shared_payload_single_charge` 默认 `true`（JSON 显式 `false` 或 Go `SharedPayloadLegacyBilling` 回退旧计费）；
  - `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片（JSON 0/显式 1、`NewShardedMap(0/1)`/零值 Map 回退单分片，Go 侧回退用 1）；
  - `on_connect_combined_quota` 默认 `true`（JSON false/`OnConnectCombinedQuotaLegacy` 回退）；
  - `client_error_report_mode` 默认 `sync`（显式 `async` 可选）。
- 仍保持关闭/opt-in：`writer_pool_enabled`、`space_broadcast_async_enabled`、`log_sample_enabled`、`callback_control_enabled`、`stop_notify_mode=async`、connect `SendQueue`/新 opt-in 模式默认 legacy/同步、FramePool 默认自动接入/默认 `DecodeFrameView`、默认 Prometheus 扩展导出、`RequireTLS`/TLS 热更新。
- 默认协议 `protocol_version="auto"`（优先 v2，显式 `v1` 回退）、畸形帧 `malformed_frame_policy="strict"`、`space_manager_mode="manager"`、未认证控制帧默认 reject（1045）。
- P4 旧路径删除/默认切换未执行（按提案 §4.3 判据与阻断项保持）；范围外四项（AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）按业务/网关边界关闭口径保持。

## 3. 已知残余与豁免（发布授权）

以下项在本轮未完成或需外部执行，按用户 2027-01-02 发布授权随 v2.3.0 发布并如实记录（不构成外部签核或 P4 解除）：

- **P4 阻断（仍 BLOCKED 6：B12–B14、B17–B19）**：真实灰度窗口（≥2 发布窗口且 ≥14 天）未执行；外部验证（独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow）`NOT EXECUTED`；外部独立评审/正式签核缺失；完整 P0 基线（≥10 轮全窗口、30min 无单调增长窗、完整 TLS/非 TLS 组合、50k pool4、T-06 扩展慢矩阵等）未闭环；最终 P4 删除判据/四角色确认未完成；旧路径未删除、默认未切换。
- **外部生产项**：生产长期 shadow、部署侧 mTLS/SNI 长稳观测、独立 driver/目标硬件复测与对外 SLA、正式独立评审签字、生产灰度/部署未执行。
- **本地验证边界**：仓库内本地 loopback、单机短 hold/full-window 摘要、本地示例联调不能替代外部环境验证/签核；P0/P4 本地证据仅用于测试级/治理记录，不解除上述阻断。
- **测试矩阵剩余缺口**：矩阵 §6 的无界/任意 goroutine 调度模型检查、全部 payload×偏移/TLS record 长度/超时重试组合、真实 pcap/真实网络丢包乱序重传矩阵等仍为测试类待办（见 `docs/performance/design_reviews/p4_round_test_tasks_2027-01-01.md`）。
- **远端 Release Gate**：标签推送后在 GitHub Actions 运行（`lockgraph`/`coverage`/`leak`/`vulncheck`/`release-gate`）；若远端结果与本地不同，以远端结果为准。

## 3.1 发布门禁首轮失败与修复（2027-01-02）

首轮标签 Release Gate 失败（`release-gate` job 的 `Full ws_faultinject race regression`；同时 CI `bench-smoke-pr` 失败）：

- `bench-smoke-pr`：`BenchmarkClientConnectSendData` allocs/op 由基线 4 回退到 5；根因为 legacy 同步写路径经 `lockWritePath` 返回释放闭包引入额外分配。已恢复 legacy 路径直接 `sendMutex` 加锁/defer 解锁，仅 unified writer opt-in 使用 `beginEngineWrite`，并将 `getConn` 快照移到写归属之前以消除锁图静态环；本地 5/5 次基准 4 allocs/op。lockgraph 基线随 `connect/client.go` 写路径调整刷新为 119 节点 / 103 边 / 203 未解析（中间 200/104 为修复过程记录）。
- `release-gate` faultinject：`TestP0ServerStopFaultRealServerMultiClientFDAndGoroutines` 捕获跨用例 async `stopNotifier` worker 泄漏；泄漏源为 `TestStopNotifyAsyncResourcePanicAndCallbackErrorJoin` 只关闭客户端未 Stop Server，以及 `TestSpaceManagerAsyncBroadcastAndClose` 在 Stop 未完成时未排空 notifier。已增加测试清理（`newStopNotifyAsyncServer` cleanup + 显式 `shutdownStopNotifier`）；本地按 CI shuffle seed `1798857265200419236` 与 3 次随机 shuffle 的 root faultinject race 均通过。

此外，`TestP2WritePathLegacyPoolEquivalence/pool/success_owned_budget_lease` 在 race stress 下因 `released` 回调先于预算归零即断言而偶发失败，已改为有界等待预算收敛（仍保留泄漏断言）。P0 扩展测试使 connect 包 `-count=3` 压力耗时超过原 15m：CI `test-race`（5m→15m，job 35m）、race stress（10m→15m）、`faultinject-stress`（15m→25m，job 45m）与 Release Gate（full race 10m→15m、stress 15m→25m，job 60m）已调整超时，并让全量 race/关键包 stress 使用 `-p 1` 串行包执行以降低资源竞争导致的时序假失败，不降低断言。

修复提交仍是 v2.3.0（标签在修复后重新指向发布提交）；远端 Release Gate 以修复后的标签运行结果为准。

### 3.2 发布门禁二轮失败与修复（2027-01-02）

三轮标签 Release Gate/CI 仍发现两处测试时序问题（非生产代码缺陷），修复后标签再次指向修复提交：

- **Release Gate `Full ws_faultinject race regression`**：`TestP0ServerStopFaultRealServerMultiClientFDAndGoroutines` 的 `goleak` 失败，泄漏 goroutine 为关闭 worker 阻塞在 `Client.waitCloseDone`；定位到 `TestCov100RemainingRootEdges` 的 `closeClients` 取消分支中 `prog2`（client id 308）状态已置 `CLOSEING` 且 `closeDone` 未关闭，ctx 取消使 `closeClients` 提前返回后 worker 仍等待至超时。修复为由测试关闭 `prog2.closeDone` 并显式等待 `srvCancel.closeTracker.wait` 收敛；按失败日志 shuffle seed `1798865781802948034` 本地复现由失败转为通过（`go test -tags ws_faultinject -race -count=1 -shuffle=1798865781802948034 .`）。
- **CI `faultinject-stress`**：`TestShardedPoolRoutingAndTaskMethods` 断言 `IsTaskContext(escapedCtx)` 为 false 偶发失败；回调在返回前发送结果，主协程可能在 `guard.run` 的 `defer active.Store(false)` 执行前断言。修复为先等待该分片任务槽位归还（`waitState` 至 `Active()==0`）再断言；`go test -tags ws_faultinject -race -count=20 -run '^TestShardedPoolRoutingAndTaskMethods$' ./internal/pkg/pool` 通过。
- **Release Gate `coverage`（逐包 100%）**：`internal/logsample` 偶发 98.30%（`allowSlow` 重检已有键分支覆盖率依赖并发调度，低并行度下未命中）；新增 `TestAllowSlowRecheckExistingKey` 确定性覆盖该竞争路径，`GOMAXPROCS=1/2/4` 多次覆盖运行均为 100.0%。
- **CI `faultinject`（connect）**：`TestP0CallbackReentryOnAsyncSendError/.../legacy_async` 在 `gate.Close()` 偶发 `close tcp ... use of closed network connection`；根因为 `asyncWriteGateConn.Close` 先关闭 `closed` 通道唤醒写失败回调、回调内 `Client.Close` 先关闭底层连接，测试线程再调用 `Conn.Close()` 返回 `ErrClosed`。改为 `closeOnce` 内统一关闭底层连接并缓存结果，保证重复/并发 `Close` 幂等返回同一结果。
- **Nightly 时间门禁与 Bench baseline（基础设施/跨 CPU 噪声，未改生产代码）**：同轮 Nightly `BenchmarkClientConnectSendData` sec/op 较固定基线 +33.18%（allocs/op 仍为 4）；本地对比 HEAD 与 `v2.2.1` 同机 `N100` 多次采样为约 5.2µs 对 5.5µs（HEAD 更快），判定为跨 runner CPU/调度噪声或基线陈旧；`Bench baseline` job 失败为推送 `ci-bench-baseline` 非快进（该分支指向旧历史），属工作流基础设施问题，未在本次发布中改动门禁阈值或伪造基线。

## 4. 本地门禁执行记录（2027-01-02）

以下为发布前在本机执行的本地门禁（工作树/提交 `v2.3.0` 前检查）：

- `gofmt -l .`：无输出；
- `git diff --check`：通过；
- `go mod verify`：`all modules verified`；
- `go vet ./...`：通过；
- `go list -deps .`：无 gin/Kratos 依赖；
- `go run scripts/releasecheck/main.go`：`releasecheck: OK`；
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`：`lockgraph: OK (119 nodes, 103 edges, 200 unresolved; baseline 200, +0/-0)`；
- `python3 .github/scripts/p0_matrix_check.py`：`P0-MATRIX-CHECK OK`；
- `go test -count=1 ./...`：通过；
- 逐包 100% 覆盖率、全量 `-race -shuffle=on`、全量 `-tags ws_faultinject -race -shuffle=on`：见下方追加结果（由发布前命令实际执行）；
- 示例（离线）：`example/kratos-separate`、`example/kratos-http` `go build -mod=readonly ./...`、`go vet ./...`、`go test -count=1 ./...` 通过；
- 本地示例联调：`example/kratos-http` `/health` 200、无 token `/ws` 401、带 `X-Demo-Token` 握手 101、`/ws/` 301；`example/kratos-separate` `/health` 200、`/api/v1/info` 200、独立 WS 端口握手 101；SIGTERM 正常退出；
- Kratos 规范对齐实现/验证详情见 [`kratos_conformance_2027-01-01.md`](kratos_conformance_2027-01-01.md)。

### 4.1 追加门禁结果

- 逐包覆盖率（按 `.github/workflows/release.yml` coverage job 同口径顺序执行，逐包 `go test -count=1 -timeout=5m -coverprofile=...`）：**全部有语句包 100%**（`ALL_PACKAGES_COVERAGE_100`）；
- 全量 `go test -race -count=1 -timeout=10m -shuffle=on ./...`：通过（`race_rc=0`）；
- 全量 `go test -tags ws_faultinject -race -count=1 -timeout=12m -shuffle=on ./...`：通过（`fault_rc=0`）；
- `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...`：退出 0（`Your code is affected by 0 vulnerabilities`；另有 1 个被 import 但当前代码不可达的 vulnerability，属于上游依赖 advisories，未改 `go.mod`/`go.sum`）；
- 说明：release workflow 的 `release-gate` 还包含 `-tags ws_faultinject -race -count=3` 关键并发包压力与远端 `lockgraph`/`coverage`/`leak`/`vulncheck` job，本地未单独复跑该 count=3 压力步骤，以标签推送后的远端 Release Gate 结果为准；本地未运行 `release.yml` 远端 runner。

## 5. 关联

- [`CHANGELOG.md`](../../CHANGELOG.md)（`## [v2.3.0] - 2027-01-02`）
- [`README.md`](../../README.md)、[`docs/README.md`](../README.md)
- [`kratos_conformance_2027-01-01.md`](kratos_conformance_2027-01-01.md)
- [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md)（历史部署验证记录）
- [`p4_readiness_blockers_2027-01-01.md`](../performance/design_reviews/p4_readiness_blockers_2027-01-01.md)
- [`p0_reproducible_baseline_2027-01-01.md`](../performance/design_reviews/p0_reproducible_baseline_2027-01-01.md)
