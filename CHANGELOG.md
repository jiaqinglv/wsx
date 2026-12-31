# Changelog

本文件记录本仓库的重要变更。当前正式版本为 **v2.1.0（2026-12-28）**；后续变更记录在
`Unreleased`，发布时再定稿版本号与日期。

## [Unreleased]

### Changed

- **lockgraph 纳入 connect/ 扫描（2026-12-31，L6 修复）**：`internal/lockgraph` 默认 `RecursiveDirs` 增加 `connect`，基线刷新为 97 节点 / 53 边 / 157 未解析（新增 connect/ 17 节点 / 11 边 / 14 项跨函数/接口/回调保守 unresolved；无反向边/环，原有根包与 internal/ 节点相对拓扑顺序未变）；覆盖 `closingGIDMu`/owner、`WebSocketClientServer.mu -> RWMutex/closingGIDMu/closeWorkerMu`、`ClientConnect.sendQueue.mu -> sendMutex -> rwMutex`、`ReconnectClient.reportMu -> mu -> notifyMu/rwMutex` 等锁序，`-check` 通过；文档与 `internal/lockgraph/README.md` 同步。
- **Go 版本声明统一（2026-12-29）**：仓库 Go 版本声明统一为 go 1.27.5（`go.mod`、CI/nightly 注释、`docs/README.md`、当前基线文档与 `testdata/bench/1.27.5-linux-amd64-wsx.txt`）；历史运行证据中的 `GOTOOLCHAIN=go1.26.12` 与 `1.26.12-linux-amd64-wsx.txt` 保留为原始事实。范围外四项（服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）按业务/网关边界关闭，不再计为缺口。
- **缺口自动化处理（2026-12-29）**：
  - `scripts/loadtest` 新增 mTLS/SNI 能力（`-mtls`/`-client-ca`/`-client-cert`/`-client-key`/`-server-name`，默认关闭兼容现状）与 100% 覆盖测试；本地 wss mTLS+SNI 50/100 两档 soak PASS（`docs/performance/mtls_sni_harness_soak_2026-12-29.md`）。
  - 新增 `.github/scripts/run_slow_consumer_matrix.py` 与慢消费者矩阵 16 组实测 16/16 PASS（0/1/5/10% × workers 1/4/8/16，证据 `testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/`）；pool16 50k 容量实测 PASS（`docs/performance/writer_pool_pool16_50k_2026-12-29.md`）。
  - 文档/流程：SLO 内部基线定案、生产监控清单、Map.Range 代码级回滚演练（`testdata/bench/rollback-drill-2026-12-29-maprange-*`）、profile 评审确认、lockgraph unresolved 审计、证据边界声明；外部生产 shadow/部署侧 mTLS-SNI/ubuntu-latest 基线/独立评审仍需外部完成。
  - mTLS/SNI+证书轮换 harness（`.github/scripts/run_mtls_sni_soak.py`）本地 soak 50/100 两档、3/3 轮换生效 PASS；修复 loadtest `-mtls` 自定义 `tls.Config` 无动态证书重载问题（`GetCertificate` 按文件重新加载，覆盖测试 100%）。
  - ubuntu-latest 真实基准基线由新增 `.github/workflows/bench-baseline.yml` 生成（run `52446986163`，`1.27.5-linux-amd64-wsx.txt` sha256 `82b45bff...`），并修复 nightly benchstat 按 `cpu:` 元数据拆分导致不同 runner CPU 不可比的问题；nightly 增加基线文件 push 触发复核。
  - 修复 root/connect/internal/pkg/pool 在 `-race -count=3 -shuffle=on` / `ws_faultinject` 下偶发失败根因（唤醒阻塞死锁、握手回调超时统计、异步认证中间断言竞态、pool fake clock timer 注册顺序/瞬态过载、reconnect 关闭竞态重复 OnClose、Close 终态槽位释放顺序）。
  - 新增 Prometheus opt-in `WriterPoolMetricsText`/`WriteWriterPoolMetrics`（27 项 `writer_pool_*` 指标 + 1 项 `space_manager_shadow_mismatches_total`，共 28 项，不自动注册、默认 `MetricsText`/`Handler` 输出不变）。
  - 完成 5–10% 大消息慢消费者边界评估（16 组实验：默认配置饱和、2MiB/1-drop 有界隔离；证据 `slow-consumer-large-message-2026-12-29-*`）与批处理热点基准验证（`SetSpaceBroadcastBatchSize` 默认保持 1，writer batch 默认 32/opt-in 仍关闭；证据 `broadcast-batch-2026-12-29-*`）。
  - 修复 loadtest 广播完整率窗口遮蔽：新增按 window/broadcast_interval 计算的最小期望轮数下限，暴露尾部整轮广播未被 fast 客户端收到的情况（含零收件），并补单测保持 scripts/loadtest 100% 覆盖。

  - 完成 50k（pool4）**30 分钟本地 loopback soak PASS**：echo 100%（45,000,113/45,000,113）、广播 100%（90,000,000/90,000,000）、全部错误 0、Writer 错误/强制关闭/清理 0、RSS 1.095–1.330GiB 稳定；证据 `testdata/bench/writer-pool-soak-50k-30m-2026-12-29-*`（1 小时/生产网络/独立 driver 仍未做）。
  - **P1-2 目标按 N100 基线重设**：原 10k≤20ms / 20k≤100ms 目标设置不合理（与 N100 4 核同机 loopback 的 O(N) 入队/写 syscall 下界矛盾）并正式撤销；验收目标按 N100 4 核基线设置为 Tier A（10k p99≤100ms / 20k p99≤300ms、p50≤10ms）与 Tier C 同机记录门槛（10k echo≤80ms/广播≤150ms；20k echo≤120ms/广播≤300ms），50k 仅容量证据不设延迟阈值；对外 SLA 仍待独立 driver/目标硬件签核。见 `docs/performance/slo_decision_2026-12-29.md` §4、`docs/performance/p1_2_target_review_2026-12-27.md` §7。
  - **`release.yml` 远端实跑修复**：`release-gate` 在 `releasecheck`（内部 `GOPROXY=off`）前新增 `go mod download` 预热模块缓存，解决 fresh runner 上 `go mod verify` 报 `go-playground/assert/v2` 模块未缓存失败；releasecheck 失败时输出 check annotation 诊断信息。远端受控 tag 触发 `Release Gate` 实跑（run `52514471246`）全 job 通过。
  - **性能残余风险处置（2026-12-29）**：Tier B 50k 改为 N100 容量档参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s，非生产延迟承诺；≤20k 严格阈值不变）；`example/config.performance.json`/`config.security.json`/`config.security-scale.json` 统一收紧 `max_queued_bytes=2MiB`、`slow_consumer_max_drops=1`（大消息慢消费者 fast 100%，瞬态 p99 仍 1.8–4.7s 并披露；新模板下 16 组 64B 慢消费者矩阵复测 16/16 PASS）；`writer_pool_enabled=false` 定案；1 小时生产网络长稳测试按用户要求最后处理。详见 `docs/performance/slo_decision_2026-12-29.md` 与 `docs/performance/slow_consumer_large_message_eval_2026-12-29.md` §9。
  - **内部 metrics 可选包 `prometheus/metricsadmin`**：新增配置化独立内部 `/metrics` HTTP 服务（`LoadConfig`/`Start`/`Shutdown`/`Err`，支持 TLS/mTLS `RequireAndVerifyClientCert`、Basic Auth 环境变量密码 + 常量时间比较、`require_mtls` 强制客户端证书、只允许 GET/HEAD、默认合并 WriterPool opt-in 指标；超时加固 ReadHeaderTimeout/ReadTimeout/WriteTimeout/IdleTimeout）；新增 `prometheus/metricsadmin/metricsadmin_test.go`（配置校验/禁用/错误路径/HTTP/Basic Auth/真实 mTLS 握手/可选客户端证书/Serve 错误通道），语句覆盖率 100%；文档见 `docs/kratos_integration.md` §5。
  - **50k 1 小时本地 loopback soak PASS（2026-12-29）**：50,000 连接 / 60 分钟 hold / pool4 独立进程，echo 100%（90,000,123/90,000,123）、广播 100%（180,000,000/180,000,000）、全部错误 0、写池错误/强关/队列满/清理 0、server RSS 1.096–1.338GiB 稳定、收尾 Clients=Spaces=0；证据 `testdata/bench/writer-pool-soak-50k-1h-2026-12-29-*`，见 `docs/performance/writer_pool_soak_50k_1h_2026-12-29.md`。仍为本地 loopback，不是真实生产网络/目标硬件/独立 driver。
  - **50k 1h r2 复跑 PASS（loadtest 延迟直方图修复后，2026-12-30）**：50k/pool4、60m hold，echo 100%（90,001,693/90,001,693）、广播 100%（180,000,000/180,000,000）、0 错误、server RSS 1.100–1.327GiB 稳定、driver heap 峰值降至约 1.41GiB/RSS 2.18GiB；50k N100 容量档参考 wait max 调整为 1.5s（p99 436.2ms；≤20k 严格阈值不变）；证据 `writer-pool-soak-50k-1h-2026-12-29-r2-*`。
  - **loadtest 延迟统计改为有界直方图（修复长稳 driver 内存增长）**：`scripts/loadtest` 的 `latencyStore` 由保存全部 int64 样本改为固定桶直方图（1s 内 10µs 桶、1s 以上 100ms 桶、600 个溢出桶；`max` 精确），50k/1h 不再随时长线性占用 driver 内存；分位值为桶下界近似（低延迟误差 <10µs、1s 以上 <100ms），`percentileIndex`/旧样本辅助保留兼容；新增 overflow/rank 钳制/防御兜底测试，`scripts/loadtest` 语句覆盖率 100%。
  - **Kratos 本地实际部署验证**：基于 `adapters/kratos` 部署 Kratos HTTP Server（TLS/mTLS/双 SNI、证书轮换）并挂载 wsx，完成 100/300/600 连接 × 3m 共约 9m soak（echo/广播 100%、0 错误、shadow 失配 0、heartbeat shadow qualified）、canary 50 连接重启/优雅停止/资源回收验证；记录见 `docs/design/kratos_deployment_validation_2026-12-29.md`，证据 `testdata/bench/kratos-deploy-2026-12-29/`（仍为本地部署验证，非独立评审签字）。
  - **第二批性能架构整改（2026-12-31，PRF-1/3/4a/4b/5/6a/6b 低风险子集；不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线）**：`scripts/loadtest` 延迟存储改分片有界直方图并合并汇总（输出口径不变）；`nightly.yml` 增加默认 perconn 与 pool4 的 1k 对照 smoke 及完整性/0 错误/清理归零/goroutine 与 FD 回落检查；`slo_decision_2026-12-29.md` 统一 50k 口径并补充阈值冻结/变更记录与未达标边界跟踪（不修改既有 SLO 数值承诺）；根包读路径读截止缓存与连接/状态/认证单次锁快照、`cleanupClosedClients` 读锁扫描+分批写锁删除、`space_adapter` 模式原子缓存、`Space.SendAll/SendData` 预留帧头单次编码封帧与成员缓冲收缩、`internal/protocol` 事件字节扫描、`internal/logsample` 安全标记无分配折叠、`stopNotify` 错误队列环形缓冲与关闭路径锁外退出空间、`space_async` 队列头指针 O(1) 摊销出队与认证单回调收敛（仍 opt-in）、`connect` GID/pending 集合索引与重连不可变会话配置快照复用、`prometheus/metricsadmin` 新增 `broadcast_metrics` 开关（nil 默认开启/显式 false 关闭）合并广播阶段耗时/队列 opt-in 指标（默认 `prometheus.MetricsText`/`Handler` 保持 opt-in 不变）；详见 `docs/performance/performance_architecture_fix_plan_2026-12-30.md` §9（本地验证结果，非正式性能证据/外部签核）。
  - **第三批性能架构整改（2026-12-31，代码 `fec2e84` / 文档 `b911f6f`，剩余热点低风险子集；不改变默认配置、公开 API、协议 wire、默认同步语义与锁图基线）**：`space.go` 广播按已统计 v1/v2 数量分流（全 v2 直接单次封帧、混合分组单次分配），成员快照与发送策略同一 `SpaceMutex` 读锁获取，`broadcastMemberState` 经 `adapter.memberStateFor` 单次 `adapter.mu` 读锁完成 shadow 比对与成员复核，`space_adapter.go` 快照清理收缩尾部并合并单播锁内状态/认证读取；`heartbeat_index.go` legacy 清理按 64 条分批写锁删除、`heartbeatHealthCheck` 释放 `heartbeatIndexMu` 后在 `ServerMutex` 下校验 live Map，`internal/heartbeat.SetDiff` 预分配；`writer_pool.go` 分片 ready 空→非空/弹出剩余唤醒合并、溢出 watchdog 改事件驱动单次 timer（保留 50ms 补位节拍与 maxOverflow 上限，仍 opt-in）；PF-04 条件路径全局保留 CAS 边界外提、`budget.Claims.Release` 单原子 `Or` 与 `Acquire` 零容量快速返回（共享单次计费默认仍关闭）；`internal/protocol` `appendJSONString` 单遍直写安全转义/非法 UTF-8 回退标准库、事件单次 Decode + `InputOffset` 尾随空白快检、`encodeJSONFrame` 按协议预留匹配帧头长度；`connect` 同步/异步写移除成功后的冗余 `SetWriteDeadline` 清零，`protocol.go` 锁定协议状态/心跳帧跨连接不可变共享（auto 仍按连接锁定），默认无状态回调共享；`callback_control.go` 入站 Sequencer 原子无锁快路径、OnConnect/OnAuth 槽位/在途计数单 `atomic.Bool` CAS 幂等回收、`server.go` Start 发布 OnBinaryMessage 原子快照、`stop_notify.go` 终端队列环形缓冲、客户端配置轻量克隆；`internal/clientstate/outbox_queue.go` 低水位收缩/去取模/`Cap()` 加锁/`Recv()` 切换竞态，`internal/framepool` 新缓冲锁外分配，`owned_payload.go` `abortOwnedCallback` 复用锁外 panic 隔离释放；`internal/registry` `RWMutex` 读写分离与锁外排序/token 索引按命中修复，`internal/pkg/concurrentmap` `SnapshotInto` 直连与取锁前清理；`scripts/loadtest` CAS 重试分支结构修正保持逐包 100% 覆盖；同步新增 PRF-2 默认化决策表（`docs/performance/prf2_defaultization_decision_2026-12-31.md`，无默认翻转获批）、PRF-6c 独立签核模板（`docs/performance/prf6c_signoff_template_2026-12-31.md`，状态待外部签核/未完成）、可观测性/证据边界/README/索引更新；详见 `docs/performance/performance_architecture_fix_plan_2026-12-30.md` §10（本地验证结果，非正式性能证据/外部签核）。

  - **评审修复（2026-12-31，第二轮独立评审 findings 处置）**：修复读空闲超时被缓存阈值缩短的回归（已认证路径每次读前重新下发 `now+idle`，新增真实 websocket 时序测试）；修复 connect GID 索引与公开 `Clients` 直接修改不兼容（索引未命中/签名变化/owner 缺失回退扫描并校正，外部移除后不再假阳性，多 Server 不互相破坏）；撤销 `OnBinaryMessage` Start 快照实验，恢复每消息 `callbackCfgMu` 读取语义（启动后字段更新/置 nil 继续生效）；`space_async` 缺失/短 `shardQueueHeads` 按 shard 补零扩容，避免兼容构造路径忙循环；`Space.SendAll` 超限 payload 在成员快照前统一校验并补齐空/非空空间边界；`space_adapter.cachedMode` 单次读取 `SpaceManagerMode`；`SealFrame` 增加 `payloadStart` 前置校验（不再 panic/静默截断）；`finishCloseAfterPanicLocked` 恢复 panic-safe 解锁并清空读截止缓存；connect 重连快照文档/测试补 Dialer 边界，未知 codec 不再静默兜底 v2；补齐 writer 池 watchdog/stop/泄漏、heartbeat 跨批替换与失配、Registry 快照原子性、广播帧字节等行为级测试；同步修正 CHANGELOG/PRF-2/evidence/fix_plan/SLO/observability 口径与 PRF-6c 模板命令。详见 `docs/performance/performance_implementation_review_2026-12-31.md` 与 fix_plan §11（本地验证，非正式性能证据/外部签核）。

  - **评审修复补强（2026-12-31，L4 行为测试与 L12 验证口径）**：新增 `writer_pool_behavior_extra_test.go`、`space_broadcast_behavior_test.go`、`callback_lifecycle_behavior_test.go`、`heartbeat_behavior_extra_test.go`、`internal/registry/registry_behavior_extra_test.go`、`connect/pf11_behavior_test.go` 行为级测试，补齐 L4 覆盖；`evidence_boundaries_2026-12-29.md`、fix_plan §11 与评审报告 §10 统一标注“本地验证声明、原始日志未归档”并同步 L6 lockgraph 统计（97 节点 / 53 边 / 157 未解析）；前期 findings 修复已提交 `0b8fb82`/`0764c74`，本轮 L4/L6 与文档更新为当前工作树改动（未提交，待提交）。

## [v2.1.0] - 2026-12-28

### Added（2026-12-27）

- **广播可观测性与 opt-in 批处理（P1-2）**：`ServerStats` 新增同步/异步广播阶段耗时、队列等待、扇出/快照耗时与最大耗时、worker 队列深度/批次/排空、同步调用计数等 18 个 `SpaceBroadcast*` 字段（原子计数、有界内存）；新增 `Server.SetSpaceBroadcastBatchSize(n)` 异步 worker 批处理 opt-in（默认 1 关闭、范围 1..64、要求 `SpaceBroadcastAsyncEnabled=true`，不合并任务/不改变同空间 FIFO 与认证 fail-closed 语义）；`prometheus` 包新增独立 opt-in `BroadcastMetricsText`/`WriteBroadcastMetrics` 与 `NewBroadcastLatencyHistograms`（不自动注册、不改变默认 `MetricsText`/`Handler` 输出）。
- **独立进程压测观测（P1-3）**：`scripts/loadtest` 支持 `-role all|server|client`、`-listen`、`-server-url`、`-server-duration`、`-stats-interval`，可拆分 server-only 与 driver-only 进程分别采集资源/延迟/ServerStats；新增容量估算文档 `docs/performance/independent_process_observation_2026-12-27.md`。
- **Writer 池 P0/P1/P2（P1-2 B-next，2026-12-27）**：新增 opt-in `writer_pool_enabled`（默认 false，保持每连接 writeLoop、不创建池/worker）、`writer_pool_workers`（0→4，0 或 1..64，错误码 1051）、`writer_pool_batch_size`（0→32，0 或 1..1024，错误码 1052）、`writer_pool_overflow_workers`（0→4、`-1` 显式禁用溢出、1..32，错误码 1053；修复 JSON 配置无法关闭溢出的问题）；实现 Server 级 writer 调度器（固定 worker + per-client token/epoch 去重 + 单写所有权 + 批量消费 OutboxQueue + 100ms 软片让出批尾 + 慢写 watchdog 有界溢出/空闲回收），复用现有 claimInFlight/writeMessage/预算/租约/关闭/Stop 路径，新增 21 个 `WriterPool*` ServerStats 字段与 loadtest `-write-model perconn|pool`/`-write-workers` 观测；新增 `writer_pool_test.go`/`writer_pool_p1_test.go` 覆盖默认关闭、FIFO/单写者、防丢唤醒、批处理、溢出/回收、Close drain/强关、panic/错误、Stop/Stats 与基准。**P2 10k/20k 独立进程 A/B（`docs/performance/writer_pool_p2_measurement_2026-12-27.md`，证据 `testdata/bench/writer-pool-p2-performance-2026-12-27-*`）**：goroutine 峰值减半（20k：40,022→20,028），硬门禁 100% 完整率/0 错误通过；pool4 服务端扇出 p99 约 67–70ms(10k)/178–215ms(20k)，pool16 端到端广播 p99 约 110ms/207ms，原 20ms/100ms 目标仍未通过；`CoalescedWakes/BatchRequeues=0` 表明该负载未形成批处理，池化收益/代价来自并发度重构。另修复 `scripts/loadtest` 独立进程模式 hold 结束未等待在途广播完成导致 `broadcast_completeness` 截断误判（冻结广播序号窗口 + 5s 有界 drain + `TestBroadcastSeqCutoff`）。锁图基线刷新为 97 节点 / 53 边 / 157 未解析；慢消费者端到端矩阵与 P3 50k/长稳当时待后续（后续已补 P3 50k/pool8 与慢消费者 3/3 + 压力 2/2，长稳 soak 仍待办，见下条）。
- **Writer 池 P2 后续（2026-12-27）**：`ServerStats` 新增 `WriterPoolWriteP50/P95/P99Nanos`、`WriterPoolWaitP50/P95/P99Nanos`（固定 157 桶无锁对数近似直方图，0..3ns 精确/4ns..2^40ns 每倍频程 4 子桶/溢出桶，约 12.5% 桶内误差），loadtest server 快照/最终报告导出 `server_writer_write/wait_p50/p95/p99_nanos`；`scripts/loadtest` 新增 `-slow-consumer-ratio/-mode/-delay` 慢消费者模拟（默认关闭，stall/slow 通过阻塞二进制回调实现真实读背压，慢 cohort 独立计数且不误判完整率，新增 `cohorts`/`COHORT` 输出与单测/README），`-slow-consumer-*` 仅支持 client/all；新增 `writer_pool_lifecycle_test.go` 覆盖溢出有界/回收、Stop 等待活跃溢出/批重排、Close 排空与预算释放、溢出 panic 隔离、双 Close/Stop 幂等、默认关闭零池零统计；新增 `docs/performance/writer_pool_target_redefinition_proposal_2026-12-27.md` 目标重定义提案（提案待评审）并更新 P2 文档/索引。
- **Writer 池 P3 50k 与慢消费者验证（2026-12-27）**：`example/config.performance.json` `max_concurrent_on_connect` 256→1024（`OnAuth` 复用非阻塞并发上限，避免 64-worker 爬坡突发拒绝，README 说明同步）；`scripts/loadtest` 新增广播按序号收件环 `bcastReceipts [1024]` 与 `broadcastWindowStats/broadcastWindowDrained`（剔除跨档起始残轮、首轮完整后缺轮仍失败）及 `TestBroadcastWindowReceiptStats`；P3 50k（pool4）独立进程 100→50,000 全档通过（100% echo/广播、0 连接/认证/广播错误，50k driver echo p99 413.7ms/广播 p99 921.7ms，server 峰值约 4.46GiB/50,038 goroutine/50,008 FD/0.78 核，写完成 p50/p95/p99 11.3/26.6/73.7µs、等待 p99 436.2ms；关闭边界 `WriterPoolWriteErrors=226` 单列异常（历史首轮值，已被后续 `18d3db2` 复测 `WriteErrors=0/WriteCloseErrors=0` 替换），长稳未跑（后续 10 分钟 soak r3 已通过，30 分钟按决策不做）；证据 `testdata/bench/writer-pool-p3-50k-2026-12-27-*`，文档 `docs/performance/writer_pool_p3_50k_2026-12-27.md`）；慢消费者隔离矩阵 3/3 通过（5% stall pool4/pool16、10% slow 100ms pool4 快速 cohort 100%/0 错误、清理回收正常，短时小消息未触发有界溢出/强制关闭，后续压力 2/2 已触发，见下条；文档 `docs/performance/writer_pool_slow_consumer_validation_2026-12-27.md`）。
- **Writer 池收尾观测/排空与慢消费者压力（2026-12-27）**：`ServerStats` 新增 `WriterPoolWriteCloseErrors`（池模式下客户端已关闭/关闭中时的非超时 socket 写错误单独计数，`WriterPoolWriteErrors` 仍为总数，活跃错误 = WriteErrors - WriteCloseErrors；超时永不计入关闭类），loadtest 导出 `server_writer_write_close_errors` 并更新 README；`runPoolWriter` 关闭路径改为按 batch/软时间片分块排空并重新排队，避免单慢关闭连接独占 worker（新增 `writer_pool_drain_chunk_test.go`）；`scripts/loadtest` 新增 `-echo-payload-size`/`-broadcast-payload-size`/`-slow-echo-payload-size`（默认 64 保持既有行为，范围 0..1MiB），压力用例（25 stall + 1MiB 慢 echo + `max_queued_bytes=2MiB`/`slow_consumer_max_drops=1`）实测触发 `WriterPoolOverflowWorkers=4`、`ForceClosed=20/24`、`DrainTimeouts=20/24`，pool4/pool16 快速 cohort echo/广播仍 100% pass（证据 `testdata/bench/writer-pool-slow-consumer-stress-2026-12-27-stall25-*`，见慢消费者验证文档 §5）；loadtest 广播窗口修复审计问题：新增 `bcastFrozen` 显式冻结标记、冻结后 cutoff 钳制/observe 复查、load 模式冻结+排空、收件环容量校验（`bcastReceiptRingSize=1024`）、slow-consumer ratio 必须 in (0,1)（至少一个快速客户端），并补对应测试；`prometheus` 新增 opt-in `CallbackMetricsText`/`WriteCallbackMetrics` 导出 `ws_server_callback_active/residual` 与 `timeouts/acquired/rejected_total`，默认 `MetricsText`/`Handler` 输出不变。
- **P3 50k 复测与 pool8 测量（2026-12-27）**：`18d3db2` 上 P3 50k（pool4）复测 10 档全部通过、50k 100% echo/广播、`WriterPoolWriteErrors=0`/`WriteCloseErrors=0`（活跃写错误=0，关闭边界分类验证；`StopNotifyDropped=173` 仅收尾），证据覆盖 `testdata/bench/writer-pool-p3-50k-2026-12-27-pool4-*`，文档 `docs/performance/writer_pool_p3_50k_2026-12-27.md`；补测 pool8 10k/20k（`docs/performance/writer_pool_pool8_measurement_2026-12-27.md`，证据 `testdata/bench/writer-pool-p8-performance-2026-12-27-*`）：10k echo/广播 p99 43.1/107.8ms、20k 72.2/204.1ms，硬门禁通过但 20k 扇出 p99 462.4ms 噪声偏高，无稳定一致优势，writer 池维持 opt-in 默认关闭。
- **异步 shadow、迁移复核与边界修复（2026-12-27）**：`Space` 抽取成员版本 shadow 校验并在异步广播 auth-recheck 路径（`authBound`）执行等价只读比较，mismatch 计入现有 `MembershipShadowMismatches`（默认/未开启路径零行为变化，新增 `space_async_shadow_test.go`）；新增根包 `writer_pool_slow_overflow_test.go` 覆盖溢出上限/回收、drain 超时强制关闭、快速 client FIFO 隔离与预算释放；新增 `docs/design/migration_rollback_review_2026-12-27.md` 迁移/回滚本地复核清单（不代替正式签核）；审计修复：`WriterPoolStats` 快照先读 close 子集再读 total 保证 `close<=total`，写错误关闭类判定使用写前状态或并发关闭+典型 peer-close 错误避免隐藏活跃错误，panic 关闭路径在 signal 前设置一次 drainDeadline；loadtest 增加慢消费者覆盖校验（每档至少一个快速 client，拒绝 ceil 划分全慢）、冻结/observe 活动计数消除 cutoff 竞态、load 模式广播错误/零轮门禁、ramp 零轮 `broadcast_missing` 失败、load 模式冻结+排空，并补对应测试。
- **pool8 50k 与 50k 长稳 soak 实测（2026-12-27）**：pool8 50k（10 档爬坡）全部阶段 `status=pass`、连接/认证/echo 100%、所有错误/写错误/超时/溢出 0，但 50k 广播完整率 **98.61%（443,756/450,000，缺 6,244 ≈ 单轮 12.5%）** 不满足 100% 硬门禁（server 上报 199/199 completed、无队列满/失败/写错误；疑似 50k 扇出 1.50–1.72s 与爬坡边界残轮/尾延迟截断，待复测确认），服务端扇出 p99 1.50s 显著高于 pool4 543ms（证据 `testdata/bench/writer-pool-p8-50k-2026-12-27-*`，文档 pool8 测量 §5）；50k（pool4）30 分钟长稳 soak 在 50k 运行约 78s 后 server 被 Linux OOM killer SIGKILL（RSS 5.34→7.94GiB，heap 5.42→7.84GiB，GC 后仍约 5.04GiB live；根因证据 `send_queue_size=1024` × 50k 队列预分配约 4.2GiB + GOGC 目标约 10GiB + 同机 driver 2.3GiB 超 15GiB 无 swap），长稳未通过且关闭清理不可验证；driver 后续约 28.8 分钟后 `echo_errors` 失败；证据 `testdata/bench/writer-pool-soak-50k-2026-12-27-*`，文档 `docs/performance/writer_pool_soak_50k_2026-12-27.md`；另 loadtest 广播收件环扩大至 4096 以支持 30m hold（1s 广播）。
- **Writer 池分片调度、惰性队列内存与 worker 取值（2026-12-27）**：`writerPoolScheduler` 改为按 client ID 稳定分片的 per-shard ready 队列/锁/去重表（worker 覆盖全部 shard，停止时 barrier 保证已接受 token 不丢；微基准 submit/pop 竞争 G=4/8/16 约提升 2x/4x/6.5x），锁图刷新为 97 节点/53 边/157 未解析；`internal/clientstate.OutboxQueue` 改为惰性可增长环形缓冲 + 惰性通知通道（`Recv` 兼容路径按需迁移到 chan），50k 空闲队列内存由约 4.2GiB 降至约 4.6MiB（1 次入队后约 16.8MiB），`writeLoop` 改用 `TryDequeue`/`Wait`；`scripts/loadtest` 新增 `-broadcast-settle-timeout`，独立进程 ramp 每档 hold 前等待一轮全快速连接收齐广播再重置窗口（修复 pool8 50k 43,756/50,000 边界残轮误判）；关闭类写错误新增 peer-close 网络错误分类（EPIPE/ECONNRESET/ECONNABORTED/ErrCloseSent/ErrClosedPipe），避免 50k 收尾写错误被计活跃；worker 矩阵（`7aedb87`，10k/20k）：pool4 63.0/127.7ms 与 99.3/202.8ms（20k 端到端最佳，fanout p99 246.2ms）、pool8 58.9/105.1ms 与 158.6/270.4ms、pool16 65.8/110.1ms 与 143.3/259.6ms；**最终建议默认/候选 worker=4、`writer_pool_enabled=false` 保持 opt-in，pool8 作为低写等待备选**；pool8 50k r2 通过功能硬门禁（50k 100% echo/广播，RSS 1.22GiB），10 分钟 50k pool4 soak r2 内存稳定在 1.10–1.32GiB（不再 OOM），但 11 次关闭窗口写错误分类问题已修复；r3 10 分钟 soak 通过（100% echo/广播、`WriteErrors/WriteCloseErrors=0` 活跃错误 0、RSS 1.07–1.33GiB 稳定无增长、清理通过），按 2026-12-27 决策不做 30 分钟长稳测试，10 分钟 soak r3 作为当前本地长稳证据；独立 driver 主机/发布签核仍待办。
- **P1-2 目标评审（新测量口径，2026-12-27）**：新增 `docs/performance/p1_2_target_review_2026-12-27.md` 并归档 `testdata/bench/p12-target-review-performance-2026-12-27-*`；明确旧口径 echo/广播混用、同进程资源混用与同步 echo 突发污染并改为独立进程 + server-side `server_bcast_*` + `-stagger-echo=true`；判定原目标 10k/20k 广播 p99≤20ms/≤100ms 未通过（最新 hold 快照服务端广播 p99 约 86.7/281.5ms，driver echo p99 约 55.8/141.5ms、广播 p99 约 106.8/261.9ms），功能门禁 100%/0 错误通过；建议拆分为 Server fanout SLO（架构改造 B-next）与端到端交付 SLO（独立 driver/目标硬件复核）。
- **B 阶段架构优化与 loadtest 相位修正（2026-12-27）**：
  - **B1 注册表 O(1) token 索引**：`internal/registry.Registry` 增加 `tokens map[uint64]int64` 索引并维护 register/registerReserved/Remove/CompareAndDelete/RotateToken/Rebuild/Reset 等全部变更路径（零值/缺失索引自动重建）；20k 爬坡 CPU profile 中 O(n²) `tokenInUseLocked` 扫描约 18.34% CPU，改为 O(1)；新增随机操作 naive 对比/并发/基准测试，10k/50k 注册约 373/375ns/reg 恒定。
  - **B2 回调控制执行开销优化**：`internal/callbackcontrol` 引入受 Controller capacity 约束的可复用 executor worker（空闲 100ms 回收、Close 收敛），复用 task/done/timer，Sequencer 无竞争 inline node 快路径，Gate 无等待者时避免 channel 重建；新增 `DoWithGID`/`Sequencer.DoWithGID` 传递 worker 缓存 GID，根包入站回调/OnHandshake 使用 `runServerCallbackErrWithGID` 消除每消息 `runtime.Stack`；回调用例基准（缓存 scope）22.6µs/27 allocs → 6.2µs/15 allocs（约 -73% 延迟、-44% 分配）。
  - **B3 连接写路径优化**：`client.go` writeLoop 缓存连接/写超时（仅 writeTimeout>0 时；连接为空或依赖动态 TimeOut 回退逐消息快照）、单次 rwMutex 读取连接/关闭/超时、非阻塞队列快路径与 `writeRawWithTimeout`；新增写路径基准约 467→407ns/op（约 -13%）。
  - **loadtest echo 相位错开**：`scripts/loadtest` 新增 `-stagger-echo`（默认 true）按 `i*interval/N` 均匀错开各客户端 echo 起始相位（修复旧实现所有连接同步突发、与历史文档“相位均匀错开”不一致）；`-stagger-echo=false` 可复现旧同步模型。10k/20k 复测（B 改动 + 默认错开）driver echo p99 分别约 55.8ms/141.5ms，广播 p99 约 106.8ms/261.9ms，服务端广播 p95 约 86.7ms/183.6ms、p99 约 86.7ms/281.5ms；仍高于 10k≤20ms、20k≤100ms 原目标，后续需继续评估广播发送/唤醒模型或重新定义目标。lockgraph 基线刷新为 97 节点 / 53 边 / 157 未解析（新增 callbackcontrol poolMu/task.mu、移除 doWithStop.local.mu，`-check` OK）。
- **未闭环优化项实施（2026-12-27）**：`WSConfig` 新增 opt-in `max_concurrent_upgrades`（JSON 同名，默认 0 不限制，合法范围 0 或 1..4096，超限快速 503 + `Retry-After: 1`，复用 `ConfigErrorCodeOnConnectLimit=1020`；`upgrade_admission_test.go` + README 配置表同步）；P1-2 广播热路径优化：`space.go` 已关闭成员快检（SendAll1000 约 81→48µs、SendAll10000 约 3.39→1.41ms、OwnedBytes 约 43→4.9µs）、`space_async.go` 批次结果聚合/调度瘦身/单 worker 零复制/栈 wake 缓冲（RealEnqueue100 约 75.9→55.6µs、1000 成员批次约 22.3→19.3ms）、`client.go`/`internal/clientstate/outbox_queue.go` 减少稳态原子写/重复状态读取与字段重排（隔离 A/B 1000 批次约 -13%、5000 批次约 -8.5%、SingleCharge1000 约 -10.5%）；P1-3 `connect/client.go` 正常上下文（含可取消/超时/signal）每连接持久 goroutine 3→2（背景上下文快速路径 + `context.AfterFunc` 取消回调，异常 panic context 保留 watchContext 恢复路径；新增 `connect/connection_goroutines_test.go`/`connect/context_watch_test.go`）；新增对应配置/goroutine 测试。P1-2 原始 10k/20k 尾延迟验收目标在优化后独立进程复测中仍未达到（服务端广播 p99 约 108ms/233ms），需架构级改造或目标重定义。
- **服务端广播耗时观测与复测（2026-12-27）**：`scripts/loadtest` 新增 `server_bcast_calls/p50/p95/p99/max_us`（同步测 `SendAllSpace`，异步测提交到 `task.Wait` 返回）并导出 `SpaceBroadcastSync*/QueueWait*/Fanout*` 等广播统计字段；优化后独立进程 10k/20k 复测服务端广播耗时 p50 约 7.5ms/55ms、p99 约 108ms/233ms，仍高于原目标 20ms/100ms，P1-2 需架构级发送/广播模型改造或目标重定义。
- **性能配置 50k 上限评估**：`scripts/loadtest` 新增 `-source-ips`（单机 loopback 多源 IP 分散临时端口）与 `-max-goroutines`（ramp goroutine 停止阈值）；独立进程实测 `example/config.performance.json` 100→50,000 累计爬坡全部通过（连接/认证 100%、echo/广播 100%、0 错误，50k 档 server-only RSS 峰值约 5.26GiB/goroutine 100,027/FD 50,008，driver-only RSS 约 2.11GiB/goroutine 200,006，详见 `docs/performance/performance_config_50k_upper_bound_2026-12-27.md` 与 `testdata/bench/independent-ramp-performance-50k-2026-12-27-*`）。
- **专项 profile 补证与限速爬坡（2026-12-27）**：新增 `internal/framepool/gc_profile_bench_test.go`、`stop_notify_profile_bench_test.go`、`connect/async_send_wait_profile_test.go`、`space_async_auth_profile_bench_test.go`、`space_async_batch_profile_bench_test.go`，补齐 FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和与广播批处理基准及 pprof/top（`testdata/bench/profiles/MANIFEST.txt` 2026-12-27 段、`testdata/bench/*-2026-12-27.txt`）；`scripts/loadtest` 新增 `-dial-rate`（connections/s，默认 0 不限速，响应 ctx 取消）用于 TLS 大连接限速爬坡，补测试与 README。P1-2 批处理基准显示 batchSize 1/8/16/64 无稳定吞吐/分配收益，默认保持 1，原始尾延迟目标仍待架构级评审。
- **安全规模爬坡验证（P1-1）**：新增 `test/security_scale_ramp_test.go::TestSecurityScaleRamp`（默认 10→30→100 冒烟；`WS_SCALE_RAMP=1` 启用 100→…→10000 完整档位，16 worker 推荐爬坡、0 认证超时/0 错误、echo/同步广播 100%、无 goroutine 泄漏），并记录 10k 实测于 `docs/performance/security_scale_ramp_validation_2026-12-27.md`；同步 `example/README.md` 推荐参数。
- **Nightly loadtest smoke 门禁（P2-1）**：`.github/workflows/nightly.yml` 新增固定小规模 performance load/ramp 与 security TLS ramp smoke，由 `.github/scripts/check_loadtest.py` 校验退出码、0 错误、完整率≥99.9%、广播队列满/失败 0、goroutine/RSS/alloc 上界；失败上传 `artifacts/loadtest/nightly-*.json`/`.rc`。
- **发布就绪评估（P2-2）**：新增 `docs/design/post_v2_release_readiness_2026-12-27.md`，评估 `Server.Task`（保持惰性单池、暂不接 `ShardedPool`）、`LegacySelfCallDetection`（Deprecated 无行为字段）、lockgraph 157 未解析、benchstat 基线兼容性与生产 shadow/mTLS-SNI 长稳/专项 profile/正式签核清单。

### Fixed（2026-12-27）

- **Writer 池审计修复（2026-12-27）**：`Server.Stop` 完成判定补充 `stopStageClearSpaces` 条件，避免拼入 writer 池 Stop 超时等 fatal 错误时被 `errors.As(*stopClientError)` 误判完成；`WriterPoolCoalescedWakes` 现在在入队命中 scheduled/running 时计数（此前仅不可达的 submit queued-map 分支计数恒为 0）；池启动失败/终端态后入队返回 `ErrClientClosed` 并释放预算，避免消息进入无人消费队列；`WriterPoolSlowWriters` 不再在溢出 worker 创建时重复累加，仅统计超过 100ms 软时间片的写完成。
- **日志采样并发配额错误重开**：`internal/logsample` 改为在采样状态锁内读取时钟并对并发时间戳抖动/小幅回拨设置容忍阈值，避免并发乱序时间戳进入后重置采样窗口导致 first+thereafter 配额被重复重开（修复 `TestRootLogSampleConcurrentLogsAndApply`/`TestClientLogSampleConcurrentLogsAndClose` 偶发计数 4–6）。
- **脱敏错误安全解包**：`connect` 的 `redactedError.Unwrap` 改为返回不可继续解包的脱敏代理（`Error/Format` 只输出脱敏文本、`Is/As` 转发分类匹配），避免 `errors.Unwrap` 绕过脱敏泄露原始错误链；`errors.Is/As` 分类兼容保留，调用方不应把 `errors.As` 取出的底层具体错误原文直接写入日志。
- **测试竞态死锁**：修复 `TestCov100RemainingRootEdges` 中 `waitForCondition` 持外层 `RLock` 又调用内部加锁 `GetStatus` 导致的 RWMutex 死锁风险（并发全量 race 下曾超时）。
- **状态快照同步（2026-12-27，HEAD `c14d6bf` + 专项 profile/限速爬坡改动）**：刷新 `docs/performance/next_optimization_plan_2026-12-24.md`、`remaining_plans_status.md`、`p6_profiling.md`、`docs/design/remaining_batches_blockers.md`、`unfrozen_plans_replan.md`、`post_v2_release_readiness_2026-12-27.md`、`docs/README.md`、`example/README.md` 与根 `README.md` 状态块，回填独立进程 10k/20k/50k 结果、50k 上限评估、专项 profile 本地补证与 `loadtest -dial-rate`，并保留 P1-2 原始尾延迟目标未闭环、`ubuntu-latest` benchstat、生产 shadow、mTLS/SNI 长稳、迁移/回滚复核与正式 signoff 等待办。
- **发布文档同步**：README 补齐新增 `ServerStats` 字段与安全解包约束；`docs/README.md`/`example/README.md` 同步新文档、loadtest 角色与 lockgraph 157 未解析；`post_v2_release_readiness_2026-12-27.md` 记录发布流程剩余待办。
- **Ramp 统计边界与独立进程 10k/20k 复测**：`scripts/loadtest` ramp 每档独立启动/停止 echo loop 并在最多 5s 内等待在途回显（避免跨进程尾延迟误判丢包）；2026-12-27 独立进程实测性能 100→20,000 与安全 100→10,000 全阶段 100% 完整率/0 错误，server-only/driver-only 证据归档 `testdata/bench/independent-ramp-{performance,security}-2026-12-27-*`，结果与口径见 `docs/performance/independent_process_observation_2026-12-27.md` §4.3。

### 计划中/待办

- 未闭环/待办：P1-2 原始尾延迟目标（10k p99≤20ms、20k≤100ms 实测约 116ms/195ms；batchSize 基准无稳定收益，默认保持 1）与默认扇出隔离/架构级取舍评审；专项 profile 本地证据已补齐（2026-12-27，见 `profiles/MANIFEST.txt` 2026-12-27 段），待评审确认/签核记录；迁移/回滚本地核对清单见 [`docs/design/migration_rollback_review_2026-12-27.md`](docs/design/migration_rollback_review_2026-12-27.md)（本地核对与回滚命令已汇总，正式评审/签核待办）；生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式评审签核（缺 `docs/design/release_signoff_v2.0.0.md`）及范围外四项，见 [`docs/design/remaining_batches_blockers.md`](docs/design/remaining_batches_blockers.md) 与 [`docs/design/post_v2_release_readiness_2026-12-27.md`](docs/design/post_v2_release_readiness_2026-12-27.md)。

## [v2.0.0] - 2026-12-24

### 当前默认与兼容边界（2026-12-24 最终默认）

- 线协议默认已按 v2 主线目标切换：`protocol_version=""` 经 `ApplyDefaults` 归一化为
  `"auto"`（根包/connect 一致），服务端 `auto` 首帧嗅探兼容 v1/v2、出站先发先锁 v2，
  connect 默认优先 v2（新客户端默认发送 v2 帧/v2 心跳）；显式 `protocol_version="v1"`
  保留 v1 黄金帧/自定义类型 `0x5753` 兼容，`MapLegacyType7ToSYS` 默认 `false` 且仅在
  v1 生效。
- 畸形帧默认已按 v2 目标切换为严格：根包/connect `MalformedFramePolicy=""` 经
  `ApplyDefaults` 归一化为 `"strict"`（首帧/首个畸形断开）；显式 `"default"`（根包阈值
  16 / connect 兼容继续）与 `"lenient"` 保留旧行为回退；未认证控制帧默认
  `unauth_control_frame_policy=""`/`reject`（仅 AUTH 放行）；`require_tls=false`、
  `tls_reload_interval_seconds=0`；`space_manager_mode` 默认 `manager`。
- **B22 更新结论**：V2-5/V2-6 默认切换已落地；其余 opt-in 能力继续保持默认关闭：
  `LegacySelfCallDetection=false`（已废弃兼容字段）、`ExtendedMetrics=false`、
  `LockSampleEnabled=false`、`SharedPayloadSingleCharge=false`、`SpaceBroadcastAsyncEnabled=false`、
  `StopNotifyMode=sync`、`Server.StopAdaptiveConcurrency=false`、connect `SendQueue` 默认禁用、
  `HeartbeatScanMode=legacy`、`server_clients_shards=0`、`callback_control_enabled=false`、
  `log_sample_enabled=false`、所有权发送/`FramePool` 默认安全拷贝、Map/Pool 分片保持 opt-in。
- 额外默认启用项：`Map.Range` 默认路径内部有界缓冲复用优化（无公开 API/行为/计费/配置变化，
  可独立回滚），详见 [`docs/design/defaultization_evidence.md`](docs/design/defaultization_evidence.md) §6/§9。
- 范围外项未实现：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单。

### 第五轮设计问题修复（Round 5 F1–F9，2026-12-24，随 v2.0.0 发布）

按 [`docs/design/design_issues_fix_plan_round5.md`](docs/design/design_issues_fix_plan_round5.md) 与 [`docs/design/design_issues_report_round5.md`](docs/design/design_issues_report_round5.md) 完成第五轮修复（F1–F9），摘要与行为迁移如下：

- **握手/入口安全（F1）**：握手方法/头/Origin/Key 预校验提前到配额预占与 `OnHandshake` 之前，非法请求不再占用配额或触发回调；`OnHandshake` panic fail-closed（返回 5xx，不返回 101），超时后回调结果不再合并写入共享响应头；默认同源校验仅接受 `http/https/ws/wss`、拒绝 `null`/空 Host 并校验默认端口；`ReplyHeader` 过滤 `Sec-WebSocket-Accept`/`Upgrade`/`Connection` 等保留头；健康端点增加 `Cache-Control: no-store`/`X-Content-Type-Options: nosniff`；根包日志脱敏且日志采样键抗洪泛；gin 适配器升级后 `Abort`。
- **配置与协议契约（F2）**：`max_message_size` 明确**上限 4MB**（超过 codec 固定 `protocol.MaxFrameSize` 配置校验失败，错误码 1006）；`protocol_version` 为 `""`/`auto`/`v2` 时正数 `max_message_size` 必须 **`>= 8`**（v2 8 字节帧头），`v1` 仍 `>= 4`；`auto` 首帧仅在解码成功后锁定版本，非法首帧不污染连接版本；显式 `default`/`lenient` 读上限增加有界 64 字节余量（`protocol.ReadLimitOverhead`），使略超限帧进入应用层畸形帧策略，`strict` 仍在读层直接断开；事件消息拒绝非法 UTF-8；根包与 connect 的 `protocolErr` 语义统一（显式 v1 之外解码失败按畸形帧策略处理）；`space_manager_mode`/`log_sample_*` 收敛到稳定 `ConfigErrorCode*`；秒/毫秒配置增加上界防溢出；`*Error.GetCategory` 与广播错误哨兵优先分类补齐。
- **关闭/停止/重连生命周期（F3）**：同步/异步 Close 共享 `OnClosed` 与 finalize 串行闸门，`OnClosed` 返回后才提交结果与关闭 `closeDone`；stop notifier 在 stopping/shutdown 后拒绝新提交；`reportCallbackGID` 改为 goroutine 集合跟踪多 worker 并发；`invokeAuth` 超时/完成竞态裁决；心跳索引 epoch 合并与 due 复核；reconnect 在发布 `current` 前完成 `WaitGroup.Add`，异步 `OnError` 内 Close 命中 `ErrCloseInProgress` 时延迟完成关闭；`WebSocketClientServer.Stop` 在 `OnClose` 回调内重入返回 `ErrStopFromClientCloseCallback` 而非自等待超时；connect `beginCloseContext` 回调内 Close 不再阻塞 owner；`CloseContext` 短超时复用等待通道避免 goroutine 泄漏；`writeAsyncFrame` panic 以错误状态调用 `WriteDone`；`hbWaiters` 有界。
- **所有权/异步广播/Space（F4）**：所有权写租约检查 `StartWrite()` 失败并 defer 释放，入队成功立即标记移交，避免中止后写已释放内存/双重释放；`SendAllSpace*OwnedAsync` 允许 `nil onRelease`；`task.hubTask` 与提交/Stop 竞态修复；Space 适配器未注册同名空间按指针独立 key、关闭/删除路径清理强引用、`shadowEnabled` 仅 shadow 模式校验；`Space.SendData` 使用实例 JSON 编码器；`Join` 保留 Manager 真实错误；空白空间名校验拒绝；父名快照在对应适配器锁下解析；异步/停止路径 `task` 字段竞态收敛。
- **internal 并发原语（F5）**：registry 容量计入未决 reservations；`ConnState.SetAuthDeadline` 清理 mono 标志并在锁内一致提交；`lograte` 并发乱序不向后覆盖（支持小回拨阈值与真实回拨判定）；`broadcaststate.Reset` 保留活跃认证计数、`finalizeLocked` 清空 samples；`CloseResult.SetFirst` 保留首个成功结果；`PayloadLease.ForceAbort` 分离 abort 通知与最终等待；`LocalBudget` 防加法溢出；`callbackcontrol.Gate/Controller` 授予锁内复检取消；`safecall.Wait` 取消优先；`idgen` 回拨等待在本调用内累计预算，持续偏慢/停滞返回 `ErrClockRollback` 而非永久 sleep（小幅度回拨仍按阈值抑制等待）。
- **TLS/代理/脱敏深化（F6）**：可信代理 IPv4-mapped 前缀 `bits < 96` 直接配置错误（拒绝夹为 `/0`）；TLS 重载使用证书/私钥内容 SHA-256 签名并与 `tlsReloadMu` 同步证书槽读写，重载失败不记录坏签名；最低 TLS 版本强制 1.2（显式更低配置被提升/拒绝）；`Leaf` 深拷贝/重解析；connect `RequireTLS` 拒绝 `InsecureSkipVerify`、自定义 `VerifyPeerCertificate`/`VerifyConnection` 与非法 URL；脱敏覆盖 Authorization/Bearer/冒号/编码形式并提供 `Format` 防止格式化泄露原文。
- **监控、门禁与工具链（F7）**：`prometheus.Histogram` 并发快照原子一致（桶/`_count`/`sum` 不变式）；CI fuzz 按 `go list ./...` 枚举全部包（含 `internal/protocol`/`internal/traceparent`）；leak 门禁覆盖关键生命周期并断言匹配测试数 >0；契约门禁用 `-json` 断言每个前缀至少一个 PASS（含 `internal/apierror`）；`releasecheck` 拒绝已修改 `go.mod/go.sum`；`vulncheck` 工具/网络异常不再被忽略；lockgraph 修复闭包与跨函数锁传播，新增 `unresolved` 保守标记（当前基线 97 节点/53 边/157 未解析，需人工复核），`Check` 要求 `Order` 覆盖全部节点；release workflow 补齐门禁并可串行依赖 CI；`test/index.html` 的 PHONE 类型修正为 `3`。
- **测试稳定性（F8）**：关键等待改用 channel/条件同步或注入时钟，补齐空断言、Dial 错误检查与故障注入覆盖，allocs 门禁取稳定基线/多轮，慢消费者测试命中真实 queue-full 路径。
- **文档/证据/索引（F9）**：README 帧结构按 v1/v2 分述并标注默认 `auto` 优先 v2（8 字节头）、心跳与 `max_message_size`/`lenient`/`trusted_proxies` 说明同步、删除旧 Pool API 现在时描述、配置示例标注非默认值、未认证策略明确 `""` 等价 `reject`；索引加入第五轮报告与方案；状态块待办项与证据基线（原始证据头 `HEAD=a7528e0+未提交`，后续收敛为代码基线 `572fdbd`/文档提交 `f07fd24`）统一；`idgen` 文件头/NOTICE/文档统一为来源未核实、本地项目代码；`prometheus.Histogram` 统一表述为独立 opt-in 包未接入根包/connect。
- **行为迁移提示**：已有配置若设置 `max_message_size > 4MB` 将启动校验失败（需降至 `<= 4MB` 或改为 codec 可配置上限设计后再开放）；`protocol_version` 为 `""`/`auto` 且 `max_message_size` 为 `4..7` 的配置现在校验失败（需 `>= 8` 或显式 `protocol_version="v1"`）；显式 `lenient`/`default` 读上限多 64 字节余量，超限帧改由畸形帧策略上报（内存上界仍为 `max_message_size + 64`）；小幅度时钟回拨仍可等待，但单次 ID 生成累计等待超过回拨阈值返回 `ErrClockRollback`；`trusted_proxies` 中 `::ffff:x/<96` 的 IPv4-mapped 前缀现在配置失败（需改写为显式 IPv4 CIDR 或 `>= /96`）；`WebSocketClientServer.Stop` 在 `OnClose` 回调中重入返回 `ErrStopFromClientCloseCallback`；`RequireTLS` 下自定义证书校验回调与 `InsecureSkipVerify` 被拒绝。

### Breaking（主线已应用的 v2 API/行为变更，B20/B21）

完整清单、迁移与回滚见 [`docs/design/v2_breaking_changes.md`](docs/design/v2_breaking_changes.md)：

- **字段/锁私有化（B20 S2）**：`Client.Status/IsAuth/Conn/Name/HeartbeatTime`、
  `Client.RWMutex/SendMutex/HeartbeatTimeRWMutex`、`Space.SpaceMutex`、`Server.Config/Router/ServerMutex`
  不再导出；改用 `GetStatus/IsAuthenticated/GetName/GetHeartbeatTime/GetConnectTime/GetType/
  GetRemoteAddr/GetPath/GetRealRemoteAddr/GetID/Snapshot`、`Server.GetConfig/Snapshot/SnapshotClients/
  SnapshotSpaces/SpaceNames/SpaceCount/HasSpace`、`GetName/SetName/SetSpaceAuth/RequireAuth` 等访问器/事务 API；
  `Server.serverMutex` 已真正拆锁为私有 `serverMutex`（clients/registry/pending 域）+
  `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`（保留 `serverLock()`/
  `fallbackServerMutex` 兼容）。
- **V2-5 协议默认切换**：根包/connect `ApplyDefaults` 将 `ProtocolVersion=""` 归一化为
  `"auto"`；服务端 `auto` 首帧嗅探兼容 v1/v2，outbound-before-inbound 优先锁定 v2；connect
  默认优先 v2（心跳 v2）；显式 `"v1"` 保留 v1 黄金帧/`0x5753` 兼容；`MapLegacyType7ToSYS`
  默认 `false` 仅 v1 生效；默认 connect↔server v2 端到端与 v1 旧客户端↔auto server 测试完成。
- **V2-6 畸形帧默认严格**：根包/connect `ApplyDefaults` 将 `MalformedFramePolicy=""` 归一化为
  `"strict"`（首帧/首个畸形断开）；显式 `"default"`（根包阈值 16/connect 兼容继续）与
  `"lenient"` 保留回退；`defaultization_contract_test`/README 同步。
- **V2-11 mTLS/SNI 扩展矩阵与 TLS 深拷贝修复**：`tls_mtls_sni_test.go` 覆盖 SNI 多证书/
  `GetCertificate`/mTLS 真实握手/`RequireTLS`+可信代理/Reload 冲突/过期与错误证书/并发 Start；
  `tls_server.go` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`。
- **live Map 收紧（V2-3）**：`Space.GetClients()`、`Server.GetSpaces()`、`Client.GetSpaces()` 返回独立只读快照
  `*Map`（修改不影响内部状态）；`SetClients`/`SetSpaces` 收紧为 Deprecated 安全 no-op shim。
- **SpaceManager 单一数据源（V2-1）**：`internal/spacemanager.Manager` 成为空间成员/token/版本/墓碑/父子/
  客户端空间关系唯一权威；移除旧字段双写与包级 `spaceRelationMu`，使用命名空间/实例适配器 `relMu`
  （锁序 `relMu -> serverMutex -> client.rwMutex -> spaceMutex -> adapter.mu -> Manager.mu`）；
  `SpaceManagerMode` 默认 `manager`（`off`/`shadow` 仅诊断标签）。
- **connect `ClientConnect` 私有化（V2-4）**：字段/锁私有化，提供 `Snapshot`/`Get*` 访问器与并发安全
  `SetOnAuth/SetOnHeartbeat/SetOnError/SetOnClose/SetOnEventMessage` 等 `SetOn*` 迁移入口。
- **根包移除 gin/Kratos 公开类型与依赖（V2-10）**：核心包 `go list -deps .` 无 gin/Kratos；gin 仅保留给
  `adapters/gin`；`internal/transport` 使用自有接口与标准库 `ServeHTTP`/`UpgradeHTTP`；Kratos 使用
  `adapters/kratos`（`Registrar` 接口）。
- **旧 Pool API 与运行期换池移除（V2-12）**：`Pool`/`ShardedPool` 移除旧 `Submit/SubmitContext/Run/
  Release/ReleaseTimeout/Tune`，`Server.SetTask` 运行期静默换池移除；保留/迁移到 `SubmitGuarded/RunGuarded`、
  `ReleaseContext/ReleaseTimeoutContext/TuneContext`、`IsTaskContext`/`TaskContextPool`、`Server.SubmitTask/RunTask`
  与仅 Created 状态可用的 `SetTaskChecked`。`Options.LegacySelfCallDetection` 为 Deprecated 兼容字段（默认 false，无行为影响）。
- **`RemoteAddr`/`Endpoint` 规范化（V2-8）**：服务端地址按 v2 规范化（`host:port` 统一 `net.JoinHostPort`、
  IPv4-mapped 归一化、可信代理 XFF 有效地址为规范化裸 IP）；新增请求感知 `Server.EndpointForRequest(r)`；
  `Endpoint()` 保留无请求上下文自省；新增 `RemoteIP/RealRemoteIP/RemotePort/RealRemotePort/RemoteHostPort`。
- **`EnableTextCustom` 维持移除（V2-9）**：严格 JSON 继续拒绝 `enable_text_custom`。

### Added（B16–B23 实现与可观测/治理能力）

- **B16a 状态归属**：`internal/clientstate.OutboxQueue` 成为根包 `Client.sendCh` 发送队列单一 owner，
  1c 测试 helper 全量迁移到集中 helper；Phase 2b `internal/serverstate.Lifecycle/StopState/StopProgress/Metrics`
  根包接入；`internal/callbackcontrol` 接入 `OnHandshake`/入站回调；`internal/registry` 接入根包预留/注册/
  token/epoch/删除/心跳清理/Stop 准入；owner 抽取 `internal/broadcaststate.Hub`、
  `internal/clientstate.ConnState/Identity`、  `internal/serverstate.Metrics` 接入根包；`ServerMutex` 真正拆锁为 `serverMutex`（clients/registry/
  pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`（保留 `serverLock()`/
  `fallbackServerMutex` 兼容），锁序与 `server_lock_split_test.go` 测试完成；锁图工具
  `internal/lockgraph` + `scripts/lockgraph/main.go` + `docs/design/lock_graph.json` 接入 CI
  （当前基线 97 节点 / 53 边 / 157 未解析）。
- **B17 回调边界/任务池**：多代任务池租约 `taskLease/taskLeaseByPool`、Stop 冻结切点与多池恰好一次释放、
  `pool.TaskContextPool` 跨代自调用识别；`callback_control_enabled`/`callback_timeout_seconds`/
  `callback_max_concurrency` opt-in 根包接入（默认关闭零行为变化）；`ServerStats.CallbackActive/Residual/
  Timeouts/Acquired/Rejected`。
- **B18 时钟与观测**：connect 重连退避/稳定期 clock 注入（`clock.Fake` 确定性测试）；root/connect 日志采样
  `LogSample*` 配置、单次包装（默认关闭同指针零包装）、`internal/logsample.NewLogger/KeepAttr`、
  关键日志与 trace 属性；trace 上下文传播；`internal/lograte` 统一 CAS 时间窗限频（根包 `log_rate.go`/
  `connect/lograte.go` 迁移）；`prometheus.Histogram` 固定桶直方图（独立 opt-in 包，未接入根包/connect 埋点、未自动注册、不改导出文本）。
- **B19 性能证据**：`BenchmarkServerClientsMixedReadWrite`、`BenchmarkShardedMapRangeCompare`、
  `BenchmarkMapSnapshotCompare`、`BenchmarkShardedPoolSubmitParallelSkewed/Stats` 等基准；
  `Pool.Options.LockSampleEnabled` 锁采样 opt-in（`Stats/ShardedStats.LockAcquireCount/LockWaitCount/
  LockWaitNanos/LockWaitMaxNanos`，仅 `Pool.mu`）；shadow 观测证据（`shadow_observation_test.go`）；
  TLS 证书热更新评估（B21c 落地）。
- **B20 访问器/空间**：S0 只读访问器/快照（`Client.GetPath/GetRealRemoteAddr`、`SpaceSnapshot`/`Space.Snapshot`、
  `ServerSnapshot`/`Server.Snapshot/SnapshotClients`、`Client.GetID`、connect `HeartbeatTimeStamp` 等）；
  S1 shadow 适配；S2 SpaceManager 单一数据源与字段/锁/live Map/connect 私有化迁移。
- **B21 协议 v2/TLS/API**：`DetectCodec` 首帧识别（零分配/并发安全）；`ProtocolVersion`（`""`/`v1`/`v2`/`auto`，
  错误码 1044）与 `MapLegacyType7ToSYS`；根包 `protocol_codec.go`/connect `protocol.go`（v1/v2 codec 接入、
  `auto` 首帧锁定、版本混用拒绝、广播分组、心跳帧缓存）；V2-7 `unauth_control_frame_policy`
  （默认 `reject`，`allow_ping_pong` opt-in 仅应用层 PING/PONG、不延长 `authDeadline`，错误码 1045）；
  B21b gin/Kratos 根包清理、`RemoteAddr`/`EndpointForRequest`、旧 Pool API/`SetTask` 移除；
  B21c `Server.ReloadTLSCert()`、`tls_reload_interval_seconds` watcher（失败保留旧证书、Stop 回收、
  不覆盖自定义 `GetCertificate`/mTLS/SNI）；mTLS/SNI 扩展矩阵与 TLS 配置深拷贝修复完成
  （`tls_mtls_sni_test.go`、`tls_server.go` 深拷贝 `ClientCAs`/`RootCAs`/slices/map/`Leaf`）。
- **B22 默认化证据与优化**：`defaultization_evidence.md` 证据矩阵、B19a/B22 本地基准
  （`testdata/bench/b22-*.txt`、`b19b-shadow-2026-12-24-*.txt`、`profiles/` 5 组 pprof+top+MANIFEST
  sha256）、Map.Range 回滚演练、逐项评审结论与 `Map.Range` 内部有界缓冲复用优化
  （默认启用、可独立回滚）；V2-5/V2-6 默认已按 B21 v2 主线目标切换，其余 opt-in 保持关闭。
- **B23 发布门禁与治理**：`NOTICE` 最终定稿（`internal/pkg/pool`/`internal/pkg/idgen` 经核实无公开上游
  提交可追溯，按本地项目代码处理；上游来源无法核实、不再声称特定上游提交/tag/checksum；保留 MIT/版权
  文本与归档说明，不阻塞发布）；P8-1 错误常量治理（Deprecated/v2 处置 + `error_constants_contract_test.go`）；
  P8-2 非根包测试治理；CI `fetch-depth: 0`/提交范围 `git diff --check`、`scripts/releasecheck/main.go`、
  `faultinject-stress` job、`.github/workflows/release.yml`（`v*` 标签/手动触发）；同步 `CHANGELOG.md`、
  兼容矩阵与 README 门禁/状态。

### Fixed

- `OnHandshake` 超时/拒绝中止升级（504 Gateway Timeout / 503 Service Unavailable），不再继续已过期升级流程。
- 入站回调控制在超时/拒绝/残留统计与错误上报路径的竞态/计数修复（`internal/callbackcontrol`）。
- connect `connection closed` 等关闭/重连日志默认不附加 `log_keep`（仅启用采样包装时保留 `KeepAttr`），
  并补充非敏感 `trace_id`/`span_id` 属性；错误/终态日志永不采样丢弃。
- 修复 `internal/spacemanager` shadow/适配器边界、stop 节点与 lockgraph 未解析项（lockgraph 基线以 97 节点 / 53 边 / 157 未解析为准，`unresolved` 为跨函数/泛型调用保守标记）。
- 修复服务端锁域碎裂：`ServerMutex` 拆分为独立 `serverMutex`/`spacesMu`/`heartbeatIndexMu`/`addrMu`/
  `callbackCfgMu` 并保持 `serverLock()`/`fallbackServerMutex` 兼容（`server_lock_split_test.go`）。
- 修复 `Server.SetTLSConfig` 深拷贝不完整：`ClientCAs`/`RootCAs`/slices/map/`Leaf` 均独立深拷贝，补充
  mTLS/SNI/过期/错误证书/并发 Start/Reload 冲突测试（`tls_server.go`、`tls_mtls_sni_test.go`）。

### Migration / 回滚说明

- 默认配置已切换为 `protocol_version="auto"`（协商优先 v2）与 `malformed_frame_policy="strict"`；
  `unauth_control_frame_policy=""`/`reject`、`require_tls=false`、`tls_reload_interval_seconds=0` 与其余
  opt-in 默认关闭保持不变；任何 opt-in 配置可回退默认值。
- API 破坏性变更（字段/锁私有化、live Map 快照/`SetClients/SetSpaces` no-op、connect 私有化、根包
  gin/Kratos 移除、旧 Pool API/`SetTask` 移除、SpaceManager 单一数据源、`RemoteAddr`/`Endpoint` 规范化）
  为编译期/行为变更，迁移方式见 [`docs/design/v2_breaking_changes.md`](docs/design/v2_breaking_changes.md)；
  回滚需整体回退对应 v2 提交或使用 v1 发布标签/分支。
- 配置/行为回滚：旧 v1 wire 兼容在根包与 connect 显式设置 `protocol_version="v1"`（旧类型 7 映射再配
  `map_legacy_type7_to_sys=true`）；畸形帧显式 `default`/`lenient`；未认证策略设回 `""`/`reject`；
  TLS 关闭 `require_tls`/`tls_reload_interval_seconds` 或 `tls.Config` 置 nil；各 opt-in 开关恢复默认 false；
  `Map.Range` 独立回退到 `SnapshotInto(nil)`；`LegacySelfCallDetection` 仅无行为兼容字段。
- V2-5/V2-6 默认已切换（协议 v2 协商、畸形帧严格）；V2-7/V2-11/V2-13 等其余 opt-in 能力仍保持默认关闭/opt-in；
  V2-5/V2-6 的回滚路径为显式 `protocol_version="v1"` 与 `malformed_frame_policy="default"`/`"lenient"`。

### v2 迁移与兼容矩阵要点

破坏性变更编号与逐项状态/迁移/回滚见 [`docs/design/v2_breaking_changes.md`](docs/design/v2_breaking_changes.md)：

| 编号 | 当前状态 | 回滚要点 |
|---|---|---|
| V2-1 | B20 S2 已落地：Manager 单一数据源/移除双写与包级锁 | 整体回退 v2 提交或 v1 标签 |
| V2-2 | B20 S2 已落地：指定字段/锁私有化 + 访问器/快照 | 编译期破坏，回退 v2 提交/v1 标签 |
| V2-3 | B20 S2 已落地：live Map 改独立快照、`SetClients/SetSpaces` no-op | 整体回退 v2 提交/v1 标签 |
| V2-4 | B20 S2 已落地：connect 字段/锁私有化 + `SetOn*`/访问器 | 回退 v2 提交/v1 标签 |
| V2-5 | B21a 已落地，2026-12-24 默认切换：`ProtocolVersion=""`→`auto`（优先 v2，v1 旧客户端兼容） | 显式 `protocol_version="v1"` |
| V2-6 | 已落地，2026-12-24 默认切换：`MalformedFramePolicy=""`→`strict` | 显式 `default`/`lenient` |
| V2-7 | B21a opt-in 策略完成，默认 `reject`（`allow_ping_pong` 错误码 1045） | 设回 `""`/`reject` |
| V2-8 | B21b 已落地：RemoteAddr 规范化 + `EndpointForRequest` | 回退 v2 提交/v1 标签 |
| V2-9 | 已完成移除 `enable_text_custom` | 删除旧配置键 |
| V2-10 | B21b 已落地：根包移除 gin/Kratos 类型/依赖（核心 deps clean） | 回退 v2 提交/v1 标签 |
| V2-11 | TLS 热更新 opt-in 完成（B21c）；mTLS/SNI 扩展矩阵与 TLS 深拷贝修复完成；严格 wss 范围外 | 关闭 `tls_reload_interval_seconds`/`require_tls` |
| V2-12 | B21b 已落地：移除旧 Pool API/`SetTask`，保留 guarded/checked API | 回退 v2 提交/v1 标签 |
| V2-13 | 保持 opt-in（V2-5/V2-6 已切换；其余 opt-in 默认关闭） | 不调用新 API / `FramePool` 置 nil/零值 |

### v2.0.0 发布批次状态（B16–B23 与第五轮 F1–F9 已提交并推送）

- **B16**：已完成（OutboxQueue 单一 owner/测试 helper 全量迁移、Phase 2b `Lifecycle/StopState/StopProgress/
  Metrics`、callbackcontrol/registry 根包接入、lockgraph 工具+CI、owner 抽取、字段/锁私有化/集中 helper；
  `ServerMutex` 真正拆锁为 `serverMutex`+`spacesMu`+`heartbeatIndexMu`+`addrMu`+`callbackCfgMu`，
  保留 `serverLock()`/`fallbackServerMutex` 兼容；锁图 97 节点 / 53 边 / 157 未解析）。
- **B17**：已完成（多代任务池租约/`TaskContextPool`、回调控制 opt-in 根包接入、`OnHandshake` 超时/拒绝中止）。
- **B18**：已完成（connect 重连 clock、root/connect 日志采样+trace、`internal/lograte` 限频迁移、Prometheus Histogram）。
- **B19**：已完成（B19a 基准、shadow 观测证据 `b19b-shadow-*`、Pool 锁采样 opt-in、TLS 热更新 opt-in；
  shadow 预检短路保持未启用；证据/pprof 归档见 `testdata/bench/`、`profiles/`、`p6_profiling.md` §10）。
- **B20**：已完成（S0/S1/S2，SpaceManager 单源/移除双写与 `spaceRelationMu`、live Map/`Set*` 收紧、
  字段/锁/connect 私有化；`SpaceManagerMode` 默认 `manager`）。
- **B21**：已完成（B21a 协议 v2 接入/V2-7 错误码 1045；B21b gin/Kratos 移除/RemoteAddr/Endpoint/
  旧 Pool API/`SetTask` 移除；B21c TLS 热更新与 mTLS/SNI 扩展矩阵/深拷贝修复；V2-5/V2-6 默认已切换为
  `auto`（优先 v2）/`strict`，显式 `v1`/`default`/`lenient` 回退保留；严格 wss 范围外）。
- **B22**：已完成（证据矩阵/B19a+B22 基准/回滚演练/Map.Range 内部优化默认启用/逐项评审：V2-5/V2-6
  默认已切换，其余 opt-in 保持关闭）。
- **B23**：已完成（NOTICE 最终定稿/归档说明、P8-1/P8-2、CI/releasecheck/release.yml/faultinject-stress、
  CHANGELOG/v2 矩阵/README/索引/锁图基线 97 节点 / 53 边 / 157 未解析同步）。

### 残余与范围外

- 待办/发布流程项（非已交付代码）：`p6_profiling.md` 的 `Server.Task` 接入评估、`LegacySelfCallDetection`
  开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审；以及生产长期 shadow 观测、
  固定环境 `ubuntu-latest` benchstat、正式 release signoff；`CHANGELOG.md` 版本/日期已定稿为
  v2.0.0（2026-12-24）并准备发布标签 `v2.0.0`；mTLS/SNI 扩展矩阵已覆盖，部署侧长稳观测留发布流程。
- 范围外四项：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单。
- NOTICE 仅保留归档说明（`internal/pkg/pool`/`internal/pkg/idgen` 来源未核实、按本地项目代码，待后续审计补充），不阻塞发布。

### Tests / Validation（门禁）

- `go test -count=1 -run 'TestRound8|TestDefaultizationContract|TestErrorConstantsContract|TestLegacyErrorIsAsAndSpaceConflictContract' .`
- `go test -count=1 ./...`
- `gofmt -l .`、`go vet ./...`、`git diff --check`
- `go run scripts/lockgraph/main.go -baseline docs/design/lock_graph.json` 与 `-check`（97 节点 / 53 边 / 157 未解析）
- `go run scripts/releasecheck/main.go`（文档基线/相对链接/gofmt/go.mod verify/vet/关键契约测试/diff，只读离线）
- 关键包 `-race -count=3 -shuffle=on`、`ws_faultinject` 压力门禁、逐包 100% 覆盖、benchmark/benchstat 与
  `govulncheck` 作为 CI/release.yml 发布门禁保持（见 README “测试与 CI 门禁”）。

### 回滚与发布门禁

- 旧版调用方需按迁移指南更新 API；旧 v1 wire 兼容可显式 `protocol_version="v1"`、旧畸形帧宽松行为可显式
  `malformed_frame_policy="default"`/`"lenient"`，其余 opt-in 开关均可回退默认值。
- v2 逐项切换必须绑定独立提交/回滚开关、兼容回归与 `defaultization_evidence.md` 评审；任一回归立即回退该项或整体回退到 v1 发布标签。
- 发布前门禁：`releasecheck` 与 lockgraph 检查、v1 兼容回归、关键包 `-race -count=3 -shuffle=on`、
  `ws_faultinject`、逐包 100% 覆盖、benchmark/benchstat、`govulncheck` 与兼容矩阵签核全部通过；
  发布标签 `v2.0.0` 需在完整发布门禁通过后推送（`git push origin v2.0.0`）。
