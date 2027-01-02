# 性能架构审查报告（2026-12-30）

> **审查状态（评审时点快照：代码基线 `f097286` / `v2.2.1`；评审时点 HEAD `3477fc0` 本地 main、当时未推送且工作树含未提交修订，2026-12-30；当前仓库 HEAD 已为 `e24faca`，2026-12-31 评审后修复已提交）**：本报告保留 2026-12-30 评审时点的行号、结论与状态快照；此后各批实施与当前状态以 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) §8-§11 及 [`performance_implementation_review_2026-12-31.md`](performance_implementation_review_2026-12-31.md) §10 为准，当前状态引用 `e24faca`。本轮为**只读性能架构审查**，属仓库内静态审查初步结论，**非正式性能验收或独立评审签核**；未修改任何业务代码或测试，未重跑 10k/20k/50k 压测与长稳。前序基线门禁记录（见 [`design_issues_report_round6.md`](../design/design_issues_report_round6.md) 状态块）通过；本轮仅复跑 `releasecheck` 通过并做静态审查/文档交叉核对，未重复执行测试与压测。性能量级判断需以对应基准/压测复测为准；历史性能文档中的数值仅作为既有证据引用与交叉核对，不构成新的性能结论。

- 日期：2026-12-30
- 代码基线：`f097286`（tag `v2.2.1`）；评审时点 HEAD：`3477fc0`（本地 main，当时未推送；本报告当时尚未提交）；当前仓库 HEAD：`e24faca`（2026-12-31，已提交）
- 审查方式：12 个只读子代理分域独立检查 + 关键热路径人工核查 + 既有基准/压测文档交叉核对
- 审查范围：根包消息收发/广播/心跳/空间/写路径、`internal/*` 并发原语与内存所有权、`connect` 客户端库、协议编解码、回调/停止/TLS/配置快照、`prometheus` 指标与 `scripts/loadtest`/CI 性能门禁、`docs/performance/*`
- 说明：每条问题标注是否默认路径生效、是否已有文档记录、是否需实测确认；行号基于评审时点工作树（2026-12-30 快照，可能随整改漂移）。功能正确性/锁序细节见 [`design_issues_report_round6.md`](../design/design_issues_report_round6.md)，本报告聚焦性能影响

## 0. 结论概览

总体判断：**性能关键机制（异步广播、writer 池、心跳索引、Map/Pool 分片、回调控制、日志采样）大多为 opt-in 且默认关闭，默认路径仍以同步广播、legacy 全表心跳、单分片 Map、每连接发送队列/写协程为主；性能 SLO/压测证据主要覆盖 opt-in 的 writer 池路径，默认路径与性能目标存在结构性落差。**

本轮共整理 14 项性能架构问题：

| 编号 | 严重度 | 问题 | 默认路径 | 状态 |
|---|---|---|---|---|
| PF-01 | 高 | 同步广播扇出 O(N) 锁链与全局 Manager/适配器锁 | 是 | 已文档化（原 P1-2 目标已撤销/重定义，架构瓶颈仍在） |
| PF-02 | 高 | 默认心跳 legacy 全表 O(N) 扫描 + 每消息读路径开销 | 是 | 部分已文档化/本轮补充 |
| PF-03 | 高（connect 默认）/中（根包） | 发送/写路径锁链与阻塞 I/O（含每帧 deadline） | 是（connect 默认同步；根包默认队列） | 本轮静态发现（待实测） |
| PF-04 | 中 | 全局预算 CAS 与共享负载按收件人数重复计费 | 否（需启用 `max_total_queued_bytes`） | 本轮静态发现（条件成立） |
| PF-05 | 高 | 单分片 Map/注册表单锁与连接注册/关闭串行 | 是 | 部分已文档化/本轮补充 |
| PF-06 | 中 | 性能优化开关默认关闭，默认配置与性能模板落差 | 是 | 治理项（defaultization 保持 opt-in） |
| PF-07 | 中 | 异步广播认证槽位受限（2 goroutine/timer/请求）与队列出队 O(n²) | opt-in | 本轮静态发现 |
| PF-08 | 中 | Writer 池慢消费者隔离/调度/等待边界 | opt-in | 已文档化（慢消费者矩阵/目标评审） |
| PF-09 | 中 | 每消息分配/拷贝与缓冲滞留 | 是 | 部分已文档化/本轮补充 |
| PF-10 | 中 | 协议/事件/日志热路径重复解析与校验 | 混合（协议默认；事件/日志按配置/条件） | 本轮静态发现（部分为微开销） |
| PF-11 | 中 | connect 客户端每连接协程/timer、重连重建与 clientServer 锁 | 是（client 默认路径） | 本轮静态发现 |
| PF-12 | 中 | 回调/关闭/TLS/配置快照串行与重复克隆 | 混合 | 本轮静态发现 |
| PF-13 | 中 | 性能验证目标与默认配置脱节 | 治理项 | 本轮静态发现 |
| PF-14 | 中/低 | 阈值调整、loadtest 干扰、观测导出缺口与已记录未达标项 | 治理项 | 已文档化/本轮补充 |

> 严重度为架构影响预判，不等同于已通过基准复现的性能结论。PF-01/PF-02/PF-05 等默认路径复杂度/锁竞争结论来自静态结构与既有文档，尚未在本轮做 10k/20k 定量复现；整改前应先补基线基准。


---

## 1. 默认路径高风险架构瓶颈

### PF-01 同步广播扇出 O(N) 锁链与全局 Manager/适配器锁（P1，已文档化）

- **证据**：
  - 同步广播在调用方 goroutine 逐成员推进：`space.go:1310-1351`；每成员在最终锁域内做状态/成员/权限复核并入队。
  - 成员快照 `space_adapter.go:892-921` 持 `a.mu.RLock` 并调用 `Manager.WalkSpaceMembers`（`internal/spacemanager/spacemanager.go:641`），Manager 为全局单锁；最终复核还涉及 `Client.rwMutex`/`SpaceMutex` 等锁。
  - 默认 `space_broadcast_async_enabled=false`（`internal/config/config.go:152-153` 字段零值默认关闭），同步路径即默认路径。
- **问题**：扇出复杂度 O(N)，快照/最终复核涉及适配器/Manager/客户端/空间锁；Join/Exit/Delete 写锁会争用并放大阻塞；无快慢/扇出隔离。既有 `p1_2_target_review` 与 `broadcast_batch_validation` 已记录逐收件人复核、入队、构帧与预算成本（锁链细节为本轮静态补充）。
- **建议**：批量成员快照/复核后锁外分发；降低 Manager/适配器粒度（按空间分片或分代读视图）；结合异步广播与分批入队默认化评估。

### PF-02 默认心跳 legacy 全表 O(N) 扫描 + 每消息读路径开销（P1）

- **证据**：
  - `heartbeat_scan_mode` 空值由 `internal/heartbeat.NormalizeMode` 映射为 `legacy`（`internal/heartbeat/heartbeat.go:36-41`、`heartbeat_index.go:188`；`internal/config/config.go:70` 为字段注释），index/shadow 为 opt-in。
  - `scanLegacyHeartbeat` 每次通过 `clients.RangeInto` 全表扫描并逐连接取锁（`heartbeat_index.go:1123-1158`）；`RangeInto` 经 `SnapshotTransform` 在分片模式下同时锁全部分片并复制全部条目（`internal/pkg/concurrentmap/map.go:379-407,424-430`）。
  - 读路径每消息刷新读超时/活动状态：`client.go:3686-3693,3699-3720,3745,3753`（`SetReadDeadline`/`recordActivity`），并伴随 `rwMutex`/`connState.mu` 读取与 `serverClock`（`heartbeatStateMu`）。
  - index 模式注册/删除/健康检查使用全局 `heartbeatIndexMu`（`heartbeat_index.go:584-590,627-632,1231-1295` 区域），健康检查同时持 `ServerMutex`。
- **问题**：默认每秒 O(N) 扫描与全表快照锁，放大连接注册/消息处理延迟；每条消息都做读截止刷新与活动记录，空闲连接与高吞吐连接都承担热路径成本；心跳索引虽为性能优化但默认未启用，且启用后注册/健康检查仍存在全局锁。
- **建议**：将 index 或更轻量的分桶超时机制默认化；每消息免锁读取/批量刷新 deadline；对 index 健康检查与扫描做无锁/抽样化。

### PF-03 发送/写路径锁链与阻塞 I/O（connect 高/根包中）

- **证据**：
  - 根包服务端默认每连接 `OutboxQueue` + 写协程：默认 `send_queue_size=256`（`internal/config/config.go:313-314`、`client.go:592-601`）；写循环 `client.go:2103-2135` 每消息 `TryDequeue`，仅队列为空时 `Wait`，配合在途预算 `inFlightMu`；`writeRawWithTimeout` 持 `sendMutex` 做网络写（`client.go:2217-2241`）。
  - connect 客户端默认同步发送：`SendQueue` 零值关闭（`connect/client.go:185-186`），`Send` 默认走 `writeMessage`（`connect/client.go:1248-1251`）；`writeMessage` 全程持 `sendMutex`，写前设置超时、写后清空 deadline 各一次（`connect/client.go:1015-1026`）；心跳共用同一 `writeMessage`/锁（`connect/client.go:2183`）；Ping/Pong 走控制帧 `WriteControl` 不取该锁。
- **问题**：connect 默认同步路径下慢写或网络抖动会阻塞业务发送与心跳直至写超时（默认 10s）；根包默认队列不让 `Send` 等待 I/O，但队列满返回 `ErrSendQueueFull`，每连接写协程仍可能阻塞在 socket 写；每帧两次 deadline 调用增加开销。默认写模型同时存在 per-conn `writeLoop` 与 opt-in writer 池两套路径（见架构报告 1.2）。
- **建议**：明确默认单写模型，避免网络 I/O 长时间持应用锁；评估 deadline 复用/批量策略；控制帧与业务帧隔离优先级；补齐默认路径写等待/写完成分位（本项为静态结论，待实测确认）。

### PF-04 全局预算 CAS 与共享负载按收件人数重复计费（P2，条件启用）

- **证据**：
  - 全局排队预算 `ReserveGlobalQueuedBytes`/`ReleaseGlobalChargedBytes` 使用单原子 CAS（`internal/serverstate/metrics.go:59-88`）；帧预算 claim 位图 CAS（`internal/budget/claims.go:39-63`）。
  - **前置条件**：`MaxTotalQueuedBytes` 默认 0 表示不启用全局预算（`internal/config/config.go` 默认化语义）；全局 CAS 与阈值拒绝只在显式启用 `max_total_queued_bytes` 时触发。
  - `shared_payload_single_charge` 默认关闭（配置零值）；未开启时 `space.go:1378-1394` 判断资格，实际扣费在 `client.go:1597-1610` 按每个收件人重复扣 `len(data)` 全局排队字节。
- **问题**：启用全局预算且未开启单次计费时，高扇出下物理单份 payload 却按 N 倍占用/核对全局排队字节，易提前触发 `ErrQueuedBytesExceeded`；全局预算单原子在高扇出入队/释放时形成 CAS 单点竞争；开启单次计费后帧 claim 位图仍有共享 word 竞争（本项为条件性架构风险，非默认配置路径）。
- **建议**：评估默认按物理字节计费或分片/批量记账；对全局预算做分段计数与批量归还；将共享负载计费与 writer 池/memory 证据联测。

### PF-05 单分片 Map/注册表单锁与连接注册/关闭串行（P1）

- **证据**：`internal/pkg/concurrentmap/map.go:32-39` 默认使用单锁（`NewMap` 零值单分片，`NewShardedMap` 才分片；29-30 为注释）；`server_clients_shards` 默认 0，仅 `>1` 才启用分片（`server.go:3373-3376`）；`cleanupClosedClients` 持 `serverLock` 全表 Range（`server.go:2107-2115`）；`reserveConnLocked`/`upgradeAdmissionPrecheck`/`tryRegisterClientReserved` 持 `serverMutex` 写锁（`server.go:1241-1250,1545-1555,1778-1785`）；`internal/registry/registry.go` 单锁维护 entries/reservations/token/epoch，`heartbeat_index.go` 删除路径需多步查改。
- **问题**：连接建立/认证/关闭高峰下注册表、Map、心跳索引清理串行；全量清理与 Range 快照阻塞正常读写；分片/任务池分片均为 opt-in，默认路径没有利用分片扩展性。
- **建议**：默认分片或按负载自动分片；拆分清理/审批路径的锁域；限制 Stop/health 扫描的持锁时间。

### PF-06 性能优化开关默认关闭，默认配置与性能模板落差（P2 治理项）

- **证据**：默认 `heartbeat_scan_mode=""→legacy`（`internal/heartbeat/heartbeat.go:36-41`）、`space_broadcast_async_enabled=false`、`writer_pool_enabled=false`、`log_sample_enabled=false`、clients 默认单分片（`server.go:3373-3376`）。`example/config.performance.json` 调整队列（`send_queue=1024`、`max_queued_bytes` 降至 2MiB）、启用心跳索引/16 分片/异步广播/共享计费/日志采样，但**未启用** `writer_pool_enabled`；`example/config.security.json` 仍为 legacy 且队列未变。
- **问题**：默认路径仍是未优化的同步/单分片/全表扫描形态；多数性能特性需显式开启，与性能模板/SLO 验收形态不一致；writer 池通过命令行 opt-in 参数验收而默认关闭。整体属于默认化/配置治理问题（与 PF-01/PF-02/PF-03/PF-05/PF-13 相关，不重复计为独立实测缺陷）。
- **建议**：分层默认值/性能 profile 与启动期诊断告警；明确模板与默认配置差异及适用场景；不将模板描述为已启用 writer 池。

---

## 2. 写池、异步广播与实现级热点

### PF-07 异步广播认证槽位受限（2 goroutine/timer/请求）与队列出队 O(n²)（P2，opt-in）

- **证据**：`space_async_auth.go:127-138` 对**已取得认证槽位**的成员启动 `go h.runAuthCallback(req)` + `go h.settleAuthRequest(req)`，settle 内建 `time.NewTimer`（`space_async_auth.go:167`）；认证槽默认 4（`internal/broadcast/broadcast.go:37`、`internal/config/config.go:388-389`）、配置范围 1–64（`internal/config/config.go:164,565-566`、`internal/broadcast/broadcast.go:50`），超限在 `space_async_auth.go:120-122` 记录失败（`recordOutcome`）后返回。
- **证据**：`space_async.go:892-905` batch=1 时出队取 `q[0]` 后 `copy(q, q[1:])` 并重写末尾，单次出队 O(n)、整队排空累计 O(n²)。
- **问题**：异步广播启用 SpaceAuth 复核时，高扇出并发认证受 4 个槽位硬性限制，超出成员立即被拒绝（不会为每个成员都创建 goroutine）；已获得槽位的认证请求每成员使用 2 goroutine + timer + map 互斥/gid 登记；积压队列出队搬运放大尾延迟与分配。
- **建议**：固定 auth worker 池 + 集中超时/批量结算并评估扩容；ring buffer/head 指针出队。

### PF-08 Writer 池慢消费者隔离/调度/等待边界（P2，opt-in，已文档化）

- **证据**：池启用时默认 batch=32、溢出上限 4、软时间片 100ms（`writer_pool.go:33-39`）；溢出 watchdog 位于 463-516 行，50ms 周期检查 pending/基础 worker 忙碌/任务≥软时间片后补 1 个溢出 worker；批处理/软时间片仅在每次写入消息前检查（`writer_pool.go:1099-1138`），正在执行的阻塞写不会被打断；调度按 worker 数分片（`writer_pool.go:173-183`）并共享单一 wake channel（`writer_pool.go:103,219,286-288,391-402`）。
- **问题**：溢出 worker 与基础 worker 共享 FIFO/队列、无快慢隔离/优先级；连续阻塞写可占用 worker 至 writeTimeout；文献记录 20k pool4 wait p99≈125.8ms（`writer_pool_workers_ab_2026-12-27.md:92`，超 Tier B ≤20k 100ms 目标），pool16 20k 扇出 p99≈279ms 紧邻 Tier A 300ms 边界（`slo_decision_2026-12-29.md:29,39,47`）；慢消费者高比例下旧模板曾饱和，新模板 fast cohort 100% 但瞬态 fast p99 仍 1.8–4.7s（`slow_consumer_large_message_eval_2026-12-29.md`）；广播批处理无稳定收益（默认保持 1），写池批处理在 fast_gated 下仅有 wake/requeue/吞吐控制面收益（pool wait p99 反恶化约 25 倍），分配不变且尾部恶化（默认保持 32）（`docs/performance/broadcast_batch_validation_2026-12-29.md:107,120-121`）。
- **建议**：快慢客户端队列/优先级与慢写驱逐；溢出额度与阻塞期补齐策略；缩短/调整 watchdog 与分片唤醒；明确慢消费者产品语义与 SLO 边界。

### PF-09 每消息分配/拷贝与缓冲滞留（P2）

- **证据**：
  - `client.go:1633-1641` 返回错误分支取 `&msg`，逃逸分析作用于整个函数，成功路径同样承担 `outboundMessage` 堆分配；`client.go:1597-1615` 每收件人预算接口调用。
  - 入站 `DecodeFrame` 对 payload 做 `make+copy`（`internal/protocol/codec.go:104-105`、`internal/protocol/version.go:103-104`）；`protocol_codec.go:133` JSON 帧缓冲初始 cap 仅 `8+32`，较大对象会增长；`internal/protocol/encode.go:169-180` 中非安全 ASCII 字符串经 `appendJSONString` 回退 `json.Marshal`；v1 `SealFrame` 在 `payloadStart` 不匹配时 `copy` 左移 payload（`internal/protocol/encode.go:198-214`）。
  - 默认 v2 空间 JSON 广播存在多步拷贝：`Space.SendAll` `marshalJSON`（`space.go:1182`）→ `NewSendMessage`/`EncodeFrame` 生成 v1 帧 → v2 再封帧（`space.go:1243`）；`Space.SendData`（`space.go:1824-1828`）未使用单次封帧，client `copyData` 路径另有复制。
  - Space 成员快照缓冲最多保留 4 个、单缓冲上限 16384（`space.go:1070-1105`），Map `Range` 复用缓冲上限 16384（`internal/pkg/concurrentmap/map.go:15-17,346-366`）；`OutboxQueue` 仅在队列空且长度>16 时缩容（`internal/clientstate/outbox_queue.go:55,357-363`）。
  - `FramePool` 仅导出构造/类型 API（`owned_payload.go:19-30`），库内无自动接入；`internal/framepool/framepool.go:111-181` 单锁线性扫描 free、`Put` 保留 cap、`ClearOnPut` 清理整 cap；`PayloadLease`/闭包按收件人创建（`space.go:1299`、`owned_payload.go:93`）。
- **问题**：默认路径存在多处 payload 拷贝、临时帧/JSON 缓冲增长、错误分支逃逸；输出缓冲/池容量上限导致高并发后常驻较大内存；零拷贝/帧池 API 需使用方自行接入，默认收益缺失。
- **建议**：返回值化/错误分支避免逃逸；入站零拷贝视图/复用读缓冲；空间 JSON 广播统一 `AppendJSON+SealFrame` 单次封帧；缓冲按 len 回收与总量治理；评估 FramePool 真正接入热路径。

### PF-10 协议/事件/日志热路径重复解析与校验（P2）

- **证据**：auto 模式即使已锁定仍调用 `DetectCodec` 再解码（`protocol_codec.go:216-217`、`connect/protocol.go:249-254`）；`DetectCodec` 仅检查帧头少量字节，开销较小。事件消息解码先 `utf8.Valid`，再 `json.NewDecoder` + `DisallowUnknownFields` + 尾部 JSON 校验（`internal/protocol/event.go:57-68`）；白名单逐项 `TrimSpace` 线性扫描（`internal/protocol/event.go:105`），白名单默认空表快速放行。日志采样启用时，仅非 Error 级且未命中 keep/安全记录的日志执行 `ToLower` + 12 个 `Contains`（`internal/logsample/logsample.go:246,251`）并在全局锁内取时钟（`:293-296`），Error 级直接放行并另需扫描 Attrs；`lograte` 为各计数器独立 `atomic.Int64` CAS（`internal/lograte/lograte.go:100-128`），竞争取决于调用点是否共享计数器。
- **问题**：默认每帧仍有额外头部嗅探（微开销）；事件消息存在多步解码/校验；日志采样启用后存在字符串扫描与全局锁，`LogSampleEnabled` 默认关闭；日志/事件并非默认热路径。
- **建议**：auto 锁定后跳过嗅探；事件单次解码/预建白名单集合；日志采样关键字字节匹配/分片锁；对热路径 benches 纳入门禁。

### PF-11 connect 客户端每连接协程/timer、重连重建与 clientServer 锁（P2）

- **证据**：
  - 默认每连接读循环 + 心跳协程（`connect/client.go:758-779`），心跳复用单个 timer（`:2194-2197`）；正常 context 用 `AfterFunc` 不占常驻协程，`watchContext` 仅 panic 路径启动（`:751-755`）。异步 `SendQueue` 启用后增加独立 worker（`connect/async_send.go:1046-1146`），Send 先复制载荷（`connect/async_send.go:786-788`），Wait 模式每消息建 waiter+chan（`connect/async_send.go:657`）。
  - 重连每次新建 `ClientConnect` 并拷贝配置（`connect/reconnect.go:443-448`）；断线期间不缓存/不补发业务消息（注释说明 `connect/reconnect.go:148-156`，Send 行为见 `connect/reconnect.go:1815,1839`）；重连 loop/notifier 增加协程（`connect/reconnect.go:419,632,1081` 附近）。
  - `WebSocketClientServer` Stop 持全局 mu/RWMutex 多次全量遍历/拷贝，`hasClientClosingByGIDLocked`/`recordPendingLocked` O(N)/O(N·P) 扫描（`connect/clientServer.go:273-311,531-558`）。
- **问题**：大规模连接下默认 O(N) 协程/timer 与唤醒开销；启用 async/reconnect 后进一步增加协程/拷贝/等待；重连风暴与业务重试叠加；断线无缓冲易丢消息并触发业务补偿；clientServer 全局锁扫描阻塞管理操作。
- **建议**：共享写池/批量写、集中时间轮；稳定会话 outbox 或明确可配置缓冲；分片 clientServer 注册表与 GID/pending 索引；复用配置而非每连接深拷贝。

### PF-12 回调/关闭/TLS/配置快照串行与重复克隆（P2）

- **证据**：
  - 启用 callback control 时，回调路径调用 `callbackController()` 并取 `callbackControlMu`（`callback_control.go:48-63`；`127` 为 OnHandshake 路径、`170` 经 `callbackSequencer`（入口 219）在每次入站回调执行时调用，并非每条入站消息/所有回调）；OnConnect/OnAuth 超时后提前释放槽位，但残留 goroutine 与 residual 配额仍占用（`server.go:1421`、`client.go:3883`）；`stopNotify` 默认 sync、关闭并发有限，`pickErrorLocked` 持锁扫描并在取出时搬移队列（`stop_notify.go:442-475`）；`reportError` 仅在同步队列路径且非写协程时最多等待 `clientErrorReportWaitTimeout=500ms`（`client.go:36,1014-1020`）；`finishCloseAfterPanicLocked` 持 `rwMutex` 遍历空间（`client.go:3009-3036`）。
  - TLS 握手回调 `serverCertificate` 取 `tlsReloadMu.Lock`（`tls_server.go:404-409`）；连接构造 `cfg.Clone()` 并在证书分支 `x509.ParseCertificate`/深拷贝（`client.go:583-587`、`internal/config/config.go:230-248`）。
  - 空间模式检查路径调用 `configSnapshot`/解析模式字符串（`space_adapter.go:173-182,241-253`），`validateShadow` 仅在 shadow 模式累计统计（`:978-988`）；入站二进制消息 default 分支取 `callbackCfgMu.RLock`（`client.go:4095`）；`JoinSpace` 取全局 `unreg.relMu` 串行化所有参数非空的 Server.JoinSpace（`server.go:4008-4021`）。
- **问题**：关闭/回调/TLS/空间关系存在全局或粗粒度锁在热路径/握手路径；每连接复制配置与解析证书放大扩容成本；空间模式解析在调用路径上重复，shadow 统计仅 shadow 模式触发。
- **建议**：回调 controller 改原子快路径并分池；关闭回调/错误队列无锁化与快照后锁外清理；TLS 证书槽纯原子读；连接共享不可变配置快照；模式固化到配置快照原子值。

---

## 3. 性能验证与观测架构缺口

### PF-13 性能验证目标与默认配置脱节（P2，治理项）

- **证据**：SLO/压测命令使用 `-write-model pool -write-workers 4` 等 opt-in 运行参数（`docs/performance/slo_decision_2026-12-29.md` §2/§5，L79/93），但默认 `writer_pool_enabled=false`（`internal/config/config.go:178-180`）；PR/nightly 性能门禁主要覆盖 5 个微基准（`.github/workflows/ci.yml:308,319-322`；`.github/workflows/nightly.yml:53,64-67`），PR 使用 `benchtime=100ms -count=1` 且只检查 allocs；nightly 另有 loadtest smoke（`.github/workflows/nightly.yml:277-315`，8 客户端/3s、ramp 50/100/200；另有 TLS ramp-security 20/40），但只检查完整性/goroutine/RSS/alloc，不含 p99。两者均未覆盖默认路径 10k/20k 端到端 p99 与慢消费者。
- **问题**：验收证据与用户默认配置脱节，默认路径可能回归而门禁不触发；性能目标覆盖层级与产品默认不符。
- **建议**：默认路径与池路径分别建立可复现门禁；至少纳入多档负载（1k/10k/20k）与关键分位；把性能模板验证结果与默认配置差异纳入发布检查。

### PF-14 阈值调整、loadtest 干扰、观测导出缺口与已记录未达标项（P2/P3）

- **证据**：
  - 50k 写等待曾按 ≤20k 严格阈值判超，随后在 `slo_decision_2026-12-29.md` 新增 50k N100 参考阈值（write max≤500ms、wait p99≤500ms、wait max≤1.5s）并判定 1h r2 wait max=1,349.3ms 在参考阈值内（`docs/performance/writer_pool_soak_50k_1h_2026-12-29.md:87-88` 注明参考阈值由 1.2s 调至 1.5s）；≤20k 严格阈值不变。属于口径按实测重定，需防止被读成原严格阈值达成。同时 `slo_decision_2026-12-29.md:125` 仍称 pool16 50k “Tier B wait 超阈值”，与 §30/40/123 的 50k 参考达标表述不一致，需统一文档口径。
  - `scripts/loadtest/main.go:1097-1132` 采样路径存在共享互斥锁（`latencyStore` 单锁、每个样本加锁）；50k 1h 证据中 driver heap 峰值约 1.41GiB/RSS 2.18GiB，driver 与 server 同机争用 4 核（`docs/performance/writer_pool_soak_50k_1h_2026-12-29.md:9,59,84`）；无独立 driver 主机/真实网络/目标硬件复验，无外部签核（`docs/performance/slo_decision_2026-12-29.md` §6、`docs/design/evidence_boundaries_2026-12-29.md`）。
  - 默认 `prometheus.MetricsText`（`prometheus/prometheus.go:193-219,280`）包含心跳 shadow 与广播队列计数，但**不包含** `WriterPool*`、`SpaceManagerShadowMismatches` 与广播阶段耗时；WriterPool/Shadow 由 `prometheus/writer_pool_metrics.go:72` 等 opt-in API 导出，广播阶段耗时 opt-in API 位于 `prometheus/broadcast_metrics.go:55-58`。生产若未显式挂载则无法观测对应 SLO 指标。
  - 已记录未闭环：Tier B pool4 20k wait p99≈125.8ms 超 ≤20k 100ms；pool16 10k 105ms 超 Tier A 100ms、20k 279ms 紧邻 300ms 边界；Tier C pool4/pool16 部分超同机记录门槛；慢消费者 fast 瞬态 p99 1.8–4.7s；50k 仅本地 loopback 容量证据无延迟承诺。
- **建议**：冻结阈值前完成默认路径与池路径基线；明确阈值变更记录流程并统一 `slo_decision` 50k 表述；loadtest driver 独立主机/分片直方图；默认导出关键 SLO 指标并纳入告警；对已记录未达标项形成专项整改清单。

---

## 4. 建议推进顺序（供评审，评审时点未实施）

> 本表 P0/P1/P2 为推进批次，不等同于前文问题严重度。

| 阶段 | 目标 | 覆盖问题 | 建议退出条件 |
|---|---|---|---|
| P0 | 对齐默认路径与性能基线：确定写路径单轨/默认策略、默认配置与性能模板差异、默认路径端到端性能门禁 | PF-03、PF-06、PF-13 | 形成书面决策；默认路径 10k/20k/慢消费者门禁可复现；阈值冻结 |
| P1 | 消除默认路径 O(N)/全局锁热点：广播扇出、legacy 心跳、单分片 Map/注册表（PF-04 预算项仅条件启用时生效） | PF-01、PF-02、PF-04、PF-05 | 目标是默认配置下广播/心跳/注册 E2E 分位显著改善；锁等待可观测 |
| P1 | 降低写/回调/配置热路径串行：sendMutex 持锁 I/O、每帧 deadline、回调/关闭串行点、连接配置/证书克隆、TLS 握手锁 | PF-03、PF-12 | 热路径无阻塞 I/O 持锁；扩容时配置/证书克隆不成为瓶颈；压测验证 |
| P2 | 内存与编解码优化：零拷贝 payload、单次封帧、事件单次解码、缓冲回收、FramePool 接入评估 | PF-09、PF-10 | 分配数/峰值 RSS 与长稳 GC 指标下降；基准门禁锁定 |
| P2 | 异步广播/写池深化：auth worker 池、ring queue、快慢隔离、溢出与分片调度 | PF-07、PF-08 | 慢消费者隔离与 10k/20k 尾延迟达到冻结口径；无泄漏/错误 |
| P2 | 客户端库与观测：connect 共享写池/时间轮/会话缓冲、clientServer 分片、loadtest 与默认 Prometheus 指标 | PF-11、PF-14 | 连接规模/重连场景协程与延迟可控；SLO 指标默认可见；独立 driver 证据 |

所有阶段沿用既有门禁（`gofmt`、`go vet`、`go test`/`-race`、`faultinject`、lockgraph `-check`、`releasecheck`、逐包覆盖率）；涉及性能默认行为变化需附基准/压测证据、回滚开关与文档更新；涉及锁变化需重新生成/校验 `docs/design/lock_graph.json`。

---

## 5. 已文档化未达标项与证据边界

- 原 P1-2 “10k p99≤20ms / 20k p99≤100ms” 已按 N100 4 核基线正式撤销并重定义（`docs/performance/slo_decision_2026-12-29.md`）；当前瓶颈按 Tier A/B/C/D 口径跟踪。
- 当前 Tier A/B/C/D 为 N100 内部验收/观测口径，非对外 SLA；Tier C 正式对外值未设定，需独立 driver/真实网络/目标硬件签核。
- 50k 仅本地 loopback 容量证据（10m/30m/1h soak PASS），无延迟承诺；真实生产网络、TLS/Nginx 链路、目标硬件与独立评审未完成。
- 已记录未达标/边界项：Tier B pool4 20k wait p99≈125.8ms 超 ≤20k 100ms；pool16 10k 105ms 超 Tier A 100ms、20k 扇出 p99≈279ms 紧邻 300ms 边界；Tier C pool4/pool16 部分超同机记录门槛。
- 慢消费者隔离新模板下 fast cohort 100%，但瞬态 fast p99 仍为 1.8–4.7s，单帧超过队列预算需提高 `max_queued_bytes`（`docs/performance/slow_consumer_large_message_eval_2026-12-29.md`）。
- 广播批处理默认保持 1（`docs/performance/broadcast_batch_validation_2026-12-29.md`）；writer 池整体 opt-in 关闭，池启用时 `writer_pool_batch_size` 默认 32，fast_gated 下仅 wake/requeue/吞吐控制面收益（pool wait p99 反恶化约 25 倍），分配不变且尾部恶化；`docs/performance/slo_decision_2026-12-29.md:125` 与 §30/123 的 pool16 50k 表述在评审时点需统一（后续 PRF-1 治理已统一，见 fix_plan §9/PF-14）。
- 本报告中的性能影响大多来自静态代码分析，**未在本轮重新测量**；正式整改前应补充对应 profile/压测/长稳证据。

---

## 6. 未纳入本报告范围

- 功能正确性、并发竞态、安全边界问题不在本轮展开（见 `docs/design/design_issues_report_round6.md` 及相关报告）。
- 未重跑 10k/20k/50k 压测、慢消费者矩阵、benchstat 与长稳；未做真实网络/TLS/Nginx/生产硬件验证。
- 未修改任何代码、配置或测试；本报告不构成性能整改承诺或外部验收签核。

---

## 7. 附录：审查方法与参考证据

审查方式：

> 路径约定：文中未带目录前缀的性能文档名均位于 `docs/performance/`，设计文档均位于 `docs/design/`；`prometheus.go` 位于 `prometheus/`，`ci.yml`/`nightly.yml` 位于 `.github/workflows/`。

- 12 个只读子代理按域并行静态审查并交叉核对；关键引用经人工复核。
- 基线门禁参考前序验证记录：`go build ./...`、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 -timeout=5m -shuffle=on ./...`、`lockgraph -check`、`releasecheck` 均通过（代码基线 `f097286`）。
- 性能数值仅引用以下既有文档证据，不新增测量结论：
  - `docs/performance/slo_decision_2026-12-29.md`
  - `docs/performance/p1_2_target_review_2026-12-27.md`
  - `docs/performance/writer_pool_workers_ab_2026-12-27.md`
  - `docs/performance/writer_pool_soak_50k_1h_2026-12-29.md`
  - `docs/performance/slow_consumer_large_message_eval_2026-12-29.md`
  - `docs/performance/broadcast_batch_validation_2026-12-29.md`
  - `docs/design/observability_monitoring_2026-12-29.md`
  - `docs/design/evidence_boundaries_2026-12-29.md`
  - `docs/design/design_issues_report_round6.md`

统计与代码规模参考：

- 根包生产代码 20,955 行 / 29 文件；`server.go` 4,243 行 / 160 字段；`client.go` 4,182 行 / 86 字段；`space_async.go` 2,336 行；`writer_pool.go` 1,154 行；`connect` 生产代码 7,912 行（详见第六轮报告的统计口径）。
- lockgraph 基线：当前 119 节点 / 103 边 / 197 未解析（100/56/157、98/54/157 为历史）（`docs/design/lock_graph.json`；评审时点为 80 节点 / 42 边 / 143 未解析）。
