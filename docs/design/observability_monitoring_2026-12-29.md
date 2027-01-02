# 生产可观测性与监控清单（2026-12-29）

> 状态：**监控清单与阈值建议（基于仓库现有 `ServerStats` 与 `prometheus` 导出字段核对）**。**2027-01-01 工作树实施（未提交）同步**：默认化/API 变化不改变本清单的指标导出边界与阈值口径——`heartbeat_scan_mode` 默认 `index`、`server_clients_shards` 默认 16、`shared_payload_single_charge` 默认 true、`on_connect_combined_quota` 默认真（均保留显式回退）；新增 `client_error_report_mode` 默认 `sync`（显式 `async` 复用服务端有界错误队列，回退 sync/省略）；移除 `Server.callbackCfgMu`/公开 `OnBinaryMessage` 字段（`SetOnBinaryMessage`/`BinaryRouter` 唯一路径）；writer 池启用时默认 PF-08 快慢队列/优先级/老化/慢写驱逐（`writer_pool_enabled` 默认仍 false、`WriterPoolSlowWriters` 仍为写耗时 ≥100ms 的慢写次数统计，慢客户端队列/老化/驱逐仅在池内部影响调度，内部 legacyPolicy 可回退）；protocol `DecodeFrameView`/池化 API/FramePool 加固/logsample 16 分片已实现但默认 API 自动接入未启用；lockgraph 当前 119 节点 / 103 边 / 197 未解析（100/56/157、98/54/157 为历史）。外部生产签核/阈值校准仍待目标硬件与真实流量，不伪造 PASS/数值。本文档只做文档与清单，不修改默认导出实现；WriterPool*/SpaceManagerShadow 与广播阶段指标已提供独立 opt-in 导出 API（默认 `prometheus.MetricsText`/`Handler` 输出仍不含，需显式接入或使用独立 `prometheus/metricsadmin` 服务，见 [`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md) 与下方 §1.1.1）。**2026-12-31 更新（PRF-6b 部分）**：`prometheus/metricsadmin` 新增 `broadcast_metrics` 开关（nil 默认开启、显式 `false` 关闭），合并输出默认指标 + WriterPool/SpaceManagerShadow + 广播阶段耗时/队列指标；并新增可选 `callback_metrics` 开关（`CallbackMetrics *bool`，nil 默认 false、显式 `true` 才合并 `CallbackMetricsText`）；默认 `prometheus.MetricsText`/`Handler` 仍保持不变，默认端点是否合入这些指标待 PRF-2 决策评审（见 §1.1.1）。所有字段名已在仓库内 grep 核对（`server.go` 的 `ServerStats`、`scripts/loadtest/main.go` 的 `selectedStats`/JSON 导出、`prometheus/prometheus.go`、`prometheus/broadcast_metrics.go`、`prometheus/writer_pool_metrics.go` 与 `prometheus/metricsadmin/metricsadmin.go`）。阈值为内部观测/告警建议基线（同机 N100 4 核 loopback 证据校准），不是生产 SLA；生产阈值需按目标硬件与真实流量校准并另行签核。

## 1. 数据源与采集方式

### 1.1 仓库已有导出能力（已核对）

1. **`ws.ServerStats`（`ServerStats()`/`Server.Stats()`）**
   - `server.go` 定义 `type ServerStats struct`（连接、空间、队列、心跳、广播、停止通知、预算/shadow、writer 池等字段），`func (ws *Server) Stats() ServerStats` 返回快照，nil 安全。
   - `ServerStats` 包含本文所需的全部 writer 池/广播/停止通知/预算/shadow 字段；`WriterPool*` 字段在开启 writer pool 时填充，未开启时为零值，`WriterPoolMode` 为 `"pool"` 或空/非 pool。
2. **`prometheus` 包（opt-in 文本导出，无第三方依赖）**
   - `prometheus.Handler(source)`（`StatsSource` 接口，`*ws.Server` 满足）挂载 HTTP 端点，输出 `text/plain; version=0.0.4`；`prometheus.WriteMetrics(w, stats)`/`MetricsText(stats)` 直接导出默认指标；另有 `prometheus.ClientHandler`/`WriteClientMetrics`，以及 opt-in `WriteCallbackMetrics`/`CallbackMetricsText`（回调观测；独立 opt-in API，`metricsadmin` 仅在显式 `callback_metrics: true` 时合并，默认关闭）、`WriteBroadcastMetrics`/`BroadcastMetricsText`（SpaceBroadcast 阶段耗时/队列等待/批次等详细字段）、`WriteWriterPoolMetrics`/`WriterPoolMetricsText`（全部 writer 池数值字段与 `SpaceManagerShadowMismatches`）。这些均不自动注册路由，需应用自行挂载与采集，且 opt-in API 不改变默认 `Handler`/`WriteMetrics`/`MetricsText` 输出。
   - **已核对默认 `prometheus.WriteMetrics` 已导出且与本清单相关的指标（真实存在）**：
     - 连接/队列：`ws_server_clients`（`Clients`）、`ws_server_spaces`（`Spaces`）、`ws_server_pending_connections`（`PendingConnections`）、`ws_server_global_queued_bytes`（`GlobalQueuedBytes`）、`ws_server_closing_clients`（`ClosingClients`）、`ws_server_stopping`（`Stopping`）、`ws_server_stop_remaining_clients`（`StopRemainingClients`）。
     - 广播：`ws_server_space_broadcast_queue_depth`、`ws_server_space_broadcast_queue_bytes`、`ws_server_space_broadcast_queue_full_total`（`SpaceBroadcastQueueFull`）、`ws_server_space_broadcast_failed_total`（`SpaceBroadcastFailed`）、`ws_server_space_broadcast_auth_timeouts_total`（`SpaceBroadcastAuthTimeouts`）、`ws_server_space_broadcast_auth_capacity_exhausted_total`（`SpaceBroadcastAuthCapacityExhausted`）、`ws_server_space_broadcast_auth_rejected_total`（`SpaceBroadcastAuthRejected`）、`ws_server_space_broadcast_rejected_total`、`ws_server_space_broadcast_completed_total`、`ws_server_space_broadcast_enqueued_total`、`ws_server_space_broadcast_canceled_total`、`ws_server_space_broadcast_deleted_total`、`ws_server_space_broadcast_active_spaces`、`ws_server_space_broadcast_active_tasks`、`ws_server_space_broadcast_auth_active`、`ws_server_space_broadcast_auth_residual`。
     - 停止通知：`ws_server_stop_notify_dropped_total`（`StopNotifyDropped`）、`ws_server_stop_notify_queue_full_total`（`StopNotifyQueueFull`）、`ws_server_stop_notify_panics_total`（`StopNotifyPanics`）、`ws_server_stop_notify_queue_depth`（`StopNotifyQueueDepth`）、`ws_server_stop_notify_workers`（`StopNotifyWorkers`）、`ws_server_stop_callbacks_pending`、`ws_server_stop_callback_wait_timeout_total`。
     - 预算/心跳 shadow：`ws_server_budget_anomalies_total`（`BudgetAnomalies`）、`ws_server_force_settled_entries_total`（`ForceSettledEntries`）、`ws_server_heartbeat_shadow_checks_total`（`HeartbeatShadowChecks`）、`ws_server_heartbeat_shadow_mismatches_total`（`HeartbeatShadowMismatches`）、`ws_server_heartbeat_shadow_qualified`（`HeartbeatShadowQualified`）、`ws_server_heartbeat_timeouts_total`（`HeartbeatTimeouts`）。
     - 认证/OnConnect：`ws_server_auth_residual`、`ws_server_auth_timeouts_total`、`ws_server_on_connect_active`、`ws_server_on_connect_residual`、`ws_server_on_connect_timeouts_total`。
     - 停止阶段耗时：`ws_server_stop_duration_nanoseconds`、`ws_server_stop_remaining_clients`、`ws_server_stop_heartbeat_nanoseconds`、`ws_server_stop_inflight_nanoseconds`、`ws_server_stop_http_shutdown_nanoseconds`、`ws_server_stop_wait_group_nanoseconds`、`ws_server_stop_release_task_nanoseconds`、`ws_server_stop_clear_spaces_nanoseconds`。
   - **opt-in 广播详细指标（`prometheus.WriteBroadcastMetrics`/`BroadcastMetricsText`，默认 `Handler` 不包含）**：`ws_server_space_broadcast_queue_wait_nanoseconds_total`、`ws_server_space_broadcast_queue_wait_max_nanoseconds`、`ws_server_space_broadcast_snapshot_nanoseconds_total`、`ws_server_space_broadcast_snapshot_max_nanoseconds`、`ws_server_space_broadcast_fanout_nanoseconds_total`、`ws_server_space_broadcast_fanout_max_nanoseconds`、`ws_server_space_broadcast_worker_queue_depth`、`ws_server_space_broadcast_batches_total`、`ws_server_space_broadcast_worker_drains_total`、`ws_server_space_broadcast_worker_drained_jobs_total`、`ws_server_space_broadcast_batch_size`、`ws_server_space_broadcast_sync_*`。
   - **Writer 池与 space manager shadow：已提供 opt-in 导出 API（默认输出仍不含，需显式接入）**：
     - 默认 `prometheus.WriteMetrics`/`Handler` 仍不包含 `WriterPool*` 与 `SpaceManagerShadowMismatches`，以保持既有默认输出契约不变。
     - 新增 `prometheus.WriterPoolMetricsText(stats)`/`prometheus.WriteWriterPoolMetrics(w, stats)`，导出全部 writer 池数值/布尔字段：`ws_server_writer_pool_enabled`（`WriterPoolEnabled`）、`ws_server_writer_pool_workers`、`ws_server_writer_pool_busy_workers`、`ws_server_writer_pool_pending_clients`、`ws_server_writer_pool_active_clients`、`ws_server_writer_pool_overflow_workers`、`ws_server_writer_pool_wakes_total`、`ws_server_writer_pool_coalesced_wakes_total`、`ws_server_writer_pool_writes_total`、`ws_server_writer_pool_write_nanoseconds_total`、`ws_server_writer_pool_write_max_nanoseconds`、`ws_server_writer_pool_write_p50/p95/p99_nanoseconds`、`ws_server_writer_pool_wait_nanoseconds_total`、`ws_server_writer_pool_wait_max_nanoseconds`、`ws_server_writer_pool_wait_p50/p95/p99_nanoseconds`、`ws_server_writer_pool_write_errors_total`、`ws_server_writer_pool_write_close_errors_total`、`ws_server_writer_pool_write_timeouts_total`、`ws_server_writer_pool_panics_total`、`ws_server_writer_pool_drain_timeouts_total`、`ws_server_writer_pool_force_closed_total`、`ws_server_writer_pool_batch_requeues_total`、`ws_server_writer_pool_slow_writers_total`，以及 `ws_server_space_manager_shadow_mismatches_total`（`SpaceManagerShadowMismatches`）。
     - 字符串字段 `WriterPoolMode`/`SpaceManagerMode` 按无 label 的基线约定不导出（`WriterPoolEnabled` 已表达是否启用 pool）；`SpaceManagerShadowChecks` 不在本次 API 范围内，如需可结合 `Stats()`/loadtest JSON 观测。
     - 若需在 `/metrics` 暴露上述指标，应用必须在自定义 `/metrics` handler 中显式把 `prometheus.WriteWriterPoolMetrics(w, srv.Stats())`（或 `WriterPoolMetricsText`）与默认 `Handler` 输出合并/分端点挂载；未显式接入时默认 `/metrics` 不会出现这些指标。
     - `SpaceManagerShadowMismatches` 已通过同一 opt-in API 导出为 `ws_server_space_manager_shadow_mismatches_total`；`SpaceManagerShadowChecks` 仍不在默认或本次 opt-in 指标中，可通过 `Stats()`/loadtest JSON 或日志观测。
     - `ServerStats` 的字符串/枚举字段（如 `State`、`BudgetMode`、`HeartbeatScanMode`、`StopNotifyMode`、`StopLastErrorStage`）按导出包设计不进入默认文本；`StopLastErrorStage` 需通过 `Stats()`/日志/自定义导出观测。
     - goroutine / FD / RSS / CPU 不是 `ServerStats` 字段；`prometheus` 包不采集进程指标。生产需由 Go 运行时指标（`runtime/metrics`、`runtime.NumGoroutine` 等）与进程/节点导出器（`/proc/<pid>/status` 的 VmRSS、`/proc/<pid>/fd` 计数、cgroup memory/CPU、`process_resident_memory_bytes`/`process_open_fds` 等）提供。
   - **采集建议**：
     - 应用侧挂载默认指标：`mux.Handle("/metrics", prometheus.Handler(srv))`；需要广播阶段细分时另行输出 `prometheus.BroadcastMetricsText(srv.Stats())` 到独立端点（避免与默认输出重复）；需要 writer 池/space manager shadow 指标时在 `/metrics` handler 中显式追加 `prometheus.WriteWriterPoolMetrics(w, srv.Stats())`（或在独立端点输出 `WriterPoolMetricsText(srv.Stats())`），并据下方 `ws_server_writer_pool_*`/`ws_server_space_manager_shadow_mismatches_total` 配置告警规则。默认 `prometheus.Handler` 不自动包含这些 opt-in 指标。
     - 压测/验收采集：`scripts/loadtest -role server ... -stats-interval 2s` 输出周期 `SERVER_SNAPSHOT`、`SERVER_FINAL`、`# ServerStats selected:` 与 `-out *.json` 的 `server.snapshots[]/server.server_stats`；独立 driver 同理输出 `STAGES/FINAL` 与 `cohorts`。这些 JSON 已包含完整 `WriterPool*` 字段（已核对 `selectedStats` 的 JSON 标签）。
     - 采样节奏：生产 Prometheus scrape 建议 5–15s；压测 server `-stats-interval 1–2s`；停止/慢消费者事件窗口可临时缩短至 1s。告警建议基于增量（`increase`/`rate`）与持续窗口，避免单点快照抖动。

### 1.1.1 `prometheus/metricsadmin` 独立内部服务与指标合并开关（2026-12-31 更新）

`prometheus/metricsadmin` 提供配置化独立内部 `/metrics` HTTP 服务（`LoadConfig`/`Start`/`Shutdown`/`Err`，支持 TLS/mTLS、Basic Auth、GET/HEAD/405；不自动启动、不注册到 `ws.Server` 或 Kratos 路由，需调用方显式启用）。其输出为以下默认三段 + 可选回调段**合并**（均来自同一份 `source.Stats()` 快照）：

1. 默认指标：`prometheus.MetricsText(stats)`（始终输出）。
2. WriterPool/SpaceManagerShadow 指标：`prometheus.WriterPoolMetricsText(stats)`，由 `writer_pool_metrics` 开关控制——配置字段 `WriterPoolMetrics *bool`，**nil/未配置默认开启**，显式 `false` 关闭。
3. 广播阶段耗时/队列指标：`prometheus.BroadcastMetricsText(stats)`，由 `broadcast_metrics` 开关控制——配置字段 `BroadcastMetrics *bool`，**nil/未配置默认开启**，显式 `false` 关闭（PRF-6b 新增；此前 metricsadmin 仅合并默认 + WriterPool/SpaceManagerShadow）。
4. 可选回调观测指标：`prometheus.CallbackMetricsText(stats)`，由 `callback_metrics` 开关控制——配置字段 `CallbackMetrics *bool`，**nil/未配置默认关闭**，仅显式 `true` 才合并（与本服务另外两个默认开启的 opt-in 开关不同；默认 `prometheus.MetricsText`/`Handler` 仍不含回调指标）。

配置示例（显式开启独立服务并默认合并三类指标）：

```json
{
  "enabled": true,
  "addr": "127.0.0.1:19090",
  "path": "/metrics",
  "writer_pool_metrics": true,
  "broadcast_metrics": true,
  "callback_metrics": false
}
```

边界说明：

- **默认端点不变**：`prometheus.MetricsText`/`prometheus.Handler` 默认输出仍只包含既有默认指标子集，不包含 `WriterPool*`、`SpaceManagerShadowMismatches`、广播阶段耗时/队列指标与回调指标；只有显式启用 `metricsadmin` 或显式挂载对应 opt-in API 时才会出现这些指标（`metricsadmin` 默认三段不包含回调指标；`callback_metrics: true` 时才追加 `CallbackMetricsText`）。
- **开关语义**：`writer_pool_metrics`/`broadcast_metrics`/`callback_metrics` 仅在 `metricsadmin` 服务内生效；`writer_pool_metrics`/`broadcast_metrics` 显式 `false` 可分别关闭对应合并段（例如只需默认 + WriterPool 指标时可设 `"broadcast_metrics": false`），`nil` 或省略默认开启；`callback_metrics` 的 `nil`/省略默认关闭，仅显式 `true` 开启。`metricsadmin` 的 `Validate`/JSON 严格加载仍拒绝未知字段。
- **待决策**：是否将 `WriterPool*`/`SpaceManagerShadow`/广播阶段指标合入默认 `prometheus` 端点，仍待 PRF-2 默认化决策评审（见 [`../performance/prf2_defaultization_decision_2026-12-31.md`](../performance/prf2_defaultization_decision_2026-12-31.md)）；本文不改变默认导出边界，也不将 metricsadmin 合并输出描述为默认端点行为。

## 2. 监控清单（ServerStats 字段核对 + 建议告警阈值）

> 下表中“Prometheus 默认导出”列标“无”表示字段真实存在于 `ServerStats`/loadtest JSON，但默认 `prometheus.WriteMetrics` 未导出，需按说明显式接入；标“opt-in”表示需显式挂载 `WriteBroadcastMetrics` 或 `WriteWriterPoolMetrics`（默认 `/metrics` 不包含）。“建议阈值”为内部告警建议，非对外 SLA；`0`/严格阈值表示正常情况下不应出现，首次出现即应告警/排查。

### 2.1 Writer 池（核心：慢消费者隔离与写路径健康）

| ServerStats 字段（真实存在） | 类型 | Prometheus 默认导出 | 含义/口径 | 建议告警阈值（内部） | 排查动作 |
|---|---|---|---|---|---|
| `WriterPoolMode` / `WriterPoolEnabled` / `WriterPoolWorkers` | string/bool/int | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_enabled`/`ws_server_writer_pool_workers`；`WriterPoolMode` 字符串不导出） | 是否启用 pool、生效 worker 数（默认 opt-in false；候选 workers=4） | 期望 `WriterPoolMode=="pool"` 且 `Workers==4`（启用时）；配置不一致告警 P3 | 检查配置/模板与 `-write-model/-write-workers` 覆盖；确认是否误开/误关 |
| `WriterPoolBusyWorkers` / `WriterPoolPendingClients` / `WriterPoolActiveClients` | int gauge | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_busy_workers`/`pending_clients`/`active_clients`） | 当前忙碌 worker、等待 pending 客户端、活跃连接 | `PendingClients > 0` 持续 30s 且 `BusyWorkers==Workers`（饱和）→ P2；`PendingClients` 持续增长或 >100（10k 规模）→ P2；Stop 后 `PendingClients != 0` → P1 | 对照 `WriterPoolWaitP99/MaxNanos`、`SlowWriters`、慢消费者比例；检查慢连接写阻塞/队列预算；评估溢出 worker 与 `write_timeout`；必要时关闭 pool 回滚 |
| `WriterPoolOverflowWorkers` | int gauge | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_overflow_workers`） | 当前溢出 worker 数（`overflow_workers` 策略；压力用例实测快照峰值 4，收尾 0） | Stop 后 `!=0` → P1（清理残留）；运行期持续 `>0` 超过 5m 或高于配置上限 → P2；注意验证 §5.3/soak r3 记录过 `s=wake` 重置空闲计时导致空闲溢出 worker 短暂驻留（`BusyWorkers=0` 仍显示 1/4，末值 0），需结合 `BusyWorkers/PendingClients` 判断，不单凭瞬时 gauge 回滚 | 检查 watchdog/溢出配置与唤醒频率；若伴随 PendingClients/写等待升高按写饱和处理；Stop 后仍非 0 视为残留缺陷 |
| `WriterPoolSlowWriters` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_slow_writers_total`） | 单次写耗时 ≥100ms 的软信号计数（**非错误/非丢包**；soak r3 观测 13，压力用例 21/25） | 增量在正常流量下持续 >0/分钟或与 `WaitP99`/`WriteMaxNanos` 同步升高 → P2 观察/告警；不单独作为故障判定 | 检查慢消费者/TCP 背压/GC/CPU；对齐 `WriterPoolWriteMaxNanos`、`WriterPoolWaitMaxNanos` 与 `SlowWriters` 时间点；确认是否只发生在慢 cohort |
| `WriterPoolWriteErrors` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_write_errors_total`） | 写错误总数（含关闭类；活跃感知写错误 = `WriterPoolWriteErrors - WriterPoolWriteCloseErrors`，soak r3 定义） | **活跃写错误增量 >0 → P1**；`WriteErrors` 总量增长需立即拆分 `WriteCloseErrors` 判断是否关闭窗口 | 看错误分类/日志/慢连接；若活跃写错误或伴随 `Panics` 立即关闭 pool 回滚；保留 `server.json`/快照 |
| `WriterPoolWriteCloseErrors` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_write_close_errors_total`） | 关闭/对端关闭窗口的非超时写错误（`EPIPE/ECONNRESET/ECONNABORTED/ErrCloseSent/io.ErrClosedPipe` 等归关闭类；soak r3 关闭窗口=0） | 非关闭窗口出现增量 → P2/P1（按活跃错误处理）；关闭窗口增长作为观察，需确认 `WriteErrors - WriteCloseErrors == 0` 且清理归零 | 对照时间窗口是否处于 Stop/慢消费者隔离关闭；若非关闭窗口增长，按活跃写错误排查/回滚 |
| `WriterPoolWriteTimeouts` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_write_timeouts_total`） | 写超时计数（`write_timeout_seconds`，压力用例 pool4=13/pool16=4） | 正常默认矩阵 `>0` → P1/P2 回归；压力/慢隔离场景按有界计数评审，不设统一放行阈值；持续增长 → P1 | 检查慢消费者写阻塞、写超时配置、网络/对端读阻塞；评估隔离策略与队列预算；必要时回滚 pool |
| `WriterPoolDrainTimeouts` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_drain_timeouts_total`） | 关闭排空超时（压力用例 20/24；默认短时用例 0） | 正常默认场景 `>0` → P1/P2；压力场景有界增长且集中在慢连接 → P2 记录，持续/扩散 → P1 | 检查慢连接关闭排空时长、`slow_consumer_max_drops`/队列预算；确认 `ForceClosed` 与清理结果对应慢 cohort |
| `WriterPoolForceClosed` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_force_closed_total`） | 排空超时后强制关闭连接计数（压力用例 20/24；默认短时用例 0） | 正常默认场景 `>0` → P1（隔离/预算异常或回归）；压力场景有界且仅慢连接可接受但必须告警 P2 并审计；非慢连接出现 → P1 | 对照慢连接数/关闭原因/队列满；检查 `SpaceBroadcastFailed` 与 fast cohort 完整率；轮询排查为何排空超时 |
| `WriterPoolPanics` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_panics_total`） | writer 池 panic 恢复计数 | **>0 → P1** | 立即保存日志/堆栈，关闭 pool 回滚，排查并发/关闭竞态 |
| `WriterPoolWriteP50/P95/P99Nanos`、`WriterPoolWriteMaxNanos` | int64 | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_write_p50/p95/p99_nanoseconds`、`..._write_max_nanoseconds`） | 单次 socket 写耗时近似分位/最大（Tier B 写完成口径，单位 ns；约 1/8 桶内误差） | 建议 Tier B 基线：≤20k 为 `p50>50µs`、`p99>5ms`、`max>50ms`（5–10m 窗口）→ P2 告警/观察；50k 容量档 N100 参考为 `max>500ms`（`p99>5ms` 同前），仅作容量回归参考；production 需按硬件校准 | 对照 `SlowWriters`、慢消费者、CPU/GC；定位慢连接写阻塞与 worker 数；检查是否需调整 worker/溢出/写超时 |
| `WriterPoolWaitP50/P95/P99Nanos`、`WriterPoolWaitMaxNanos` | int64 | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_wait_p50/p95/p99_nanoseconds`、`..._wait_max_nanoseconds`） | 入队到 worker 取走的排队等待近似分位/最大（Tier B；P3 50k/pool4 观测 wait p99 436.2ms、max 1.007s，1h r2 复跑 wait p99 436.2ms、max 1.349s，均在 N100 50k 容量档参考阈值 p99≤500ms/max≤1.5s 内；50k 仅容量回归参考，非延迟承诺） | 建议基线：≤20k `wait p99>100ms` 或 `max>200ms`（持续）→ P2；50k 容量档 N100 参考 `wait p99>500ms` 或 `max>1.5s`（仅容量回归参考）；`PendingClients>0` 且上升 → P2/P1 | 检查 worker 饱和、慢写占住 worker、批处理/唤醒；评估 pool 回滚或 worker/溢出策略；结合 `BusyWorkers` |
| `WriterPoolWakes` / `WriterPoolCoalescedWakes` / `WriterPoolBatchRequeues` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_writer_pool_wakes_total`/`coalesced_wakes_total`/`batch_requeues_total`） | 唤醒/合并唤醒/批处理重入队（常规 10k/20k 负载 `CoalescedWakes=0`、`BatchRequeues=0`；50k soak/慢消费者场景可观测到非零值，如 50k soak `BatchRequeues=7`） | 无固定阈值；若 `CoalescedWakes/Wakes` 长期为 0 且预期批处理场景，检查批处理/负载模型；`BatchRequeues` 异常增长 → P2 观察 | 对照消息间隔/广播频率/批处理配置（`SetSpaceBroadcastBatchSize`）；确认是否触发预期路径 |

### 2.2 广播与空间队列

| ServerStats 字段 | 类型 | Prometheus 默认导出 | 含义 | 建议告警阈值（内部） | 排查动作 |
|---|---|---|---|---|---|
| `SpaceBroadcastQueueFull` | uint64 counter | `ws_server_space_broadcast_queue_full_total` | 空间广播队列满事件（默认矩阵/soak 硬门禁 0） | **增量 >0 → P1/P2**（硬门禁字段；首次出现即告警排查；生产按业务容忍度确定升级级别） | 检查 `space_broadcast_queue_size/queue_bytes`、worker 数、慢消费者/写阻塞；确认广播是否被拒绝/丢失与 fast cohort 影响；必要时限流/回滚异步广播配置 |
| `SpaceBroadcastFailed` | uint64 counter | `ws_server_space_broadcast_failed_total` | 广播失败（含提交/任务失败等；soak r3/默认矩阵门禁 0；慢隔离压力下可能计入慢连接隔离失败） | 正常场景增量 >0 → P1；慢隔离场景需与 `SpaceBroadcastAuth*`/慢连接关联审计，非慢连接失败 → P1 | 查广播错误样本/日志、`SpaceBroadcastRejected/AuthRejected/AuthTimeouts`、慢连接是否被隔离；核对 `BroadcastCompleted` 与 expected |
| `SpaceBroadcastAuthTimeouts` / `SpaceBroadcastAuthCapacityExhausted` / `SpaceBroadcastAuthRejected` | uint64 counter | `ws_server_space_broadcast_auth_timeouts_total` / `..._capacity_exhausted_total` / `..._rejected_total` | 异步广播认证执行器超时/容量耗尽/拒绝 | 正常增量 >0 → P2/P1（soak r3 全 0）；容量耗尽/持续超时 → P1 | 检查 `space_broadcast_auth_workers/auth_timeout_seconds`、认证并发与慢连接；评估容量配置/回滚 |
| `SpaceBroadcastRejected` / `SpaceBroadcastCanceled` / `SpaceBroadcastDeleted` | uint64 counter | 已导出（`..._rejected_total` 等） | 广播被拒绝/取消/空间删除 | `Canceled` 在停止/空间删除窗口出现需对照；非预期 `Rejected` 增长 → P2；`Deleted` 对照空间生命周期 | 对照空间删除/Stop 事件与配置上限；检查调用方是否在停止后继续广播 |
| `SpaceBroadcastQueueDepth` / `SpaceBroadcastQueueBytes` | int/int64 gauge | `ws_server_space_broadcast_queue_depth` / `..._queue_bytes` | 异步广播队列当前深度/字节 | 持续 > 配置 `space_broadcast_queue_size` 的 80%（示例配置 4096 → >3276）或 `queue_bytes` > 80% `space_broadcast_queue_bytes`（134217728 → >107MiB）→ P2；接近 100% → P1 | 检查广播生产速率、worker 消费、慢连接/写阻塞；结合 `QueueFull`、`ActiveTasks`、`WorkerQueueDepth`（opt-in）排查 |
| `SpaceBroadcastActiveTasks` / `SpaceBroadcastActiveSpaces` | int | 已导出 | 活跃广播 task/space | 持续高且队列积压 → P2 | 检查广播扇出与 worker 并发；评估广播频率/payload |
| `SpaceBroadcastFanoutMaxNanos` / `SpaceBroadcastQueueWaitMaxNanos`（及 Sync*） | int64 | opt-in（`WriteBroadcastMetrics`） | 入队/扇出阶段最大耗时（注意 Async `task.Wait` 入队口径不含 socket 写完成） | 建议对照 SLO Tier A：10k p99≤100ms/20k≤300ms（hold 快照）；生产按目标硬件校准。`FanoutMaxNanos` 异常尖峰 → P2 | 区分入队慢（fanout/预算/锁竞争）与写完成慢（`WriterPoolWrite*`）；检查 worker/批处理/空间成员规模 |

### 2.3 停止通知与关闭残留

| ServerStats 字段 | 类型 | Prometheus 默认导出 | 含义 | 建议告警阈值（内部） | 排查动作 |
|---|---|---|---|---|---|
| `StopNotifyDropped` | uint64 counter | `ws_server_stop_notify_dropped_total` | 停止通知丢弃计数（异步通知队列满/关闭窗口；soak r3 关闭窗口 4,804、压力 pool16 459，非关闭窗口 0） | 正常稳态增量 >0 → P2；关闭/大批量断开窗口增长为预期观察，但需记录并与 `StopNotifyQueueFull` 关联；持续高/伴随回调缺失 → P1 | 检查 `stop_notify_queue_size`（性能配置 4096）、`stop_notify_workers`（8）、`StopNotifyQueueFull`；确认丢弃只发生于关闭窗口且业务可接受；需要不丢通知时调大队列/评估语义 |
| `StopNotifyQueueFull` | uint64 counter | `ws_server_stop_notify_queue_full_total` | 停止通知队列满次数 | 增量 >0 → P2（与 Dropped 同步排查） | 同上；检查集中关闭规模与队列容量 |
| `StopNotifyPanics` | uint64 counter | `ws_server_stop_notify_panics_total` | 停止通知 panic 恢复 | **>0 → P1** | 保存日志/堆栈，排查回调 panic；评估关闭/回滚 |
| `StopNotifyQueueDepth` / `StopNotifyWorkers` / `StopCallbacksPending` / `StopCallbackWaitTimeout` | int/gauge/uint64 | 已导出 | 停止通知队列深度/worker/待处理回调/等待超时 | `QueueDepth` 接近 `stop_notify_queue_size` 80% → P2；`StopCallbacksPending` 持续高或 Stop 后不归零 → P1/P2；`StopCallbackWaitTimeout` 增量 >0 → P2 | 检查关闭回调耗时/阻塞、关闭并发与超时配置；Stop 完成时间与阶段耗时 |
| `Clients` / `Spaces` | int | `ws_server_clients` / `ws_server_spaces` | 当前客户端/空间数 | Stop 完成后（宽限期如 30s 内）仍 `Clients!=0` 或 `Spaces!=0` → P1；运行期连接异常骤降/泄漏按业务基线告警 | 检查关闭流程/残留连接、`StopRemainingClients`、`ClosingClients`、`StopLastErrorStage`（需 Stats/日志）；确认是否 `Stop(ctx)` 成功；保留 goroutine/pprof |
| `StopRemainingClients` | int | `ws_server_stop_remaining_clients` | Stop 过程中剩余客户端 | Stop 期间持续 >0 或超时未归零 → P1 | 检查关闭并发 `StopClientConcurrency`/慢连接关闭阻塞/回调；查看 Stop 阶段耗时 |
| `ClosingClients` / `ClosingClientsRunning` / `ClosingClientsQueued` | int | 已导出 | 正在关闭/运行/排队的关闭任务 | 持续高且 `Queued` 增长 → P2；Stop 后残留 → P1 | 检查关闭并发/慢连接排空、写超时/队列预算；结合 `WriterPoolDrainTimeouts/ForceClosed` |
| `Stopping` | bool | `ws_server_stopping` | 是否处于停止中 | 长期 `1` 且无完成 → P1 | 查看 Stop 阶段耗时字段与 `StopLastErrorStage`；排查阻塞回调/客户端关闭 |
| `StopLastErrorStage` | string | 无（字符串不导出） | Stop 失败阶段（需通过 `Stats()`/日志自定义导出） | 非空且 Stop 未完成 → P1 | 结合错误日志/`StopRemainingClients` 定位阶段，保存现场并复查回滚 |

### 2.4 预算、shadow 与正确性

| ServerStats 字段 | 类型 | Prometheus 默认导出 | 含义 | 建议告警阈值（内部） | 排查动作 |
|---|---|---|---|---|---|
| `HeartbeatShadowMismatches` | uint64 counter | `ws_server_heartbeat_shadow_mismatches_total` | 心跳索引 shadow 与旧路径失配 | **增量 >0 → P1（正确性）** | 保留 `HeartbeatShadowChecks`/`HeartbeatShadowQualified` 与日志；关闭/回滚心跳索引优化（`heartbeat_scan_mode` 回退）并按流程排查 |
| `SpaceManagerShadowMismatches` | uint64 counter | opt-in（`WriteWriterPoolMetrics`：`ws_server_space_manager_shadow_mismatches_total`；默认未导出） | 空间管理器 shadow 失配 | **增量 >0 → P1（正确性；需显式挂载 opt-in API，否则只能靠 Stats/loadtest/日志发现）** | 在 `/metrics` 显式挂载 `WriteWriterPoolMetrics` 或周期快照监控；保留空间/成员状态，回滚相关空间管理器改动 |
| `BudgetAnomalies` | uint64 counter | `ws_server_budget_anomalies_total` | 共享帧/流控预算异常 | **增量 >0 → P1** | 检查 `SharedFramesActive/SharedFrameBytes`、`FrameBudgetReserves/Releases`；回滚共享帧单次计费/预算相关变更，保留快照 |
| `ForceSettledEntries` | uint64 counter | `ws_server_force_settled_entries_total` | 强制结算（预算条目）计数（soak/默认矩阵硬门禁 0） | 正常稳态增量 >0 → P1；Stop/强关窗口出现需与 `ForceClosed`/预算路径关联审计 | 检查 `ForceClosed`、慢连接强制关闭、共享帧预算释放；确认无泄漏/重复结算 |
| `GlobalQueuedBytes` | int64 | `ws_server_global_queued_bytes` | 全局排队字节（`max_total_queued_bytes` 约束；性能配置 2GiB） | 持续接近 `max_total_queued_bytes` 的 80% 或快速攀升 → P2/P1 | 检查慢消费者/写阻塞/队列预算；结合 `WriterPoolPendingClients`、`SpaceBroadcastQueueBytes`；评估限流/回滚 |

### 2.5 进程资源与关闭回收（不在 `ServerStats` 内）

| 指标 | 采集方式（仓库现状） | 建议阈值（内部） | 排查/回滚 |
|---|---|---|---|
| goroutines | `runtime.NumGoroutine`/`runtime/metrics`（Go 进程指标）；loadtest `SERVER_SNAPSHOT` 的 `goroutines`、JSON `resources.goroutines_peak/goroutines_after`；driver `resources.goroutines_peak`、`final.goroutines_after` | 峰值告警按容量基线/连接数校准（loadtest 矩阵默认上界：server `2*max_stage+2000`、driver `6*max_stage+2000`）；Stop 后 30s 应回落基线附近（归档回收后 5；矩阵默认门禁 `<=64` 为测试口径）；持续增长且 GC 不回落 → P1/P2 | 采集 goroutine pprof/堆栈；检查残留客户端/关闭任务/回调阻塞；对照 `Clients/ClosingClients/WriterPoolPendingClients`；关闭 opt-in 开关回滚 |
| FD | `/proc/<pid>/fd` 计数、进程导出器；loadtest JSON `fds`/`resources.fds` | 接近 `ulimit -n` 的 80% → P1；Stop 后 30s 应回落基线（归档 7；测试默认门禁 `<=64`）；非预期增长 → P2 | 检查连接泄漏/未关闭连接/文件泄漏；核对 `Clients` 与关闭阶段；捕获 fd 列表/pprof 并回滚 |
| RSS / heap | `/proc/<pid>/status` VmRSS、cgroup memory、`runtime/metrics` heap；loadtest `resources.rss_peak_kb/heap_*` | 容量规划：50k/pool4 10m soak r3 RSS 1.07–1.327GiB、heap 峰值约 1.01GiB；稳定段按 GC 周期波动、无持续增长。生产按实例内存上限设 70–80% 预警、90% P1（需按目标硬件校准，不直接套用 N100 数值）；持续上升不随 GC 回落 → P2/P1 | 对照 goroutine/队列/共享帧/全局排队字节；排查内存增长是否来自连接数/GC churn/队列积压；必要时限流/回滚 opt-in 特性 |
| CPU | 进程导出器/cgroup；loadtest `cpu_cores` | 按实例核数与目标利用率设置（soak r3 50k 累计平均 1.50 核；同机仅容量参考）；持续接近核数上限且延迟劣化 → P2 | 结合 `FanoutMax`、`WriterPoolWaitP99`、`SlowWriters` 与 CPU profile 定位；评估降载/回滚 worker/broadcast 配置 |
| 关闭残留 | `Clients/Spaces/StopRemainingClients`、`ClosingClients`、`WriterPoolPendingClients`、`WriterPoolOverflowWorkers` + goroutine/FD | Stop 完成窗口（如 30s）后：`Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`WriterPoolPendingClients=0`、`WriterPoolOverflowWorkers=0`，goroutine/FD 回落基线；任一残留 → P1 | 保留日志/JSON/pprof，检查 `StopLastErrorStage` 与 `StopNotifyDropped`；按组件回滚最近变更（不是盲目重启） |

## 3. 关键告警规则建议（汇总，内部基线）

严重级别为建议：`P1` 页面/立即处理，`P2` 工单/当日排查，`P3` 观察。所有计数器按 1–5 分钟 `increase` 判定，避免累计值重置误报；生产部署需结合业务流量窗口校准。

| 规则（字段名真实） | 建议表达式/条件 | 级别 | 说明 |
|---|---|---|---|
| 活跃写错误 | 显式接入 opt-in 后：`(increase(ws_server_writer_pool_write_errors_total[5m]) - increase(ws_server_writer_pool_write_close_errors_total[5m])) > 0`（默认 `prometheus` 不含） | P1 | 强调区分关闭类；soak r3 要求活跃写错误=0 |
| writer panic / 预算 / shadow | 显式接入 opt-in 后：`increase(ws_server_writer_pool_panics_total[5m]) > 0`；`increase(ws_server_budget_anomalies_total[5m]) > 0`；`increase(ws_server_heartbeat_shadow_mismatches_total[5m]) > 0`；`increase(ws_server_space_manager_shadow_mismatches_total[5m]) > 0`（后两者 writer/shadow 指标默认未导出） | P1 | 正确性/稳定性；需显式挂载 `WriteWriterPoolMetrics` 后再启用 writer/shadow 规则 |
| 写超时/排空/强关异常扩张 | 显式接入 opt-in 后：`increase(ws_server_writer_pool_write_timeouts_total[5m])` 增长，或正常场景 `ws_server_writer_pool_drain_timeouts_total`/`ws_server_writer_pool_force_closed_total` 增长；压力场景非慢连接或超出有界范围 | P1/P2 | 默认短时矩阵/soak 硬门禁为 0；压力用例有界慢隔离计数需审计 |
| 广播队列满/失败 | `increase(ws_server_space_broadcast_queue_full_total[5m]) > 0` 或 `increase(ws_server_space_broadcast_failed_total[5m]) > 0` | P1（或按业务 P2） | 硬门禁指标；立即核对广播是否丢失 |
| 写等待分位超基线 | 显式接入 opt-in 后：≤20k `ws_server_writer_pool_wait_p99_nanoseconds > 100ms` 或 `ws_server_writer_pool_wait_max_nanoseconds > 200ms`（持续 5–10m），`ws_server_writer_pool_write_p99_nanoseconds > 5ms` 或 `ws_server_writer_pool_write_max_nanoseconds > 50ms`；50k 容量档 N100 参考 `wait p99>500ms`/`wait max>1.5s`/`write max>500ms` | P2 | Tier B 内部基线（2026-12-29：50k 改为 N100 参考阈值，≤20k 严格阈值不变）；默认未导出 |
| 写 worker 饱和 | 显式接入 opt-in 后：`ws_server_writer_pool_pending_clients > 0` 且 `ws_server_writer_pool_busy_workers == ws_server_writer_pool_workers` 持续 30s，或 `ws_server_writer_pool_overflow_workers` 持续 >0 超过 5m（排除瞬时唤醒驻留） | P2 | 结合 `ws_server_writer_pool_slow_writers_total`、慢消费者比例、写等待/超时；默认未导出 |
| 停止通知丢弃 | 正常稳态 `increase(ws_server_stop_notify_dropped_total[5m]) > 0` 或 `increase(ws_server_stop_notify_queue_full_total[5m]) > 0` | P2 | 关闭窗口批量丢弃需记录/审计；持续或非关闭窗口升级 P1 |
| 关闭残留 | Stop 完成后 30s：`ws_server_clients != 0` 或 `ws_server_spaces != 0` 或 `ws_server_stop_remaining_clients != 0`；writer 收尾 pending/overflow != 0；goroutine/FD 未回落 | P1 | 以优雅停止后的观测窗口为准；结合 Stop 阶段耗时/`StopLastErrorStage` |
| 资源逼近 | FD > 80% ulimit；RSS > 90% 实例限额或持续增长不随 GC 回落；goroutine 超过容量基线并持续增长 | P1/P2 | 按目标实例规格校准；同机 50k soak 数值仅参考 |

## 4. 排查与回滚动作（按症状）

1. **Writer 池写错误/超时/强关/panic**
   - 先确认是否为关闭窗口：计算活跃错误 `WriterPoolWriteErrors - WriterPoolWriteCloseErrors`（字段真实存在；soak r3 口径）；记录 `WriterPoolWriteCloseErrors`、`WriterPoolDrainTimeouts`、`WriterPoolForceClosed`、`WriterPoolPanics`、`WriterPoolOverflowWorkers`、`WriterPoolPendingClients` 的快照序列。
   - 检查慢消费者比例/模式、`SpaceBroadcastQueueFull/Failed`、`GlobalQueuedBytes`、`WriterPoolWaitP99/MaxNanos`、`WriteP99/MaxNanos`；保留 `server.json`/`server.txt`/应用日志与必要的 pprof。
   - 若存在活跃写错误、panic 或非慢消费者强关：**回滚 writer 池开关**（配置 `writer_pool_enabled=false`，或压测用 `-write-model perconn`），滚动重启/新建连接观察；按照 `writer_pool_target_redefinition_proposal_2026-12-27.md` 的 opt-in 回滚路径，不改动无关共享帧/同步广播配置。
   - 若为已评审压力场景的有界慢连接隔离：确认 fast cohort 完整率/延迟未受影响、`Clients=0`/`Spaces=0` 清理完成，记录有界计数并评估 `slow_consumer_max_drops`/`max_queued_bytes`/`write_timeout_seconds`/溢出配置；不直接放宽默认门禁。
2. **广播队列满/失败/认证超时**
   - 核对 `SpaceBroadcastQueueFull/Failed/AuthTimeouts/AuthCapacityExhausted/AuthRejected`、`SpaceBroadcastQueueDepth/QueueBytes`、`SpaceBroadcastActiveTasks`（opt-in `WorkerQueueDepth`/`FanoutMaxNanos`）。
   - 检查广播频率/payload、慢连接导致的写阻塞与 `WriterPool*`；确认是否与关闭/空间删除同时发生（`Canceled/Deleted`）。
   - 调参需评估：`space_broadcast_queue_size/queue_bytes`、`space_broadcast_workers`、`space_broadcast_auth_workers/auth_timeout_seconds`、慢消费者队列预算；无法快速缓解时按发布回滚流程关闭异步广播/变更配置并重启（保持既有默认与安全路径）。
3. **预算/shadow 异常**
   - `BudgetAnomalies`、`ForceSettledEntries`、`HeartbeatShadowMismatches`、`SpaceManagerShadowMismatches` 任一增长按正确性故障处理：停止/隔离流量或回滚最近相关变更（共享帧单次计费/预算、心跳索引、空间管理器 shadow 模式），保留 `ServerStats` 快照、日志和堆栈；不要只重启掩盖。
   - 注意 `SpaceManagerShadowMismatches` 已提供 opt-in 导出（`ws_server_space_manager_shadow_mismatches_total`），但默认 Prometheus 仍未导出；需在 `/metrics` 显式接入 `WriteWriterPoolMetrics` 或用 `Stats()` 自定义采集/loadtest JSON/日志发现；未显式接入前不得假设该指标已存在。
4. **停止通知丢弃/关闭残留**
   - 区分关闭窗口与稳态：关闭窗口大量丢弃时记录数量、检查 `StopNotifyQueueFull`、`stop_notify_queue_size/stop_notify_workers` 与业务关闭回调耗时；确认 `StopNotifyPanics=0`、`StopCallbackWaitTimeout`、`StopCallbacksPending`。
   - 若 Stop 后 `Clients/Spaces/StopRemainingClients/WriterPoolPendingClients/WriterPoolOverflowWorkers` 未归零或 goroutine/FD 不回落：查看 `StopLastErrorStage`（需 Stats/日志）、`Stop*Nanos` 阶段耗时、慢连接排空与 `ClosingClients`；保留现场（pprof、日志）并按最近变更回滚，避免直接 kill 造成更多连接残留。
5. **资源/GC/CPU 劣化**
   - 结合 `Clients`、`GlobalQueuedBytes`、`SpaceBroadcastQueueBytes`、慢消费者计数、`WriterPoolSlowWriters/WriteMaxNanos/WaitMaxNanos` 与 goroutine/FD/RSS 趋势区分连接泄漏、队列积压、写阻塞或 GC churn；先降载/关闭 opt-in 特性（特别 writer pool/batch 等）回滚，再依据 profile 决定优化。
6. **通用回滚原则**
   - writer pool 默认保持 `writer_pool_enabled=false`；回滚为关闭开关并重启/新建连接（必要时用 perconn 对照）。
   - 保留原始 `SERVER_SNAPSHOT`/`SERVER_FINAL`、`# ServerStats selected:`、JSON 报告与指标快照作为证据；任何阈值/豁免调整必须走评审记录，不得在文档中伪造实测或签核。

## 5. 字段核对记录（2026-12-29，grep 验证）

- `server.go`：`type ServerStats struct` 中确认存在：`Clients`、`Spaces`、`PendingConnections`、`GlobalQueuedBytes`、`ClosingClients`、`ClosingClientsRunning`、`ClosingClientsQueued`、`Stopping`、`StopRemainingClients`、`StopLastErrorStage`、`BudgetAnomalies`、`ForceSettledEntries`、`HeartbeatShadowChecks`、`HeartbeatShadowMismatches`、`SpaceManagerShadowMismatches`、`StopNotifyWorkers`、`StopNotifyQueueDepth`、`StopNotifyQueueFull`、`StopNotifyDropped`、`StopNotifyPanics`、`StopCallbacksPending`、`StopCallbackWaitTimeout`、`SpaceBroadcastQueueDepth`、`SpaceBroadcastQueueBytes`、`SpaceBroadcastActiveSpaces`、`SpaceBroadcastActiveTasks`、`SpaceBroadcastEnqueued`、`SpaceBroadcastRejected`、`SpaceBroadcastQueueFull`、`SpaceBroadcastCanceled`、`SpaceBroadcastCompleted`、`SpaceBroadcastFailed`、`SpaceBroadcastDeleted`、`SpaceBroadcastAuthActive`、`SpaceBroadcastAuthResidual`、`SpaceBroadcastAuthTimeouts`、`SpaceBroadcastAuthCapacityExhausted`、`SpaceBroadcastAuthRejected`、`SpaceBroadcastFanoutNanos`/`MaxNanos`、`SpaceBroadcastSync*`、`WriterPoolMode`、`WriterPoolEnabled`、`WriterPoolWorkers`、`WriterPoolBusyWorkers`、`WriterPoolPendingClients`、`WriterPoolActiveClients`、`WriterPoolOverflowWorkers`、`WriterPoolWakes`、`WriterPoolCoalescedWakes`、`WriterPoolWrites`、`WriterPoolWriteNanos`、`WriterPoolWriteMaxNanos`、`WriterPoolWriteP50Nanos`、`WriterPoolWriteP95Nanos`、`WriterPoolWriteP99Nanos`、`WriterPoolWaitNanos`、`WriterPoolWaitMaxNanos`、`WriterPoolWaitP50Nanos`、`WriterPoolWaitP95Nanos`、`WriterPoolWaitP99Nanos`、`WriterPoolWriteErrors`、`WriterPoolWriteCloseErrors`、`WriterPoolWriteTimeouts`、`WriterPoolPanics`、`WriterPoolDrainTimeouts`、`WriterPoolForceClosed`、`WriterPoolBatchRequeues`、`WriterPoolSlowWriters`。
- `scripts/loadtest/main.go`：`selectedStats` JSON 标签与 `serverSnapshot` 导出确认上述字段在 `server.json` 的 `server.server_stats`、`server.snapshots[].server_stats` 与 `SERVER_SNAPSHOT`/`SERVER_FINAL` 可见（含 `server_writer_*` 派生字段）；driver 慢消费者报告含 `stages[].cohorts.{fast,slow}` 与 `STAGES/STAGE_COHORT`。
- `prometheus/prometheus.go`：确认默认导出指标名（如 `ws_server_clients`、`ws_server_spaces`、`ws_server_space_broadcast_queue_full_total`、`ws_server_space_broadcast_failed_total`、`ws_server_stop_notify_dropped_total`、`ws_server_heartbeat_shadow_mismatches_total` 等）；**默认仍无 `WriterPool*` 与 `SpaceManagerShadowMismatches` 指标**（保持默认输出不变）；`prometheus/broadcast_metrics.go` 确认 opt-in 广播详细指标名。
- `prometheus/writer_pool_metrics.go`：确认新增 opt-in API `WriterPoolMetricsText`/`WriteWriterPoolMetrics` 与对应 `ws_server_writer_pool_*`（27 个数值/布尔字段）及 `ws_server_space_manager_shadow_mismatches_total` 指标定义；默认 `MetricsText`/`Handler` 不含这些指标。
- 缺口状态已更新：writer 池/SpaceManagerShadow 的 Prometheus 导出由“默认导出缺口”改为“已提供 opt-in 导出 API（默认输出仍不含，需显式接入）”；实现说明与示例见 [`prometheus_writerpool_export_2026-12-29.md`](prometheus_writerpool_export_2026-12-29.md)。
- **2026-12-31 核对更新（`prometheus/metricsadmin/metricsadmin.go`）**：确认 `Config` 含 `WriterPoolMetrics *bool`（`IncludeWriterPoolMetrics()`：nil/默认 `true`）、`BroadcastMetrics *bool`（`IncludeBroadcastMetrics()`：nil/默认 `true`）与 `CallbackMetrics *bool`（`IncludeCallbackMetrics()`：nil/默认 `false`，仅显式 `true`）；`buildHandler` 依次合并 `prometheus.MetricsText(stats)` +（开启时）`prometheus.WriterPoolMetricsText(stats)` +（开启时）`prometheus.BroadcastMetricsText(stats)` +（`callback_metrics=true` 时）`prometheus.CallbackMetricsText(stats)`。默认 `prometheus.MetricsText`/`prometheus.Handler` 实现未改变，仍不含 WriterPool/SpaceManagerShadow/广播阶段/回调指标。默认端点是否合入这些指标待 PRF-2 决策评审。
