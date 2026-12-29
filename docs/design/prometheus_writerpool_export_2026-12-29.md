# Prometheus WriterPool 与 SpaceManagerShadow opt-in 导出（2026-12-29）

> 状态：**已实现 opt-in 导出 API**。为补齐 `docs/design/observability_monitoring_2026-12-29.md` 与 `docs/performance/slo_decision_2026-12-29.md` §6 登记的“默认 Prometheus 导出缺少 `WriterPool*` 与 `SpaceManagerShadowMismatches`”缺口，新增独立 opt-in API；**默认 `MetricsText`/`WriteMetrics`/`Handler` 输出保持完全不变**（仍不包含这些字段），应用需显式接入。

## 1. 新增 API

文件：`prometheus/writer_pool_metrics.go`

```go
func WriterPoolMetricsText(stats ws.ServerStats) string
func WriteWriterPoolMetrics(w io.Writer, stats ws.ServerStats) error
```

- 与 `CallbackMetricsText`/`WriteCallbackMetrics`、`BroadcastMetricsText`/`WriteBroadcastMetrics` 保持一致的命名、确定性与无 label 文本风格。
- 不自动注册任何路由/全局 registry；不改变默认 `MetricsText`/`WriteMetrics`/`Handler` 输出。
- 输出为 Prometheus text exposition 0.0.4 格式：每个指标固定 `# HELP`、`# TYPE`、样例行，固定顺序，恰好一个结尾换行。
- `WriteWriterPoolMetrics` 传播 writer 错误与短写（`io.ErrShortWrite`）。
- 字符串/枚举字段（`WriterPoolMode`、`SpaceManagerMode`）按包内无 label 基线约定不导出；`WriterPoolEnabled` 以布尔 gauge（1/0）表达是否启用 pool。

## 2. 指标与字段映射

共 28 个指标：27 个 `WriterPool*` 数值/布尔字段 + `SpaceManagerShadowMismatches`。

| Metrics 名称 | ServerStats 字段 | 类型 |
|---|---|---|
| `ws_server_writer_pool_enabled` | `WriterPoolEnabled` | gauge (1/0) |
| `ws_server_writer_pool_workers` | `WriterPoolWorkers` | gauge |
| `ws_server_writer_pool_busy_workers` | `WriterPoolBusyWorkers` | gauge |
| `ws_server_writer_pool_pending_clients` | `WriterPoolPendingClients` | gauge |
| `ws_server_writer_pool_active_clients` | `WriterPoolActiveClients` | gauge |
| `ws_server_writer_pool_overflow_workers` | `WriterPoolOverflowWorkers` | gauge |
| `ws_server_writer_pool_wakes_total` | `WriterPoolWakes` | counter |
| `ws_server_writer_pool_coalesced_wakes_total` | `WriterPoolCoalescedWakes` | counter |
| `ws_server_writer_pool_writes_total` | `WriterPoolWrites` | counter |
| `ws_server_writer_pool_write_nanoseconds_total` | `WriterPoolWriteNanos` | counter |
| `ws_server_writer_pool_write_max_nanoseconds` | `WriterPoolWriteMaxNanos` | gauge |
| `ws_server_writer_pool_write_p50_nanoseconds` | `WriterPoolWriteP50Nanos` | gauge |
| `ws_server_writer_pool_write_p95_nanoseconds` | `WriterPoolWriteP95Nanos` | gauge |
| `ws_server_writer_pool_write_p99_nanoseconds` | `WriterPoolWriteP99Nanos` | gauge |
| `ws_server_writer_pool_wait_nanoseconds_total` | `WriterPoolWaitNanos` | counter |
| `ws_server_writer_pool_wait_max_nanoseconds` | `WriterPoolWaitMaxNanos` | gauge |
| `ws_server_writer_pool_wait_p50_nanoseconds` | `WriterPoolWaitP50Nanos` | gauge |
| `ws_server_writer_pool_wait_p95_nanoseconds` | `WriterPoolWaitP95Nanos` | gauge |
| `ws_server_writer_pool_wait_p99_nanoseconds` | `WriterPoolWaitP99Nanos` | gauge |
| `ws_server_writer_pool_write_errors_total` | `WriterPoolWriteErrors` | counter |
| `ws_server_writer_pool_write_close_errors_total` | `WriterPoolWriteCloseErrors` | counter |
| `ws_server_writer_pool_write_timeouts_total` | `WriterPoolWriteTimeouts` | counter |
| `ws_server_writer_pool_panics_total` | `WriterPoolPanics` | counter |
| `ws_server_writer_pool_drain_timeouts_total` | `WriterPoolDrainTimeouts` | counter |
| `ws_server_writer_pool_force_closed_total` | `WriterPoolForceClosed` | counter |
| `ws_server_writer_pool_batch_requeues_total` | `WriterPoolBatchRequeues` | counter |
| `ws_server_writer_pool_slow_writers_total` | `WriterPoolSlowWriters` | counter |
| `ws_server_space_manager_shadow_mismatches_total` | `SpaceManagerShadowMismatches` | counter |

类型约定沿用现有包：单调事件/累计耗时计数为 `counter`，当前值/分位/最大耗时/布尔状态为 `gauge`。未开启 writer pool 时各字段为零值（`ws_server_writer_pool_enabled 0`）。

## 3. 显式挂载到 `/metrics`

默认端点保持不变：

```go
mux.Handle("/metrics", prometheus.Handler(srv)) // 默认指标，不含 WriterPool*/SpaceManagerShadow
```

若要在同一 `/metrics` 响应中同时暴露默认指标与新指标，应用需在自定义 handler 中显式追加（注意只输出一次 Content-Type/状态码，或直接拼接文本）：

```go
mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	stats := srv.Stats()
	body := prometheus.MetricsText(stats) + prometheus.WriterPoolMetricsText(stats)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	_, _ = io.WriteString(w, body)
})
```

也可单独挂独立端点（避免与默认输出混合），例如输出 `prometheus.WriterPoolMetricsText(srv.Stats())`，或用 `prometheus.WriteWriterPoolMetrics(w, srv.Stats())` 直接写入自定义 `http.ResponseWriter`。未显式接入时默认输出不会出现上述 28 个指标。

## 4. 示例输出（节选）

统计快照包含 `WriterPoolEnabled: true`、`WriterPoolWorkers: 4`、`WriterPoolBusyWorkers: 2`、`WriterPoolWrites: 100`、`WriterPoolWriteNanos: 500000`、`WriterPoolWriteMaxNanos: 12000`、`WriterPoolWaitP99Nanos: 40000`、`WriterPoolSlowWriters: 1` 等时的 `WriterPoolMetricsText` 节选：

```text
# HELP ws_server_writer_pool_enabled Whether the server writer pool is enabled (1 if true, 0 otherwise).
# TYPE ws_server_writer_pool_enabled gauge
ws_server_writer_pool_enabled 1
# HELP ws_server_writer_pool_workers Current effective writer pool workers.
# TYPE ws_server_writer_pool_workers gauge
ws_server_writer_pool_workers 4
# HELP ws_server_writer_pool_busy_workers Current busy writer pool workers.
# TYPE ws_server_writer_pool_busy_workers gauge
ws_server_writer_pool_busy_workers 2
# HELP ws_server_writer_pool_writes_total Total writer pool writes completed.
# TYPE ws_server_writer_pool_writes_total counter
ws_server_writer_pool_writes_total 100
# HELP ws_server_writer_pool_write_nanoseconds_total Total writer pool write duration in nanoseconds.
# TYPE ws_server_writer_pool_write_nanoseconds_total counter
ws_server_writer_pool_write_nanoseconds_total 500000
# HELP ws_server_writer_pool_write_max_nanoseconds Maximum writer pool write duration in nanoseconds.
# TYPE ws_server_writer_pool_write_max_nanoseconds gauge
ws_server_writer_pool_write_max_nanoseconds 12000
# HELP ws_server_writer_pool_wait_p99_nanoseconds Approximate writer pool queue wait p99 duration in nanoseconds.
# TYPE ws_server_writer_pool_wait_p99_nanoseconds gauge
ws_server_writer_pool_wait_p99_nanoseconds 40000
# HELP ws_server_writer_pool_slow_writers_total Total writer pool slow-writer observations.
# TYPE ws_server_writer_pool_slow_writers_total counter
ws_server_writer_pool_slow_writers_total 1
# HELP ws_server_space_manager_shadow_mismatches_total Total space manager shadow mismatches.
# TYPE ws_server_space_manager_shadow_mismatches_total counter
ws_server_space_manager_shadow_mismatches_total 0
```

完整输出按上表 28 项顺序依次包含全部指标。

## 5. 默认输出兼容性与测试

- `prometheus/prometheus.go` 的默认 `metrics` 表未修改，`MetricsText`/`WriteMetrics`/`Handler` 输出与既有契约完全一致。
- 新增 `prometheus/writer_pool_metrics_test.go` 覆盖：全部 28 字段映射与类型、默认输出不含新指标、确定性、`WriteWriterPoolMetrics` 与文本一致、零值与 `WriterPoolMode` 字符串不影响数值、writer 错误与 `io.ErrShortWrite` 分支。
- 验证命令与结果：

```text
gofmt -l prometheus/            # 无输出
go vet ./prometheus/...         # 通过
go test -count=1 -coverprofile=/tmp/prom.cov ./prometheus
# ok github.com/jiaqinglv/wsx/prometheus ... coverage: 100.0% of statements
go tool cover -func=/tmp/prom.cov | tail -1
# total: (statements) 100.0%
go run scripts/releasecheck/main.go
# releasecheck: OK
```

## 6. 与监控文档的关系

- `docs/design/observability_monitoring_2026-12-29.md` 已更新：缺口改为“已提供 opt-in 导出 API（默认输出仍不含，需显式接入）”，字段表与告警表达式补充对应 `ws_server_writer_pool_*` / `ws_server_space_manager_shadow_mismatches_total` 名称。
- `docs/performance/slo_decision_2026-12-29.md` §6 仍保留为外部/后续文档状态（本变更未修改该文件）；使用这些指标前需在目标应用 `/metrics` 显式挂载。
