# P6 性能与内存深化实施记录（B12/B19/B22）

> **历史时点快照（2026-12-27 后续；基于 `8cc6530` + B 架构优化与 loadtest 相位修正未提交改动；以下“仍未完成”为当时记录）**：Round 2 B16–B23 已全部实现并提交推送；第五轮 F1–F9 已修复（详见 `docs/design/design_issues_report_round5.md` 顶部状态与 `CHANGELOG.md`）；lockgraph `-check` OK（当时 100 节点 / 56 边 / 157 未解析，历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。B19 完成 shadow 证据、Pool `LockSampleEnabled` 锁采样 opt-in、TLS 热更新与 mTLS/SNI 扩展矩阵；B22 完成证据矩阵、`Map.Range` 默认内部有界缓冲复用（公开 `MapBuffer` 仍 opt-in 且其余 opt-in 保持关闭）、V2-5/V2-6 默认切换（`auto` 优先 v2/`strict`）；本地证据见 `testdata/bench/{b22-local-*,b22-maprange-*,b22-final-*,b19b-shadow-*,profiles/MANIFEST.txt}`。2026-12-27 另已完成 P1-1 security-scale 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证） + `loadtest -dial-rate` + 服务端 `max_concurrent_upgrades`、P1-2 广播观测/opt-in 批处理与热路径优化（`space.go` 关闭成员快检、`space_async.go` 批次聚合/调度瘦身、`client.go`/`outbox_queue.go` 发送入队优化；SendAll1000 约 81→48µs、SendAll10000 约 3.39→1.41ms、RealEnqueue100 约 75.9→55.6µs）、P1-3 独立进程 loadtest 10k/20k/50k 复测与 connect 正常上下文（含可取消/超时/signal）每连接 goroutine 3→2（AfterFunc）、性能配置 50k 上限评估（100→50,000 通过，`performance_config_50k_upper_bound_2026-12-27.md`）、专项 profile 本地补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和、广播批处理，见 `profiles/MANIFEST.txt` 2026-12-27 段及 `*-2026-12-27.txt`）、P2-1 nightly smoke 门禁、P2-2 本地评估（`Server.Task`/`LegacySelfCallDetection` 已评估保持现状，无需专项 bench）。**仍未完成**：P1-2 新口径目标评审已完成（见 `docs/performance/p1_2_target_review_2026-12-27.md`）：原目标 10k/20k 广播 p99≤20ms/≤100ms 仍未通过，拆分为 Server fanout SLO（架构待办）与端到端交付 SLO（独立 driver/目标硬件复核）；B-next writer 池 P0/P1/P2 已实现并完成 10k/20k A/B（`writer_pool_p2_measurement_2026-12-27.md`，原目标仍未通过，默认 opt-in 关闭）；迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳观测、正式 release signoff；专项 profile 均为本地短采样，非 CI 固定门禁基线。**2026-12-29/31 更新**：原 P1-2 20ms/100ms 目标已撤销并改按 N100 4 核基线（`slo_decision_2026-12-29.md` §4）；`ubuntu-latest` 正式基线已由 run `52446986163` 生成（Nightly `52459486644` success）；已有 `release_signoff_v2.1.0.md`；`Map.Range` 代码级回滚演练完成；本地 30m/1h 50k loopback soak、pool16 50k 与 16 组慢消费者矩阵 PASS；5–10% 大消息慢消费者已评估且模板收紧；`release.yml` 实跑 run `52514471246` 5/5 success；当前 lockgraph 基线 100 节点/56 边/157 未解析。**仍待外部**：独立 driver/真实网络/目标硬件、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审；专项 profile 仍为本地短采样而非 CI 门禁基线。

- 日期：2026-12-23（2026-12-24 补充 B22 Map.Range §9、固定环境 `-count=5` 基准/pprof 与 B19b shadow 重复观测 §10、V2-5/V2-6 默认切换与 mTLS/SNI 扩展矩阵同步）
- 环境：本地 Linux amd64，Go 1.27.5（`GOMAXPROCS=4`）；以下为本地复现命令与单次采样结果，仅用于相对比较，不替代 CI 固定基线（`testdata/bench/` 需在 ubuntu-latest + go.mod Go 版本生成）。B22 补证的原始证据头记录为 `HEAD=a7528e0` + 工作区并行未提交改动（证据采集于该工作区，后续收敛为代码基线 `572fdbd`，文档提交 `f07fd24`；原始证据文件未修改；原始记录 `testdata/bench/b22-*.txt`；2026-12-24 最终证据见 `b22-final-2026-12-24-linux-amd64-go1.27.5-n100.txt`、`b19b-shadow-2026-12-24-linux-amd64-go1.27.5-n100.txt` 与 `profiles/MANIFEST.txt`）。
- 默认策略：V2-5/V2-6 默认已按 B21 v2 主线目标切换（`protocol_version=""`→`"auto"` 优先 v2、`malformed_frame_policy=""`→`"strict"`，保留显式 `v1`/`default`/`lenient` 回退）；其余 opt-in 能力保持默认关闭（证据/评审结论），仅 §9 `Map.Range` 默认路径内部有界缓冲复用优化默认启用且可独立回滚。

## 1. 公开零拷贝/所有权 API（P6-2c，全路径已接入）

- 所有权 API（全部 opt-in，默认 `Send*` 安全拷贝语义与默认路径不变）：
  - root Client：`SendBytesOwned`/`SendTextOwned`；
  - root Space 单播：`Space.SendBytesOwned`/`SendTextOwned`；广播：`Space.SendAllBytesOwned`/`SendAllTextOwned`、`Client.SendAllSpaceBytesOwned`/`SendAllSpaceTextOwned`、`Server.SendAllSpaceBytesOwned`/`SendAllSpaceTextOwned`；
  - root 异步广播：`Server.SendAllSpaceBytesOwnedAsync`/`SendAllSpaceTextOwnedAsync`；
  - connect 客户端：`ClientConnect.SendBytesOwned`/`SendTextOwned` 及 `*Context` 变体（同步 + SendQueue 异步队列），`ReconnectClient` 同名包装。
- 释放契约：data 所有权调用后移交；`onRelease` 恰好一次（写完成/失败/丢弃/队列满/预算超限/关闭/强关/writer 退出/空间删除/目标或权限校验失败/提交失败均触发），锁外执行、panic 隔离；writer 未退出前不释放/复用/池化（`PayloadLease.ForceAbort` in-flight 延迟归还）。
- Space 广播共享只读 payload：`sharedPayloadOwner` 以“基准引用 + 每收件人租约引用”聚合，最后一个 writer 退出且广播终态后 `onRelease` 恰好一次；异步任务在 `finishClaimed` 释放基准引用。
- connect 异步队列：`asyncFrame.lease` 贯穿排队/等待者（Wait 模式）/in-flight/写失败/worker fail/关闭门闩/等待取消；`writeAsyncFrame` 在写返回/panic 展开后 `WriteDone+Release`，`failLockedWithError`/`closeWaitersLocked` 摘除租约后在队列锁外释放。
- 可选有界帧池：公开 `FramePool`/`FramePoolConfig`/`FramePoolStats`/`NewFramePool` 别名接入 `internal/framepool`，测试验证广播/单播/connect 同步与异步在 writer 退出前池不复用、失败路径归还、容量有界与 `ClearOnPut` 清零。
- 测试与基准：`owned_send_space_test.go`、`owned_send_stress_test.go`、`owned_send_faultinject_test.go`、`connect/owned_send_test.go`、`connect/owned_send_stress_test.go`、`connect/owned_send_faultinject_test.go`；新增 `BenchmarkSpaceSendAllOwnedBytes` 与 `BenchmarkClientConnectSendBytesOwned`（仅相对对比，不替代 CI 固定基线）。

## 2. Server.clients 分片 opt-in 试点（P6-1）

- 新增配置 `server_clients_shards`（默认 0/1 单分片；合法值 0 或 1..64 的 2 的幂）。`NewServer` 在分片数 > 1 时用 `NewShardedMap` 初始化 `Server.clients`；默认保持单分片 `NewMap`。
- 本地基准（`BenchmarkServerClientsLookup`，1024 条目并行读取）：

```bash
GIN_MODE=release go test -run '^$' -bench 'BenchmarkServerClientsLookup' -benchmem -benchtime=200ms .
```

| 场景 | ns/op | allocs/op |
|---|---|---|
| single（默认） | ~114.9 | 0 |
| sharded8（opt-in） | ~37.8 | 0 |

- 结论：并行读热点下分片收益明显；默认保持单分片；B22 评审结论保持 opt-in 未切换（证据见 §8/§10 与 `../design/defaultization_evidence.md`）。

## 3. Map.Range 分配评估（P6-6；结论已由 §9 B22 默认优化更新）

- 本节为原始评估基线：当时 `Map.Range` 仍为快照分配路径，`MapBuffer.Range`/`RangeInto` 复用缓冲 0 allocs（已有 `BenchmarkMapRangeInto1000`）。**2026-12-24 B22 起**默认 `Map.Range` 已内部复用所属 Map 的有界 `sync.Pool` 快照缓冲（上限 16384，公开 API/行为/并发语义不变，可独立回滚为 `SnapshotInto(nil)`）；最新前后对比、测试与回滚演练见 §9，公开 `MapBuffer` 仍为 opt-in API。
- 本地结果：

```bash
GIN_MODE=release go test -run '^$' -bench 'BenchmarkMapRange1000$' -benchmem -benchtime=100ms .
GIN_MODE=release go test -run '^$' -bench 'BenchmarkMapRangeInto1000' -benchmem -benchtime=100ms .
```

| 基准 | ns/op | B/op | allocs/op |
|---|---|---|---|
| `BenchmarkMapBufferRange`/`RangeInto1000` 系列（复用缓冲） | ~14.2 µs | 2 | 0 |
| `BenchmarkMapRange1000`（按需快照） | ~26.1 µs | 16384 | 1 |

- 结论：`MapBuffer` 可显式消除快照分配并保持 opt-in 公开 API（`ws.NewMapBuffer`）；**2026-12-24 B22 起默认 `Map.Range` 已在内部有界复用快照缓冲（0 alloc 稳态，见 §9），公开 API/行为不变，`MapBuffer` 仍为 opt-in**。

## 4. 回调无锁计数（P6-3）

- `goroutineSet` 新增 `active atomic.Int64` 无锁活跃计数（`add`/`leave` 配对维护，嵌套按进入次数计数），通过 `Server.ActiveCallbacks()` 只读暴露。
- 不替换精确 GID 语义（`contains`/`activeScopeID`/`hasScopeID` 仍基于分片 GID 集合）；精确回调令牌与重入判断行为不变，避免在无热点基准证明前替换默认路径。

## 5. 版本 shadow 预检（P6-5）

- `Space` 新增单调 `memberVersion`（成员加入/删除/空间删除递增）与 `shadowMismatches` 计数；`snapshotMembersInto` 捕获快照版本，`RecheckAuthOnSend` 回调路径在最终复核前只读比对版本并累加失配，不改变发送决策（仍以 `memberTokens` 精确复核为准）。
- 通过 `Space.MembershipShadowMismatches()` 观测；B22 评审结论：shadow 预检短路保持未启用（并发 churn 下版本失配为预期信号，生产长期 shadow 观察属发布流程项，见 §7/§10）。


## 6. B19a 基准补充（2026-12-23，本地 N100/4 线程短采样）

- 新增基准：`BenchmarkServerClientsMixedReadWrite`（`b12_test.go`，shards=0/1/2/8/16，读/写/全量快照混合）、`BenchmarkShardedMapRangeCompare`/`BenchmarkMapSnapshotCompare`（concurrentmap）、`BenchmarkShardedPoolSubmitParallelSkewed`/`BenchmarkShardedPoolStats`（pool）。
- 短基准（`-benchtime=100ms -count=1`）结果仅作本地相对参考：
  - `Server.clients` 混合读写：shards=1 ≈ 947ns/op，shards=8 ≈ 1271ns/op，shards=16 ≈ 975ns/op（写/全量快照占比会影响分片收益）；已有纯并行 Lookup：single ≈ 95.7ns vs sharded8 ≈ 37.0ns。
  - `Map.Range` ≈ 20µs/1 alloc/16KB vs `MapBuffer.Range` ≈ 15–18µs/0 alloc。
  - `ShardedPool` 均匀并行 submit shards=1→64：≈ 982ns→283ns；倾斜负载各分片均 ≈ 1.05–1.1µs（热点分片单锁限制）；Stats shards=1→64 ≈ 56ns→2350ns。
- 结论：分片收益依赖负载，不改变任何默认值；最终门禁以固定环境 benchmark/benchstat 为准。

## 6.1 B18c 可选观测深化最小切片（2026-12-23，本地 N100/4 线程短采样；2026-12-24 限频迁移收尾）

- 范围：交付独立 opt-in 包能力，不自动注册/挂载任何指标，不改变 `ServerStats`/`ClientStats` 导出文本与任何默认值，不引入第三方依赖。后续收尾已将根包 `log_rate.go`/connect `connect/lograte.go` 限频封装迁移到 `internal/lograte`（复用统一 CAS 时间窗语义，默认行为不变）；`prometheus.Histogram` 仍为独立 opt-in 包、仅 API/测试/文档，未自动埋点。
- `internal/lograte`（无锁/CAS 时间窗限频决策，只做决策不写日志）：
  - API：`NowNano(clock.Clock) int64`、`AllowWindow(last *atomic.Int64, now time.Time, window time.Duration) bool`；调用方自行持有 `atomic.Int64` 状态。
  - 语义兼容 `log_rate.go`：`last==0` 未初始化开放、Unix epoch 0 归一化为 1、时钟回拨重新开放并刷新时间戳、无符号差值避免 `int64` 借位溢出、`window==0` 恒开放；`CompareAndSwap` 保证并发下同一窗口仅一个调用方返回 true；`last==nil` fail-open。
  - 测试：`internal/lograte/lograte_test.go` 使用 `clock.Fake` 确定性推进（无 sleep），覆盖 epoch/回拨/边界/`MaxInt64`/`MinInt64` 饱和/并发同刻与逐窗 CAS；包语句覆盖率 100%，`AllowWindow` 决策路径 `testing.AllocsPerRun` 为 0。
  - 本机短基准（`go test -run '^$' -bench '^BenchmarkAllowWindow' -benchmem -benchtime=100ms ./internal/lograte`，Linux amd64 / Go 1.27.5 / Intel N100 / GOMAXPROCS=4，仅本地相对参考）：

```text
BenchmarkAllowWindowDecision-4   	33912386	         3.027 ns/op	       0 B/op	       0 allocs/op
BenchmarkAllowWindowOpenCAS-4    	14052356	         7.996 ns/op	       0 B/op	       0 allocs/op
```

- `prometheus.Histogram`（固定桶、无标签、无全局 registry、调用方自行埋点）：
  - API：`NewHistogram(name, help string, upperBounds []float64) (*Histogram, error)`、`(*Histogram).Observe(float64)`、`(*Histogram).Text() string`、`(*Histogram).WriteText(io.Writer) error`。
  - 语义：构造时校验指标名、复制并升序排序有限桶边界（拒绝 NaN/Inf/重复边界），始终隐含 `+Inf` 桶；`Observe` 以 `value <= bound` 归类，NaN 忽略，`+Inf`/`-Inf`/超出最后有限边界落入 `+Inf` 桶；桶计数与 `_count` 使用原子计数、`_sum` 使用 float64 位 CAS，累加溢出按 IEEE754 变为 `+Inf`；文本输出固定 `# HELP`/`# TYPE histogram`、累计 `_bucket{le="..."}`、`_sum`、`_count` 且恰好一个结尾换行。
  - 测试：`prometheus/histogram_test.go` 覆盖构造校验、输入切片隔离/排序、边界与空桶、NaN/`±Inf`/`MaxFloat64` 求和溢出、HELP 转义、`WriteText` 错误/短写、并发 Observe+导出与文本黄金契约；`Observe` 分配检查为 0。
  - 本机短基准（`go test -run '^$' -bench '^BenchmarkHistogramObserve' -benchmem -benchtime=100ms ./prometheus`，同上本地环境，仅相对参考）：

```text
BenchmarkHistogramObserve-4         	 5427909	        20.26 ns/op	       0 B/op	       0 allocs/op
BenchmarkHistogramObserveParallel-4 	 1000000	       106.1 ns/op	       0 B/op	       0 allocs/op
```

  - 现有文本契约：未修改 `MetricsText`/`ClientMetricsText` 的既有指标集合与顺序。`ServerStats.Callback*`（`CallbackActive/CallbackResidual/CallbackTimeouts/CallbackAcquired/CallbackRejected`）未加入现有导出映射：现有黄金测试以 `len(want) == len(metrics)` 锁定冻结子集并断言零值/全量文本，追加字段会改变既有导出文本契约，故原默认导出保持不变；后续已按 BroadcastMetricsText 同模式新增独立 opt-in `CallbackMetricsText`/`WriteCallbackMetrics` 导出 Callback*（不改变默认 MetricsText/Handler），见 `prometheus/callback_metrics.go` 与 tests。
- Prometheus 告警规则静态示例（指标名与阈值为示意占位，当前未接入默认路径；部署前替换为实际埋点名称并按 SLO 校准，避免高基数标签）：

```yaml
groups:
  - name: ws-observability-b18c-example
    rules:
      - alert: WSObserveLatencyP99High
        expr: |
          histogram_quantile(
            0.99,
            sum by (le) (rate(ws_observe_duration_seconds_bucket[5m]))
          ) > 0.5
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "ws observed latency p99 above illustrative 500ms threshold"
      - alert: WSObserveNoTraffic
        expr: |
          sum(rate(ws_observe_duration_seconds_count[5m])) == 0
        for: 15m
        labels:
          severity: info
        annotations:
          summary: "ws histogram has no observations in the last 15m"
```

## 7. B19b memberVersion shadow 观测证据（2026-12-23）

> 本节为 B19b shadow 观测记录；B18c 可选观测最小切片见 §6.1（原重复 §7 编号已修正）。

- 环境：本地 Linux amd64，Intel N100，Go 1.27.5，`GOMAXPROCS=4`；以下均为本地短采样与 `-count` 实测（非固定 CI 基线），不编造数值、不改变任何生产行为/默认值。
- 新增测试文件：`shadow_observation_test.go`（仅测试，无生产文件改动）：
  - `TestShadowObservationSteadyConcurrentBroadcast`：16 成员、8 goroutine × 100 次并发 `SendAllBytes`（`RecheckAuthOnSend=true`，稳定成员集合）→ 每次 `checks=12800`、`mismatches=0`、`auth_calls=12800`（无连接成员产生 `broadcast_errors=12800`，仅走业务拒绝路径）；`-count=3` 三次耗时约 9.55ms / 6.82ms / 10.12ms。
  - `TestShadowObservationConcurrentChurnAndBroadcast`：4 广播 goroutine × 80 次 + 4 churn goroutine × 120 次并发 `Join/ExitSpace/DeleteClient/重连（同 ID 新 *Client）/Rename/广播`（目标空间与空空间 Rename 并发）→ `broadcasts=320`、checks 上界 8160，`-count=3` 观测 `mismatches=300 / 110 / 100`、`auth_calls=6645 / 4691 / 6065`、耗时约 53.25ms / 39.74ms / 42.88ms；无数据竞争，清理后稳定成员双侧索引一致。
  - `TestShadowObservationVersionInvariant`：确定性单线程验证 5 次 shadow 比对，`mismatches=3`（其他成员 Join 的良性版本推进 + 删除后旧快照拒绝 + 重连后旧快照拒绝各 1 次），版本未变时精确复核 0 个假阴性；`Rename` 不推进 `memberVersion`。
- 竞态与基准命令/结果：
  - `go test -race -count=1 -run 'Shadow' .`：通过（无 DATA RACE）。
  - `GOMAXPROCS=4 go test -run '^$' -bench 'MembershipShadowCheck' -benchmem -benchtime=100ms -count=3 .`：`161.1 / 169.0 / 163.5 ns/check`（`2578 / 2704 / 2616 ns/op`，`512 B/op`，`1 allocs/op`，16 成员；包含 `snapshotMembers` 缓冲分配摊销，不含网络写入，仅作本地相对参考）。
- 结论与缺口：
  1. 稳定成员并发广播下 shadow 零失配；版本未变时 shadow 与最终精确 token 复核一致（0 假阴性），最终复核仍必须保留。
  2. `shadowMismatches` 按“空间级 `memberVersion` 快照值 != 复核值”计数；并发 Join/Exit/Delete/重连必然推进空间版本，因此并发成员变更下计数非零属预期信号而非安全错误（本次实测 100–300 次/轮），且不影响其他成员的良性版本推进也会被计为失配；不能以原始零计数作为并发 churn 证据，短路面向前缀收益有限，需评估按成员/token 版本或区分良性推进后再考虑启用。
  3. B19b 时现有 shadow 仅覆盖同步 `RecheckAuthOnSend && SpaceAuth != nil` 广播路径（`Space.broadcastMemberState`）；后续已将该只读版本比对扩展到异步认证重检广播的成员派发路径（`space_async.go` `runBatch` 的 `task.authBound` 分支，等价于 `RecheckAuthOnSend && SpaceAuth != nil`，回调前比对并仅计数），复用 `Space.MembershipShadowMismatches()`/`shadowMismatches` 计数（注意与 `ServerStats.SpaceManagerShadowMismatches` 的 Manager 不变量校验计数口径不同）；默认关闭路径不增加锁/统计，异步确定性测试见 `space_async_shadow_test.go`。无重检同步路径仍未接入版本 shadow，生产流量观测与真实网络写路径验证仍缺。

## 8. B22 默认化评审补证基准（2026-12-23，本地 N100/4 线程短采样）

- 环境：`linux/amd64`、`Intel(R) N100`、`Go 1.27.5`、`GOMAXPROCS=4`、`GIN_MODE=release`；证据采集时 `HEAD=a7528e0` + 工作区并行未提交改动（后续收敛为代码基线 `572fdbd`，文档提交 `f07fd24`；原始证据头未修改）；**当时未切换任何默认值（2026-12-23 时点；2026-12-24 已按 v2 主线目标切换 V2-5/V2-6 默认 `auto`/`strict`，其余 opt-in 仍保持关闭）**。
- 采样方式：除特别说明外均为 `go test -run '^$' -bench '<pattern>' -benchmem -benchtime=100ms -count=3`（逐包命令见结果文件头）；仅作本地相对参考，不替代 `ubuntu-latest` + `go.mod` Go 版本的 `benchstat` 门禁基线，且本次未归档 CPU/内存 pprof。
- 原始运行记录：`testdata/bench/b22-local-2026-12-23-linux-amd64-go1.27.5-n100.txt`。
- 新增基准文件：`defaultization_evidence_bench_test.go`（仅测试代码；覆盖 Stop sync/async、CallbackControl、LogSample、TLS reload、心跳 legacy/shadow/index）。

| 能力 | 基准（来源） | 本地短采样结果（3 次运行，ns/op；B/op；allocs/op） | 观察与限制 |
|---|---|---|---|
| `MapBuffer` | `BenchmarkMapBufferRange`、`BenchmarkMapSnapshotCompare`、`BenchmarkMapRangeInto1000`（concurrentmap/root） | n=1000：`Map.Range` 19977/20090/23002，16384B，1；`MapBuffer.Range` 14753/14183/15038，0，0；root `MapRangeInto1000` 14487/14423/14611，2B，0；root `MapRange1000` 25683/26950/27392，16384B，1 | 快照分配可消除；n=10000 同样 0 alloc；缺真实调用点 pprof/固定环境 benchstat |
| 分片 Map | `BenchmarkShardedMapGet/Set/RangeInto/SnapshotInto`、`BenchmarkShardedMapMixedReadWrite`（concurrentmap） | Get shards=1/8/16/64 ≈ 109–120 / 35–37 / 27–28 / 17–18；MixedReadWrite shards=1 ≈ 40.6–48.8、8 ≈ 48.5–64.3、16 ≈ 70.1–72.8；RangeInto 1→64 ≈ 4.6–4.7µs → 5.97–6.47µs | 纯读热点分片收益明显；混合读写/全量 Range 在更高分片有回退形态；保持 opt-in |
| `Server.clients` 分片 | `BenchmarkServerClientsLookup`、`BenchmarkServerClientsMixedReadWrite`（root） | Lookup single 113.3/105.3/103.9 vs sharded8 38.26/37.48/38.48（均 0 alloc）；MixedReadWrite shards=0/1 ≈ 1035–1173，shards=2 ≈ 1008–1113，shards=8 ≈ 995–1107，shards=16 ≈ 942–995（575 B/op，0 allocs/op） | 本次混合读写未见明显回退但差异在短采样噪声内；§6 历史曾记录 shards=8 回退，需固定环境 profile/benchstat 与 `0/1/2/8/16` 评审 |
| Pool / 分片 Pool / 锁采样 | `BenchmarkPoolSubmit`、`BenchmarkShardedPoolSubmit*`、`BenchmarkShardedPoolStats`、`BenchmarkPoolLockSample`（pool） | PoolSubmit ≈ 905–1026，117–124B，2；SubmitParallel shards=1→64 ≈ 1057–1108 → 252–270；Skewed 各分片 ≈ 1018–1219；Stats shards=1→64 ≈ 63–66 → 2702–2770；LockSample disabled ≈ 12.8 vs enabled ≈ 19.4–20.7（0 alloc） | 均匀负载分片收益明显，倾斜负载受热点单锁限制；Stats 随分片线性变慢；Pool 未接入 `Server.Task`，接入评估/pprof 仍缺 |
| 心跳 legacy/shadow/index | `BenchmarkHeartbeatScanModes`（新增，1000 客户端稳态无到期）、`BenchmarkCheckHeartbeat100/1000/10000`、`BenchmarkMembershipShadowCheck`（root） | 1000 客户端：legacy 44633/44841/44613（6B，0）；shadow 45637/47804/46099（214B，5）；强制合格 index 1007/904.8/901.6（112B，3）；legacy CheckHeartbeat100/1000/10000 ≈ 5.0µs / 52–58µs / 2.56–4.82ms；MembershipShadowCheck ≈ 95–115 ns/check（512B，1） | index 稳态扫描显著低于 legacy，但 benchmark 强制合格、无混合活跃/到期与网络关闭路径；shadow 短采样约 legacy 持平略高且多 5 alloc；缺生产 shadow 零失配与回退演练 |
| 共享帧单次计费 | `BenchmarkSpaceSendAllLogicalEnqueue100`、`BenchmarkSpaceSendAllSingleCharge100/1000`（root） | LogicalEnqueue100 30611/31861/30036，9616B，101；SingleCharge100 24474/26241/24302，208B，4；SingleCharge1000 389848/385801/400328，423–443B，4 | 单次计费显著降低分配/计费开销；但 `GlobalQueuedBytes`/拒绝阈值计费口径变化，归 v2 评估；缺 pprof 与回滚演练 |
| Stop async | `BenchmarkStopNotifyClose`（新增，含客户端构造/注册，OnClosed noop） | sync 32199/28773/28307（30301–30303B，27）；async 33259/30167/29687（30696–30697B，31） | 无阻塞回调时 async 与 sync 接近但多 4 alloc/goroutine 交接；缺阻塞 `OnClosed`/多客户端 Stop profile 与可见性迁移说明 |
| 空间异步广播 7a/7b | `BenchmarkSpaceBroadcastAsyncRealEnqueue100`、`BenchmarkSpaceSendAll100`、`BenchmarkSpaceSnapshotMembers100`（root） | 同步 SendAll100 6033/5558/5521，16B，1；异步 RealEnqueue100 69626/69999/84480，25202B，239（含 Wait+drain）；SnapshotMembers100 4726/5596/6125，3456B，1 | 异步基准含端到端任务等待/排空；缺与同步同负载无等待对比、顺序/失败/认证槽饱和 profile 与生产 shadow |
| 所有权发送 / FramePool | `BenchmarkSpaceSendAllOwnedBytes`、`BenchmarkClientConnectSendBytesOwned`、`BenchmarkClientConnectSendBytes`、`BenchmarkFramePool*`（root/connect/framepool） | SpaceOwnedBytes 36311/33632/32116，17632B，301；connect SendBytes 5240/4951/5136，568B，3 vs Owned 4862/5760/5892，728B，5；FramePool 1MB fresh ≈ 180–210µs/1MB/1 alloc vs reuse_clear ≈ 35.0–35.9µs/0/0，reuse_noclear ≈ 40.5–44.5ns/0/0 | 池复用在固定大小帧上分配/耗时收益明确；connect Owned 基准本次 B/allocs 高于 SendBytes（含释放回调节点，需结合调用路径解释），不能据此默认启用；缺 Release/writer-done 迁移与回滚演练 |
| connect SendQueue | `BenchmarkClientConnectAsync*`、`BenchmarkReconnect*`（connect） | RejectEnqueueWorker 4170/4493/3811，767–825B，11–13；RejectQueueFull 49.41/49.41/50.65，0，0；AsyncClose 148352/106094/83817，2016–2050B，24–25；ErrorNotifyQueueFull 80.65/84.43/78.78，2B，0；ReconnectDelay ≈ 13.6–13.8（0 alloc）；ReconnectNotifyDrain ≈ 5.3µs，192B，3 | 队列满快速拒绝/错误通知路径开销低；缺 Wait 模式、慢网络、队列满长尾 profile 与直持 `SendMutex`/`Conn` 不兼容迁移说明 |
| `LogSample` | `BenchmarkLogSampleInfo`（新增，TextHandler->io.Discard，同一 key） | disabled 618.6/606.3/606.7（0B，0）；enabled_drop 352.9/357.1/356.8（0B，0，丢弃不写 handler）；enabled_keep(Error) 759.3/650.3/639.3（0B，0） | 根包 `wrapServerLogger`/`applyLogSampleConfig` 已接入（`server.go:372`、`root_logsample_test.go`），默认关闭零包装；采样丢弃路径低于实际写出；缺真实日志量与生产观察/回调上下文覆盖评审 |
| `CallbackControl` | `BenchmarkCallbackControlInbound`（新增，SYS EventMessage 入站回调） | disabled 10918/10444/10344，857–860B，14；enabled 26157/24718/25996，1710–1713B，27 | 启用后 Sequencer+Controller 每次回调约 +15µs、+13 alloc；缺超时残留长尾/高并发饱和 profile 与默认切换评审 |
| TLS reload | `BenchmarkTLSReloadPaths`（新增：握手槽读取、未变更轮询、强制重载） | `serverCertificate` 槽读取 1.034/1.088/1.092，0，0；`reload_unchanged` 2202/2141/2103，576B，4；`reload_force` 113404/60913/61430，8854–8855B，117 | 握手热路径仅原子读；轮询未变更约 2.1µs/4 alloc；强制重载读盘解析约 60–113µs；能力本身 opt-in，未改默认证书/明文行为；B19c 评估 + B21c 已实现 opt-in reload 与 mTLS/SNI 保留测试（`tls_reload_test.go`），**mTLS/SNI 扩展矩阵与 TLS 深拷贝修复完成**（`tls_mtls_sni_test.go`、`tls_server.go`）；部署侧长稳观测/watcher 长稳 profile 留发布流程 |
| 回调无锁计数 / 版本 shadow | `TestActiveCallbacksLocklessCount`、`BenchmarkMembershipShadowCheck`（root） | 仅观测/短采样：≈ 95–115 ns/check、512B、1 alloc（含 `snapshotMembers` 摊销） | 未替换 GID 精确语义；并发 churn 下版本失配为预期信号（见本节前文 §7 B19b），生产影子仍缺 |

- 结论：以上均为本地短采样基准，非固定环境门禁结果；V2-5/V2-6 默认已切换（保留显式回退），其余 opt-in 保持关闭，§9 `Map.Range` 内部缓冲优化默认启用并可独立回滚；2026-12-24 已补本地固定环境 `-count=5` 基准、5 组 CPU/内存 pprof 与 shadow 重复观测（§10、`b22-final-2026-12-24-linux-amd64-go1.27.5-n100.txt`、`b19b-shadow-2026-12-24-linux-amd64-go1.27.5-n100.txt`、`profiles/MANIFEST.txt`），仍缺 `ubuntu-latest` `benchstat -alpha 0.05`、生产长期 shadow 与正式发布签核。

## 9. B22 Map.Range 默认路径内部缓冲复用优化（2026-12-24，本地 N100/4 线程短采样）

- 环境：`linux/amd64`、`Intel(R) N100`、`Go 1.27.5`、`GOMAXPROCS=4`、`GIN_MODE=release`；证据采集时 `HEAD=a7528e0` + 工作区并行未提交改动（后续收敛为代码基线 `572fdbd`，文档提交 `f07fd24`；原始证据头未修改）；**无公开 API/行为/默认配置/opt-in 默认值变化**。
- 实现：`internal/pkg/concurrentmap.Map.Range` 默认路径改为从所属 Map 的 `sync.Pool` 借用 `mapRangeBuf`（复用 `SnapshotInto` 快照缓冲），遍历结束后 `clear(items)` 清理引用再归还；单缓冲容量上限 `maxRangePoolCap=16384`，超限清理后丢弃，避免单 Map 长期占用超大数组；回调 panic 时锁已释放、panic 原样传播、缓冲不归还由 GC 回收。每次调用仍生成锁外独立快照，支持回调内修改 Map/重入 Range，公开 API 与并发语义不变；`MapBuffer` 仍为显式 opt-in API。无新增配置；可独立回滚为 `SnapshotInto(nil)` 直接分配实现。
- 测试：新增 `Map.Range` 复用缓冲引用清理、超限缓冲丢弃、panic 传播/锁释放、提前结束、重入嵌套 Range、并发读写一致性用例；`internal/pkg/concurrentmap` 包语句覆盖率保持 100%，`-race` 通过；`defaultization_contract_test.go` 新增断言确认默认单分片/opt-in 边界与 Range 语义不变。
- 优化前 baseline（旧实现 `items := m.SnapshotInto(nil)`，实际运行）：

```bash
GOMAXPROCS=4 go test -run '^$' -bench 'BenchmarkMapBufferRange' -benchmem -benchtime=100ms -count=3 ./internal/pkg/concurrentmap
```

| 场景（旧实现） | ns/op（3 次） | B/op | allocs/op |
|---|---|---|---|
| `n=100/Map.Range` | 2728 / 2570 / 2377 | 1792 | 1 |
| `n=1000/Map.Range` | 23827 / 26301 / 26598 | 16384 | 1 |
| `n=10000/Map.Range` | 276404 / 282704 / 226375 | 163840–163841 | 1 |
| `n=1000/MapBuffer.Range` | 15154 / 14734 / 15287 | 0 | 0 |

- 优化后（实际运行）：

```bash
GOMAXPROCS=4 go test -run '^$' -bench '^(BenchmarkMapBufferRange|BenchmarkMapSnapshotCompare|BenchmarkShardedMapRangeCompare|BenchmarkShardedMapRangeInto)$' -benchmem -benchtime=100ms -count=3 ./internal/pkg/concurrentmap
GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^(BenchmarkMapRange1000|BenchmarkMapRangeInto1000)$' -benchmem -benchtime=100ms -count=3 .
```

| 场景（优化后） | ns/op（3 次） | B/op | allocs/op |
|---|---|---|---|
| `n=100/Map.Range` | 1264 / 1296 / 1272 | 0 | 0 |
| `n=1000/Map.Range` | 14640 / 14866 / 14665 | 0–2（首次缓冲摊销） | 0 |
| `n=10000/Map.Range` | 135673 / 140544 / 145379 | 0–233（首次缓冲摊销） | 0 |
| `n=1000/MapBuffer.Range` | 14049 / 14619 / 14121 | 0 | 0 |
| `ShardedMapRangeCompare` shards=1/8/16 `Map.Range` | ≈14.9–16.3µs | 0–2 | 0 |
| 根包 `BenchmarkMapRange1000`（优化前 25683/26950/27392 ns、16384B、1） | 14741 / 14355 / 15769 | 2 | 0 |
| 根包 `BenchmarkMapRangeInto1000` | 14373 / 14036 / 14630 | 1–2 | 0 |

- 说明：`Map.Range` 稳态分配由 1 alloc/op、16KB（n=1000）降为 0 alloc/op；`n=10000` 的少量 B/op 来自 `b.N` 很小时首次池缓冲分配的摊销，非每轮分配。`MapBuffer.Range`/`RangeInto` 与 `SnapshotInto` 行为/数值基本不变；`ShardedMap` Range 同样受益，且保持全分片锁内快照、锁外回调语义。
- 独立回滚演练（实际运行）：临时将 `Map.Range` 恢复为 `SnapshotInto(nil)` 旧实现后执行 `go test -count=1 ./internal/pkg/concurrentmap`（ok）、`go test -cover ./internal/pkg/concurrentmap`（100.0%）、`GOMAXPROCS=4 go test -run '^$' -bench 'BenchmarkMapBufferRange/n=1000/Map.Range$' -benchmem -benchtime=100ms -count=3 ./internal/pkg/concurrentmap`：n=1000 为 21245/23983/24427 ns、16384B、1 alloc/op，n=10000 为 226256/208379/207728 ns、163840B、1 alloc/op；恢复优化实现后测试/基准重新通过。原始记录见 `testdata/bench/b22-maprange-2026-12-24-linux-amd64-go1.27.5-n100.txt`。
- 缺口与限定：以上为本地短采样，仍缺固定环境 `-count=6` `benchstat -alpha 0.05` 门禁（2026-12-24 已补本地固定环境 `-count=5` 基准与 CPU/内存 pprof，见 §10）；因属内部实现优化、无公开 API/计费/行为变化且已有本地前后对比、回滚演练、100% 覆盖与 race 证据，按 B22 低风险可证据支持项默认化；其余 opt-in 项仍按 §8 结论保持默认关闭/opt-in。

## 10. B22/B19b 固定环境证据补齐：`-count=5` 基准、pprof 与 shadow 重复观测（2026-12-24）

- 环境（实际命令输出）：原始证据头为 `HEAD=a7528e0` + 工作区并行未提交改动（后续收敛为代码基线 `572fdbd`，文档提交 `f07fd24`；原始证据文件未修改）；`uname -a` = `Linux mini-0 6.6.162-2-MANJARO #1 SMP PREEMPT_DYNAMIC Tue Nov 10 19:44:41 UTC 2026 x86_64 GNU/Linux`；CPU = `Intel(R) N100`（4 logical CPUs / 4 cores，1 thread/core，L3 6 MiB，nproc=4）；`go version` = `go1.27.5-X:nodwarf5 linux/amd64`；命令显式 `GOMAXPROCS=4`，根包 `GIN_MODE=release`。
- 采样口径与限制：所有基准均为真实执行的 `go test -run '^$' -bench '<pattern>' -benchmem -benchtime=100ms -count=5`（逐包命令与 5 次原始 ns/op/B/op/allocs/op 见原始记录）；pprof 为 `-benchtime=300ms -count=1` 短采样。**均为本地 N100/4 线程短采样，非 `ubuntu-latest` + `go.mod` Go 版本的 `benchstat -alpha 0.05` 门禁基线；不改变任何 opt-in 默认值/生产源码。**
- 新增/更新证据文件：
  - `testdata/bench/b22-final-2026-12-24-linux-amd64-go1.27.5-n100.txt`：全部关键候选基准的固定环境 `-count=5` 结果（已注明非门禁限制与并行工作区数值变化）。
  - `testdata/bench/b19b-shadow-2026-12-24-linux-amd64-go1.27.5-n100.txt`：B19b shadow 稳定/churn/invariant 重复运行、race 与 `BenchmarkMembershipShadowCheck` 记录。
  - `testdata/bench/profiles/`：5 组代表性基准 CPU+内存 pprof 及 `*.top.txt` 摘要，`MANIFEST.txt` 记录生成/摘要命令、文件名、字节数、sha256（单个 3–15KB，总约 100KB，本地归档不纳入门禁）。
- 关键基准结果（5 次运行范围，ns/op；B/op；allocs/op）：

| 能力/基准 | 关键结果（本次固定环境实测） | 观察/限制 |
|---|---|---|
| `Server.clients` 分片 | `MixedReadWrite` shards=0/1/2/8/16：629–887 / 605–736 / 617–635 / 600–659 / 607–650，均 0B、0 alloc；`Lookup` single 106.6–110.0 vs sharded8 37.58–38.71（0B、0 alloc） | 纯读分片收益稳定；本次 MixedReadWrite 为 0 alloc（历史记录 575B 系并行工作区实现/基准变化）；混合读写差异仍在短采样噪声内，保持 opt-in |
| 心跳 legacy/shadow/index | `HeartbeatScanModes` 1000 客户端稳态：legacy 87.0–88.4µs（11–12B，0 alloc）、shadow 86.2–92.1µs（219–220B，5 alloc）、index 0.970–1.022µs（112B，3 alloc）；`CheckHeartbeat100/1000/10000` ≈9.18–10.98µs / 93.5–107.5µs / 3.36–3.56ms；`MembershipShadowCheck` 7.69–8.23µs（450.6–563.1ns/check，2968B，43 alloc） | index 稳态收益显著但基准强制合格且无到期/网络关闭混合；shadow 多 5 alloc；仍缺生产 shadow 零失配长期观察/回退演练 |
| 共享帧单次计费 | `LogicalEnqueue100` 59.4–66.6µs、14764–14765B、207；`SingleCharge100` 50.6–56.5µs、5355–5356B、110；`SingleCharge1000` 0.675–0.704ms、49255–49279B、1010 | 单次计费降低本地分配/计费开销；计费口径变化归 v2，仍缺 CI benchstat/迁移与回滚演练 |
| Stop / CallbackControl / LogSample / TLS reload | `StopNotifyClose` sync 24.6–28.1µs/31296–31300B/31 vs async 21.3–23.5µs/31695–31697B/35；`CallbackControlInbound` disabled 10.5–11.1µs/920–921B/15 vs enabled 24.4–25.2µs/1770–1772B/28；`LogSampleInfo` disabled 604–658ns、drop 351–376ns、keep 593–650ns（均 0/0）；TLS slot 1.05–1.17ns，unchanged 1.95–2.16µs/576B/4，force 57.1–69.8µs/8850–8851B/117 | 与历史结论一致；仍缺阻塞 `OnClosed`/长尾残留 profile、生产观察与迁移评审 |
| Map / MapBuffer / 分片 Map | root `MapRange1000` 15.0–15.6µs/2B/0，`MapRangeInto1000` 14.8–16.3µs/2B/0；concurrentmap n=1000 `Map.Range` 14.7–16.4µs/0–2B/0 vs `MapBuffer.Range` 14.2–14.9µs/0/0；n=10000 `Map.Range` 139.0–142.2µs/0–194B/0；`SnapshotInto(nil)` n=1000 19.8–22.9µs/16384B/1 vs reuse 12.6–12.8µs/1–2B/0；`ShardedMapGet` 1/8/16/64：92.5–110 / 37.2–39.8 / 26.4–28.9 / 16.9–20.4ns；`MixedReadWrite` 1/8/16/64：53.9–71.0 / 70.6–83.1 / 59.8–76.7 / 50.8–61.5ns | `Map.Range` 默认内部优化后 0 alloc 复现；分片纯读收益明确、混合读写/遍历有回退形态，保持 opt-in API |
| Pool / 分片 Pool / LockSample | `PoolSubmit` 1.06–1.21µs/229–235B/5；`LockSample` disabled 12.7–13.2ns vs enabled 19.4–19.8ns（0/0）；`ShardedPoolSubmitParallel` shards=1/2/8/64：1.07–1.14µs / 0.70–0.73µs / 0.41–0.43µs / 0.33–0.37µs（4/3/3/3 alloc）；`Skewed` 各分片 1.07–1.20µs；`Stats` 1/2/8/64：61.6–64.5 / 103–104 / 361–397 / 2754–2805ns | 均匀分片收益明显、倾斜受单锁限制、Stats 随分片变慢；仍缺 `Server.Task` 接入评估/profile |
| 空间异步广播 / 共享快照 / 所有权 | `SendAll100` 16.3–16.7µs/1960B/7；`BroadcastAsyncRealEnqueue100` 121–163µs/41913–41914B/462（含 Wait/drain）；`SnapshotMembers100` 15.2–16.8µs/11256B/14；`SendAllOwnedBytes` 38.8–42.8µs/19578–19579B/307 | 异步端到端含等待/排空；仍缺同负载无等待对比、认证槽饱和 profile 与生产 shadow |
| connect SendQueue / 所有权 / FramePool | `RejectEnqueueWorker` 3.34–3.91µs/751–809B/10–13；`RejectQueueFull` 49.3–52.3ns/0/0；`ErrorNotifyQueueFull` 76.8–87.3ns/2B/0；`AsyncClose` 85.1–119.1µs/2039–2082B/25；`SendBytes` 3.80–5.92µs/520–568B/2–3 vs `SendBytesOwned` 4.74–5.78µs/707–728B/4–5；`ReconnectDelay` 13.7–14.7ns/0/0；`NotifyDrain` 5.35–5.71µs/192B/3；FramePool 1KB fresh 244–271ns/1024B/1 vs reuse_clear 50.5–54.7ns/0/0；1MB fresh 135–312µs/1MB/1 vs reuse_clear 35.0–39.6µs/0/0 | 队列满拒绝开销低；Owned 尚未优于拷贝路径；2026-12-27 已补 Wait/慢消费者基准与 `connect_async_wait.*` profile（SlowConsumer 11.7µs/989B/6 allocs、Cancel 856ns）与 FramePool GC/内存 profile（`framepool.*`）；兼容迁移与默认化评审仍需保留 |

- pprof 摘要（5 组 CPU+内存，细节见 `testdata/bench/profiles/MANIFEST.txt` 与 `*.top.txt`）：
  - `heartbeat_scan_modes`：CPU total 1.50s，flat 头部 `sync/atomic.(*Int32).Add` 18.67%、`maps.(*Iter).Next` 10.67%、`scanLegacyHeartbeat.func1` 7.33%（cum 35.33%）、`heartbeatEvaluate` 5.33%；mem alloc_space 347.6MB 主要为 benchmark 构造 1000 客户端（`NewOutboxQueue` 283.7MB）及 `heartbeatHealthCheck` 33.5MB（含 setup）。
  - `space_shared_frame`：CPU total 2.29s，`atomic.Add` 15.72%、`sort.partition_func` 7.42%、`scanObject` 6.99%、`enqueueQueuedLocked` 2.18%；mem 554.1MB 含构造（`NewOutboxQueue` 272.2MB）、`enqueueQueuedLocked` 111.0MB、`ScopedSpaceKey` 64MB。
  - `callback_control`：CPU total 1.23s，`runtime.pcvalue` 13.82%、`readvarint` 10.57%、`futex` 8.13%、`step` 8.13%，`runtime.traceback2` cum 56.10%（与回调路径 goroutine ID/栈获取开销一致）；mem 88.5MB 主要为 JSON 解码（`NewDecoder` 19.5MB、`CodecV1.DecodeFrame` 7.5MB）、`handleMessageWithScope` 6.5MB、`callbackcontrol.doWithStop` 5.5MB、`safecall.CurrentGoroutineID` 5.5MB。
  - `sharded_pool_submit_parallel`：CPU total 4.30s，ants `spinLock.Lock` 6.05%、`procyieldAsm` 4.88%、`casgstatus` 4.65%、`taskGuard.run` 3.26%；mem 379.2MB 主要 `SubmitGuarded` 214.0MB、`newAdmitWaiter` 83.0MB、`newTaskGuard` 60MB。
  - `server_clients`：CPU total 5.38s，`atomic.Add` 43.49%、`concurrentmap.Map.Get` 8.36%（cum 60.04%）、`SnapshotTransform.func1` 4.28%、`Map.Range` 2.79%（cum 32.16%）；mem 37.9MB 主要为 benchmark 自身插入/快照准备及 pprof 开销（MixedReadWrite/Lookup 稳态 0 alloc）。
- B19b shadow 重复观测（`b19b-shadow-2026-12-24-linux-amd64-go1.27.5-n100.txt`）：
  - 稳定成员并发广播（`-count=5` 同进程）：5/5 PASS，每次 `checks=12800 mismatches=0 auth_calls=12800 broadcast_errors=12800`，耗时 7.04–8.69ms；零失配条件为成员集合稳定、`RecheckAuthOnSend=true`、版本未推进，且最终仍保留精确 token 复核。
  - 并发 churn+广播（5 次独立进程，每次 `-count=1`）：5/5 PASS，每轮 `broadcasts=320 checks_upper_bound=8160`，耗时 16.3–30.3ms，`auth_calls=5299–6947`、`mismatches=279–577`；失配为并发 Join/Exit/Delete/重连/Rename 推进空间级 `memberVersion` 的良性信号，不代表安全错误；清理后稳定成员双侧索引/成员数/快照一致。
  - 不变量（5 次独立进程）：5/5 PASS，每次 `checks=5 mismatches=3`（其他成员 Join 良性推进 + 删除后旧快照 + 重连后旧快照各 1）；`Rename` 不推进 `memberVersion`；版本未变时 `current=true` 无假阴性。
  - `-race -count=1`：PASS，无 DATA RACE（steady checks=12800/mismatches=0；churn broadcasts=320/auth_calls=6169/mismatches=614；invariant checks=5/mismatches=3）。
  - 限制：单进程直接 `-count=5` 时 steady 全通过，但 churn/version 第 2–5 次因测试使用固定全局 Space 名称且未清理注册表而报 `space already exists`；本次未改测试/生产代码，改用 5 次独立进程获得 5 轮通过结果。shadow 仍仅覆盖同步 `RecheckAuthOnSend && SpaceAuth != nil` 广播路径、无真实网络/异步路径，生产长期 shadow 零失配观察仍缺。
- 仍缺项（准确限定，不夸大；2026-12-29 注记：第 (1) 项 `ubuntu-latest` 固定门禁基线已由 run `52446986163` 生成、Nightly `52459486644` success，已关闭；第 (4) 项已有 `release_signoff_v2.1.0.md` 记录，正式独立评审仍待外部）：(1) 真正的 `ubuntu-latest` + `go.mod` Go 版本固定门禁基线、`-count=6` 与 `benchstat -alpha 0.05` 对比（本轮为本地固定环境 N100 `-count=5` 记录）；(2) 生产长期 shadow/观测数据（心跳 index/shadow、分片、空间广播、版本 shadow）；(3) 专项 profile 本地已补证（2026-12-27：FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和、广播批处理；见 `profiles/MANIFEST.txt` 2026-12-27 段，均为本地短采样非 CI 基线，待评审确认；`Server.Task` 暂不接 `ShardedPool`、`LegacySelfCallDetection` 为无行为兼容字段，已评估无需专项 bench）；(4) 正式发布签核（`CHANGELOG.md` 版本/日期已定稿为 v2.0.0/2026-12-24）。**V2-5/V2-6 默认已切换（保留显式 `v1`/`default`/`lenient` 回退）；`defaultization_evidence.md` §4.3 其余 opt-in 清单保持默认关闭；`Map.Range` 内部缓冲复用默认启用且可独立回滚。** 证据引用：`b22-local-*`、`b22-maprange-*`、`b22-final-2026-12-24-*`、`b19b-shadow-2026-12-24-*`、`profiles/MANIFEST.txt`、`testdata/bench/*-2026-12-27.txt`。
