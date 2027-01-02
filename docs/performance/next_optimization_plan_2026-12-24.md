# 后续性能与容量优化方案（2026-12-24）

> 本方案基于 2026-12-24 的 `v2.0.0` 代码与两份配置模板压测/爬坡结果（见 §1 证据）制定；**历史时点快照（2026-12-27，基于 `18d3db2` 与后续文档提交；其中“仍待办/未闭环”为当时记录，已关闭项见下方 2026-12-29/31 更新）**：2026-12-24 已实施 P0-1/P0-2/P0-3/P1-1 配置模板与 P2-1 压测工具（见 §7）；2026-12-27 已补齐阻塞测试修复、P1-1 10k 手工入口验证（`WS_SCALE_RAMP=1`，非默认自动验证）与 `scripts/loadtest -dial-rate` 限速爬坡选项、P1-2 广播观测与 opt-in 批处理（批处理基准见 `broadcast_batch-2026-12-27.txt`，未观察到稳定收益，默认保持 batchSize=1）、P1-3 独立进程观测/容量文档与 10k/20k 复测、性能配置 50k 上限评估（100→50,000 通过，见 `performance_config_50k_upper_bound_2026-12-27.md`）、专项 profile 补证（FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和，见 `testdata/bench/profiles/MANIFEST.txt` 2026-12-27 段）、P2-1 nightly smoke 门禁与 P2-2 本地评估（见 §8）。2026-12-27 已实施未闭环优化项：P1-1 新增服务端 opt-in `max_concurrent_upgrades`（默认 0 不限，超限快速 503 + Retry-After，补配置/升级准入测试）；P1-2 实施同步广播关闭成员快检、异步广播批次结果聚合/调度瘦身、单收件人发送/入队减少原子/锁/分配（基准见 §8.1）；P1-3 connect 正常上下文（含可取消/超时/signal）每连接持久 goroutine 3→2（AfterFunc 替代 watchContext 常驻协程）（可取消上下文经 AfterFunc 也已降至 2 个）。仍待办/未闭环：P1-2 原始尾延迟验收目标（10k p99≤20ms、20k≤100ms）经新口径目标评审未通过（`p1_2_target_review_2026-12-27.md`），已拆分为 Server fanout SLO（架构待办 B-next）与端到端交付 SLO（独立 driver/目标硬件复核）；B-next writer 池 P0/P1/P2 已实现并完成 10k/20k 独立进程 A/B（`writer_pool_p2_measurement_2026-12-27.md`：硬门禁通过、goroutine 峰值减半，原 20ms/100ms 仍未通过，默认 opt-in 关闭；P3 50k（pool4）全档通过并复测 WriteErrors=0/WriteCloseErrors=0（pool8 10k/20k 已补测）与慢消费者矩阵 3/3 + 压力 2/2（触发有界溢出/强制关闭）通过，关闭边界写错误已拆分 `WriteCloseErrors`，用户决策不做 30 分钟长稳，10 分钟 soak r3 通过；pool8 50k r2 通过，pool16 50k 与独立 driver 主机复核待后续）、`ubuntu-latest` 正式 benchstat 基线、生产长期 shadow、mTLS/SNI 部署侧长稳、迁移/回滚复核与正式 release signoff；范围外四项保持未实现。`Server.Task`/`LegacySelfCallDetection` 已评估无需代码改动。lockgraph `-check` OK（当时基线 80 节点/42 边/143 未解析；当前工作树基线 119/103/197（100/56/157 为历史））、`releasecheck` OK。实施按批次提交，每批通过完整门禁并回填本文件状态。
>
> **2026-12-29 后续状态更新（追加，不篡改上方 2026-12-27 快照）**：pool16 50k 容量已补测 **PASS**（本地硬门禁通过，但 Tier B wait/write max 仍超阈值，见 [`writer_pool_pool16_50k_2026-12-29.md`](writer_pool_pool16_50k_2026-12-29.md)）；慢消费者 `0/1/5/10% × workers 1/4/8/16` 完整矩阵 **16/16 PASS**（[`writer_pool_slow_consumer_matrix_2026-12-29.md`](writer_pool_slow_consumer_matrix_2026-12-29.md)）；SLO 内部基线定案（[`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)）；`ubuntu-latest` 正式 benchstat 基线已由 `bench-baseline.yml` run `52446986163` 生成（sha256 `82b45bff...`）并替换，Nightly run `52459486644` **success**（该项关闭）；`Map.Range` 代码级回滚演练完成（[`../design/migration_rollback_review_2026-12-27.md`](../design/migration_rollback_review_2026-12-27.md) §5）；`scripts/loadtest` 已支持 mTLS/SNI 并完成本地 harness/证书轮换 soak PASS（[`mtls_sni_reload_soak_2026-12-29.md`](mtls_sni_reload_soak_2026-12-29.md)）；当前 `main` `e870888` 的 CI run `52461521612` 9/9 success。范围外四项按 2026-12-29 [`../design/scope_boundaries.md`](../design/scope_boundaries.md) 口径关闭、不计缺口。**2026-12-29/31 后续关闭/更新**：本地 30 分钟与 1 小时 50k/pool4 loopback soak 均已 PASS（r2；生产网络/独立 driver/目标硬件长稳仍未完成）；5–10% 大消息慢消费者已评估、三套生产模板已收紧为 2MiB/1 drop（隔离瞬态 fast p99 1.8–4.7s 边界仍披露）；`release.yml` 实跑通过 run `52514471246`（5/5 success）；已有 `release_signoff_v2.1.0.md` 签核记录。**仍待办/外部项**：独立 driver 主机/真实网络/目标硬件复核、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审、生产外部部署与灰度。

## 1. 现状证据与基线

- **真实广播压测**（16 客户端、10s、总目标 10k msg/s、256B 二进制广播；驱动端与服务端同进程合计）：
  - 安全配置（`example/config.security.json`，TLS 注入临时自签证书）：发送 98,408、投递 1,476,120（100% 完整、0 错误），`TotalAlloc≈1.85GB`、`GC=670`、Heap 峰值 6.1MB、goroutine 峰值 119；
  - 性能配置（`example/config.performance.json`，ws + 异步广播）：发送 98,587、投递 1,577,392（100% 完整、0 错误），`TotalAlloc≈2.35GB`、`GC=736`、Heap 峰值 7.0MB、goroutine 峰值 114；
  - 差异来源：性能配置异步广播每消息增加 task/队列/worker 管线分配（约 +0.5GB 分配）及含发送者 16 vs 15 收件人；GC 次数受 `TotalAlloc` 与活跃堆共同影响。记录见 `docs/performance/config_profiles_load_validation_2026-12-24.md` 与 `testdata/bench/config-load-*.txt`。
- **连接数爬坡**（4 核 N100、15GiB、Go 1.27.5、loopback；每客户端 2s 一次 64B echo + 服务端 1s 一次全空间广播；以下为 2026-12-24 同进程基线，2026-12-27 独立进程 10k/20k/50k 见 `independent_process_observation_2026-12-27.md` §4.3 与 `performance_config_50k_upper_bound_2026-12-27.md`）：
  - 性能配置：100→20,000 连接全部通过；20k 档 RSS 峰值约 2.11GB（同进程驱动+服务端合计）、goroutine 峰值 120k、CPU 1.61 核、FD 40,008，echo/广播 100% 完整，p99 265ms；
  - 安全配置：100→5,000 通过；10,000 档用 16 个爬坡 worker 通过（RSS 1.27GB、goroutine 60k、CPU 1.22 核、p99 89.5ms）；默认 64 worker 首跑失败（`connected=10000`、`auth_ok=9981`、19 个回调错误），定位为 TLS 握手突发撞上 `auth_timeout_seconds=10`；
  - 单连接增量（同进程合计上界）：约 5–6 goroutine、2 FD、RSS 约 90KB/连接（ws）或 116KB/连接（TLS）；收尾后 goroutine 回落到 3、FD 回落到 7、`server_clients=0`。
  - 记录见 `docs/performance/config_profiles_connection_ramp_2026-12-24.md` 与 `testdata/bench/config-ramp-*.txt`。
- **基准与 pprof 热点**：
  - `BenchmarkSpaceSendAll1000`：205µs/op、16,488B/op、5 allocs/op；`alloc_space` 93.79% 位于 `internal/spacemanager.(*Manager).SnapshotSpace`；CPU 中 `sort.partition_func` cum 37.13%、`internal/reflectlite.Swapper.func9` cum 27.11%（排序相关）；
  - `BenchmarkSpaceBroadcastAsyncRealEnqueue100`：113µs/op、33,496B/op、253 allocs/op；`BenchmarkSpaceSendAllSingleCharge1000` 666µs/op，高于默认 `BenchmarkSpaceSendAll1000` 205µs/op（需定位额外成本）；
  - `BenchmarkClientConnectSendData`：7.2µs/op、640B/op、8 allocs/op；`BenchmarkClientConnectAsyncSendRejectEnqueueWorker`：1,023B/op、21 allocs/op；`BenchmarkSpaceSendAll10000` 3.56ms/op、163,944B/op；
  - `BenchmarkHeartbeatScanModes/index` 0.93µs/op vs `legacy` 87.5µs/op；`BenchmarkServerClientsMixedReadWrite/shards=16` 844ns vs `shards=0` 906ns；`BenchmarkShardedPoolSubmit/shards=64` 502ns vs `shards=1` 1147ns。
  - 基准汇总见 `testdata/bench/config-load-*.txt` 与 `docs/performance/config_profiles_load_validation_2026-12-24.md`。

## 2. 目标与非目标

**目标**：在保持严格默认与 100% 投递语义下，降低广播扇出/消息发送分配与尾延迟，提升 10k–20k 连接下的稳定性和可观测性，并把压测沉淀为可重复门禁。

**非目标**：不改变 `protocol_version=auto`/`malformed_frame_policy=strict`/未认证控制帧 reject/SpaceManager 默认权威等安全默认；不将 opt-in 能力默认打开（`SpaceBroadcastAsyncEnabled`、`SharedPayloadSingleCharge`、`HeartbeatScanMode=index`、`server_clients_shards` 等仍保持 opt-in，仅在性能/安全 scale 模板中显式启用）；不把本地观测当作 `ubuntu-latest` 固定基线。

## 3. 优化项

### P0-1 `SpaceManager` 快照分配与排序优化（含无排序遍历决策）

- **问题**：每次全空间广播都经 `spaceManagerAdapter.snapshotMembersFor` 调用 `Manager.SnapshotSpace`，分配成员快照并排序；`BenchmarkSpaceSendAll1000` 中 `SnapshotSpace` 占 `alloc_space` 93.79%、排序 CPU cum 约 37%，直接推高 5k/10k/20k 全空间广播尾延迟（p99 20k 档 265ms）。
- **契约结论（2026-12-24 复核）**：
  - 公开 `Manager.SnapshotSpace`/`SnapshotSpaces`/`SnapshotMembers` 与 `Space.Snapshot` 的文档和测试明确要求**确定性升序**（SpaceKey、ClientID），用于稳定诊断输出、快照对比与反射/深度断言（`TestSnapshotsDeterministicAndDetached`、`TestDeterministicSnapshotsAndQueries`、`whitebox_accessors_test` 等依赖）；因此**不在公开快照 API 上取消排序**。
  - 广播热路径只需成员集合与版本复核，不依赖成员遍历顺序；当前路径承担了不必要的排序与中间 `[]Member` 分配，是本项 pprof 热点。**决策：内部热路径改为无排序遍历，公开快照保持有序契约**。
- **方案**：
  1. 在 `internal/spacemanager` 增加内部无排序遍历/拷贝接口：`WalkSpaceMembers(spaceKey string, fn func(clientID int64, token uint64) bool) (version uint64, ok bool)`（在 Manager 读锁内遍历 `spaces[spaceKey]`；回调只读映射/写入调用方切片，禁止回调内阻塞或再获取其他锁），或 `CopySpaceMembersUnsorted(spaceKey, dst []Member)`；不分配中间 `[]Member`、不排序；
  2. `spaceManagerAdapter.snapshotMembersFor` 改用该接口直接填充 `dst []spaceMember`，配合 `Space` 现有 `borrowMemberBuf`/有界缓冲复用（上限沿用 16384，超限清理后丢弃）；`space_async.go` 快照入口复用同一适配器方法；
  3. 公开 `SnapshotSpace`/`SnapshotSpaces`/`SnapshotMembers` 与 `Space.Snapshot` 继续排序（后者现有排序逻辑不动）；`spaceManagerAdapter.snapshotMembers(name)` 保持有序；
  4. 顺序语义处理：广播投递本身不承诺成员遍历顺序，同收件人消息 FIFO 由既有任务/队列保证；若多成员错误样本需要稳定顺序，在错误路径（最多 64 条样本）按 ClientID 排序输出，正常无错路径不排序；`SpaceAuth` 回调顺序不新增强保证，测试不得依赖成员遍历顺序（实现前核对现有测试）；
  5. 锁内只做必要的成员表读取与版本获取，不新增反向锁边；若新增内部接口，检查 lockgraph 基线并人工复核。
- **涉及文件**：`internal/spacemanager/spacemanager.go`、`space_adapter.go`、`space.go`、`space_async.go`、`space_perf_test.go`、`benchmark_test.go`、`space_round8_test.go`、`space_async_test.go`、`docs/design/lock_graph.json`（若锁变更）。
- **验收**：
  - 公开快照升序契约测试全部保持通过（`internal/spacemanager`、`whitebox_accessors_test.go`、`Space.Snapshot`）；
  - `BenchmarkSpaceSendAll1000` `alloc_space` 下降 ≥70%、`allocs/op` 5→≤3、`B/op` 显著下降；
  - 10k 档全空间广播压测 p99 目标 ≤20ms（基线 76–89ms）、20k 档目标 ≤100ms（基线 265ms），echo/广播完整率保持 100%、0 错误（**历史目标：2026-12-29 已撤销，改按 `slo_decision_2026-12-29.md` §4 的 N100 4 核基线**）；
  - `SpaceManagerShadowMismatches=0`、`go test -race -count=3 . ./internal/spacemanager`、`-tags ws_faultinject`、`lockgraph -check` 通过；错误样本/SpaceAuth 顺序行为在测试与 `CHANGELOG.md` 中明确。
- **回滚**：`snapshotMembersFor` 可按提交/开关切回旧有序 `Manager.SnapshotSpace` 路径；不涉及公开 API 或数据结构迁移。

### P0-2 异步广播任务/队列分配与 `SharedPayloadSingleCharge` 成本

- **问题**：异步广播每消息 33.5KB/253 allocs；单次计费 1000 成员基准 666µs 高于默认 205µs，开启性能配置后额外成本需解释并优化；20k 档广播 p99 仍有较大余量可压缩。
- **方案**：
  1. 剖析 `submitSpaceBroadcast`、task/result/错误样本/任务完成 channel 分配；池化 task 外壳与错误结果切片，避免每广播重复分配；
  2. `broadcastErrors` 聚合改用栈上小缓冲/固定数组，错误样本超限只保留汇总计数；
  3. 定位 `SharedPayloadSingleCharge` 路径：检查 `newSharedFrameBudget` 成员遍历/帧预算构造/每收件人 lease 是否重复分配或锁内构造，优化为单次遍历预计算；基准对比单次计费 vs 逻辑计费的分配与延迟；
  4. 评估 `SpaceBroadcastQueueSize/QueueBytes` 下的背压与批处理能力（合并同空间相邻小广播任务或在 worker 内批处理），保持同空间 FIFO 与认证 fail-closed 语义；
  5. 压测/故障注入补充队列满、取消、Stop/DeleteSpace 竞态与 panic 路径。
- **涉及文件**：`space_async.go`、`space.go`、`internal/broadcaststate/*`、`internal/budget/*`、`internal/clientstate/payload_lease.go`（如复用）、`space_async_*_test.go`。
- **验收**：`BenchmarkSpaceBroadcastAsyncRealEnqueue100` allocs/op 下降 ≥50%、B/op 下降 ≥40%；`BenchmarkSpaceSendAllSingleCharge1000` 不高于默认路径 1.5 倍或有明确取舍说明；10k/20k 爬坡 `SpaceBroadcastQueueFull=0`/Failed=0，完整率 100%；`-race -tags ws_faultinject` 通过。
- **回滚**：池化/批处理逻辑保持独立 helper，异常可恢复原路径；不改变默认 opt-in 关闭。

### P0-3 消息序列化/发送路径分配优化

- **问题**：`ClientConnectSendData` 8 allocs/640B，`AsyncSend*` 21 allocs/1KB；服务端 echo 对 `json.RawMessage` 再序列化/编码；20k 连接爬坡总分配 2.35GB，GC 次数高（736/10s）。
- **方案**：
  1. `connect.SendData` 减少重复 JSON 缓冲分配：使用可复用 `bytes.Buffer`/预分配切片，避免 `json.Marshal` 后再拷贝进帧编码；保留 error 语义与 nil/closed 校验；
  2. 服务端回调已有原始帧时提供“直接回显/转发”低拷贝路径（如按已编码帧发送，注意版本锁定与所有权），减少 `RawMessage` 二次序列化与切片拷贝；
  3. 协议 v1/v2 编码缓冲与共享帧：复用帧缓冲需严格绑定发送完成/writer 退出释放（沿用 `PayloadLease`/`FramePool` opt-in 语义；默认安全路径不得引入 UAF）；
  4. 基准增加 `SendData`/`AsyncSend` allocs/op 回归断言，并验证 GC 次数/总分配/message 改善。
- **涉及文件**：`connect/client.go`、`connect/async_send.go`、`connect/owned_send.go`、`client.go`、`protocol_codec.go`、`internal/protocol/*`、`internal/framepool/*`（仅若复用安全路径）。
- **验收**：`BenchmarkClientConnectSendData` allocs/op 8→≤4、B/op 下降 ≥30%；异步发送 allocs/op 21→≤10；16 客户端广播压测 `TotalAlloc/msg` 下降 ≥20%、GC 次数同步下降且无泄漏；`go test -race` 与 `ws_faultinject` 所有权/放弃路径测试通过。
- **回滚**：新增低拷贝路径按开关或方法隔离，保留原编码路径；帧池不进入默认路径。

### P1-1 TLS 大连接爬坡准入与安全 scale 模板

- **问题**：安全配置 10k 档 64 worker 爬坡因 TLS 握手突发撞上 `auth_timeout_seconds=10` 出现 19 个认证未完成；16 worker 后 100% 通过。当前安全模板没有明确的大连接爬坡指引/缩放变体。
- **方案**：
  1. 固化爬坡建议：服务端侧/文档提供 TLS 握手并发限制或分批建连建议；评估新增 `max_concurrent_upgrades`/准入配置是否必要（优先文档/示例避免新增复杂配置）；
  2. 评估 `auth_timeout_seconds` 与 TLS 握手耗时关系，给出大连接部署推荐值（不改变默认 10s 安全边界）；
  3. 新增 `example/config.security-scale.json`（可选）：保持严格认证/同源/协议/畸形帧/未认证控制帧 reject/事件白名单/预算/回调控制等安全项，仅启用规模必需项（如 `heartbeat_scan_mode=index`、`server_clients_shards=16`、按需 `auth_timeout_seconds=30`、明确广播 API 选择）；
  4. 增加 10k 安全配置爬坡自动用例（限速与非限速对比），验证握手失败/认证超时行为与恢复。
- **涉及文件**：`example/config.security*.json`、`example/README.md`、`docs/performance/*`、`server.go`/`client.go`（若增加准入限制）、`round*_test.go`、压测脚本。
- **验收**：10k 安全配置在文档推荐爬坡方式下 0 认证超时/0 错误的 100% 连接成功；`security-scale` 模板通过加载/字段契约测试与 10k 压测；默认安全配置行为不变。
- **回滚**：仅新增配置模板/文档与可选准入逻辑，默认关闭/不影响现有配置。

### P1-2 广播扇出隔离与尾延迟观测

- **问题**：echo p50 约 0.3ms，但 1s 全空间广播使 p95/p99 在 10k/20k 档升至数十~百 ms（20k p99 265ms）；同步广播在读回调路径直接承担 O(n) 扇出。
- **方案**：
  1. 安全配置同步广播保持语义，但评估把广播提交与成员快照/扇出移出读回调关键路径（有界 worker/队列，保持认证 fail-closed 与空间内顺序约束，默认不改变同步 API 返回语义的 opt-in 路径）；
  2. 广播批处理/合并：同空间短时间多条小消息在 worker 内合并编码或复用帧（需要明确顺序/错误语义，默认关闭 opt-in）；
  3. 增加广播阶段耗时/队列深度/扇出延迟观测（优先复用现有 ServerStats/可选 Prometheus Histogram，不自动注册）；
  4. 在 5k/10k/20k 爬坡场景验证 p95/p99 与完整率。
- **验收**：10k 档广播 p99 有量化下降（与 P0-1 合并目标 ≤20ms；**历史目标，2026-12-29 已撤销**），20k 档不再出现百 ms 级尾延迟或说明取舍；`SpaceBroadcastQueueFull=0`、失败 0、完整率 100%；不引入消息丢失/乱序回归。
- **回滚**：广播卸载/合并保持 opt-in 或独立提交，默认同步路径行为不变。

### P1-3 每连接资源与独立进程观测

- **问题**：同进程合计约 5–6 goroutine/连接、2 FD/连接、90KB（ws）/116KB（TLS）RSS 增量；驱动端与 server 混在一起，无法精确区分服务端成本；20k 档 goroutine 峰值 120k。
- **方案**：
  1. 压测工具拆分 server/client 独立进程（或独立测试二进制），分别记录服务端/驱动端 RSS、CPU、goroutine、FD；
  2. 统计每连接 goroutine 来源（server 读循环/写 worker/心跳/回调/connect 客户端 read/heartbeat/watchContext/notify worker 等），推进可安全惰性化/合并的协程；
  3. 文档化容量估算公式（每连接 baseline + 队列预算 + 空间广播峰值），给出目标机 `ulimit -n`/内存/内核建议；
  4. 复测 10k/20k（以及性能配置 50k 上限评估）并更新爬坡记录与证据文件。
- **验收**：输出 server-only 与 driver-only 指标；若优化协程，服务端 goroutine/连接下降且关闭/泄漏测试通过；容量公式与实测误差在文档注明范围。
- **回滚**：协程合并仅在无生命周期语义变化下提交；保留独立进程工具便于对照。

### P2-1 压测工具产品化与 CI/Nightly 门禁

- **方案**：将临时 loadtest/ramptest 固化为 `scripts/loadtest`（支持 `-profile security|performance`、`-config`、`-clients/-duration/-rate/-stages/-hold/-ramp-workers`，输出文本+JSON 指标、可选 CPU/heap profile）；nightly 增加小规模固定爬坡/广播 smoke 与阈值（如 0 错误、完整率≥99.9%、goroutine/RSS 上界、alloc 回归）；CI 更新固定基准阈值。
- **验收**：本地与 CI 可重复运行，输出归档到 `testdata/bench/`；门禁失败可定位（错误率/完整率/资源/alloc）。

### P2-2 观测、文档与发布收尾

- 补充广播快照/编码/发送阶段的可选指标与 pprof 采样说明；固定环境 `ubuntu-latest` benchstat 基线（已由 run `52446986163` 生成并关闭）、生产长期 shadow、mTLS/SNI 部署侧长稳观测、正式 release signoff（见 `docs/design/remaining_batches_blockers.md`）。
- 复核 `connect` 脱敏错误 `redactedError.Unwrap` 的调用风险，评估提供安全解包 API 或文档约束；复核 lockgraph `unresolved`（跨函数/泛型保守标记）并在后续优化涉及新锁时保持基线更新。

## 4. 实施顺序与验收门禁

| 阶段 | 内容 | 主要交付 | 验收 |
|---|---|---|---|
| 阶段 1 | P0-1 / P0-2 / P0-3 | 内部无排序热路径/快照复用优化（公开快照保持有序）、异步广播分配优化、发送路径分配优化 + 基准/回归测试 | 公开快照有序契约测试通过；基准 alloc/延迟/GC 目标达成；10k/20k 爬坡复测；race/faultinject/releasecheck/lockgraph 通过 |
| 阶段 2 | P1-1 / P1-2 / P1-3 | TLS 爬坡准入与 security-scale 模板、广播隔离/尾延迟观测、独立进程压测与每连接资源优化 | 安全 10k 高并发爬坡 0 认证超时；10k/20k p99 目标；server-only 指标与容量文档 |
| 阶段 3 | P2-1 / P2-2 | loadtest 工具/CI nightly 门禁、发布流程项与文档同步 | nightly 可重复产出趋势；ubuntu benchstat/生产 shadow/正式 signoff 完成 |

每阶段必须通过：
- `gofmt -l .`、`go vet ./...`、`git diff --check`
- `go test ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=3 -shuffle=on . ./connect ./internal/pkg/pool`
- `go run scripts/releasecheck/main.go`
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`（涉及锁变更时重新生成基线并人工复核）
- 修改后的 loadtest/ramp 观测归档到 `testdata/bench/`，并在 `docs/performance/` 文档记录前后对比。

## 5. 风险与回滚

- **内部无排序热路径/快照复用**：可能使广播错误样本/`SpaceAuth` 调用顺序变为不确定，或缓冲复用引入陈旧引用/版本错配；缓解：公开快照仍保持有序契约，错误样本在错误路径按 ClientID 排序（若需确定性），SpaceAuth 顺序相关测试改为不依赖遍历顺序，缓冲复用遵循 `used` 清理/上限 16384 约定，保留旧 `SnapshotSpace` 回滚路径并通过 shadow mismatch/race/并发成员变更测试。
- **异步广播批处理/卸载**：可能影响同空间 FIFO、认证 fail-closed、停止收敛；缓解：保持 opt-in、沿用队列/认证槽/故障注入测试与 Stop 压力，默认路径不切换。
- **低拷贝/帧复用**：可能引入 UAF/双重释放；缓解：只使用已验证所有权租约语义，默认安全路径不启用帧池；扩展 `ws_faultinject` 用例。
- **安全配置模板变动**：不得降低安全默认；新模板仅显式提供规模选项，默认 `config.security.json` 保持严格基线；字段契约测试与 10k 压测复核。
- **容量结论外推**：当前为同进程/本机 loopback 结果，不可直接等同于生产；阶段 2 必须输出 server-only 数据并按目标硬件/真实网络重新签核。


## 6. 文档检查记录（2026-12-24）

- **证据核对**：§1 的压测/爬坡数值、基准与 pprof 百分比均与 `docs/performance/config_profiles_load_validation_2026-12-24.md`、`docs/performance/config_profiles_connection_ramp_2026-12-24.md`、`testdata/bench/config-load-*.txt`、`testdata/bench/config-ramp-*.txt` 及本次本地基准输出一致；证据文件路径均存在。
- **一致性检查与修正**：
  - P0-1 原方案遗留“确认是否需要排序”与“高频广播路径”等含糊表述，已根据代码/测试契约复核后改为明确决策（公开快照保留升序、内部广播热路径无排序遍历），并补充错误样本/`SpaceAuth` 顺序处理与回滚入口；同时修正不存在的测试名引用为 `TestSnapshotsDeterministicAndDetached`/`TestDeterministicSnapshotsAndQueries`；
  - 删除 P1-2 重复的第 4 条清单项；
  - 各优化项均包含问题证据、涉及文件、可度量验收与回滚/风险，对应 §4 阶段门禁与 §5 风险表。
- **检查结论**：整体方案内部一致，P0-1 决策可在后续实施时直接执行；实施前如需调整错误样本/`SpaceAuth` 顺序契约，将同步更新本文件、测试与 `CHANGELOG.md`。
- **§6 变更范围（文档检查轮次）**：仅更新方案文档，未修改 Go 代码、配置或测试；`go run scripts/releasecheck/main.go` 通过。后续代码/配置实施见 §7。


## 7. 本轮实施记录（2026-12-24）

### 7.1 已完成

- **P0-1 已实施**：新增 `Manager.WalkSpaceMembers` 无排序遍历接口，`spaceManagerAdapter.snapshotMembersFor` 直接填充复用 `dst`；公开 `Manager.SnapshotSpace/SnapshotSpaces/SnapshotMembers` 与 `Space.Snapshot` 保持升序契约，`Space.snapshotMembers()` 公开访问器路径仍排序，广播热路径不排序。
- **P0-2 已实施**：`broadcastErrors` 小容量/错误路径 ClientID 排序、异步派发缓冲池（成员/分片/批次复用）、错误样本内联、`Claims` 小内联、`PayloadLease` 惰性 channel；保留 FIFO/认证 fail-closed/Stop/DeleteSpace/panic 语义。
- **P0-3 已实施**：新增 `internal/protocol.AppendJSON`/`SealFrame`，connect/根包 `SendData` 单缓冲编码；异步 `enqueueAsyncDataCopyContext` 预检后再拷贝，减少 Reject 重试重复分配；`SendBytesOwned` 路径语义未变。
- **P1-1 已实施**：新增 `example/config.security-scale.json`（严格安全基线 + index 心跳/64 分片/客户端 16 分片/auth_timeout=30s，保持同步广播、证书占位），`example/README.md` 与 `example/basic/main_test.go` 已同步/校验。
- **P2-1 部分实施**：新增 `scripts/loadtest`（load/ramp、security/performance 配置、`-out`、CPU profile、stdout 关键指标）；同进程驱动+服务端，独立 server/client 进程观测仍属 P1-3 待办。

### 7.2 基准前后（本机 N100，`-benchtime=1s -count=3`，均值为代表）

| 基准 | 优化前 | 优化后 |
|---|---|---|
| `BenchmarkSpaceSendAll100` | 16.1µs / 1,896B / 5 allocs | 7.5µs / 16B / 1 alloc |
| `BenchmarkSpaceSendAll1000` | 205µs / 16,488B / 5 allocs | 82µs / 16B / 1 alloc |
| `BenchmarkSpaceSendAll10000` | 3.56ms / 163,944B / 5 allocs | 3.55ms / 16B / 1 alloc |
| `BenchmarkSpaceBroadcastAsyncRealEnqueue100` | 113µs / 33,496B / 253 allocs | 74µs / 11,170B / 111 allocs |
| `BenchmarkSpaceSendAllSingleCharge1000` | 666µs / 16,830B / 8 allocs | 536µs / 351B / 3 allocs |
| `BenchmarkClientConnectSendData` | 7.2µs / 640B / 8 allocs | 5.4µs / 616B / 4 allocs（客户端侧 payload 72B→48B；基准总体 B/op 受测试服务端 `io.ReadAll` 主导） |
| `BenchmarkClientConnectAsyncSendRejectEnqueueWorker` | 5.8–6.3µs / 1,023B / 22 allocs | 5.6µs / 592B / 4 allocs |
| `BenchmarkSnapshotMembers100` | 19–23.5µs / 11,192B / 12 allocs | 7.7–9.0µs / 9,312B / 8 allocs |

### 7.3 验证与待办（2026-12-24 历史时点）

- 通过：`go test ./...`（37 包）；`go test -tags ws_faultinject -race -count=3 -shuffle=on . ./connect ./internal/pkg/pool`（86s）；`scripts/loadtest` build/vet/test 与小规模 smoke；`scripts/releasecheck/main.go`；lockgraph 新基线 `80 节点 / 42 边 / 143 未解析`（当时基线；当前工作树基线 119 节点 / 103 边 / 197 未解析（100/56/157 为历史）；新增 `WalkSpaceMembers` 回调与 `heldSpaceMu` 未知锁标识的保守标记，需人工复核）。
- **未通过/阻塞项**：全量 `go test -race ./...` 在本机复跑出现非优化路径的测试稳定性问题：`TestRootLogSampleConcurrentLogsAndApply`/`TestClientLogSampleConcurrentLogsAndClose` 偶发采样计数 4–6（期望 3），`TestCov100RemainingRootEdges` 在并发全量 race 下曾超时；需作为独立测试/日志采样并发修复项处理，修复前不应宣称完整 race 门禁通过。
- 未实施：P1-2 广播扇出隔离/尾延迟优化（需在 P0 结果与 5k/10k/20k 重新压测基础上评审）、P1-3 独立 server/client 进程观测与每连接协程优化、P2-2 ubuntu benchstat/生产 shadow/mTLS-SNI 部署观测/正式 release signoff。

## 8. 后续实施与验证（2026-12-27）

### 8.1 已完成

- **阻塞测试修复**：`internal/logsample` 改为在采样状态锁内读取时钟并对并发时间戳抖动/小幅回拨设置容忍阈值（`period/10` 上限 100ms），修复 `TestRootLogSampleConcurrentLogsAndApply`/`TestClientLogSampleConcurrentLogsAndClose` 并发配额被错误重开（偶发 4–6）；`TestCov100RemainingRootEdges` 移除持外层 `RLock` 再调用内部加锁 `GetStatus` 导致的 RWMutex 死锁风险。
- **P1-2 已实施**：`ServerStats` 新增 18 个广播观测字段（同步/异步快照、扇出、排队耗时与最大值、worker 队列深度/批次/排空、同步调用计数，均为原子计数/有界内存）；新增 `Server.SetSpaceBroadcastBatchSize(n)`（opt-in，默认 1 关闭，范围 1..64，仅异步广播启用时可用；保持任务/收件人 FIFO）；`prometheus` 新增独立 opt-in `BroadcastMetricsText`/`WriteBroadcastMetrics` 与 `NewBroadcastLatencyHistograms`（不自动注册、不改默认导出文本）；补充 `space_async_observe_test.go`、`internal/broadcaststate/hub_observe_test.go`、`prometheus/broadcast_*_test.go` 等测试；lockgraph `-check` 通过（当时基线 80 节点/42 边/143 未解析；当前工作树基线 119/103/197（100/56/157 为历史））。
- **P1-3 已实施（工具、文档与 10k/20k 复测）**：`scripts/loadtest` 新增 `-role all|server|client`、`-listen`、`-server-url`、`-server-duration`、`-stats-interval`，支持独立 server-only/driver-only 进程观测、周期 `SERVER_SNAPSHOT`、跨进程认证确认（类型 102）与广播 `seq` 完整率推导；补 `loadtest_test.go` 与 `scripts/loadtest/README.md`；ramp 每档停止/重启 echo loop 并在最多 5s 内等待在途回显（修复跨进程尾延迟把在途回显误判为丢包）。容量文档 `docs/performance/independent_process_observation_2026-12-27.md` §4.3 已回填 2026-12-27 独立进程实测：性能 100→20,000（20k server-only goroutine 40,017/RSS 约 1.76GiB 阶段峰/整轮 1.85GiB/FD 20,008/CPU 整轮 0.302 核；driver 80,006 goroutine/RSS 846MB/CPU 0.539 核；echo/广播 100%、0 错误）、安全 100→10,000（server-only 20,010 goroutine/RSS 809MB 阶段峰/整轮 833MB/FD 10,008/CPU 整轮 0.456 核；driver 40,006 goroutine/RSS 526MB；echo/广播 100%、0 错误）；证据 `testdata/bench/independent-ramp-{performance,security}-2026-12-27-*`。
- **性能配置 50k 上限评估已完成（2026-12-27）**：`scripts/loadtest` 新增 `-source-ips`（单机 loopback 多源 IP 分散临时端口）与 `-max-goroutines`（ramp goroutine 阈值可配，默认 150000 不变）；独立进程实测 `example/config.performance.json` 100→50,000 累计爬坡全部通过（连接/认证 100%、echo/广播完整率 100%、0 错误；server-only RSS 峰值约 5.26GiB/goroutine 100,027/FD 50,008/整轮累计平均 CPU 0.559 核，driver-only RSS 约 2.11GiB/goroutine 200,006；40k→50k 爬坡 31.7s 变慢但 0 超时/错误；`StopNotifyDropped=21,251` 仅收尾阶段）。结果、容量分档与生产余量建议见 `docs/performance/performance_config_50k_upper_bound_2026-12-27.md`，证据 `testdata/bench/independent-ramp-performance-50k-2026-12-27-linux-amd64-go1.27.5-*`。
- **P1-1 验收补齐**：新增 `test/security_scale_ramp_test.go::TestSecurityScaleRamp`（默认 10→30→100 冒烟；`WS_SCALE_RAMP=1` 为 100→…→10000 完整档，16 worker 推荐爬坡、0 认证超时/0 错误、echo 与同步广播 100%、goleak 无泄漏），并实跑 10k 通过（10000/10000 认证、`auth_timeouts=0`、峰值 RSS≈1.19GiB/goroutine 50007、总耗时约 10.12s）；记录见 `docs/performance/security_scale_ramp_validation_2026-12-27.md`，`example/README.md` 已同步推荐参数。
- **P2-1 已完成 nightly 门禁部分**：`.github/workflows/nightly.yml` 新增固定小规模 loadtest smoke（performance load 8 clients/3s/2000、performance ramp 50,100,200、security TLS ramp 20,40），由 `.github/scripts/check_loadtest.py` 校验退出码、0 错误、完整率≥99.9%、广播队列满/失败 0、goroutine/RSS/alloc 上界，失败上传 `artifacts/loadtest/nightly-*.json`/`.rc`。
- **P2-2 本地评估与修复**：新增 `docs/design/post_v2_release_readiness_2026-12-27.md`；`connect.redactedError.Unwrap` 改为返回不可继续解包的脱敏代理（`Error/Format` 脱敏，`Is/As` 转发分类匹配）并补测试；评估确认 `Server.Task` 保持惰性单池、暂不接 `ShardedPool`，`LegacySelfCallDetection` 为 Deprecated 无行为字段、无需开/关 bench；确认 `testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 结构兼容 nightly 期望基准名但来源为 N100/旧 commit(+working tree)，正式签核需在 `ubuntu-latest` 真实重生成。
- **未闭环优化项实施（2026-12-27）**：
  - **P1-1 服务端升级准入**：`WSConfig` 新增 opt-in `MaxConcurrentUpgrades`（JSON `max_concurrent_upgrades`，默认 0 不限制，合法范围 0 或 1..4096；负数/超限校验失败，复用 `ConfigErrorCodeOnConnectLimit=1020`）；`server.go` 在握手预校验通过后、连接配额/OnHandshake 前非阻塞获取升级槽位，超限返回 503 + `Retry-After: 1`，所有成功/失败/Stop/panic 路径 `defer` 释放，未新增锁/未改变 lockgraph；新增 `upgrade_admission_test.go`，README 配置表/示例/0 语义已同步。
  - **P1-2 广播热路径优化**：`space.go` 广播循环加入基于已关闭成员状态的快速跳过路径（SendAll1000 约 81→48µs、SendAll10000 约 3.39→1.41ms、OwnedBytes 约 43→4.9µs/分配 -99%）；`space_async.go` 实现批次结果本地聚合、无认证任务 Wait 跳过 goroutineID 解析、partitionBatches 单 worker 零复制/多 worker 分片索引复用、栈上 wake 缓冲、finishClaimed/runDispatchJob 锁合并（RealEnqueue100 约 75.9→55.6µs，1000 成员批次约 22.3→19.3ms，allocs 约 -33/op）；`client.go`/`internal/clientstate/outbox_queue.go` 减少稳态原子写、冗余状态/认证读取、字段重排与队列热路径 defer（隔离 A/B：1000 批次约 -13%、5000 批次约 -8.5%、SingleCharge1000 约 -10.5%、SendAll1000 约 -3%，B/op 约 -4%）。P1-2 原始 10k/20k 尾延迟验收目标经优化后独立进程复测服务端广播 p99 约 108ms/233ms 仍未达到（原目标 20ms/100ms），默认同步广播扇出隔离/架构级改造或目标重定义仍待后续。
  - **P1-3 客户端每连接协程**：`connect/client.go` 在 `ctx.Done()==nil`（如 `context.Background()`）且正常上下文时不再启动无实际取消处理的常驻 `watchContext` goroutine，正常上下文（含可取消/超时/signal）每连接持久 goroutine 3→2（AfterFunc 替代 watchContext 常驻协程）；异常 panic context 仍保留原 watchContext 恢复路径；正常上下文均 2 个；新增 `connect/connection_goroutines_test.go` 精确goroutine 计数测试，connect 全量/race 通过。
- **专项 profile 补证与 P1-1 限速爬坡（2026-12-27 后续）**：新增 `internal/framepool/gc_profile_bench_test.go`、`stop_notify_profile_bench_test.go`、`connect/async_send_wait_profile_test.go`、`space_async_auth_profile_bench_test.go`、`space_async_batch_profile_bench_test.go`；归档 `testdata/bench/profiles/{framepool,stop_notify,connect_async_wait,auth_slot_saturation,broadcast_batch}.*` 与汇总 `testdata/bench/{framepool-gc,stop_notify-profile,connect_async_wait-profile,auth_slot_saturation-profile,broadcast_batch}-2026-12-27.txt`，并登记 `profiles/MANIFEST.txt` 2026-12-27 段。`scripts/loadtest` 新增 `-dial-rate`（默认 0 不限速，正整数 connections/s，首连接立即、后续按节拍且响应 ctx 取消；`server` 角色/负数校验错误），支持 TLS 大连接分批限速爬坡，补测试与 README。P1-2 批处理基准显示 batchSize=1/8/16/64 在 1000/5000 成员下无稳定吞吐/分配收益，默认维持 batchSize=1，原始尾延迟目标仍待架构级优化评审。

### 8.2 仍待办

> **2026-12-29/31 后续更新（追加，不覆盖下方 2026-12-27 时点清单）**：pool16 50k 容量已 PASS（Tier B wait 超阈值）；慢消费者完整矩阵 16/16 PASS；`ubuntu-latest` 正式 benchstat 基线已关闭（`bench-baseline.yml` run `52446986163`，Nightly run `52459486644` success）；`Map.Range` 代码级回滚演练完成；已有 [`release_signoff_v2.1.0.md`](../design/release_signoff_v2.1.0.md) 签核记录；本地 30m/1h 50k loopback soak 已 PASS（生产网络/独立 driver 未完成）；5–10% 大消息慢消费者已评估且模板收紧（瞬态 p99 边界仍披露）；`release.yml` 实跑 run `52514471246` 5/5 success。**仍待办/未闭环**：P1-2 旧 20ms/100ms 目标已于 2026-12-29 撤销并按 N100 4 核基线重设（Tier A 10k p99≤100ms/20k≤300ms、Tier C 同机上界，见 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §4）、Tier C 独立 driver 主机/真实网络/目标硬件复核、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审、生产外部部署与灰度；范围外四项按 2026-12-29 口径关闭、不计缺口。

- P1-2 新口径目标评审已完成（`p1_2_target_review_2026-12-27.md`）：已实施广播观测/opt-in 批处理、热路径优化与 B1/B2/B3，但原目标 10k/20k p99≤20ms/≤100ms 在独立进程 + server_bcast + `-stagger-echo=true` 口径下仍未通过（**历史目标，2026-12-29 已撤销**）；功能门禁（100% 完整率、0 错误、0 异常）通过；目标已改为 N100 基准的 Server fanout/写完成/端到端交付/容量四层口径；
- `ubuntu-latest` + `go.mod` Go 版本正式 benchstat 基线重新生成与 `-count=6`/`-alpha 0.05` 门禁确认（**已关闭：run `52446986163`，Nightly `52459486644` success**）；专项 profile 本地证据已补齐（2026-12-27，见 `profiles/MANIFEST.txt`），待评审确认/签核记录；
- 生产长期 shadow、mTLS/SNI 部署侧长稳观测、迁移说明/回滚演练复核（**Map.Range 代码级回滚演练已完成**）、正式评审与 release signoff（**已有 `release_signoff_v2.1.0.md`；历史缺 `release_signoff_v2.0.0.md` 记录已关闭**）；
- 50k 评估已完成（结果见 `performance_config_50k_upper_bound_2026-12-27.md`）；**本地 30m/1h 50k loopback soak 已完成 PASS**，独立 driver 主机/生产网络/目标硬件与长期长稳复核仍待外部；
- 范围外四项按 2026-12-29 `scope_boundaries.md` 口径关闭、不计缺口（历史“保持未实现”记录保留）。
