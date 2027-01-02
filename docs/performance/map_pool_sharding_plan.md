# Map / Pool 分片实施方案

> **2026-12-29 目标修订**：原 P1-2 10k≤20ms/20k≤100ms 目标判定不合理并撤销，改按 N100 4 核基线设置内部验收目标（[`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §4）；下方 2026-12-27 快照保留历史时点记录。

> **历史时点快照（2026-12-27，HEAD `c14d6bf` + 专项 profile/限速爬坡未提交改动；历史代码基线 `572fdbd`，B16–B23 已完成；以下“仍未实施/未闭环”为当时记录）**：Round 2 B16–B23 已全部实现并提交推送；lockgraph `-check` OK（当时 100 节点 / 56 边 / 157 未解析，历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析）、`releasecheck` OK。本文为 2026-12-22 方案时点记录（实施前基线 `ws.Map` 单 `RWMutex`、`internal/pkg/pool` 单池锁）；后续状态：opt-in `NewShardedMap`/`ShardCount` 与 `internal/pkg/pool.ShardedPool` 已实施，默认 `NewMap`/`pool.New` 仍单分片/单池；`Server.clients` `server_clients_shards` 已 opt-in 试点（默认 0/1 单分片）；`Map.Range` 默认路径 B22 起内部有界缓冲复用、公开 `MapBuffer` 仍 opt-in；B21b 已移除旧 Pool API（`Submit/SubmitContext/Run/Release/ReleaseTimeout/Tune`），当前仅 `SubmitGuarded/RunGuarded/ReleaseContext/ReleaseTimeoutContext/TuneContext/IsTaskContext`；`LegacySelfCallDetection` 仅为 Deprecated 兼容字段。2026-12-27 已完成独立进程 10k/20k/50k 复测（含性能配置 50k 上限评估通过）与专项 profile 本地补证；**仍未实施/未闭环**：P1-2 原始尾延迟目标与默认扇出隔离/架构级取舍评审、迁移/回滚复核与正式评审、生产长期 shadow、`ubuntu-latest` 正式 benchstat 基线、mTLS/SNI 部署侧长稳、正式 release signoff，详见 [`remaining_plans_status.md`](remaining_plans_status.md) 与 [`../design/remaining_batches_blockers.md`](../design/remaining_batches_blockers.md)。**2026-12-29/31 更新**：原 P1-2 20ms/100ms 目标已撤销并改按 N100 4 核基线；`ubuntu-latest` 正式基线已由 run `52446986163` 生成（Nightly `52459486644` success）；已有 `release_signoff_v2.1.0.md`；`Map.Range` 回滚演练与迁移复核完成；本地 30m/1h 50k loopback soak、pool16 50k 与 16 组慢消费者矩阵 PASS；5–10% 大消息慢消费者已评估且模板收紧；`release.yml` 实跑 run `52514471246` 5/5 success；**仍待外部**：独立 driver/真实网络/目标硬件、生产长期 shadow、部署侧 mTLS/SNI 长稳、正式独立评审。

- 日期：2026-12-22（经多子代理审查修订；2026-12-24 当前状态同步）
- 实施前基线（历史）：`ws.Map` 为单 `RWMutex` + 单 map；`internal/pkg/pool` 为单池锁、单套准入/重试等待队列。
- 目标：提供 **opt-in、可回滚、默认行为不变** 的 Map/Pool 分片能力，并补齐单元/并发一致性/基准测试
- 剩余后续项（本地 profile/基准、分片矩阵/GC 断言、扩展基准与 Server 内部试点/默认化）已解冻并纳入 [`../design/unfrozen_plans_replan.md`](../design/unfrozen_plans_replan.md) Phase 6（P6-1）；2026-12-23：本地 profile/基准、分片矩阵/GC 断言/扩展基准与 `Server.clients` `server_clients_shards` opt-in 试点已补（见 [`p6_profiling.md`](p6_profiling.md) 与 §10 `b22-final-*`/`profiles/MANIFEST.txt`），默认化仍未切换（B22 评审结论保持 opt-in）；状态汇总见 [`remaining_plans_status.md`](remaining_plans_status.md) §2/§4
- 约束：不改变现有默认 API/错误语义；默认 `NewMap`/`pool.New` 仍走原单锁路径；分片模式保持 Map 快照一致性、Pool 的关闭/cancel/panic/TaskGuard 语义
- 审查修订要点：补齐 `SnapshotTransform`、`maphash.MakeSeed`、分片归一化、`Len` 语义、`String` 输出一致性；Pool 显式冻结 `ShardedPool` API、容量/Tune/关闭/TaskGuard、`ShardedStats` 语义，去除未冻结的 keyed 路由半成品 API

## 1. 现状与冻结决策

### 1.1 Map 现状

- 实现位于 `internal/pkg/concurrentmap/map.go`，根包 `map.go` 保留 `ws.Map`/`MapEntry`/`NewMap` 适配。
- 单 `RWMutex` 保护单个 `map[K]V`；`SnapshotInto`/`RangeInto`/`Range`/`String` 统一经包级 `SnapshotTransform` 在锁内复制、锁外回调/格式化，保证一致时点快照与回调重入安全。
- 根包 `Space.snapshotMembersInto`、`space_async.go` 也直接使用 `SnapshotTransform`，分片实现必须覆盖该函数。

### 1.2 Pool 现状

- `internal/pkg/pool/pool.go` 用 `p.mu` 统一保护 `active/waiting/retryWaiting`、准入/重试双向链表、`closed` 与 `stateCh` 广播。
- 当前 `Pool` 公开方法（v2/B21b 后）：`SubmitGuarded/RunGuarded/ReleaseContext/ReleaseTimeoutContext/TuneContext/IsTaskContext/Stats/Running/Active/Waiting/RetryWaiting/Cap/IsClosed`（旧 `Submit/SubmitContext/Run/Release/ReleaseTimeout/Tune` 已移除）。
- 现有语义依赖全局 `active < capacity`、全局 FIFO、`Tune`/`Release` 统一状态广播；不拆现有 `Pool.mu`，分片以独立类型 opt-in 提供。

## 2. Map 分片设计（冻结）

### 2.1 公开 API 与归一化

- `NewMap[K,V]()` 保持单分片路径（`shards == nil`），默认内存/行为不变；`Map.Range` 默认路径自 B22 起通过所属 Map 的 `sync.Pool` 有界复用快照缓冲（公开 API/并发语义不变、可独立回滚），公开 `MapBuffer` 仍为 opt-in API。
- 新增公开 API（根包与 `internal/pkg/concurrentmap` 同名薄适配）：
  - `func NewShardedMap[K comparable, V any](shards int) *Map[K, V]`
  - `func (m *Map[K, V]) ShardCount() int`（nil 接收者 0；零值/`NewMap` 为 1；分片 Map 为实际分片数）
- 分片数归一化：`<= 1` → 1；`>= 64` → 64；其余向上取最近 2 的幂（3→4、33→64）。归一化为 1 时返回与 `NewMap` 等价的单分片表示（`shards == nil`）。
- 分片 Map 创建时必须调用 `maphash.MakeSeed()`，禁止使用零值 `maphash.Seed`；单分片/零值路径不参与分片哈希。

### 2.2 内部结构

```go
type Map[K comparable, V any] struct {
    mu   sync.RWMutex
    m    map[K]V
    shards []*mapShard[K, V] // nil 表示单分片兼容路径
    seed maphash.Seed        // 仅分片路径使用（MakeSeed）
    count atomic.Int64       // 仅分片路径计数
}

type mapShard[K comparable, V any] struct {
    mu sync.RWMutex
    m  map[K]V
}
```

- 零值 `Map`/nil 接收者保持现有 nil-safe/零值可用语义；分片模式只由 `NewShardedMap` 创建。
- 分片选择：`maphash.Comparable(seed, key) & uint64(len(shards)-1)`（分片数已归一化为 2 的幂）；同 key 所有操作落在同一分片。
- 不复制含锁的 `Map` 值（与现有 RWMutex 语义一致）。

### 2.3 单键与快照语义

- 单键操作（`Insert/Set/GetOrInsert/Get/Del/CompareAndDelete`）只锁目标分片；`GetOrInsert` 在单次写锁内查+插；`CompareAndDelete` 在目标分片锁内用现有 `sameMapValue` 语义比较删除，不拆分 get/del。
- `Set` 覆盖不增计数；仅在真实插入/真实删除时在分片锁内更新 `count`（重复 Insert、GetOrInsert 命中、失败 CompareAndDelete 不变更）。
- `Len`：分片路径返回 `int(count.Load())`，是计数维护的并发观测值，**不保证**与随后 `Get`/`Snapshot` 同一时点一致；单分片路径保持 `RLock + len(m.m)`。
- `SnapshotTransform`（含由此派生的 `SnapshotInto/RangeInto/Range/String`）：
  - nil Map：清理 `dst` 可见旧元素后返回 `dst[:0]`；
  - 分片路径：按索引升序获取全部分片 `RLock`（panic 时经 defer 逆序释放），在全部持锁期间汇总长度、清理/复用 `dst`、执行 `convert` 复制；不允许逐分片解锁后拼接；
  - `convert` 仍须遵守包内约定：不得重入 Map 或获取其他锁；
  - `Range/RangeInto` 回调严格在释放全部读锁之后执行，允许回调内 `Set/Del/CompareAndDelete/嵌套快照`；
  - `String` 在全部读锁内合并到单个 `map[K]V`，解锁后 `fmt.Sprint`，保证与旧输出格式/排序一致：nil Map 返回 `"{}"`，非 nil 空 Map 与单分片一致返回 `"map[]"`。
- 分片不改变任何现有返回值/错误/动态类型比较语义（含 nil 指针、不可比较 slice/map/func、嵌套 any 等）。

### 2.4 使用与默认策略

- 本批仅实现 `internal/pkg/concurrentmap` 分片能力、根包 `NewShardedMap`/`ShardCount` 与单元/基准测试；**不更改** `Server.clients`/`Space.clients`/`Client.spaces` 等内部字段的默认创建方式（后续已按配置提供 `server_clients_shards` opt-in 试点，默认 0/1 单分片）。
- Phase 2（后续）只有在排除外层 `ServerMutex`/`SpaceMutex`/`Client.RWMutex` 竞争后，profile 仍证明目标 Map 锁是瓶颈，才考虑通过内部构造选项试点；若需公开 `WSConfig` 字段，须同步配置默认值/校验/错误码/README/`round8_contract_test.go`，且默认仍为单分片。（2026-12-23：`server_clients_shards` opt-in 试点已接入，B19a/B22 基准见 `p6_profiling.md`；默认仍单分片，未实现 `index`/分片默认化。）

### 2.5 测试与基准

- 功能：nil/零值、`NewMap` 与 `NewShardedMap(1)` 等价、归一化边界（负数/0/1/2/3/33/63/64/65/大值）、`ShardCount`、string/int/struct/pointer/any 键路由、全部单键方法与返回值语义在 shards=1/2/8/16/64 下与单分片一致；分片矩阵与分片快照 GC 回收断言已补（`sharded_matrix_test.go`、`sharded_test.go`）。
- 快照：`SnapshotTransform` 直接覆盖 nil/清理旧引用/容量复用/扩容/convert 锁内调用；分片全量快照一致性、回调内 `Set/Del/嵌套快照`、nil fn；`String` 不同插入顺序输出一致，nil Map 为 `"{}"`、非 nil 空 Map 为 `"map[]"`。
- 并发：`-race -count=3 -shuffle=on`，同 key 并发 `Insert/GetOrInsert/CompareAndDelete` 无重复/丢失，跨分片写+全量快照、`Len` 静默一致（覆盖/失败删除不漂移）、旧引用 GC 回收。
- 基准：已添加 `BenchmarkShardedMapGet/Set/SnapshotInto` 与 `BenchmarkShardedMapRangeCompare`/`ShardedMapMixedReadWrite` 等（`sharded_bench_extra_test.go`、`map_bench_test.go`）；B19a/B22 本地固定环境结果见 `p6_profiling.md` §8/§10（均为本地短采样，不替代 `ubuntu-latest` benchstat）；不修改 CI 固定 benchmark smoke 基线（`BenchmarkMapRangeInto1000` 等默认路径受 B22 `Map.Range` 内部缓冲复用优化影响，见 `p6_profiling.md` §9）。
- 覆盖率：`internal/pkg/concurrentmap`、根包 `map.go` 适配保持 100% statements（CD 逐包门禁）。

## 3. Pool 分片设计（冻结）

### 3.1 不做与边界

- 不拆现有 `Pool.mu`：`active < capacity`、全局 FIFO、`Tune`/`Release` 广播、取消/关闭一致性保持原样。
- 不接入 `Server` 默认任务池（`GetTask()`/`SubmitTask`/`RunTask`/`SetTaskChecked`）；B21b 已移除运行期静默换池入口 `SetTask`；`ShardedPool` 仅作为 `internal/pkg/pool` 的 opt-in 独立能力。
- 不提供 keyed 路由（`SubmitTo/TuneShard` 等）；本批 MVP 只有 round-robin，避免未冻结的半成品 API。
- `Options` 原样作用于每个 shard：`Size` 为**每分片容量**（`0` 每分片默认 `4*GOMAXPROCS`，`-1` 每分片无界），其它选项同样按分片生效；总容量约为 `shards * perShardCap`（无界时按聚合规则展示）。

### 3.2 API（与现有 Pool 对齐）

```go
var ErrInvalidShards = errors.New("pool: shards must be a power of two in [1, 64]")

type ShardedStats struct {
    Shards         int    `json:"shards"`
    Cap            int    `json:"cap"`
    Active         int    `json:"active"`
    Waiting        int    `json:"waiting"`
    RetryWaiting   int    `json:"retry_waiting"`
    Running        int    `json:"running"`
    OverloadRetry  uint64 `json:"overload_retry"`
    OverloadReject uint64 `json:"overload_reject"`
    Release        uint64 `json:"release"`
    Closed         bool   `json:"closed"`
}

func NewShardedPool(opts Options, shards int) (*ShardedPool, error)
func (p *ShardedPool) ShardCount() int
func (p *ShardedPool) SubmitGuarded(ctx context.Context, task func(context.Context)) error
func (p *ShardedPool) RunGuarded(ctx context.Context, task func(context.Context) error) error
func (p *ShardedPool) ReleaseContext(ctx context.Context) error
func (p *ShardedPool) ReleaseTimeoutContext(ctx context.Context, timeout time.Duration) error
func (p *ShardedPool) TuneContext(ctx context.Context, size int) error
func (p *ShardedPool) IsTaskContext(ctx context.Context) bool
func (p *ShardedPool) Stats() ShardedStats
```

- B21b 同步移除了 `ShardedPool` 的旧 `Submit/SubmitContext/Run/Release/ReleaseTimeout/Tune`（V2-12）；当前仅保留 guarded/checked 与查询/Stats API；`LegacySelfCallDetection` 仅为 Deprecated 兼容字段（默认 false，无行为影响）。`ShardedStats` 聚合扩展指标与锁采样字段（默认 `ExtendedMetrics/LockSampleEnabled=false` 时为 0）。

- 构造：`shards` 必须为 `[1,64]` 内 2 的幂，否则返回 `ErrInvalidShards`；`shards==1` 为单 shard 包装（仍为 `*ShardedPool`，`ShardCount()==1`）；`NewShardedPool` 逐 shard 调用现有构造逻辑，中途失败时释放已创建分片的底层 ants pool；内部保留可注入 deps 的构造 helper 供失败清理测试。
- 路由：round-robin `(next.Add(1)-1) & mask`；nil task 在任何路由失败前返回 `ErrNilTask` 且不消耗序号；`SubmitGuarded/RunGuarded` 直接委托目标 shard，返回/错误语义与单 Pool 一致；不跨 shard 重试/迁移，目标 shard 满时返回该 shard 的过载错误。
- 关闭：
  - `ReleaseContext/ReleaseTimeoutContext` 先递增 ShardedPool release 计数，再**依次关闭所有 shard 准入（不等待）**，然后统一等待所有 shard `active==0`，最后释放各 shard 底层 ants pool；禁止逐个 shard 完成释放后才关闭下一个。
  - `ReleaseContext` 等待所有 shard，任一返回等待错误则返回该错误（如 `ctx.Err()`），池保持关闭可重试；`ReleaseTimeoutContext` 在 `timeout>0` 时父 ctx 取消优先返回 `ctx.Err()`、仅自身 timeout 到期返回 `ants.ErrTimeout`；`timeout<=0` 不等待，按是否存在活跃任务返回 `ants.ErrTimeout`（不检查父 ctx，与单 Pool 一致）。
  - 旧 `Release/ReleaseTimeout` 已随 V2-12 移除，无返回值释放/独立超时入口不再提供。
- TaskGuard：`IsTaskContext(ctx)` 对 nil 接收者/nil ctx 返回 false，否则任一 shard `IsTaskContext` 为 true 即 true；`ReleaseContext/ReleaseTimeoutContext/TuneContext` 在改动状态前检查，命中返回 `ErrReleaseFromTask`/`ErrTuneFromTask` 且不关闭/不调优；`SubmitGuarded/RunGuarded` 均按任务令牌提供任务内自调用检测（旧 `Release/Tune` 已移除，`LegacySelfCallDetection` 为 Deprecated 兼容字段）。
- `TuneContext(size)` 对每个 shard 调用 Tune（size 为每分片容量，沿用 Pool 对 `<=0`/PreAlloc/无界/已关闭/容量不变的忽略规则）。
- `Stats()` 为各 shard `Stats()` 的聚合快照（非跨 shard 原子一致）：`Shards=len(shards)`；`Cap` 若任一分片无界（<0）则为 `-1`，否则为各分片 `Cap` 之和；`Active/Waiting/RetryWaiting/Running/OverloadRetry/OverloadReject` 求和；`Release` 为 ShardedPool 关闭类调用累计；`Closed` 为所有 shard 均已关闭。
- `ShardedPool` 提供上述核心提交/执行/关闭/Tune/TaskGuard/Stats 方法，暂不提供便捷读数 getter（Running/Active/Waiting/RetryWaiting/Cap/IsClosed 可通过 `Stats()` 聚合获取）；不修改既有 `pool.Stats` 冻结字段/JSON。

### 3.3 测试与基准

- 构造/校验：`ErrInvalidShards`（0/负/3/65/超限）、shards=1/2/4/8/64、每 shard 容量与 `ShardedStats.Cap`（含 Size=-1 聚合 `-1`）、构造中途失败清理已建 shard。
- 方法：全部 `SubmitGuarded/RunGuarded` 的 nil task、ctx 取消、路由覆盖全部分片、目标 shard 满时过载（其他 shard 空闲也不迁移）；旧 API 已移除的迁移契约测试同步保留。
- 关闭：并发 SubmitGuarded 与 ReleaseContext（全部拒绝且不遗漏等待）、先关全部分片再等待（一个 shard 阻塞任务不阻止其他分片拒绝新提交）、`ReleaseTimeoutContext(0/-/正)` 超时/成功与重试、`ReleaseContext/ReleaseTimeoutContext` 的 ctx 取消与 `ErrReleaseFromTask`、重复释放幂等。
- TaskGuard：跨 shard `SubmitGuarded/RunGuarded` 任务内 `IsTaskContext` 为 true、任务结束/panic/取消后 false、其他 Pool/ShardedPool 令牌 false、任务内 `TuneContext/ReleaseContext` 拒绝且不改变状态。
- Tune/Stats：各 shard 均分调整、`TuneContext` 自调用拒绝、跨 shard 聚合字段与 `Closed`/Release 计数；`Options.ExtendedMetrics`/`LockSampleEnabled` 聚合字段测试。
- 泄漏/覆盖：goleak 无新增泄漏、`-race -count=3 -shuffle=on`、`internal/pkg/pool` 保持 100% statements。
- 基准：现有 `Pool` 基准不回归；已添加 `BenchmarkShardedPoolSubmit`（shards=1/2/8/64，均衡提交吞吐/allocs）、`BenchmarkShardedPoolSubmitDistribution`/`BenchmarkShardedPoolSubmitParallel`/`SubmitParallelSkewed`/`Stats`/`ReleaseCompleted` 与 `BenchmarkPoolLockSample`（见 `p6_profiling.md` §6/§8/§10）；不默认替换 `Server` 任务池。

## 4. 分阶段路线与门禁

### Phase 0：基线/profile（不改变代码行为，后续启用前置）

- 采集 `Server.clients`/`Space.clients`/`Client.spaces` 的 pprof mutex/block profile 与 `pool` 准入基准；判定必须排除外层 `ServerMutex`/`SpaceMutex`/`Client.RWMutex` 后目标锁仍是可量化瓶颈，并给出可复现命令与量化阈值。（2026-12-23/24：本地 N100 profile/短采样与 B19a/B22 `-count=5` 记录已归档 `testdata/bench/b22-final-*`、`profiles/MANIFEST.txt`；固定 `ubuntu-latest` benchstat 仍属发布流程项。）
- 在 profile 数据证明前，不更改任何内部默认使用（不启用 `Server.clients` 分片，不接入 `ShardedPool`）。（`Server.clients` 分片仅以 `server_clients_shards` opt-in；`ShardedPool` 未接入 Server。）

### Phase 1：Map opt-in 实现（本批实施）

- `internal/pkg/concurrentmap` 增加分片结构/`NewShardedMap`/`ShardCount`/全分片快照/原子计数，`SnapshotTransform` 同步支持；默认 `NewMap` 单分片。
- 根包 `map.go` 增加 `NewShardedMap` 薄适配；补单元/并发/基准测试；README/API 文档同步“未分片”描述更新。

### Phase 2：Map 内部试点（已 opt-in 接入，默认保持单分片）

- 已按内部构造选项/试点对比接入 `server_clients_shards`（默认 0/1 单分片）；默认保持单分片，未引入默认行为变化；基准/证据见 `p6_profiling.md` §6/§8/§10。

### Phase 3：Pool opt-in `ShardedPool`（本批实施）

- `internal/pkg/pool` 增加独立 `ShardedPool` 与测试/基准；不改现有 `Pool` 与 `Server.Task` 默认行为。

### Phase 4（可选）：默认化评估

- 需 Phase 0–3 数据、长期稳定性、race/故障注入/覆盖率门禁全部满足，并单独评审全局 FIFO/容量契约变更；Map 默认分片仍不推荐，Pool 默认分片需大版本兼容评审。

## 5. 风险与回滚

> **2027-01-01 工作树默认化同步**：当前 `ws.NewMap` 默认 16 分片、`server_clients_shards` 默认 16（JSON 显式 0/显式 1 或 `NewShardedMap(0/1)`/零值 Map 回退单分片）；Pool 分片仍 opt-in，默认单池。以下小节为 2026-12-22 历史设计记录，其中“默认单分片”为当时口径。

| 风险 | 缓解 |
|---|---|
| 快照分片不一致/死锁 | 固定升序全部分片 RLock；锁内复制/convert、锁外回调；panic defer 逆序解锁；禁止逐分片回调 |
| 哈希分布/种子 | `maphash.MakeSeed()` + 2 的幂 shards；小 Map 默认单分片；归一化边界测试 |
| `Len` 与快照时点差异 | 文档明确原子计数观测语义；真实插入/删除才变更计数；测试静默一致性 |
| `String` 输出漂移 | 全锁内合并单 map，锁外 `fmt.Sprint`；不同插入顺序输出一致测试 |
| Pool 全局 FIFO/公平性改变 | 不拆 `Pool.mu`；`ShardedPool` 明确跨 shard 无 FIFO；默认不接入 |
| 关闭/cancel/TaskGuard 跨 shard | 先全 shard 关闭准入再等待；逐 shard 复用语义；Release 聚合/重试测试；IsTaskContext 遍历所有 shard |
| 构造失败泄漏 | 中途失败释放已建 shard；测试注入 deps 覆盖 |
| 公共 API 兼容 | 新构造函数/新类型 opt-in；现有 `NewMap`/`pool.New`/Server 任务池默认不变；B21b 移除旧 Pool API 后仅保留 guarded/checked API；`ShardedPool` 不导出到根包 |

## 6. 验收指标

- Map：shards=1 行为与现有 Map 等价且基准不回归；分片路径 race/快照/GC/原子性测试通过；`String`/`SnapshotTransform` 覆盖；`internal/pkg/concurrentmap` 与根包适配 100% 覆盖。
- Pool：现有 `Pool` 语义/基准不回归；`ShardedPool` 覆盖全部冻结方法与关闭/取消/TaskGuard/Stats 测试；`internal/pkg/pool` 100% 覆盖；明确跨 shard 无 FIFO，不替换 `Server.Task`。
- 每次提交运行：`go test ./...`、`-race -shuffle`、`ws_faultinject`、`go vet`、`gofmt`、`git diff --check` 与逐包覆盖率检查。

## 7. PR 拆分

1. `docs`：本方案修订与 7b/状态表同步（当前已完成）。
2. `internal/pkg/concurrentmap` 分片 Map + `SnapshotTransform` 支持 + 单元/并发/基准测试。
3. 根包 `ws.NewShardedMap`/`ShardCount` 适配 + 外部测试 + README 更新。
4. `internal/pkg/pool` `ShardedPool` + 测试/基准（不接入 Server）。
5. （已 opt-in 试点）`Server.clients` 内部 `server_clients_shards` 试点已完成，默认仍单分片；默认化评估按 B22 证据结论保持 opt-in（未切换），证据见 `p6_profiling.md` 与 `../design/defaultization_evidence.md`。
