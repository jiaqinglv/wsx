# 广播/写池批处理收益验证（2026-12-29）

> 状态：**验证完成（仅测试/基准与本地证据，不改生产默认值/配置/CI/go.mod）**。结论：`SetSpaceBroadcastBatchSize` 默认保持 `1`（opt-in 批处理不建议默认开启）；writer 池 `writer_pool_batch_size` 默认保持 `32`、`writer_pool_enabled` 保持默认 `false`。本文件对应 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §6 未关闭项“批处理收益验证（常规 10k/20k 负载下 `CoalescedWakes`/`BatchRequeues` 为 0；P3 50k/soak 有少量 coalesced/requeue 观测）”。

## 1. 口径确认：两套独立批处理机制

阅读 `space_async.go`、`writer_pool.go`、`config.go`、`internal/broadcast/broadcast.go` 及相关文档后，确认“批处理”有两套互不等价的机制，不能混用指标：

| 机制 | API/配置 | 默认 | 作用点 | 可观测字段 | 触发的真实条件 |
|---|---|---|---|---|---|
| 异步广播 worker 批处理 | `Server.SetSpaceBroadcastBatchSize(size)`（`space_async.go:719`） | `1`（`internal/broadcast.DefaultBatchSize`，上限 64） | 异步广播 worker 一次加锁从**单个分片队列**取出最多 `batchSize` 个 `broadcastJob`，仍按 FIFO 逐个 `runJob` | `SpaceBroadcastWorkerDrains`（`WorkerDrains`）、`SpaceBroadcastWorkerDrainedJobs`（`DrainedJobs`）、`SpaceBroadcastBatchSize`；`SpaceBroadcastBatches` 是 `runBatch` 分片批次数，不是出队批次数 | 分片队列存在积压（一次出队时队列长度 > 1） |
| writer 池 per-client 批处理 | `WSConfig.WriterPoolBatchSize` / JSON `writer_pool_batch_size`（`writer_pool.go:33,1040`） | 归一化为 `32`（`writer_pool_batch_size=0` → 32，范围 1..1024） | 池 worker 取得单个 client 单写所有权后，一次最多消费 `batchSize` 条（或 100ms 软时间片），未清空则 CAS 回 idle 并重新排队尾 | `WriterPoolWakes`（worker 取得 token 次数）、`WriterPoolCoalescedWakes`（client 已 scheduled/running 时入队合并、不重复提交 token 的次数）、`WriterPoolBatchRequeues`（达到批次上限/软时间片后重新排队次数）、`WriterPoolWrites`、写/等待直方图 | 合并唤醒（CoalescedWakes）由“入队时该 client 是否已被调度/正在写”决定，与 batchSize 无直接关系；重排队（BatchRequeues）需要单 client 队列深度 > batchSize（或单任务超软时间片） |

因此，`SetSpaceBroadcastBatchSize` **不是** writer 池的 `writer_pool_batch_size`：前者改变广播 worker 的队列出队批量，后者改变池 worker 对单个 client 的连续写条数。任务要求的 `batchSize=1 vs 8/16/64` 对两套机制分别测试（writer 池额外补测其默认值 `32`）。

## 2. 环境、提交与复现命令

- 仓库：`/data/code/git/ws`，基线 commit **`e8708883e469f54b5a457904cf9e3b4271c32404`**（main）。
- 环境：Linux 6.6.165-1-MANJARO x86_64，Intel N100（4 核）/ 15GiB / 本机；Go `go1.27.5-X:nodwarf5 linux/amd64`。
- 新增基准文件（仅 `_test.go`，不修改生产代码）：`broadcast_batch_validation_bench_test.go`（sha256 `c1e85feb0a4cd5f800ec2bcd6eda4a984bcf5724df6982d96d84e640870bcb3c`）。
- 基准场景（均每次迭代校验任务 `Enqueued==members` / 客户端排空条数 / `WriterPoolWrites` 精确条数）：
  1. `BenchmarkSpaceBroadcastBatchValidationHotSpot`：异步广播、单一热点 Space、64 成员、小 payload `"broadcast-batch-validation"`（26B）、突发任务积压；两组：
     - `workers1_members64_burst256`：1 worker + 256 任务突发，最大化分片队列积压（`SetSpaceBroadcastBatchSize` 有效批大小上限场景）；
     - `workers8_members64_burst512`：8 worker（接近 `config.performance.json` 的 `space_broadcast_workers=8`）+ 512 任务突发，每分片约 64 任务。
     - 通过 `task.done` 计算提交到任务完成的延迟（`task-p50/p99-ns`，即异步广播 fanout/enqueue 完成口径，不含 socket 写）；`jobs/drain = DrainedJobs/WorkerDrains` 验证批处理实际触发；`drains/task` 为每任务触发的队列出队次数（含协调器 dispatch job 与分片 batch job）。
  2. `BenchmarkWriterPoolBatchValidationHotSpot`：writer 池 `workers=4`、显式禁用溢出（`WriterPoolOverflowWorkers=-1`）、16 个热点 client × 每 client 128 条 64B 小消息（共 2048 msg/op），测试桩 `benchWriteSinkConn` 模拟 gorilla 写入；两组：
     - `fast_gated`：测试桩 gate 在全部 2048 条入队完成后统一放行写，确定性地制造每 client 深队列（隔离调度/批处理控制面开销，**近似零写耗时上界**）；
     - `delay10us`：无 gate、每次数据写 `time.Sleep(10µs)`，生产者并发入队、worker 持续写出（模拟 P3 观测的单次写 11–30µs 量级；注意本机 Go timer 粒度使实际单次 sleep 约 117µs，故只作“写耗时主导”对照，不作精确写成本模型）。
- 运行命令（单机串行，期间未运行其他基准/压测）：

```bash
cd /data/code/git/ws

# 原始证据（3 次重复，-count=3；证据归档见 §3）
go test -run '^$' \
  -bench 'Benchmark(SpaceBroadcastBatchValidationHotSpot|WriterPoolBatchValidationHotSpot)$' \
  -benchmem -benchtime=1s -count=3 . \
  > testdata/bench/broadcast-batch-2026-12-29-linux-amd64-go1.27.5-n100.txt 2>&1

# root 包测试与 100% 覆盖率契约
go test -count=1 -timeout=5m -coverprofile=/tmp/root_cover.out .
go tool cover -func=/tmp/root_cover.out | tail -1

# 基准代码 race 冒烟（仅跑 1 次，不改变证据）
go test -race -run '^$' \
  -bench 'BenchmarkWriterPoolBatchValidationHotSpot/fast_gated/batch_16$|BenchmarkSpaceBroadcastBatchValidationHotSpot/workers1_members64_burst256/batch_16$' \
  -benchtime=1x -count=1 .
```

## 3. 原始结果与证据

证据文件：`testdata/bench/broadcast-batch-2026-12-29-linux-amd64-go1.27.5-n100.txt`（60 行，`goos linux / goarch amd64 / cpu Intel(R) N100`，3 次重复原始行）。sha256：**`1a10ea1007b45d37aceb52530db35cab4dbc1396deb33ebf6408ba2f4cf135a3`**。

下表为 3 次重复的均值（括号内为 min–max）；原始每次值见证据文件。

### 3.1 异步广播 worker 批处理（`SetSpaceBroadcastBatchSize`）

`workers1_members64_burst256`（1 worker，64 成员，256 任务突发，每次迭代 16,384 条消息）：

| batchSize | tasks/s | msgs/s | task p50 (ms) | task p99 (ms) | jobs/drain | drains/task | B/op | allocs/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1（默认） | 26.10k (24.50–27.15k) | 1.67M | 4.580 | 13.15 (9.59–20.23) | 1.000 | 2.996 | 5.105MiB | 2840 |
| 8 | 26.43k (25.24–27.15k) | 1.69M | 4.553 | 11.05 (9.15–14.74) | 1.424 | 2.104 | 5.107MiB | 2841 |
| 16 | 21.30k (20.72–21.99k) | 1.36M | 5.693 | 18.07 (17.11–18.63) | 1.466 | 2.044 | 5.105MiB | 2840 |
| 64 | 21.85k (21.18–22.51k) | 1.40M | 5.605 | 17.24 (16.37–18.07) | 1.500 | 1.998 | 5.106MiB | 2841 |

`workers8_members64_burst512`（8 worker，64 成员，512 任务突发，每次迭代 32,768 条消息）：

| batchSize | tasks/s | msgs/s | task p50 (ms) | task p99 (ms) | jobs/drain | drains/task | B/op | allocs/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1（默认） | 16.88k (16.77–16.96k) | 1.08M | 14.30 | 31.30 (30.29–32.16) | 1.000 | 9.994 | 10.24MiB | 5229 |
| 8 | 18.28k (16.29–19.34k) | 1.17M | 12.99 | 26.29 (23.45–29.67) | 1.088 | 9.182 | 10.24MiB | 5231 |
| 16 | 19.04k (18.62–19.27k) | 1.22M | 12.35 | 26.28 (23.67–31.23) | 1.090 | 9.168 | 10.25MiB | 5235 |
| 64 | 17.24k (17.11–17.41k) | 1.10M | 13.94 | 32.04 (30.24–35.05) | 1.098 | 9.101 | 10.24MiB | 5226 |

观察：
- 批处理**确实触发**：`jobs/drain` 从 1.000 升至 1.424–1.500（workers1）/1.088–1.098（workers8），`drains/task` 从 2.996→~2.0（workers1）、9.994→~9.1（workers8）。但每次出队有效合并任务数只有约 1.4–1.5（workers1）/1.09（workers8），因为单任务本身还会被拆成 dispatch job + 各分片 batch job，后续 job 在 worker 消费前被新产生的 job 插队，队列并非纯同类型任务。
- **workers1 无收益且批 16/64 退化**：相对默认 1，batch 8 吞吐 +1%（噪声范围），batch 16/64 吞吐 -18%/-16%，p50 延迟 +24%/+22%；分配字节/次数完全不变。小空间单空间热点下 fanout 主导，批处理减少的出队锁/唤醒开销不足以抵消批量弹出导致的任务完成顺序/HOL 与额外切片搬运成本。
- **workers8 仅 batch 8/16 出现有限改善**：batch 16 相对默认 1 吞吐 +12.8%（19.04k vs 16.88k）、p50 -13.6%、p99 -16%，但 batch 8 重复波动较大（16.29–19.34k），batch 64 回落到 17.24k（+2%、p99 32.04ms 与默认相当），**无单调剂量响应**；分配仍完全不变。该收益仅出现在“单热点 + 每分片约 64 任务积压 + 64 成员 + 26B 小消息”的窄场景，本轮 3 次同机样本不足以支撑默认开启。
- 与既有 `testdata/bench/broadcast_batch-2026-12-27.txt`（members 1000/5000，batch 1/8/16/64，~19ms / 148–200ms 每 32 任务突发，allocs 1330/5347 不变、无稳定收益）一致：批处理不减少每收件人入队/构帧/预算成本；本轮把成员缩到 64、突发放大到 256/512 证实机制已触发，但收益仍不稳定且单 worker 会退化。

### 3.2 writer 池 per-client 批处理（`writer_pool_batch_size`）

16 热点 client × 128 条 64B 消息（2048 msg/op），workers=4，无溢出 worker。`coalesced/msg` 在两组模式、所有 batchSize 下均为 **0.9922**（每 client 首次入队后其余 127 条都合并到已有调度/running token），说明 `CoalescedWakes` 是“调度去重”而非 batchSize 的产物；batchSize 真正影响 `wakes/msg`、`requeues/msg` 与每 client 连续写占用时长。

`fast_gated`（gate 保证全部入队后放行写；近似零写耗时，控制面开销上界）：

| batchSize | msgs/s | wakes/msg | coalesced/msg | requeues/msg | enqueue-ns/msg | wait-ns/msg | poolwait p99 | write p99 | B/op | allocs/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1.117M (0.982–1.191M) | 1.000 | 0.9922 | 0.9922 | 272 | 629 | 32.8µs | ~1.24µs | 681.8KiB | 4197 |
| 8 | 1.497M (1.491–1.504M) | 0.1250 | 0.9922 | 0.1172 | 299 | 367 | 589.8µs | ~1.41µs | 681.8KiB | 4197 |
| 16 | 1.582M (1.507–1.646M) | 0.0625 | 0.9922 | 0.0547 | 294 | 338 | 720.9µs | ~1.41µs | 681.8KiB | 4197 |
| 32（默认） | 1.568M (1.499–1.692M) | 0.03125 | 0.9922 | 0.0234 | 308 | 331 | 808.3µs | ~1.41µs | 681.8KiB | 4197 |
| 64 | 1.425M (1.346–1.547M) | 0.01562 | 0.9922 | 0.0078 | 325 | 378 | 1.529ms | ~1.41µs | 681.8KiB | 4197 |

`delay10us`（测试桩每次写 sleep 10µs，实际约 117µs/写，写耗时主导）：

| batchSize | msgs/s | wakes/msg | coalesced/msg | requeues/msg | enqueue-ns/msg | wait-ns/msg | poolwait p99 | B/op | allocs/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 34.0k (33.7–34.4k) | 1.000 | 0.9922 | 0.9922 | 702 | 28.7µs | 2.88ms | 682.1KiB | 4195 |
| 8 | 28.7k (26.3–31.3k) | 0.1250 | 0.9922 | 0.1172 | 671 | 34.3µs | 10.8ms | 682.1KiB | 4195 |
| 16 | 25.6k (22.7–27.4k) | 0.0625 | 0.9922 | 0.0547 | 724 | 38.7µs | 20.3ms | 681.6KiB | 4194 |
| 32（默认） | 22.4k (21.5–23.7k) | 0.03125 | 0.9922 | 0.0234 | 787 | 44.0µs | 38.5ms | 681.4KiB | 4194 |
| 64 | 25.8k (23.4–27.5k) | 0.01562 | 0.9922 | 0.0078 | 780 | 38.1µs | 48.7ms | 681.6KiB | 4195 |

观察：
- **控制面批处理收益真实存在但仅限零/极低写耗时**：`fast_gated` 下 batch 8–32 让 `wakes/msg` 降 8–32 倍（1→0.125/0.0625/0.03125）、`requeues/msg` 降 8–42 倍（0.9922→0.1172/0.0547/0.0234 @batch 8/16/32）、吞吐提升约 +34% / +42% / +40%（batch 8/16/32 vs 1），但 **allocs/op 完全不变（4197，约 2.05 allocs/msg）**，不会减少消息/帧分配。batch 64 因每 client 连续占用 worker 过久、轮转尾部变差，吞吐回落到 1.425M（低于 batch 16/32）。
- **批量增大显著拉长其他 client 的排队等待尾部**：`fast_gated` 下 `poolwait p99` 从 batch1 的 32.8µs 升到 batch32 的 808µs（25 倍）、batch64 的 1.529ms（47 倍）；`delay10us` 下从 2.88ms 升到 batch32 的 38.5ms、batch64 的 48.7ms。这是 per-client 单写所有权下一次连续消费多条、热点 client 占用 worker 的直接代价。
- **写耗时主导时没有吞吐收益**：`delay10us` 下 batch 8–64 吞吐反而比 batch1 低 16–34%，wait-ns/msg 从 28.7µs 升到 38–44µs，poolwait p99 升至 10.8–48.7ms。该模式受测试桩 `time.Sleep(10µs)` 约 117µs 的实际 timer 粒度影响、不是精确 socket 写模型，但足以说明：batchSize 减少的 token/锁开销相比写本身很小，且会放大公平性尾部；不能把 `fast_gated` 的 +40% 外推到真实写路径。

### 3.3 与 P3/soak 已有 `CoalescedWakes`/`BatchRequeues` 观测的关系

- **P2 10k/20k 常规负载**：每客户端消息间隔远大于池调度粒度，client 在消息间回到 idle，故 `CoalescedWakes=0`、`BatchRequeues=0`（[`writer_pool_target_redefinition_proposal_2026-12-27.md`](writer_pool_target_redefinition_proposal_2026-12-27.md) §1.2）。
- **P3 50k pool4**：`WriterPoolWrites=3,246,071`、`WriterPoolWakes=3,188,392`、`CoalescedWakes=107,693`（约 3.4% 的 wakes）、`BatchRequeues=0`（[`writer_pool_p3_50k_2026-12-27.md`](writer_pool_p3_50k_2026-12-27.md) §3.3）。50k 连接同时广播造成入队时 client 已被调度/正在写的比例上升，因此**调度合并触发**；但每 client 1 条广播/s、单 client 队列很少超过默认 batchSize=32，所以**批次上限重排队几乎不触发**。
- **soak r3 50k（10m）**：`WriterPoolWrites=47,395,494`、`WriterPoolWakes=45,202,143`、`CoalescedWakes=2,243,757`（约 5.0% wakes）、`BatchRequeues=3`（约 6×10^-8/写，[`writer_pool_soak_50k_r3_2026-12-27.md`](writer_pool_soak_50k_r3_2026-12-27.md) §3）。同样证实合并唤醒生效、队列超批次上限的 requeue 极少。
- **本轮补充的缺口场景**（少量热点 client × 单 client 深队列小消息）：`CoalescedWakes` 约 0.9922/msg（调度去重大规模触发，与 batchSize 无关）；`BatchRequeues` 从 batch1 的 0.9922/msg 降到默认 batch32 的 0.0234/msg、batch64 的 0.0078/msg，`WriterPoolWakes` 从 1/msg 降到 0.03125/msg（batch32）。因此 P3/soak 的观测并不矛盾：它们是“高总连接、低单 client 队列深度”；本轮补上“低 client 数、高单 client 队列深度”后，`BatchRequeues` 与批处理上限真正被压测到，且量化了它对吞吐/等待尾部的 trade-off。

## 4. 结论

1. **`SetSpaceBroadcastBatchSize` 默认保持 `1`**：本轮高频小消息/热点广播下批处理确实触发（`jobs/drain` 提升、`drains/task` 下降），但分配完全不降；单 worker 深队列下 batch 16/64 吞吐退化约 16–18%、p50 延迟升高约 22–24%；8 worker 仅 batch 8/16 在窄场景有约 8–13% 波动收益，batch 64 回落且无单调性。**没有证据支持将异步广播批处理默认从 1 改为 >1**；如后续在独立主机/真实多核上复测出稳定收益，也应保持 opt-in。
2. **writer 池 `writer_pool_batch_size` 保持默认 `32`，`writer_pool_enabled` 保持默认 `false`**：`fast_gated` 证明 batch 8–32 可将 token 唤醒降低 8–32 倍、重排队降低 8–42 倍并在零写耗时上限下带来约 +34–42% 吞吐，但 `poolwait p99` 恶化 18–25 倍、分配不变；写耗时主导的 `delay10us` 下无吞吐收益且等待尾部恶化 4–17 倍。默认 32 是控制面收益与公平性尾部之间的现有折中，**本轮不建议改成 1（会增加高负载 wakes/requeues）也不建议增大到 64（尾部/吞吐更差）**；如需降低公平性尾部，可在后续评审单独评估 batch 8/16（但本轮证据不足以改生产默认值）。
3. **未发现真实阻塞缺陷**：未修改任何现有生产 Go 文件、默认值、CI、go.mod 或已有文档；仅新增基准 `_test.go`、本验证文档与证据文件。

## 5. 未解决边界

- 广播侧使用测试内 fake client（`&websocket.Conn{}` + 客户端队列排空），不含真实 socket 写、内核 loopback、TLS、真实多核 NUMA/网卡；`task-p50/p99-ns` 为异步广播提交到 fanout/enqueue 完成（`task.done`）口径，不含 socket 写完成。
- writer 池侧使用 `benchWriteSinkConn` 测试桩：`fast_gated` 是人为 gate + 近零写耗时的控制面上界；`delay10us` 的 `time.Sleep` 受本机 timer 粒度影响（实际约 117µs/写），不是精确网络写模型；两者均未经过真实 gorilla/loopback socket 写与 50k 规模。
- 仅覆盖小 payload（26B/64B）、单热点 Space、16 热点 client；未覆盖大消息、多 Space 混合、慢消费者/溢出 worker 与批处理组合、真实高频广播持续压测（如 10k/20k 连接下把广播周期压到 10–100ms）、跨主机/独立 driver 主机与生产目标硬件。
- `workers8` batch 8/16 的小幅收益存在重复间波动且无单调剂量响应，需在空闲独立主机上更多重复（benchstat）后再判断是否有工程意义；当前不得据此改变默认 1。
- 本轮工作期间仓库存在其他并行变更（`docs/design/*`、`docs/performance/*`、`prometheus/*` 等已修改/未跟踪文件，均未由本轮触碰）；本文仅归档本轮新增测试/基准与证据，未整合或覆盖并行改动。

## 6. 参考

- [`writer_pool_target_redefinition_proposal_2026-12-27.md`](writer_pool_target_redefinition_proposal_2026-12-27.md)
- [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)
- [`writer_pool_p3_50k_2026-12-27.md`](writer_pool_p3_50k_2026-12-27.md)
- [`writer_pool_soak_50k_r3_2026-12-27.md`](writer_pool_soak_50k_r3_2026-12-27.md)
- [`../design/writer_pool_architecture_2026-12-27.md`](../design/writer_pool_architecture_2026-12-27.md)
- 既有广播批处理证据：`testdata/bench/broadcast_batch-2026-12-27.txt`
- 本轮证据：`testdata/bench/broadcast-batch-2026-12-29-linux-amd64-go1.27.5-n100.txt`（sha256 `1a10ea1007b45d37aceb52530db35cab4dbc1396deb33ebf6408ba2f4cf135a3`）
- 本轮基准代码：`broadcast_batch_validation_bench_test.go`
