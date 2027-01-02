# PF-02 心跳索引 `heartbeatIndexMu` 锁拆分独立设计评审（2027-01-01）

> **后续实施备注（2027-01-01 工作树）：本轮已实施 compat add/remove 不可变快照与 token 回退锁外构建+swap（token 耗尽重建 journal/锁外 build/写锁 swap，新增 `heartbeat_index_lock_split_test.go`）；后续默认 `heartbeat_scan_mode` 已归一化为 `index`（显式 `legacy`/`shadow` 回退），完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布，新增 `heartbeat_index_split_publication_test.go`），token 耗尽/rebuild/journal/rearm/drop/fallback 保留，P4 旧路径删除按提案判据未执行。以下评审原文保留；其中“未实施/默认 legacy/完整锁拆分延后”指评审时点，不作为当前状态。**

> **2027-01-01 工作树最新实施备注（未提交；覆盖上方时点）：`heartbeat_scan_mode` 空值默认已归一化为 `index`（显式 `legacy`/`shadow` 可回退）；已实施 compat/常规 add/remove 不可变快照 + token 耗尽重建 journal/锁外 build/写锁 swap（新增 `heartbeat_index_lock_opt_test.go`/`heartbeat_index_lock_split_test.go` 等）；完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）；P4 旧路径删除按提案判据未执行。以下评审原文保留；其中“默认仍 legacy/未实施”指评审时点，不作为当前状态。**
>
> **状态（评审时点）：仓库内设计评审，未实施。** 本文只核对当前实现、列出设计选项、风险、迁移/回滚与验证要求，**不修改代码、默认配置、公开 API 或协议，不填写任何 PASS/测量/签核结论**；不伪造 benchmark、pprof、shadow 或外部环境结果。
>
> - 代码基线：`e24faca` + 当前工作树未提交实现（常规路径读锁快照与常规 rebuild 锁外 swap 已存在；本文不改变其实现）
> - 当前默认：`heartbeat_scan_mode` 为 `""`/有效 `legacy`（`internal/config/config.go:74-77`），`heartbeat_scan_shards` 默认 `64`（`internal/config/config.go:356-357`；仅在 shadow/index 路径生效）
> - lockgraph 静态基线：评审时点 100 节点 / 56 边 / 157 未解析（本次未改锁图；当前 2027-01-01 工作树为 119 节点 / 103 边 / 197 未解析）
> - 关联文档：[默认化评审](defaultization_review_2026-12-31.md)、[锁域与分片评审](lock_domain_and_sharding_review_2026-12-31.md)、[延后项设计评审汇总](../deferred_design_review_2026-12-31.md)、[剩余项处置记录](../remaining_items_disposition_2026-12-31.md)、[多子代理核对记录](deferred_design_reviews_verification_2027-01-01.md)

## 0. 结论摘要

1. **默认维持 `legacy`**：本轮不翻转 `heartbeat_scan_mode`，不改变 `heartbeat_scan_shards` 默认或公开配置/API/协议。
2. **完整 `heartbeatIndexMu` 锁拆分延后**：当前已实施的“add/remove 常规路径读锁快照 + 常规 rebuild 锁外构建/写锁 swap”继续保留；token 耗尽回退与 compat/兼容集合路径仍持全局写锁，完整拆分缺少独立设计评审与量化前置证据。
3. **本文只做设计评审**：后续若获得证据与批准，可按 Option C（折中、分阶段、opt-in）或 Option A 的局部临界区优化推进；Option B（完全移除全局锁）作为长期方向保留，不在本轮实施。
4. **未决前置证据**：混合负载下 `heartbeatIndexMu` 的 mutex/block/CPU profile、生产 shadow 零失配/可解释失配、index 回退演练与 token 耗尽频率/时延目标均未在本轮补测；未满足前不得实施完整拆分或翻转默认。

## 1. 当前实现核对（含行号与例外路径）

### 1.1 数据结构与锁域

- 全局锁与字段：`server.go:161` 声明 `heartbeatIndexMu sync.RWMutex`，注释锁序为 `serverMutex -> heartbeatIndexMu -> heartbeatShard.mu`；`server.go:232-233` 保存 `heartbeatIdx`/`heartbeatCompat`，`server.go:234` 为全局 `heartbeatEpoch`，`server.go:225` 为 `indexBlocked` 粘滞标记，`server.go:255` 为延迟重排锁 `heartbeatRearmMu`。
- 索引结构：`heartbeat_index.go:416-443` 定义 `heartbeatShard`（`mu` + `entries`/`buckets`/`heap`/计数）、`heartbeatIndex`（`shards`/`cfg`/`epoch` + 原子 tracked/buckets）和 `heartbeatCompatEntry{client, token}`。
- 分片路由：`heartbeat_index.go:445-484` 按配置有效分片数创建分片，`shardFor` 以 `uint64(id)&(shardCount-1)` 低位取模；桶内条目 O(1) 插入/删除为 `heartbeat_index.go:486-561`，按 id+token 删除为 `:563-578`。

### 1.2 常规 add/remove（读锁快照路径，已实施）

- **常规 add**：`heartbeat_index.go:586-620`。当 `c.monoProjectionEnabled() && token != 0 && c.rwMutex != nil` 时，仅持 `heartbeatIndexMu.RLock()` 抓取不可变索引指针，调用 `heartbeatEvaluate` 计算 deadline 后只锁目标 shard 插入；legacy 模式索引为空时同样走共享读锁快速返回（`:590-596`）。
- **常规 remove**：`heartbeat_index.go:637-657`。先 `RLock` 读取 `heartbeatIdx` 并判断 `len(heartbeatCompat)==0`；无兼容集合时只锁目标 shard，按 `token==0 || entry.token==token` 移除条目后释放读锁。
- **例外 compat 路径**：`addClientToIndexLocked` 在不满足上述条件（token 为 0、未启用 mono projection 或 `rwMutex==nil` 等兼容客户端）时走 `heartbeat_index.go:623-631` 的 `heartbeatIndexMu.Lock()`，写 `heartbeatCompat[id]={client,token}`；`removeClientFromIndexLocked` 在 `len(heartbeatCompat)>0` 时走 `:660-679` 的全局写锁，同时清理索引条目与 compat 表。
- 注册/删除调用入口：`server.go:1810-1833` 在 `ServerMutex` 写锁下注册 registry、设置 token 后调用 `addClientToIndexLocked`；关闭路径 `client.go:3032`、`client.go:3368` 通过 `deleteClientOwner` -> `deleteClientOwnerLocked`（`heartbeat_index.go:749-796`）校验 owner 身份后调用 `removeClientFromIndexLocked`。

### 1.3 常规 rebuild（锁外构建 + 写锁 swap，已实施）

- `buildHeartbeatIndex`（`heartbeat_index.go:813-870`）在 `ServerMutex` 写锁下遍历 live Map 构建**未发布**的新索引与 compat map，递增全局 epoch（`:832`），不访问共享 `heartbeatIdx/heartbeatCompat`；新索引的 shard 尚未共享，故插入无需 shard 锁。
- 构建期间用 `heartbeatBuildJournals` 记录 SetAuth 重排请求（`heartbeat_index.go:1032-1057`）；`swapBuiltHeartbeatIndex`（`:1060-1075`）仅在 `heartbeatIndexMu.Lock()` 下同时替换 `heartbeatIdx` 与 `heartbeatCompat` 并重放日志，随后释放写锁。
- `ensureHeartbeatIndex`（`:1327-1346`）与 `rebuildHeartbeatIndex`（`:1348-1360`）均在 `ServerMutex` 写锁下调用上述构建/换指针流程；配置重载/模式切换路径见 `handleHeartbeatConfigParamsChange`（`:1630`）、`handleHeartbeatConfigReload`（`:1658`）。

### 1.4 例外路径：token 耗尽回退仍持全局写锁

- `registerRegistryEntryLocked`（`heartbeat_index.go:683-701`）在 registry 返回 `ErrTokenExhausted` 时调用 `rebuildRegistryTokensLocked`（`:713-728`）。
- `rebuildRegistryTokensLocked` 先 `RebuildTokensOrReset` 并回写客户端 token 投影（`:716-720`），随后在 `heartbeat_index.go:721` 持 `heartbeatIndexMu.Lock()`，调用 `rebuildHeartbeatIndexLocked`（`:873-881`）在写锁内完整执行 `buildHeartbeatIndex` 并直接赋值 `heartbeatIdx/heartbeatCompat`；同时 `:723` 通过 `heartbeatActiveConfigSnapshot`（`:884-889`）在读配置时获取 `heartbeatStateMu`，形成 `heartbeatIndexMu -> heartbeatStateMu` 边。
- 该路径不复用 `beginHeartbeatBuildTracking/swapBuiltHeartbeatIndex` 的 journal 重放流程；它由 `ServerMutex` 写锁调用方串行化，但整个 O(N) 构建期间阻塞所有常规读锁快照/健康检查/扫描。

### 1.5 其他共享路径

- 扫描快照：`heartbeatIndexSnapshot`（`heartbeat_index.go:1850-1863`）在 `heartbeatIndexMu.RLock()` 下抓取索引指针并复制 compat 条目切片；index 扫描 `runIndexModeScan`（`:2077-2192`）逐分片调用 `extractDueEntries`（`:891-926`）并在条目级复核 epoch/token/authEpoch，重排走 `putEntryIfOwned`（`:947-1012`，持 `ServerMutex.RLock` + `heartbeatIndexMu.RLock` + 目标 shard 锁）。
- 兼容集合扫描：`scanCompatChannel`（`:1865-1901`）按 compat 条目复核客户端指针/状态；健康检查 `heartbeatHealthCheck`（`:1366-1428`）校验 shard 结构与抽样 token，并要求 `clients.Len() == tracked + len(compat)`。
- SetAuth 重排：`client.go:1100-1115` 调用 `rearmClientAfterAuthChange`（`heartbeat_index.go:1079-1089`），以 `TryLock` 尝试写锁，失败则进入有界延迟队列（`:1092-1114`），下次扫描 `drainPendingAuthRearms`（`:1116-1147`）处理；成功时记录构建 journal 并更新条目（`:1149-1223`）。
- 回退/重建：shadow/index 异常处理见 `handleShadowFallback`（`:1949`）、`handleIndexFallback`（`:1967`）、`runIndexModeScan` 尾部健康/性能回退；`dropHeartbeatIndex`（`:1315-1325`）清空指针并递增 epoch；时钟单调性违反与重排异常分别在 `:1722`、`:1748` 触发重建/丢弃。

## 2. 瓶颈与不变量

### 2.1 瓶颈与争用边界

1. **常规路径已不持全局写锁**，但所有常规 add/remove/扫描仍需 `heartbeatIndexMu.RLock()` 并竞争同一 cache line 的 RWMutex 读计数；高并发注册/关闭/扫描下读锁自身可能成为共享热点（需 mutex/block profile 证实，本文不伪造数值）。
2. **compat/兼容集合路径仍全局串行**：只要进程内存在兼容客户端（compat map 非空），`removeClientFromIndexLocked` 每次删除都升级为全局写锁（`:660-679`）；兼容 add 同样持全局写锁（`:623-631`）。这是混合旧/兼容客户端场景的主要写锁瓶颈。
3. **token 耗尽回退持全局写锁做 O(N) 重建**（`:721-725`、`:873-881`）：阻塞常规读路径、健康检查与扫描。该路径触发频率取决于 registry token 空间与重建策略，当前没有仓库内频率/时延证据。
4. **SetAuth 重排在全局锁不可用时退化为有界队列**（`:1083`、`:1128`），高写锁占用期间会累积 stale/延迟，依赖下一次扫描收敛。
5. **健康检查/快照**：快照复制 compat 与健康检查遍历 shard 需持有对应锁，客户端数量大时健康检查为 O(shards+抽样)/O(compat)，不是常规热路径但会影响回退判定时序。

### 2.2 必须保持的不变量

1. **锁序与无回调**：遵循 `serverMutex -> heartbeatIndexMu -> heartbeatShard.mu`（`server.go:161`）；现有代码还观察到 `heartbeatIndexMu -> Client.rwMutex`（`:597` 的 `heartbeatEvaluate` 读客户端字段）、`heartbeatIndexMu -> heartbeatStateMu`（`:721-723`）、`serverMutex -> heartbeatIndexMu/shard`（`:953`、`:988`）、`spacesMu -> heartbeatIndexMu`（`server.go:3840` Stats）。任何拆分不得形成反向边，不得在索引/分片锁内执行用户回调或网络 I/O；锁内仅做纯内存结构操作与无阻塞状态读取。
2. **快照原子性**：`heartbeatIdx` 与 `heartbeatCompat` 必须在同一写锁临界区成对替换（`:1060-1075`、`:873-881`），读者只能看到同一代的两个字段；旧的已发布索引可被在途扫描继续引用，但不得再接受新条目，且其条目因 epoch 不匹配被丢弃/重排而不是误关闭。
3. **分片结构不变量**：每次 add/remove/extract 只持一个 shard 锁；`shard.entries`/`buckets`/`heap` 与 `tracked/bucketsN` 一致；条目 id 唯一且指针身份匹配（`putIndexedEntryLocked` 先删同 id 旧条目）；`extractDueEntries` 弹出桶并移除条目恰好一次；`bucketsN <= tracked`、空桶必须从堆移除；跨分片操作若未来引入，必须规定统一分片锁序或一次性快照方案。
4. **token/owner/兼容集合一致性**：索引条目必须携带非零 token、owner 客户端身份与 authEpoch；compat map 仅容纳未进入索引的客户端，`healthCheck` 维持 `clients == tracked + compat`；删除按 token/expected owner 匹配，旧连接关闭不能删除重连同名/同 ID 新客户端；token 重建后旧 token 条目不得命中新客户端（epoch/token 双重校验）。
5. **重连/关闭/重建语义**：重连复用 ID 时 `new client` 注册插入覆盖同 ID 旧条目，旧客户端 close 的 owner 校验失败不删新条目；关闭/清理批量删除走 owner 复核；配置重载、fallback、时钟违反、重排异常、drop 均需递增 epoch 并按当前模式重建或丢弃索引；SetAuth 在构建期间的变更必须经 journal 重放或延迟队列收敛，不能丢失或重复计数。
6. **epoch/失配收敛**：`heartbeatEpoch` 在构建开始即递增（`:832`）、drop 后递增（`:1323`）；`putEntryIfOwned` 与 index 扫描以 `idx.epoch != heartbeatEpoch` 丢弃陈旧条目（`:977`、扫描循环）。token 不匹配/越界/非单调/健康检查失败/连续慢扫描分别触发既有回退（health/token、range、reorder、performance）并重建或粘滞 legacy；拆分实现必须保持“检测到失配即安全回退、绝不误关活跃连接”的可观测语义与计数口径。

## 3. 设计选项

| 选项 | 方案概述 | 主要改动 | 优点 | 缺点/风险 | 结论 |
|---|---|---|---|---|---|
| **A 维持 + 常规路径优化** | 保留单一 `heartbeatIndexMu` 与现有模式；不引入新锁域 | 维持 RLock 快照、锁外 build+写锁 swap；仅优化常规路径（减少重复读取/持有时间、批量/只读快照、测试补强），token 回退可缩短写临界区但仍保留全局写锁语义 | 改动最小、不变量最清晰、易回滚；能先消除常规路径可避免的开销 | 无法消除 compat 删除与 token 耗尽的全局写锁阻塞；收益有限，需 profile 证明 | 可作为近期低风险候选，但**不改默认、不宣称解决完整锁拆分** |
| **B 完全移除全局锁** | 去 `heartbeatIndexMu`：分片 + 不可变快照/版本/事务方案 | 每 shard 独立锁/原子发布不可变 shard 快照；compat 分片或合并进索引（如 token=0 专用条目）；引入全局 manifest/version 与读写校验重试；rebuild/token 重建在锁外构建新 generation 后原子提交并重放 journal；删除/替换/健康检查按事务或版本快照校验，失败重试 | 理论上消除全局锁与单点写阻塞，扩展性最好 | 复杂度高：跨 shard/索引-compat 原子性、线性化点、ABA/代次、与 ServerMutex/Client.rwMutex 锁序、健康检查/回退误判、内存回收与重试活锁均需形式化证明与充分故障注入；风险最大 | 长期方向，**本轮不实施** |
| **C 折中（分阶段）** | 保留轻量全局发布/代次锁，拆分数据面 | 数据面用原子索引指针 + per-shard 锁；compat 拆为分片锁或独立 RWMutex/快照，去掉 compat 非空时的全局写锁删除；token 耗尽/rebuild 在 `ServerMutex` 写锁下锁外构建新索引（复用 journal），仅在短临界区用轻量 publish 锁（或沿用写锁仅做指针/epoch/版本提交）替换；保留 drop/fallback/epoch 语义 | 显著缩短/消除常规与 compat 热路径全局写锁；保留较简单的发布事务与回退路径；可拆成 C1（compat 分锁）、C2（token 回退锁外 build+swap）、C3（原子指针发布）逐步验证/回滚 | 仍存在全局发布串行点；索引与 compat/epoch 的原子可见性需版本校验；若设计不完整易出现健康检查假阴性/重复关闭 | **推荐作为后续 opt-in 演进路线**，但需先满足 §5 前置证据 |

选项要点：

- **A** 不改现有锁顺序与快照模型，仅在测量支持下做局部临界区优化；token 耗尽与 compat 写锁仍是已知例外，须在文档/指标中明确，不得写成“已完成完整拆分”。
- **B** 必须定义全局线性化点（例如 manifest version 提交点）：同一时刻读者看到的 index 与 compat 必须属于同一版本；分片更新要么单 shard 原子，要么按固定 shard 顺序/两阶段冻结完成；重建/删除/SetAuth 与在途扫描通过 generation/epoch 隔离；旧 generation 的内存回收需保证在途读者安全（如引用计数/延迟回收），不得引入 UAF 或无限重试。由于当前 scan/health/fallback 直接依赖 `ServerMutex` + 全局 epoch 语义，B 不只是换锁，还需重写一致性协议与大量行为测试，故延后。
- **C** 是最小可行折中：先解决真实瓶颈（compat 删除全局写锁、token 耗尽 O(N) 持锁构建），保留“锁外构建 + 短写锁/发布锁 swap + journal 重放 + epoch 失效”的现有证明基础；任一阶段均应独立 opt-in/可回退，且不改变默认 `legacy`。

## 4. 风险、迁移、回滚与验证方案

### 4.1 风险清单

1. **锁序死锁**：新增 compat 分片锁/发布锁/原子快照与 `ServerMutex`、`heartbeatStateMu`、`Client.rwMutex`、shard 锁组合，可能形成反向加锁；`heartbeatEvaluate` 在读索引锁时读客户端锁已是既有边，需保持方向一致。
2. **快照撕裂与误判**：index 与 compat/版本不同步会导致 `heartbeatHealthCheck` 计数不符、shadow mismatch/index token/range 异常，触发不必要回退或误关客户端。
3. **条目漏删/复活/重复关闭**：重连 ID 复用、旧连接关闭与新连接注册并发、重建与 SetAuth 并发时，旧 token/旧 owner 条目若未按 epoch/token/owner 校验，可能残留、重复重排或重复计 close。
4. **token 重置 ABA**：`RebuildTokensOrReset` 可能重置序列使 token 重用；仅比较 token 不足以防旧条目命中新 owner，必须保持 owner/authEpoch/epoch 组合校验。
5. **journal/延迟队列语义漂移**：token 回退与 rebuild 若绕过 journal 或延迟队列合并规则，SetAuth 结果可能丢失/重复计数（`heartbeatIndexRearms`/stale 计数变化）。
6. **性能/内存回退**：额外原子、快照复制、重试与 COW 可能增加分配/延迟；未证明收益前不得替换默认路径。
7. **回退路径回归**：index 回退必须仍能 drop/粘滞 legacy 并按 legacy 权威收敛；分片/快照改造若破坏 drop/epoch 递增，会出现旧索引继续关闭客户端。
8. **测试盲区**：错误/失败分支、并发窗口（build 期间 SetAuth/token 耗尽/关闭）、重连和健康检查损坏分支需 100% 覆盖，否则无法证明不变量。

### 4.2 迁移与开关

1. **默认不变**：保持 `heartbeat_scan_mode` 默认 `""`/legacy、`heartbeat_scan_shards=64` 及公开 API/协议不变；默认化另走 PRF-2 评审，本文不批准翻转。
2. **opt-in 演进**：若后续实施 C/A 增量，应置于显式 opt-in（优先内部开关/既有模式边界，避免新增公开默认行为；如确需公开配置，必须单独走兼容/API 评审并保持默认 legacy）；先在 shadow 模式与当前实现并行对比。
3. **分阶段实施与观察**：C1 compat 分锁 -> C2 token 回退锁外 build/swap（补齐 journal）-> C3 原子指针/版本发布；每阶段独立提交、独立基准与行为差分，观察 shrink 指标（`heartbeatIndexFallbacks`/`Stale`/`Rearms`/`Rebuilds`、shadow checks/mismatches、健康检查）与 mutex/block profile。
4. **回滚**：保留当前 RLock 快照/锁外 swap 实现为可执行回退路径，通过开关切回或直接回退提交；运行时失配继续走既有 drop/rebuild/粘滞 legacy 路径；无持久化状态需迁移。回滚演练需在仓库内可重复执行并记录命令/结果（本评审不伪造结果）。

### 4.3 验证方案（实施前必须补齐/执行）

- **race**：`go test -race` 覆盖并发注册/关闭/重连同 ID、compat 混合、SetAuth 与 rebuild/swap、token 耗尽回退、健康检查与扫描并发、drop/fallback。
- **faultinject**：利用/扩展 `heartbeatRebuildFailHook`、`heartbeatBuildSwapHook` 注入构建失败、swap 前后 SetAuth、队列满/丢弃、强制 token 耗尽、索引损坏/失配并与 drop/rebuild 交叉验证。
- **goleak**：所有新增重试/回收/后台任务必须在停止后收敛；现有测试套件与新增测试保持无 goroutine 泄漏。
- **lockgraph**：实施后更新并运行 `lockgraph -check`（评审时点 100/56/157，历史；当前 119/103/197）；新增锁节点/边需无环且与 `:161` 注释锁序一致，静态检查作为门禁。
- **bench/pprof**：在目标硬件与混合负载（常规 add/remove、compat 混合、token 耗尽、SetAuth/rebuild、扫描/健康检查）下做 benchstat 对比与 CPU/mutex/block pprof；无稳定收益则不替换现有实现。本评审**不提供任何新测数值或 PASS 声明**。
- **100% 覆盖**：新增/修改分支与错误路径纳入现有 100% 覆盖率门禁，重点覆盖 compat 空/非空切换、token 耗尽成功/失败、journal 合并/abort、epoch/失配回退、重连/关闭竞态。
- **行为/影子验证**：复用 `heartbeat_index_test.go`、`heartbeat_index_more_test.go`、`heartbeat_index_remaining_test.go`、`heartbeat_index_lock_opt_test.go` 与 `heartbeat_behavior_extra_test.go` 的现有断言；新增重连/关闭/兼容集合/发布版本一致性测试；外部需生产 shadow 零失配或可解释失配、混合负载复测与 index 回退演练（属外部/待执行证据，不在仓库内伪造）。

## 5. 明确决策建议与未决事项

### 5.1 决策建议

- **默认仍 `legacy`**：不翻转任何默认配置，不改变公开 API/协议。
- **完整锁拆分延后（评审时点；2027-01-01 后续已实施 Option C）**：评审时点 PF-02 为“部分实施 + 延后设计评审”；后续工作树已实施 Option C（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布），Option B（完全移除全局锁）保留为长期方向，P4 旧路径删除按提案判据未执行；不得将本地实现写成外部 PASS 或外部签核。
- 当前工作树已有的常规路径读锁快照与常规 rebuild 锁外 swap 继续保留，并由现有门禁守护；token 耗尽回退与 compat/兼容集合路径仍持全局写锁的事实需在指标/评审中持续披露。

### 5.2 未决问题与前置证据

1. **量化热点证据**：混合负载下 `heartbeatIndexMu` 的 mutex/block profile、读锁 cache-line 争用、compat 删除与 token 耗尽实际频率/尾延迟；当前仓库无本轮新测量，不构成收益证明。
2. **采用场景比例**：compat/legacy 兼容客户端在生产/目标部署中的占比；若 compat 非空导致所有删除写锁，是否需优先 C1。
3. **token 耗尽语义**：`RebuildTokensOrReset` 的触发频率、是否允许重置 token 序列、旧条目/旧客户端 fencing 的明确规则，以及能否在 `ServerMutex` 下完全锁外构建 + journal 重放。
4. **一致性协议选择**：C 的轻量发布/版本校验与 B 的 manifest 事务边界、读者重试策略、旧代际回收方案，需先定稿线性化点与健康检查语义。
5. **opt-in 边界**：是否需要新配置/内部开关，如何保证默认 legacy 零行为变化、可观测计数口径不变、可一键回滚。
6. **验证门槛**：race/faultinject/goleak/lockgraph/bench/pprof/100% 覆盖的具体通过标准与归档要求；生产 shadow 零失配/可解释失配、混合负载复测、index 回退演练与外部签核仍待完成。
7. **重新评审触发（历史评审结论）**：评审时点在取得上述证据并通过独立设计/兼容评审前维持“未实施、默认 legacy、完整锁拆分延后”；2027-01-01 后续工作树已实施 Option C 与默认 index（本地验证声明，原始日志未归档），生产 shadow/profile 证据与外部签核仍 NOT EXECUTED。
