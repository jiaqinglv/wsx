# 性能整改实施评审结论汇总报告（2026-12-31）

> **状态：仓库内独立评审汇总，不是正式性能验收、默认化批准或外部签核。** 本报告第 1-9 节为 2026-12-31 评审时点（HEAD `b911f6f`）快照，保留当时 findings 与验证结果供追溯；第 10 节记录评审后修复（HEAD `e24faca`），第 11 节记录 **2027-01-01 工作树实施（未提交，用户授权默认化/架构实施）**：PF-01 spacemanager 32 分片/CheckMembers/广播批量复核与版本回退精确路径；PF-02 心跳 compat 不可变快照+token 耗尽重建 journal/锁外 build/写锁 swap 且 `heartbeat_scan_mode` 默认归一化为 `index`；PF-03/11 connect opt-in single_writer/WritePool/TimerScheduler/RCU 16 分片客户端集合/有界 outbox（默认 legacy/同步）；PF-04 全局预算 16 分片+64KiB 批量 credit，`shared_payload_single_charge` 默认 true（显式 false/`shared_payload_legacy_billing` 回退）；PF-05 `server_clients_shards` 默认 16、`ws.NewMap` 默认 16 分片、Registry `mu -> tokensMu -> resMu` 多锁域；PF-07 auth 队列/结果收敛聚合/最小堆超时轮；PF-08 writer_pool 启用时默认快慢队列/优先级/老化/慢写驱逐（池默认仍 false）；PF-09/10 protocol 新池化/view API+FramePool 加固+logsample 16 分片（默认自动接入未启用）；PF-12 移除 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段、`SetOnBinaryMessage`/`BinaryRouter` 唯一路径、`on_connect_combined_quota` 默认开启、`client_error_report_mode` 默认 sync/显式 async。**lockgraph 当前基线 119 节点 / 103 边 / 197 未解析**（上一轮 100/56/157、98/54/157、97/53/157 为历史；见 §11）。评审期间未修改仓库代码，未重新执行 10k/20k/50k 压测或长稳，性能数值沿用既有证据并仅作指示；不伪造外部签核/测量。

- 日期：2026-12-31
- 评审对象：代码提交 `4dc95d4`（第二批）、`fec2e84`（第三批）；文档提交 `27fe31d`、`b911f6f`
- 评审时 HEAD：`b911f6f`（评审时点快照）；评审时工作树：干净；当前仓库 HEAD：`e24faca`（评审后修复已提交）；当前工作树：含本轮未提交实现（不将“工作树无待提交改动”作为状态断言）
- 评审方式：6 个只读子代理分域独立评审（根包并发、广播/写池/心跳、connect、internal 原语与编解码、独立门禁与测试有效性、文档与证据声明）+ 主评审人交叉核对；复现实验均在 `/tmp` 副本执行
- 对应方案/审查：[`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md)（§8/§9/§10）、[`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)

## 0. 总体结论

**未发现 Critical 正确性/安全问题；发现 2 个 High、若干 Medium、若干 Low。** 当前全量门禁全部通过（测试、race、faultinject、逐包 100% 覆盖率、lockgraph、releasecheck），但门禁通过不等价于行为正确：2 个 High 均为现有测试无法捕获的语义回归，建议在后续版本前优先修复。

| 级别 | 数量（去重后） | 摘要 |
|---|---|---|
| Critical | 0 | 未发现可利用安全漏洞、数据损坏或不可恢复缺陷 |
| High | 2 | 读空闲超时被缓存阈值缩短；connect GID 索引与公开 `Clients` 直接修改不兼容 |
| Medium | 6 | OnBinaryMessage Start 快照生命周期；space_async heads 兼容忙循环；文档/基线/口径不一致；PRF-6c 模板不可执行；空空间广播错误语义；cachedMode 多次读取 |
| Low | 8+ | SealFrame 前置条件、关闭 panic 解锁防护、连接缓存滞留、测试过拟合/空洞、connect 未纳入 lockgraph、重连快照文档边界、未知 codec 兜底、基准不可复现等 |

**建议修复顺序**：P0 修 H1/H2 并补行为回归测试 → P1 修 OnBinary 生命周期、space_async heads 兼容 → P1 统一修正文档/口径/模板 → P2 补测试空洞与 Low 项。

## 1. High 级问题（建议发布前修复）

### H1 读空闲超时被缓存阈值缩短到最小 `idle/2`

- **位置**：`client.go:3814-3836` `refreshReadDeadline`；控制帧路径 `client.go:3851-3859` 继承同一逻辑
- **问题**：缓存命中且 `time.Until(cached.deadline) >= idle/2` 时直接复用旧截止、不续期。旧实现在每次读前执行 `SetReadDeadline(now+idle)`，截止始终约为最后活动后 `idle`；新实现实际截止可能落在最后一次活动后 `[idle/2, idle]`，活跃连接可能被提前断开。
- **复现**（评审代理在 `/tmp` 副本）：
  - idle=2s、消息间隔 1.3s（小于 idle）仍被 `i/o timeout` 关闭
  - idle=1s、缓存剩余 510ms 时直接复用不刷新，下一轮读在约 0.5s 后超时
- **影响**：默认路径、生产高频心跳/消息场景均可能触发；配置 `idle_timeout` 越大，绝对缩短窗口越大。
- **现有测试缺口**：`client_hotpath_opt_test.go` 只断言缓存指针/剩余时间，不验证真实 socket 断开时序，因此未捕获。
- **建议**：恢复“最后成功读活动 + idle”语义（如记录 lastReadAt，确保 deadline >= lastReadAt+idle）；若保留缓存，阈值应接近 idle 并明确有界误差，修正错误注释；补真实 socket 级时序回归测试。

### H2 connect GID 索引与公开 `Clients` 直接修改不兼容

- **位置**：`connect/clientServer.go:301-329`（`syncClientClosingGID` 仅 owner==s 才入索引）、`390-425`（仅按 len/cap/first/last 签名重建）、`783-798`（`removeClient` 清 owner）、`958`（`bindCloseCallback` 才设 owner）
- **场景 A（假阴性，已复现）**：调用方按公开字段兼容路径直接 `s.Clients = []*ClientConnect{c}`（未走 `NewClientConnect`，`ownerServer==nil`），在签名已记录后关闭 `c`，其 `OnClose` 内调用 `s.Stop`。旧实现每次扫描 `Clients` 比较 `closingGID`，立即返回 `ErrStopFromClientCloseCallback`；新实现索引为空，继续 Stop 并自等待至 `CloseTimeout`（默认 10s），返回 `ErrCloseTimeout` 且留下 `shutdown=true`。
- **场景 B（假阳性，已复现）**：正常 `NewClientConnect` 客户端被外部从 `Clients` 移除且签名已刷新后，`ownerServer` 仍为 s；关闭时 `storeClosingGID` 重新入索引，`OnClose` 内 Stop 被误判为重入，而旧实现会正常停止。
- **其他边界**：外部替换中间元素（len/cap/first/last 不变）不会触发重建；同一客户端被手工放入多个 Server 时，`removeClient` 清 owner 会破坏另一 Server 索引。
- **影响**：虽正常 `NewClientConnect` 路径无此问题，但公开 `Clients` 字段兼容承诺被破坏；极端情况下 Stop 自等待 10s 并进入未完成停止状态。
- **建议**：索引未命中时回退动态扫描 `Clients`；或签名重建时同步建立/校正 owner 关系；若明确不支持外部直接修改 `Clients` 参与关闭跟踪，需在 README 限制并补充边界测试；同时处理同一客户端多 Server 的 owner 归属。

## 2. Medium 级问题

### M1 Start 发布的 `OnBinaryMessage` 快照使启动后修改字段失效

- **位置**：`server.go:1984`（Start 内 `callbackOnBinary.Store`）、`client.go:4256-4263`（有快照就不再读 `callbackCfgMu`/当前字段）、`router.go:156-181`（BindServer 仅允许 Created）
- **问题**：旧路径每条消息在 `callbackCfgMu.RLock` 下读取当前 `OnBinaryMessage`；新路径命中 Start 快照后不再读取。启动后把 handler 换新、从 nil 设为非 nil、或设为 nil 关闭均不生效；Start 时 handler=nil 时快照仍非 nil（`handler==nil`），连手工 fallback 也不会发生，只持续 `UNKNOWN_MESSAGE_TYPE`。
- **补充**：Start 每次都发布快照，生命周期 Reset 后再次 Start 会刷新；普通 Stop 后 Start 被 `ErrServerClosed` 拒绝，不存在重启不刷新问题。
- **建议**：提供受锁 `SetOnBinaryMessage` 同时更新字段与快照并让 BindServer 走它；或 `snap.handler==nil` 时回退 `callbackCfgMu` 读取；补“启动后更新/禁用 handler”回归测试并明确文档契约。

### M2 `space_async.go` 缺失/短 `shardQueueHeads` 兼容不完整，可能忙循环

- **位置**：`space_async.go:885` `setQueueHeadLocked`；相关注释 `space_async.go:863`、`workerLoop:930-957`
- **问题**：手工构造 hub 只设置 `shardQueues`（或 `shardQueueHeads` 比 shards 短）且队列长度 >1 时，`head` 永远为 0；`setQueueHeadLocked` 在 heads 长度不足时既不推进 head 也不写回队列，仅把 `q[head]` 清零；下一轮仍处理已清空槽位，形成等效忙循环。
- **影响**：生产 `startWorkersLocked` 同时初始化两切片，当前仅影响兼容/测试构造；但与 `queueHeadLocked` 的兼容注释不一致，后续复用易踩中。
- **建议**：heads 长度不足时按 shard 扩容补零，或直接走压缩/切片重赋值路径；补 missing/short heads + `len(q)=2` 的 worker 回归测试（现有测试只测空队列）。

### M3 文档、基线与 SLO/观测口径不一致（合并项）

- **CHANGELOG**：`CHANGELOG.md:31` Unreleased 仅记录第二批，缺第三批 `fec2e84` 代码变更（writer 池 watchdog、JSON 直写、Outbox 低水位、Registry RWMutex、callback/connect 等），且把 PRF-2/PRF-6c 文档混在第二批条目；与 README/§10 的“第二/三批”声明不一致。
- **PRF-2 决策表**：`prf2_defaultization_decision_2026-12-31.md:6,13,37,64` 基线仍写 `27fe31d`，只索引 §8/§9，未覆盖第三批 §10；仍把 PF-04 条件预算列为未实施，与 PF 矩阵/§10 部分实施矛盾。
- **整改方案头部**：`fix_plan:3,6,7` 仍写旧 HEAD `3477fc0`、“工作树未提交”、范围“不含代码实现”，与已提交多批实现矛盾；§9 “未实施”未注明“截至第二批”。
- **证据边界**：`evidence_boundaries_2026-12-29.md:3,36` 仅提第二批 §8/§9，未覆盖第三批 §10；`HEAD = c5980c4` 仍为旧快照。
- **SLO**：`slo_decision_2026-12-29.md:32` Tier D 同格既称本地 1h soak PASS 又称“1 小时长稳仍未完成”，应区分本地 PASS 与生产环境未完成；`:129` “28 项 writer_pool_* + shadow”应为 27 项 + 1 项 shadow（共 28）。
- **观测文档**：`observability_monitoring_2026-12-29.md:80` 仍称 50k wait p99/max 超提案阈值，与当前 N100 50k 参考阈值（p99≤500ms/max≤1.5s）口径冲突。
- **方案历史项**：fix_plan §1/§4/§5 仍把 `slo_decision:125` 口径统一列为待办，但 §9/PF-14 已记录完成；行号已漂移。
- **建议**：统一更新 CHANGELOG 第三批条目、PRF-2/evidence/fix_plan 基线与 §10 引用、SLO Tier D/指标数量、observability 50k 口径，并清理历史待办表述。

### M4 PRF-6c 签核模板命令不可直接执行且可能掩盖失败

- **位置**：`prf6c_signoff_template_2026-12-31.md:116-196`
- **问题**：
  - 尖括号占位符用于 shell 重定向（`> <archive-dir>/server.txt`）会被 bash 解析为重定向/多参数，不是可执行模板
  - `check_loadtest` 模板硬编码 `--rc 0`，会掩盖 loadtest 实际失败
  - 慢消费者矩阵未覆盖 `--source-ips`，脚本默认 loopback 源地址在独立 driver/真实网络下会失败
  - 1h soak `-server-duration 3900s` 对 50k 爬坡+收敛+排空可能不足
- **建议**：统一改用 `$ARCHIVE_DIR`/环境变量占位；捕获真实退出码后传入 `--rc "$rc"`；显式配置源 IP 或 `--source-ips ""`；为长稳使用 `-server-duration 0` 配信号优雅停止或给出宽裕值。

### M5 空空间广播错误语义与全 v1 超限收紧未明确

- **位置**：`space.go:1255`、`1277-1320`
- **问题**：封帧/大小校验位于 `len(members)==0` 早退之后；空空间 5MB payload 返回 nil，非空空间返回 `ErrMessageTooLarge`，错误语义不一致。另全 v1 广播经 `SealFrame` 新增 `MaxFrameSize` 强制校验，相对旧路径属有意收紧但未写入契约/迁移说明。
- **建议**：将封帧/大小校验前置到成员快照前，或明确“无收件人直接成功”并补空空间边界测试；在文档/测试中注明全 v1 超限行为变化。

### M6 `space_adapter.cachedMode` 多次读取配置字段

- **位置**：`space_adapter.go:202-216`
- **问题**：对同一 `cfg.SpaceManagerMode` 做比较/解析/存 raw 三次独立读取；若同一 `WSConfig` 对象原地并发修改，可能把旧解析值与新 raw 组合，导致缓存命中返回陈旧模式；本身也构成配置字段读写竞态。
- **建议**：先 `raw := cfg.SpaceManagerMode` 一次读取，再用同一 raw 比较/解析/存储；明确“原地修改”是否要求并发安全。

## 3. Low 级问题与改进项

| 编号 | 位置 | 说明 | 建议 |
|---|---|---|---|
| L1 | `internal/protocol/encode.go:247/261` | `SealFrame` 在 `payloadStart < codec headerSize` 时 panic 或静默截断 payload（预存在；当前调用点均传匹配头长，不可达） | 加显式前置校验/返回错误；补 `payloadStart=4+CodecV2` 测试 |
| L2 | `client.go:3095-3172` | `finishCloseAfterPanicLocked` 两个临界区改手工 `Unlock`，快照段 panic 可能永久持锁 | 内部函数 + `defer Unlock` |
| L3 | `client.go:486`、关闭路径 3164-3170 | `readDeadlineCache` 关闭后仍持有已关闭 `*websocket.Conn` | 关闭路径与 `c.conn=nil` 同步清空缓存 |
| L4 | 新增测试 | `writer_pool_opt_test` 主要镜像内部状态，未端到端验证 timer/stop/无泄漏；`space_broadcast_opt_test` 仅断言无错误未验帧字节；heartbeat 仅测最终 Len；callback 缺 BindServer/Stop 回归；`pf11_connect_test` 基本单线程白盒 | 补行为级、并发交错、错误路径测试 |
| L5 | `connect/pf03_connect_test.go` | deadline 测试拦截 `net.Conn.SetWriteDeadline`，但 gorilla `conn.SetWriteDeadline` 只写内部字段；旧代码同样通过，测试未真正验证改动 | 观察 gorilla 内部 writeDeadline 或补短 deadline 后 Ping/二次写/失败恢复 |
| L6 | `internal/lockgraph/types.go:26-31` | lockgraph 明确排除 `connect/`，新增 `closingGIDMu`/owner 路径无静态锁序门禁 | 将 connect 纳入扫描或加针对性锁序测试 |
| L7 | `connect/reconnect.go:437-447`、`session_config.go:84-147`、README:996 | 重连快照深拷贝清单遗漏 `Dialer`，未明示“首次建连后跨会话复用、URL/Dialer/证书变更需重建实例”；首次 Start 前修改调用方 Dialer 现在也被静默忽略 | 同步文档与 README，补首次会话后修改被忽略的边界测试 |
| L8 | `connect/protocol.go:77-82` | `lockedProtocolStateForCodec` 对任何非 v1 版本兜底为 v2，未来新增 codec 可能误共享 | 显式 switch/未知版本拒绝 |
| L9 | `fix_plan §10` | “159ns vs 276ns”无对应 Benchmark/payload，长转义密集串方向可反转；已标注指示性 | 附 benchmark 命令/负载或移除具体数值 |
| L10 | `slo_decision:149` | 50k 参考 wait max 1.2s→1.5s 记为 2026-12-29，实际 1h r2 复跑为 2026-12-30 | 标注实际调整/样本日期 |
| L11 | `callbackOnBinary` Stop 后 | Stop 后快照未清空、重启边界与启动后直接改字段无回归测试 | 明确生命周期并补测试 |
| L12 | 本地验证证据 | §8/§9/§10 的测试/覆盖率/基准/fuzz 均为本地声明，未归档原始日志 | 标注“未归档原始日志”或补存证据 |

## 4. 已核对通过项（独立复核）

- **广播/适配器**：v1/v2 分组帧头（4/8）、payload 偏移、共享帧、v1 先 v2 后分组顺序、错误聚合顺序、legacy type7 原样、共享帧预算/owned lease 语义均与旧实现等价；`snapshotMembersPolicyInto` 无策略/成员错位窗口；`memberStateFor` shadow 版本与 token/指针复核语义一致；快照尾部/分离缓冲清理正确。
- **Writer 池**：分片 ready 空→非空唤醒、弹出后剩余补唤醒、epoch 陈旧清理、overflowCh cap=1 合并、timer Reset/Stop、stop/Wait/Add 竞态、50ms 补位节拍、maxOverflow 上限均核对安全；未发现丢唤醒或额度泄漏（仅 M2 兼容构造问题）。
- **异步广播/认证**：头指针 O(1) 出队、batch/FIFO/清理/观测 pending 正确；auth 单 goroutine + AfterFunc + claimSettle 保证单次收敛，槽位/残留/策略版本/取消路径无双重 settle 或死锁。
- **心跳**：legacy 分批清理的 owner 复核/替换保护正确；healthCheck 释放 `heartbeatIndexMu` 后在 `ServerMutex` 下校验 live Map，未发现漏检/误报；锁序未变。
- **Protocol**：`appendJSONString` 与 `encoding/json.Marshal` 逐字节一致（单字节 256 + 多字节/随机/非法 UTF-8 差分）；事件尾随错误分类/错误字符串与旧实现逐行一致；`encodeJSONFrame` 5 种协议模式头长匹配、auto 锁 v1 并发左移正确、JSON 错误不锁定版本。
- **internal 原语**：Registry RWMutex 读写路径并保持 epoch/closed/entries/pending 原子快照；concurrentmap 快照缓冲不引入新竞态；OutboxQueue 环形/低水位/FIFO/Close 随机模型通过；FramePool 并发不超限/不重复计数、ClearOnPut 精确；Claims `Or` 与旧 CAS 等价；全局预算边界无溢出；`abortOwnedCallback` 恰好一次/panic 隔离等价。
- **connect 正常路径**：`NewClientConnect` 正常注册下 remove/sync 时序不回加移除客户端；pending 去重/Stop 重试/自 Stop 保护通过；prepareClientSessionConfig 校验/默认值/Clone/trace 语义等价；每次会话独立状态；共享 v1/v2 协议状态只读、auto 未锁定每连接独立；默认共享回调无捕获状态，SetOn* 可覆盖。
- **文档纪律**：PRF-2 明确无默认翻转获批；metricsadmin `broadcast_metrics` 边界描述准确，未写成默认 prometheus 端点；PRF-6c 所有签核栏为待填/待外部签核，无伪造 PASS/签名；默认配置/API/协议/锁图未变。

## 5. 独立门禁与验证矩阵（评审时点快照，HEAD b911f6f）

> 本节为评审时点快照：当时 `connect/` 尚未纳入 lockgraph 扫描，lockgraph 为 80 节点 / 42 边 / 143 unresolved；后续 L6 纳入 `connect/` 后为 97 节点 / 53 边 / 157 unresolved，后续工作树随 `closingGIDShard.mu` 为 100 节点 / 56 边 / 157 unresolved（历史，见 §10）；**2027-01-01 工作树当前基线为 119 节点 / 103 边 / 197 未解析（见 §11）**。其余门禁与当前修复后验证以 §10/§11 为准。

| 检查 | 结果 |
|---|---|
| `gofmt -l .` | 空 |
| `go vet ./...` / `go build ./...` | 通过 |
| lockgraph `-check` | OK（评审时点快照：80 节点 / 42 边 / 143 unresolved，基线未改；L6 后 97/53/157、上一轮 100/56/157 为历史，2027-01-01 工作树 119/103/197 见 §11） |
| `releasecheck` | OK |
| `git diff --check`（含 4dc95d4^..HEAD 范围） | 通过 |
| `go test -count=1 -timeout=10m ./...` | 39 包全部通过（root ~37s，loadtest ~4s） |
| `go test -race -count=1 -timeout=10m -shuffle=on ./...` | 39 包全部通过（root ~50s） |
| `go test -tags ws_faultinject -race -count=1 -timeout=15m ./...` | 39 包全部通过（root ~46s） |
| `-race -count=3 -shuffle=on . ./connect ./internal/pkg/pool` | 通过（~140s） |
| 逐包 100% 覆盖率（复刻 CI 循环） | 38 个有语句包全部 100.0%；`test` 无语句但有 Test；`scripts/loadtest=100.0%` |
| writer pool `-race -count=5`（/tmp 副本） | 通过 |
| 协议 fuzz（3 目标各 2s，/tmp 副本） | 全部通过 |

说明：评审时点门禁结论与 §9/§10/CHANGELOG 声明一致；但 H1/H2 属于行为语义回归，评审时点现有测试未覆盖，需补测试后才能作为回归门禁（修复后状态见 §10）。

## 6. 测试有效性评估

**较强**：`outbox_queue_test.go`（FIFO/环绕/低水位/Close/并发/模型断言）；`pf09_protocol_opt_test.go`（256 单字节 + HTML/U+2028/非法 UTF-8 parity）；`pf05_snapshot_test.go`（排序/隔离/并发清理）；`pf03_connect_test.go`（deadline 调用次数，但见 L5 局限）；`callback_close_opt_test.go` stopNotify 环形（回绕/扩容/复位）；`writer_pool_opt_test.go` 唤醒合并/epoch/溢出分支（但内部状态镜像较多）。

**主要缺口**：
1. 读截止缓存没有真实 socket 时序断言 → 漏 H1。
2. callbackOnBinary 未覆盖启动后更新/禁用/Stop 后快照；未覆盖 nil handler fallback → 漏 M1。
3. connect GID 索引未覆盖外部直接修改 `Clients` 的兼容路径 → 漏 H2。
4. writer pool timer/stop/无泄漏、space 广播帧字节、heartbeat 失配/跨批替换、registry 快照原子性等缺少行为级测试。
5. 大量新测试为白盒内部字段断言，存在过拟合风险；100% 覆盖率主要由分支驱动测试满足，不能替代语义差分/并发对抗。

## 7. 修复建议与优先级

| 优先级 | 项 | 动作 |
|---|---|---|
| P0 | H1 | 恢复最后活动 + idle 语义（或阈值接近 idle），补真实 socket idle 时序测试；验证心跳/控制帧路径 |
| P0 | H2 | 索引未命中回退动态扫描或重建时校正 owner；处理同一客户端多 Server；补外部 `Clients` 修改与 GID 复用回归测试 |
| P1 | M1 | 提供受锁 `SetOnBinaryMessage` 或 nil 回退；补启动后更新/禁用测试 |
| P1 | M2 | heads 长度不足扩容/压缩；补 missing/short heads 队列回归 |
| P1 | M3/M4 | 统一更新 CHANGELOG 第三批、PRF-2/evidence/fix_plan 基线/§10、SLO/观测口径；PRF-6c 模板改 shell 变量、真实 rc、源 IP、duration |
| P2 | M5/M6 | 明确空空间广播契约并前置校验；cachedMode 单次读取 raw |
| P2 | L1-L12 | 补 defer 解锁/关闭缓存清理/测试行为化/connect 锁序扫描/重连文档/codec 校验/基准命令/证据归档 |

## 8. 残余风险与边界

- 本报告为仓库内评审，不替代外部独立评审、目标硬件/真实网络/TLS/Nginx 签核或生产 shadow。
- 未执行 10k/20k/50k 压测、慢消费者矩阵与长稳；H1 对真实生产 idle 窗口的影响需在目标环境复核。
- H2 影响公开 `Clients` 兼容路径；若产品决定不支持外部直接修改 `Clients`，需在文档明确降级为不支持并补充迁移说明，而不是保留当前隐式行为。
- 性能数值（如 JSON 基准、write loop 基准）为本地指示性结果，受机器/并发噪声影响；H1/H2 修复后需重新跑全量门禁与相关 race/faultinject。
- 安全扫描（前次增量扫描）为 0 findings，但本次评审发现的是行为/兼容问题而非可利用漏洞，不能以安全扫描结果替代本报告。

## 9. 评审产物与复现说明

- 评审期间仓库未修改；复现测试/差分程序均在 `/tmp`（如 `/tmp/ws-review`、`/tmp/wsreview`、`/tmp/ws-connect-review`），未纳入仓库。
- 独立门禁命令与输出见第 5 节；覆盖率循环复刻 CI `go list ./...` + `go test -coverprofile` + `go tool cover -func`。
- 建议后续为 H1/H2 建立仓库内回归测试，并将关键测试纳入 race/faultinject 门禁；文档修正后重新运行 `releasecheck`。

## 10. 评审后修复状态（2026-12-31 实施复核）

前期 findings 修复已提交为代码 `0b8fb82` 与文档 `0764c74`；本轮 L4 行为测试补强、L6 connect 纳入 lockgraph 与文档口径更新已提交于 `e24faca`（当前仓库 HEAD）；当前工作树另含基于 `e24faca` 的未提交本轮实现（PRF-2 启动性能形态诊断、PRF-1 周期性能门禁/脚本、PF-08 分片独立 wake channel、PRF-5 矩阵 `--write-model both/perconn`、metricsadmin `callback_metrics` 可选开关、PF-11 `closingGID` 16 分片索引、PF-02 心跳 add/remove 读锁快照与常规 rebuild 锁外构建+swap（例外：token 耗尽回退与 compat/兼容集合路径仍持全局写锁）、PF-07 固定 auth worker 池+集中超时轮、PF-12 `client_error_report_wait_timeout_ms` 配置与 `joinSpace` relMu 细化、PF-05 Registry `TokenInUse` 读锁快路径/锁外 RegisteredAt、nightly 多包 geomean 校验、L2 panic 解锁回归测试、测试断言补强、loadtest `WriterPoolEnabled` 统计口径与文档同步等），不将“工作树无待提交改动”作为状态断言。评审报告第 1-9 节保留评审时点原始 findings 与验证快照供追溯，所有本地验证均为本地验证声明、原始日志未归档。

| 项 | 状态 | 修复/验证摘要 |
|---|---|---|
| H1 读空闲超时缩短 | **已修复** | 已认证 idle>0 路径每次读前重新下发 `now+idle`，撤销 `idle/2` 缓存复用；新增真实 websocket 时序测试（idle=2s、间隔 0.4s/1.7s）；root 定向 race/faultinject 通过 |
| H2 connect GID 索引 | **已修复** | 索引未命中/签名变化/owner 缺失回退扫描并校正；命中校验当前 `Clients`，外部移除后清理候选/owner；多 Server 仅清本 Server 归属；场景 A/B、中间元素替换、GID 复用、并发重建测试通过 |
| M1 OnBinaryMessage 快照 | **已修复** | 撤销 Start 快照与 `callbackOnBinary` 热路径，恢复每消息 `callbackCfgMu` 读取；未发布非 nil `SetOnBinaryMessage` 快照时启动后替换/置 nil/从 nil 设置均生效；plan/PRF-2/CHANGELOG 同步修正；本轮工作树另增 `SetOnBinaryMessage` 原子快路径，混用语义（非 nil 快照优先后直接改公开字段会被忽略，须统一 Setter 或先 `SetOnBinaryMessage(nil)` 清快照并重新赋字段才回退）见 §10 与 fix_plan §11.1 |
| M2 space_async heads | **已修复** | `ensureQueueHeadLocked` 按 shard 补零扩容，`setQueueHeadLocked` 各分支回写 head；missing/short heads 双任务 worker 回归测试通过 |
| M3 文档/基线/口径 | **已修复** | CHANGELOG 第三批+评审修复、fix_plan 头部/§9/§10、PRF-2 §10、evidence/HEAD 历史标注、SLO Tier D/指标数/日期、observability 50k 口径统一；`releasecheck` OK |
| M4 PRF-6c 模板 | **原 M4 四项 + 2027-01-01 模板/校验器缺口已修；外部实跑/签核保持未完成** | 已修正 shell 变量、真实 rc/`--source-ips`、固定 duration→`0`+显式停止/rc；§4.2/§4.3/§4.4/§4.5 全部按主机拆分、perconn/pool4 两套对照、慢矩阵逐例循环与 perconn 去重说明、证书轮换/Nginx/指纹/归档/`manifest.sha256` 已补；`check_loadtest.py` 提供 `--role {all,server,client}`（server-only 校验由 `test_check_loadtest.py` 12 用例验证）并已在模板改用 `--role client`/`--role server`；慢矩阵支持 `--write-model both/perconn`。模板生产长期 shadow/灰度执行清单已于 2027-01-01 补至模板 §4.6；外部真实环境执行/独立签核仍未完成；本地验证/脚本测试不等于外部 PASS |
| M5 空空间广播语义 | **已修复** | `SendAll` 超限 payload 在成员快照前统一校验，空/非空空间对 v1 上限一致报错；v1 收紧注释/边界测试补齐 |
| M6 cachedMode 多次读取 | **已修复** | 单次读取 `cfg.SpaceManagerMode` 并用于比较/解析/存储；明确不支持同一 `*WSConfig` 并发原地写 |
| L1 SealFrame | **已修复** | `payloadStart` 负值/小于 v1/v2 头长返回 `ErrInvalidMessage`，不 panic/截断；合法/非法边界、JSON/事件测试补齐 |
| L2/L3 关闭防护 | **已修复** | `locked` 标志 + defer 保证 panic 释放 `rwMutex`；关闭路径清空 `readDeadlineCache`；lockgraph 仍 OK；本轮工作树新增 `l2_panic_unlock_test.go` 回归临界区 panic 后 `defer` 解锁与恢复后关闭/再取锁正常 |
| L4 测试有效性 | **已修复** | 本轮补齐行为级测试：`writer_pool_behavior_extra_test.go`（溢出多轮服务/回收、stop 错误语义与 pending 收敛、多轮启停无 goroutine 泄漏）、`space_broadcast_behavior_test.go`（v1/v2/混合真实帧字节、错误聚合、owned onRelease、异步/认证重检、M5 边界）、`callback_lifecycle_behavior_test.go`（BindServer 合并/拒绝、OnBinaryMessage 运行时更新/禁用/并发替换）、`heartbeat_behavior_extra_test.go`（shadow 失配/并发健康检查/跨界清理）、`internal/registry/registry_behavior_extra_test.go`（原子快照/Close-Reopen）、`connect/pf11_behavior_test.go`（并发索引/owner/外部 Clients 修改/GID 复用/重入 Stop/真实 socket 写超时恢复）；修复既有 `space_async_cover2_test.go` 在 `-count` 重复运行时复用进程级 fallback 空间名导致的非幂等失败；保留部分内部状态镜像测试，但行为级覆盖已补齐 |
| L5 connect deadline 测试 | **已修复** | 改观察 gorilla 内部 `writeDeadline`，补过期后二次写/Ping；诚实注释 |
| L7 重连快照边界 | **已修复** | connect 注释明确 Dialer/TLS/握手头构造期深拷贝、首次建连后修改需重建；新增被忽略边界测试；README 同步 |
| L8 未知 codec 兜底 | **已修复** | 显式 switch v1/v2，未知版本使用连接本地状态，不再共享 v2 |
| L6 connect lockgraph 扫描 | **已修复** | `internal/lockgraph` 默认扫描范围纳入 `connect/`（`RecursiveDirs: internal + connect`），L6 修复时基线为 97 节点 / 53 边 / 157 未解析（历史值；新增 17 节点 / 11 边 / 14 项跨函数/接口/回调保守 unresolved，无反向边/环，原有节点相对顺序未变）；**本轮工作树 PF-11 `closingGID` 16 分片与 joinSpace relMu 细化后基线为 100 节点 / 56 边 / 157 未解析（历史；当前 119/103/197 见 §11）**（新增 `connect.closingGIDShard.mu` 节点及 `closingGIDMu/RWMutex/mu -> closingGIDShard.mu` 等边），`-check` 与 `go test ./internal/lockgraph`（100% 覆盖）通过 |
| L9 基准不可复现 | **已处置** | fix_plan §10 移除无可复现命令的具体数值；保留“指示性、非正式证据”说明 |
| L12 原始日志未归档 | **已处置** | 所有本地验证声明均标注“本地验证声明、原始日志未归档”；已复核 `docs/design/evidence_boundaries_2026-12-29.md` 与 `docs/performance/performance_architecture_fix_plan_2026-12-30.md` 并补充该边界声明（未编造日志或数值） |
| L10/L11 其余项 | **已处置** | L10：SLO 记录已标注 50k 参考 wait max 1.2s→1.5s 实际调整/样本日期为 2026-12-30；L11：`callback_lifecycle_behavior_test.go` 已覆盖 OnBinaryMessage 启动后更新/禁用/并发替换、BindServer 合并/拒绝与 Stop 生命周期，无代码行为变化 |

**修复后验证（当前 HEAD `e24faca` 已提交；本地验证声明、原始日志未归档）**：

- `go test -count=1 -timeout=10m ./...`：39 包通过（root 约 42s）
- `go test -race -count=1 -timeout=10m -shuffle=on ./...`：39 包通过（root 约 49s）
- `go test -tags ws_faultinject -race -count=1 -timeout=15m ./...`：39 包通过（root 约 49s）
- 逐包 100% 覆盖率：38 个有语句包全部 100.0%；`test` 无语句但有 Test；`scripts/loadtest=100.0%`
- `gofmt`、`go vet ./...`、`go build ./...`、lockgraph `-check`（HEAD `e24faca` / L6 后 97/53/157 为历史；当前工作树 119/103/197，connect/ 纳入扫描）、`releasecheck`、`git diff --check`：全部通过
- 测试同步口径修正：L4 行为测试以 channel/有界条件为主，但**不能笼统称全部新增测试无固定 sleep/墙钟依赖**——既有 H1 真实 socket 测试（约 2.1s）、L5 deadline 测试及本轮 `l2_panic_unlock_test.go`（`time.After(1s)` 超时保护）等仍使用墙钟/超时保护；connect `-race -count=20` 与 registry `-race -count=5` 稳定通过；本轮工作树新增 `startup_profile_diagnostics_test.go`、`writer_pool_sharded_wake_test.go`、`l2_panic_unlock_test.go` 与测试断言补强，具体验证均为本地验证声明（原始日志未归档）
- 以上结果均为本地验证声明，原始测试/覆盖率/基准/fuzz 日志未归档到仓库（L12）

**2026-12-31 工作树新增实现（历史时点快照，基于 `e24faca`，详见 fix_plan §11.1；2027-01-01 后续完整实施/默认化见 §11）**：PRF-2 启动性能形态诊断（`startup_profile.go`，启动日志 `server performance profile`，字段清单与默认未变）；PRF-1 周期性能门禁 `.github/workflows/performance-periodic.yml` + `.github/scripts/run_perf_gate.py`（10k/20k 默认/pool4 对照、慢消费者矩阵、runner guard/artifact/硬件指纹）、`check_loadtest.py --role client`、慢矩阵 `--write-model {pool,perconn,both}`、nightly awk 加固、CI/release 测试守卫；PF-08 分片独立 wake channel（默认仍关闭）；metricsadmin `callback_metrics`（nil 默认 false，显式 true 才合并）；loadtest `WriterPoolEnabled` 与测试断言补强。**架构实施摘要（本轮）**：PF-11 `connect/clientServer.go` `closingGID` 索引按客户端指针分 16 个 shard（`closingGIDMu` 改 RWMutex 重建屏障，公开 `Clients` 仍单锁兼容，`Clients` 分片未完成）；PF-02 `heartbeat_index.go` add/remove 常规路径 `heartbeatIndexMu` RLock 快照 + 目标 shard 锁、常规 rebuild 锁外构建后写锁 swap（锁序不变）；例外：token 耗尽回退与 compat/兼容集合路径仍持全局写锁；PF-07 `space_async_auth.go`/`space_async.go` 固定 auth worker 池 + 集中超时轮唯一 timer（保留槽位/残留/容量拒绝/单次 settle/FIFO/fail-closed，默认 opt-in 关闭）；PF-12 新增 `client_error_report_wait_timeout_ms`（默认 500、0 归一 500、范围 0 或 1..60000、非法错误码 1054）与 `joinSpace` 仅未注册空间取全局 `unreg.relMu`、已注册按 namespace 顺序取 adapter `relMu`（`DeleteSpace` 未动），并新增 `SetOnBinaryMessage` 原子快路径（`BinaryRouter.Use` 运行期更新/读表为 HEAD 既有、表锁仍 RWMutex，本轮改为绑定发布快路径并补测试；非 nil 快照优先，直接改公开字段会被静默忽略，须统一用 Setter 或先 `SetOnBinaryMessage(nil)` 清快照并重新赋字段才回退）；彻底移除需私有化字段/API 迁移；PF-05 `Registry.TokenInUse` 读锁快路径、零值并发索引初始化、锁外 `RegisteredAt`（多锁域拆分未做）；新增配套单测与 panic 解锁回归，lockgraph 基线 100 节点 / 56 边 / 157 未解析。上述验证仍为本地验证声明（原始日志未归档），不构成外部签核。

**2027-01-01 早期工作树追加实现（历史时点快照，详见 fix_plan §11.1 第 14–19 项，该时点未翻默认/未改公开 API；后续完整实施与默认化见 §11）**：PF-02 `heartbeat_index.go` 对 compat add/remove 实施不可变快照，token 耗尽重建改为 journal 记录 + 锁外构建 + 写锁 swap（默认仍 legacy，新增 `heartbeat_index_lock_split_test.go`）；PF-05 `internal/registry/registry.go` 按固定锁序 `mu -> tokensMu -> resMu` 拆分多锁域（entries/容量/epoch/closed、tokens/nextToken、reservations/nextResSeq 分属三锁，`TokenInUse` 等单锁读快路径，零值初始化/写事务持完整锁，新增 `registry_multilock_test.go`，默认分片仍 0）；PF-08 `writer_pool.go` 仅增 Option A 只读公平性统计（快/慢写次数与累计耗时，新增 `writer_pool_fairness_test.go`，无驱逐/优先级、默认不变）；PF-11 `connect/clientServer.go` `clientIdx` O(1) 快路径 + 外部修改回退线性扫描（公开 `Clients` 形态/API 不变，新增 `connect/clients_index_fastpath_test.go`）；PF-12 新增 opt-in `on_connect_combined_quota`（默认 false，启用后 active+residual 合并为单一 `max_concurrent_on_connect` 配额，新增根包与 internal/config 测试，README 配置表已同步）；PF-09/PF-10 无生产代码改动（logsample 保持单锁，不实施零拷贝/FramePool 自动接入）。lockgraph 随 Registry 多锁域拆分刷新为 100 节点 / 56 边 / 157 未解析（上一轮 98/54/157 为历史）；工作树范围仍为未提交改动，本地验证声明、原始日志未归档。

**§10 时点仍未实施（历史快照；2027-01-01 工作树实施见 §11）**：PF-01 Manager/广播分片与跨成员批量复核；PF-02 完整锁拆分/默认化；PF-03 connect 持锁网络写/慢写策略；PF-04 全局预算分片/共享单次计费默认化；PF-05 默认分片；PF-07 其余异步深化；PF-08 快慢隔离/慢写驱逐；PF-09/PF-10 零拷贝/FramePool 自动接入/日志采样锁深化；PF-11 `Clients` 分片、共享写池/集中时间轮/断线 outbox；PF-12 `callbackCfgMu` 全量移除/字段私有化、OnConnect/OnAuth 超时残留 goroutine/residual 配额隔离、`reportError` 异步策略；PRF-2/3/4/5/6 其余项、默认化决策（全部 NO-GO）、PRF-6c 外部真实环境签核与生产长期 shadow。

**剩余风险**：H1 新增真实 socket 测试依赖墙钟约 2.1s，CI 极慢时可能抖动；connect/ 新增 14 项 unresolved 为保守标记需随锁变更持续复核；默认化/独立签核等架构级事项仍按原计划待评审，不在本轮修复范围。

## 11. 2027-01-01 工作树实施（未提交；用户授权默认化/架构实施）

> 本节为当前最新实现状态，覆盖 §10 中“默认仍 legacy/分片仍 0/未翻默认”的时点记录；历史评审 findings 与验证快照保持原文。所有本地验证均为本地验证声明（原始日志未归档），非外部签核或性能验收。

- **lockgraph**：当前基线 **119 节点 / 103 边 / 197 未解析**（100/56/157、98/54/157、97/53/157 为历史）；退出 `Server.callbackCfgMu`，新增 PF-01/02/03/04/05/08/10/11/12 锁节点；`-check` 通过。
- **PF-01**：spacemanager 32 分片（`Manager.mu` 协调跨空间/反向索引/父子，`spaceShard.mu` 读路径）+ `CheckMembers` 批量复核 + `space_adapter.go`/`space.go` 广播批量复核与版本回退精确路径；新增 pf01 测试。
- **PF-02**：`heartbeat_scan_mode` 空值默认 `index`（显式 `legacy`/`shadow` 可回退），compat add/remove 不可变快照 + token 耗尽重建 journal/锁外 build/写锁 swap；完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布）；P4 旧路径删除按提案判据未执行。
- **PF-03/PF-11**：connect opt-in `WriteEngineMode=single_writer`、`WritePool`/`NewSharedWritePool`、`TimerScheduler`/`NewTimerScheduler`、`ClientsRegistryMode=rcu` 16 分片 RCU 客户端集合（`AddClient`/`RemoveClient`/`SnapshotClients`/`ForEachClient`，公开 `Clients` 兼容投影）、`ReconnectConfig.Outbox` 有界断线 outbox（默认关闭）；后续新增 `AuthGateMode`（`legacy_compat`/`unified_gate`）、`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）、`CloseOwnerIndexMode=owner_token`、`ReconnectSupervisorMode=supervisor`（会话代际 fencing+集中定时器重连）并修复 RCU `AddClient`/公开投影冲突；默认仍 legacy/同步语义；新增 connect 文件/测试。
- **PF-04**：全局预算 16 分片 + 64KiB 批量 credit（精确 limit/守恒/异常语义）；`shared_payload_single_charge` 默认 true（JSON 显式 false 或 Go `shared_payload_legacy_billing=true` 回退），显式 `shared_payload_legacy_billing` 默认 false 优先；默认契约/README 同步。
- **PF-05**：`server_clients_shards` 默认 16（JSON 显式 0/显式 1 回退单分片，Go 零值 0 请用 1），`ws.NewMap` 默认 16 分片（`NewShardedMap(0/1)`/零值单分片）；Registry 固定锁序 `mu -> tokensMu -> resMu` 多锁域、`TokenInUse` 读快路径；新增测试。
- **PF-07**：auth 队列/结果收敛聚合/最小堆超时轮优化；默认 async 广播仍 false。
- **PF-08**：writer_pool 启用时默认新快慢队列/优先级/老化/慢写驱逐（内部 `legacyPolicy` 旧 FIFO 回退；公开配置不暴露），`writer_pool_enabled` 默认仍 false；新增 pf08/fairness/faultinject/activeMu 测试。
- **PF-09/PF-10**：protocol 新增 `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`，FramePool 来源跟踪/防重复 Put，logsample 16 分片锁；新增基准/测试；**默认 API 自动接入未启用**，安全拷贝边界保持。
- **PF-12**：移除/私有化 `Server.callbackCfgMu` 与公开 `OnBinaryMessage` 字段，`SetOnBinaryMessage`/`BinaryRouter` 唯一路径（全仓 Go 引用迁移）；`on_connect_combined_quota` 默认开启（JSON false 或 Go `on_connect_combined_quota_legacy=true` 回退旧分开检查）；新增 `client_error_report_mode` 默认 sync、显式 async 复用服务端有界错误队列；`client_error_report_wait_timeout_ms` 默认 500。
- **PF-02 后续 Option C**：新增独立 `heartbeatCompatMu` 与 compat 不可变 COW 快照，`heartbeatPublished` 原子成对发布 idx/compat/generation/epoch；token 耗尽/rebuild/journal/rearm/drop/fallback 保留；新增 `heartbeat_index_split_publication_test.go`；P4 旧路径删除按提案判据未执行。
- **根包写引擎 P2**：新增 `write_engine.go` 能力矩阵与 `writeDrainRequest`/`drainWriteQueue`/`writeQueuedItem`/`reportWriteFailure`/`discardQueuedMessage`/`convergeWriterExit`/`ensureWriterStarted` 统一 legacy/per-conn 与 writer_pool 排空/结算/关闭/lease/错误核心；`writer_pool_enabled` 默认仍 false；新增 `write_engine_p2_test.go`/`write_engine_p2_faultinject_test.go`。
- **Round6 A1–A7**：A1 单轨决策文档；A2 `internal/protocol/negotiation.go` 共享协商状态机 + `internal/config.ValidateProtocolConfig` 并修复 connect `protocolErr`/畸形帧阈值/错误码与根包不一致；A3 `serverHooks/clientHooks/spaceHooks` 收敛测试注入；A4 删除 `registrationTokenSeq`、`registryEpoch`→`registry.Epoch()`/`legacyRegistryEpoch`、`pendingConns`→`registry.Pending()`/`legacyPendingConns`、生产 stop 状态收敛 `stopState`（测试 `stopCompat` 保留）、`state/lifecycle` 共享原子存储、公开 Client 身份字段只读同步点；A5 `space_adapter.go` 删除 5 张重复表（仅留 spaces/merged index/memberClients 与失效规则）、未注册空间不再取全局 `unreg.relMu`、`shadow_diff.go` 移至测试文件；A6 lockgraph 扫描器别名/闭包/helper 摘要、Map/MapBuffer/atomic 摘要表、may-held 边与 unresolved、豁免 reason/owner/deadline、unresolved 默认失败/趋势，releasecheck 校验 5 份权威文档 lockgraph 数字；A7 `state_ownership_external_test.go` 公共契约测试。
- **PRF-6c 模板 §4.6**：已补生产/预发长期 shadow 与灰度清单/指标/判定/回滚/归档；外部项仍 NOT EXECUTED。
- **仍未实施/未启用/外部项**：PF-09/10 FramePool 默认自动接入/默认 DecodeFrame view（安全拷贝边界保持）；P4 旧路径删除按提案判据未执行；connect 新能力默认仍 legacy/同步；`writer_pool_enabled`/`space_broadcast_async_enabled`/`log_sample_enabled`/`callback_control_enabled`/`stop_notify_mode`/`SendQueue.Enabled`/默认 Prometheus 扩展导出仍关闭/opt-in；PRF-6c 外部真实签核（独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字）保持 NOT EXECUTED，不伪造 PASS/对外 SLA；范围外四项不变。
