# v2 迁移与回滚复核清单（2026-12-27，2026-12-28 本地复跑更新）

> 状态：**本地复核/核对清单（未签核）**。本文汇总仓库现有迁移/回滚资产、回滚开关与本地核对命令，区分“本地已有验证记录/本轮文档核对”与“仍需正式评审签核”的项。**2026-12-28 已在基线 commit `508eafd`（go1.27.5-X:nodwarf5 linux/amd64，Intel N100）本地复跑 §3 全部可执行命令，退出码均为 0、全部通过；其中 §3.3 的旧实现代码回滚演练（临时恢复 `Range` 为 `SnapshotInto(nil)`）按只读约束未执行，仅运行了文档基准命令并通过；§3.4 的 `TestPayloadLeaseFramepoolTerminalPaths` 实际位于 `internal/framepool`（不在根包），已单独运行通过。本文不构成批准或正式签核，也不声明已具备发布条件。** 正式发布签核记录已有 `docs/design/release_signoff_v2.1.0.md`（历史 `v2.0.0` 已由 `v2.1.0` 取代/记录），但其中的外部项（`ubuntu-latest` 正式基线、生产 shadow、mTLS/SNI 部署侧长稳、正式独立评审签核）仍如实为未完成/待办。
>
> 基线：代码基线 `508eafd`（2026-12-28 本地复跑）；基准基线见 `testdata/bench/1.26.12-linux-amd64-wsx.txt`（对应 `go.mod` Go 1.26.12，仍为 N100 本地基线，非 `ubuntu-latest` 正式基线）。历史本地演练结果引用自 `defaultization_evidence.md` §6、`p6_profiling.md` §9 与 `CHANGELOG.md` 记录。

## 1. 现有迁移/回滚资产

| 资产 | 内容 | 覆盖范围/限制 |
|---|---|---|
| [`v2_breaking_changes.md`](v2_breaking_changes.md) | V2-1..V2-13 破坏性变更清单与当前状态（§1）、默认/兼容边界（§2）、v1/v2 兼容矩阵（§3）、切换方式与回滚流程（§4）、B23 发布门禁与残余清单（§5） | 编译期/行为破坏性变更（字段/锁私有化、live Map 收紧、connect 私有化、gin/Kratos 移除、旧 Pool API/`SetTask` 移除、SpaceManager 单源、`RemoteAddr`/`Endpoint` 规范化）不能同 API 双轨，需回退 v2 提交或 v1 发布标签/分支；V2-5/V2-6 走显式配置回退 |
| [`defaultization_evidence.md`](defaultization_evidence.md) §6（兼 §1–§5） | B22 逐项最终结论、默认值、回滚方式、实际演练命令与结果；根包组合回滚演练命令；`Map.Range` 独立回滚演练记录；继续 opt-in 清单与已默认切换项清单 | 2026-12-24 本地记录：根包组合回滚命令通过（`ok github.com/jiaqinglv/wsx 0.047s`），`Map.Range` 回滚演练后恢复测试/基准通过；仍缺 `ubuntu-latest` CI benchstat、生产长期观测与正式评审签核 |
| [`p6_profiling.md`](../performance/p6_profiling.md) §9（兼 §10） | `Map.Range` 内部有界缓冲复用（`sync.Pool`，上限 16384）实现、前后基准、引用清理/超限丢弃/panic/重入测试、回滚为 `SnapshotInto(nil)` 的操作与演练结果 | 无公开 API/行为/配置变化；可独立 revert；本地短采样非 CI 固定门禁基线 |
| [`CHANGELOG.md`](../../CHANGELOG.md)（v2.0.0 与 Unreleased） | 当前默认与兼容边界、V2 迁移/回滚要点、第五轮 F1–F9 行为迁移提示、B16–B23 实现与门禁摘要、2026-12-27 优化项（含 writer pool 默认 opt-in、配置变更如 `max_concurrent_on_connect=1024`） | 行为迁移提示需随发布评审同步到使用方；`v2.0.0` 标签推送仍属发布执行者操作 |
| [`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §6 | 发布流程可执行签核清单（生产 shadow、mTLS/SNI 长稳、专项 profile、迁移/回滚评审、正式门禁） | 均保持“待办/阻塞正式 signoff”；已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 记录 v2.1.0 本地门禁与豁免（历史 `v2.0.0` 已由 `v2.1.0` 取代/记录），但正式独立评审/外部环境项仍未完成 |

## 2. 回滚开关与操作面

| 类别 | 当前默认 | 回滚方式 | 说明 |
|---|---|---|---|
| 协议 v2（V2-5） | `protocol_version=""`→`"auto"`（优先 v2） | 显式配置 `protocol_version="v1"` | 保留 v1 黄金帧/`0x5753`；`map_legacy_type7_to_sys` 默认 `false` 仅 v1 生效；v1 旧客户端↔auto server 有测试覆盖 |
| 畸形帧（V2-6） | `malformed_frame_policy=""`→`"strict"` | 显式配置 `"default"` 或 `"lenient"` | `"default"` 恢复根包阈值 16 / connect 兼容继续；`"lenient"` 保留宽松路径 |
| 未认证控制帧（V2-7） | `""`/`reject` | 设回 `""` 或 `"reject"` | `allow_ping_pong` 为 opt-in（错误码 1045），默认未启用 |
| TLS/证书热更新（V2-11） | `require_tls=false`、`tls_reload_interval_seconds=0`、未设置自定义 `tls.Config` | 关闭开关/间隔置 0/`tls.Config` 置 nil | 严格 `wss` 默认仍属范围外；回退不改变默认安全基线 |
| 默认关闭的 opt-in 能力（V2-13 等） | `LegacySelfCallDetection=false`（已废弃无行为）、`ExtendedMetrics=false`、`LockSampleEnabled=false`、`SharedPayloadSingleCharge=false`、`SpaceBroadcastAsyncEnabled=false`、`StopNotifyMode=sync`、`StopAdaptiveConcurrency=false`、connect `SendQueue` 禁用、`HeartbeatScanMode=legacy`、`server_clients_shards=0`、`CallbackControlEnabled=false`、`LogSampleEnabled=false`、所有权发送/`FramePool` 未调用、Map/`Server.clients`/Pool 分片 opt-in | 保持默认值或恢复 `false`/零值/默认配额；不调用新 API、`FramePool` 置 nil/零值 | 以 `defaultization_contract_test` 契约断言锁定；真实验证命令见 §3 |
| Writer 池（2026-12-27 优化） | `writer_pool_enabled=false`（默认每连接 writeLoop、不创建池/worker） | 保持/恢复 `writer_pool_enabled=false` 并重启或新建连接 | 不改变协议/公开 API/默认配置；性能模板与独立 driver/长稳复核前继续 opt-in |
| `Map.Range` 内部缓冲复用 | 默认启用（无配置开关） | 恢复 `Range` 为 `SnapshotInto(nil)` 直接分配实现（独立 revert，无 API/配置迁移） | 无公开 API/行为/计费变化；见 `p6_profiling.md` §9 |
| API 破坏性变更（V2-1/2/3/4/8/9/10/12） | 已落地 | 无法同 API 双轨；按 v2 整体回退提交/发布标签，或在 v1 分支/标签修复 | 字段/锁私有化、live Map 快照/`SetClients/SetSpaces` no-op、connect 私有化、根包 gin/Kratos 移除、旧 Pool API/`SetTask` 移除、SpaceManager 单一数据源、`RemoteAddr`/`Endpoint` 规范化、`enable_text_custom` 移除 |
| 脱敏错误安全解包（2026-12-27 修复） | `redactedError.Unwrap` 返回不可继续解包的脱敏代理，`Is/As` 分类匹配保留 | 无配置开关；回退需整体回退该小改动并接受原解包泄露风险 | 调用方不要把 `errors.As` 取出的底层具体错误原文直接写入日志（文档约束，非开关项） |

## 3. 本地核对清单与命令（建议复跑）

> 以下命令均为只读/本地测试或门禁检查；2026-12-28 已在基线 commit `508eafd` 按只读约束复跑 §3 全部可执行命令，退出码均为 0、全部通过（详见 §4）。其中 §3.3 旧实现临时回退的代码改动演练未执行，仅运行了基准命令并通过。

### 3.1 默认值与 opt-in 契约

```bash
# 全量默认关闭/默认边界契约（V2-5/V2-6 默认可见其中断言）
go test -count=1 -run '^TestDefaultizationContract' .

# 根包组合回滚演练（完整命令见 defaultization_evidence.md §6）
GIN_MODE=release go test -count=1 -run '^(TestDefaultizationContract.*|TestStopNotifySyncDefaultStatsAndPanicCount|TestStopNotifyConfigValidationAndDefaults|TestStopAdaptiveConcurrencyBoundsActualWorkers|TestStopNotifyAsyncCloseBasicAndPanic|TestCallbackControlStatsDisabledDefault|TestCallbackControlInboundCallbacksEnabled|TestRootLogSampleConfigWrapAndDetection|TestSpaceBroadcastAsyncDisabledNoGoroutinesAndStatsZero|TestSpaceBroadcastAsyncAuthChangedAfterSnapshot|TestHeartbeatScanConfigValidateAndDefaults|TestHeartbeatShadowMismatchFallbackAndReload|TestHeartbeatIndexCompatAndHelperBranches|TestRound2MalformedFrameReportsAndCloses|TestMalformedFramePolicies|TestServerRequireTLSRejectsPlaintextUpgrade|TestMembershipShadowPrecheck|TestActiveCallbacksLocklessCount|TestPublicMapBufferExternalUsage|TestSpaceOwnedBroadcastSharedPayload)$' .

# Writer 池默认关闭/配置默认/关闭路径零池
go test -count=1 -run '^(TestWriterPoolConfigDefaultsValidateCloneAndREADME|TestWriterPoolDisabledDefaultPathNoScheduler|TestWriterPoolLifecycleDefaultOffPerConnWritersZeroPoolAndStats)$' .

# 已废弃兼容字段无行为
go test -count=1 -run '^TestLegacySelfCallDetection' ./internal/pkg/pool
```

### 3.2 协议/畸形帧/connect 回退

```bash
go test -count=1 -run '^TestProtocolDefaultE2E' .
go test -count=1 -run '^TestMalformedFramePolicies$' .
go test -count=1 ./internal/protocol
go test -count=1 ./connect
```

### 3.3 `Map.Range` 独立回滚演练

```bash
go test -count=1 ./internal/pkg/concurrentmap
go test -race -count=1 ./internal/pkg/concurrentmap
go test -cover ./internal/pkg/concurrentmap

# 临时恢复 Range 为 SnapshotInto(nil) 旧实现后对比（再恢复优化实现）
GOMAXPROCS=4 go test -run '^$' -bench 'BenchmarkMapBufferRange/n=1000/Map.Range$' -benchmem -benchtime=100ms -count=3 ./internal/pkg/concurrentmap
```

> 2026-12-28 本地复跑：普通测试、`-race` 与覆盖率（**100.0%**）均通过；基准命令通过（`Map.Range/n=1000` 3 次均 0 allocs/op）。**“临时恢复 `Range` 为 `SnapshotInto(nil)` 旧实现”的代码改动演练按只读约束未执行**，仅运行了上述基准命令，未做新旧实现对比。

### 3.4 所有权发送/帧池与 TLS opt-in 回滚核对

```bash
GIN_MODE=release go test -count=1 -run '^(TestOwnedSendFramePoolBoundedNoEarlyReuse|TestOwnedSendWrappersAndServerSync|TestOwnedPayloadHelpersAndFramePool|TestPayloadLeaseFramepoolTerminalPaths)$' .
GIN_MODE=release go test -count=1 -run '^(TestTLSReloadKeepsRequireTLSSemantics|TestTLSReloadSlotHelpersAndDefaultOff|TestServerRequireTLSRejectsPlaintextUpgrade)$' .
```

> 2026-12-28 本地复跑：根包命令匹配并通过 3 个测试（`TestOwnedPayloadHelpersAndFramePool`、`TestOwnedSendWrappersAndServerSync`、`TestOwnedSendFramePoolBoundedNoEarlyReuse`），TLS 3 个测试通过。**补充：`TestPayloadLeaseFramepoolTerminalPaths` 位于 `internal/framepool`（`lease_integration_test.go`）而非根包，根包模式会静默跳过；已通过 `go test -count=1 -run '^TestPayloadLeaseFramepoolTerminalPaths$' ./internal/framepool` 单独运行并通过。**

### 3.5 静态与发布门禁

```bash
gofmt -l .
go vet ./...
git diff --check
go run scripts/releasecheck/main.go
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
```

## 4. 本地已核对 vs 仍需正式评审签核

| 项目 | 当前状态 | 说明 |
|---|---|---|
| 迁移/回滚文档资产与链接一致性 | **本地已核对（2026-12-27 文档核对；2026-12-28 复跑通过）** | 已交叉核对 `v2_breaking_changes.md`、`defaultization_evidence.md` §6、`p6_profiling.md` §9、`CHANGELOG.md` 与 `post_v2_release_readiness_2026-12-27.md`；修正过期的 writer pool P3/pool8/慢消费者/关闭类写错误状态与 141/143、旧 HEAD 引用；新增本文并由 `docs/README.md` 索引；2026-12-28 复跑 `releasecheck`/`lockgraph -check` 均 OK |
| 默认关闭与组合回滚本地演练 | **本地已复跑通过（2026-12-28）** | §3.1（默认契约/根包组合回滚/Writer 池默认关闭/废弃字段）、§3.2（协议 v1/畸形帧/`internal/protocol`/`connect`）、§3.4（所有权发送/帧池与 TLS opt-in）、§3.5（gofmt/vet/diff check/releasecheck/lockgraph）退出码均为 0；§3.3 `Map.Range` 普通测试/`-race`/覆盖率（100.0%）/基准命令通过，但“临时恢复旧实现”代码演练按只读约束未执行；`defaultization_evidence.md` §6 2026-12-24 记录保留作历史参考 |
| `Map.Range` 无行为变化与可独立回退 | **本地已复跑验证（2026-12-28）** | 公开 API/并发/panic/重入语义不变；`internal/pkg/concurrentmap` 2026-12-28 复跑覆盖率 100.0%、`-race` 通过、基准 0 allocs/op；旧实现回退对比演练未执行（只读约束）；无配置开关，回退为代码 revert |
| Writer 池默认关闭与开关回退 | **本地已有契约/测试记录（2026-12-28 复跑通过）** | `writer_pool_enabled=false` 默认路径不创建池/worker；配置校验/默认/关闭路径测试存在且 2026-12-28 复跑通过；全部性能收益与容量证据（P3 50k pool4、pool8 10k/20k、慢消费者 3/3 + 压力 2/2）不等于默认启用批准，仍保持 opt-in |
| v1 wire/畸形帧/未认证控制帧/TLS 配置回退 | **已有测试与本地复跑记录（2026-12-28）** | `TestProtocolDefaultE2E`（显式 v1、默认 v2 E2E）、`TestMalformedFramePolicies`、`TestServerRequireTLSRejectsPlaintextUpgrade`、`internal/protocol` 与 `connect` 全量测试在 2026-12-28 复跑中全部通过 |
| API 破坏性变更迁移与回退边界 | **文档已明确，评审待确认** | 编译期/行为变更不可同 API 双轨；需评审确认“整体回退 v2 提交或 v1 标签/分支”的发布操作路径与使用方迁移窗口 |
| 正式迁移/回滚评审记录 | **待办（正式独立评审仍未完成）** | 已有 [`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) 记录 v2.1.0 本地门禁与已知残余/豁免（历史 `v2.0.0` 已由 `v2.1.0` 取代/记录），但缺独立评审人/日期/逐项迁移回滚结论与豁免确认；本文不代替正式评审 |
| 固定环境 `ubuntu-latest` benchstat 基线来源 | **待办（阻塞正式 signoff）** | 当前 go.mod Go 1.26.12 基线文件为 `testdata/bench/1.26.12-linux-amd64-wsx.txt`（N100 本地基线），结构兼容但非 `ubuntu-latest` 正式环境；`ubuntu-latest` 正式基线仍未完成，需在干净发布 commit 真实重生成（不伪造） |
| 生产长期 shadow 与 mTLS/SNI 部署侧长稳 | **待办（阻塞正式 signoff）** | 仅有本地短采样/矩阵测试；见 `post_v2_release_readiness_2026-12-27.md` §6 |
| 剩余风险接受（opt-in 保持关闭、`StopNotifyDropped` 收尾现象、`errors.As` 原文日志约束、writer 池完整 5–10% 慢消费者矩阵/长稳） | **待评审确认/记录豁免** | 相关问题已记录、未掩盖；是否可带风险发布需正式评审明确 |
| 发布门禁全绿与 `v2.0.0` 标签推送 | **CI 已全绿；标签推送仍待发布执行者操作** | CI run `52328910217` 9/9 job 通过（含覆盖率/泄漏/漏洞/bench/faultinject），`releasecheck`、lockgraph `-check` 通过；`ubuntu-latest` 正式 benchstat 基线与正式签核仍待办；标签推送由发布执行者操作 |

**结论**：迁移/回滚资产主体齐全，§3 可执行命令已于 2026-12-28 在基线 commit `508eafd` 本地复跑全部通过（§3.3 旧实现代码回滚演练按只读约束未执行，仅基准命令通过；`TestPayloadLeaseFramepoolTerminalPaths` 已补充在 `internal/framepool` 单独通过）；**CI run `52328910217` 已全绿、本地 §3 核对已通过；正式独立评审签核（`release_signoff_v2.1.0.md` 仅记录本地门禁与豁免）、`ubuntu-latest` 正式基线（当前 `1.26.12-linux-amd64-wsx.txt` 仍为 N100 本地基线）、生产 shadow 与 mTLS/SNI 部署长稳仍为待办，当前不具备正式 release signoff 结论。**
