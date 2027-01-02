# internal/lockgraph

纯 Go 标准库 AST 锁节点/锁边检查库，配套命令 `scripts/lockgraph/main.go`。

## 当前基线（2027-01-01 工作树后续实施，未提交）

- 基线文件 `docs/design/lock_graph.json`：**119 节点 / 103 边 / 203 未解析**（相对 HEAD `e24faca` 的 97 节点 / 53 边 / 157 未解析新增 23 个节点、移除 1 个节点，新增 96 条边、移除 46 条边（净 +50 条边）；历史值：107 节点 / 59 边 / 158 未解析、100 节点 / 56 边 / 157 未解析、PF-11 `closingGID` 分片后 98 节点 / 54 边 / 157 未解析、L6 纳入 connect/ 时 97 节点 / 53 边 / 157 未解析、v2.2.1 基线 80 节点 / 42 边 / 143 未解析，均仅作历史追溯）。
- 相对 HEAD 新增锁节点（以基线 JSON 实际列表为准）：`Server.heartbeatCompatMu`（PF-02 Option C 独立 compat 锁域/COW 快照）；`connect.ClientConnect.engineWriteMu`；`connect.closeOwnerTokenIndex.mu`（`CloseOwnerIndexMode=owner_token`）；`connect.SharedWritePool.mu`、`connect.TimerScheduler.mu`、`connect.disconnectOutbox.mu`；`connect.clientRegistryShard.mu`、`connect.closingGIDShard.mu`（RCU 16 分片客户端集合 / closingGID 分片）；`internal.logsample.sampleShard.mu`（16 分片）；`internal.registry.Registry.tokensMu`/`resMu`（PF-05 固定锁序 `mu -> tokensMu -> resMu`）；`internal.serverstate.Metrics.budgetMu`（PF-04 16 分片/64KiB 批量预算）；`internal.spacemanager.spaceShard.mu`（PF-01 32 分片）；`writerPoolScheduler.activeMu`（PF-08）；协议每连接解码/编码本地锁 `internal.protocol.ConnDecodeInbound.local.mu`、`ConnDecodeUnlockedAuto.local.mu`、`ConnEncodeFrame.local.mu`、`ConnEncodeJSONFrame.local.mu`、`ConnLockAutoInbound.local.mu`、`ConnLockedState.local.mu`、`ConnOutboundVersion.local.mu`、`ConnValidateOutboundFrame.local.mu`、`lockAutoInbound.local.mu`（Round6 A2 共享协商/每连接锁状态）。移除 `Server.callbackCfgMu`（PF-12 已私有化/移除字段）。`Server` 锁域为私有 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `heartbeatCompatMu` + `addrMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容；对应测试 `server_lock_split_test.go`）。
- `connect/` 已纳入默认递归扫描：覆盖 `ClientConnect` 的 `rwMutex`/`sendMutex`/`engineWriteMu`/`callbackMu`/`eventMu`/`reportMu`/`asyncErrMu` 等、`ReconnectClient` 的 `mu`/`notifyMu`/`reportMu`、`WebSocketClientServer` 的 `mu`/`RWMutex`/`closeWorkerMu`/`closingGIDMu`/`closeOwnerTokenIndex.mu`/`closingGIDShard.mu`/`clientRegistryShard.mu`、`sendQueue.mu -> write engine` 及共享写池/定时器/断线 outbox 等实际观测边。`unresolved` 为跨函数/接口/回调/泛型/闭包等保守标记（L6 纳入 connect/ 时新增 14 项为历史快照；当前共 197 项，随扫描器摘要能力增强与新增协议/写路径代码增长），已登记基线供人工复核，不代表已解析锁边。
- A6 增强说明：扫描器支持别名/闭包/helper 固定点摘要、内置 `Map`/`MapBuffer`/原子类型摘要表、may-held 分支持锁传播（未知调用记 `unresolved`）；`-check` 新增 unresolved 默认失败（`unregistered_unresolved`，除非命中显式豁免）、unresolved 豁免必填 `reason`/`owner`/`deadline`（`YYYY-MM-DD`，缺失/格式错报 `invalid_exemption`、过期报 `expired_exemption`）与 unresolved 趋势输出（当前/基线/新增/移除，CI 写入 job summary）；豁免不应用于掩盖真实反向边/环。
- CI（`.github/workflows/ci.yml`）与发布门禁运行 `-check`；本地 `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` 必须通过；刷新基线后需同时跑 `go test ./internal/lockgraph ./scripts/...` 与全量门禁，避免未登记/反向边/未解析项。
- 与 `scripts/releasecheck/main.go` 的分工：releasecheck 校验基线 JSON 可解析、文档基线 commit 一致性，并读取 `docs/design/lock_graph.json` 校验 `README.md`/`docs/README.md`/`internal/lockgraph/README.md`/`docs/design/state_ownership_refactor_plan.md`/`docs/design/v2_breaking_changes.md` 中的当前 lockgraph 节点/边/未解析数字（明确标注历史/上一轮/当时/审查时点的三元组跳过，缺失非历史三元组也失败）；锁图语义检查由本工具独立执行。

## 用法

```sh
# 生成/刷新基线（默认扫描根包 + internal/ + connect/ 非 _test.go 文件）
go run scripts/lockgraph/main.go -baseline docs/design/lock_graph.json

# 校验：未登记节点/边/未解析项、反向边（违反 order 外->内顺序）、环、过期基线项
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json

# 指定根目录
go run scripts/lockgraph/main.go -root . -check -baseline docs/design/lock_graph.json

# 当前仓库基线校验（当前为 119 节点/103 边/203 未解析）
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
```

## 基线字段

- `order`: 外 -> 内拓扑顺序；边 `From -> To` 要求 `rank(From) < rank(To)`，否则报 `reverse_edge`。
- `nodes` / `edges` / `unresolved`: 当前观察到的锁节点、嵌套锁边、未解析表达式。
- `exemptions`: 可配置豁免（必须填写 `reason`）：
  - `{"kind":"edge","from":"A","to":"B","reason":"..."}`：豁免指定边（未登记/反向/环）。
  - `{"kind":"node","id":"Type.Field","reason":"..."}`：豁免节点未登记/过期。
  - `{"kind":"unresolved","file":"x.go","function":"T.F","expr":"...","reason":"...","owner":"team","deadline":"2027-12-31"}`：
    按非空字段匹配豁免未解析项；`unresolved` 豁免必须显式填写 `reason`、`owner` 与
    `deadline`（`YYYY-MM-DD`），缺失/格式错误报 `invalid_exemption`，过期报 `expired_exemption`。
    新增 unresolved 默认报 `unregistered_unresolved` 失败，除非命中未过期显式豁免。
  - 生成基线时会保留已有 `exemptions`；不要用豁免掩盖真实反向边，建议先修复或记录原因。
- `-check` 输出 unresolved 趋势（当前/基线/新增/移除），CI 将输出写入 job summary；
  基线 JSON 字段向后兼容，旧基线无需新增字段即可解析。

## 识别范围与限制

- 识别 `sync.Mutex`/`sync.RWMutex`（含指针）字段锁、包级锁、局部/参数锁。
- 支持常见锁辅助方法（如 `serverLock()`/`spaceLock()`）与局部锁变量/别名链
  （`lock := ...`、`alias := lock`、`&local`）、类型/字段推断（含分片 `shards[i].mu`）、
  分支/循环状态合并、`TryLock` 条件、`defer Unlock` 语义；`go`/`defer Lock` 与无法
  解析表达式记入 `unresolved`。
- 同包 helper 摘要支持多层/前向调用传播（固定点迭代），并内置已知 owner 方法锁
  摘要表（泛型 `Map`/`MapBuffer` 的 Get/Set/Del/Len/Range 等、`WaitGroup`、原子类型
  与 `error`/`Time` 常用无外部锁方法）。
- may-held 分支（仅分支内可能持锁、确定持锁集为空）下仍传播已解析调用锁边，并对
  持锁时的未知调用记录 `unresolved`（不再被 `must` 集合静默跳过），以可解析覆盖率
  与新增未解析趋势评估盲区，而非要求未解析数单调下降。
- 跨包业务方法/接口/回调（如 `sync.Once.Do`、接口 `handler(...)`、闭包变量调用）
  仍保守记录 `unresolved`；此类模式需人工复核或在基线中显式豁免登记。
