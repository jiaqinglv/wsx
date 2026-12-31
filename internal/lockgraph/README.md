# internal/lockgraph

纯 Go 标准库 AST 锁节点/锁边检查库，配套命令 `scripts/lockgraph/main.go`。

## 当前基线（2026-12-31，L6 修复后，connect/ 已纳入扫描）

- 基线文件 `docs/design/lock_graph.json`：**97 节点 / 53 边 / 157 未解析**（其中新增 connect/ 17 节点 / 11 边 / 14 未解析）；`Server` 锁域已拆为私有 `serverMutex`（clients/registry/pending 域）+ `spacesMu` + `heartbeatIndexMu` + `addrMu` + `callbackCfgMu`（保留 `serverLock()`/`fallbackServerMutex` 兼容；对应测试 `server_lock_split_test.go`）。
- `connect/` 已纳入默认递归扫描：覆盖 `ClientConnect` 的 `rwMutex`/`sendMutex`/`callbackMu`/`eventMu`/`reportMu`/`asyncErrMu` 等、`ReconnectClient` 的 `mu`/`notifyMu`/`reportMu`、`WebSocketClientServer` 的 `mu`/`RWMutex`/`closeWorkerMu`/`closingGIDMu`（锁序 `mu -> RWMutex -> closingGIDMu`、`mu -> closeWorkerMu`）以及 `sendQueue.mu -> sendMutex -> rwMutex` 等实际观测边；新增 14 项 unresolved 均为跨函数/接口方法/回调保守标记（如 `conn.WriteMessage`、`sync.Once.Do(finish)`、`handler(et, err)`），已登记基线供人工复核。
- CI（`.github/workflows/ci.yml`）与发布门禁运行 `-check`；本地 `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` 必须通过；刷新基线后需同时跑 `go test ./internal/lockgraph ./scripts/...` 与全量门禁，避免未登记/反向边/未解析项。
- 与 `scripts/releasecheck/main.go` 的分工：releasecheck 只校验基线 JSON 可解析与文档基线一致性，锁图语义检查由本工具独立执行。

## 用法

```sh
# 生成/刷新基线（默认扫描根包 + internal/ + connect/ 非 _test.go 文件）
go run scripts/lockgraph/main.go -baseline docs/design/lock_graph.json

# 校验：未登记节点/边/未解析项、反向边（违反 order 外->内顺序）、环、过期基线项
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json

# 指定根目录
go run scripts/lockgraph/main.go -root . -check -baseline docs/design/lock_graph.json

# 当前仓库基线校验（当前为 97 节点/53 边/157 未解析）
go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
```

## 基线字段

- `order`: 外 -> 内拓扑顺序；边 `From -> To` 要求 `rank(From) < rank(To)`，否则报 `reverse_edge`。
- `nodes` / `edges` / `unresolved`: 当前观察到的锁节点、嵌套锁边、未解析表达式。
- `exemptions`: 可配置豁免（必须填写 `reason`）：
  - `{"kind":"edge","from":"A","to":"B","reason":"..."}`：豁免指定边（未登记/反向/环）。
  - `{"kind":"node","id":"Type.Field","reason":"..."}`：豁免节点未登记/过期。
  - `{"kind":"unresolved","file":"x.go","function":"T.F","expr":"...","reason":"..."}`：
    按非空字段匹配豁免未解析项。
  - 生成基线时会保留已有 `exemptions`；不要用豁免掩盖真实反向边，建议先修复或记录原因。

## 识别范围与限制

- 识别 `sync.Mutex`/`sync.RWMutex`（含指针）字段锁、包级锁、局部/参数锁。
- 支持常见锁辅助方法（如 `serverLock()`/`spaceLock()`）与局部别名（`lock := ...`）、
  类型/字段推断（含分片 `shards[i].mu`）、分支/循环状态合并、`TryLock` 条件、
  `defer Unlock` 语义；`go`/`defer Lock` 与无法解析表达式记入 `unresolved`。
- 仅做同函数内词法/控制流嵌套分析，不跟踪跨函数/跨包调用链或回调内锁获取
  （如 `lockRelation()` 返回解锁函数、`sync.Once.Do` 回调等）；此类复杂模式可能
  不产生边，后续可按需扩展或补充人工登记。
