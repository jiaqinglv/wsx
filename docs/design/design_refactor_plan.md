# WebSocket 模块设计修改方案

> **当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成）**：本方案 Phase 0–5 及后续 P0–P8 规划的可实施项已由 B1–B23 收尾完成：Server 生命周期/Start/Stop 分离、每连接读写模型与有界发送队列、默认安全策略（默认认证拒绝/同源 Origin/大小与超时限制/可信代理）、统一错误模型与配置校验、SpaceManager 单一数据源（`internal/spacemanager.Manager`，B20 S2）、公共字段/锁私有化与 live Map 收紧（B20）、协议 v2/Codec/Legacy 与 V2-5 默认 `protocol_version="auto"`/V2-6 默认 `malformed_frame_policy="strict"`（B21/B22，显式 `v1`/`default`/`lenient` 回退保留）、V2-7 `unauth_control_frame_policy` 默认 reject + opt-in `allow_ping_pong`（错误码 1045）、V2-8 `RemoteAddr`/`EndpointForRequest` 规范化、V2-10 gin/Kratos 根包公开类型与依赖移除、V2-11 TLS 热更新 opt-in + mTLS/SNI 扩展矩阵、V2-12 旧 Pool API/运行期 `SetTask` 移除已完成；状态归属 owner（`OutboxQueue`、`serverstate.Lifecycle/StopState/StopProgress/Metrics`、`broadcaststate.Hub`、`clientstate.ConnState/Identity`、`registry`、`spacemanager`）与 `ServerMutex` 拆锁完成；日志采样/限流（`internal/logsample`/`internal/lograte`）、traceparent、Prometheus（含 `Histogram`）、Pool 锁采样已接入；NOTICE 定稿、lockgraph 当时 100 节点 / 56 边 / 157 未解析（历史；当前 2027-01-01 工作树 119 节点 / 103 边 / 197 未解析；2026-12-24 当时为 76/41/143）、`scripts/releasecheck` OK。待办/发布流程项（不限于范围外四项）：`Server.Task` 接入评估、`LegacySelfCallDetection` 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff；范围外四项为服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单。下文第 9–22 节保留历史阶段记录，冲突处以本块、[`v2_breaking_changes.md`](v2_breaking_changes.md)、[`remaining_batches_blockers.md`](remaining_batches_blockers.md) 与 [`unfrozen_plans_replan.md`](unfrozen_plans_replan.md) 为准。

## 1. 背景

当前模块已完成基础缺陷修复，并迁移至 Kratos v3，但整体设计仍存在结构性问题，主要集中在：

- Server 构造即启动、生命周期与心跳/监听耦合（`server.go`）
- 长连接接收/心跳循环占用任务池 worker，连接规模受池大小限制（`client.go`、`server.go`）
- 客户端/服务端大量状态与锁指针导出，并发安全依赖调用方自律（`client.go`、`server.go`）
- 空间成员关系曾在客户端空间表与空间成员表（对应字段已私有化，经 `Client.GetSpaces()`/`Space.GetClients()` 访问）双写，父子空间约束分散（`space.go`；该历史问题已由 B20 S2 `internal/spacemanager.Manager` 单一数据源移除双写与包级 `spaceRelationMu` 解决）
- 同步发送无队列与写超时，广播逐客户端重复序列化（`space.go`）
- 默认安全策略宽松，消息大小/读超时/连接限制缺失
- 错误码、回调、日志、传输适配与依赖分层不一致
- 缺乏可测试性与并发/协议边界测试

本方案用于指导后续分阶段重构，优先解决生命周期、并发模型与状态归属问题，再处理协议/API/依赖细节。

## 2. 目标与非目标

### 目标

1. 明确 Server/Client 生命周期状态机，构造不启动网络，Start/Stop 幂等且可优雅关闭。
2. 每连接独立读写模型，发送具备有界队列、写超时和慢消费者策略；广播编码一次复用。
3. 公共状态私有化，提供受控读写方法；用户回调在无锁状态下调用并明确并发约定。
4. 空间成员关系单一数据源，空间、父子关系、认证回调与生命周期规则集中管理。
5. 错误模型统一，消除静默失败和语义不一致。
6. 默认安全策略收紧：来源校验、鉴权超时、消息大小上限、读写/空闲超时、可信代理。
7. 依赖分层清晰：核心包不依赖 gin，任务调度抽接口，统一 Kratos v3，避免双版本日志/依赖割裂。
8. 建立单元、竞态、模糊、集成与基准测试体系，支持注入 listener/logger/clock。

### 非目标

- 本期不引入集群/多节点路由、消息持久化、离线消息与分布式会话。
- 不强制引入 TLS 证书管理，仅提供配置与接入点。
- 不在第一阶段完全替换外部二进制协议；协议 v2 作为可协商演进项。

## 3. 设计原则

- 构造无副作用，依赖显式注入。
- 状态私有、行为受控；锁不导出，公开 API 不暴露内部 map/锁/连接对象。
- 回调不持锁执行；锁顺序单一且文档化。
- 长生命周期循环使用独立 goroutine，不占用任务池；任务池只处理短任务或显式异步派发。
- 单一数据源；避免镜像状态手工同步。
- 失败显式返回错误，不 panic、不静默吞错；默认拒绝不安全配置。
- 分阶段兼容：低风险修复先行，破坏性 API 通过版本/适配层迁移。

## 4. 目标架构设计

### 4.1 Server 生命周期

目标状态机：`Created -> Starting -> Running -> Stopping -> Stopped`。

建议接口：

```go
func NewServer(cfg Config, opts ...Option) (*Server, error)

func (s *Server) Start(ctx context.Context) error
func (s *Server) Stop(ctx context.Context) error
```

设计要点：

- `NewServer` 仅构造对象、校验配置、初始化依赖，不监听端口、不改全局日志。
- `Option` 注入：`WithLogger(*slog.Logger)`、`WithListener(Listener)`、`WithOriginChecker(...)`、`WithHandlers(...)`、`WithClock(...)`、`WithTaskDispatcher(...)`、`WithSendQueue(...)`、`WithReadLimit(...)`、`WithIdleTimeout(...)`。
- `Start` 启动 HTTP 监听与心跳，失败返回错误；重复调用返回明确状态错误或幂等成功。
- `Stop` 支持 context 超时；依次停止接入、关闭/排空客户端、等待 goroutine（WaitGroup）、停止心跳、释放任务池；可重复调用。
- HTTP/gin 适配放在独立适配层（如 `adapter/ginhttp` 或 `transport/http`），核心包只依赖标准库与必要协议库。

### 4.2 客户端与连接模型

```go
type Client struct {
    // 私有：id, name, status, auth, conn, server, spaces 引用等
}

func (c *Client) ID() int64
func (c *Client) Snapshot() ClientSnapshot
func (c *Client) SetName(string) error
func (c *Client) MarkAuthenticated(user any) error
func (c *Client) Send(frame Frame) error
func (c *Client) Close(reason error) error
```

设计要点：

- 每连接一个读 goroutine + 一个写 goroutine；`Send` 将消息写入有界发送队列（容量可配置）。
- 写 goroutine 负责 `WriteMessage` + 写超时；队列满时按策略处理：阻塞至超时 / 丢弃 / 关闭慢连接。
- `Close` 使用原子/CAS 状态迁移，保证只执行一次清理：关闭底层连接、注销 Server、退出空间、停止心跳/读写协程，锁外触发回调。
- 心跳/空闲检测由 Server 生命周期或连接独立 timer 驱动，支持注入时钟便于测试；未认证连接拥有独立超时，不依赖业务心跳开关。
- 回调调用约定：在无锁状态调用；所有用户回调必须非阻塞/快速返回（回调内部阻塞、死锁、耗时由使用方负责，框架不承诺强制终止）；如需耗时处理由使用方显式提交到业务队列/独立 goroutine；所有回调注明并发调用范围（文档 + 测试）。
- 读侧设置 `SetReadLimit`，限制单帧最大字节数。

### 4.3 空间与成员关系

引入单一成员协调者 `SpaceManager`（或 `Registry`）：

- `SpaceManager` 拥有 `spaces` 与成员映射；`Client` 只保存引用/受控视图，不再暴露/手工同步第二份 `Spaces` map。
- `Space` 的客户端集合私有，外部仅通过 `SendAll/Send/GetClients/Members` 等方法访问。
- 接口草案：

```go
func (m *SpaceManager) CreateSpace(name string, opts SpaceOptions) (*Space, error)
func (m *SpaceManager) DeleteSpace(name string) error
func (m *SpaceManager) Join(c *Client, spaceName string) error
func (m *SpaceManager) Leave(c *Client, spaceName string) error
func (m *SpaceManager) Move/Exit...
func (s *Space) Broadcast(ctx context.Context, msg Frame) BroadcastResult
```

设计要点：

- 空间名称唯一性、空名校验、父子关系规则集中处理；创建子空间时校验父空间存在且无环、同属一个 Server。
- 明确父子空间退出语义：默认父子成员关系相互独立；若需要级联需显式选项，并测试覆盖。
- `SpaceAuth` 在取得任何内部锁之前调用；禁止在持锁状态下执行用户回调；支持退出/广播授权策略说明。
- 广播流程：快照目标客户端 -> 帧编码一次 -> 逐客户端非阻塞投递到发送队列 -> 汇总投递/队列失败；不在发送期间持有空间锁。
- 提供空间删除/清理与 Server.Stop 全量清理。

### 4.4 协议与错误模型

协议：

- 保留可由 `Codec` 接口编解码的帧模型；增加协议版本、帧类型、负载长度上限与保留标志位设计（若允许破坏兼容则启用 v2，旧格式通过 LegacyCodec 适配）。
- 统一保活语义：优先使用 WebSocket 控制帧 Ping/Pong 做连接存活；业务层 HEARTBEAT 仅作为可选应用级消息，避免双套逻辑冲突。
- 明确 `EventMessage.Data` 编码方式（建议原始二进制帧键值或 JSON `RawMessage`，避免隐式 base64 带来的歧义和开销）。
- 补齐或移除 `NewClientAuthMessage` 等未完成 API。
- 增加最大负载、空帧/非法类型校验、模糊测试。

错误：

- 错误码按类别拆分独立常量块或使用结构 `Error{Category, Code, Message, Cause}`；`GetType` 不再丢失类别。
- 支持 `errors.Is/As/Unwrap` 包装；统一发送/广播/空间 API 在关闭/不存在场景返回明确错误，不返回 `nil`。
- 默认 `OnError` 至少结构化记录日志；不静默吞掉 recover/回调错误。

### 4.5 依赖分层与传输适配

- 核心包仅依赖标准库、websocket 库与日志接口；gin/Kratos HTTP 适配外置。
- 任务调度抽象为接口（如 `type Dispatcher interface { Submit(func()) error; Close() }`），替换 `*goplus.TaskPoll` 具体类型。
- 解决 `goplus` 仍依赖 Kratos v2 的问题：优先替换/封装任务池以消除 v2 依赖；短期内保持适配层隔离并记录原因。
- 要么正确接入 Kratos Transport（在升级后把 Transport 注入 request context，设置 Operation/Headers），要么删除当前未生效的 `transport.go` 抽象；统一 `Kind` 常量大小写。
- Server/Client 使用注入的 `*slog.Logger`，禁止修改全局 logger；日志字段包含 `server_id/client_id/space/remote_addr/event`。

### 4.6 配置与安全默认值

- 配置增加校验与默认值：空地址、非法池大小、负数超时/队列大小、服务 ID 校验；`IdleTimeout`、`EnableTextCustom` 要么实现要么移除，禁止配置漂移。
- 默认收紧：
  - `CheckOrigin` 默认同源或显式白名单，允许显式配置全部放开。
  - 认证默认拒绝；认证流程与握手/首帧超时绑定；未认证连接限制可读消息类型并强制超时关闭。
  - 增加最大连接数、每连接发送队列长度、单帧大小、读/写/空闲超时、可选速率限制。
  - 可信代理配置决定是否读取 `X-Forwarded-For`，默认使用 `RemoteAddr`。
- 兼容旧的“完全放开”行为通过显式配置项 `AllowAllOrigins` / `DefaultAcceptAuth` 等 opt-in。

## 5. API 兼容与迁移策略

设计问题涉及公共字段（`Client.Status/IsAuth/Conn/On*`、`Server.On*` 等；其中 `Client.Spaces` 等指定字段本轮已私有化并提供访问器，见第 18 节）和构造函数的破坏性调整，建议：

- 采用一次主版本升级（或独立分支/新包），在 `README` 和 `CHANGELOG` 提供迁移对照表。
- 第一阶段保留旧方法签名适配器，内部委托新实现并标记 `Deprecated`；无法安全保留的导出字段明确列为 breaking change；2026-12-19 曾将 `Space.Name/Clients/SpaceAuth/FatherSpace`、`Client.Spaces`、`Server.Spaces/Task` 私有化并提供访问器（见第 18 节），其余导出字段的渐进迁移已按 v2（B20 S2/B21b）全部完成：根包/connect 字段与锁私有化、live Map/`SetClients`/`SetSpaces` 收紧、gin/Kratos 根包类型移除，迁移与回滚见 [`v2_breaking_changes.md`](v2_breaking_changes.md) 第 1–4 节。
- 二进制协议若变更，必须提供版本协商或 Legacy 兼容模式，避免已有客户端直接失效。
- 兼容期以测试固定旧行为（除明确修复的错误/安全隐患外）。

## 6. 分阶段实施计划

### Phase 0：基线与工程整理

- 清理测试：移除 1GB 内存测试或降规模；将 `TestRun` 改为可断言的集成测试（随机端口、可终止）。
- 增加 CI 命令：`go test -race ./...`、`go vet ./...`、`gofmt`、协议 fuzz。
- 清理仓库：移除空 `test/log/log.log`、修正 README 模块路径与示例。
- 产出：稳定基线、可重复测试入口。

### Phase 1：错误模型、配置校验与安全边界（低风险）

- 拆分错误码/类型化错误；补齐 `NewClientAuthMessage` 或删除。
- 配置校验/默认值；实现或移除 `IdleTimeout`/`EnableTextCustom`。
- 增加读大小上限、来源校验默认策略、未认证超时、可信代理解析。
- 产出：协议/配置单测、表驱动用例、fuzz 基础用例。

### Phase 2：Client 状态封装与收发模型

- 状态/连接/空间私有化，新增受控方法；回调移出锁区（2026-12-19 已完成 Space/Client/Server 指定字段私有化与访问器，见第 18 节；其余公开字段/锁私有化与 connect `ClientConnect` 字段私有化已按 B20 S2 完成，见顶部状态块与 `v2_breaking_changes.md`）。
- 每连接读 goroutine；有界发送队列与写 goroutine；写超时与慢消费者策略。
- `Close` 单一状态机与清理幂等；心跳独立 timer、可注入时钟。
- 产出：并发 `Close/Join/Exit/Send` 竞态测试、慢消费者测试、goroutine 泄漏检查。

### Phase 3：Server 生命周期与依赖解耦

- 构造与 Start/Stop 分离；状态机、幂等、优雅关闭与等待组。
- Logger/Listener/Clock/Dispatcher 注入；移除全局日志修改。
- gin/Kratos HTTP 适配拆分；Transport 接入或删除；TaskPool 接口化并处理 goplus/Kratos v2 依赖。
- 产出：启动失败、重复启停、超时关闭、重启（若支持）测试。

### Phase 4：SpaceManager 与广播模型

- 成员关系单一数据源；`Space`/`Client` 内部状态私有。
- 父子空间规则、空间删除/清理、SpaceAuth 无锁调用。
- 广播编码一次、批量投递与错误聚合；Server.Stop 清理空间。
- 产出：成员不变量、并发加入/退出/关闭、父子空间、广播空/慢客户端测试与基准。

### Phase 5：协议演进与 API 收尾

- 协议版本/Codec v2 与 Legacy 兼容（按确认范围）。
- 统一保活语义、清理未使用 API/事件系统（如 `connect` 事件注册或删除）。
- 兼容适配器与废弃周期；文档迁移指南、示例更新。
- 产出：fuzz、兼容性测试、端到端示例、基准报告。

## 7. 测试与验收标准

| 类别 | 验收内容 |
|------|----------|
| 单元测试 | 帧编解码、错误码映射、配置校验、状态机、空间成员不变量、父子空间 |
| 并发/竞态 | `go test -race` 覆盖连接关闭、加入/退出空间、广播、心跳、认证切换 |
| 模糊测试 | 帧类型/长度/非法 UTF-8/畸形 JSON 的 `go test -fuzz` |
| 集成测试 | 播放真实 WebSocket 握手的升级失败、Origin、鉴权超时、广播、优雅关闭、慢消费断开 |
| 泄漏检查 | Stop/Close 后 goroutine 与连接归零（可引入 goleak 或等价检查） |
| 性能 | 大空间广播编码/分配基准、发送队列吞吐与背压基准，给出基线对比 |
| 安全 | 默认拒绝来源/未认证连接超时/消息大小与超时限制可配置验证 |

## 8. 风险与缓解

| 风险 | 缓解 |
|------|------|
| 公共字段私有化造成外部不兼容 | 主版本升级 + 迁移文档 + 过渡适配器，保留必要只读方法 |
| 锁重构引入死锁 | 单一锁顺序规范、回调无锁执行、并发测试与 race 检查 |
| 发送队列/背压影响吞吐与延迟 | 可配置队列策略，基准测试验证，提供丢弃/阻塞/断开多种策略 |
| 默认安全收紧影响存量用户 | 显式 opt-in 兼容开关，升级说明强调安全变更 |
| goplus/Kratos v2 依赖处理影响任务调度 | 先抽象 Dispatcher 接口，再替换实现，隔离改动 |
| 协议变更导致客户端不兼容 | 版本协商/LegacyCodec，双协议并行测试 |

## 9. 待确认决策

1. 兼容策略：允许主版本 breaking change，还是必须保持现有字段/函数签名并渐进废弃？
2. 协议是否允许升级：是否可引入带版本/长度字段的新帧格式，还是必须保持当前 4 字节类型头？
3. 依赖处理：是否允许替换 `goplus.TaskPoll`（以彻底消除 Kratos v2 间接依赖）？
4. 默认安全策略：是否接受默认拒绝未知 Origin/默认拒绝无鉴权连接作为破坏性安全修复？
5. 性能目标：目标并发连接数、广播规模、单帧大小上限与延迟要求，用于决定队列/池/背压默认值。
6. 实施顺序：是否按 Phase 0 → Phase 4 推进，或先做某几个高风险模块。

确认上述决策后，可从 Phase 0/Phase 1 开始进入实现。

## 10. 当前实施进度（2026-12-19）

已完成并验证：

- Phase 0：测试清理完成（移除 1GB 分配、`TestRun` 改为可终止生命周期测试并移除空日志文件、README 模块路径修正）。
- Phase 1：配置默认值与校验、统一错误类型/哨兵错误、协议边界校验/大小限制/认证消息解析、自定义路由并发保护均已完成并含单元测试。
- Phase 2：Client 引入有界发送队列与独立写协程、写超时、`closedCh` 关闭通知、状态访问方法、`AUTH` 成功后清除读超时；`Close` 幂等与发送竞态修复。
- Phase 3：Server 构造与 `Start`/`Stop` 分离，`Start` 同步绑定端口并返回错误、`Addr()` 暴露实际地址、`Stop` 等待后台 goroutine/释放任务池/清空空间；移除全局 `log.SetDefault`，改为 Server 级 slog；默认同源校验、`TrustProxy`、消息大小限制已接入；Kratos Transport 上下文已注入。
- Phase 4（部分）：`SpaceAuth` 移出客户端锁、`Space.Join` 关闭回滚、广播编码一次复用、错误切片语义统一、`DeleteSpace` 与 `Server.Stop` 空间清理已完成；成员关系仍保留兼容用双写结构。
- Phase 5（部分）：`connect` 增加事件注册 `On/Off`、上下文版本 `NewWebSocketClientWithContext`、关闭自动移除客户端、停止状态保护、长连接改用独立 goroutine；`connect` Kind 统一为 `websocket`。
- 复核补充修复：配置负数不再被默认值静默吞掉；发送 payload 拷贝、关前排空写队列并等待写协程；`Stop` 支持 context 超时与并发调用等待；成功升级后 panic 兜底清理连接；`OnConnect` 失败不误触发 `OnClosed`；`DeleteSpace` 清理子空间悬挂父指针；`Space.SendData` 统一错误语义；认证首帧超时延迟到 `OnConnect` 后并兼容异步认证；自定义 `Upgrader.CheckOrigin` 优先级修复；`connect` 修复 Stop/NewClientConnect 竞态、`OnClose` 异常清理与后台协程等待。
- 依赖替换与去 vendor：移除 `github.com/jiaqinglv/goplus`、`github.com/jiaqinglv/kx-id`、`github.com/jiaqinglv/kx-encrypt`，改由本地 `internal/pkg/pool`、`internal/pkg/idgen` 提供（来源未核实，按本地项目代码维护；曾声称移植自 kratos-layout/internal/pkg，已在 NOTICE 撤回该上游归属）；无引用的 `internal/pkg/crypto` 已移除；任务池升级为 `ants/v2 v2.11.2`；Kratos v2 间接依赖随 goplus 一并移除；删除 `vendor/`，改为 Go modules 模块缓存依赖管理。
- 验证：`go build ./...`、`go vet ./...`、`go test -race -count=1 ./...` 均通过；`gofmt` 与 `git diff --check` 通过。

本轮实施采用的默认决策（后续可按需调整）：

1. 兼容策略：保留现有导出 API 与字段，采用渐进增强方式，暂不做主版本破坏性移除。
2. 协议：2026-12-19 时决策保持当时 4 字节类型头格式、仅增加边界校验与大小限制，协议 v2 留待后续（历史决策；后续 P4/B21 已实现 v2 `CodecV2`/协商/Legacy 并完成 V2-5 默认 `auto`/V2-6 默认 `strict`，显式 `protocol_version="v1"`/`"default"`/`"lenient"` 保留回退，见顶部状态块与 `v2_breaking_changes.md`）。
3. 依赖：原 `Server.Task` 导出字段现私有化并通过 `GetTask()/SetTask(*pool.Pool)` 访问，任务池类型为 `*internal/pkg/pool.Pool`（原由 `*goplus.TaskPoll` 替换），`id` 使用 `internal/pkg/idgen.Snowflake`；长连接接收与心跳不占用任务池。
4. 安全默认值：默认启用同源 Origin 校验、未认证首帧超时与消息大小限制，可通过 `allow_all_origins=true` 显式放开。
5. 实施顺序：按 Phase 0 → Phase 5 推进，本轮完成 Phase 0–3 及 Phase 4/5 的核心部分。

后续待完成（**历史时点记录**：截至 2026-12-20 的第二轮/第三轮更新后状态；更细的第三轮后续修复状态见第 12 节、第四轮后续修复状态见第 13 节，2026-12-22 追加实施、原冻结/暂缓/主版本项已于 2026-12-22 解冻并按 [`docs/design/unfrozen_plans_replan.md`](unfrozen_plans_replan.md) 统一重新规划（P0–P8；零拷贝/帧池纳入 P6-2）；**截至 2026-12-24，下列各项除范围外四项外均已由 B1–B23 收尾完成**，当前残余与证据见 [`docs/design/remaining_batches_blockers.md`](remaining_batches_blockers.md)、[`docs/design/v2_breaking_changes.md`](v2_breaking_changes.md) 与 [`docs/performance/remaining_plans_status.md`](../performance/remaining_plans_status.md)）：

- 引入正式 `SpaceManager` 并将成员关系统一到单一数据源，移除兼容双写；明确父子空间级联语义。（**2026-12-24 已完成**：B20 S2 `internal/spacemanager.Manager` 成为成员/父子/版本 token/墓碑/客户端空间关系单一数据源，移除旧字段双写与包级 `spaceRelationMu`；`SpaceManagerMode` 默认 `manager`。）
- 任务池进一步抽象 Dispatcher 接口（当前已本地化为 `internal/pkg/pool.Pool`）；标准库 HTTP 入口 `Server.UpgradeHTTP`/`Server.ServeHTTP` 已实现；完整 gin/Kratos 依赖移除与独立 adapters 拆分为当时待办（**2026-12-24 已完成**：B21b 已移除根包 gin/Kratos 公开类型与依赖，核心 `go list -deps .` clean，适配移至 `adapters/gin`/`adapters/kratos`；旧 Pool API/运行期 `SetTask` 已按 V2-12 移除，保留 guarded/checked 与 `SubmitTask/RunTask`/`SetTaskChecked`。）
- 协议版本/Codec v2 与 Legacy 兼容模式、模糊测试、性能基准与慢消费者策略完善。（fuzz/benchmark 已补基础用例；**2026-12-24 已完成**：`internal/protocol` v1/v2 黄金帧/互操作/Legacy/fuzz、V2-5 默认 `auto` 与 V2-6 默认 `strict`、慢消费者阈值/计数与基准/门禁已落地。）
- 清理配置漂移项（`IdleTimeout`、`EnableTextCustom`、`GoRoutineSize` 语义）并补齐对应测试。（已完成：`IdleTimeout` 0 默认 60s/-1 禁用、`EnableTextCustom` 已于 2026-12-23 按 P4-6 移除（旧 JSON 键严格拒绝）、`GoRoutineSize` 文档与校验已更新，相关测试已补。）
- 公共导出字段逐步私有化及主版本迁移适配器；`Stop` 中与用户回调（如 `OnClosed`）相关的有界等待/异步通知结构项（2026-12-20 时点后置；须在安全风险解决并通过安全门禁后实施）。（**2026-12-24 已完成**：B20 S2 已完成根包/connect 公共可变字段与锁私有化、只读访问器/快照、live Map/`SetClients`/`SetSpaces` 收紧与迁移文档；Batch 3/B16a 已实现 opt-in `StopNotifyMode=async`/`CloseOutcome`/有界异步通知与两阶段等待、Phase 2b `Lifecycle/StopState/StopProgress`，默认 sync 边界不变；用户回调仍须非阻塞/快速返回，框架提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力。）

### 测试覆盖补充（2026-12-19）

- 新增 `coverage_client_test.go`、`coverage_server_test.go`、`coverage_support_test.go`、`connect/coverage_test.go` 及 `internal/pkg/*` 对应单元测试。
- 覆盖所有公开/内部方法、错误路径、并发与生命周期分支、WebSocket 集成流程、消息分发各类型及 panic/recover 路径。
- 结果：`go test ./...` 所有可统计包语句覆盖率 **100.0%**（root、connect、examples、internal/pkg/idgen、internal/pkg/pool），`go test -race ./...`、`go vet ./...` 通过。

### 后续修复与 API 整理（2026-12-19 更新）

- 生命周期与安全：新增 `DefaultAcceptAuth`（默认拒绝）、`AuthTimeoutSeconds`、`MaxConnections`、`MaxQueuedBytes` 配置；HTTP 服务增加读头/空闲/头大小限制；Client 增加关闭完成等待、writer 总排空超时与 recover、`Listen` 单次启动、队列字节上限、读空闲超时与真实 Ping/Pong 控制帧保活；Server `Stop` 支持可重试的 ctx 超时与有界并发关闭，`Upgrade` 原子注册并处理 ID/UUID 生成错误。
- 空间与 connect：空间加入原子化、删除标记、父空间安全清理、广播共享 payload；connect 使用 `DialContext`、ctx 取消关闭、内部关闭 hook、`Stop(ctx)` 状态机、写超时与事件清理。
- API 整理：移除 `Server.OnBLMessage`；`OnCustomizeMessage` 重命名为 `OnBinaryMessage`；`CustomizeFn/CustomizeRouter/NewCustomizeRouter` 重命名为 `BinaryFn/BinaryRouter/NewBinaryRouter`；消息类型枚举仅保留到 `SYS_MESSAGE`（业务消息常量已移除，`SYS_MESSAGE` 重排为 6），自定义二进制类型通过 `OnBinaryMessage` 透传。
- 工程治理：删除未使用 `internal/pkg/crypto`，补充 `LICENSE`/`NOTICE`、移植来源说明、fuzz/benchmark 测试与 `.github/workflows/ci.yml`；新增 `example/basic`、`example/space`、`example/connect` 示例。
- 文档同步：更新 `README.md` 配置、事件回调、API 与示例说明；新增 `example/README.md`。

## 11. 第二轮进展与文档/门禁更新（2026-12-20）

> 说明：本节保留第二轮实施时的历史状态；其中“connect 默认自动 Listen”“test/index.html 枚举同步”“CI 仅 total 覆盖率门禁”“fuzz 仅两个目标”等结论已被第 12 节的第三轮后续修复/文档/CI 更新取代，第四轮审查后的最新状态见第 13 节与 `docs/design/design_issues_report_round4.md` 第 11 节。

### 自动重连（已实现）

- 新增 `connect/reconnect.go`、`connect/reconnect_test.go`、`example/reconnect/`：`NewReconnectClient` 支持首次建连、断线后按 `MinBackoff`/`MaxBackoff`/`Multiplier`/`Jitter` 指数退避重连、重新发送 `AuthData`/`AuthProvider`、在新连接上通过动态代理重新绑定事件与回调，以及 `Send*`/`Close`/`Done`/`Wait`/`Current`/`IsConnected` 等接口。
- 最终默认值与语义：`MinBackoff=500ms`、`MaxBackoff=30s`、`Multiplier=2.0`；`Jitter=0` 时默认使用 `0.3`（`<0` 关闭抖动，`(0,1]` 使用配置值，`>1` 按 `1` 处理），抖动区间为 `[base*(1-j), base*(1+j)]` 与 `[MinBackoff, MaxBackoff]` 的交集内均匀采样；`StableDuration` 默认 `30s`，连接稳定存活达到该时长后下次断线才重置重试次数与退避；`MaxRetries<=0` 不限制，失败回调 `attempt` 为实际失败尝试次数（不会出现 `MaxRetries+1`）。
- 行为与能力边界：`AuthProvider` 返回错误属于不可重试错误，立即停止重连并触发 `OnReconnectFailed`；重试耗尽或不可重试失败触发 `OnReconnectFailed`，主动 `Close`/ctx 取消不触发；`OnReconnect`/`OnReconnectFailed`/`OnClose` 经独立通知协程异步串行派发，回调内可安全调用 `Close`；断线期间 `Current()` 返回 `nil`、`Send*` 返回 `ErrReconnectNotConnected`，关闭后返回 `ErrReconnectClientClosed`。
- 当前能力边界（未夸大）：重连仅为客户端层重新建连并重新发送认证帧，不发送也不依赖 `RES_CONNECT`，不恢复服务端会话/认证状态、服务端分配的客户端 ID/UUID（`ClientConfig.ID` 为本地值）、空间成员关系、订阅状态或未发送消息；当前实现尚未启用服务端 AUTH=1 双向确认（ACK/DENY 复用 `AUTH=1`，协议约定见第 14 节），`OnReconnect` 不代表服务端已接受认证，服务端拒绝通常表现为连接关闭并按短命连接消耗重试预算；服务端 `RES_CONNECT` 当前仅触发回调。

### 第二轮审查问题修复状态

- 帧大小与 payload 口径已统一：`NewClientMessageWithLimit` 限制完整帧（含 4 字节头），服务端 `SetReadLimit` 同样为整帧，`max_message_size` 默认 4MB、正数必须 `>=4`；`connect` 的 `ClientConfig.MaxMessageSize` 默认 4MB 并接入读取上限与解析校验。
- `connect` 监听（**已过时，以第 12/13 节为准**）：第二轮曾记录 `NewWebSocketClient`/`NewWebSocketClientWithContext` 默认自动 `Listen()`、`example/connect` 未显式调用也可工作；第三轮后续修复已取消自动监听（构造只拨号，需注册回调/事件后显式 `Start()`/`Listen()`，`NewClientConnect`/`NewReconnectClient` 同样不自动监听），心跳在认证就绪后发送固定 `{20}` payload，根包 `NewSendMessage` 允许控制帧空 payload。
- 配置与生命周期：补齐 `tls_cert_file`/`tls_key_file`、`trusted_proxies`、`connect_timeout_seconds`、`max_total_queued_bytes`、`event_name_whitelist`、`idle_timeout`（0 默认 60s、-1 禁用）等配置与校验；`NewServer`/手工构造 `Server.Start` 先 `Clone` 再 `ApplyDefaults`/`Validate`，不修改调用方配置；`EnableTextCustom` 已按 P4-6 移除（旧 JSON 键严格拒绝）。
- 错误/API/空间：新增 `ErrCloseTimeout`/`ErrCloseInProgress` 与 `Close` 完成语义（`closeDone` 含 `OnClosed`）；`ClientError`/`SpaceError` 使用 100+/200+ 独立错误码空间，旧错误类型支持 `GetCategory/Unwrap/Is/As`；`BinaryRouter` 事件表私有化并提供 `Get/Len/Snapshot/Range`；补充 `OnHandshake`、`Client.RealRemoteAddr`、`GlobalQueuedBytes`/`DroppedMessageCount`；空间默认认证策略、getter/setter、父子空间清理、`JoinSpace` 校验与广播/单播错误语义已按当前实现更新（字段私有化与访问器见第 18 节）。
- 文档/示例/门禁：`README.md`、`example/README.md` 已按最终源码同步配置、帧口径、监听、心跳、重连、错误与空间语义；`example/basic` 认证成功后发送 `SYS_MESSAGE` `news` 事件供客户端示例订阅；`test/index.html` 消息类型对齐为 `AUTH=1` 至 `SYS_MESSAGE=6`；`.github/workflows/ci.yml` 保持 `gofmt`/`go vet`/`-race` 与 **100%** 覆盖率门禁（统计所有包，包含 example）。第二轮时的 fuzz smoke 仅覆盖两个 root 目标，第三轮后已扩展并由 CI 自动枚举当前全部 fuzz 目标；第四轮后另加 benchmark smoke 与无 statements 包至少存在 Test 函数检查（见第 13 节）。
- 第三方依赖与本地集合：已移除本地 `third_party/hashmap` fork 及 `go.mod replace`/`github.com/cornelk/hashmap` 依赖，不修改第三方包；根包集合（现通过 `Space.GetClients()`/`Client.GetSpaces()`/`Server.GetSpaces()` 访问，对应字段已私有化）改用项目自有并发安全泛型 `ws.Map`（`map.go`/`map_entry_external_test.go`；单元测试在 `internal/pkg/concurrentmap/`），集合类型由 `*hashmap.Map` 变为 `*ws.Map`。
- 上一节列出的“需在并行修改合并后最终复核的文档点”（帧口径、重连默认值/稳定期/尝试次数/断线错误/回调重入、监听自动启动语义、错误码/API 变更）均已按最终源码核对并落入文档。

## 12. 第三轮后续修复批次进展（2026-12-20）

在第三轮审查报告（`docs/design/design_issues_report_round3.md`）基础上，后续批次完成了以下代码、配置、API、pool、文档与 CI 更新（按当前最终代码核对；详细逐条目状态见第三轮报告“处理状态更新”）：

### connect / 自动重连生命周期

- `NewWebSocketClient`/`NewWebSocketClientWithContext` 不再自动 `Listen()`，也不在构造期启动 `watchContext`；新增 `ClientConnect.Start() error`（幂等，校验已初始化/未关闭/ctx 未取消）、`CloseContext(ctx) error`；`Listen()` 等价于忽略错误的 `Start()`。
- `NewClientConnect` 不再自动 Listen：先绑定内部关闭 hook、发送认证（nil/空 authData 按无认证模式，不发送空 AUTH 帧）、锁内校验状态后登记；`WebSocketClientServer.Stop` 聚合单客户端关闭错误并支持超时重试。
- `ClientConfig` 新增 `NoAuth`、`EventNameWhitelist`；`SendAuthData(nil/空)` 仅本地标记认证就绪不发送 AUTH 帧；connect 入站分发不再以本地 `IsAuth` 拒绝服务端消息；心跳等待认证就绪后启动，固定发送单字节 `{20}`。
- `ClientConnect.CloseContext`/`Close` 聚合底层关闭错误、用户 `OnClose` error/panic 与 hook 错误；并发调用等待同一 `closeDone`，默认 1 秒超时返回 `ErrCloseTimeout`，关闭回调内重入返回 `ErrCloseInProgress`；首个关闭流程只执行一次。
- `NewReconnectClient` 不再构造期拨号/认证/监听，需先注册事件/回调再调用 `Start()`（幂等）；`AuthData` 为空自动按 `NoAuth` 处理，`NoAuth=true` 优先跳过 `AuthData`/`AuthProvider`；`AuthProvider` 错误/panic 不可重试，认证帧网络写失败可重试；显式 Close/ctx 取消在存在当前会话时触发一次 `OnClose`；`OnReconnectFailed` 不再因主动关闭/取消触发；通知队列普通上限 256 满时丢弃最旧非终态回调并暴露 `DroppedNotifyCount()`；**首期安全加固后终态回调（`OnClose`/`OnReconnectFailed`）改为独立有界槽位（`TerminalNotifyQueueSize` 默认 64、1..4096，满时背压/`ErrReconnectNotifyFull`，不合并不同会话，见第 17 节）**，`CloseContext`/`Close` 受 `CloseTimeout` 有界等待通知协程；`Start` 并发调用等待首个结果、瞬时失败可重试、认证失败永久停止；仍不发送/依赖 `RES_CONNECT`，尚未实现 AUTH=1 双向确认（协议约定见第 14 节），不恢复会话/ID/空间/未发送消息。
- 重连配置保持默认 `MinBackoff=500ms`、`MaxBackoff=30s`、`Multiplier=2.0`、`Jitter=0.3`（`<0` 关闭）、`StableDuration=30s`、`MaxRetries<=0` 不限；失败 `attempt` 为实际失败尝试次数；`Multiplier`/`Jitter` 拒绝 `NaN`/`Inf`；新增 `ConnectTimeout`、`CloseTimeout`、`ErrReconnectClientClosed`/`ErrReconnectNotConnected`/`ErrReconnectAuthFailed` 与 URL/日志/OnError 脱敏；connect 安装真实 Ping/Pong 处理器，心跳写失败上报 `HEARTBEAT_ERROR`。

### 根包生命周期、配置与错误

- `Server.Stop` 在用户回调内重入返回 `ErrStopFromCallback`；`OnConnect` 新增 `MaxConcurrentOnConnect`（配置 `max_concurrent_on_connect`，默认 64，超限返回 `ErrOnConnectConcurrency`），超时后立即释放在途 inFlight 记账，残留回调受信号量约束。
- 写协程 panic 路径通过 defer 归还本地/全局排队字节预算；AUTH 成功刷新心跳时间并校验关闭状态/认证截止；Ping/Pong 控制帧刷新已认证连接读截止（未认证保持绝对截止）；`releaseTask` 通过 goroutine+select 响应 ctx 提前取消。
- `Client.Close` 聚合底层关闭/`Server.OnClosed` 错误与 panic；真实 Close 帧/CloseError 触发 `OnClose` 回调并确保关闭；单播/广播关闭语义、`Type=0` 拒绝、慢消费者阈值（`slow_consumer_max_drops`/`SetSlowConsumerMaxDrops`）、`ConsecutiveDroppedCount`/`DroppedErrorCount` 已接入。
- `Server.Config` 在 `ServerOption` 执行后重新 `Clone/ApplyDefaults/Validate` 生成内部快照并同步派生字段；构造后运行期修改 `Server.Config` 不再影响运行配置；`idle_timeout=-1` 同时设置 `http.Server.IdleTimeout=0`。
- 配置新增 `max_concurrent_on_connect`、`slow_consumer_max_drops`；`Validate` 加载校验 TLS 证书/私钥、统一 `TrustedProxies`/`EventNameWhitelist` 空白处理，并暴露稳定 `ConfigErrorCode*`（1001..1021）；新增哨兵 `ErrClientNotFound`/`ErrClientNotConnected`/`ErrSpaceNotFound`/`ErrSpaceDeleted`/`ErrSpaceConflict`/`ErrConfigInvalid`/`ErrNotAuthenticated` 等。
- `*ws.Error` 实现 `WebsocketError`（`GetType`/`GetInfo`）；旧 `WSEventError`/`ClientError`/`SpaceError` 支持 `Cause`、`Unwrap/Is/As`；`Server.LookupClient`、`Space.LookupClient`、`Server.LookupSpace` 提供显式 not-found 错误，旧 `GetClient*` 保持兼容。
- 消息层：`NewSendMessage`/各 `SendData` 拒绝 `Type=0`；导出 `ParseEventMessage`/`ValidateEventName`（拒绝空白事件名、控制字符等）；旧消息枚举以 Deprecated 别名 `BL_MESSAGE`/`LegacySYSMessage`/`UNKNOWN..LOG_UPLOAD` 保留用于源码迁移（不保证 wire 兼容）；`BinaryRouter` 新增 `Handler()`/`BindServer(Server)`；`Transport.Request`/`Operation`/`setRequest` 使用锁保护。
- 空间层：`LockExitSpace` 改为调用方持锁调用；新增 `SetFatherSpaceChecked`、事务性 `Space.Rename`（有成员/重名/已删除拒绝，已注册同步更新索引）、`Space.LookupClient`；`JoinSpace`/`DeleteSpace`/`SetFatherSpace` 在 `spaceRelationMu`+锁域内校验父子/成环/删除/跨 Server；客户端侧清理按空间指针删除全部 key。（本轮补充 `GetName/SetName`、`GetClients/SetClients`、`GetSpaceAuth`、`GetFatherSpace` 等访问器，字段已私有化，见第 18 节。）

### internal/pkg/pool

- `internal/pkg/pool` 重写准入与等待：使用可取消 FIFO channel handoff 准入队列与独立重试队列（代际唤醒），不再有每任务关闭/重建 channel 的惊群或 `sync.Cond` 全量 Broadcast；`SubmitContext`/`Run`/重试等待响应 ctx 取消与池关闭；`Options.OverloadRetryWindow` 默认 1s 有限窗口，负数显式不设总时限；`Nonblocking` 准入后底层过载立即返回 `ErrPoolOverload` 不重试；新增 `Stats/Active/Waiting/RetryWaiting/Running/Tune/IsClosed` 与 `Release`/`ReleaseTimeout`（`ReleaseTimeout<=0` 非阻塞）等待已准入任务收敛且可重试；任务内禁止调用 `Release/ReleaseTimeout`。保留 ants v2 依赖与本地修改说明。

### 文档、示例、测试与 CI

- `example/basic`、`example/space` 及测试改用并校验 `c.ReName(...)`；`example/connect`、`example/reconnect` 对齐先注册事件/回调再 `Start()`；第四轮后续增强：`example/space` 改用动态房间名（`spaceHandlers.roomName`）并补充真实两客户端广播测试，`example/reconnect` 改用 `AuthProvider` 每次建连生成带当前时间戳的认证数据（并说明静态 `AuthData` 限制）。
- `README.md`、`example/README.md` 全面同步当前 API/配置/生命周期/错误/重连/空间/心跳语义；`docs/design/design_issues_report_round3.md` 新增后续修复批次状态与第 10 节建议顺序状态，`docs/design/design_issues_report.md` 更新进展标注，`docs/design/design_issues_report_round4.md` 增加第 11 节后续修复状态，本文档同步最新进展；`test/index.html` 重写为当前协议可用示例（本地默认地址、合法 JSON AUTH、base64 EventMessage、心跳单字节 `{20}`、onclose 不再 send；第四轮后已修复重连时旧 socket onclose 清理新连接状态并补充默认同源校验/file:///跨端口说明）；经 grep 确认无引用后删除 `test/config/config.json` 与 `test/config/log.json`。
- `NOTICE` 曾保持 pool 上游来源与本地修改说明（已更新为 FIFO/默认 1s 重试窗口/Nonblocking/Stats/ReleaseTimeout 语义，并补充间接依赖说明）；无法确认的上游 tag/归档校验和曾如实标注“待补充/未确认”，未编造；直接依赖条目与 `go.mod` 保持一致。（2026-12-24 收尾：B23 `NOTICE` 已最终定稿——`internal/pkg/pool`/`internal/pkg/idgen` 经核实无公开上游提交可追溯，按本地项目代码处理，不声称特定上游提交/tag/checksum，保留 MIT/版权文本与归档说明；归档说明待后续审计补充、不阻塞发布。）
- `.github/workflows/ci.yml`：增加 job `timeout-minutes: 30`；`go mod verify` + `go mod tidy` + `git diff --exit-code -- go.mod go.sum`；race 测试 `-timeout=5m -shuffle=on`；覆盖率门禁改为按 `go list ./...` 逐包检查 100%（无 statements 包要求至少存在 Test 函数，有语句无测试包以 0% 失败）；fuzz smoke 自动枚举全部 root 目标并逐个执行；另加 `go test -run '^$' -bench '^BenchmarkNewClientMessageWithLimit$' -benchtime=1x .` benchmark smoke。
- 验证口径：要求 `gofmt -l .` 为空、`go vet ./...` 通过、所有包（含 `example/*`）语句覆盖率 100%、`go test -race ./example/...` 通过、benchmark smoke 通过。

### 仍保留的主要缺口（2026-12-20/22 历史时点记录；截至 2026-12-24 除范围外四项外均已完成，见顶部状态块与各条更新）

- 协议/会话：AUTH=1 双向确认（ACK/DENY，见第 14 节）与认证拒绝分类仍属范围外、`OnReconnect` 不代表服务端接受、`RES_CONNECT` 不执行恢复；消息枚举保留源码 Deprecated 别名；截至 2026-12-24：`internal/protocol` v1/v2 `CodecV2`/版本协商/Legacy 解码与 fuzz 已完成，V2-5 默认 `protocol_version="auto"` 优先 v2（显式 `protocol_version="v1"` 回退保留 v1 黄金帧/`0x5753`），V2-6 默认 `malformed_frame_policy="strict"`（显式 `default`/`lenient` 回退保留），V2-7 `unauth_control_frame_policy` 默认 reject、opt-in `allow_ping_pong`（错误码 1045），V2-8 `RemoteAddr`/`EndpointForRequest` 规范化；`map_legacy_type7_to_sys` 默认 false 仅 v1 生效；`Server.OnEventMessage`/`connect.ClientConnect.OnEventMessage` 已接收完整 `EventMessage`（含 `MessageID`）；`ClientConfig` 已提供 `HandshakeHeader`/`TLSClientConfig`/`RequireTLS`；AUTH ACK/会话恢复仍为范围外。
- 架构/空间：标准库 HTTP 入口 `UpgradeHTTP`/`ServeHTTP` 与 `adapters/gin`/`adapters/kratos` 可选适配包已实现；截至 2026-12-24：B21b 已移除根包 gin/Kratos 公开类型与依赖（核心 `go list -deps .` clean，gin 仅 `adapters/gin`）；B20 S2 `internal/spacemanager.Manager` 已成为单一数据源并移除旧字段双写与包级 `spaceRelationMu`（`SpaceManagerMode` 默认 `manager`），`GetClients()/GetSpaces()` 独立只读快照、`SetClients/SetSpaces` Deprecated no-op；根包/connect 公共可变字段与锁私有化（B20 S2）完成，迁移见 `v2_breaking_changes.md`；广播结构化错误（`*BroadcastRecipientError`）与空间 opt-in 异步广播（7a）/有界认证执行器（7b）、共享帧单次计费（#1）已实现（默认关闭）。
- 安全/性能/观测：每 IP 限流/严格 wss 默认属部署边界，随同范围的 Origin 白名单见 `scope_boundaries.md`；截至 2026-12-24：最小 Health API、`internal/traceparent`、`prometheus` 独立导出包（`Histogram` 为独立 opt-in 类型，未接入根包/connect 埋点或自动注册）、`internal/logsample`/`internal/lograte`（B18b 已接入 root/connect 默认日志且默认关闭零包装、保留 trace 属性）、Map/Pool opt-in 分片、`Server.clients` opt-in 分片试点、`MapBuffer`、`Map.Range` 默认内部有界缓冲复用、全路径 opt-in 所有权发送/`ws.FramePool`、`Server.ActiveCallbacks()`、版本 shadow 只读观测已实现（B22 评审后除 V2-5/V2-6 与 `Map.Range` 内部优化外保持 opt-in）；NOTICE 已定稿（本地项目代码+归档说明，不声称上游 tag/checksum）；Batch 3 可实施项已实施：心跳分桶时间轮索引（`HeartbeatScanMode=legacy/shadow/index`，默认 legacy）、Stop 阶段 0/1/2（opt-in `StopNotifyMode=async`/`closeOutcome`/`StopAdaptiveConcurrency`）、connect Phase 1+2（`SendQueue` 默认关闭；`FullPolicy=wait`/`SendContext*`/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`）、共享帧单次计费（`SharedPayloadSingleCharge`/`frameBudget`）、空间异步广播 7a/认证执行器 7b、`internal/faultpoint`/`internal/goleakutil`/CI 8 Job/nightly benchstat/`testdata/bench` 固定基线、`internal/clock`（已接入心跳/认证截止/读空闲/Pool 重试 timer 与 B18a connect 重连退避）与 `round8_contract_test.go` 扩展契约；Pool `IsTaskContext`+`Server.Stop` 前置检测、`SubmitTask/RunTask`/`SetTaskChecked` 已实现，全运行期多代池租约/旧池恰好一次释放已完成（B17a，含 `TaskContextPool`），旧 Pool API/运行期 `SetTask` 已按 V2-12 移除；`ReportQueue`/`OutboxQueue`/`ConnState`/`Identity`/`Lifecycle`/`StopState`/`Metrics`/`broadcaststate.Hub`/`registry` 已抽包接入，`ServerMutex` 已拆锁，lockgraph 当时基线 76 节点 / 41 边 / 143 未解析（2026-12-31 当时 100/56/157 为历史；当前 2027-01-01 工作树 119/103/197）；每 IP 限流/严格 TLS 默认/Origin 白名单属部署边界（见 [`scope_boundaries.md`](scope_boundaries.md)）。（注：默认空 `trusted_proxies` 的 XFF 全可信链已改为回退真实对端，XFP 也仅在可信直连代理下生效；文本超限已统一上报 `MESSAGE_TOO_LARGE`。默认 `trusted_proxies` 回环信任语义与文本畸形帧根包 16 阈值/connect 兼容策略见 `v2_breaking_changes.md` V2-6。性能优化详细状态/前后基准/剩余项见第 16 节、第 21 节、第 22 节与 `docs/performance/performance_optimization_analysis.md`、`docs/performance/p6_profiling.md`。）

## 13. 第四轮后续修复状态（2026-12-20）

在第四轮审查报告（`docs/design/design_issues_report_round4.md`）基础上，后续批次完成并同步以下内容（逐条目详细状态见该报告第 11 节，未夸大保留项）：

### connect / 自动重连

- `Stop` 外部 `ClientConnect.Close` 的 `OnClose`/`OnError` 回调内重入返回 `ErrStopFromClientCloseCallback`；`WebSocketClientServer` 新增 `CloseTimeout`（默认 10s）、pending 重试收集/错误跨重试聚合；`ReconnectClient.Start` 并发等待首个结果、瞬时失败可重试、认证失败永久停止；`CloseContext`/`Close` 受 `CloseTimeout`（默认 5s）有界等待并跳过回调内自等待；`DroppedErrorCount`/`DroppedNotifyCount` 与终态通知不丢；真实 Ping/Pong 处理器；`HEARTBEAT_ERROR`；删除本地事件解析副本；`NoAuth=true` 优先跳过 `AuthData`/`AuthProvider`；`ConnectTimeout` 与 ctx 取消/迟到连接回收；connect 配置/关闭错误接入根包错误模型；`EventNameWhitelist` trim/空白校验/深拷贝；URL/日志/OnError 脱敏统一。

### 根包

- `Server.StopTimeout`（默认 30s）、`Stop(nil)` 使用 Background、`Server.Stats()`/`Client.Stats()`、`Stop` 聚合单客户端 Close/OnClosed 错误并共享给后续调用、CheckHeartbeat 异步关闭；`OnConnect` 归一化 `MaxConcurrentOnConnect` 默认 64、超时释放槽位/残留计数上限、认证截止移至 OnConnect 后；`OnAuth` 认证截止超时/有界并发/残留；慢消费者阈值 `>=`/CAS、丢弃上报 1s 限频合并且单 worker、`ReportTimeouts`；畸形帧累计阈值 16；`Close` 并发共享聚合错误与 `OnClosed` 错误；`Map.GetOrInsert/String/Range` 语义与迁移说明；空间 `Join` 哨兵/`Rename` 同名幂等/`SetFatherSpace` 删除态校验/按 Server 关系锁与锁外清理/`Server.SendAllSpace` 不排除 ID=0/广播关闭竞态/单播复核；`BinaryRouter.BindServer` 返回 error/Start 前绑定/合并；Transport 字段刷新；代理 fail-closed/CIDR mapped；Config `trusted_proxies` 满足 `errors.Is(ErrConfigInvalid)`、`ConfigErrorCodeJSON=1022`、`GoRoutineSize=-1`+`BlockSize>0` 校验、TLS 校验缓存；`NewClientMessageWithLimit` max 边界/优先级；旧错误 `As(*Error)` 高位码 `3000+/4000+/5000+`；空事件输入文案修正。

### internal/pkg/pool

- `Options.OverloadRetryWindow` 默认 1s、负数显式无限；`Nonblocking` 准入后过载立即返回；FIFO channel handoff 等待与独立重试队列（非 sync.Cond）；`Stats/Active/Waiting/RetryWaiting/Running`（`Running` 含 idle worker）；`ReleaseTimeout<=0` 非阻塞；`Tune` 校验；任务内禁止 `Release/ReleaseTimeout`；`test/config` 已删除；`test/index.html` 与 `test/server_test.go` 已更新。

### 示例 / CI / 文档 / NOTICE

- `example/space` 改用动态房间名并新增真实两客户端广播测试（避免固定 sleep 的广播投递断言）；`example/reconnect` 改用 `AuthProvider` 每次建连生成当前时间戳认证数据并说明静态 `AuthData` 限制；`example/connect` 保持注册后 `Start()`；示例包保持 100% 覆盖率。
- `test/index.html` 修复重连旧 socket `onclose` 清理新连接状态/心跳/按钮（局部 socket + 当前连接/序号判断 + 清理旧定时器），并补充默认同源校验说明（`file://`/跨端口需同源页面或 `allow_all_origins=true`）。
- `.github/workflows/ci.yml` 保持 gofmt/vet/tidy/verify/race timeout+shuffle/逐包 100% 覆盖率，新增 `BenchmarkNewClientMessageWithLimit` smoke、无 statements 包至少存在 Test 函数检查、自动枚举 fuzz 目标。
- `README.md`、`example/README.md`、第三/四轮报告与本文档同步；`NOTICE` 直接依赖与 `go.mod` 一致并补充 pool 本地修改与间接依赖说明（2026-12-20 历史：pool 上游 tag/checksum 当时标注待补充/未确认；2026-12-24 B23 已定稿，见下条与 `remaining_batches_blockers.md`）。
- 历史缺口/当前收尾（2026-12-20 时点；截至 2026-12-24 更新）：NOTICE 已定稿（`internal/pkg/pool`/`internal/pkg/idgen` 无公开上游可追溯，按本地项目代码处理，不再声称上游 tag/checksum，保留 MIT/版权文本与归档说明；归档说明待后续审计补充、不阻塞发布）；每 IP 限流/严格 wss 默认/Origin 白名单（部署边界）仍范围外；默认资源/慢消费者策略保持既有默认值。长期架构项（根包 `SpaceManager` 单一数据源替换、根包 gin/Kratos 依赖移除、其余公共字段/锁私有化）已按 `v2_breaking_changes.md` 在 B20/B21b 落地（V2-1/V2-2/V2-3/V2-10）；最小 Health API 与 traceparent/Prometheus/日志采样基础已实现并接入默认关闭零包装。用户回调（含 `OnClosed`、`OnHandshake`、入站回调等）必须非阻塞/快速返回，回调内阻塞/耗时/死锁由使用方负责保证；框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力，不承诺强制终止回调；相关异步通知/独立超时等结构项已按 Batch 3 opt-in 实施（默认行为不变）且 `StopNotifyMode` 等保持默认 sync/关闭（B22 评审结论：默认启用需另行证据/评审；运行期 opt-in 能力已可用）。性能优化第五轮已实施/剩余项见第 15–16 节：回调保留 GID 分片登记与 `ActiveCallbacks()` 无锁观测（未替换精确判定）；Batch 3 已实施心跳分桶时间轮索引、共享帧单次计费、空间异步广播 7a/认证执行器 7b、Stop 阶段 0/1/2、connect Phase 2、Pool TaskGuard/`IsTaskContext`+Stop 检测（已提交于 `a1ca29e`，默认关闭/opt-in）；**截至 2026-12-24 已完成**：全运行期多代任务池租约/旧池恰好一次释放（B17a）、P7 默认化评审（B22：V2-5/V2-6 默认切换、`Map.Range` 内部缓冲复用默认启用、其余 opt-in 保持关闭）、v2 破坏性变更（B20/B21）、根包 SpaceManager/字段锁私有化/gin-Kratos 依赖移除、日志上下文透传/默认接入（B18b/B18c）与 NOTICE 定稿（B23）；当前剩余仅范围外四项与发布流程项（生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff）；Map/Pool 分片与 `Server.clients` 试点已 opt-in 实施，`SubmitTask/RunTask`/`SetTaskChecked`/`LegacySelfCallDetection`（Deprecated 兼容字段、默认 false 无行为影响）、traceparent/Prometheus（含 Histogram）/logsample/lograte、`MapBuffer`、全路径所有权发送/`FramePool` 已实现。高风险遗留项安全方案见 [`docs/performance/performance_optimization_safety_plan.md`](../performance/performance_optimization_safety_plan.md)。

## 14. 认证数据、AUTH 确认与会话恢复边界（2026-12-20 修订）

> 范围边界记录：见 [`scope_boundaries.md`](scope_boundaries.md)。

本项目以 **Go package** 形式提供基础连接/收发/事件/空间能力，不定义业务认证协议，也不实现会话恢复：

- **认证数据由使用方定义**：`AUTH=1` 仅为传输类型；payload 是调用方自定义原始字节，库不解析业务字段。`ClientAuthMessage`/`ParseClientAuthMessage` 仅为示例/兼容便利类型，不是强制协议。
- **AUTH 确认可选且由使用方定义**：若业务需要服务端 ACK/DENY，可复用 `AUTH=1`，由使用方自定义 payload（如 `kind`/`ok`/错误码/可重试标志）并自行实现请求响应匹配与认证状态机。本项目不新增消息类型，也不规定 ACK/DENY 具体结构；当前实现不自动发送服务端 ACK。
- **会话恢复不做**：`ReconnectClient` 只负责重新拨号、重新发送认证数据与重新绑定事件；服务端分配的 ID/UUID、认证/会话状态、空间成员关系、订阅、服务端数据、未发送/失败/丢失消息均由客户端/业务层自行恢复。`RES_CONNECT=5` 仅保留消息常量与 `OnReConnect` 回调，不承载框架级会话恢复逻辑；使用方可自定义其 payload 语义。
- **包边界**：框架不管理用户账号、token、会话存储或跨实例恢复；业务可结合自己的认证协议、会话存储和重连 hook 实现所需能力；多实例部署的会话共享属于使用方职责。

## 15. 性能优化分析引用（2026-12-20）

- 性能热点、优化前/后基准数据、优化方案、实施任务清单（含状态）、风险与验收指标见 [`docs/performance/performance_optimization_analysis.md`](../performance/performance_optimization_analysis.md)；下一批后置项实施方案见 [`docs/performance/performance_optimization_next_batch_plan.md`](../performance/performance_optimization_next_batch_plan.md)。
- 第五轮已实施（2026-12-20，以最终代码为准；部分细节已被首期安全加固取代，当前状态见第 17 节）：根包回调长期 goroutine GID 缓存快路径与 `goroutineSet` 64 分片锁、心跳内部原子 `lastSeenNano` + `RangeInto` 快照复用 + 按需清理 + 心跳/Stop Stats、全局排队预算关闭零原子操作及 Add/CAS 释放路径、`Server.StopClientConcurrency`（`<=0` 默认 16）+ `ServerStats` 新增 `HeartbeatScans`/`HeartbeatTimeouts`/`HeartbeatScanNanos`/`HeartbeatCloseDispatch`/`StopCloseDurationNanos`/`StopDurationNanos`/`StopRemainingClients`、`Map` 公开 `SnapshotInto`/`RangeInto`（`Map.Range` 仍全量快照）、空间成员快照 4 槽位复用/发送前复核/错误上限（前 64 条样本 + 汇总 `space broadcast: N more recipient errors omitted`）、connect `WebSocketClientServer.CloseConcurrency`（默认 16）有界并发 Stop/`clientIdx` O(1) swap-remove（`Clients` 顺序不保证）/心跳帧预计算/发送与通知分配优化、pool waiter/timer/taskWrapper 复用（**首期安全加固已取消 waiter/channel/timer 复用，改为一次性等待，见第 17 节**）、`notifyGen` 原子化与准入/重试/drain 等待队列 O(1) 双向链表移除（`Stats` 不变）。NOTICE 已更新 pool 本地修改说明。
- 首期安全加固已实施并提交（`23b1ca8`）：Map/Space 安全 API 与缓冲清理、预算上下界/归属/在途结算、`ReportQueue` 有界与关键错误优先、心跳单飞/owner 清理、connect 终态通知有界槽与背压、Pool 一次性等待/`stateCh` 广播、CI 门禁更新；详细状态/限制见第 17 节与 [`docs/performance/performance_optimization_safety_plan.md`](../performance/performance_optimization_safety_plan.md)。
- 当前状态（2026-12-24，基线 `572fdbd`，B16–B23 已完成；历史复核基线 `2df6367` 为历史基线；明细见 `docs/performance/remaining_plans_status.md`、`docs/design/remaining_batches_blockers.md` 与 `docs/design/v2_breaking_changes.md`）：Batch 3 可实施项、B8–B23 兼容/opt-in 与 v2 主线切片均已完成收尾；**默认已切换**：V2-5 `protocol_version=""`→`"auto"`（服务端首帧嗅探 v1/v2、出站优先 v2，connect 默认优先 v2/心跳 v2，显式 `v1` 回退）、V2-6 `malformed_frame_policy=""`→`"strict"`（显式 `default`/`lenient` 回退）、`Map.Range` 默认内部有界缓冲复用（无公开 API/行为/计费变化，可独立回滚）。**仍保持默认关闭/opt-in**：心跳 `legacy`（index/shadow opt-in）、共享帧单次计费、Stop sync（async/自适应 opt-in）、connect 同步写（`SendQueue` opt-in）、异步广播 7a/7b、Map/Pool 分片、零拷贝/帧池与 `ws.FramePool`、TLS 热更新/`RequireTLS`、`allow_ping_pong`、`LegacySelfCallDetection`（Deprecated 兼容字段、默认 false 无行为影响）、`CallbackControl`、日志采样/锁采样等（证据/评审见 `defaultization_evidence.md`）；`Server.clients` 分片 opt-in 试点默认 `0`、`MapBuffer`/公开所有权 API 已实现且保持 opt-in；回调保留 GID 分片登记并新增 `ActiveCallbacks()` 无锁观测，未替换精确判定；`OutboxQueue` 单一 owner、Phase 2b `Lifecycle`/`StopState`/`StopProgress`/`Metrics`、`registry`、`broadcaststate.Hub`、`clientstate.ConnState`/`Identity`、`ServerMutex` 拆锁与 lockgraph 100 节点 / 56 边 / 157 未解析当时完成（历史；当前 2027-01-01 工作树 119/103/197；2026-12-24 当时为 76/41/143）；`SubmitTask/RunTask`/`SetTaskChecked`、全运行期多代池租约/旧池恰好一次释放（B17a）与旧 Pool API/运行期 `SetTask` 移除（V2-12）已完成；生产 `time.*` 按可测试逻辑切片替换（心跳/认证截止/读空闲/Pool 重试 timer/connect 重连退避均已接入）；SpaceManager 单一数据源（V2-1）、字段/锁私有化（V2-2/V2-4）、live Map/`SetClients`/`SetSpaces` 收紧（V2-3）、根包 gin/Kratos 类型与依赖移除（V2-10）、协议 v2 默认（V2-5）等 v2 主线变更均已落地，迁移/回滚见 `v2_breaking_changes.md`；日志采样/限流（`internal/logsample`/`internal/lograte`）、traceparent、Prometheus（含 `Histogram`）、Pool 锁采样已接入（默认关闭零包装/独立 opt-in）；NOTICE 已定稿、releasecheck OK；仅范围外四项（服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单）与发布流程项未完成（生产长期 shadow、`ubuntu-latest` benchstat、正式 release signoff）。

## 16. 第五轮性能优化实施状态（2026-12-20）

> 历史说明：本节记录第五轮性能优化状态；其中 pool waiter/timer 复用、Map 条目类型/基准数字等已被后续首期安全加固修改/取代，当前最终状态、取舍与限制以第 17 节及 [`docs/performance/performance_optimization_safety_plan.md`](../performance/performance_optimization_safety_plan.md) 为准（首期安全加固已实施并提交 `23b1ca8`）。

- 口径：**已实施** = 代码 + 测试 +（适用时）基准已落地；**部分实施** = 低风险路径/指标已落地但结构性目标未完成；**未实施** = 仍为后续项。详细分析、前后数据与命令见 [`docs/performance/performance_optimization_analysis.md`](../performance/performance_optimization_analysis.md) 顶部“实施状态（2026-12-20）”。
- 已实施重点（第五轮历史数据；最新 smoke 基线见 `docs/performance/performance_optimization_next_batch_plan.md` §1.1，尤其 pool 低分配数字已非当前实现）：根包回调 GID 缓存（5.4–6.6µs→60–65ns/0 alloc）；心跳原子 `lastSeenNano`/快照复用/按需清理（10k 2.7–2.85ms/327KB→1.95–2.16ms/819B/0 alloc，仍 O(n)）；`Map.SnapshotInto`/`RangeInto` 复用（RangeInto1000 ~13.8–14.1µs/8B/0 alloc，`Range` 仍全量快照）；全局预算关闭零原子操作；空间广播快照复用/错误上限 64+汇总（100/1000/10000≈4µs/44µs/0.86ms，16B，仍同步 O(n)/共享 payload 逻辑计费）；`StopClientConcurrency` 与 Stop Stats；connect `CloseConcurrency`/`clientIdx`/心跳帧/通知与发送分配优化（第五轮历史口径仍同步写；第二批已新增 opt-in `SendQueue` 异步发送见第 19 节）；pool waiter/timer/wrapper 复用（Submit ~780→~664–711ns/1 alloc，SlotHandoffWake 11→6 alloc，仍单锁/O(n) 取消；**首期安全加固已取消等待对象复用，分配/延迟上升，见第 17 节**）。
- 安全优先第二批（已提交，HEAD 3966070）：回调 `goroutineSet` 改为 64 分片锁（保持嵌套计数与重入语义，`BenchmarkCallbackDispatch` 约 62ns/0 alloc）；空间成员快照改为最多 4 槽位复用并在归还时清空引用（并发广播可复用且不保留无界容量）；pool 等待队列改为侵入式双向链表 FIFO，任意 ctx 取消/移除 O(1)，关闭仍全量唤醒；新增并发/队列一致性测试并保持根包、pool 覆盖率 100%。
- 文档/CI/NOTICE 同步：`README.md`、`example/README.md` 已补齐新字段/API/广播错误上限/connect 顺序与并发/性能状态；`docs/design/design_issues_report_round4.md` 第 11.2 节与第 13 节补注；`.github/workflows/ci.yml` 在保留既有 frame parsing smoke 基础上新增 root 关键基准（`BenchmarkCallbackDispatch|BenchmarkCheckHeartbeat10000|BenchmarkMapRangeInto1000`）、connect（`BenchmarkClientConnectSendData`）与 pool（`BenchmarkPoolSubmit`）benchmark smoke；`NOTICE` 更新 pool 本地修改说明（waiter/timer/wrapper 复用、`notifyGen` 原子化、队列容量复用、Go 1.23+ timer 语义依赖），未编造上游 tag/checksum。
- 仍与旧描述冲突已修正点：Stop 不再是“固定 16 且无指标”（改为默认 16 可配 + Stats，仍有同步回调限制）；`Map` 不再只有“Range 快照分配”（新增公开 `SnapshotInto`/`RangeInto`，但 `Map.Range` 仍全量快照）；广播错误不再“无上限线性累积”（前 64 条样本 + 汇总错误，且空间删除仍追加 `ErrSpaceDeleted`）；connect `WebSocketClientServer.Stop` 不再串行/`removeClient` 不再 O(n²) 平移（有界并发 + `clientIdx` swap-remove，顺序不保证）；全局预算关闭时不再执行原子记账。

## 17. 首期安全加固实施状态（2026-12-20，已实施并提交 `23b1ca8`）

> 状态说明：以下对应 [`docs/performance/performance_optimization_safety_plan.md`](../performance/performance_optimization_safety_plan.md) 0.4.E 首期最小安全子集，已在当前代码实施并完成验证（`gofmt`/`vet`、全量 `go test ./...` 所有包 100% 覆盖率、全量 `go test -race -count=1 -shuffle=on ./...`、benchmark smoke 通过）；首期已提交 `23b1ca8`，字段私有化已提交 `a62472f`，第二批、第一批低风险与 Batch 3 实施位于已提交于 `a1ca29e` （见第 19–22 节）。旧基准数字仅作为第五轮历史基线，固定基线见 `testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 与 `next_batch_plan.md` §1.1。

- 已实施（按 0.4.E 六项）：
  - **Map / Space 快照与安全 API**：导出 `MapEntry[K,V]{Key,Value}`（包内保留 `mapEntry` 别名）；`SnapshotInto`/`RangeInto` 签名使用 `[]MapEntry`，复用前清理 `buf[:len(buf)]` 可见旧元素（要求原样传回上次返回切片，nil Map 同样清理）；新增 `CompareAndDelete`（值比较无回调、不可比较返回 false、nil 安全）；包内 `snapshotMapInto` helper；`Space.snapshotMembersInto` 不再直接访问 `clients.mu/m`，空间/客户端/服务端成员表字段已私有化（对外经 `Space.GetClients()`/`Client.GetSpaces()`/`Server.GetSpaces()` 访问），内部关键路径在 owner 锁下本地捕获 Map 指针消除 TOCTOU；成员缓冲归还清零完整 cap、最多 4 槽、`maxMemberBufCap=16384` 超限清理丢弃。
  - **预算条目/强关在途结算**：预算条目记录 `localBytes`/`globalBytes`/`globalCharged`/`globalServer`（释放按记录 owner、不读当前配置，`WSServer` 改变不泄漏）；`subtractLowerBound` 下界 CAS 不吞并发预留、下溢保持 0、重复释放幂等计异常；`inFlight` 单槽所有权 + `finalized`/claim busy 防出队→在途窗口泄漏与双扣，Close/强关/panic 结算预算但不清零 payload；新增 `ClientStats.BudgetAnomalies`/`ForceSettledEntries`、`ServerStats.BudgetAnomalies`/`ForceSettledEntries`（nil 安全）；默认逻辑计费不变。
  - **心跳与错误队列**：`CheckHeartbeat` 通过 `heartbeatScanMu` 单飞、每次扫描单一 `now`、owner 校验通过且 `triggerAsyncClose` CAS 成功才计 `HeartbeatTimeouts`/`HeartbeatCloseDispatch`；`cleanupClosedClients`/Close 删除使用 `CompareAndDelete` 指针身份；`ReportQueue` 固定上限 64，满时仅 `CLOSE_ERROR` 可挤出一条非关键任务，其他丢新并计数（`ReportQueueDropped`），late/关闭后单 worker 串行处理（无并发 `OnError`、不阻塞 Close）；`ClientStats.ReportQueueDropped` 已新增。
  - **connect 重连通知**：普通通知固定 256 ring（O(1) 出队/满淘汰计数）；终态通知独立可配置 `ReconnectConfig.TerminalNotifyQueueSize`（默认 64，合法 1..4096，非法配置返回 `ErrConfigInvalid`）；每会话拨号/创建前预留终态槽位，不合并不同会话 `OnClose`；槽满在锁外背压等待或返回 `ErrReconnectNotifyFull`；`Start` 槽位耗尽返回该错误、重连循环锁外等待不消耗重试预算，`CloseContext` 可返回聚合错误；新增 `TerminalNotifyBackpressureCount()`；停止先排空、`notifyDone` once；通知/失败/停止日志移出 `c.mu`/`notifyMu`；Start/失败/adopt 失败先 Close 消费槽位再幂等释放，修复槽位丢失/重复释放。
  - **Pool 等待/唤醒**：每次等待创建全新一次性 waiter/channel（取消 waiter/channel/timer free-list 复用），保留 O(1) 双向链表 FIFO 移除；`stateCh` 条件广播（关闭/`Tune`/active 归零 O(1) 广播），移除 drainQ/drainWaiter；`ctx.Done()/Err()` 锁外调用；`taskWrapper` defer 先释放名额再 panic/日志恢复并隔离 logger panic；公开 API/错误/`Stats` 语义保持，默认单池锁不分片；另提供 opt-in `internal/pkg/pool.ShardedPool`（未接入 Server）。**安全取舍**：等待路径分配/延迟较第五轮复用方案上升，旧基准数字不再代表当前代码。
  - **CI / 文档/默认策略**：`.github/workflows/ci.yml` 保留 gofmt/vet/mod verify/tidy diff、全量 race（至少一次）、逐包 100% 覆盖率、benchmark smoke、fuzz smoke；root/`connect`/`internal/pkg/pool` 关键并发包新增 `-race -count=3 -shuffle=on` 多轮压力回归（带 timeout，shuffle seed 随输出）；benchmark smoke 校验预期目标命中数量并保留 `-benchmem`；fuzz 自动枚举 root/`connect`/`internal/pkg/pool`（root 必须有目标，connect/pool 无目标跳过、新目标自动纳入，2s/目标、timeout）；新增 `Test.*Leak|Test.*Goroutine` 回归（明确非 goleak 门禁）；独立 `vulncheck` job 使用 `govulncheck@v1.1.4`（退出码 3 阻塞、工具/网络错误 warning、校验不改 `go.mod`/`go.sum`）。生产安全默认建议（全局预算默认关闭、慢消费者默认禁用）已文档化；README/`example/README.md`/性能分析/安全方案同步完成，不伪造 Stats 契约测试或 goleak 门禁。
- 当前状态（Batch 3 实施后；首期阶段限制保留为历史，最新状态见第 19–22 节）：
  - 心跳默认 `legacy` 仍 O(n) 全表扫描；Batch 3 #6 已实现 opt-in `shadow`/`index` 分桶时间轮索引（默认 legacy、`internal/clock` 注入心跳路径、fallback/预热状态机，见第 22 节）且无默认 index；Batch 3 已实现 opt-in `SharedPayloadSingleCharge`/`frameBudget`、空间异步广播 7a/认证执行器 7b、Stop 阶段 1/2（opt-in async 通知/`closeOutcome`/`StopAdaptiveConcurrency`）、connect Phase 2（Wait/背压/`SendContext*`/逐帧错误回调/`SendQueueStats`）与 faultpoint（含热路径 hook）/goleak/benchstat nightly；Map/Pool 分片已提供 opt-in（`NewShardedMap`/`ShardedPool`，默认未启用）；默认 sync `OnClosed` 边界不变，用户回调须非阻塞/快速返回，回调内阻塞由使用方负责。
  - Pool 旧 `Release`/`ReleaseTimeout`/`Tune` 在任务内仍禁止且不检测；第二批新增 opt-in `SubmitGuarded`/`RunGuarded` 与 `ReleaseContext`/`ReleaseTimeoutContext`/`TuneContext`（任务内自调用立即返回 `ErrReleaseFromTask`/`ErrTuneFromTask`，跨池/逃逸 ctx 按普通调用，guarded ctx 逃逸风险由使用方负责）；第一批新增 `IsTaskContext` 并接入 `Server.Stop` 前置检测（命中返回 `internal/pkg/pool.ErrReleaseFromTask`，不改变状态/不关闭 stopCh/不启动 goroutine/不累计指标/不聚合；旧 `Submit`/`SubmitContext`/`Run` 任务无令牌仍依赖 `StopTimeout`；提交辅助 API/池替换治理后置）。
  - `ReportQueue` 固定 64 仅对 `CLOSE_ERROR` 允许挤出非关键任务，其他满时丢弃新错误并计数（有界非无损）。
  - Pool 一次性 waiter/channel 导致基准分配/延迟上升（安全取舍，当前未重测、不编造新数值）。
  - Gate 0 `internal/clock`（已注入心跳/认证截止/读空闲/Pool 重试 timer 与 B18a connect 重连退避；其余生产 `time.*` 保持按可测试逻辑切片替换，真实 I/O/性能耗时保持真实时间）与 `round8_contract_test.go`（含 pool/connect 扩展契约）已实施；Batch 3 #5 已实施 `internal/faultpoint`（含热路径 hook）/goleak/pprof/benchstat nightly/CI 8 Job 与固定基线。


## 18. 字段私有化、回调责任与连接上限/后置项门禁（2026-12-20，已提交 `a62472f`）

### 字段私有化与访问器

本轮已将以下字段私有化，并补齐访问器（以最终提交代码为准）：

- `Space`：`Name` -> 私有；新增 `GetName() string`、`SetName(name string) error`（与 `Rename` 相同的事务语义：nil/空名/已删除/有成员改名/已注册重名拒绝，同名幂等，已注册同步更新注册表索引 key）。`Clients` -> 私有；新增 `GetClients() *Map[int64, *Client]`、`SetClients(*Map[int64, *Client])`。`SpaceAuth` -> 私有；已有 `SetSpaceAuth`，新增 `GetSpaceAuth() SpaceAuth`。`FatherSpace` -> 私有；已有 `SetFatherSpace`/`SetFatherSpaceChecked`，新增 `GetFatherSpace() *Space`。
- `Client`：`Spaces` -> 私有；新增 `GetSpaces() *Map[string, *Space]`、`SetSpaces(*Map[string, *Space])`。
- `Server`：`Spaces` -> 私有；新增 `GetSpaces() *Map[string, *Space]`、`SetSpaces(*Map[string, *Space])`。`Task` -> 私有；新增 `GetTask() *pool.Pool`、`SetTask(*pool.Pool)`。
- 语义边界：getter 返回内部并发安全 `*ws.Map` 指针用于兼容/查询，但成员/空间关系仍必须通过 `Join`/`Exit`/`DeleteClient`/`JoinSpace`/`DeleteSpace` 等事务 API 维护，直接修改 Map 元素仍可能绕过成员不变量；setter 在相应内部锁下替换字段（nil 安全），属于低层设置器，不用于日常成员维护。`Space.SpaceMutex`、`Client.Name`/`Status`、`Server.Config` 等不在本轮私有化范围，仍为导出字段，文档不宣称其已私有化。

### 用户回调阻塞责任

所有用户回调（`OnAuth`/`OnConnect`/`OnClose`/`OnClosed`/`OnError`/`OnBinary`/`OnText`/`OnPing`/`OnPong`/`SpaceAuth`/`OnHandshake`/`AuthProvider` 及事件回调等）必须非阻塞、快速返回。回调内部阻塞、死锁或耗时由使用方负责保证；框架只提供锁外调用、panic 隔离、有界并发/超时计数/有界队列等能力，不承诺强制终止回调。文档不再将“回调阻塞”描述为框架待解决缺陷/缺口；`OnClosed` 同步执行、`OnConnect`/`OnAuth` 残留计数与超时等属于明确契约与观测能力。

### 高连接数心跳扫描与连接上限

高连接数下 `legacy` 模式 O(n) 心跳扫描 CPU 属于预期/正常现象；框架已存在 `WSConfig.MaxConnections`（JSON `max_connections`，默认 10000，含 pending 预留；升级前通过 `server.go` 的 `reserveConn` 原子配额校验并返回 `ErrConnectionLimit`、`tryRegisterClient` 注册时复核；配置校验 `<0` 失败）用于限制连接数/资源上限。生产应按容量配置 `max_connections`，不需要新增同一个重复配置项；Batch 3 #6 心跳分桶时间轮索引已实施（opt-in：默认 legacy、shadow 先比对、index opt-in；分片轮转仅备选；`internal/clock` 已注入心跳写/读路径；详见 `next_batch_plan.md` §7.10.4/§7.10.5/§7.13）。

### 后置结构性优化项安全门禁

Batch 3 可实施项（心跳索引、共享帧单次计费、空间异步广播/认证执行器 7a/7b、Stop 阶段 0/1/2、connect Phase 1+2、faultpoint（含热路径 hook）/goleak/benchstat nightly/CI 拆分）均已在当前代码实施（已提交，见第 22 节与 `next_batch_plan.md` §7.13）；Map/Pool 分片已 opt-in 实施、ReportQueue 已内部化；截至 2026-12-24：Server 任务提交辅助 API（`SubmitTask/RunTask`/`SetTaskChecked`）与全运行期多代租约/旧池恰好一次释放（B17a）已完成，旧 Pool API/运行期 `SetTask` 已按 V2-12 移除；每 IP 限流/严格 TLS 默认（部署边界）仍范围外；用户回调阻塞由使用方负责、已有 `max_connections` 连接上限与安全门禁约定保持。

## 19. 第二批实现状态（2026-12-20，已落地；已提交于 `a1ca29e`，已提交）

> 说明：本节记录当前代码第二批实现（已提交；首期 `23b1ca8`/私有化 `a62472f` 已提交）；第一批低风险实施见第 21 节，Batch 3 实施见第 22 节；最新固定基线见 `testdata/bench/1.25.0-linux-amd64-410ee6f.txt` 与 `next_batch_plan.md` §1.1。首批/字段私有化状态见第 17、18 节，历史第 12/13/19/20 节中的“未实现/后置”描述以第 21/22 节及 `next_batch_plan.md` §7.13 的最新状态为准。

### A. Space 同步广播统一校验与收件人结构化错误（根包 `error.go`/`space.go`/`client.go`）

- 新增导出 `BroadcastErrorCategory string` 与 `BroadcastRecipientError`；构造 `NewBroadcastRecipientError(clientID int64, err error) *BroadcastRecipientError`；方法 `Error() string`、`Unwrap() error`、`ClientID() int64`、`Category() BroadcastErrorCategory`。`Error()` 返回底层原文、`Unwrap()` 保留 `errors.Is/As`；nil 接收者安全（`Error()` 为 `<nil>`、`Unwrap()` 为 nil、`ClientID()` 为 0、`Category()` 为 other）。
- 类别常量：`BroadcastErrorCategoryOther = "other"`、`BroadcastErrorCategoryAuth = "auth"`、`BroadcastErrorCategoryUnauthorized = "auth"`（别名）、`BroadcastErrorCategoryNotAuthenticated = "not_authenticated"`、`BroadcastErrorCategoryClientClosed = "client_closed"`、`BroadcastErrorCategoryClosed = "client_closed"`（别名）、`BroadcastErrorCategoryClientNotConnected = "client_not_connected"`、`BroadcastErrorCategoryNotConnected = "client_not_connected"`（别名）、`BroadcastErrorCategoryQueueFull = "queue_full"`、`BroadcastErrorCategoryQueuedBytesExceeded = "queued_bytes_exceeded"`、`BroadcastErrorCategoryWrite = "write"`、`BroadcastErrorCategoryWriteError = "write"`（别名）、`BroadcastErrorCategoryPanic = "panic"`、`BroadcastErrorCategoryInternal = "internal"`、`BroadcastErrorCategoryDeleted = "deleted"`、`BroadcastErrorCategorySpaceDeleted = "deleted"`（别名）。
- 包装边界：广播逐收件人错误与单播 `Space.Send/SendBytes/SendText/SendData` 目标校验/发送错误包装为 `*BroadcastRecipientError`；汇总错误 `space broadcast: N more recipient errors omitted` 与末尾 `ErrSpaceDeleted` 不包装；前置参数错误/空间 nil/已删除不包装；关闭/异步关闭成员静默跳过规则、最多 64 条样本与顺序不变。分类基于哨兵与错误文本启发式，普通无特征错误及部分 panic 普通 error 归 `other`（限制）。
- 同步广播无 `RecheckAuthOnSend` 时在单次 `Client.RWMutex -> SpaceMutex -> Map` 锁域内合并状态/成员/预算/入队并做最终精确 token/指针/deleted 复核（新增已持锁成员复核 helper `isCurrentMemberSpaceLocked`）；开启 `RecheckAuthOnSend` 时保持锁外回调+最终精确复核；`sendCh==nil` 释放全部锁后再同步网络写；慢消费者上报/错误回调锁外执行；无新增配置开关/旧路径开关，旧同步发送辅助 wrapper 已清理，生产路径统一经当前内部实现。

### B. Pool TaskGuard / checked API（`internal/pkg/pool`）

- 新错误 `ErrReleaseFromTask`、`ErrTuneFromTask`；新 API：`SubmitGuarded(ctx context.Context, task func(context.Context)) error`、`RunGuarded(ctx context.Context, task func(context.Context) error) error`、`ReleaseContext(ctx context.Context) error`、`ReleaseTimeoutContext(ctx context.Context, timeout time.Duration) error`、`TuneContext(ctx context.Context, size int) error`（`ctx == nil` 等价 `context.Background()`）。
- 每任务唯一令牌（池指针 + 原子递增 id + active 标记）；仅任务真正开始执行时激活，返回/panic 清理；提交失败/准入取消/重试中止/执行前 ctx 取消跳过不激活。包装 context 保留父 ctx Deadline/Done/Err/Value 语义；任务内通过该 ctx 调用 checked API 立即返回 `ErrReleaseFromTask`/`ErrTuneFromTask`，不关闭池、不增加 release 计数、不调整容量、不等待自身。跨池令牌、任务结束后逃逸令牌或普通外部 ctx 按普通外部调用处理；子协程在任务仍活跃期间继承该 ctx 仍会被识别并拒绝，任务结束后令牌失效；guarded ctx 不应跨任务/跨协程逃逸（风险由使用方承担）。旧 `Submit`/`SubmitContext`/`Run` 与旧 `Release`/`ReleaseTimeout`/`Tune` 语义/限制不变（旧 Release/ReleaseTimeout/Tune 任务内仍禁止且不检测）；不新增 `Stats`；第一批低风险已补 `IsTaskContext` 与 `Server.Stop` 前置检测（收敛版，见第 21 节；旧任务未携带令牌）。

### C. Connect opt-in 异步发送（`connect/`）

- `SendQueueConfig{Enabled bool; Size int; MaxQueuedBytes int64; WriteTimeout time.Duration; CloseDrainTimeout time.Duration}` 与 `ClientConfig.SendQueue`；零值 `Enabled=false` 完全保持同步旧行为、不启动 worker；启用时默认 `Size=256`、`MaxQueuedBytes=64MB`、`WriteTimeout` 继承 `ClientConfig.WriteTimeout`（默认 10s）、`CloseDrainTimeout=1s`；任意负值配置错误包装 `ws.ErrConfigInvalid`（`Size→ConfigErrorCodeSendQueueSize`、`MaxQueuedBytes→ConfigErrorCodeMaxQueuedBytes`、`WriteTimeout/CloseDrainTimeout→ConfigErrorCodeWriteTimeout`）；构造时快照不支持热切换；`ReconnectClient` 每会话独立队列，不跨重连复用（初始 AUTH 在 `Listen/Start` 前走同步单写）。
- 异步模式 `Send*`/`SendData` 返回 `nil` 表示已入队（帧锁外拷贝/构造）；错误：`ErrSendQueueFull`、`ErrQueuedBytesExceeded`、未 Start/关闭/关闭中包装 `ErrClientClosed`、未认证包装 `ErrNotAuthenticated`、认证进行中重入包装 `ErrAlreadyAuthenticated`。预算含排队+在途，出队/失败清引用释预算，不用 `sync.Pool`。
- 单写 worker 在 `Start` 启动（未 Start 拒绝且不自动启动）；`SendAuthData` Start 前同步单写，Start 后作为队首屏障等待真实写结果；心跳单 pending 插入不占队列容量/预算、不被满队列拒绝；`Ping/Pong` 保持 `WriteControl` 绕过队列（但 gorilla 内部控制帧与慢写共享控制超时边界）；真实写错误致命关闭、清队列/预算/引用、唤醒等待者、关闭连接并上报 `WRITE_MESSAGE_ERROR`（worker panic 上报 `RECOVER_ERROR`）；排空超时/ctx 取消不 poisoning 队列；关闭按门闩→排空（受 `CloseDrainTimeout`/ctx）→强关→worker 退出→`finishClose`→`closeDone` 收敛，重试收敛、worker/关闭回调内重入返回 `ErrCloseInProgress`；默认同步 Close 行为不变（close owner ctx 传入但兼容）。第一批低风险已补：锁内 ctx 移出、每会话有界 16 槽错误通知（慢 `OnError` 不阻塞 worker/Close/`closeDone`，满淘汰最旧并记日志/递增公开 `AsyncErrorDroppedCount()` 可查询，未新增 Stats 结构，错误仍经 `OnError`/Close 结果/`closeReason` 可见）、`asyncCloseSession` 有界等待/50–250ms 强制关闭宽限/延迟收尾（`closeDone` 仍晚于 worker 退出）、async send/close/error-notify benchmark，详见第 21 节。
- Phase 1 原限制已在 Batch 3 #3 Phase 2 补齐：`FullPolicy=wait` 有界 FIFO 等待/`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、公开 `SendQueueStats()`；默认仍 Reject/同步，外部直持 `SendMutex`/直写 `Conn` 不兼容。

### D. 当前剩余 / 延后项（2026-12-24 收尾更新：B16–B23 已完成；下列为历史时点记录）

- Batch 3 可实施项（#1 共享帧单次计费、#2 Stop 阶段 0/1/2、#3 Connect Phase 2、#5 faultpoint（含热路径 hook）/goleak/benchstat/nightly/CI 拆分/固定基线、#6 心跳分桶时间轮索引、#7a 异步广播、#7b 有界认证执行器）均已在当前代码实施（已提交，见第 22 节与 `next_batch_plan.md` §7.13）；Map/Pool 分片已实施 opt-in（默认路径不变）、ReportQueue 已抽取至 `internal/clientstate`；截至 2026-12-24：B16–B23 已完成 `OutboxQueue`/Phase 2b/registry/拆锁/owner 抽取、SpaceManager 单一数据源、字段/锁私有化、live Map 收紧、协议 v2 默认/畸形帧严格默认（V2-5/V2-6）、TLS 热更新 opt-in、gin/Kratos 根包移除、旧 Pool API/运行期 `SetTask` 移除、多代池租约、日志采样/限流、Prometheus Histogram、Pool 锁采样与 NOTICE 定稿；当前仅余范围外四项（每 IP 限流/严格 TLS 默认/Origin 白名单/服务端 AUTH ACK 与会话恢复）与发布流程项。用户回调阻塞由使用方负责保证快速返回，框架只提供锁外调用/panic 隔离/有界能力；连接规模使用已有 `max_connections`。

## 20. 下一批后置优化实施方案（Batch 3，2026-12-20 历史方案；第二批/第一批低风险/Batch 3 可实施项已完成，B16–B23 已收尾）

- 完整实施方案、现状证据/基线、配置/API 契约、逐项安全设计、风险/回滚、测试矩阵、文件所有权见 [`docs/performance/performance_optimization_next_batch_plan.md`](../performance/performance_optimization_next_batch_plan.md)；其中已冻结契约见 §7.10/§7.12（§7.11 保留历史清单）。
- 评审结论：8 个专项子代理认为方向正确但需修改/分批后实施，完整记录见 [`docs/performance/performance_optimization_next_batch_review.md`](../performance/performance_optimization_next_batch_review.md)，修订后范围/依赖/契约与调整路线见 [`docs/performance/performance_optimization_next_batch_plan.md`](../performance/performance_optimization_next_batch_plan.md) §7（以 §7/§7.10 为准：已冻结决定按 §7.10/§7.12，§7.11 为历史清单；先提交批二/基线；#2 阶段0、#4 IsTaskContext+Stop 检测、#5 最小集先做；#1/#3 次之；#6 先 clock+谓词+shadow，index 后置；#7 拆 7a 无认证核心/7b 认证执行器后置（最终 7a/7b 均已实施）；Map/Pool 分片默认化待基准（后续已提供 opt-in 能力）；零拷贝/帧池原不做，2026-12-22 已追加解冻纳入 P6-2）。
- 当前进度（2026-12-20，已提交于 `a1ca29e`；首期 `23b1ca8`/私有化 `a62472f` 已提交）：**第二批 + 第一批低风险 + Batch 3 可实施项均已实施**——Space 同步统一校验/结构化错误、Pool TaskGuard/checked API 与 `IsTaskContext`+`Server.Stop` 前置检测、connect Phase 1+2（`SendQueue`、Wait/`SendContext*`/`OnAsyncSendError`/`SendFailure`/`SendQueueStats`）、#1 共享帧单次计费、#2 Stop 阶段 0/1/2（`StopNotifyMode`/`closeOutcome`/`StopAdaptiveConcurrency`/`drainCallbacks`）、#5 `internal/faultpoint`（含热路径 hook）/`internal/goleakutil`/CI 8 Job/nightly benchstat/`testdata/bench` 基线/`round8_contract_test` 扩展契约、#6 心跳分桶时间轮索引（默认 legacy、shadow/index opt-in）、#7a 空间异步广播、#7b 有界认证执行器；截至 2026-12-24：原“仍延后/冻结”的 Server 任务提交辅助 API（`SubmitTask/RunTask`/`SetTaskChecked`）、全运行期多代池租约/旧池恰好一次释放（B17a）与旧 Pool API/运行期 `SetTask` 移除（V2-12）均已完成；每 IP 限流/严格 TLS 默认属部署边界仍范围外；Map/Pool 分片已 opt-in 实施。详细状态见第 22 节与 `next_batch_plan.md` §7.13。
- 候选范围（原草案，按 §7 收敛）：① 共享帧预算物理单次计费 opt-in（默认 `SharedPayloadSingleCharge=false`，`frameBudget` 引用计数，无 claim 槽数组/不清零 payload）；② Stop 异步通知 opt-in/阶段耗时与状态机/自适应并发（默认同步 `OnClosed` 完成边界不变；终端槽预准入、无内联降级；自适应并发默认 false）；③ Connect 异步发送 Phase 2（有界 Wait/背压、异步错误通知、Close/Stop 预算整合，默认 Reject/同步不变）；④ Pool TaskGuard 接入 `Server.Stop/releaseTask` 与任务提交辅助 API（新 API opt-in）；⑤ 观测与门禁基础（实例 clock/faultpoint、goleak/pprof、benchstat/nightly、Stats/README 契约测试）；⑥ 心跳分桶时间轮索引/桶级最小堆 opt-in（分片轮转仅作备选/基准对照，§7.10.4；`HeartbeatScanMode=legacy/shadow/index`，默认 legacy、shadow 先比对零差异后 index opt-in，依赖 #5 clock/基线，根包 owner 串行）；⑦ 空间 opt-in 异步广播/分片 worker/有界认证执行器（新异步 API + `SpaceBroadcastAsyncEnabled=false` 默认关闭；Server 级固定 worker/有界队列/整任务准入/分片 FIFO/Delete-Stop-Close 生命周期；阶段 1 禁认证回调、阶段 2 固定槽位失败关闭执行器；依赖 #1 帧预算与 #2 Stop/关闭契约，根包 owner 串行，高风险）。
- 暂不纳入本批默认启用（历史）：Map/Pool 分片（opt-in 能力已提供，B22 评审后仍保持 opt-in、默认 `NewMap`/单 Pool 路径不变）；公开零拷贝/帧池（2026-12-22 已追加解冻并纳入 `docs/design/unfrozen_plans_replan.md` P6-2，B22 后保持 opt-in）；每 IP 限流/默认安全默认策略变更（部署边界）。服务端 AUTH ACK/会话恢复属于范围外事项，见 [`scope_boundaries.md`](scope_boundaries.md)，不计入本批或未实施项。原暂不纳入的 6/7 项已纳入 Batch 3 并已实施（#6 opt-in 索引、#7a 异步广播、#7b 有界认证执行器，默认关闭/旧同步 API 不变，见第 22 节）。
- 约束：所有后置项必须先解决对应安全风险并通过 shadow/opt-in/回滚、故障注入、race/stress、逐包 100% 覆盖率与 benchmark 门禁后才实施；用户回调阻塞/耗时由使用方负责保证非阻塞/快速返回，框架不承诺强制终止回调；字段私有化与既有 `max_connections` 现状已在前述章节记录。已冻结契约见方案 §7.10/§7.12（含 Close/Stop 等待预算、Stop 通知配置、frameBudget 状态机、心跳分桶/shadow/fallback、7b `ErrWouldBlock`、#3 Wait/SendContext、#7 7a/7b、#5 门禁、#6 命名、#1/#2/#4 发布项）；§7.11 保留评审历史清单。

## 21. 第一批低风险实施状态（2026-12-20，已提交于 `a1ca29e`）

> 口径：按 Batch 3 评审修订 §7.8 实施的第一批低风险位于已提交于 `a1ca29e` （首期 `23b1ca8`/私有化 `a62472f` 已提交）；本轮仅文档同步，未改 Go/测试/CI/NOTICE；文档更新后已复跑 `git diff --check`、全量 `go test ./...` 与 `go test -race -count=1 -shuffle=on ./...` 通过。默认行为不变（connect 同步默认、Stop 默认 sync、旧 Pool API/限制不变）。完整细节见 `docs/performance/performance_optimization_analysis.md` 与 `docs/performance/performance_optimization_safety_plan.md` 第一批状态节。

- **Gate 0 clock/契约及 #5 门禁**：新增 `internal/clock` 最小实例时钟包（`Clock`/`Timer`/`Real`/`Default`/`Or`/`Fake`/`NewFake`/`Advance`；无包级可变时钟、显式注入；已注入心跳索引写/读路径，截至 2026-12-24 已接入认证截止/读空闲/Pool 重试 timer 与 B18a connect 重连退避，其余生产 `time.*` 按可测试逻辑切片替换、真实 I/O/性能耗时保持真实时间）；新增根包 `round8_contract_test.go` 反射校验 `WSConfig`/`ServerStats`/`ClientStats`/`connect.SendQueueConfig`/`SendQueueStats`/`pool.Stats` 契约；Batch 3 #5 已实施 `internal/faultpoint`（正常空实现/`ws_faultinject` 构建与生产热路径 hook）、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job 拆分、nightly benchstat/pprof 与 `testdata/bench` 固定基线。
- **connect 前置修复**：`connect/client.go`/`async_send.go`/`clientServer.go` 锁内 ctx 方法移出；异步错误改为每会话唯一懒启动有界 16 槽环形通知队列（满淘汰最旧并记日志/递增公开 `AsyncErrorDroppedCount()`，未新增 Stats 结构；慢 `OnError` 不阻塞发送 worker/`Close`/`closeDone`；错误仍经 `OnError`/Close 结果/`closeReason` 可见；通知回调内重入 Close 返回 `ErrCloseInProgress`；同步模式保持同步上报）；`asyncCloseSession` 有界等待 worker（排空受 `CloseDrainTimeout`/ctx 约束，强制关闭后 50–250ms 宽限且受未到期 ctx deadline 收紧；未退出由唯一收尾协程等待 worker 真正退出后完成 `finishClose`/`closeDone`，`closeDone` 仍晚于 worker 退出；重试等待 `closeDone` 收敛）；新增 async send/close/error-notify benchmark（不编造数值）。
- **Pool `IsTaskContext` + `Server.Stop` 检测**：`(*Pool).IsTaskContext(ctx) bool` 纯查询（nil/普通/跨池/结束/panic/取消跳过/提交失败逃逸 ctx false；派生 ctx 活跃期含子协程 true；不改变状态/不关闭等待/不启 goroutine、锁外 `ctx.Value`）；`Stop(ctx)` 状态机前检查当前 `GetTask().IsTaskContext(ctx)`，命中返回 `internal/pkg/pool.ErrReleaseFromTask`（根包未导出同名公开别名；不改变状态/不关闭 stopCh/不启动 goroutine/不累计 StopAttempts 或阶段耗时/不聚合；派生 ctx 同命中，逃逸/跨池/普通/旧任务走正常 Stop）；旧 `Submit`/`SubmitContext`/`Run` 任务无令牌，任务内 Stop 仍依赖 `StopTimeout`；`SubmitTask/RunTask`/`SetTaskChecked` 已实现，截至 2026-12-24 全运行期多代池租约/旧池恰好一次释放已完成（B17a），旧 Pool API/运行期静默换池 `SetTask` 已按 V2-12 移除。
- **Stop 阶段 0 指标/`closingEntry`**：`ServerStats` 新增 `StopAttempts`/`StopLastErrorStage`/`StopHeartbeatNanos`/`StopInFlightNanos`/`StopHTTPShutdownNanos`/`StopWaitGroupNanos`/`StopReleaseTaskNanos`/`StopClearSpacesNanos`/`ClosingClientsRunning`/`ClosingClientsQueued`；`StopLastErrorStage` 失败阶段成功清空、未执行后续阶段不刷新耗时；私有 `closingEntry` 仅在 worker 退出后删除；默认 Stop/Close 行为不变；Batch 3 #2 已补齐阶段 1/2（`closeOutcome`/opt-in async 通知/终端槽预准入/两阶段等待/`ErrStopCallbacksPending`/`drainCallbacks`/`StopAdaptiveConcurrency`），默认 sync 边界保持，见第 22 节。
- **测试/验证**：新增 `internal/clock/clock_test.go`、`round8_contract_test.go`、`internal/pkg/pool/safety_isctx_test.go`、`round9_stop_phase_test.go`、`connect/async_send_hardening_test.go`、Batch 3 各专项测试/基准与 `faultpoint`/`goleak` 用例；当前代码验证记录：全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .`、`git diff --check` 均通过；`round8_contract_test.go` 已覆盖 `pool.Stats`/`SendQueueConfig`/`SendQueueStats`；`round9_stop_phase_test.go` 当时的白盒状态注入/短超时已在 B15 迁移为行为断言与集中 helper，B23 P8-2 完成非根包测试治理，根包仅保留集中 helper。

## 22. Batch 3 实施状态（2026-12-20，已提交于 `a1ca29e`；详见 `docs/performance/performance_optimization_next_batch_plan.md` §7.13）

- **#1 共享帧单次计费（已实施）**：`WSConfig.SharedPayloadSingleCharge` 默认 false；`frameBudget` 状态机/claim 位图/强关结算/空间广播资格整场回退、ServerStats 预算字段与测试/基准；默认 logical 路径不变。
- **#2 Stop 阶段 0/1/2（已实施）**：`StopNotifyMode/Workers/QueueSize/ErrorQueueSize/TimeoutSeconds`、`closeOutcome`、终端槽预准入、固定 notifier/错误队列、两阶段等待/`ErrStopCallbacksPending`、阶段持久化/`drainCallbacks` 前置 `clearSpaces`、`StopAdaptiveConcurrency`/clamp 并发；默认 sync 行为不变。
- **#3 Connect Phase 2（已实施）**：`FullPolicy=wait` 有界 FIFO/拒绝/取消/关闭唤醒、`WaitTimeout`/`MaxWaiters`/`MaxWaiterBytes`、`SendContext*`/`ReconnectClient` 透传、统一 notifier/`OnAsyncSendError`/聚合 `SendFailure`、`SendQueueStats()`；默认 Reject/同步不变。
- **#4 收敛版（已实施）**：`Pool.IsTaskContext` + `Server.Stop` 前置检测；`SubmitTask/RunTask`/`SetTaskChecked` 已实现；截至 2026-12-24 全运行期多代池租约/旧池恰好一次释放已完成（B17a），旧 Pool API/运行期 `SetTask` 已移除（V2-12）。
- **#5 观测门禁与测试治理（已实施）**：`internal/faultpoint`（正常空实现/`ws_faultinject` 构建及生产热路径 hook）、`internal/goleakutil`（goleak v1.3.0）、CI 8 Job 拆分、`nightly.yml`（benchstat 固定伪版本/时间门禁/fuzz/goleak/pprof）、`testdata/bench` 固定基线、`round8_contract_test` 扩展 pool/connect 契约。
- **#6 心跳分桶时间轮索引（已实施）**：`HeartbeatScanMode=legacy/shadow/index`/`HeartbeatScanShards`、单调投影/固定 monoOrigin、分桶时间轮/shadow/index/compat 通道、健康检查/fallback 粘滞/校准/预热状态机与 Stats；默认 legacy 不变。
- **#7a 空间无认证异步广播（已实施）**：6 个 `SpaceBroadcast*` 配置、`SendAllSpace*Async`/`BroadcastTask`/`BroadcastResult`、有界 hub/coordinator/shard worker、独立异步最终入队、同 Space 整任务串行 FIFO（`coord.active`/`coord.pending` 任务级串行 + clientID 分片 FIFO，保证同 Space 同一收件人跨广播按提交顺序，无细粒度 sequence gate）、Delete/Stop/Close 生命周期、16 个 `SpaceBroadcast*` Stats。
- **#7b 空间有界认证执行器（已实施）**：`SpaceBroadcastAuthWorkers`/`SpaceBroadcastAuthTimeoutSeconds`（配置错误码 1036/1037）、每 Space 原子 `policyVersion` 与任务绑定 `(authFunc,policyVersion)`、独立有界槽位（只在真实回调返回后释放、残留≤槽位数）、超时/panic/拒绝 fail-closed、槽位耗尽 `ErrSpaceBroadcastAuthCapacity`、无细粒度 sequence gate；同 Space 同一收件人跨广播 FIFO 由每 Space 整任务串行（`coord.active`/`pending`，前序任务全部认证请求 settled/超时后才派发下一任务）与 clientID 分片 FIFO 保证，任务级 `pendingAuth` 仅用于认证请求计数收敛、`BroadcastTask.Wait` 同 goroutine 重入 `ErrWouldBlock`、挂死回调不阻塞 worker/Stop 收敛、Auth* Stats。
- **验证记录**：全量 `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -race -count=3 -shuffle=on .`、`go test -tags ws_faultinject -race -count=1 ./...`、逐包 100% 覆盖率、`go vet ./...`、`gofmt -l .`、`git diff --check` 均通过。
- **已实施（2026-12-22 修订）**：Map/Pool opt-in 分片（`ws.NewShardedMap`/`ws.Map.ShardCount`、`internal/pkg/pool.ShardedPool`）、`internal/clientstate.ReportQueue`（Phase 1a）；后续提交 `920be12` 追加实施 Phase 1b-1/1b-2/1d-1/1d-2/1d-3/2a（`waitReadyWithAbort`/`budget.Claims`/`CloseResult`/`Outbox`/`LocalBudget`/`serverstate.State/StopProgress`）、Phase 4/5 非破坏切片（删除 helper 收敛/只读快照/访问器）、框架无关 HTTP `UpgradeHTTP/ServeHTTP`、最小 Health API、限频日志 `logNow`、`protocol.EncodeFrame` 与认证读截止时钟边界修正，以及第三轮审查缺陷修复；完整剩余/已解冻重规划项与证据以 `docs/performance/remaining_plans_status.md` 与 `docs/design/unfrozen_plans_replan.md` 为准。
- **当前剩余/延后（2026-12-23 历史时点；截至 2026-12-24 均已收尾）**：Server `SubmitTask/RunTask`、`SetTaskChecked`、旧 Pool API `LegacySelfCallDetection`（历史 opt-in；现为 Deprecated 兼容字段默认 false 无行为影响）已实现，全运行期多代池租约/旧池恰好一次释放已完成（B17a）；`Server.clients` 分片 opt-in 试点、traceparent/Prometheus（含 Histogram）/logsample/lograte 已实现并接入（B18b/B18c；默认关闭零包装/独立 opt-in）；每 IP 限流/严格 TLS 默认/Origin 白名单仍属部署边界；根包 SpaceManager 单一数据源、公共字段/锁私有化、gin/Kratos 根包移除、协议 v2 默认（V2-5 `auto`/V2-6 `strict`）等已按 B20/B21/B22 落地，见 `v2_breaking_changes.md`；生产 `time.*` 按可测试逻辑切片替换，connect 重连退避 clock 已接入（B18a）；待办/发布流程项（不限于范围外四项：Server.Task 接入评估、LegacySelfCallDetection 开关评估、专项 profile/FramePool GC profile、迁移说明/回滚演练/正式评审、生产长期 shadow、ubuntu-latest benchstat、正式 release signoff）（见 `remaining_batches_blockers.md`）。
