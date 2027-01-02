# PF-09 / PF-10 零拷贝与协议热路径设计评审（2026-12-31）

> **2027-01-01 后续实施备注（未提交；历史评审原文保留）**：`internal/protocol` 已新增 `DecodeFrameView`/`EncodeFramePooled`/`DecodeFramePooled`/`PooledBuffer`（独占租约/重复 Release 防二次 Put/池不可用回退独立分配），`internal/framepool` 增加来源跟踪/防重复 Put，`internal/logsample` 改为 16 分片锁，新增 `internal/protocol/pf09_view_pool_test.go`、`internal/framepool/hardening_test.go`、`internal/logsample/pf10_lock_bench_test.go` 及基准；**默认 API 自动接入 FramePool 与默认 DecodeFrame view 仍未启用**，默认安全拷贝边界保持；NO-GO 自动接入结论保留。**2027-01-01 后续补充**：Round6 A2 共享协商状态机下沉 `internal/protocol/negotiation.go` 并统一 `internal/config.ValidateProtocolConfig`，修复 connect `protocolErr`/畸形帧阈值/错误码与根包不一致；A6 lockgraph 扫描器增强与 releasecheck 文档数字校验（当前 119/103/197）；A7 `state_ownership_external_test.go` 公共契约测试。

## 1. 状态声明

本文是仓库内设计评审，依据 `e24faca` 加当前未提交实现撰写。目标是收敛延后项 PF-09/PF-10 的范围与门禁，**不改变任何默认行为或公开 API，不构成外部签核**；文中未做任何新测量，不引用推测数字。

## 2. 当前实现核对

- `internal/protocol/codec.go:104-105`：`CodecV1.DecodeFrame` 仍 `make` + `copy` 返回独立 payload；`internal/protocol/version.go:103-104` 的 `CodecV2.DecodeFrame` 同样拷贝。对外拷贝契约在注释与实现中保持一致。
- `owned_payload.go:10-29`：`FramePool` 仅作为 `internal/framepool` 的公开 opt-in 别名与 `NewFramePool`；`internal/framepool/framepool.go:14-16,75-77` 零值 Pool 禁用（禁用行为见 `Acquire:106-116`/`Put:168-172`），`framepool_test.go:55` 覆盖。
- 共享帧/owned 路径已存在：`internal/clientstate/payload_lease.go:52-187` 定义 `PayloadLease`，`owned_payload.go:37-105` 为 `sharedPayloadOwner`；空间广播 owned 路径 `space.go:1360-1389` 仅在 `onRelease!=nil` 时经 `callOwnedPayload`（单播 owned API `space.go:1818-1819,1957-1958` 在 `onRelease==nil` 时仍创建租约并关闭复制，`client.go:2454-2455,2511-2513`）；`space.go:1735/1807` 提供 `SendAllBytesOwned`/`SendBytesOwned`；`client.go:1808` 的 `sendPreparedForSpaceFinalWithLease` 在租约存在时关闭额外拷贝。默认路径边界：空间广播先单次复制后只读共享（`space.go:1527-1535,1573-1582`）；`Client.SendData` 使用独占新帧 `enqueue(..., false)`（`client.go:2535-2539`）；`Client.Send/SendText` 等按 `copyData=true` 逐发送复制（`client.go:1748` 为入队分支，不代表全部默认路径）。
- 日志采样 `internal/logsample/logsample.go:146-148` 为单 `sync.Mutex` + `map[recordKey]*keyState`；`Handle`（`:216`）经 `allowNow`（`:370`）持锁读时钟并判定；ASCII 安全标记/级别旁路通过 `asciiContainsFold` 无分配折叠（`:294-301`），非 ASCII 仍使用 `strings.ToLower`（`:310,324`）。

## 3. 设计选项

**A. 内部只读 payload view**：新增仅供同步回调使用的 `DecodeFrameView`，返回 `frame[header:]`，不进入 API。
- 收益：同步解码路径省一次分配/拷贝；成本：所有消费者需审计生命周期。
- 失败模式：回调保存切片、异步入队、跨 goroutine 使用、调用方复用读缓冲导致悬垂/篡改。必须规定回调路径同步交付且不得保留，队列/异步/缓存/跨协程边界一律复制。
- 回滚：内部函数删除即可，不影响公开 API；无需公开 API 变更。

**B. FramePool 自动接入生产热路径**：默认发送/接收内部 Acquire/Put。
- 收益：降低 GC 压力与分配；成本：需在 writer/队列/关闭/丢弃/panic 全路径精确归还。
- 失败模式：双重 Put（ABA）、writer 未退出即复用（UAF）、租约泄漏、关闭竞态、长帧滞留内存。现有 `PayloadLease` 可复用，但自动接入需全局状态机与故障注入验证。
- 回滚：配置开关默认关；但引入默认内部状态仍属行为变化，需谨慎。**涉及内部默认语义变化，暂不引入。**

**C. 日志采样分片锁 / 字节匹配**：按 level/哈希分片，或消息字节直匹配。
- 判断：当前单锁仅在采样启用的日志热路径生效，且 `log_sample_enabled` 默认 `false`（见默认化决策），`keep()` 已有无分配折叠。若无固定环境 profile 证明锁争用或分配占主导，属微开销，**无收益不做**。若未来分片，须保持 level+message 语义、Error/KeepAttr/AlwaysKeep 旁路、MaxKeys 驱逐与时钟顺序不变；回滚简单，无公开 API 变更。

## 4. 必须保持的不变量

payload 所有权清晰：默认安全拷贝不退化；回调、队列、异步、跨 goroutine 边界必须复制或持有 `PayloadLease`；无 UAF、双重释放与数据竞争。`FramePool` 零值禁用、只保留 Put 成功的 writer 退出后缓冲。日志采样语义与配额/旁路不变。协议 v1/v2 golden 帧与 fuzz 行为不变。

## 5. 验证方案

收益须由固定环境 `go test -bench` + `pprof` alloc/CPU/block/mutex 证明（对比 baseline，用 benchstat）。安全门禁：`-race`、故障注入（panic/关闭/丢弃/强制 abort）、`goleak`、协议 golden/fuzz、RSS/GC 观测、相关包 100% 覆盖。任一收益项证据不足则记录并关闭不改。

## 6. 决策建议

本轮维持 **NO-GO：FramePool 自动接入、默认零拷贝与日志采样锁深化均延后**。前置证据：生产/固定负载 profile 显示 decode 拷贝或 GC 为主要瓶颈，且日志采样争用可复现。最小实验仅做 profile/基准：对 DecodeFrame view 与 FramePool 做独立对照基准，不改默认路径与导出 API；达标后再评审租约/所有权实现。相关文档：`docs/performance/performance_architecture_fix_plan_2026-12-30.md`、`remaining_items_disposition_2026-12-31.md`、`prf2_defaultization_decision_2026-12-31.md`、`performance_implementation_review_2026-12-31.md`、`../design/defaultization_evidence.md`、[`deferred_design_reviews_verification_2027-01-01.md`](deferred_design_reviews_verification_2027-01-01.md)。

## 7. 核对修订（2027-01-01）

- 默认/opt-in 边界：空间默认广播先单次复制后只读共享（`space.go:1527-1535,1573-1582`），`Client.SendData` 使用独占新帧（`client.go:2535-2539`）；**空间广播** owned 租约路径仅 `onRelease!=nil` 生效（`space.go:1360-1389`），单播 owned API 在 `onRelease==nil` 时仍创建 `PayloadLease`（`space.go:1818-1819,1957-1958`、`client.go:2454-2455,2511-2513`）；NO-GO 仅指剩余子项（FramePool 自动接入、默认 DecodeFrame view、日志采样分片锁），已默认落地子集不应写成未实施。
- 安全/验证补充：FramePool `Put` 不校验缓冲来源/重复 Put（`internal/framepool/framepool.go:154-185`），自动接入前需来源/状态跟踪或受控封装，验证补并发 double-Put/重复 Acquire/writer 未退出即 Put；内部 view 需非逃逸/消费者审计与 `CodecV1/V2.DecodeFrame` 等价对照；明确环境/样本数/benchstat 阈值/soak 与日志采样争用基准/pprof；补 §6 最小实验日志采样争用对照基准与 mutex/block profile 或明确触发条件。
- 引文修正：`internal/framepool/framepool.go:14-16,75-77`（零值禁用见 `Acquire:106-116`/`Put:168-172`）、`internal/clientstate/payload_lease.go:52-187`、`internal/protocol/version.go:103-104`；ASCII 安全标记无分配折叠、非 ASCII 仍 `strings.ToLower`（`internal/logsample/logsample.go:294-324`）。
