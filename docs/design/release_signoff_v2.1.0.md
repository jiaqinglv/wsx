# v2.1.0 发布签核记录（2026-12-28）

> 版本：**v2.1.0（2026-12-28）**；发布提交：从 `perf/profile-evidence-dial-rate`（PR #1）快进合并至 `main` 并打标签 `v2.1.0`。发布依据：用户于 2026-12-27 明确指示“直接发布”。本记录如实列明本地门禁与已知残余/豁免，不伪造外部生产环境或独立 reviewer 签核。

## 1. 发布范围

- 包含 `v2.0.0`（`v2.0.0` tag）之后的全部 `Unreleased` 变更，已定稿为 `CHANGELOG.md` `## [v2.1.0] - 2026-12-28`：
  - P1-1 升级并发准入（`max_concurrent_upgrades` opt-in）、security-scale 10k 验证、loadtest `-dial-rate`/`-source-ips`/`-max-goroutines`/`-dial-rate` 与独立进程 server/driver 模式、nightly smoke 门禁；
  - P1-2 广播可观测性/opt-in 批处理、写完成/排队 p50/p95/p99 直方图、writer 池 opt-in P0–P3（含分片调度、惰性队列内存、关闭类写错误分类、慢消费者模拟/压力验证、pool8 50k r2、10 分钟 50k soak r3）；
  - P1-3 connect 每连接持久 goroutine 3→2（`context.AfterFunc`）、OutboxQueue 惰性环形缓冲；
  - B1/B2/B3 注册表/回调控制/连接写路径优化、P1-2 目标评审、异步广播版本 shadow、Prometheus `CallbackMetricsText`/`WriteCallbackMetrics`；
  - 日志采样并发配额修复、`connect` 脱敏安全解包、`TestCov100RemainingRootEdges` 竞态死锁修复、审计发现的 `Stop` 完成判定/池启动失败入队/快照顺序/loadtest 广播窗口竞态修复。
- 默认路径行为保持 `v2.0.0` 契约：writer 池保持 `writer_pool_enabled=false` opt-in、`writer_pool_workers=0→4`；其余 opt-in 默认关闭；范围外四项未实现。

## 2. 本地发布门禁（发布前执行）

- `gofmt -l .`（无输出）、`git diff --check`、`go mod verify`、`go vet ./...`；
- `go run scripts/releasecheck/main.go -base v2.0.0`（含文档 Baseline/link、go.mod 未变更、关键契约测试、diff whitespace）；
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`：`OK (80 nodes, 42 edges, 143 unresolved)`；
- `go test -count=1 ./...`、`go test -race -count=1 -shuffle=on ./...`、`go test -tags ws_faultinject -race -count=1 -shuffle=on ./...`（关键并发包按 release workflow 可加 `-count=3`）；
- `go list -deps .` 核对根包无 gin/Kratos 依赖（与 `v2.0.0` 一致）。

实际执行结果回填见 §4。

## 3. 已知残余与豁免（直接发布授权）

以下项在本轮未完成，按用户 2026-12-27“直接发布”授权随 v2.1.0 发布并记录豁免/后续：

- P1-2 原 10k/20k 尾延迟数值目标未通过，已拆分为 Server fanout / 写完成 / 端到端交付 / 容量四层 SLO 提案，阈值与 writer 池默认/模板启用策略待正式评审；当前 writer 池保持 opt-in 默认关闭。
- 50k 长稳：按 2026-12-27 决策**不做 30 分钟测试**；以 10 分钟 pool4 50k soak r3 通过（100% echo/广播、活跃写错误 0、RSS 1.07–1.33GiB 稳定）作为当前本地稳定性证据；独立 driver 主机/真实网络/TLS 长稳未签核。
- pool8 50k r2 通过；pool16 50k 未测；慢消费者完整 `0/1/5/10% × workers 1/4/8/16` 矩阵未穷举（已覆盖 3/3 隔离 + 2/2 压力触发有界溢出/强制关闭）。
- `ubuntu-latest` 固定环境 benchstat 基线、生产长期 shadow、mTLS/SNI 部署侧长稳、迁移/回滚正式评审记录未完成；迁移/回滚本地核对清单见 `docs/design/migration_rollback_review_2026-12-27.md`。
- 范围外四项未实现：服务端 AUTH ACK/会话恢复、每 IP 限流、严格 `wss` 默认、`Origin` 白名单。
- 远程 CI（Release Gate）由标签推送触发；若远端 runner 未运行/失败，需在 CI 结果处复核。

## 4. 本地门禁执行记录（2026-12-28）

- `gofmt -l .`：无输出；`go vet ./...`：通过；`git diff --check`：通过。
- `go run scripts/releasecheck/main.go -base v2.0.0`：`releasecheck: OK`（docs baseline/links、go.mod verify/immutability、vet、关键契约测试、diff whitespace 全过）。
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`：`lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`。
- `go list -deps .`：未检出 gin/Kratos 根包依赖。
- `go test -count=1 ./...`：通过。
- `go test -race -count=1 -timeout=10m -shuffle=on ./...`：通过。
- `go test -tags ws_faultinject -race -count=1 -timeout=12m -shuffle=on ./...`：通过。
- `go test -tags ws_faultinject -race -count=3 -timeout=15m -shuffle=on . ./connect ./internal/pkg/pool`：通过（其中 root `-count=3` 经两次竞态测试稳定性修复：`callback_control_test.go`/`round3_core_test.go` 增加失败路径 release cleanup 与槽位归零等待；生产代码未改）。
- 说明：上述为本机 N100 4 核/Go 1.27.5 本地门禁；`release.yml` 远端 CI 由标签推送触发，若 runner 结果不同需以远端结果为准。
