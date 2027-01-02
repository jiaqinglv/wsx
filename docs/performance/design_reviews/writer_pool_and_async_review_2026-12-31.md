# Writer 池与异步认证执行器设计评审（PF-07 剩余 / PF-08）

> **2027-01-01 后续实施备注（未提交；历史评审原文保留）**：PF-08 已实现：`writer_pool` 启用时默认新快慢队列/优先级（连续 8 个快配额或慢队首老化 200ms）/老化/慢写驱逐（400ms 或慢队列容量 64 满驱逐排队 token，不抢占在途写；内部 `legacyPolicy` 保留旧 FIFO 回退，公开配置不暴露）；`writer_pool_enabled` 默认仍 false，新增 pf08/fairness/faultinject/activeMu 测试。PF-07 已实现 auth 固定 worker 池/结果收敛聚合/最小堆集中超时轮（单共享 timer），`space_broadcast_async_enabled` 默认仍 false；新增测试。历史评审中“无驱逐/优先级/未实施”为评审时点记录。**2027-01-01 后续补充**：根包新增 `write_engine.go` P2（能力矩阵 + `writeDrainRequest`/`drainWriteQueue`/`writeQueuedItem`/`reportWriteFailure`/`discardQueuedMessage`/`convergeWriterExit`/`ensureWriterStarted` 统一 legacy/per-conn 与 writer_pool 排空/结算/关闭/lease/错误核心），`writer_pool_enabled` 默认仍 false，新增 `write_engine_p2_test.go`/`write_engine_p2_faultinject_test.go`；Round6 A1–A7 已落地。

> **状态声明**：本文为**仓库内设计评审**（基线 `e24faca` + 当前工作树未提交实现），不是外部独立评审、正式性能验收或签核；不修改默认值、公开 API、协议与同步语义，不新增测量数值，不伪造 PASS。

## 1. 当前实现核对

- 认证固定 worker 池：`space_async_auth.go:222` `submitAuthRequest` 先经 `TryAcquireAuthSlot` 占槽（`internal/broadcaststate/hub.go:869`，耗尽即 `ErrSpaceBroadcastAuthCapacity` fail-closed）；`authWorkerLimit` 归一 1..64（`space_async_auth.go:264`，默认 4/超时 2s 见 `internal/config/config.go:398-402`）；FIFO 队列与按需补固定 worker（`:284`、`:307`），worker 复用至无在途退出（`:328`、`:338`、`space_async.go:1004`）；Stop 仅 wait 空闲 worker，busy 用户回调不 join（`space_async.go:1002-1013`、`space_async_auth_pool_test.go:542-553`）。
- 集中超时队列（非时间轮）：`registerAuthTimeout` 按 deadline 有序切片登记/删除 O(n)（`space_async_auth.go:362-418`，槽位 ≤64 边界），`scheduleAuthTimeoutLocked` 仅维护唯一共享 timer（`:401`），`authTimeoutTimerFired` 锁外收敛到期项（`:422`）；`claimSettle` 保证单次 settle（`:152`），实际过期 fail-closed 依赖 `runAuthCallback` deadline 比较（`:466-471`），超时/中止标记残留、结果路径按规则放行、槽位在回调真实返回后释放；`req.timer` 生产路径未赋值（`:476-483` 为死路径）。分片队列头指针为均摊 O(1)（`space_async.go:906-929` `setQueueHeadLocked` 压缩）。
- Writer 分片 ready/wake：每分片独立锁与容量 1 `wake`（`writer_pool.go:73,86,219`）；`submit` 仅在分片空→非空时定向唤醒、弹出剩余 token 补唤醒/全局协助（`:262,284,306,423`）；基础 worker 监听 home 分片 `wake`+全局+停止（`:448-463`）。
- 溢出 watchdog：事件驱动单次 timer，仅 pending、基础 worker 全忙且接近软时间片时触发（`:528,:580`），保留 `maxOverflow` 上限与 50ms 补位节拍（`writer_pool.go:40,:574`），溢出空闲 50ms 回收（`:41,:436`）。
- `slowWriters` 计数：写耗时 `>= writerPoolSoftSlice` 时递增（`:637`），仅观测、不参与驱逐或降级。
- 默认关闭：`writer_pool_enabled` 默认 `false`（`internal/config/config.go:185-187`），仅显式开启才懒创建调度器（`writer_pool.go:990,1011`），子默认 workers=4/batch=32/overflow=4（`config.go:413-420`）；异步广播 `space_broadcast_async_enabled` 默认 `false`（`:159-160`）。新增测试见 `writer_pool_sharded_wake_test.go:28,149,231`、`space_async_auth_pool_test.go:25,226,463`。

## 2. 设计选项与比较

| 选项 | 收益 | 成本 | 风险 | 回滚 |
|---|---|---|---|---|
| A. 仅可观测+公平性测试（不做驱逐/优先级） | 低风险；补齐慢写/等待/饥饿口径与断言 | 新增指标/测试维护 | 指标误读为 SLA | 删除/关闭新增观测，不改默认 |
| B. 不独立慢池：分片内快慢队列+优先级/老化限额+慢写驱逐/排队隔离（复用 overflow） | 快 cohort 尾部可控，避免 worker 翻倍 | 调度状态机、老化/限额参数与语义复杂 | 饿死/抖动/顺序与去重语义破坏；驱逐与强关交互 | 配置保持 `writer_pool_enabled=false`；新策略子开关默认关 |
| C. 独立慢池 | 快慢物理隔离最直接 | worker/内存翻倍或挤占基础槽位 | 容量与关闭收敛成本，慢池自身饱和不可见 | 不启用独立池配置即回原模型 |
| D. 异步认证批处理/结果聚合与分片唤醒深化 | 减少锁/回调/结果记录开销 | 需改批语义与锁粒度 | 批内失败隔离、FIFO/settle/fail-closed 复杂度上升 | 保留单请求路径，批处理开关默认关 |

评估倾向 Option B 仅在 Option A 证据充分且产品/SLO 明确“慢写会员可驱逐/降级”语义后实施；独立慢池 C 不推荐（违反避免 worker 翻倍约束）；认证侧 D 未见量化热点证据/未复核，优先延后。

## 3. 必须保持的不变量

- Auth：FIFO 顺序、固定槽位上限与容量拒绝（含计数/失败关闭）、超时/中止残留有界登记、单次 `claimSettle`、槽位仅在回调真实返回释放、fail-closed 不接受过期允许结果；停止/移除仅保证空闲 worker 收敛，在途用户回调按有界残留不 join（用户回调不返回则持续滞留，需说明残留上限/责任）。
- Writer：不丢唤醒、无泄漏、无重复写（同 client 单 token/单写所有权与 epoch 去重）；队列满/强关/停止清理归零；默认关闭且公开同步发送语义不变；普通非驱逐路径可见语义不变，慢写驱逐仅由默认关闭的子开关启用并定义错误/丢弃/关闭优先级与可观测计数。

## 4. 验证方案（未新增测量）

复用并扩展矩阵：慢消费者 0/1/5/10% × workers 1/4/8/16，采集 fast/slow p99、写/等待分位；覆盖队列满、强关、停止清理归零；`-race`、faultinject、goleak、逐包 100% 覆盖率；任何新策略须先补不丢唤醒/公平性/老化限额/饥饿与回滚用例。未达标项按既有文档显式披露边界，不伪造通过。

## 5. 决策建议

维持 **延后设计评审** 与 `writer_pool_enabled=false`（异步广播保持 opt-in 关闭）。最小下一步：仅实施 Option A 增量（已有 `slowWriters` 指标/写等待直方图/分片唤醒测试；新增 fast/slow cohort 指标与公平性/饥饿断言，不引入驱逐/优先级、不改默认路径），并整理产品/SLO 语义清单（是否允许慢写驱逐、老化上限、队列满与强关优先级、对外可见性）；待 PRF-1 周期门禁/双基线与外部签核就绪后，再评审 Option B 是否作为默认关闭的子能力灰度。

## 6. 关联文档

- [`../remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)
- [`../performance_architecture_fix_plan_2026-12-30.md`](../performance_architecture_fix_plan_2026-12-30.md) §9–§11
- [`../performance_implementation_review_2026-12-31.md`](../performance_implementation_review_2026-12-31.md) §10
- [`../prf2_defaultization_decision_2026-12-31.md`](../prf2_defaultization_decision_2026-12-31.md)
- [`../slo_decision_2026-12-29.md`](../slo_decision_2026-12-29.md)
- [`../writer_pool_slow_consumer_matrix_2026-12-29.md`](../writer_pool_slow_consumer_matrix_2026-12-29.md)
- [`../writer_pool_soak_50k_30m_2026-12-29.md`](../writer_pool_soak_50k_30m_2026-12-29.md)
- [`../../design/observability_monitoring_2026-12-29.md`](../../design/observability_monitoring_2026-12-29.md)
- [`deferred_design_reviews_verification_2027-01-01.md`](deferred_design_reviews_verification_2027-01-01.md)（2027-01-01 核对修订）

## 7. 核对修订（2027-01-01）

- Option B 驱逐不可抢占阻塞写：`softSlice`/`slowWriters` 仅在写完成后统计，watchdog 仅能补 overflow worker（`writer_pool.go:580-638,1164-1204`）；需先定义 writeTimeout/强关/drainDeadline 边界与驱逐触发点。§3 不变量限定为“普通非驱逐路径可见语义不变”，驱逐由默认关闭子开关启用并定义错误/丢弃/关闭优先级/观测。
- Auth 残留：Stop 不 join busy 用户回调（`space_async.go:1002-1013`、`space_async_auth_pool_test.go:542-553`），应写“空闲 worker 收敛、在途回调按有界残留不 join”；“集中超时轮”实为有序 deadline 切片+单 timer（`space_async_auth.go:362-418`），`req.timer` 生产路径未赋值（`:476-483` 死路径，实际靠 `:466-471` deadline 比较）；行号与 Option A 增量（已有 `slowWriters` 指标/直方图/分片测试，新增快慢 cohort 与公平性断言）按核对记录修正。
