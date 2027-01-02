# PRF-2 默认化候选仓库内设计/审批评审（2026-12-31）

> **2027-01-01 后续实施备注（未提交；用户授权默认化；历史 NO-GO 评审原文保留）**：工作树已翻转 `heartbeat_scan_mode` 空值→`index`（显式 legacy/shadow 回退）、`shared_payload_single_charge`→`true`（JSON 显式 false 或 Go `shared_payload_legacy_billing=true` 回退）、`server_clients_shards`→`16` 与 `ws.NewMap`→默认 16 分片（JSON 显式 0/显式 1、`NewShardedMap(0/1)`/零值 Map 回退单分片）、`on_connect_combined_quota`→`true`（JSON false 或 Go `on_connect_combined_quota_legacy=true` 回退）；新增 `client_error_report_mode` 默认 sync（显式 async 可回退）。`writer_pool_enabled`、`space_broadcast_async_enabled`、`log_sample_enabled`、`callback_control_enabled`、`stop_notify_mode`、connect `SendQueue.Enabled`、FramePool 自动接入、TLS 相关与默认 Prometheus 扩展导出仍保持关闭/opt-in。breaking/迁移/回滚见 `docs/design/v2_breaking_changes.md` 与 `defaultization_evidence.md` §7；外部签核/生产 shadow 仍未执行。**2027-01-01 后续补充**：PF-02 完整 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布）、connect 新 opt-in 模式与 RCU 冲突修复、根包 `write_engine.go` P2、Round6 A1–A7 已落地；PRF-6c 模板 §4.6 生产/预发长期 shadow 与灰度清单已补齐但外部项仍 NOT EXECUTED。

> **状态声明**：本文为**仓库内审批评审**，依据 HEAD `e24faca` + 未提交工作树，非外部独立评审、非生产验收/发布签核，**不批准任何默认值翻转**；结论仅约束本轮，不替代实际配置。
>
> **2027-01-01 多子代理核对修订**：下表中“缺 CI benchstat/固定环境 benchstat”均按 `docs/design/defaultization_evidence.md:16` 修订为“基线已归档（run 52446986163/Nightly 52459486644），切换前需对新实现复测并归档”；默认 Prometheus 指标边界、RequireTLS 范围外属性、shared_payload 条件项与测试名/路径已校正；`StopAdaptiveConcurrency` 等既有 opt-in 不在本文审批范围；范围口径统一为 12 项默认化候选 + `RequireTLS` 范围外安全项（表列 13 行）。详见 [`deferred_design_reviews_verification_2027-01-01.md`](deferred_design_reviews_verification_2027-01-01.md) §1.5。

## 1. 逐项评审

当前默认以 `internal/config/config.go`（下称 cfg）与相关默认契约测试为准：`defaultization_contract_test.go`（下称 ct）、`writer_pool_test.go`、`writer_pool_p1_test.go`、`internal/config/config_test.go`；ct 尚缺 Writer 池等显式断言。

| 项 | 当前默认（证据） | 是否足以翻转 / 缺口 | 候选默认 / 兼容·灰度·回滚 | 本轮结论 |
|---|---|---|---|---|
| writer 池 | `writer_pool_enabled=false`（cfg:187）；子默认 4/32/4（cfg:413-421） | 否：Tier B pool4 20k wait p99 未达标、慢消费者瞬态边界、缺生产长期与独立 driver；启停/workers 在 `writer_pool_test.go:26-30`、batch=32/overflow=4 在 `writer_pool_p1_test.go:26-30` 已断言，仅 `defaultization_contract_test` 缺 Writer 池断言 | 候选 workers=4；灰度 `-write-model pool -write-workers 4`；回滚置 false/`perconn`，公开 `Send` 不变 | NO-GO |
| heartbeat_scan_mode | `""`→`legacy`（模式由 `heartbeat_index.go:186-190` 运行时归一），shards=64（cfg:356-358 归一；字段 cfg:75、ct:21-26） | 否：缺生产长期 shadow 零失配/可解释、混合到期负载、index 回退演练；ubuntu-latest benchstat 基线已归档（2026-12-29），切换前需对新实现复测归档 | 先 shadow 观测；兼容不变；回滚切 `""`/`legacy` | NO-GO |
| server_clients_shards / Map | `0` 单分片（cfg:128、ct:91）；`NewMap`/`NewShardedMap(0)`=1（`internal/pkg/concurrentmap/map.go:56/78`、ct:124-129） | 否：缺混合读写长采样取舍（0/1/2/8/16）、生产热点；CI benchstat 基线已归档，切换前需对新实现复测归档 | 保持 opt-in；灰度 profile 显式 16；回滚置 0/1，Map 改用 `NewMap` | NO-GO |
| space_broadcast_async_enabled | `false`，子默认 4/1024/64MiB/64/64/4/2（cfg:160/383-403、ct:52-75） | 否：顺序/失败/可见性迁移未完成、认证槽饱和 profile、生产 shadow | 保持同步默认；profile 显式开启；回滚 false、子配置归零 | NO-GO |
| shared_payload_single_charge | `false`/logical（cfg:98、ct:49） | 否：计费口径（`GlobalQueuedBytes`/拒绝阈值）差异未文档化、缺 v2 迁移与预算回滚演练；仅 `max_total_queued_bytes>0`（默认 0）时存在实际预算/计费语义 | 归 v2 计费轨道；仅评估环境开启；回滚 false | NO-GO |
| log_sample_enabled | `false`，1/0/1s/1024（cfg:176/404-412、config_test.go:344；默认值断言在 config_test） | 否：缺生产日志量/丢弃长期观察、回调上下文覆盖评审；CI benchstat 基线已归档，切换前需对新实现复测归档 | 可优先评审；先 profile/灰度观测；回滚 false | NO-GO（可优先，待生产观察） |
| callback_control_enabled | `false`，10s/64（cfg:138/341-346、ct:97-105） | 否：缺超时残留长尾/饱和 profile、行为迁移评估；开启热路径开销上升 | 保持 opt-in；profile 显式；回滚 false | NO-GO |
| stop_notify_mode | `""`→`sync`（cfg:146/368、ct:27-41） | 否：缺阻塞 `OnClosed` 长尾/多客户端 profile 与 async 可见性迁移 | 保持 sync；v2 再评估；回滚 sync | NO-GO |
| connect SendQueue | `Enabled=false`（connect/async_send.go:129-131、ct:117-121） | 否：缺 Wait/慢网络长尾 profile、直持 `SendMutex`/`Conn` 兼容迁移 | 保持 opt-in；回滚置 false/零值 | NO-GO |
| FramePool | 零值禁用、默认安全拷贝（`internal/framepool/framepool.go:14-16,75-77`） | 否：缺安全评审/Release 契约迁移（Put 不校验来源/重复 Put 为调用方契约）；connect Owned 收益不稳定 | 保持 opt-in API；不调用/置 nil 回滚 | NO-GO |
| RequireTLS | `false`（cfg:109、ct:76） | 范围外安全项（不在默认化范围，仅作边界说明）；缺部署迁移说明 | 保持 opt-in；回滚 false | 不纳入默认化审批 |
| TLS reload | interval=0（cfg:106），默认不建 watcher | 本地 reload 回滚/失败保旧演练与 mTLS/SNI 扩展矩阵已完成；缺部署侧真实 mTLS/SNI 长稳与外部签核 | 保持 opt-in；置 0 回滚 | NO-GO |
| 默认 Prometheus 导出 | `MetricsText`/`Handler` 默认输出不变，已含 `ws_server_space_broadcast_*` 与 `ws_server_heartbeat_shadow_*`（`prometheus/prometheus.go:193-196,204-219`）；待评审为 `WriterPoolMetricsText`（`prometheus/writer_pool_metrics.go:69-78`）/`BroadcastMetricsText`（`prometheus/broadcast_metrics.go:55-64`）阶段耗时/SpaceManagerShadow/`CallbackMetricsText`（`prometheus/callback_metrics.go:42-51`）等扩展段；metricsadmin 另端 `writer_pool_metrics`/`broadcast_metrics` nil 默认开、`callback_metrics` nil 默认关（`metricsadmin.go:50-54,82-93`） | 否：缺默认端点扩展段的兼容/开销/关闭开关证据与评审（`metricsadmin` 已有显式 false 关闭） | 保持 opt-in；回滚删显式挂载/关闭开关 | NO-GO |

**优先审批条件（仅说明顺序）**：`log_sample_enabled` 与 `server_clients_shards` 在补齐上述最小缺口后可优先进入下一轮，但本轮均不批准；与 `defaultization_evidence.md` 的 P1/P2 顺序差异需另行对齐说明。另：新增 `client_error_report_wait_timeout_ms=500` 为既有 500ms 行为配置化，不属默认化翻转候选；`StopAdaptiveConcurrency` 等既有 opt-in 不在本文 13 项范围。

## 2. 评审门禁

1. **PRF-1 周期门禁/双基线**：默认（perconn/legacy/sync/单分片）与池（pool4）基线可复现，阈值按 `slo_decision_2026-12-29.md` 冻结。
2. **生产 shadow**：心跳/分片/异步广播/版本 shadow 长期零失配或可解释失配。
3. **独立 driver/目标硬件**：真实网络/TLS/代理环境复测（PRF-6c 模板）。
4. **兼容/迁移/回滚**：行为/计费差异写入 `v2_breaking_changes.md`，逐项回滚演练留档。
5. **契约测试**：更新并跑通 `^TestDefaultizationContract.*$`（实际含 `TestDefaultizationContractDefaultsOff` 等），补 writer 池 batch/overflow 等缺失断言。
6. **benchstat/pprof**：固定环境 `-count=6`/`benchstat -alpha 0.05` + 目标项 CPU/内存 profile。
7. **外部签核**：独立评审签字单独归档。

## 3. 未来若批准：切换流程与责任

单能力单独立提交，写明开关、旧/新默认、证据与回滚方式；切换前完成回滚演练与灰度窗口（依据运行观察确定生效时长，**不预设日期或数值**）；灰度按配置/profile 分流，保留显式回退路径；回滚责任归对应 PRF-3/5/6 批次负责人，触发回滚后复跑契约、预算/计费、关闭/泄漏测试；评审记录含评审人、风险范围、结论、灰度窗口、回滚责任人。

## 4. 结论

建议**保持当前默认**，全部候选项维持 NO-GO。重新评审所需**最小证据集**：固定环境 benchstat + 目标项 pprof + 适用项生产长期 shadow（零失配/可解释）+ 阻塞/慢网络/饱和专项 profile + 兼容迁移说明 + 回滚演练 + 契约测试更新 + 独立 driver/目标硬件/外部签核。**可接受时间点**：以上证据全部归档且经外部签核后，于对应 PRF-3/5/6 批次单独提交评审；在此之前不接受以本地短采样或单次 smoke 替代。

## 5. 关联文档

- [`prf2_defaultization_decision_2026-12-31.md`](../prf2_defaultization_decision_2026-12-31.md)
- [`../design/defaultization_evidence.md`](../../design/defaultization_evidence.md)
- [`slo_decision_2026-12-29.md`](../slo_decision_2026-12-29.md)
- [`../design/evidence_boundaries_2026-12-29.md`](../../design/evidence_boundaries_2026-12-29.md)
- [`remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)
- [`prf6c_signoff_template_2026-12-31.md`](../prf6c_signoff_template_2026-12-31.md)
