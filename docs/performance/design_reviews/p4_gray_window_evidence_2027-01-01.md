# P4 灰度窗口证据说明与模板（B14，2027-01-01）

> **状态**：仓库内灰度窗口证据采集方案/模板与校验器说明；**不是灰度执行记录、不是 PASS、不是 B14 解除、不是外部签核**。当前真实生产灰度窗口证据仍为 **NOT EXECUTED（0 个真实发布窗口 / 0 天真实灰度）**，B14 保持 BLOCKED。不得用本地 loopback 短时测试或模板时间戳冒充 ≥14 天/≥2 个发布窗口的生产灰度证据。

## 1. B14 解除条件对照

依据提案 [`pf03_pf11_refactor_proposal_2027-01-01.md`](pf03_pf11_refactor_proposal_2027-01-01.md) §4.3 与 [`p4_readiness_blockers_2027-01-01.md`](p4_readiness_blockers_2027-01-01.md)：

- `release_windows` 至少 **2 个**真实发布窗口；
- 覆盖时间跨度至少 **14 天**（真实墙钟时间，按发布窗口定义执行）；
- 期间默认开关保持稳定运行，**无回滚**、无 §4.2 回滚触发项越线；
- 每个窗口归档：配置快照、时间线、错误率/延迟/RSS/goroutine/FD/慢消费者指标、观测记录与回滚演练引用；
- 由发布/运维/评审角色确认；不得伪造日期、指标、签名或外部执行记录。

## 2. 已提供的采集/校验资产（本轮新增）

- **证据模板**：[`p4_gray_window_evidence_template_2027-01-01.json`](p4_gray_window_evidence_template_2027-01-01.json)
  - 字段：`schema_version=1`、`status`（只有真实执行后才可填 `EXECUTED`）、`release_windows[]`（id/start/end/defaults_unchanged/rollback_triggered/trigger_breaches/metrics/evidence_refs）、`observations`、`rollback_drill_ref`、`signed_off_by`；
  - 当前模板保持 `status="NOT_EXECUTED"`、空 `release_windows`、空引用，仅作为待填结构，**不是证据**。
- **只读校验器**：`.github/scripts/p0_gray_window_check.py`
  - 用法：
    - `python3 .github/scripts/p0_gray_window_check.py --self-test`
    - `python3 .github/scripts/p0_gray_window_check.py --evidence <real-bundle.json>`
    - `python3 .github/scripts/p0_gray_window_check.py --dry-run`（检查模板，当前输出 `GRAY-WINDOW INCOMPLETE ... B14 remains BLOCKED`）
  - 校验：≥2 个不同发布窗口、ISO 起止时间且总跨度 ≥14 天、`defaults_unchanged=true`、`rollback_triggered=false`、无触发越线、必需指标均为数值、必需引用齐全（config/timeline/metrics/rollback_drill）、含观测记录与回滚演练引用、禁止携带自动生成签核；
  - 不写仓库、不生成日期/指标、不代签。
- **本地回退演练引用**：`testdata/bench/p0-rollback-drill-2027-01-01/`（§4.3 #5 旧开关回退本地测试级证据，可填入真实证据包的 `rollback_drill_ref`，但不替代灰度窗口）。
- **本地窗口分析**：`.github/scripts/p0_window_analysis.py` 与 full-window 本地摘要（见 [`p0_reproducible_baseline_2027-01-01.md`](p0_reproducible_baseline_2027-01-01.md) §4），仅用于本地配置/指标采集管线演练，不满足 B14 的墙钟与生产环境要求。

## 3. 当前证据状态

| 项 | 要求 | 当前实际 | 结论 |
|---|---|---|---|
| 真实发布窗口数 | ≥2 | 0 | BLOCKED |
| 灰度墙钟跨度 | ≥14 天 | 0 天 | BLOCKED |
| 默认开关稳定运行 | 无回滚/无越线 | 未在生产执行 | BLOCKED |
| 窗口指标归档 | 错误率/延迟/RSS/goroutine/FD/慢消费者 | 无生产数据 | BLOCKED |
| 回滚演练 | 已验证旧开关回退 | 本地测试级已归档（`p0-rollback-drill-2027-01-01`） | 部分（本地测试级） |
| 角色确认/外部签核 | 发布/运维/评审确认 | 未执行 | BLOCKED |

`python3 .github/scripts/p0_gray_window_check.py --dry-run` 当前输出：`GRAY-WINDOW INCOMPLETE: 4 blocker(s) (B14 remains BLOCKED)`。B14 的解除必须等待真实 14 天/两个发布窗口的生产灰度执行与归档，无法由本仓库脚本或本地 loopback 测试代替；外部生产观测/灰度清单另见 [`../prf6c_signoff_template_2026-12-31.md`](../prf6c_signoff_template_2026-12-31.md) §4.6 与 [`../../design/observability_monitoring_2026-12-29.md`](../../design/observability_monitoring_2026-12-29.md)。

## 4. 执行与归档步骤（待发布/运维执行）

1. 发布负责人确定两个发布窗口定义与起始日期，在默认开关（当前 2027-01-01 工作树默认）下开启生产灰度；
2. 每个窗口：归档配置快照（脱敏）、时间线、错误率/延迟（p50/p99）/RSS/goroutine/FD/慢消费者观测指标、回滚触发检查记录与证据引用（`config`/`timeline`/`metrics`/`rollback_drill`）；
3. 跨度达到 ≥14 天且 ≥2 个发布窗口、期间无回滚/越线后，用真实数据填写证据 JSON，校验器 `--evidence` 通过仅代表格式/跨度/完整性满足；
4. 由发布/运维/评审角色人工评审确认并签署（本仓库脚本不得代签），再更新 `p0_p4_readiness.py` 相关文档状态与 B14 复核结论；在此之前 B14 保持 BLOCKED。
