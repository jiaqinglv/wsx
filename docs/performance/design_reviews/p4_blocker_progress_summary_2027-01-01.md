# P4 阻断项进展摘要（2027-01-01）

> **状态**：仓库内只读进展摘要，**不是 P4 批准、默认切换、灰度执行记录、外部验证/签核或 PASS**。当前 `python3 .github/scripts/p0_p4_readiness.py --dry-run` 输出仍为 **`P4-READINESS BLOCKED: 6 blocker(s)`**（B12、B13、B14、B17、B18、B19）。未删除旧路径、未切换默认、未代签外部签核。

## 0. 本轮实施拆分

- **测试/证据项（本轮实施清单）**：[`p4_round_test_tasks_2027-01-01.md`](p4_round_test_tasks_2027-01-01.md)（仅 T-01..T-07：全窗口 10 轮、30min 稳定、TLS/非 TLS 组合、50k pool4 全窗口测试、扩展慢矩阵、矩阵缺口、最终候选硬门禁复跑）。
- **非测试项（已移出测试实施清单）**：[`p4_round_non_test_actions_2027-01-01.md`](p4_round_non_test_actions_2027-01-01.md)（N-01..N-07：真实灰度窗口、外部验证、外部签核、最终删除判据、50k pool4 口径决策、发布/tag/push/生产部署、旧路径删除/默认切换）。

## 1. 当前阻断总览

| ID | 阻断项 | 类别 | 当前状态 | 本轮/既有证据 | 仍缺（解除条件） |
|---|---|---|---|---|---|
| B12 | 提案 §4.3 G-8 旧路径删除判据未满足 | 发布相关 | **BLOCKED** | 本地旧开关回退演练 `testdata/bench/p0-rollback-drill-2027-01-01/`（10/10 组，测试级）；硬门禁 `p0-hard-gate-2027-01-01-r3/`（8 条硬门禁命令 + 8 条脚本 self-test，共 16/16；2027-01-01 时点快照，未覆盖后续文档/工作树变更；如需当前覆盖须重新归档）；全窗口本地摘要（本文件 §2） | 真实灰度窗口（B14）、最终删除候选代码上的 §4.1 全部硬门禁复跑、删除清单/回退点四角色确认、外部验证/签核（B17/B18）；旧路径保持未删 |
| B13 | 提案 §4.3 文档仍含 NOT EXECUTED/未完成等状态标记 | 发布相关 | **BLOCKED** | 已执行内部项均有实际记录（硬门禁、rollback drill、全窗口本地摘要） | 文档中的外部执行/签核状态必须由真实执行记录替换；不能用删标记/改措辞解除，外部项仍真实未执行 |
| B14 | 灰度窗口证据缺失（需 ≥2 发布窗口且 ≥14 天） | 发布相关·灰度 | **BLOCKED** | 灰度证据模板 + 只读校验器 + 执行步骤：[`p4_gray_window_evidence_2027-01-01.md`](p4_gray_window_evidence_2027-01-01.md)、[`p4_gray_window_evidence_template_2027-01-01.json`](p4_gray_window_evidence_template_2027-01-01.json)、`.github/scripts/p0_gray_window_check.py`（当前校验：`GRAY-WINDOW INCOMPLETE: 4 blocker(s)`） | 真实生产默认开关灰度 ≥2 发布窗口且 ≥14 天，无回滚/无 §4.2 触发越线；归档配置/时间线/指标/观测/回滚演练引用并人工评审；**0 窗口/0 天，不能伪造** |
| B17 | 外部验证未执行（NOT EXECUTED） | 发布相关·外部验证 | **BLOCKED** | 命令计划/模板：`.github/scripts/p0_network_fault_harness.py`、`prf6c_signoff_template_2026-12-31.md` §4.6；新增外部证据模板/只读校验器 `.github/scripts/p0_external_evidence_check.py` + [`p4_external_validation_evidence_2027-01-01.md`](p4_external_validation_evidence_2027-01-01.md)（当前校验 `EXTERNAL EVIDENCE INCOMPLETE: 24 blocker(s)`） | 独立 driver 主机/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产 shadow/灰度真实执行并归档原始 JSON/rc/报告/校验和；本地 loopback 不可替代 |
| B18 | 外部正面签核记录缺失 | 发布相关·外部签核 | **BLOCKED** | PRF-6c 签核模板保持待填；外部证据模板/校验器要求 `independent_reviewer`/`release_owner`/材料 hash 并拒绝 assistant/占位签核 | 独立评审人/发布负责人人工签署正式签核表；不得由 assistant/仓库脚本代签 |
| B19 | 完整 P0 基线证据不足 | 基线 | **BLOCKED**（统计窗口维度本轮补齐本地单轮） | 10 轮短 hold：10k/20k/50k(default)/TLS 10k，慢矩阵 pool/perconn 16/16；**本轮 11m full-window 本地摘要**：10k/20k/50k/TLS 10k default 路径各 1 轮 PASS，30s warmup + 2×300s 窗口完整（详见 §2）；窗口分析归档 `testdata/bench/p0-full-window-analysis-2027-01-01/` | 仍缺（Q-1/T-05）：≥10 轮**全窗口**独立采样（当前 full-window 仅 1 轮/目标）、30 分钟无单调增长窗口（≥1830s）、完整 TLS/非 TLS 组合矩阵、50k pool4 全窗口与口径（口径决策见 N-05）、提案 T-06 扩展慢矩阵（暂停 10s/60s、1KB/s、阻塞写、TLS、每组合 ≥30 轮）、外部签核 |

## 2. B19 本轮补齐的统计窗口本地证据（default 路径，每目标 1 轮）

运行命令基线：`python3 .github/scripts/run_perf_gate.py --repo-root . --skip-slow-matrix --hold 11m --stats-interval 2s --post-driver-grace 5 --driver-timeout 1200 --loadtest-bin <built loadtest> --output-dir <dir> --targets <target> --skip-pool4 [--tls]`；窗口分析：`python3 .github/scripts/p0_window_analysis.py --run-dir <scenario-dir> --warmup-seconds 30 --window-seconds 300`。环境：本地 loopback、Intel N100 4 核、`GOMAXPROCS` 默认、`go1.27.5-X:nodwarf5`。

| 场景 | Gate | 稳态跨度 | 窗口 1/2（各 300s） | 窗口 1→2 RSS 中位数 | goroutine / FD（两窗） | Echo p50/p99 | Bcast p50/p99 | 完成率 | 归档 |
|---|---|---|---|---|---|---|---|---|---|
| default-10k | PASS（667.9s） | 660.002s | 均满 300s，快照覆盖 100% | 472014 → 478292 KB（+1.33%） | 20009 / 10008 | 0.33 / 41.14 ms | 73.18 / 130.84 ms | 100% / 100% | `testdata/bench/p0-full-window-default-10k-11m-2027-01-01/` |
| default-20k | PASS（669.5s） | 658.004s | 均满 300s，快照覆盖 100% | 917992 → 920292 KB（+0.25%） | 40009 / 20008 | 0.35 / 64.83 ms | 113.59 / 258.08 ms | 100% / 100% | `testdata/bench/p0-full-window-default-20k-11m-2027-01-01/` |
| default-50k | PASS（676.9s） | 660.006s | 均满 300s，快照覆盖 100% | 2237544 → 2241968 KB（+0.20%） | 100009 / 50008 | 68.74 / 538.03 ms | 298.22 / 870.81 ms | 100% / 100% | `testdata/bench/p0-full-window-default-50k-11m-2027-01-01/` |
| tls-default-10k | PASS（672.0s） | 660.003s | 均满 300s，快照覆盖 100% | 664612 → 665044 KB（+0.065%） | 20009 / 10008 | 0.33 / 47.31 ms | 79.42 / 153.87 ms | 100% / 100% | `testdata/bench/p0-full-window-tls-10k-11m-2027-01-01/` |

窗口分析 JSON/汇总归档：`testdata/bench/p0-full-window-analysis-2027-01-01/`（`summary.json` + 各场景 JSON + `manifest.sha256`）。所有场景 driver `connect_errors/auth_send_errors/callback_errors=0`、`stop_reason=""`，server 清理归零；`p0_window_analysis.py` 检查 `window1_full/window2_full/snapshot_coverage_ok/rss_stable_5pct` 均为 true。

**边界与未覆盖项（不写成完整 B19 完成）**：① 每目标仅 1 轮 full-window，非 Q-1 的 ≥10 轮全窗口；② steady 跨度约 660s，**未覆盖 30 分钟无单调增长窗口（需 ≥1830s）**；③ 仅 default perconn 路径（`--skip-pool4`），未做 50k pool4 全窗口；④ driver 延迟/完成率指标为整段 hold（含 30s warmup）累计值，窗口统计为 server 2s 快照的 RSS/goroutine/heap/FD；⑤ 未做提案 T-06 扩展慢矩阵（暂停 10s/60s、1KB/s、阻塞写、TLS、每组合 ≥30 轮）；⑥ 全部为本地 loopback 证据，非外部验证/签核。因此 **B19 保持 BLOCKED**。

## 3. 本轮其他新增（B12/B14 支撑）

- **P4 §4.3 #5 旧开关回退演练**：`.github/scripts/p0_rollback_drill.py`，10/10 组 PASS（`-count=1 -v`），归档 `testdata/bench/p0-rollback-drill-2027-01-01/`；仅本地测试级，不替代灰度/外部签核。
- **B14 灰度窗口证据包**：模板 [`p4_gray_window_evidence_template_2027-01-01.json`](p4_gray_window_evidence_template_2027-01-01.json) + 校验器 `.github/scripts/p0_gray_window_check.py`（校验 ≥2 窗口、≥14 天、无回滚/越线、必需指标与引用；不生成日期/指标、不代签）；当前真实证据为 **0 窗口/0 天**，校验器输出 `GRAY-WINDOW INCOMPLETE: 4 blocker(s)`，B14 保持 BLOCKED。详见 [`p4_gray_window_evidence_2027-01-01.md`](p4_gray_window_evidence_2027-01-01.md)。
- **硬门禁归档**：`testdata/bench/p0-hard-gate-2027-01-01-r3/`（8 条硬门禁命令 + 8 条脚本 self-test，共 16/16；2027-01-01 时点快照，未覆盖后续文档/工作树变更；如需当前覆盖须重新归档；r2/首版为历史）。B16/B21/B22 由负责人确认硬门禁归档后记录解除；archive disclaimer 不自动关闭。
- **P4 删除候选清单更新（B12 前置，只读）**：`.github/scripts/p0_p4_candidate_manifest.py` 解析 blockers 文档“已解除”行，当前 active blocker 精确为 `B12,B13,B14,B17,B18,B19`（resolved `B01–B11,B15,B16,B20–B22`，其中 B16/B21/B22 由负责人确认硬门禁归档后记录解除、archive disclaimer 不自动关闭），8 个候选（P4-C01..C08）全部 `NOT_READY`，`deletion_performed=false`/`default_switched=false`；实时清单归档 `testdata/bench/p4-candidate-manifest-2027-01-01/`（JSON/MD/manifest.sha256），不删除旧路径/不切默认。
- **B17/B18 外部证据格式/校验器（发布阻断准备）**：模板 `p4_external_evidence_template_2027-01-01.json` + 只读校验器 `.github/scripts/p0_external_evidence_check.py` + 说明 [`p4_external_validation_evidence_2027-01-01.md`](p4_external_validation_evidence_2027-01-01.md)；要求真实外部环境、6 类必需场景原始产物 sha256、独立评审/发布签核与回滚引用；当前 24 项不完整（`B17/B18 remain BLOCKED`），不生成哈希/日期/签核。

## 4. 结论与下一步

- 当前阻断数仍为 **6**；本轮在 B19 统计窗口维度补齐本地 default 路径 4 场景 full-window 单轮摘要，在 B14 补齐可采集/可校验的证据框架（真实 0 天/0 窗口，仍阻断），并为 B12 补充 §4.3 #5 本地回退演练证据。
- 要解除剩余阻断必须由真实发布/外部执行：B14 需真实 ≥14 天/≥2 发布窗口生产灰度；B17/B18 需独立 driver/真实网络/目标硬件/生产 shadow 与外部签核；B19 需 ≥10 轮全窗口（含 30min 稳定性、TLS/非 TLS、TLS 扩展慢矩阵、50k pool4 全窗口及 N-05 口径决策）归档；B12/B13 在以上证据真实执行后由四角色确认删除判据与终态记录，不能以本地 loopback 或脚本改写替代。
