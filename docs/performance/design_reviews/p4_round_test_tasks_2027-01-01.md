# 本轮测试/证据实施项（P4，2027-01-01）

> **范围**：本文件只列**可在仓库内通过测试、压测、脚本与证据归档推进**的项。真实灰度、外部环境、外部签核、正式发布、旧路径最终删除等**非测试项**已移除到单独文档：[`p4_round_non_test_actions_2027-01-01.md`](p4_round_non_test_actions_2027-01-01.md)。本文件不是 P4 批准、默认切换、PASS 或外部签核。

## 1. B19 完整 P0 基线

| ID | 测试项 | 当前状态 | 执行方式 | 验收/归档 |
|---|---|---|---|---|
| T-01 | 10k/20k/50k(default)/TLS 10k 各 ≥10 轮**全窗口**（30s warmup + 2×300s 稳态窗） | 每目标仅 1 轮 full-window；短 hold 10 轮已有 | `run_perf_gate.py --skip-pool4 --hold 11m --stats-interval 2s --post-driver-grace 5 --loadtest-bin <bin>`；`p0_window_analysis.py --warmup-seconds 30 --window-seconds 300` | 10/10 轮 gate PASS；两窗口满 300s、快照覆盖 ≥90%；归档 summary/report/metrics/analysis + manifest |
| T-02 | 30 分钟无单调增长窗口（每档 ≥1830s steady） | 未执行（当前 steady ~660s） | 延长 hold 至 ≥30m30s（30s warmup + ≥30m steady）；最好分 2 个 ≥5min 窗口并分析全段趋势 | RSS 无单调增长、goroutine/FD 稳定；归档窗口分析 |
| T-03 | 完整 TLS / 非 TLS 组合基线 | TLS 10k 单轮已有；20k/50k TLS 未覆盖 | 对 10k/20k/50k 分别 plain + TLS；default 路径；pool4 口径由 T-04/N-05 单独处理 | 场景矩阵全部 PASS/0 错误/清理归零；归档 |
| T-04 | 50k pool4 全窗口测试（口径决策见 N-05） | 未覆盖；5s hold + legacy 同步广播关闭窗口存在写错误；口径待 N-05 决策 | 在 N-05 明确 50k pool4 配置（async broadcast 或其他评审后配置）后，单独 profile 跑全窗口 | PASS + 写错误/强关/清理 0；归档（口径评审记录属 N-05，不在本测试项） |
| T-05 | 提案 T-06 扩展慢消费者矩阵：停止读取 / 1KB/s / 阻塞写 / 暂停 10s / 暂停 60s × 默认同步 / async Reject / async Wait × TLS / 非 TLS，每组合 ≥30 轮 | 现有 `run_slow_consumer_matrix.py` 仅 stall/slow(100ms) 与 pool/perconn 16/16；缺 pause/1KB/s/阻塞写/TLS/异步策略矩阵 | 扩展 harness/loadtest 模式后逐组合运行；或先实现可运行子集并如实标注未覆盖组合 | 每组合 ≥30 轮、fast/slow 完整率、写错误/强关/恢复残留=0；归档 |
| T-06 | 测试矩阵 §6 剩余测试缺口 | 部分覆盖；其余缺口未执行 | 按 [`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md) §6 逐项补测试/模型 | 有限状态空间之外的无界调度模型、payload/TLS record/超时组合、特殊 conn、pcap 丢包/乱序/重传；不把模拟写成真实网络 |
| T-07 | 最终候选代码 §4.1 硬门禁复跑（仅测试/门禁部分） | 已有 2027-01-01 时点快照 r3（8 条硬门禁命令 + 8 条脚本 self-test，共 16/16），未覆盖后续文档/工作树变更；最终候选未定 | 在最终删除候选/发布候选提交上重跑 pinned 命令 | 8 条硬门禁命令 + 8 条脚本 self-test，共 16/16 + 原始日志/rc/指纹/checksum；归档 |

## 2. 已有测试/证据（不重复实施，仅作为基线）

- 10k/20k/50k(default)/TLS 10k 短 hold 10 轮：`testdata/bench/p0-baseline-runs-{10k,20k,50k,tls-10k}-10r-2027-01-01/`
- default 路径 full-window 1 轮：`testdata/bench/p0-full-window-*-11m-2027-01-01/`
- 窗口分析：`testdata/bench/p0-full-window-analysis-2027-01-01/`
- 慢矩阵 pool/perconn 16/16：`testdata/bench/p0-slow-consumer-matrix-2027-01-01/`、`p0-slow-consumer-matrix-perconn-2027-01-01/`
- 旧开关回退演练：`testdata/bench/p0-rollback-drill-2027-01-01/`
- 硬门禁（2027-01-01 时点快照，未覆盖后续文档/工作树变更）：`testdata/bench/p0-hard-gate-2027-01-01-r3/`

## 3. 执行顺序建议

0. **第 0 步**：先由设计/评审/发布完成 N-05（50k pool4 口径决策，见非测试文档），T-04 以 N-05 为前置；
1. T-01 全窗口 10 轮（耗时最长，先启动分批）；
2. T-02 选 10k/20k/50k 各至少一次 30 分钟稳定窗；
3. T-03 组合矩阵（default 路径）；
4. T-04 50k pool4 全窗口（须在 N-05 口径决策完成后执行）；
5. T-05 扩展慢矩阵（先补 harness/loadtest 模式）；
6. T-06 测试缺口按收益排序；
7. T-07 等最终候选确定后执行。

> 本文件所有结果仍为本地/仓库内证据，不能替代真实灰度、外部环境验证、独立签核或 P4 删除；这些非测试项见 [`p4_round_non_test_actions_2027-01-01.md`](p4_round_non_test_actions_2027-01-01.md)。
