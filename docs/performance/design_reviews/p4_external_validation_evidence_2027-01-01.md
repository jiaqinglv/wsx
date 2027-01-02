# P4 外部验证/签核证据说明与模板（B17/B18，2027-01-01）

> **状态**：仓库内外部证据格式/校验方案；**不是外部执行记录、不是 PASS、不是 B17/B18 解除、不是签核**。当前真实外部验证/签核证据仍为 **NOT EXECUTED**：无独立 driver 主机、真实网络、目标硬件、生产 shadow/灰度执行记录，也无独立评审签字，B17/B18 保持 BLOCKED。不得用本地 loopback 结果、模板占位或脚本生成内容冒充。

## 1. B17/B18 解除条件对照

依据提案 [`pf03_pf11_refactor_proposal_2027-01-01.md`](pf03_pf11_refactor_proposal_2027-01-01.md) §4.3、[`p4_readiness_blockers_2027-01-01.md`](p4_readiness_blockers_2027-01-01.md) 与 PRF-6c 模板 [`../prf6c_signoff_template_2026-12-31.md`](../prf6c_signoff_template_2026-12-31.md)：

- **B17 外部验证**：独立 driver 主机、真实跨主机网络、目标硬件基线、TLS/wss/mTLS+SNI/Nginx 代理、生产/预发长期 shadow、生产灰度均为真实执行（非 loopback），并有原始 JSON/日志/rc/报告/校验和；
- **B18 外部签核**：独立评审人/发布负责人基于真实材料签署 GO/NO-GO、风险接受范围、豁免/残余，并记录材料 manifest hash；不得由 assistant 或仓库脚本代签。

## 2. 已提供的格式/校验资产

- **证据模板**：[`p4_external_evidence_template_2027-01-01.json`](p4_external_evidence_template_2027-01-01.json)
  - 环境：`independent_driver_host`/`real_network`/`target_hardware_baseline` 必须为 true，driver_host/target_hardware/go_version/network_topology/tls_mode/proxy_mode 不可占位；
  - 必需场景：`driver-10k`、`driver-20k`、`driver-50k`、`tls-mtls-sni-nginx`、`production-shadow`、`gray-window`，每个需 `status=PASS` 且带真实 `raw_artifacts`（path + 64 位十六进制 sha256）；
  - 签核：`independent_reviewer`/`release_owner`/`decision`（GO/NO-GO）/`date`/`materials_manifest_sha256`，拒绝 assistant/占位/NO-GO；
  - 回滚：`drill_ref`（可引用本地 `testdata/bench/p0-rollback-drill-2027-01-01/`）与 `trigger_evidence_ref`。
- **只读校验器**：`.github/scripts/p0_external_evidence_check.py`
  - `--self-test`、`--dry-run`、`--evidence <bundle.json>`；
  - 仅校验结构与完整性、拒绝占位/自动生成签核；不生成日期/哈希/测量值、不写仓库、不替代人工评审与真实执行；
  - 当前模板校验：`EXTERNAL EVIDENCE INCOMPLETE: 24 blocker(s) (B17/B18 remain BLOCKED)`。
- **关联计划/清单**：
  - 外部命令计划：`.github/scripts/p0_network_fault_harness.py`（仅 dry-run/self-test，不执行特权网络变更）；
  - PRF-6c 外部签核模板 §4.6：生产/预发长期 shadow 与灰度清单、指标、判定、回滚、归档格式；
  - P4 删除候选只读清单：`testdata/bench/p4-candidate-manifest-2027-01-01/`（8 候选全部 NOT_READY，无删除/默认切换动作）。

## 3. 当前状态

| 项 | 要求 | 当前实际 | 结论 |
|---|---|---|---|
| 独立 driver/真实网络 10k/20k/50k | 真实执行 + 原始证据/checksum | 未执行；仅本地 loopback 摘要 | BLOCKED |
| TLS/mTLS/SNI/Nginx/目标硬件 | 真实部署环境执行 | 未执行；仅本地 harness/模板 | BLOCKED |
| 生产/预发长期 shadow 与灰度 | 真实周期观测 | 未执行；仅本地短时摘要 | BLOCKED |
| 独立评审/发布签核 | 人工签署 GO/NO-GO + 材料 hash | 无签署记录 | BLOCKED |
| 回滚演练引用 | 可追溯证据 | 本地测试级 `p0-rollback-drill-2027-01-01` | 部分（本地测试级） |

## 4. 执行步骤（待外部执行方/评审/发布）

1. 外部执行方在独立 driver/真实网络/目标硬件/部署侧 TLS/mTLS/SNI/Nginx/生产 shadow/灰度执行全部场景，保存原始 JSON/日志/rc/报告并计算 sha256；
2. 按模板汇总真实环境信息、场景产物哈希、观测/判定、回滚证据引用；
3. 独立评审人/发布负责人审查材料并人工签署（本仓库脚本不代签）；
4. 运行 `python3 .github/scripts/p0_external_evidence_check.py --evidence <real-bundle.json>` 仅作结构与完整性辅助校验，通过后仍需人工复核与正式签核，再更新 B17/B18 状态；在此之前保持 BLOCKED。
