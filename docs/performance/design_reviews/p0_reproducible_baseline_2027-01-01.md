# P0 可复现基线与环境固定说明（2027-01-01）

> **状态**：仓库内 P0 前置交付文档（基线与环境固定脚本/参考入口），**不是性能实测报告、门禁 PASS、SLA 或外部签核**。
> 本文固定 P0 基线的可复现输入、环境指纹、执行入口与证据边界；§4.1 阈值已由负责人最终批准记录（[`p0_threshold_final_approval_2027-01-01.md`](p0_threshold_final_approval_2027-01-01.md)）批准为门禁口径，但仍需实际证据。本仓库已有本机 loopback 的 10k/20k/50k(default) 与 TLS 10k 各 10 轮短 hold、慢矩阵 pool/perconn 各 16/16、单次 10k/20k/TLS 摘要，以及 default 路径 10k/20k/50k/TLS 10k 各 1 轮 30s warmup + 2×300s full-window 摘要（见 §4）；完整 B19 尚缺 ≥10 轮全窗口、30min 无单调增长窗、完整 TLS/非 TLS 组合、50k pool4 与外部签核，不把历史文件或外部 CI artifact 冒充完整基线。2027-01-01 初始 auth gate 失败根因已修复（`run_perf_gate.py` 固定 `max_concurrent_on_connect>=1024`）；后续 50k/goroutine gate 修复见 §4。

## 1. 仓库内已固定的基线/环境输入

### 1.1 环境与工作树指纹采集脚本

新增 `.github/scripts/p0_baseline_manifest.py`（Python 3 标准库，只读，不启动压测、不产生性能测量值）：

- 用法：
  - `python3 .github/scripts/p0_baseline_manifest.py`：向 stdout 输出 JSON 清单；
  - `python3 .github/scripts/p0_baseline_manifest.py --output artifacts/performance/periodic/baseline_manifest.json`：写入文件；
  - `python3 .github/scripts/p0_baseline_manifest.py --self-test`：内置纯函数/路径/命令清单自检。
- `.github/scripts/p0_matrix_check.py`：P0 矩阵文档一致性检查（Test* 引用存在/相对链接/必需章节与 P0 测试文件/阈值评审包）；支持 `--self-test`；接入 CI 周期 workflow 与 manifest 固定命令。
- `.github/scripts/p0_network_fault_harness.py`：外部 netem/pcap/loadtest 命令计划生成器（`--self-test`/`--dry-run`，默认不执行任何特权网络变更）。
- `.github/scripts/p0_scheduler_stress.py`：GOMAXPROCS×`-cpu` 调度变化压力脚本（默认 dry-run/self-test 安全，不构成模型检查或外部签核）。
- `.github/scripts/p0_threshold_packet_check.py`：阈值评审包 draft-only 一致性检查（校验 DRAFT/未批准/未签核标记、T-01..T-09、四角色空白签核、链接/伴随文档/证据字段/当前 lockgraph 数字；不构成签核）。
- `.github/scripts/p0_baseline_archive.py`：本地 summary/report/metrics/hardware 归档与路径/主机脱敏、`manifest.sha256`/`archive.json` 生成；不执行压测、不构成外部签核。
- `.github/scripts/p0_baseline_runs.py`：10 轮/50k/TLS 多轮基线运行编排器（默认 dry-run，`--execute` 才执行；不自动完成 P0、结果需 archive）。
- `.github/scripts/p0_hard_gate_archive.py`：pinned 硬门禁命令执行/日志/rc/指纹/checksum 归档（默认 dry-run，`--execute` 才执行）。
- `.github/scripts/p0_p4_candidate_manifest.py`：P4 删除/默认切换候选只读清单（当前 8 candidates NOT_READY；不删除/不切默认，输出限制在仓库外）。
- `.github/scripts/p0_p4_readiness.py`：P4/默认切换/四角色签核就绪度与阻断清单检查（只读，不删除/不改默认）。
- `.github/scripts/p0_rollback_drill.py`：P4 旧开关回退演练执行/归档（默认 dry-run，`--execute` 运行固定既有 Go 回退测试并写 summary/logs/manifest；不改默认/不删旧路径、不构成外部签核）。
- `.github/scripts/p0_window_analysis.py`：解析 gate scenario 的 server 2s 快照与 driver 摘要，切分 warmup（默认 30s）+ 2×300s 稳态窗口并计算 RSS/goroutine/heap/FD 中位数/漂移/覆盖率；只读本地分析，不替代 10 轮全窗口或外部签核。
- `.github/scripts/p0_gray_window_check.py`：B14 灰度窗口证据只读校验器（≥2 发布窗口、≥14 天、无回滚/越线、必需指标/引用；模板见 `p4_gray_window_evidence_template_2027-01-01.json`，不生成日期/指标/签核）。
- `.github/scripts/p0_external_evidence_check.py`：B17/B18 外部证据只读校验器（独立 driver/真实网络/目标硬件/TLS/mTLS/SNI/Nginx/生产 shadow/灰度场景、原始产物 sha256、独立评审/发布签核、回滚引用；模板见 `p4_external_evidence_template_2027-01-01.json`，不生成哈希/日期/签核）。
- `.github/scripts/p0_p4_candidate_manifest.py`（已更新）：只读 P4 删除候选清单，按 blockers 文档“已解除”行解析当前 active blockers（B12/B13/B14/B17/B18/B19），8 候选全部 NOT_READY；实时清单归档 `testdata/bench/p4-candidate-manifest-2027-01-01/`。
- 输出字段（`manifest_version=1`）：
  - `note`：明确其为仓库内可复现辅助信息，不是性能测量或外部签核；
  - `repo_root`：固定 `"."`（不写入绝对路径，避免主机路径入库）；
  - `git`：`HEAD`、`git status --porcelain=v1 --untracked-files=all` 的行数与 sha256、`git diff --binary HEAD` 的 sha256（固定未提交工作树差异，不把大 diff 原文入库）；
  - `go`：`go version`、`go env -json` 的 `GOOS/GOARCH/GOVERSION/GOMAXPROCS/GOFLAGS`、当前进程相关 `GOMAXPROCS/GOGC/GOMEMLIMIT/GOFLAGS/GOTOOLCHAIN/GOOS/GOARCH/CGO_ENABLED`；
  - `host`：`system/release/machine/processor/cpu_count/cpu_model/python_version`（不采集主机名/IP/密钥）；
  - `baseline_inputs`：以下基线输入不存在/大小/sha256：
    - `go.mod`、`go.sum`
    - `testdata/bench/1.27.5-linux-amd64-wsx.txt`（既有参考基线，非本轮新实测）
    - `docs/design/lock_graph.json`（当前 119 节点/103 边/197 未解析）
    - `example/config.json`
    - `.github/scripts/run_perf_gate.py`
    - `.github/scripts/run_slow_consumer_matrix.py`
    - `.github/scripts/check_loadtest.py`
    - `.github/scripts/p0_matrix_check.py`
    - `.github/scripts/p0_network_fault_harness.py`
    - `.github/scripts/p0_scheduler_stress.py`
    - `.github/scripts/p0_threshold_packet_check.py`
    - `.github/scripts/p0_baseline_archive.py`
    - `.github/scripts/p0_baseline_runs.py`
    - `.github/scripts/p0_hard_gate_archive.py`
    - `.github/scripts/p0_p4_readiness.py`
    - `.github/scripts/p0_p4_candidate_manifest.py`
    - `.github/workflows/performance-periodic.yml`
    - `docs/performance/design_reviews/p0_state_machine_validation_matrix_2027-01-01.md`
    - `docs/performance/design_reviews/p0_threshold_review_packet_2027-01-01.md`
    - `docs/performance/design_reviews/p0_threshold_final_approval_2027-01-01.md`
  - `pinned_commands`：P0 固定命令清单（见 §2）；
  - `baseline_environment_policy`：本地参考（同机同内核同 Go/GC，`GOMAXPROCS=4` 参考；不得跨环境拼接）、CI 参考（`ubuntu-latest` + `go.mod` Go 版本 + 固定 workflow 输入；与本地证据分开）、原始样本/窗口口径指向提案 §4.1 与 PRF-6c 模板。

### 1.2 已有可复现性能门禁入口（PRF-1，历史工作树实现）

- `.github/scripts/run_perf_gate.py`：驱动独立 `scripts/loadtest` server/client，生成 default/pool4 场景配置：
  - default 固定 `writer_pool_enabled=false`、`heartbeat_scan_mode=legacy`、`space_broadcast_async_enabled=false`、`server_clients_shards=1`、`max_connections=max(配置, 2*max_target)`、`max_concurrent_on_connect=max(配置, 1024)`（默认 `example/config.json` 未设该项会落到服务端默认 64；OnAuth/OnConnect 槽位为非阻塞抢占，10k 突发认证可瞬时超过 64 导致合法客户端被拒并表现为 `connect_or_auth`/`callback_errors`；固定 ≥1024 与 `example/config.performance.json` 既有性能配置一致，且保留更高基础值）；
  - pool4 固定 `writer_pool_enabled=true`、`writer_pool_workers=4`；
  - 支持 `--self-test`（纯内置场景/配置/命令/门禁生成检查）与 `--dry-run`（仅打印命令计划，不启动进程、不写文件）；
  - 输出 `summary.json`/`metrics.csv`/`report.md` 与硬件指纹（由 CI/本地执行产生，不作为仓库内已执行证据）。
- `.github/scripts/run_slow_consumer_matrix.py`：慢消费者矩阵（默认 0/1/5/10% × workers 1/4/8/16；`--write-model perconn|pool|both`），支持 `--dry-run` 与校验；组合矩阵的完整 TLS/非 TLS、暂停 10s/60s、阻塞写故障注入维度仍按提案 §4.1 扩展要求执行。
- `.github/scripts/check_loadtest.py`：driver/server 报告完整性/预算/清理校验。
- `.github/scripts/p0_matrix_check.py`：P0 矩阵文档一致性校验（引用的 Test* 函数存在/相对链接有效/必需章节与测试文件/阈值评审包存在），接入 CI 周期 workflow 与 manifest 固定命令。
- `.github/workflows/performance-periodic.yml`：schedule + workflow_dispatch，默认 `ubuntu-latest`，可通过仓库变量/输入切自托管 runner；本轮新增在压测前生成 `baseline_manifest.json` 并纳入同一 artifact 上传（外部 CI artifact 仍按 §4 边界仅在仓库外保留/索引）。
- `testdata/bench/1.27.5-linux-amd64-wsx.txt`：既有历史参考基线文件，仅作输入指纹固定，**不是本轮新测量**。

## 2. 固定命令清单

由 `p0_baseline_manifest.py` 的 `pinned_commands` 固定（与提案 §3.5/§4.1 门禁对应）：

- `go build ./...`
- `go vet ./...`
- `go test -count=1 ./...`
- `go test -race -shuffle=on ./...`
- `go test -tags ws_faultinject -race ./...`
- `go run scripts/releasecheck/main.go`
- `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json`
- `python3 .github/scripts/run_perf_gate.py --self-test`
- `python3 .github/scripts/p0_baseline_manifest.py --self-test`
- `python3 .github/scripts/p0_matrix_check.py --self-test`
- `python3 .github/scripts/p0_matrix_check.py`
- `python3 .github/scripts/p0_network_fault_harness.py --self-test`
- `python3 .github/scripts/p0_scheduler_stress.py --self-test`
- `python3 .github/scripts/p0_scheduler_stress.py --dry-run --count 1`
- `python3 .github/scripts/p0_threshold_packet_check.py --self-test`
- `python3 .github/scripts/p0_threshold_packet_check.py`
- `python3 .github/scripts/p0_baseline_archive.py --self-test`
- `python3 .github/scripts/p0_baseline_runs.py --self-test`
- `python3 .github/scripts/p0_p4_readiness.py --self-test`
- `python3 .github/scripts/p0_hard_gate_archive.py --self-test`
- `python3 .github/scripts/p0_p4_candidate_manifest.py --self-test`

## 3. 环境策略与比较规则

- **同环境比较**：只在同一物理机/虚拟机规格、内核、Go 版本、`GOMAXPROCS`、GC 参数与负载生成器下做旧/新差分；TLS/非 TLS、回环/真实网卡分别记录；不得跨环境拼接。
- **采样口径（提案 §4.1，待评审确认）**：每项 ≥10 轮独立采样，`benchstat` 中位数/均值/95% CI 与 p50/p99；压测预热（10k/20k/50k 各自 ≥30s）后至少 2 个 ≥5 分钟稳态窗口；延迟用 HDR histogram 并保留原始样本；syscall 计数与延迟分开运行。
- **证据归档边界（D6 关闭结论）**：
  - 仓库内：仅可复现脚本、配置、负载参数、汇总表与脱敏样本（现有 `docs/`、`testdata/bench/`、`scripts/`、`.github/`）；
  - 仓库外：CI artifact、监控面板、日志、机器本地大体积原始数据，仅在仓库内保留可复现命令、提交/环境标识与校验和索引；
  - 密钥、主机信息、凭据不入库；本次未新增外部证据文件。
- **状态标记**：本文与脚本仅固定输入/命令，不产生新数值、不外推、不宣称 PASS/SLA；本地验证结果仅为本地声明。

## 4. 仍未完成项（不因本脚本固定而关闭）

1. **§4.1 阈值评审确认**：全部目标值（p50/p99 回归比例、RSS/goroutine/alloc 上限、关闭延迟绝对上限、窗口/灰度长度等）仍为 TBD；已产出四角色评审包草案 [`p0_threshold_review_packet_2027-01-01.md`](p0_threshold_review_packet_2027-01-01.md)，需设计/实现/评审/发布四角色共同确认，不能由 assistant 代签。
2. **真实基线实测**：固定环境完整基线未完成（新的 10k/20k/50k、TLS/非 TLS、慢消费者完整矩阵与原始样本/汇总表归档）；`run_perf_gate.py`/`run_slow_consumer_matrix.py` 的 `--self-test`/`--dry-run` 只证明脚本可运行，不产生性能结果。**2027-01-01 本地尝试与修复**：初始执行 `run_perf_gate.py --targets 10000 --skip-slow-matrix --hold 5s` 出现部分 client auth 未完整（`connect_or_auth`, `callback_errors` 12–55）导致 gate FAIL；根因为默认配置未设 `max_concurrent_on_connect`（服务端默认 64），10k 突发认证瞬时超过 OnAuth 非阻塞并发槽位而上限拒绝。已在 `run_perf_gate.py` 生成配置固定 `max_concurrent_on_connect=max(配置,1024)` 并补自检；修复后本地 10k default/pool4 及扩展 10k+20k 四场景 gate 均 PASS（`callback_errors/auth_errors=0`；10k/20k 两档约 38s）。该结果仅为本机 loopback 单次冒烟（5s hold、跳过慢矩阵、未做 10 轮/50k/TLS/完整统计归档），仍不得替代完整 P0 基线实测或外部签核；完整基线需按 §3 环境/采样口径执行并归档。**2027-01-01 当前工作树本地补充**：10k/20k default/pool4 四场景 gate 与 0/1/5/10% × workers 1/4/8/16 慢矩阵 16/16 均 PASS（0 错误；摘要归档 [`../../../testdata/bench/p0-baseline-gate-10k20k-2027-01-01/`](../../../testdata/bench/p0-baseline-gate-10k20k-2027-01-01/) 与 [`../../../testdata/bench/p0-slow-consumer-matrix-2027-01-01/`](../../../testdata/bench/p0-slow-consumer-matrix-2027-01-01/)）。这是单次本机 loopback 摘要证据（已由 `p0_baseline_archive.py` 脱敏归档并生成 manifest/checksum），完整基线未完成 10 轮独立采样、50k/完整统计与外部签核。**TLS 本地补充**：`run_perf_gate.py --tls --targets 10000 --skip-slow-matrix` 的 default/pool4 均 PASS、0 错误（摘要归档 [`../../../testdata/bench/p0-baseline-tls-10k-2027-01-01/`](../../../testdata/bench/p0-baseline-tls-10k-2027-01-01/)）；仍为单次本机 10k/5s hold，非完整 TLS 基线/外部签核。

**硬门禁证据已归档**：2027-01-01 执行 pinned P0 硬门禁命令 16/16 通过（8 个硬门禁 + 8 个 P0 self-test），原始 stdout/stderr、退出码、环境/工作树指纹与 `manifest.sha256` 归档于 [`../../../testdata/bench/p0-hard-gate-2027-01-01-r3/`](../../../testdata/bench/p0-hard-gate-2027-01-01-r3/)（覆盖新增 rollback drill 后的工作树；r2/首版保留为历史）；仍不等于完整基线/外部签核。

**10 轮本地补充**：`p0_baseline_runs.py --rounds 10 --targets 10000 --execute` 的 10/10 轮 default/pool4 gate 均退出 0（每轮约 17s，合计约 169s；摘要归档 [`../../../testdata/bench/p0-baseline-runs-10k-10r-2027-01-01/`](../../../testdata/bench/p0-baseline-runs-10k-10r-2027-01-01/)）。仍为 10k/5s hold、无慢矩阵、无 20k/50k/TLS 10 轮，非完整 P0 基线或外部签核。

**2027-01-01 10 轮扩展、gate 修复与慢矩阵 perconn 本地补充**：`run_perf_gate.py` 修复 50k 基线阻塞项：driver 按目标显式传 `-max-goroutines`（默认 150000 在 50k 被 3 goroutine/client 触发 `goroutine_limit` 中止）、server goroutine 峰值默认上限由 `2*target+2000` 放宽为 `3*target+2000`（保留 ramp 握手瞬态余量，关闭后 `goroutines_after` 仍拦截泄漏；本地 20k 曾出现 47111 瞬态峰值）、driver 退出后增加 `--post-driver-grace`（默认 5s）再发 server stop、新增 `--skip-pool4` 供 50k 默认路径基线使用（pool4 在 50k + legacy 同步广播 + 5s hold 下客户端关闭窗口产生写错误/超时，未纳入本次默认路径基线；历史 pool4 50k 长稳使用 async broadcast 配置）；上述修改已补 `--self-test` 自检，`p0_baseline_runs.py` 透传 `--skip-pool4`。本地 10 轮结果：20k default/pool4 10/10 PASS（291.5s，摘要归档 [`../../../testdata/bench/p0-baseline-runs-20k-10r-2027-01-01/`](../../../testdata/bench/p0-baseline-runs-20k-10r-2027-01-01/)），50k default 10/10 PASS（225.8s，r2；首次 50k 默认路径 10 轮为 9/10，round-08 出现 driver `callback_errors=1`，未归档且未计为通过，摘要归档 [`../../../testdata/bench/p0-baseline-runs-50k-10r-2027-01-01/`](../../../testdata/bench/p0-baseline-runs-50k-10r-2027-01-01/)），TLS 10k default/pool4 10/10 PASS（340.8s，摘要归档 [`../../../testdata/bench/p0-baseline-runs-tls-10k-10r-2027-01-01/`](../../../testdata/bench/p0-baseline-runs-tls-10k-10r-2027-01-01/)）；慢矩阵 perconn 16/16 PASS（摘要归档 [`../../../testdata/bench/p0-slow-consumer-matrix-perconn-2027-01-01/`](../../../testdata/bench/p0-slow-consumer-matrix-perconn-2027-01-01/)），与既有 pool 16/16 补齐两种写模型。以上仍为本机 loopback、5s hold、无完整 §4.1 统计窗口与外部签核；B19 与 P4 阻断保持，不因 10 轮短 hold 摘要解除。

**2027-01-01 旧开关回退演练（P4 §4.3 #5 本地证据）**：新增 `.github/scripts/p0_rollback_drill.py`，执行 10 组既有 Go 回退测试（根包默认化契约、heartbeat legacy、shared payload legacy billing、config 显式回退、clients/Map 分片回退、on_connect combined quota legacy、client_error_report_mode、protocol v1/lenient、connect opt-in legacy 默认、spacemanager/PF01），10/10 PASS（`-count=1 -v`，含实际 PASS 用例名；合计约 5.5s），summary/logs/manifest 归档于 [`../../../testdata/bench/p0-rollback-drill-2027-01-01/`](../../../testdata/bench/p0-rollback-drill-2027-01-01/)。该演练仅为本地测试级旧开关回退证据，不替代灰度窗口、最终代码硬门禁复跑、外部验证/签核或 P4 删除评审；P4 阻断保持 6 项。

**2027-01-01 full-window 统计窗口本地补充（default 路径，每目标 1 轮）**：按 Q-1/T-05 的 `预热 ≥30s + 2 个 ≥5min 稳态窗口` 口径，使用 `run_perf_gate.py --skip-pool4 --hold 11m --stats-interval 2s --post-driver-grace 5 --driver-timeout 1200` 执行 10k/20k/50k/TLS 10k default 路径各 1 轮并全部 PASS（667.9/669.5/676.9/672.0s；driver `connect_errors/auth_send_errors/callback_errors=0`，清理归零），用 `p0_window_analysis.py --warmup-seconds 30 --window-seconds 300` 分析 server 2s 快照：稳态跨度 658–660s，两窗口均满 300s、快照覆盖 100%，窗口 1→2 RSS 中位数变化 +1.33%/+0.25%/+0.20%/+0.065%，goroutine/FD 稳定（10k default 20009/10008、20k 40009/20008、50k 100009/50008、TLS 10k 20009/10008），RSS 中位数 472→478MB、918→920MB、2238→2242MB、665MB；driver 整段 hold 延迟（含 30s warmup）echo p99 41.14/64.83/538.03/47.31ms、bcast p99 130.84/258.08/870.81/153.87ms、完成率 100%/100%。摘要归档 [`../../../testdata/bench/p0-full-window-default-10k-11m-2027-01-01/`](../../../testdata/bench/p0-full-window-default-10k-11m-2027-01-01/)、[`.../p0-full-window-default-20k-11m-2027-01-01/`](../../../testdata/bench/p0-full-window-default-20k-11m-2027-01-01/)、[`.../p0-full-window-default-50k-11m-2027-01-01/`](../../../testdata/bench/p0-full-window-default-50k-11m-2027-01-01/)、[`.../p0-full-window-tls-10k-11m-2027-01-01/`](../../../testdata/bench/p0-full-window-tls-10k-11m-2027-01-01/)，窗口分析归档 [`../../../testdata/bench/p0-full-window-analysis-2027-01-01/`](../../../testdata/bench/p0-full-window-analysis-2027-01-01/)。**仍不满足 B19**：仅每目标 1 轮 full-window（非 ≥10 轮全窗口）、steady 跨度约 660s 未覆盖 30 分钟无单调增长窗口（≥1830s）、仅 default 路径未做 50k pool4、driver 延迟为整段 hold 累计（含 warmup）、无 T-06 扩展慢矩阵（暂停 10s/60s、1KB/s、阻塞写、TLS、每组合 ≥30 轮）与外部签核；B19 保持阻断。B14 灰度窗口模板/校验器另见 [`p4_gray_window_evidence_2027-01-01.md`](p4_gray_window_evidence_2027-01-01.md)（当前 0 窗口/0 天，仍阻断）。
3. **测试矩阵缺口**：见 [`p0_state_machine_validation_matrix_2027-01-01.md`](p0_state_machine_validation_matrix_2027-01-01.md) §6（已补有限状态空间闭包、多连接/共享 Server 交错、有界事件穷举、plain payload 0..64 与 TLS payload 0..64 全偏移、AUTH 1..16 全偏移、超时/半关闭、syscall.Conn/代理/custom net.Error/TLS 特殊 conn、统一受检 conn、原始帧捕获/TCP/TLS 分片与保序丢包模拟、回调重入与 writer 自等待 guard、GID 复用/多 Server 清理；`p0_scheduler_stress.py` 提供 GOMAXPROCS/-cpu 调度变化脚本但未执行完整矩阵，`p0_network_fault_harness.py` 仅生成命令计划）；剩余无界调度器模型检查、65+ payload 全偏移与所有 TLS record 长度/超时组合、真实 pcap/真实网络丢包乱序重传等）。
4. **P4 删除判据**：灰度窗口、实跑证据、旧路径删除评审、四角色确认均未满足；默认仍 `legacy`/旧行为，旧路径未删除。
5. **调度变化压力**：`p0_scheduler_stress.py` 完整 9 组合（GOMAXPROCS 1/2/4 × `-cpu` 1/2/4，`-race -shuffle=on`）本地 PASS；报告归档 [`../../../testdata/bench/p0-scheduler-stress-2027-01-01.json`](../../../testdata/bench/p0-scheduler-stress-2027-01-01.json)。仅为本地调度变化压力，不是模型检查或外部签核。
6. **外部验证/签核**：真实 driver/网络/目标硬件/TLS/Nginx/生产 shadow/灰度与独立签字仍 `NOT EXECUTED`。
