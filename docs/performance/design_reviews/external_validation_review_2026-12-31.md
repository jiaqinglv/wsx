# PRF-6c 外部验证/签核计划仓库内设计评审（2026-12-31）

> **2027-01-01 工作树实施备注（未提交）**：本轮 PF/默认化工作树实施不改变外部验证结论；独立 driver/真实网络/TLS/mTLS/SNI/Nginx/目标硬件/生产长期 shadow/灰度/正式独立评审签字仍为 **NOT EXECUTED**，不伪造 PASS/测量值/签名。

> 状态：**仓库内设计评审**，不是外部独立评审或签核。外部项均为 **NOT EXECUTED**，不伪造 PASS、测量值或签名。基线 `e24faca` + 工作树未提交实现。**2027-01-01 文档修复状态**：签名模板 §4/§5/§6 与 SLO §5 的命令/归档缺口已按本轮修复；生产 shadow/灰度执行清单已补至模板 §4.6（清单/指标字段/窗口/判定/回滚/归档，2027-01-01 修订）；所有外部环境实际执行与签字仍为 NOT EXECUTED。**2027-01-01 后续补充**：模板 §4.6 生产/预发长期 shadow 与灰度放量清单/指标/判定/回滚/归档已补齐（S0–S5 各阶段与签字栏均为未完成/待外部签核/NOT EXECUTED）；PF-02 Option C、connect 新 opt-in 模式、根包 `write_engine.go` P2、Round6 A1–A7 与 lockgraph 119/103/197 仅属仓库内实现/本地验证声明，不改变外部验证结论、不伪造 PASS/测量/签名。评审对象：[签名模板](../prf6c_signoff_template_2026-12-31.md)、[剩余项处置](../remaining_items_disposition_2026-12-31.md)、[SLO 定案](../slo_decision_2026-12-29.md)、[证据边界](../../design/evidence_boundaries_2026-12-29.md)、[run_perf_gate.py](../../../.github/scripts/run_perf_gate.py)、[run_slow_consumer_matrix.py](../../../.github/scripts/run_slow_consumer_matrix.py)、[check_loadtest.py](../../../.github/scripts/check_loadtest.py)、[loadtest README](../../../scripts/loadtest/README.md)、[performance-periodic.yml](../../../.github/workflows/performance-periodic.yml)。

## 1 状态声明

独立 driver/真实网络、目标硬件、TLS/mTLS/SNI/Nginx、生产 shadow/灰度、独立评审签字均为 **NOT EXECUTED / 待外部执行**；仓库内测试、本地 loopback 与脚本 dry-run 仅作预演，不构成外部证据。签核表空栏保持“待填/待外部签核/未完成”。

## 2 计划完整性

| 计划项 | 原审查缺口 | 当前状态（2027-01-01 修订） |
|---|---|---|
| 独立 driver 10k/20k 默认 vs pool4 | 模板 §4.2 仅单次 driver 命令；client 接受 `-write-model/-write-workers` 但仅影响报告/配置元数据、不改变服务端写模型（`scripts/loadtest/main.go:434-435`、README 说明），缺少默认 perconn 与 pool4 各一套 server 启动块/对照；缺 `-source-ips` 与超时保护 | **已修复（文档模板）**：§4.2.1/§4.2.2 各提供 server+driver 独立主机块，`-write-model` / `-write-workers` 明确只在 server 侧生效（perconn 不传 workers；pool4 在 server 侧传 pool/4）；driver 用 `timeout` 包裹、保存真实 rc，可选 `SOURCE_IPS`；server 统一 `-server-duration 0` + 显式停止/rc。外部实跑仍 **未完成** |
| 慢消费者矩阵 | 模板 §4.5 仅单用例示例，无 16/32 组循环与逐例 server 重启；`both` 中 perconn 按 workers 重复 4 次（perconn 不受 workers 影响）；0% 用例矩阵传 `none + ratio 0`（`run_slow_consumer_matrix.py:345-346`），模板用 `none` 不传 ratio，两者均合法 | **已修复（模板/说明；脚本未改）**：§4.5 保留本地 16 组矩阵命令；独立环境增加逐例循环（每 ratio 1 次 perconn + pool×workers 1/4/8/16 = 20 例去重），每例重启 server 并保存 server rc，driver/校验后写 `driver.done`；明确注明脚本 `--write-model both` 仍为 32 组且 perconn 按 workers 重复 4 次；保留 0% 合法形式说明（`none` 或 `none + ratio 0` 均合法）。外部实跑仍 **未完成** |
| 50k 30m/1h | 已用 `-server-duration 0` + 信号停止，方向正确；但跨主机无具体停止/取 rc 步骤，未定义 30m/1h soak 的无饱和复测窗口及复测触发条件 | **已修复（文档模板）**：§4.3 拆分 server/driver/校验/停止独立主机块；包装脚本记录 PID、显式 `SIGINT` 停止并保存/校验 server rc；补充 30m/1h 独立窗口、无饱和复测窗口与失败/变更/资源异常重跑触发条件，不复用旧 PASS。外部实跑仍 **未完成** |
| TLS/mTLS/SNI/Nginx | §3 列出证书轮换/失败保旧/过期窗口，§4.4 无对应步骤与命令；Nginx 仅注释，未给代理超时/缓冲/upstream 核验与独立入口变量 | **已修复（文档模板）**：§4.4 driver 移除 server 证书/私钥（只用 `-client-ca/-client-cert/-client-key` + performance profile，不再传 server `-cert/-key`）；server 统一 `-server-duration 0` + 停止/rc；补 4.4.1 证书轮换（新握手探测、已有连接保持）、4.4.2 失败保旧/fail-closed 边界与恢复探针、4.4.3 过期窗口步骤、4.4.4 Nginx 版本/配置 hash/关键指令/upstream/access-error 日志/101 统计核验。外部实跑仍 **未完成 / NOT EXECUTED** |
| 目标硬件指纹 | §2 全为人工待填；§4.1 已含 `ulimit -n`（`:113`），缺 sysctl 关键项、网卡/队列、TLS 证书 SHA-256/有效期、Nginx 配置 hash 采集命令 | **已修复（文档模板）**：§4.1 补 sysctl 关键项、网卡驱动/通道/ring（ethtool）、证书 SHA-256/有效期（openssl x509，只记录公钥信息）、Nginx 版本/`nginx -T` 配置 hash/关键指令、`git status --porcelain`/`git diff | sha256sum`、loadtest 二进制 sha256 与跨主机 ARCHIVE_DIR 共享/回传说明。指纹仍待外部填写 |
| 生产 shadow/灰度 | §3 仅有行项，缺采集字段、窗口、零失配/可解释失配判定、导出来源与回滚演练步骤 | **已修复（文档清单，2027-01-01 修订）**：模板 §4.6 补生产/预发长期 shadow 与灰度放量执行清单（前置/观测模式、指标字段与采集来源/默认导出边界、窗口与采样要求、零失配/可解释失配判定、S0–S5 分级放量与门禁、回滚步骤/开关与验证、归档格式与失配台账、§5 归档清单项）；所有外部实跑/判定/签核仍为 **未完成 / NOT EXECUTED / 待外部签核**，不伪造 PASS 或测量 |
| 独立评审签字 | 角色/窗口栏齐备，但证据完整性与签字责任未与 manifest 校验挂钩 | **已修复（模板侧）**：§5 补 `manifest.sha256` 生成与 `sha256sum -c` 校验命令、归档清单要求保留校验输出，并明确缺 server rc/指纹/校验记录/manifest 校验不得签核；外部独立评审签字仍 **未完成** |

## 3 命令/脚本可执行性与前置（2027-01-01 修订）

- **runner/主机拓扑**：`run_perf_gate.py` 与 `run_slow_consumer_matrix.py` 端口/URL 硬编码 `127.0.0.1`，无远程 `--server-url`/地址参数，只能作本机/自托管 runner 预演；独立 driver 必须按模板拆分的 `loadtest -role server/client` 执行，且 `SERVER_URL`/`SOURCE_IPS` 必须为非 loopback 真实地址，禁止复用脚本默认 `127.0.0.x`。模板 §4.2/4.3/4.4/4.5 已按主机拆分 server/driver 块。
- **校验器**：`check_loadtest.py --role client` 可校验 driver-only 报告并跳过 `server_stats`/server 清理字段；模板 §4.2/4.3/4.4/4.5 的 driver 校验命令均已传 `--role client`、真实 `--rc`（读取 `.rc` 文件）、`--expected-stages`、`--max-goroutines-after-slack`、`--max-fds-after` 等适用参数。`check_loadtest.py --role server` 已实现 server-only 报告校验（需要 `report.role=server` 与 `server` 对象；校验 stop/errors/server_stats 清零与 resources；`--kind` 可省略、`--max-goroutines-peak` 必填），模板 §4.2–§4.5 已给出 server 报告校验命令（`.github/scripts/test_check_loadtest.py` 12 用例通过）；仍按 §5 清单人工核对 `server.write_model/write_pool_workers`。矩阵 `summary.json` 明确不得传入。
- **慢矩阵参数**：`--write-model both` 支持 32 组，0% 用例矩阵传 `none + ratio 0`（`run_slow_consumer_matrix.py:345-346`）、模板独立命令用 `none` 不传 ratio（或显式 `none + ratio 0`），均符合 `validateSlowConsumer`；模板已注明 `both` 中 perconn 按 workers 重复 4 次，独立环境循环按每 ratio 1 次 perconn + 4 个 pool workers = 20 例去重；脚本仅 loopback 且不产硬件指纹/manifest 的边界保留。
- **SERVER_PID/信号**：模板 §4.2/4.3/4.4/4.5 全部拆分为 server 主机与 driver 主机独立代码块，禁止同一 bash 块跨主机 kill；server 通过 §4.1 包装脚本 `run-server.sh` 记录真实 PID 并在退出后写 `.rc`；server 主机显式停止块发送 `SIGINT` 并等待/校验 server rc；统一 `-server-duration 0`（原 §4.2 180s、§4.4 120s 已改），避免固定时长在 hold 中提前停机。逐例循环通过共享 ARCHIVE_DIR 的 ready/done/rc 文件协调，非共享目录则按例手动同步并保证每例 server 重启。
- **归档**：§4.1 补 `ARCHIVE_DIR` 跨主机共享/回传约定、`commands.sh`、`git rev-parse HEAD`/`git status --porcelain`/`git diff | sha256sum`/loadtest 二进制 sha256、sysctl/网卡/证书/Nginx 配置 hash 采集；§5 补 `manifest.sha256` 生成（`find ... sha256sum`）与校验（`sha256sum -c`）命令及清单，缺 server rc/指纹/校验输出/manifest 校验不得签核。

## 4 设计评审选项与建议

1. **仓库/外部衔接**：仓库内保留 `run_perf_gate.py`/矩阵/`check_loadtest.py` 作本地回归、runner 预演与报告契约自检（`--dry-run`/`--self-test` 可本地跑）；外部环境产出原始 JSON/TXT/rc/指纹/日志，经 `manifest.sha256` 固定后交独立评审。不得用 `run_perf_gate` 的 loopback 结果替代独立 driver 证据。
2. **必须外部**：真实跨主机网络、目标硬件、部署侧 TLS/mTLS/SNI/Nginx、生产 shadow/灰度及独立签字。
3. **失败/回滚/复测**：任一门禁失败保留失败原始 artifact 与退出码，禁止覆盖；回滚以 server 侧关闭 `writer_pool_enabled`/`-write-model perconn` 并重启验证连接/广播/清理归零；修复后按相同命令、同一硬件指纹重跑并生成新归档目录与评审记录，不复用旧 PASS。
4. **证据与责任**：执行方负责原始输出与硬件/配置指纹，独立评审人核对 manifest、阈值口径与未达标披露，发布负责人接受残余风险并签字；缺任一指纹或校验输出不得签核。

## 5 缺口清单与最小改进（2027-01-01 状态）

- [x] 模板 §4.2 明确默认 perconn/pool4 两套 server+driver，补 `-source-ips` 与 `timeout` 包裹（**已修复**；write-model/workers 明确放 server 侧，driver 不传写模型参数）。
- [x] 模板 §4.3/4.4/4.5 跨主机停止改为显式步骤并捕获 server rc（**已修复**；§4.3 一并拆分；§4.1 包装脚本记录真实 PID、server 主机显式停止/保存 rc；禁止同一 bash 块跨主机 kill）。
- [x] 模板 §4.4 补证书轮换/失败保旧/过期窗口步骤与 Nginx 配置/upstream/日志核验（**已修复文档与命令模板**；外部执行仍 NOT EXECUTED）。
- [x] 模板 §5 补 `sha256sum` 生成/校验命令，§4.1 补网卡/TLS/Nginx/ulimit/sysctl 指纹采集、git status/diff/二进制 sha256 与跨主机归档说明（**已修复**）。
- [x] 模板补生产 shadow/灰度执行清单与指标字段（**已修复（文档清单，2027-01-01 修订）**：模板 §4.6 补执行清单、字段、窗口、判定、回滚与归档格式，§5 补归档项；相关外部项仍保持 NOT EXECUTED / 待外部签核，不伪造 PASS/测量）。
- [x] 模板 `check_loadtest` 补 `--max-goroutines-after-slack`/`--max-fds-after` 与 server 报告校验；§4.3/§4.4 补 driver 报告校验命令（含 `--role client`/`--rc`/`--expected-stages`/资源阈值）；§4.2/§4.4 固定 `-server-duration` 改 `0`（**已修复**；`check_loadtest.py --role server` 已实现并经 12 个 unittest 验证，模板已同步 server 校验命令与人工 `write_model/write_pool_workers` 核对；§4.3/§4.5 同样使用 0 + 显式停止/rc）。
- [x] 慢矩阵 `both` 去重 perconn 或注明重复，模板补逐例循环（**已修复模板说明与去重循环**：注明脚本 `both` 32 组中 perconn 按 workers 重复 4 次，独立环境按 20 例去重并逐例重启 server；脚本本身未修改，行为保持不变）。
- [x] `check_loadtest --role client`/`--role server`、慢矩阵 `--write-model both` 已实现（`test_check_loadtest.py` 12 用例与 py_compile/self-test 已在本地复跑通过）；0% 矩阵传 `none + ratio 0`、模板用 `none` 不传 ratio，均合法；模板 §4.2/4.4 已拆分 server/driver，§4.3/§4.5 现已拆分、`SERVER_PID` 跨主机保护与 server rc 已完成（**已核对并同步**）。
- [x] `run_perf_gate.py` loopback/默认 target 限制：作为已知边界保留，勿标为独立环境入口（**已保留并标注**）。
- [x] SLO §5 `check_loadtest` 命令补 `--role client`、真实 rc/收尾资源参数（或标注历史记录不可作当前可复现命令）与固定 duration 说明（**已修复**：历史固定 180s/660s 与 `--rc 0` 明确标注不可直接复现，当前形态用 `-server-duration 0` + 显式停止/rc + 真实 `--rc` + 收尾参数）。
- [ ] 外部环境实际执行、独立评审与签字（**仍未完成 / NOT EXECUTED**；非文档修复项，须按模板在外部环境实跑归档并签字）。

## 6 决策建议

维持 **待外部执行/未签核**，不宣称对外 SLA。外部执行前须完成：①本地 `py_compile`/`--dry-run`/`--self-test`、`go build ./scripts/loadtest` 与测试；②文档缺口已按第 5 节修复（生产 shadow/灰度执行清单已补至模板 §4.6；该缺口修完但外部实跑/签核仍未完成）；③确定 driver/server/Nginx/证书/归档权限与网络源 IP、端口、防火墙、时间同步；④登记目标硬件与配置 hash、指定独立评审人/发布负责人及回滚责任人；⑤以上完成后才启动外部窗口，并按要求保留 server/driver rc、指纹、日志与 `manifest.sha256` 校验输出。

## 7 相关文档

[签名模板](../prf6c_signoff_template_2026-12-31.md)、[剩余项处置](../remaining_items_disposition_2026-12-31.md)、[SLO 定案](../slo_decision_2026-12-29.md)、[证据边界](../../design/evidence_boundaries_2026-12-29.md)、[默认化决策](../prf2_defaultization_decision_2026-12-31.md)、[周期门禁配置](../../../.github/workflows/performance-periodic.yml)、[loadtest 说明](../../../scripts/loadtest/README.md)、[多子代理核对记录](deferred_design_reviews_verification_2027-01-01.md)（2027-01-01 修订说明）。
