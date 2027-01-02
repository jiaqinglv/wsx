# 未实施方案多子代理核对记录（2027-01-01）

> **2027-01-01 后续实施备注（未提交；历史核对原文保留）**：本轮用户授权工作树实施已落地 PF-01/02/03/04/05/07/08/09/10/11/12 本轮子项与默认化（heartbeat=index、shared single charge=true、server_clients_shards=16/NewMap 16、on_connect_combined_quota=true，均带显式回退）；lockgraph 当前 119 节点 / 103 边 / 197 未解析（100/56/157、98/54/157 为历史）。**2027-01-01 后续已实施**：PF-02 完整 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布）、connect `AuthGateMode`/`WriteBatchMode`（仅 `single_frame`，`framed_batch` 拒绝）/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复、根包 `write_engine.go` P2、Round6 A1–A7、PRF-6c 模板 §4.6 清单；**仍延后/未启用**：PF-09/10 FramePool 默认自动接入/默认 DecodeFrame view、P4 旧路径删除按提案判据未执行、connect 新能力默认 legacy/同步、writer 池/异步广播/日志采样/回调控制/Stop 异步/SendQueue/默认 Prometheus 扩展导出仍关闭/opt-in；**外部项仍 NOT EXECUTED**（独立 driver/真实网络/TLS/Nginx/目标硬件/生产 shadow/灰度/正式签核，不伪造 PASS）。本文 §0–§4 的“未实施/默认不变”为核对时点记录，不作为当前状态。

> **状态**：仓库内多子代理只读核对记录，不是实施批准、性能验收或外部签核。
> 核对对象：本轮未实施/延后设计评审、默认化审批与外部验证方案（不含已另行核对的 PF-03/PF-11 提案）。
> 核对方式：7 个并行只读子代理，按领域核对 `docs/performance/design_reviews/` 其余 6 份评审、`deferred_design_review_2026-12-31.md`、`remaining_items_disposition_2026-12-31.md`、`prf2_defaultization_decision_2026-12-31.md`、`performance_architecture_fix_plan_2026-12-30.md`、`performance_implementation_review_2026-12-31.md` 及模板/脚本；均未修改代码、默认配置、公开 API 或协议。基线：`e24faca` + 当前工作树未提交实现。

## 0. 总体结论

- **未发现虚假实施/PASS/外部签核或默认翻转声明**：各评审文档整体维持延后/NO-GO/NOT EXECUTED 口径；当前默认值与 `internal/config/config.go`、`defaultization_contract_test.go` 及相关测试一致；核对时点 lockgraph 静态计数 100 节点/56 边/157 未解析一致（历史；当前 2027-01-01 工作树 119 节点/103 边/197 未解析；§4 后续实测 `lockgraph -check` 通过）。
- **首轮发现的高/中风险文档错误已在 §2/§4 修订关闭**：包括 PF-12 混用 Setter/直接赋值语义、PRF-6c 评审“已修复/通过”误导、PRF-2“缺 CI benchstat”过时表述、PF-02/PF-07 汇总缺失等；二次复核后仍有未关闭的实现/模板/证据缺口见 §4（未实施项仍不得直接实施或翻转默认）。
- **结论**：未实施方案仍不得直接实施或翻转默认；需先修订文档口径并补齐证据/设计（详见 §2、§3）。本次仅记录核对结果与必要文档修订，不改变代码与既有结论。

## 1. 分领域核对结果

### 1.1 PF-01 / PF-04 / PF-05（锁域与分片）

- **通过**：延后/NO-GO 口径与处置表/修复计划一致；已实施子集描述基本准确；默认值 `shared_payload_single_charge=false`、`server_clients_shards=0`、单分片 Map、`max_total_queued_bytes=0` 与契约测试一致；lockgraph 基线一致。
- **中**：PF-01 引文行号错误（Manager `mu` 在 `internal/spacemanager/spacemanager.go:77` 而非 `:95`；写入口约 `:164-537` 而非 `:164-560`）；PF-01 选项 A 未说明批量版本快照与最终锁内成员/关闭复核的线性化关系（存在 TOCTOU 风险，`space.go:1412-1426`、`client.go:1752-1762,1850-1867`）。
- **中**：PF-05 方案 A 未给出 `TokenInUse(token)` 的分片路由/线性化设计（`internal/registry/registry.go:539-557`）；PF-04 方案 A 未定义预留句柄的 shard/代次绑定与回退释放路由。
- **低**：PF-01 广播流程把回调分支 `broadcastMemberState` 说成无条件流程；PF-05 分片锁锚点 `map.go:414` 非取锁点（应为 `:117-130` 及调用点 `:215/:382/:422`）；`cleanupClosedClients` 应为 `server.go:2111-2140`、`server.go:3389-3392`；PF-04 默认值说明遗漏 `max_total_queued_bytes=0` 前提；文档路径/行号需校正。

### 1.2 PF-07 剩余 / PF-08（Writer 池与异步认证）

- **通过**：默认开关与子默认（writer 池 false/4/32/4；异步广播 false；auth 4/2s）与代码一致；固定槽位/FIFO/fail-closed/单次 settle/分片 wake/watchdog/maxOverflow 描述基本一致；延后/NO-GO 口径一致。
- **中**：Option B 缺少“阻塞写不可抢占”约束——`softSlice`/`slowWriters` 仅在写完成后统计，watchdog 只能补 overflow worker，不能驱逐执行中的慢写（`writer_pool.go:580-638,1164-1204`）；需承接修复计划的 writeTimeout/强关/drainDeadline 边界。
- **中**：§3“慢写驱逐不得改变普通路径可见语义”与 Option B 驱逐语义冲突，应限定普通非驱逐路径并明确驱逐子开关/错误/丢弃/关闭优先级与观测。§3“无 goroutine 泄漏”过强：auth busy worker 不参与 Stop join（`space_async.go:1002-1013`、`space_async_auth_pool_test.go:542-553`），应改为“空闲 worker 收敛、在途回调有界不 join”。
- **低**：多处行号漂移（`writer_pool.go:41/573` vs 实际 `:40/:574`；`space_async.go:908` 为队列 head，且为均摊 O(1)）；“集中超时轮”实为有序 deadline 切片+单 timer（`space_async_auth.go:362-418`），`req.timer` 生产路径未赋值（`:476-483` 为死路径，实际靠 deadline 比较 `:466-471`）；Option D“无量化热点”缺证据；Option A 增量范围需列明已有 `slowWriters` 指标/直方图/分片测试与新增项。

### 1.3 PF-09 / PF-10（零拷贝与协议）

- **通过**：DecodeFrame 复制实现、FramePool 公开别名/零值禁用、PayloadLease/owned 路径引用、logsample 单锁与默认关闭、协议 golden/fuzz 测试与文档链接基本一致。
- **中**：默认路径“copyData 安全拷贝”表述不准确——空间默认广播先复制一次后只读共享（`space.go:1527-1535,1573-1582`），`Client.SendData` 使用独占新帧（`client.go:2535-2539`），owned 路径仅 `onRelease!=nil` 生效（`space.go:1360-1389`），需区分默认/opt-in。
- **中**：`remaining_items_disposition` 的“未实施（API-only opt-in/单锁）”与实际已默认落地子集（空间广播单次复制共享、协议/日志 ASCII 优化）不一致；NO-GO 应限定剩余子项（FramePool 自动接入、默认 DecodeFrame view、日志采样分片锁）。
- **中**：FramePool 不校验缓冲来源/重复 Put（`internal/framepool/framepool.go:154-185`），现有验证未覆盖并发 double-Put/重复 Acquire/未退出即 Put；“view 生命周期”缺非逃逸/消费者审计与逐字节等价验证；性能门禁缺环境参数/样本数/显著性/soak 阈值；§6 最小实验缺日志采样争用基准。
- **低**：行号不精确（`framepool.go:77-86`、`owned_payload.go:31-111`、`internal/protocol/version.go:83` 等）；ASCII 安全标记无分配折叠，非 ASCII 仍 `strings.ToLower`（`internal/logsample/logsample.go:294-324`）。

### 1.4 PF-12（回调生命周期）

- **高**：文档称“公开字段直接赋值仍走 callbackCfgMu 回退/M1 语义保持”，但工作树 `SetOnBinaryMessage`/`BindServer` 发布非 nil 快照后热路径无锁命中快照，之后直接替换/置 nil 公开字段会被静默忽略；`SetOnBinaryMessage(nil)` 会同时清空快照与公开字段，之后需重新赋公开字段才回退读锁（`binary_handler.go:16-54`、`router.go:157-183`、`client.go:4278`）；与全量原子化 NO-GO 论证也自相矛盾（已修订文档）。
- **中**：文档头“不改变默认值/API”与新增公开 API/配置项不符（`SetOnBinaryMessage`、`ClientErrorReportWaitTimeoutMs`）；`Use` 运行期更新 HEAD 已存在，本轮只是原子快照发布/测试；§1 读路径仍按每条消息 `callbackCfgMu.RLock` 描述已过时（现为非 nil 快照无锁，nil 才回退读锁）；验证/回滚未覆盖混用 quick path。
- **中**：残留隔离方案②把 active+residual 合并后实际准入上限由约 `2*limit` 收紧为 `limit`，不是“默认上限不变”（`server.go:1355-1441,1457-1479`）；`reportError` 异步未分析与既有 `stop_notify_mode=async` 的 `enqueueStopNotifyError` 重叠/优先级（`client.go:1005-1008,2977-2982`、`stop_notify.go:549`）。
- **低**：多处行号漂移（`server.go`/`router.go` 若干行）；“同 goroutine 错误抑制”仅客户端有，服务端 `reportErrorWithGID` 无抑制（`client.go:988-1003`、`server.go:1875-1887`）。

### 1.5 PRF-2（默认化审批）

- **高**：表格多处写“缺 CI benchstat/固定环境 benchstat”，但 `docs/design/defaultization_evidence.md:16` 已记录 ubuntu-latest 正式基线（run 52446986163/Nightly 52459486644）关闭该历史缺口；应改为“切换前需对新实现复测并归档”。
- **中**：遗漏 `StopAdaptiveConcurrency=false` 等候选/排除口径（`defaultization_evidence.md:23`、`defaultization_contract_test.go:45-48`）；TLS reload 缺口过度（本地回滚演练/扩展矩阵已完成，缺部署侧真实长稳与外部签核）；默认 Prometheus 导出边界不准确（默认 `MetricsText` 已含广播队列/计数与心跳 shadow，待评审为 WriterPool/广播阶段/SpaceManagerShadow/Callback 扩展段）；`RequireTLS` 属范围外安全项；writer 默认断言缺口应区分 `writer_pool_test.go` 已覆盖启停/workers 与 ct 缺 batch/overflow 断言。
- **低**：测试名应为 `TestDefaultizationContract.*`（实际 `TestDefaultizationContractDefaultsOff` 等）；`map.go`/`framepool.go` 路径补全 `internal/...`；`heartbeat_scan_mode` 默认字段注释与运行时归一化区分；优先顺序与 `defaultization_evidence.md` 不一致；`shared_payload_single_charge` 需注明仅 `max_total_queued_bytes>0` 条件成立；新增 `client_error_report_wait_timeout_ms=500` 为配置化非默认翻转候选。

### 1.6 PRF-6c（外部验证计划）

- **高（首轮已修订关闭）**：首轮核对发现评审把“模板 server/driver 拆分与 `SERVER_PID` 保护”列为“已修复/通过”，而模板 §4.3（`prf6c_signoff_template_2026-12-31.md:157-187`）与 §4.5（`:255-306`）仍把 server/driver/kill 放同一 bash 块，无法跨主机执行，存在虚假 PASS 风险；已修订 external_validation_review 撤回该误导并保留为未修复缺口（实际模板仍待修，见 §4）。
- **中**：模板 §4.5 实际为同一代码块（`SLOW_ARGS`/`rc` 同块定义使用），§4.3 也同块；真正问题是同块混合跨主机步骤而非跨块变量丢失。client 接受 `-write-model` 仅影响报告/配置元数据，不改变服务端写模型；模板 §4.2 缺 perconn/pool4 两套 server 启动块。
- **中**：§4.3/§4.4 缺 `check_loadtest.py` 校验命令；固定 `-server-duration` 提前停机风险未列入必改项（§4.2 `180s`、§4.4 `120s` 应统一 `0`+显式停止/rc 归档）；`check_loadtest` 未传 `--max-goroutines-after-slack/--max-fds-after`、缺 server 报告核对。
- **低**：0% 用 `none + ratio 0`（矩阵）与模板 `none` 不传 ratio 两种合法形式描述不精确；§4.1 `ulimit -n` 已有，实际缺 sysctl/队列/证书 SHA/有效期/Nginx hash；“unsaturated 复测窗口”无仓库依据；server JSON 已保存，缺 rc 获取/跨主机停止；§5“已修复/通过”缺执行命令/证据。

### 1.7 PF-02 与其余口径一致性

- **高**：`deferred_design_review_2026-12-31.md` 总体清单/分领域表/决策表缺 PF-02，7 份设计评审无 PF-02 `heartbeatIndexMu` 完整拆分设计（仅默认化评审涉及 `heartbeat_scan_mode`）；`remaining_items_disposition` 有 PF-02 行但缺对应锁拆分评审。
- **中**：`performance_architecture_fix_plan_2026-12-30.md` 历史批次验证记录把 lockgraph 写成 100/56/157（历史为 80/42/143 或 L6 97/53/157），应区分“当前工作树基线”；`performance_implementation_review_2026-12-31.md` M4“已同步修复”与外部评审新增缺口未修冲突，应写“原 M4 四项已修/外部评审新增缺口未修”；PF-02“rebuild 锁外构建+swap”存在 token 耗尽回退路径仍持 `heartbeatIndexMu` 写锁构建的例外（`heartbeat_index.go:721-725,872-881,1348-1360`）；`SetOnBinaryMessage` 混用语义需在摘要/处置表明确。
- **低**：PRF-6c 模板 `metricsadmin` 开关默认描述错误（`writer_pool_metrics/broadcast_metrics` nil 默认开，`callback_metrics` nil 默认关仅显式 true 合并，`metricsadmin.go:49-54,79-93`）；PF-07 在总体清单/处置总表缺行；13 项候选与处置表 12 行/决策表 8 项口径需统一；`deferred_design_review` §2.3 剩余项表述需区分 PF-07 认证深化与已实施 PF-08 分片 wake；§4 需补 PF-03/PF-11 核对记录链接；默认值依据不应只写 `defaultization_contract_test.go`（writer/log_sample 断言分散在其他测试）。

## 2. 已进行的文档修订

- 更新 [`callback_lifecycle_review_2026-12-31.md`](callback_lifecycle_review_2026-12-31.md)：修正混用 Setter/公开字段语义、读路径/API 变更口径、残留有效上限与 `reportError` 与 `stop_notify_mode` 重叠风险。
- 更新 [`external_validation_review_2026-12-31.md`](external_validation_review_2026-12-31.md)：撤回“已修复/通过”误导，改为仅 §4.2/4.4 已拆分、§4.3/4.5 与 SERVER_PID/rc 未修复，并补充校验命令/固定 duration 等缺口。
- 更新 [`defaultization_review_2026-12-31.md`](defaultization_review_2026-12-31.md)：修正 benchstat 证据口径、测试名、范围/条件/指标边界与默认断言说明。
- 更新 [`../deferred_design_review_2026-12-31.md`](../deferred_design_review_2026-12-31.md) 与 [`../remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)：补 PF-02/PF-07 口径与 PF-03/PF-11 核对记录/本记录链接，修正 §2.3/§2.5/§2.6 表述。
- 其余评审文档（lock_domain/writer_pool/zero_copy/callback）的引用行号与设计补充见本记录 §1，已在相关文档顶部/末尾标注核对修订指引；未逐条改写原文历史基线。

## 4. 二次复核结果（2027-01-01）

再次启动 6 个并行只读子代理复核本轮修订后的文档与代码/模板：

- **已关闭/已修正**：PF-03/PF-11 提案已补 `NoAuth`/空 AuthData 例外、同步预认证发送差异矩阵、`Accepted/Queued` 状态与 `FullPolicy/WaitTimeout` 映射、队列等待超时 vs 网络写超时区分、gorilla 内部串行化下的 owner 绕过断言、`Stop()` 无 token 入参的活动关闭查询机制、批量写 P0 实现层取舍与引用行号；PF-01 写入口范围/锁锚点、PF-04 默认条件、PF-05 `TokenInUse` 路由等已修正；PF-07/08 与 PF-09/10 正文已同步阻塞写不可抢占、驱逐不变量、auth 残留、超时队列、默认复制/共享边界、FramePool 契约与 view 生命周期；PF-12 混用快照语义/读路径/残留有效上限/路由表 RWMutex 事实已修正；PRF-2 benchstat/候选范围/指标边界/默认断言/测试名已修正；PRF-6c 评审虚假 PASS 表述已撤回，模板 `metricsadmin` 开关描述已修正；deferred/remaining/README/实施评审/修复计划已补 PF-02/PF-07 与 PRF-6c M4 状态口径；文档相对链接复核有效；`lockgraph -check` 实测通过（100/56/157）。
- **后续实施已完成（2027-01-01，本地验证声明、原始日志未归档）**：
  - PRF-6c：模板 §4.1–§4.5 已按主机拆分 server/driver/Nginx 命令、补 perconn/pool4 两套对照、统一 `-server-duration 0` + 显式停止/rc、补证书轮换/失败保旧/过期窗口/Nginx 核验、sysctl/队列/证书/Nginx 指纹、跨主机 ARCHIVE_DIR/回传、`manifest.sha256`、git status/diff/二进制 hash，TLS driver 移除 server 私钥（Agent1 报告 bash -n/链接检查通过）；`check_loadtest.py --role server` 已实现 server-only 校验并在模板/SLO/外部评审文档同步（`.github/scripts/test_check_loadtest.py` 12 用例、`py_compile`、`run_perf_gate.py --self-test` 本地通过）。
  - PF-12：`binary_handler.go` 注释已修正（`SetOnBinaryMessage(nil)` 同时清快照与公开字段、混用快照优先）；`binary_handler_test.go` 新增 `TestSetOnBinaryMessageSnapshotShadowsPublicField` 与 `TestSetOnBinaryMessagePublicFieldConcurrentWrite`；`go test . -run TestSetOnBinaryMessage -count=1` 与 `-race` 本地通过。
  - PF-02：新增 [`pf02_heartbeat_lock_split_review_2027-01-01.md`](pf02_heartbeat_lock_split_review_2027-01-01.md) 独立设计评审（含 token 耗尽/compat 例外、A/B/C 选项、不变量/验证/回滚），deferred/remaining/README 已补链接；后续工作树已实施 compat add/remove 不可变快照与 token 耗尽重建 journal/锁外 build/写锁 swap（新增 `heartbeat_index_lock_split_test.go`），后续默认归一化为 `index`，完整 Option C 已实施（独立 `heartbeatCompatMu` + compat 不可变 COW 快照 + `heartbeatPublished` 成对发布，新增 `heartbeat_index_split_publication_test.go`），P4 旧路径删除按提案判据未执行。
  - PF-05/PF-08/PF-11/PF-12（2026-12-31/2027-01-01 早期工作树时点追加，历史；后续默认化/完整实施见顶部备注）：PF-05 `internal/registry/registry.go` 实施固定锁序 `mu -> tokensMu -> resMu` 多锁域拆分（`registry_multilock_test.go`，默认分片仍 0）；PF-08 `writer_pool.go` 仅增 Option A 只读公平性统计（`writer_pool_fairness_test.go`，无驱逐/优先级；后续池启用时已实现快慢队列/优先级/老化/驱逐，`writer_pool_enabled` 默认仍 false）；PF-11 `connect/clientServer.go` `clientIdx` O(1) 快路径+外部修改回退线性扫描（公开 `Clients` 不变，`connect/clients_index_fastpath_test.go`）；PF-12 新增 opt-in `on_connect_combined_quota`（默认 false，启用后 active+residual 合并为单一配额，根包/internal/config 测试）；lockgraph 随 Registry 多锁域拆分刷新为 100/56/157。PF-09/10 当时无生产代码改动；后续已新增 protocol view/池化 API、FramePool 加固与 logsample 16 分片锁（默认自动接入仍未启用）。
  - PF-03/PF-11：提案新增 §4 P0 门禁与切换治理（阈值模板/开关配置名/灰度回滚触发/旧路径删除判据/责任角色/待决策 D1–D6），review 新增二次复核状态表；核对时点架构实现尚未开始（仅设计治理补齐）。（2027-01-01 后续状态：提案相关 opt-in 实现已在工作树落地并在 review §4.1 同步；D1–D6 已按用户指示关闭为“无需继续实施”，见提案 §4.4 关闭记录；P0 仓库内基线与环境固定及状态机/差分/故障注入/线格式测试矩阵已落地（`p0_reproducible_baseline_2027-01-01.md`、`p0_state_machine_validation_matrix_2027-01-01.md`），并新增 `connect/p0_*_test.go` 专项测试（直接状态/非法边、有界确定性事件穷举、有限状态空间闭包、紧凑帧/TLS 全字节偏移短写、payload 边界尺寸/超时/半关闭、特殊自定义 conn、受检 conn 写入并发、原始帧捕获/TCP/TLS 分片与保序丢包模拟）及 `.github/scripts/p0_matrix_check.py` 一致性校验、`.github/scripts/p0_network_fault_harness.py` 外部网络故障命令计划（未执行），阈值评审包草案见 `p0_threshold_review_packet_2027-01-01.md`；§4.1 阈值四角色评审确认、矩阵 §6 剩余缺口、真实基线实测、P4 删除判据、默认切换/外部签核仍未完成。）
  - 历史口径：历史批次 lockgraph 基线已按实际区分 80/42/143、L6 后 97/53/157、当前工作树 100/56/157；默认化统一 12 项候选 + RequireTLS 范围外；PF-02 rebuild 例外与 PF-12 混用语义已同步。
- **仍未关闭项**：
  - PRF-6c 模板生产长期 shadow/灰度执行清单已于 2027-01-01 补至模板 §4.6（外部项仍保持 NOT EXECUTED）；独立 driver/真实网络/目标硬件/TLS/Nginx/生产 shadow/灰度/独立评审签字均未执行，不得宣称 PASS/对外 SLA。
  - 架构实现项已在本轮后续工作树补齐：PF-01/03/04/05/07/08/09/10/11/12 本轮子项与默认化、PF-02 完整 Option C（`heartbeatCompatMu`/COW 快照/`heartbeatPublished` 成对发布）、connect `AuthGateMode`/`WriteBatchMode`/`CloseOwnerIndexMode=owner_token`/`ReconnectSupervisorMode=supervisor` 与 RCU 冲突修复、根包 `write_engine.go` P2、Round6 A1–A7、PRF-6c 模板 §4.6 生产/预发长期 shadow 与灰度清单；**仍保留**：FramePool 默认自动接入/默认 DecodeFrame view、P4 旧路径删除（按提案判据未执行）、connect 默认 legacy/同步、`writer_pool_enabled`/异步广播/日志采样/回调控制/Stop 异步/SendQueue/默认 Prometheus 扩展导出关闭/opt-in、外部 driver/真实网络/TLS/Nginx/目标硬件/生产 shadow/灰度/正式独立评审签字 NOT EXECUTED。
  - 默认化评审/部分历史文档中个别旧措辞或行号（如 p6_profiling 历史“缺 CI benchstat”等历史时点表述）保留历史语境，不应作为当前缺口引用。

## 3. 关联

- [`pf03_pf11_refactor_proposal_review_2027-01-01.md`](pf03_pf11_refactor_proposal_review_2027-01-01.md)
- [`../deferred_design_review_2026-12-31.md`](../deferred_design_review_2026-12-31.md)
- [`../remaining_items_disposition_2026-12-31.md`](../remaining_items_disposition_2026-12-31.md)
- [`../performance_architecture_fix_plan_2026-12-30.md`](../performance_architecture_fix_plan_2026-12-30.md)
- [`../performance_implementation_review_2026-12-31.md`](../performance_implementation_review_2026-12-31.md)
