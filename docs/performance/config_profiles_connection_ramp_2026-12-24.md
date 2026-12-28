# 安全/性能配置模板连接数爬坡压测方案与记录（2026-12-24）

> 本文件先记录连接数爬坡压测方案，再记录使用两份配置模板得到的本地结果。结果用于容量摸高与瓶颈定位，不替代生产目标硬件/真实网络/长稳观测与正式 release signoff。

- 日期：2026-12-24
- 环境：Linux amd64，Intel N100（4 核），15GiB 内存，Go 1.27.5，`ulimit -n=524288`，本机 loopback
- 原始输出：
  - [`testdata/bench/config-ramp-security-2026-12-24-linux-amd64-go1.27.5.txt`](../../testdata/bench/config-ramp-security-2026-12-24-linux-amd64-go1.27.5.txt)
  - [`testdata/bench/config-ramp-performance-2026-12-24-linux-amd64-go1.27.5.txt`](../../testdata/bench/config-ramp-performance-2026-12-24-linux-amd64-go1.27.5.txt)

## 1. 爬坡压测方案

### 1.1 目标与范围

- 验证 `example/config.security.json`（TLS/严格安全基线）与 `example/config.performance.json`（性能优化基线）在连接数逐步增加时的连接/认证稳定性、内存/goroutine/FD 增长、轻量业务延迟、空间广播扇出完整性与关闭收敛。
- 采用“累计爬坡 + 每档保持”方式定位能力边界；任一档触发停止条件即终止不再加档。

### 1.2 负载模型

- 档位：`100 → 300 → 1000 → 2000 → 5000` 累计连接，每档保持 8s；若通过则追加 `10000`（安全/性能）与 `20000`（性能）。
- 客户端：`connect` 库连接并在 `OnAuth` 中校验 `demo-token`、`SetAuth(true)`、加入同一 `ramp-room` 空间；每客户端按服务端心跳间隔一半发送心跳；日志使用 discard handler。
- 业务轻载（模拟在线长连接 + 少量交互，而非纯广播压测）：
  - 每客户端每 2s 发送一条 64B JSON 二进制消息（类型 100），客户端相位均匀错开；服务端原样回显给该客户端（单播）；
  - 服务端每秒向空间内所有成员广播一条小 JSON 消息（类型 101）：安全配置使用同步 `SendAllSpace`（O(n) 扇出），性能配置使用异步 `SendAllSpaceAsync`（8 worker/4096 队列/共享帧单次计费）；
- 爬坡并发：默认 64 个并发拨号 worker；安全配置 10000 档因 TLS 握手并发与 `auth_timeout_seconds=10` 冲突，另以 16 worker 复测（见 §3.3）。

### 1.3 观测指标与停止条件

- 每档：连接/认证成功与错误、爬坡与认证耗时、echo 发送/接收/错误与完整率、echo 延迟 p50/p95/p99、广播尝试/提交/接收/完整率、goroutine（当前/峰值）、HeapAlloc（当前/峰值）、进程 RSS（当前/峰值）、FD 数、CPU 核数（hold 阶段平均）、GC 次数增量。
- ServerStats：`Clients/Spaces/GlobalQueuedBytes/BudgetAnomalies/ForceSettledEntries/SpaceBroadcastQueueFull/SpaceBroadcastCompleted/SpaceBroadcastFailed/HeartbeatScans/HeartbeatIndexTracked/HeartbeatShadowChecks/HeartbeatShadowMismatches/StopNotifyDropped/SpaceManagerShadowMismatches`。
- 停止/降级条件：
  - 连接/认证失败 > 本档新增连接数的 1%，或认证等待超时（20s）；
  - echo 或广播完整率 < 95%，或 echo 错误率 > 5%；
  - RSS > 12GiB 或 goroutine > 150,000；
  - 触发后记录 `STAGE_REASON` 并停止后续档位。
- 收尾：记录全部客户端关闭耗时、`Server.Stop` 耗时/错误、关闭后 goroutine/FD/Server Clients/Spaces。

### 1.4 方法边界与偏差控制

- 本次驱动端与服务端在同一进程（同一 Go runtime），因此 **RSS/Heap/goroutine/CPU 为两端合计值**，是服务端单机资源的保守上界；不是服务端独立进程值。
- 安全配置模板未内置证书，测试运行期仅注入临时自签名证书路径，其余字段按 `example/config.security.json` 原值生效；性能配置直接加载原文件。
- 使用本机 loopback，无真实网络 RTT/带宽与 TLS 硬件卸载差异；每档保持 8s 用于摸高，不等同于长期 shadow/长稳。
- 驱动端保留已关闭客户端对象切片，故 `FINAL` 的 Heap/RSS 不代表服务端残留；泄漏判断以 goroutine/FD/`server_clients` 回落、ServerStats 异常计数与阶段间增长趋势为准。

## 2. 测试结果

### 2.1 性能配置（`example/config.performance.json`，ws，19 秒内完成全部档位，耗时 45s）

| 档位 | 连接/认证 | 爬坡耗时 | echo 完整率 | echo p50 / p95 / p99 | 广播完整率 | goroutine 峰值 | Heap 峰值 | RSS 峰值 | FD | CPU 核 | 结果 |
|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---|
| 100 | 100/100 | 65ms | 100% | 0.71 / 0.89 / 1.32 ms | 100% (900/900) | 615 | 15MB | 36MB | 208 | 0.05 | pass |
| 300 | 300/300 | 89ms | 100% | 0.57 / 0.79 / 0.85 ms | 100% (2700/2700) | 1,815 | 44MB | 70MB | 608 | 0.12 | pass |
| 1,000 | 1000/1000 | 141ms | 100% | 0.38 / 0.52 / 1.46 ms | 100% (9000/9000) | 6,016 | 143MB | 183MB | 2,008 | 0.27 | pass |
| 2,000 | 2000/2000 | 186ms | 100% | 0.29 / 0.46 / 10.05 ms | 100% (18000/18000) | 12,016 | 286MB | 350MB | 4,008 | 0.40 | pass |
| 5,000 | 5000/5000 | 471ms | 100% | 0.31 / 8.81 / 41.98 ms | 100% (45000/45000) | 30,018 | 719MB | 803MB | 10,008 | 0.83 | pass |
| 10,000 | 10000/10000 | 2.02s | 100% | 0.29 / 38.77 / 75.97 ms | 100% (90000/90000) | 60,017 | 1.44GB | 1.21GB | 20,008 | 1.10 | pass |
| 20,000 | 20000/20000 | 10.39s | 100% | 0.34 / 130.26 / 264.93 ms | 100% (160000/160000) | 120,022 | 2.88GB | 2.11GB | 40,008 | 1.61 | pass |

- 全部档位连接/认证失败 0、echo/广播错误 0、`SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`SpaceManagerShadowMismatches=0`。
- 性能特性生效：`SpaceBroadcastCompleted` 与每秒广播提交一致；`HeartbeatIndexTracked` 等于当前连接数（100/300/1000/2000/5000/10000/20000），`HeartbeatShadowMismatches=0`；`StopNotifyDropped=0`。
- 收尾：20k 档 `FINAL` 关闭客户端 944ms、`Server.Stop` 1360ms、无错误；goroutine 从峰值 120,022 回落至 3、FD 回落至 7、`server_clients=0`、`server_spaces=0`。

### 2.2 安全配置（`example/config.security.json`，wss/TLS，主档位 100–5000 耗时 49s）

| 档位 | 连接/认证 | 爬坡耗时 | echo 完整率 | echo p50 / p95 / p99 | 广播完整率 | goroutine 峰值 | Heap 峰值 | RSS 峰值 | FD | CPU 核 | 结果 |
|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---|
| 100 | 100/100 | 118ms | 100% | 0.73 / 0.89 / 1.48 ms | 100% (900/900) | 609 | 10MB | 31MB | 208 | 0.05 | pass |
| 300 | 300/300 | 261ms | 100% | 0.58 / 0.82 / 0.88 ms | 100% (2700/2700) | 1,809 | 28MB | 59MB | 608 | 0.12 | pass |
| 1,000 | 1000/1000 | 708ms | 100% | 0.39 / 0.54 / 3.17 ms | 100% (9000/9000) | 6,008 | 91MB | 153MB | 2,008 | 0.28 | pass |
| 2,000 | 2000/2000 | 1.01s | 100% | 0.29 / 0.46 / 16.71 ms | 100% (18000/18000) | 12,009 | 182MB | 284MB | 4,008 | 0.43 | pass |
| 5,000 | 5000/5000 | 2.96s | 100% | 0.31 / 8.51 / 45.47 ms | 100% (45000/45000) | 30,010 | 454MB | 694MB | 10,008 | 0.85 | pass |
| 10,000（16 workers） | 10000/10000 | 10.69s | 100% | 0.30 / 49.56 / 89.51 ms | 100% (90000/90000) | 60,010 | 909MB | 1.27GB | 20,008 | 1.22 | pass |

- 通过档位连接/认证失败 0、echo/广播错误 0、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`SpaceManagerShadowMismatches=0`、`StopNotifyDropped=0`。
- 安全特性生效：TLS 握手使认证耗时高于 ws（10k 权限档 10.7s）；`HeartbeatScans` 按 legacy 模式累计（10k 档 20 次），`StopNotifyWorkers=4`；同步广播 O(n) 扇出在 10k 档 p99 约 89ms。
- 收尾（10k 档）：关闭客户端 359ms、`Server.Stop` 523ms、无错误；goroutine 从峰值 60,010 回落至 3、FD 回落至 7、`server_clients=0`、`server_spaces=0`。

### 2.3 10,000 档安全配置首次失败与定位

- 以默认 64 爬坡 worker 首跑 10,000 档：`connected=10000`、`auth_ok=9981`、`callback_errors=19`，等待认证 20s 后判定失败并停止（`status=aborted reason=connect_or_auth`）；`connect_errors=0`、`auth_errors=0`。
- 将爬坡并发降为 16 后复测通过（10,000/10,000 认证成功、0 错误）。
- 定位：安全配置 `auth_timeout_seconds=10`，4 核机器上 64 并发 TLS 握手/建连突发使部分连接在服务端完成认证前超时；这属于**爬坡速率与认证超时配置**问题，不是 10k 连接数硬上限。生产 TLS 大连接爬坡应限速（如分批/低并发）或按 SLA 调大 `auth_timeout_seconds`。

## 3. 容量推算与结论

### 3.1 实测结论（本机 4 核 N100 / 15GiB，轻互动 + 1 次/秒全空间广播，同进程驱动+服务端合计）

- **性能配置**：最高验证到 **20,000 连接**，24s 内完成 20k 连接爬坡与 8s 保持，0 错误、echo/广播 100% 完整；合计 RSS 约 **2.11GB**、goroutine 峰值 **120k**、CPU 约 **1.61 核**、FD 40k。配置硬上限为 50,000，未实测。
- **安全配置**：最高验证到 **10,000 连接**（配置硬上限 `max_connections=10000`），0 错误、100% 完整；合计 RSS 约 **1.27GB**、goroutine 峰值 **60k**、CPU 约 **1.22 核**、FD 20k；TLS 握手爬坡需限速以避免 `auth_timeout_seconds=10` 误杀。
- **单连接增量资源（同进程合计，保守上界）**：
  - goroutine：约 **5–6 个/连接**（含驱动端 + 服务端；峰值约 6，稳定约 5）；
  - FD：**2 个/连接** + 进程基础约 8 个；
  - RSS：性能配置 10k→20k 增量约 **90KB/连接**；安全 TLS 5k→10k 增量约 **116KB/连接**（TLS 更高）；Heap 峰值约 90–145KB/连接（含驱动端对象与广播/回显缓冲）。
- **延迟**：1s 全空间广播在 5k/10k/20k 档使 p95/p99 明显上升（p50 仍约 0.3ms），主要来自 O(n) 成员快照/扇出入队与瞬时队列；当前配置下投递完整率仍 100%。

### 3.2 生产建议（估算）

- 4 核 / 8–16GiB 单实例、轻互动 + 小空间广播场景：
  - 性能配置：**初版容量建议按 10,000–20,000 连接/实例评估**，预留 CPU/内存余量；50,000 仅配置上限，需在目标机器与真实网络下专项验证。（2026-12-27 更新：独立进程 50k 上限专项实测 100→50,000 全部通过，资源与生产分档建议见 [`performance_config_50k_upper_bound_2026-12-27.md`](performance_config_50k_upper_bound_2026-12-27.md)）
  - 安全配置：**初版容量建议按 5,000–10,000 连接/实例评估**（硬上限 10,000），TLS 握手需限速分批；同时确认目标机 `ulimit -n`、内存与 TLS 会话/握手 CPU 余量。
- 若连接数继续上升，优先增加实例横向扩展；把驱动端与服务端分离到独立进程/主机复测后，再按服务端实测 RSS/CPU 重新校准（当前数据包含同进程驱动端，属保守上界）。
- 广播扇出显著（成员数大或广播频率高）时，延迟与 CPU 增长快于连接数增长，需结合空间规模做容量分档并监控 `HeartbeatScans`、`SpaceBroadcastQueueFull`、`DroppedMessages`、`BudgetAnomalies` 等指标。
