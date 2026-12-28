# 性能配置 50k 连接上限评估（2026-12-27）

> 本文件对应 P1-3 / `next_optimization_plan_2026-12-24.md` §8.2 遗留的「性能配置 50k 上限评估」专项：使用 `scripts/loadtest` 独立进程 server-only / driver-only 模式，对 `example/config.performance.json`（`max_connections=50000`、ws、异步空间广播）执行 100 → 50,000 累计连接爬坡实测并归档证据。结论适用于本次实验环境与短时 hold（8s/档），不等同于生产目标硬件/真实网络/长期长稳 SLA 签核。

## 1. 环境与配置

- 日期：2026-12-27
- 机器：Linux 6.6.165-1-MANJARO x86_64，Intel N100（4 核），15GiB 内存，无 swap，本机 loopback
- Go：`go1.27.5-X:nodwarf5 linux/amd64`
- 配置模板：`example/config.performance.json` 原样加载（`max_connections=50000`、`heartbeat_scan_mode=index`、`heartbeat_scan_shards=64`、`server_clients_shards=16`、`space_broadcast_async_enabled=true`、`space_broadcast_workers=8`、`shared_payload_single_charge=true`、`stop_notify_mode=async`）
- 进程与限额：`ulimit -n=524288`；`/proc/sys/fs/file-max` 足够；`net.ipv4.ip_local_port_range=32768 60999`（单源 IP 仅 28,232 个临时端口）；`net.ipv4.tcp_tw_reuse=2`
- 负载模型：与 2026-12-27 独立进程 10k/20k 复测一致——`connect` 客户端认证后全部加入 `ramp-room`，每客户端每 2s 发送 64B JSON echo（服务端原样单播回显），服务端每 1s 向空间广播一条小 JSON（异步 `SendAllSpaceAsync`）；每档 hold 8s，档位间重复启动全部在线客户端 echo loop，hold 结束后最多等待 5s 在途回显再统计。

### 1.1 50k 同机 loopback 驱动侧的约束与工具补充

- 本机单源 IP 的临时端口仅约 2.82 万个，同机 driver 无法在单源 IP 上建立 50,000 条并发连接（首次尝试在 28,222 连接处因端口耗尽出现 1,778 个拨号错误而中止，服务端此时无异常）。这是**单机 loopback 驱动的端口限制，不是服务端连接上限**。
- 为完成 50k 专项，`scripts/loadtest` 增加两个可选参数（默认行为不变，已补 `loadtest_test.go` 用例与 `scripts/loadtest/README.md` 说明）：
  - `-source-ips`：client/all 拨号本地源 IP 列表（逗号分隔，按连接 ID 轮询绑定 `net.Dialer.LocalAddr`）；本次使用 3 个源 IP（`127.0.0.4,127.0.0.5,127.0.0.6`，每源约 1.67 万端口 `< 2.82 万`）。
  - `-max-goroutines`：ramp goroutine 峰值停止阈值（默认 150000 保持不变）；client-only 50k 档因 driver 自身约 4 goroutine/连接（3 库协程 + 1 harness echoLoop）会达到 20 万，本次 driver 侧显式设为 `300000`；server-only 进程不参与该检查。
- 生产环境若把 driver 部署在独立主机，通常不受该 loopback 临时端口限制；若同机压测，需扩展 `net.ipv4.ip_local_port_range`（如 16384–65535 仍仅约 4.9 万，50k 需更多源 IP 或更大范围）或使用 `-source-ips`。

## 2. 运行命令

```bash
# 1) 构建
go build -o /tmp/loadtest ./scripts/loadtest

# 2) 独立 server 进程（落盘 server-only JSON，周期 1s SERVER_SNAPSHOT）
/tmp/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18080 -server-duration 240s \
  -stats-interval 1s -broadcast-interval 1s \
  -out /tmp/loadtest-50k-server.json

# 3) 独立 driver 进程（累计爬到 50,000）
/tmp/loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18080/ \
  -mode ramp -stages 100,300,1000,2000,5000,10000,20000,30000,40000,50000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -source-ips 127.0.0.4,127.0.0.5,127.0.0.6 \
  -max-goroutines 300000 \
  -out /tmp/loadtest-50k-driver.json
```

## 3. 实测结果

证据文件：

- server-only：`testdata/bench/independent-ramp-performance-50k-2026-12-27-linux-amd64-go1.27.5-server-only.{json,txt}`
- driver-only：`testdata/bench/independent-ramp-performance-50k-2026-12-27-linux-amd64-go1.27.5-driver-only.{json,txt}`

### 3.1 全档位结果（driver-only 延迟/完整率 + server-only hold 阶段快照）

driver 延迟口径：每档所有在线客户端在 hold 起点同步启动 echo/广播统计，受同机双 Go runtime 调度与同步突发放大，属**保守上界**；server 快照为 server-only 进程 hold 阶段 1s 采样峰值（`SERVER_SNAPSHOT`；CPU 为启动至快照的累计平均核数）。

| 档位 | 连接/认证 | 新增爬坡耗时 | echo 完整率 | driver echo p50/p95/p99 (ms) | 广播完整率 | driver 广播 p50/p95/p99 (ms) | server 阶段快照 RSS 峰值 | server goroutine 峰值 | server FD | server 累计平均 CPU（核） |
|---:|---|---:|---:|---|---:|---|---:|---:|---:|---:|
| 100 | 100/100 | 66ms | 100% | 4.5 / 5.6 / 5.8 | 100% | 2.4 / 5.4 / 6.2 | 0.030GiB | 217 | 108 | 0.020 |
| 300 | 300/300 | 102ms | 100% | 6.4 / 10.2 / 10.9 | 100% | 5.3 / 6.4 / 6.7 | 0.056GiB | 617 | 308 | 0.027 |
| 1,000 | 1000/1000 | 150ms | 100% | 28.2 / 40.2 / 41.5 | 100% | 9.2 / 18.8 / 20.2 | 0.137GiB | 2,017 | 1,008 | 0.049 |
| 2,000 | 2000/2000 | 173ms | 100% | 27.5 / 44.8 / 48.7 | 100% | 14.6 / 46.4 / 49.4 | 0.254GiB | 4,017 | 2,008 | 0.069 |
| 5,000 | 5000/5000 | 572ms | 100% | 54.9 / 75.6 / 80.2 | 100% | 32.0 / 68.7 / 74.3 | 0.605GiB | 10,017 | 5,008 | 0.120 |
| 10,000 | 10000/10000 | 1.07s | 100% | 97.1 / 131.8 / 159.5 | 100% | 63.2 / 106.8 / 143.0 | 1.236GiB | 20,017 | 10,008 | 0.196 |
| 20,000 | 20000/20000 | 3.14s | 100% | 318.3 / 416.0 / 455.9 | 100% | 136.2 / 230.1 / 249.8 | 2.308GiB | 40,023 | 20,008 | 0.348 |
| 30,000 | 30000/30000 | 4.19s | 100% | 493.9 / 623.2 / 646.5 | 100% | 230.6 / 394.9 / 439.9 | 2.928GiB | 60,022 | 30,008 | 0.519 |
| 40,000 | 40000/40000 | 7.80s | 100% | 653.8 / 1042.9 / 1503.7 | 100% | 322.8 / 631.1 / 651.4 | 3.824GiB | 80,022 | 40,008 | 0.702 |
| **50,000** | **50000/50000** | **31.73s** | **100%** | **1280.0 / 2009.5 / 2196.8** | **100%** | **529.7 / 858.3 / 907.7** | **4.933GiB** | **100,025** | **50,008** | **0.872** |

### 3.2 50k 档 driver-only 资源（driver 进程自身）

| 指标 | 实测值 |
|---|---:|
| 连接/认证成功 | 50000/50000（100%） |
| 认证/拨号/回调/echo/广播错误 | 0 / 0 / 0 / 0 / 0 |
| echo / 广播完整率 | 100%（186,425/186,425）/ 100%（450,000/450,000，9 轮广播） |
| driver goroutine 峰值 / hold 后 | 200,006 / 150,006 |
| driver RSS 峰值 | 2,210,660KB（约 2.11GiB） |
| driver FD 峰值 / 收尾 | 50,007 / 7 |
| driver hold 阶段平均 CPU | 1.082 核 |
| 50k 档新增爬坡（40k→50k） | 31,729ms（auth 完成 31,739ms） |
| 全部关闭耗时 / 错误 | 2,256ms / 0；收尾 goroutine=5、FD=7 |

### 3.3 50k 档 server-only 资源与统计（服务端进程）

| 指标 | 实测值 |
|---|---:|
| 服务端 `Clients`（50k hold 快照） | 50,000（`HeartbeatIndexTracked=50000`） |
| server goroutine 峰值（整轮 summary） | 100,027（50k hold 快照 100,025） |
| server RSS 峰值（整轮 summary） | 5,518,448KB（约 5.26GiB）；50k hold 阶段快照 4.933GiB |
| server HeapAlloc 峰值（整轮 summary） | 7,387,553KB（约 7.05GiB） |
| server FD 峰值 | 50,008（收尾回落 7） |
| server CPU（整轮累计平均 / 50k hold 快照累计平均） | 0.559 核 / 0.872 核 |
| server `GlobalQueuedBytes` 50k 阶段峰值 | 33,471B |
| server `SpaceBroadcastQueueFull` / `SpaceBroadcastFailed` | 0 / 0 |
| `BudgetAnomalies` / `ForceSettledEntries` | 0 / 0 |
| `HeartbeatShadowMismatches` / `SpaceManagerShadowMismatches` | 0 / 0 |
| 认证错误 / 服务端 echo 错误 / 回调错误 / 广播错误 | 0 / 0 / 0 / 0 |
| 关闭后 `Clients` / `Spaces` / 残留 goroutine / FD | 0 / 0 / 5 / 7（`Server.Stop` 无错误） |
| `StopNotifyDropped`（50k 同时断开收尾） | 21,251（阶段内为 0；`stop_notify_mode=async` 非终态通知队列在同时断开时溢出丢弃，终态回调未丢） |

补充说明：

- server 端 CPU 快照为启动至采样时刻的累计平均核数；由相邻快照差分派生的 50k hold 阶段瞬时平均约 **1.57 核**，关闭 50k 同时断开的短时峰值约 **3.05 核**（4 核机器，派生值仅作容量参考，采样间隔 1s 可能低估瞬态）。
- 40k→50k 新增爬坡耗时从 7.8s 增至 31.7s（约 315 连接/s），期间服务端派生瞬时 CPU 平均约 1.17 核、未见 CPU 饱和，认证超时/错误为 0；表现为高堆占用（50k 时 HeapAlloc 约 6–7GiB）下 GC 与同机双进程（driver 另占约 1 核/2.11GiB）调度叠加导致的爬坡变慢。生产爬坡应继续按建议限速/分批，并对 `auth_timeout_seconds` 留出余量。
- 与 2026-12-27 20k 独立进程结果对比：server RSS 峰值从 20k 的 1,941,208KB（1.85GiB）到 50k 的 5,518,448KB（5.26GiB），增量约 **119KB/连接**；driver RSS 峰值从 866,144KB 到 2,210,660KB，增量约 **45KB/连接**；server goroutine/FD 保持 **2 goroutine + 1 FD/连接**（50k 快照 100,025 约等于 2×50,000+25 收尾/基线），driver 为 **4 goroutine + 1 FD/连接**（含 harness echoLoop）。整体与 `independent_process_observation_2026-12-27.md` §3 公式一致（同机拆分下双 runtime 开销仍存在）。
- 同机 loopback 延迟受同步 echo 突发与双 runtime 调度放大：50k 档 echo p99 约 2.20s、广播 p99 约 0.91s，但完整率均 100%、0 错误；该延迟为同机保守上界，SLA 级延迟仍需独立 driver 主机或真实网络复核。

## 4. 结论与建议

1. **50k 上限验证通过（短时 hold、本机 4 核/15GiB、ws 性能配置）**：`max_connections=50000` 可被完整打满至 50,000 连接，全部档位连接/认证 100%、echo/广播完整率 100%、0 错误，广播队列满/失败、预算异常、shadow 不一致均为 0，关闭后 `Clients=0`/`Spaces=0`、无 goroutine/FD 残留。配置的 50,000 硬上限在功能与资源路径上可用。
2. **容量余量偏紧，生产需按目标硬件重新签核**：
   - 内存：server-only RSS 峰值约 **5.26GiB**（50k hold 阶段 4.93GiB，HeapAlloc 峰值约 7.05GiB）；建议单实例 cgroup/内存上限至少 **8GiB**（按公式加 GC/抖动余量建议 **10–12GiB** 更稳妥），并为 driver 独立进程预留约 2.1GiB（同机压测时合计约 7.4GiB，本次 15GiB 机器可用约 10GiB，已接近紧张区间）。
   - FD：server 峰值 50,008；维持建议 `ulimit -n` ≥ **131072–200000**（systemd `LimitNOFILE` 同步），并检查 `fs.file-max`。
   - CPU：server-only 50k hold 派生瞬时约 1.57 核、关闭峰值约 3.05 核；4 核 N100 在广播/echo 突发下余量有限，生产建议 ≥4 核并优先 8 核以上，结合广播频率与空间规模分档。
   - 爬坡：40k→50k 爬坡变慢（31.7s/10k，0 错误），生产应使用限速/分批建连与连接准入（网关/批量策略），避免把所有超时压力压在单实例上；同时监控 `SpaceBroadcastQueueFull`、`SpaceBroadcastFailed`、`BudgetAnomalies`、`HeartbeatShadowMismatches`、`StopNotifyDropped` 等指标。
3. **容量建议分档**：
   - 配置上限：`max_connections=50000` 已验证可用，可作为单实例硬上限。
   - 生产初始容量（4 核/8–16GiB、轻互动 + 1 次/秒小空间广播）：若对延迟/长稳有要求，仍建议先按 **20,000–30,000 连接/实例** 评估并保留余量；要达到 50,000/实例，需目标机型 ≥8GiB（建议 10–12GiB）、≥4–8 核、限速爬坡、独立 driver/生产网络延迟复测与长稳 shadow 观测后再签核。
4. **待补验证**：本轮为同机 loopback、8s/档短时 hold，不含真实网络 RTT/TLS 握手（性能配置为 ws）、生产流量模型与长期长稳；50k 的安全（TLS）配置上限不在本专项范围（安全模板硬上限 10,000，已单独验证）。50k 长时间 shadow/生产网络复测、延迟 SLA 复核与 `StopNotifyDropped` 调参（如需零丢弃可增大 `stop_notify_error_queue_size` 或降低关闭并发）仍属发布/运维验证项。
