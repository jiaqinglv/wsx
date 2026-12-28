# 独立进程观测与容量估算（2026-12-27）

> 本文件对应 `docs/performance/next_optimization_plan_2026-12-24.md` P1-3：说明 `scripts/loadtest` 的 server-only / driver-only 拆分方法、每连接 goroutine 来源（基于当前代码核实）、容量估算公式、目标机建议与 10k/20k 复测命令。2026-12-24 同进程结果作为保守上界引用；**2026-12-27 已完成独立进程 10k/20k 复测并归档真实 server-only/driver-only 结果（见 §4.3）**，证据文件位于 `testdata/bench/independent-ramp-{performance,security}-2026-12-27-*`（性能 100→20,000、安全 100→10,000）；性能配置 50k 上限专项已于 2026-12-27 单独完成，见 `performance_config_50k_upper_bound_2026-12-27.md` 与 `testdata/bench/independent-ramp-performance-50k-2026-12-27-linux-amd64-go1.27.5-*`。

## 1. 独立进程观测方法

### 1.1 角色与进程模型

`scripts/loadtest` 支持 `-role all|server|client`（默认 `all` 保持原单进程行为）：

- `-role server`：只启动 `ws.Server`、注册 `ramp-room`、`OnAuth`/`OnBinaryMessage` 回调与周期空间广播；进程内通过 `/proc/self/{statm,stat,fd}` 与 `runtime.MemStats`/`runtime.NumGoroutine` 采样自身资源，并读取 `Server.Stats()`。每 `-stats-interval` 输出 `SERVER_SNAPSHOT`（stdout）并保存到 JSON `server.snapshots`；退出时输出 `SERVER_FINAL`、`# ServerStats selected:` 与 `server` JSON 汇总。`-listen` 可覆盖配置 `addr`，`-server-duration` 可定时退出（默认等到 `SIGINT`/`SIGTERM`）。
- `-role client`：只运行 `connect` 客户端驱动，不启动本地服务端。`-server-url` 指定 `ws://`/`wss://` 目标（为空时按配置 `addr` + TLS 推导）；驱动采样 echo 与广播延迟、driver 进程的 goroutine/Heap/RSS/FD/CPU、认证确认、完整率等，输出 `role=client` 的 JSON（顶层 `role`、`load`/`stages`/`final` 子对象均带 `role`；`server_stats` 省略）。
- 跨进程协议补充（仅 `server` 角色）：`OnAuth` 成功并 `JoinSpace` 后，服务端向该客户端发送类型 `102` 的认证确认小消息；`client` 以确认计数作为 `auth_ok`。广播 payload 为 `{"kind":"broadcast","seq":<n>,"ts":<unixnano>}`，客户端据此计算广播延迟与跨进程广播完整率（`seq` 区间 × 当前连接数）。`all` 角色保持原行为，不发送 102 消息。
- TLS security 档位：`server` 与 `client` 均支持 `-cert/-key` 运行期注入；`server` 用于监听证书，`client` 用于构建 `RootCAs`，不修改仓库配置。

### 1.2 一次拆分观测流程

```bash
# 1) 启动 server-only 进程（落盘 server-only JSON）
go run ./scripts/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18080 -server-duration 30s \
  -stats-interval 1s -broadcast-interval 1s \
  -out /tmp/loadtest-server-only.json

# 2) 启动 driver-only 进程（落盘 driver-only JSON）
go run ./scripts/loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18080/ \
  -mode ramp -stages 100,300,1000,2000,5000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -out /tmp/loadtest-driver-only.json
```

判读要点：

- **server-only**：看 `server.resources`（goroutine/Heap/RSS/FD/CPU 的 before/peak/after）、`server.server_stats`（`Clients/Spaces/GlobalQueuedBytes/HeartbeatScans/SpaceBroadcast*/BudgetAnomalies/...`）以及 `server.snapshots` 中与驱动运行阶段重叠的时间窗；`auth_ok/auth_errors/bcast_*` 为服务端累计值。
- **driver-only**：看 `load`/`stages` 的 echo/广播 p50/p95/p99 延迟、echo 完整率、广播完整率、driver 的 `resources`（RSS/FD/CPU/goroutine）；`client` 角色没有服务端 `ServerStats`，`bcast_attempts/bcast_submitted` 为 0，广播完整率由 `seq` 推导。
- **对照注意**：`server` 角色从启动即持续广播（包括尚无客户端的空闲期），`all` 角色只在 load 流量期/ramp 每档 hold 期广播；比较时请使用同一 `-broadcast-interval`，并按 `SERVER_SNAPSHOT` 时间窗或阶段前后差值对齐，不要直接拿服务端全生命周期的 `bcast_attempts` 当阶段值。driver 侧每档开始时重置广播 `seq` 窗口并忽略跨窗口紧邻序号，避免半条广播误判。
- **TS/资源归属**：`server` 进程 JSON 仅含 server-only 数据；`client` 进程 JSON 仅含 driver-only 数据；`all` 仍为同进程合计（服务端保守上界）。若两个进程同机运行，仍需注意 CPU 调度、页缓存与 loopback 相互影响。

### 1.3 2026-12-27 小规模拆分 smoke（实际观测）

环境：本机 Linux amd64（与 2026-12-24 记录同机：4 核 N100、15GiB、Go 1.27.5、loopback）。仅验证角色/协议与输出契约，不作为容量结论：

- 性能配置 `-role server -listen 127.0.0.1:18080 -stats-interval 500ms -broadcast-interval 500ms` + `-role client -mode load -clients 8 -duration 1s -rate 100`：
  - server：0 客户端时 goroutine 17、FD 8；8 客户端时 goroutine 33、FD 16（+16 goroutine / +8 FD，即 **+2 goroutine、+1 FD/连接**，server-only）；`auth_ok=8`、`server_clients=8`；停止后 goroutine 5、FD 7。
  - driver：8 客户端 `connected=8`、`auth_ok=8`、`completeness_pct=100`、echo/broadcast 延迟均有值；driver 进程 `goroutines_peak=38`、`fds` 回落至 7（每连接另有 1 个 harness echoLoop 协程，见 §2）；`-out` JSON 顶层 `"role":"client"` 且无 `server` 节。
- 性能配置 `-role server` + `-role client -mode ramp -stages 4,8 -hold 1s -send-interval 200ms -broadcast-interval 200ms -ramp-workers 4`：两档均 `status=pass`、echo/广播完整率 100%；driver 的 `STAGE_RES` 不含 `server_*` 字段，`server` JSON 含 `snapshots`。
- 安全配置（临时自签证书，`-cert/-key` 运行期注入）`-role server -listen 127.0.0.1:18443` + `-role client -server-url wss://127.0.0.1:18443/ -mode load -clients 8 -duration 1s -rate 100`：`auth_mode=wss`、`auth_ok=8`、完整率 100%、0 错误；server 0 客户端 goroutine 10 / FD 8，8 客户端 goroutine 26 / FD 16（同样 **+2 goroutine、+1 FD/连接**）；退出码均为 0。

> 上述 smoke 只说明拆分观测可用及服务端每连接新增 goroutine/FD 来源；RSS/CPU 绝对值受小样本与采样间隔影响，不用于容量外推。

## 2. 每连接 goroutine 来源清单（基于当前代码核实）

以下按进程/库分层列出，行号为 2026-12-27 当前工作区核实位置（后续重构可能小幅移动）：

### 2.1 服务端进程（`ws.Server` 侧）

| 来源 | 位置 | 数量/连接 | 生命周期 |
|---|---|---:|---|
| 连接读循环 `c.reciveData()` | `client.go:3392,3398`（`Client.Listen`）；实现 `client.go:3523` | 1 | 持久；连接关闭退出 |
| 连接写循环 `c.writeLoop()` | `client.go:1528`、`client.go:1912`（首次出队/共享帧入队时 `sendOnce` 惰性启动）；实现 `client.go:1984` | 1（有出站消息后） | 持久；关闭后 drain 队列退出 |
| `OnAuth` 回调协程 | `client.go:3645`（`invokeAuth`） | 瞬时 1/次认证 | 回调返回即退出；超时会成为残留协程 |
| `OnConnect` 回调协程 | `server.go:1377` | 0（仅设置 `OnConnect` 时瞬时 1/连接） | 回调返回退出；loadtest 未设置 |
| 写错误异步关闭 `triggerAsyncClose` | `client.go:1977` | 瞬时 | 错误/关闭路径，执行 `Close` 后退出 |
| Stop 关闭 worker | `server.go:2381`、`server.go:2461` | 瞬时（Stop 期间全局有界 worker） | Stop 完成退出 |
| 任务池释放租约 | `server.go:306`（`taskLease.startRelease`） | 瞬时 | 池释放后退出 |

全局（非按连接）后台协程：HTTP Serve（`server.go:1921`，1）、心跳循环（`server.go:1941`，`enable_heartbeat` 时 1）、TLS 证书热更新 watcher（`server.go:1932`，`tls_reload_interval_seconds>0` 且使用证书文件时 1；安全配置为 60s 故存在）、异步广播 worker（`space_async.go:743`，性能配置 `space_broadcast_workers=8`，懒启动）以及异步广播认证执行器/`stop_notify` worker 等按配置产生的全局协程。smoke 中 0 客户端基线：性能配置 17、安全配置 10 个 goroutine，与这些全局协程及 Go runtime 基线一致。

**结论**：稳定运行期服务端每连接 **2 个持久 goroutine（读循环 + 写循环）**，加上瞬时认证/关闭/批次协程；与 2026-12-24 同进程“5–6 goroutine/连接（服务端+驱动合计）”吻合（服务端 2 + connect 驱动 3，另 1 为认证/启动峰值或 harness 协程）。

### 2.2 客户端驱动进程（`connect.ClientConnect` 侧 + loadtest harness）

| 来源 | 位置 | 数量/连接 | 生命周期 |
|---|---|---:|---|
| `watchContext(ctx)` | `connect/client.go:700,752`（`Start`） | 1 | 持久；ctx 取消/连接关闭退出 |
| 客户端读循环 `reciveData()` | `connect/client.go:705`、实现 `:1970` | 1 | 持久；连接关闭退出 |
| 心跳循环 `runHeartbeat()` | `connect/client.go:711`、实现 `:1703` | 1 | 认证完成后进入心跳循环，直到关闭 |
| 异步发送 worker | `connect/client.go:732`（`SendQueue` 启用时） | 0–1 | 默认 `SendQueue` 未启用；loadtest 为 0 |
| 异步错误通知 worker | `connect/async_send.go:1210` | 瞬时/按需 | 有异步错误队列时启动，队列排空退出 |
| 异步日志 worker | `connect/client.go:273`（`enqueueAsyncLog` 内 `go c.runAsyncLogging()`） | 按需 | logger 为 discard 时通常不触发，队列空退出 |
| 拨号协程 | `connect/client.go:415,429`（`dialWebSocket`） | 瞬时 | 建连/超时清理期间存在 |
| 关闭收尾协程 | `connect/client.go:1481`（`scheduleAsyncFinish`） | 瞬时 | 异步关闭等待 worker 退出后结束 |
| 批量关闭 worker | `connect/clientServer.go:415` | 瞬时 | `CloseClients` 有界并发期间存在 |
| loadtest 每连接 echo 协程 | `scripts/loadtest/main.go` `echoLoop` | 1（load/ramp 运行期） | 仅压测工具 harness，非库成本；阶段/流量结束后退出 |
| loadtest 拨号 worker | `scripts/loadtest/main.go` `dialMany` | 临时 `-ramp-workers` | 仅爬坡/建连期间存在，完成后退出 |

**结论**：库本身每连接 **3 个持久 goroutine**（watchContext、reciveData、heartbeat，默认同步发送模式无异步 worker）；loadtest driver 另加 1 个 echoLoop/连接，因此 driver-only 观测应扣除 harness 的 echoLoop（约 1/连接）以及建连瞬时 dial worker 后，再评估库协程成本。server-only 侧则无 harness 每连接协程，直接得到服务端成本。

## 3. 容量估算公式

记 `N` 为目标连接数，`RSS`/`FD`/`G` 分别为进程 RSS、文件描述符与 goroutine 数；`RSS_base`、`FD_base`、`G_base` 为**独立进程在 0 客户端、加载配置后**的基线（必须在目标机用 `-role server -listen ...` + 无客户端快照实测，不要直接套用本机 smoke 值）。

### 3.1 资源公式

```text
G_server(N) ≈ G_base + N * (G_read + G_write + G_transient_burst)
            ≈ G_base + 2N + G_transient_burst        # 稳定期；loadtest 握手/认证突发可叠加瞬时协程
FD_server(N) ≈ FD_base + N                           # 每连接 1 个 socket（listener/证书/管道计入 base）
FD_driver(N) ≈ FD_base_driver + N                    # 拆进程后各进程各 1 FD/连接；同进程合计约 2N

RSS_server_peak(N) ≈ RSS_base
                   + N * C_conn
                   + Q_peak
                   + B_peak
                   + RSS_slack

Q_peak ≤ min(max_total_queued_bytes,
             N * max_queued_bytes,
             N * send_queue_size * avg_frame_bytes
             + pending_broadcast_bytes)
B_peak ≈
  同步广播（security）: N * (广播帧字节 + 每收件人队列/帧开销) * broadcast_burst
  异步共享帧（performance, shared_payload_single_charge）:
      (广播帧字节 + N * lease/队列元数据) * broadcast_burst
      + space_broadcast_queue_bytes 峰值占用（受队列深度/bytes 限制）
RSS_slack ≈ GC/堆双倍与碎片（默认 GOGC=100 时活跃堆约 ×2）+ 采样/分配抖动
```

误差与边界（必须随文档引用）：

- 2026-12-27 独立进程实测校准（见 §4.3）：`G_base` 性能约 17 goroutine / 安全约 10 goroutine（0 客户端快照），`G_server(N) ≈ G_base + 2N`（10k 性能 20,017、20k 性能 40,017、10k 安全 20,010）；`FD_server(N) ≈ FD_base(8) + N`（10k=10,008、20k=20,008）；server-only `C_conn` 按阶段 RSS 峰值差值约 **92–129KB/连接（性能 ws，受 GC/峰值采样波动）**、**约 81KB/连接（安全 TLS 10k 阶段）**；2026-12-24 同进程 90KB/连接（ws）与 116KB/连接（TLS）仍可作为驱动+服务端合计的保守上界。
- 采样间隔为 100ms，瞬态峰值可能被低估（公式加 `RSS_slack`）；Go 分配器/GC 抖动、消息大小分布、广播频率、共享帧是否单次计费、TLS 会话与握手突发都会影响结果。
- 建议把公式估算标注为 **±20%–30% 误差范围**（同机 loopback 小规模验证 ±10–15%，跨网络/长稳/TLS 大并发握手应更保守），并以独立进程 10k/20k 复测校准 `RSS_base/C_conn/Q_peak/B_peak`。若需要 SLA 级数字，应在目标硬件、真实网络、目标 `max_message_size`/广播频率下复测。

### 3.2 目标机 ulimit / 内存 / 内核建议

- **文件描述符**：`server` 与 `driver`（若同机或分机）分别需要 `FD_base + N + 其余进程占用`。建议 `ulimit -n`（soft/hard）至少为目标连接数的 **2.5–3 倍**：20k 目标 ≥ 65536，50k 目标 ≥ 131072–200000（2026-12-24 环境为 524288）。同步检查 `/proc/sys/fs/file-max`、`fs.file-nr`；systemd 服务设置 `LimitNOFILE`。
- **内存**：按 §3.1 计算 `RSS_peak` 后预留 **≥1.5 倍**进程内存上限与 OS/页缓存；2026-12-27 独立进程实测：性能 20k server-only RSS 峰值约 1.81GB/1.85GB（阶段快照/整轮峰值）、driver-only 约 846MB，安全 10k server-only 约 809MB/833MB、driver-only 约 526MB；同机拆分总 RSS（2.7GB/1.4GB）高于 2026-12-24 同进程合计（2.11GB/1.27GB），因两个 Go runtime/GC/调度开销。独立 server 进程按 `RSS_server_peak(N)` 配置 cgroup memory limit 并留 GC 余量。不要把 `max_total_queued_bytes`（性能 2GB / 安全 256MB）与 `max_queued_bytes` 的上限之和当作常态占用，必须按实际消息大小/积压峰值估算 `Q_peak`。
- **CPU**：同步广播为 O(N) 扇出/编码，CPU 随 `N * broadcast_rate` 增长；异步广播受 `space_broadcast_workers` 与队列影响。server-only 容量评估应以 `-role server` 的 `SERVER_FINAL.cpu_cores`/`SERVER_SNAPSHOT` CPU 为准（2026-12-24 同进程 20k 性能合计 1.61 核、10k 安全合计 1.22 核，仅作上界参考）。
- **内核/网络参数**（按需调整并验证）：
  - 监听队列与连接突发：`net.core.somaxconn`、`net.ipv4.tcp_max_syn_backlog`、`net.core.netdev_max_backlog`；TLS 大连接爬坡仍应降低 `-ramp-workers` 或按 P1-1 调大 `auth_timeout_seconds`（不改变默认 10s 安全边界）。
  - 驱动端临时端口：driver 与 server 同机时需同时容纳 N 个 loopback 客户端端口，检查 `net.ipv4.ip_local_port_range`（20k 需 ≥20k 可用端口；50k 单源 IP 需扩大范围或使用多源 IP；注意 16384–65535 仅 49152 个端口不足以单独承载 50k，2026-12-27 50k 专项在本机 `32768–60999` 下通过 `scripts/loadtest -source-ips` 使用 3 个源 IP 完成），必要时 `net.ipv4.tcp_tw_reuse=1`；不要使用已移除的 `tcp_tw_recycle`。
  - 内存/调度：`vm.swappiness` 调低或禁用 swap 避免尾延迟抖动；确保 CPU governor/隔离与 cgroup CPU 配额满足预期核数；调大 `fs.file-max` 与 `vm.max_map_count`（若使用大量映射/依赖）。
  - 观测：保留 `space_broadcast_queue_full`、`space_broadcast_failed`、`budget_anomalies`、`force_settled_entries`、`heartbeat_shadow_mismatches`、`space_shadow_mismatches`、`dropped_messages` 等停止/降级条件。

## 4. 10k / 20k 复测命令与证据引用

### 4.1 当前已有证据（同进程，2026-12-24）

- 性能配置（ws）最高验证 20,000 连接：同进程合计 RSS 峰值约 2.11GB、goroutine 峰值 120k（约 6/连接含 driver）、CPU 1.61 核、FD 40k；echo/广播 100% 完整、0 错误、`SpaceBroadcastQueueFull=0`。记录：`docs/performance/config_profiles_connection_ramp_2026-12-24.md`、原始输出 `testdata/bench/config-ramp-performance-2026-12-24-linux-amd64-go1.27.5.txt`。
- 安全配置（wss）最高验证 10,000 连接（16 ramp workers）：同进程合计 RSS 1.27GB、goroutine 60k、CPU 1.22 核、FD 20k；echo/广播 100% 完整、0 错误。记录：同文件 §2.2/§2.3、`testdata/bench/config-ramp-security-2026-12-24-linux-amd64-go1.27.5.txt`。
- 广播压测（16 客户端、10s、10k msg/s）同进程合计分配/GC 数据：`docs/performance/config_profiles_load_validation_2026-12-24.md`、`testdata/bench/config-load-*.txt`。
- 上述均为**同进程**结果，driver 与 server 混杂，仅作为容量保守上界；独立进程 server-only / driver-only 的 10k/20k 复测结果见 §4.3。

### 4.2 复测命令（2026-12-27 已执行并归档到 `testdata/bench/`）

```bash
# 构建一次
go build -o /tmp/loadtest ./scripts/loadtest

# 性能配置 server-only（目标机，先起服务端；server-duration 覆盖整个爬坡+hold）
/tmp/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 0.0.0.0:18080 -server-duration 180s \
  -stats-interval 1s -broadcast-interval 1s \
  -out /tmp/config-ramp-performance-server-only.json

# driver-only（与 server 同机或独立主机；-server-url 指向 server）
/tmp/loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://<server-host>:18080/ \
  -mode ramp -stages 100,300,1000,2000,5000,10000,20000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -out /tmp/config-ramp-performance-driver-only.json

# 安全配置：生成临时自签证书后运行（server/client 均注入 cert/key）
openssl req -x509 -newkey rsa:2048 -keyout /tmp/cert-key.pem -out /tmp/cert.pem \
  -days 1 -nodes -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

/tmp/loadtest -role server -profile security \
  -config example/config.security.json -cert /tmp/cert.pem -key /tmp/cert-key.pem \
  -listen 0.0.0.0:18443 -server-duration 120s \
  -stats-interval 1s -broadcast-interval 1s \
  -out /tmp/config-ramp-security-server-only.json

/tmp/loadtest -role client -profile security \
  -config example/config.security.json -cert /tmp/cert.pem -key /tmp/cert-key.pem \
  -server-url wss://<server-host>:18443/ \
  -mode ramp -stages 100,300,1000,2000,5000,10000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -out /tmp/config-ramp-security-driver-only.json
```

### 4.3 2026-12-27 独立进程复测结果（已执行）

环境：Linux amd64，Intel N100 4 核，15GiB，Go 1.27.5，loopback，`ulimit -n=524288`；server 与 driver 同机运行（本机另有系统服务占用少量 CPU/内存）。命令见 §4.2（性能 `stages=100,300,1000,2000,5000,10000,20000` 64 workers、安全 `stages=100,300,1000,2000,5000,10000` 16 workers，hold=8s、echo=2s、broadcast=1s，安全使用临时自签证书）。证据：

- 性能 server-only：`testdata/bench/independent-ramp-performance-2026-12-27-linux-amd64-go1.27.5-server-only.{json,txt}`
- 性能 driver-only：`testdata/bench/independent-ramp-performance-2026-12-27-linux-amd64-go1.27.5-driver-only.{json,txt}`
- 安全 server-only：`testdata/bench/independent-ramp-security-2026-12-27-linux-amd64-go1.27.5-server-only.{json,txt}`
- 安全 driver-only：`testdata/bench/independent-ramp-security-2026-12-27-linux-amd64-go1.27.5-driver-only.{json,txt}`

> 复测前修正了 ramp harness 的统计边界：每档重新启动全部在线客户端 echo loop，hold 结束即停止发送并在最多 5s 内等待在途回显全部返回再快照（此前仅固定 sleep 50ms 会把跨进程/高连接尾延迟误判为丢包，曾在 5k 性能/10k 安全档产生 88%–93% 假性完整率失败）。

#### 4.3.1 性能配置（ws，异步广播，服务端广播 1s/次）

| 指标 | 5k | 10k | 20k |
|---|---:|---:|---:|
| 连接/认证成功 | 5000/5000 | 10000/10000 | 20000/20000 |
| 认证/拨号/回调/echo/广播错误 | 0 | 0 | 0 |
| echo 完整率 / 广播完整率 | 100% / 100% | 100% / 100% | 100% / 100% |
| driver echo p50/p95/p99 (ms) | 50.5 / 77.5 / 81.9 | 96.8 / 165.6 / 176.9 | 202.7 / 273.8 / 310.9 |
| driver 广播 p50/p95/p99 (ms) | 27.9 / 58.8 / 73.9 | 66.1 / 112.2 / 116.3 | 127.3 / 188.3 / 194.7 |
| driver goroutine / RSS 峰值 / FD | 20,006 / 214MB / 5,007 | 40,006 / 435MB / 10,007 | 80,006 / 846MB / 20,007 |
| driver CPU（阶段平均核） | 0.149 | 0.281 | 0.539 |
| server goroutine / RSS 峰值 / FD（阶段快照） | 10,017 / 626MB / 5,008 | 20,017 / 1.24GB / 10,008 | 40,017 / 1.76GB / 20,008 |
| server RSS / goroutine 峰值（整轮 summary） | — | — | 1.85GB / 40,030（整轮含 20k 阶段） |
| server CPU（阶段快照最大平均核） | 0.112 | 0.184 | 0.340（整轮平均 0.302） |
| server `GlobalQueuedBytes` 阶段峰值 | 62B | 62B | 62B |
| server `SpaceBroadcastQueueFull/Failed`、Budget/Shadow 异常 | 0 | 0 | 0 |

#### 4.3.2 安全配置（wss，同步广播，16 ramp workers）

| 指标 | 5k | 10k |
|---|---:|---:|
| 连接/认证成功 | 5000/5000 | 10000/10000 |
| 认证/拨号/回调/echo/广播错误 | 0 | 0 |
| echo 完整率 / 广播完整率 | 100% / 100% | 100% / 100% |
| driver echo p50/p95/p99 (ms) | 61.6 / 76.5 / 81.0 | 100.9 / 152.7 / 165.0 |
| driver 广播 p50/p95/p99 (ms) | 44.9 / 74.8 / 77.8 | 87.4 / 157.6 / 167.7 |
| driver goroutine / RSS 峰值 / FD | 20,006 / 280MB / 5,007 | 40,006 / 526MB / 10,007 |
| driver CPU（阶段平均核） | 0.245 | 0.444 |
| server goroutine / RSS 峰值 / FD（阶段快照） | 10,010 / 405MB / 5,008 | 20,010 / 809MB / 10,008 |
| server RSS / goroutine 峰值（整轮 summary） | — | 833MB / 20,019（整轮含 10k 阶段） |
| server CPU（阶段快照最大平均核） | 0.377 | 0.584（整轮平均 0.456） |
| server `GlobalQueuedBytes` 阶段峰值 | 105MB | 103MB（sync 广播逻辑预算内） |
| server `SpaceBroadcastQueueFull/Failed`、Budget/Shadow 异常 | 0 | 0 |

#### 4.3.3 结论与边界

- **资源拆分结论**：server-only 每连接新增约 **2 goroutine + 1 FD**（性能/安全一致），与 §2 源码核对吻合；server-only RSS 约 **92–129KB/连接（ws，GC/峰值波动）**、**约 81KB/连接（TLS 10k 阶段）**；driver-only 每连接约 4 goroutine（3 库协程 + 1 harness echoLoop）+ 1 FD。
- **CPU 结论**：server-only 20k 性能整轮平均约 0.30 核、10k 安全约 0.46 核（含空闲期，阶段最大值 0.34/0.58 核）；容量评估应以 server-only 快照/阶段值为准，不再使用同进程合计值。
- **延迟口径**：本轮 driver 侧 p50/p99（10k 性能 96.8/176.9ms，20k 202.7/310.9ms；10k 安全 100.9/165.0ms）**显著高于 2026-12-24 同进程记录（10k 0.29ms/76ms，20k 0.34ms/265ms 等）**，这不是服务端 CPU 饱和（server CPU ≤0.58 核）导致的单点回归：本机为 4 核同时承载两个独立 Go runtime，且 ramp 每档在 hold 起点重新同步启动全部在线客户端 echo loop，2s tick 时 10k/20k 回显突发叠加 1s 广播扇出，放大了同机双进程调度与尾延迟；因此 **本轮 server-only 资源、认证/错误/完整率可作为容量依据，driver 延迟应视为同机拆分/同步突发下的保守上界**，延迟结论需独立 driver 主机或与同进程历史对照复核。
- **收尾观测**：全量同时断开后 server `StopNotifyDropped` 性能 8,211、安全 5,948（阶段内均为 0；`stop_notify_mode=async` 非终态错误通知队列在 20k/10k 同时断开时溢出丢弃，终态回调未丢、`stop_err=nil`、无客户端残留；如需零丢弃可调大 `stop_notify_error_queue_size` 或降低关闭并发）。客户端收尾 `goroutines_after=5`、FD=7；server 收尾 `goroutines_after=5`、FD=7、`Clients=0`。
- **50k 上限专项（2026-12-27 已单独完成）**：性能配置 100→50,000 独立进程实测全部通过（连接/认证 100%、echo/广播 100%、0 错误；server-only RSS 峰值约 5.26GiB/goroutine 100,027/FD 50,008，driver-only RSS 约 2.11GiB/goroutine 200,006；`-source-ips`/`-max-goroutines` 工具补充、爬坡变慢/余量与生产分档建议见 `performance_config_50k_upper_bound_2026-12-27.md` 与 `testdata/bench/independent-ramp-performance-50k-2026-12-27-linux-amd64-go1.27.5-*`）；本轮 10k/20k 与 50k 专项均为同机 loopback 8s/档非长稳，生产容量需按目标硬件/真实网络/长稳重新签核。
