# 安全/性能配置模板真实压测记录（2026-12-24）

> 本记录使用 `example/config.security.json` 与 `example/config.performance.json` 各跑一次真实 WebSocket 服务端/客户端广播压测；本地观测，不替代 CI 固定环境 `ubuntu-latest` + `go.mod` Go 版本的 benchstat 基线，也不替代正式 release signoff。

- 日期：2026-12-24
- 环境：Linux amd64，Intel N100（4 核），15GiB 内存，Go 1.27.5
- 原始输出：
  - [`testdata/bench/config-load-security-2026-12-24-linux-amd64-go1.27.5.txt`](../../testdata/bench/config-load-security-2026-12-24-linux-amd64-go1.27.5.txt)
  - [`testdata/bench/config-load-performance-2026-12-24-linux-amd64-go1.27.5.txt`](../../testdata/bench/config-load-performance-2026-12-24-linux-amd64-go1.27.5.txt)

## 1. 配置与压测方法

- **安全配置**：加载 `example/config.security.json` 原文件；仅因模板未内置证书，在测试进程运行期注入临时自签名 `tls_cert_file`/`tls_key_file`（SAN 127.0.0.1），其余 TLS/认证/协议/队列/回调/采样策略均按文件值生效。使用 `wss://127.0.0.1:8443/`；`require_tls=true`、`default_accept_auth=false`、`event_name_whitelist=["news"]`、`heartbeat_scan_mode=legacy`、`space_broadcast_async_enabled=false`、`stop_notify_mode=async`（4 workers）、`log_sample_enabled=true`、`slow_consumer_max_drops=64`、全局队列预算 `256MB`。
- **性能配置**：直接加载 `example/config.performance.json` 原文件，使用 `ws://127.0.0.1:8080/`；`heartbeat_scan_mode=index`（64 分片）、`server_clients_shards=16`、`space_broadcast_async_enabled=true`（8 workers/4096 队列）、`shared_payload_single_charge=true`、`stop_notify_mode=async`（8 workers）、`log_sample_enabled=true`，保持严格协议/认证默认。
- **客户端**：`connect` 库，16 个客户端并发连接、认证（`OnAuth` 校验 `demo-token` 并加入同一空间）、启动心跳（约服务端心跳间隔一半）；日志均使用 discard handler 以排除终端 I/O 干扰。
- **负载**：16 个客户端在 10s 内按总目标速率 **10000 msg/s** 发送二进制类型 100（256B JSON payload）；服务端收到后在空间内广播：
  - 安全配置：`client.SendAllSpace`（同步广播，排除发送者；每次发送 15 个收件人）
  - 性能配置：`srv.SendAllSpaceAsync`（异步广播，含发送者；每次发送 16 个收件人）
- **指标**：统计认证成功/失败、发送与失败数、接收与失败数、投递完整率、goroutine 峰值/结束值、Heap 峰值/结束值、GC 次数、停止耗时及 ServerStats 关键计数；同时在负载阶段采集 CPU profile（本地 `/tmp`，未入库）。

## 2. 结果对比

| 指标 | 安全配置（wss/TLS） | 性能配置（ws） |
|---|---:|---:|
| 连接/认证成功 | 16/16（0 错误） | 16/16（0 错误） |
| 认证阶段耗时 | 22 ms（含 TLS 握手） | 2 ms |
| 目标发送速率 | 10000 msg/s | 10000 msg/s |
| 实际发送 | 98,408（9,371 msg/s） | 98,587（9,386 msg/s） |
| 发送错误 | 0 | 0 |
| 广播错误 | 0 | 0 |
| 接收错误 | 0 | 0 |
| 实际投递 | 1,476,120 | 1,577,392 |
| 投递完整率 | 100.00% | 100.00% |
| 投递吞吐 | 140,571 msg/s（×15 收件人） | 150,177 msg/s（×16 收件人） |
| goroutines（前 / 峰值 / 后） | 6 / 119 / 3 | 5 / 114 / 3 |
| HeapAlloc（前 / 峰值 / 后） | 313KB / 6.10MB / 1.37MB | 273KB / 7.01MB / 2.15MB |
| 期间总分配 / GC 次数 | 1.85GB / 670 | 2.35GB / 736 |
| 客户端关闭 / 服务端 Stop | 3ms / 0ms（无错误） | 3ms / 1ms（无错误） |
| ServerStats 异常 | `BudgetAnomalies=0`、`ForceSettledEntries=0`、`SpaceManagerShadowMismatches=0`、`StopNotifyDropped=0` | 同左，另 `SpaceBroadcastQueueFull=0`、`SpaceBroadcastFailed=0` |
| 服务端特性观测 | `HeartbeatScans=11`（legacy）、`StopNotifyWorkers=4` | `HeartbeatScans=11`、`HeartbeatIndexRearms=16`、`HeartbeatShadowChecks=11`、`SpaceBroadcastCompleted=98587`、`StopNotifyWorkers=8` |

> 说明：性能配置的投递吞吐数值更高，部分来自广播含发送者（16 个收件人 vs 安全配置 15 个收件人）；归一化到每次发送，两者发送速率均约 9.37k–9.39k msg/s、投递完整率均为 100%。

## 3. 观测结论

1. **稳定性**：两种配置在 10s、约 10k msg/s 发送速率下均实现 0 发送/广播/接收错误、100% 投递完整，连接全部正常关闭、服务端 Stop 在毫秒级完成。
2. **泄漏观测**：压测结束后经 GC 观测 goroutine 回落至 3（基线 5–6 来自进程/测试采样协程），HeapAlloc 回落至 1.4–2.2MB；未发现 goroutine 或内存持续泄漏迹象。性能配置 Heap 峰值与总分配更高，主要来自异步广播任务/队列与每任务 16 路投递管线；结束后已回落。
3. **特性生效**：性能配置 ServerStats 显示异步广播 `Completed=98587`（与发送数一致）、`QueueFull=0`、`Failed=0`，心跳索引 rearm/shadow 指标有活动且 shadow mismatch 为 0；安全配置保持 legacy 心跳与同步广播，`StopNotifyMode=async`、日志采样、回调控制/TLS 校验均按配置启用。
4. **CPU profile 摘要**：安全配置与性能配置负载阶段均以 `Syscall6` 为主（约 47%–50% flat，网络读写/系统调用主导），安全配置可见 TLS `AES-GCM` 加解密样本（合计约 2.7% flat），整体 CPU 采样约 2.35–2.36 核（4 核环境）。
5. **过载提示（校准阶段观测，非正式记录）**：在“不限速、尽量快”的突发回环中，安全配置会触发 `slow_consumer_max_drops` 关闭慢消费者，性能配置异步广播会触发队列满拒绝；生产应按容量配置速率/队列预算并监控 `DroppedMessages`、`SpaceBroadcastQueueFull`、`BudgetAnomalies` 等指标。

## 4. 复现说明

临时压测 harness 未纳入仓库；其行为等价于上述第 1 节描述：加载对应 JSON 配置（安全配置运行期注入临时自签名证书）、16 个 `connect` 客户端认证并加入同一空间、按 10k msg/s 总速率发送 256B 二进制消息 10s、服务端按配置分别走同步/异步空间广播。原始观测行与 ServerStats 选摘见 `testdata/bench/config-load-*.txt`。本次观测只验证两份配置模板在稳定 paced 负载下的行为，不构成生产长期 shadow/固定环境 benchstat/正式发布签核。
