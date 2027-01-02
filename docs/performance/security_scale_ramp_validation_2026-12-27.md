# 安全配置 10k 连接爬坡验证记录（2026-12-27；完整 10k 需手动设置 `WS_SCALE_RAMP=1`，CI 默认仅 10/30/100 冒烟）

> 口径澄清：`test/security_scale_ramp_test.go::TestSecurityScaleRamp` 默认（未设置 `WS_SCALE_RAMP`，包括常规 CI `go test ./...` 与逐包覆盖率测试）仅运行 `10 → 30 → 100` 快速冒烟档；**完整 10k 档不是默认自动验证**，需手工设置 `WS_SCALE_RAMP=1`（或覆盖 `WS_RAMP_STAGES`）运行；本文 §3.3 的 10k 结果为该手动入口的本地实测记录。
>
> 本文件记录 P1-1 验收中「10k 安全配置在推荐爬坡方式下 0 认证超时/0 错误的 100% 连接成功」的自动测试入口与本地实测输出。测试为驱动端与服务端同进程（同一 Go runtime），因此 goroutine/FD/RSS 为两端合计的保守上界，不等同于 server-only 指标，也不替代生产目标硬件/真实网络/长稳观测。

## 1. 验证入口

- 自动测试：`test/security_scale_ramp_test.go::TestSecurityScaleRamp`
- 配置来源：`example/config.security-scale.json`（原样加载；测试仅在内存中把 `addr` 改为 `127.0.0.1:0` 并写入运行期临时自签证书到 `tls_cert_file`/`tls_key_file`，不修改仓库配置文件）
- 默认快速冒烟档：`10 → 30 → 100`，16 并发拨号 worker（常规单测可接受耗时）
- 完整 10k 档：`WS_SCALE_RAMP=1` 时默认 `100 → 300 → 1000 → 2000 → 5000 → 10000`，默认 16 worker、500ms 每档保持
- 可调环境变量：`WS_SCALE_RAMP=1`、`WS_RAMP_STAGES`（严格递增累计档位）、`WS_RAMP_WORKERS`（默认 16）、`WS_RAMP_HOLD`（默认冒烟 50ms / 10k 档 500ms）
- 断言内容：
  - 服务端 `Stats().AuthTimeouts == 0`、服务端 `OnAuth` 错误 0、客户端 `OnError` 0、拨号/认证发送错误 0；
  - 每档连接数=目标连接数且 `auth_ok` 100% 等于目标连接数、`Stats().Clients == target`、`HeartbeatIndexTracked == target`；
  - 每档从新增客户端抽样发 echo（最多 16 个）并等待服务端原样回显 100% 接收；
  - 每档同步 `SendAllSpace` 广播一条小消息，断言 0 广播错误且累计全部在线客户端 100% 接收；
  - 最终关闭全部客户端与小 `Server.Stop` 无错误，关闭后 `Clients=0`/`Spaces=0`，`goleakutil.VerifyNone` 无 goroutine 泄漏（仅忽略 ants 池自带的 `purgeStaleWorkers`/`ticktock` 维护协程）。

## 2. 环境

- 日期：2026-12-27
- 机器：Linux amd64，Intel N100（4 核），15GiB 内存，`ulimit -n=524288`
- Go：`go version go1.27.5-X:nodwarf5 linux/amd64`
- 目标配置：`example/config.security-scale.json`（`require_tls=true`、`default_accept_auth=false`、严格协议/畸形帧/未认证控制帧拒绝、`heartbeat_scan_mode=index`、`heartbeat_scan_shards=64`、`server_clients_shards=16`、`auth_timeout_seconds=30`、`max_connections=10000`、`space_broadcast_async_enabled=false` 同步广播基线）

## 3. 实测命令与输出摘要

### 3.1 默认冒烟档（常规单测）

```bash
go test ./test -run TestSecurityScaleRamp -v -count=1 -timeout 120s
```

- 结果：PASS，总耗时约 `0.42s`
- 档位：`10 → 30 → 100`，16 worker，hold=50ms
- `target=10/30/100` 全部 `auth_ok=10/30/100`、`auth_timeouts=0`、`auth_err=0`、`dial_err=0`、`client_err=0`
- echo `10/10`、`26/26`、`42/42`；累计广播 `10/10`、`40/40`、`140/140`
- 收尾：`close_ms=22`、`close_err=0`、`stop_ms=3`、`goroutines=4`、`server_clients=0`、`server_spaces=0`，goleak 通过

### 3.2 race 冒烟档

```bash
go test -race ./test -run TestSecurityScaleRamp -v -count=1 -timeout 180s
```

- 结果：PASS，总耗时约 `0.84s`（测试进程含 race 构建总耗时约 `1.86s`）
- `target=10/30/100` 全部 `auth_ok=10/30/100`、`auth_timeouts=0`、`auth_err=0`、`dial_err=0`、`client_err=0`
- echo `10/10`、`26/26`、`42/42`；累计广播 `10/10`、`40/40`、`140/140`
- 收尾：`close_ms=9`、`close_err=0`、`stop_ms=17`、`goroutines=4`、`server_clients=0`、`server_spaces=0`，goleak 通过

### 3.3 完整 10k 档（推荐爬坡方式）

```bash
WS_SCALE_RAMP=1 go test ./test -run TestSecurityScaleRamp -v -count=1 -timeout 300s
```

输出摘要（真实输出，原始命令输出保存于本次会话记录；关键行如下）：

```text
SECURITY_SCALE_RAMP_START scale=true stages=[100 300 1000 2000 5000 10000] workers=16 hold=500ms auth_timeout_s=30 max_connections=10000 heartbeat_scan_mode=index shards=64 clients_shards=16 async_broadcast=false
SECURITY_SCALE_RAMP_STAGE target=100 connected=100 auth_ok=100 auth_err=0 auth_timeouts=0 dial_err=0 client_err=0 ramp_ms=194 hold_ms=500 echo=16/16 broadcast=100/100 goroutines=507
SECURITY_SCALE_RAMP_STAGE target=300 connected=300 auth_ok=300 auth_err=0 auth_timeouts=0 dial_err=0 client_err=0 ramp_ms=224 hold_ms=500 echo=32/32 broadcast=400/400 goroutines=1507
SECURITY_SCALE_RAMP_STAGE target=1000 connected=1000 auth_ok=1000 auth_err=0 auth_timeouts=0 dial_err=0 client_err=0 ramp_ms=439 hold_ms=500 echo=48/48 broadcast=1400/1400 goroutines=5007
SECURITY_SCALE_RAMP_STAGE target=2000 connected=2000 auth_ok=2000 auth_err=0 auth_timeouts=0 dial_err=0 client_err=0 ramp_ms=569 hold_ms=500 echo=64/64 broadcast=3400/3400 goroutines=10007
SECURITY_SCALE_RAMP_STAGE target=5000 connected=5000 auth_ok=5000 auth_err=0 auth_timeouts=0 dial_err=0 client_err=0 ramp_ms=1698 hold_ms=500 echo=80/80 broadcast=8400/8400 goroutines=25007
SECURITY_SCALE_RAMP_STAGE target=10000 connected=10000 auth_ok=10000 auth_err=0 auth_timeouts=0 dial_err=0 client_err=0 ramp_ms=2703 hold_ms=500 echo=96/96 broadcast=18400/18400 goroutines=50007
SECURITY_SCALE_RAMP_FINAL clients_total=10000 auth_ok=10000 auth_timeouts=0 auth_err=0 auth_send_err=0 client_err=0 bcast_attempts=6 bcast_errors=0 echo=96/96 close_ms=481 close_err=0 stop_ms=422 goroutines=4 fds=7 rss_peak_kb=1245240 rss_kb=1245240 server_clients=0 server_spaces=0
--- PASS: TestSecurityScaleRamp (10.12s)
```

| 指标 | 实测值 |
|---|---|
| 档位 / worker / hold | `100 → 300 → 1000 → 2000 → 5000 → 10000` / 16 / 500ms |
| 连接与认证 | `10000/10000`，`auth_ok=10000`，100% |
| 认证超时 / 回调错误 / 拨号错误 / 认证发送错误 / 关闭错误 | `0 / 0 / 0 / 0 / 0` |
| echo（抽样） | `96/96`（100%） |
| 同步广播（累计 6 档） | `18400/18400`（100%），`bcast_attempts=6`，`bcast_errors=0` |
| 10k 档爬坡耗时（认证完成） | `2703ms` |
| 测试总耗时 | `10.12s` |
| 进程峰值 RSS（同进程驱动+服务端合计，`VmHWM`） | `1,245,240 KB` ≈ `1.19 GiB` |
| goroutine 峰值观测（10k 档） | `50,007`（收尾后回落至 4） |
| 收尾关闭 | 客户端关闭 `481ms`，`Server.Stop` `422ms`，关闭后 `fds=7`、`server_clients=0`、`server_spaces=0` |
| goroutine 泄漏检查 | `goleakutil.VerifyNone` 通过（主业务协程全部退出；仅忽略 ants 池维护协程） |

## 4. 推荐爬坡参数与结论

- **推荐 worker 数**：16 并发拨号 worker（4 核机器）；避免 64 并发 TLS 握手突发。2026-12-24 记录中默认 64 worker 首跑 10k 失败（`auth_ok=9981`、19 个回调错误，TLS 握手突发撞 10s `auth_timeout`），降为 16 worker 后通过；本轮未重跑 64 worker 失败对照，但 16 worker 在 `config.security-scale.json` 下再次实测 10k 100% 通过。
- **`auth_timeout_seconds` 与 TLS 握手关系**：认证截止时间在连接升级/`OnConnect` 成功后开始计时；批量 TLS 握手会争抢 4 核 CPU 并拉长握手/升级排队耗时。`config.security-scale.json` 使用 30s 吸收大连接爬坡长尾，默认 `config.security.json` 仍保持 10s 不放宽；生产优先用分批/低并发限速控制握手速率，而非无限调大超时。
- **模板用法**：直接加载 `example/config.security-scale.json`，部署/测试时运行期注入 `tls_cert_file`/`tls_key_file`（或 `SetTLSConfig`）；保持 `require_tls=true` 与严格协议/认证/同源/未认证控制帧策略，不开启 `space_broadcast_async_enabled`（同步广播基线），按容量设置 `max_connections`。
- **自动测试用法**：常规 CI/单测运行默认冒烟档（`10→30→100`；CI workflow 未设置 `WS_SCALE_RAMP`，不会自动跑完整 10k）；发布/容量评审需手工运行 `WS_SCALE_RAMP=1 go test ./test -run TestSecurityScaleRamp -v -count=1 -timeout 300s`，可用 `WS_RAMP_STAGES`/`WS_RAMP_WORKERS`/`WS_RAMP_HOLD` 调整档位、并发与保持时长。
- **服务端升级并发准入**：`WSConfig` 新增 opt-in `max_concurrent_upgrades`（默认 0 不限制；正数 1..4096），限制同时进入升级/未注册流程的请求数，超限快速返回 503 + `Retry-After: 1`，用于大连接/TLS 突发保护；`scripts/loadtest` 另提供 `-dial-rate`（connections/s，默认 `0` 不限速）限速建连，例如 `-dial-rate 100 -ramp-workers 16`，作为 TLS 大连接分批/限速压测入口（见 `scripts/loadtest/README.md`）。
- **边界说明**：本轮 10k 每档 hold 为 500ms（非 8s 长稳），echo 为每档抽样最多 16 个客户端、广播为每档一条小消息；结果证明推荐爬坡配置下连接/认证/收发/广播/关闭/无泄漏的自动门禁可重复通过，长期稳定性和 server-only 资源仍应按目标硬件/真实网络/独立进程观测复核（属 P1-3/P2-2 范围）。
