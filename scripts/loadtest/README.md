# scripts/loadtest

仓库内可复用的配置负载/连接爬坡与独立进程观测 harness，复现：

- `docs/performance/config_profiles_load_validation_2026-12-24.md`
- `docs/performance/config_profiles_connection_ramp_2026-12-24.md`
- `docs/performance/independent_process_observation_2026-12-27.md`

工具为单进程 Go 程序（标准 `package main`），不引入外部依赖，日志使用 discard handler。
默认 `-role all` 保持原有单进程（驱动+服务端同进程）行为；`-role server` / `-role client` 可将服务端与驱动端拆分到独立进程，分别采集 server-only 与 driver-only 资源/延迟指标。默认保持既有非 mTLS 行为；mTLS/SNI 验证通过 opt-in 参数（`-mtls`、`-client-ca`、`-client-cert`/`-client-key`、`-server-name`）启用。

## 构建与运行

```bash
go build ./scripts/loadtest

# 单进程（默认 all）：性能配置，固定客户端 paced 负载
go run ./scripts/loadtest -profile performance \
  -config example/config.performance.json \
  -mode load -clients 16 -duration 10s -rate 10000 \
  -broadcast-interval 1s -out /tmp/loadtest-perf.json

# 单进程（默认 all）：安全配置，运行期注入自签证书（不修改原配置文件）
go run ./scripts/loadtest -profile security \
  -config example/config.security.json \
  -cert /tmp/cert.pem -key /tmp/key.pem \
  -mode ramp -stages 100,300,1000,2000,5000 \
  -hold 8s -send-interval 2s -broadcast-interval 1s -ramp-workers 16
```

### 独立进程观测（server-only / driver-only）

```bash
# 终端 A：只运行服务端与空间广播（固定间隔输出 SERVER_SNAPSHOT，结束时输出 SERVER_FINAL + JSON）
go run ./scripts/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18080 -server-duration 60s \
  -stats-interval 1s -broadcast-interval 1s \
  -out /tmp/loadtest-server.json

# 终端 B：只运行 client driver，连接 A 并输出 driver-only 指标
go run ./scripts/loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18080/ \
  -mode load -clients 16 -duration 10s -rate 10000 \
  -out /tmp/loadtest-driver.json

# 安全档位：server/client 均通过 -cert/-key 运行期注入证书（server 用于 TLS 监听，client 用于 RootCAs）
go run ./scripts/loadtest -role server -profile security \
  -config example/config.security.json -cert /tmp/cert.pem -key /tmp/key.pem \
  -listen 127.0.0.1:18443 -server-duration 60s -stats-interval 1s

go run ./scripts/loadtest -role client -profile security \
  -config example/config.security.json -cert /tmp/cert.pem -key /tmp/key.pem \
  -server-url wss://127.0.0.1:18443/ \
  -mode ramp -stages 100,300,1000 -hold 8s -ramp-workers 16

# 部署侧 mTLS + SNI 验证（opt-in）：server 要求并校验客户端证书，client 携带客户端证书并用 -server-name 覆写 SNI
go run ./scripts/loadtest -role server -profile security \
  -config example/config.security.json -cert /tmp/server.crt -key /tmp/server.key \
  -mtls -client-ca /tmp/ca.crt \
  -listen 127.0.0.1:18443 -server-duration 60s -stats-interval 1s

go run ./scripts/loadtest -role client -profile security \
  -config example/config.security.json -cert /tmp/server.crt -key /tmp/server.key \
  -client-ca /tmp/ca.crt -client-cert /tmp/client.crt -client-key /tmp/client.key \
  -server-name mtls.wsx.test -server-url wss://127.0.0.1:18443/ \
  -mode ramp -stages 50,100 -hold 15s -send-interval 2s -broadcast-interval 1s -ramp-workers 16

# 大连接 TLS 爬坡：限制新连接建立速率（如 100 connections/s），配合并发 worker 分批拨号
go run ./scripts/loadtest -role client -profile security \
  -config example/config.security.json -cert /tmp/cert.pem -key /tmp/key.pem \
  -server-url wss://127.0.0.1:18443/ \
  -mode ramp -stages 100,300,1000,2000,5000 -hold 8s \
  -dial-rate 100 -ramp-workers 16

# writer 池 A/B：同一配置分别以 perconn / pool 运行（不修改配置文件）
go run ./scripts/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18080 -server-duration 60s -stats-interval 1s \
  -write-model perconn -write-workers 4 -out /tmp/server-perconn.json

go run ./scripts/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18080 -server-duration 60s -stats-interval 1s \
  -write-model pool -write-workers 4 -out /tmp/server-pool.json

# 单进程 all 角色 A/B：RAMP_START/CONFIG 行会带 write_model/write_pool_workers 标识
go run ./scripts/loadtest -profile performance \
  -config example/config.performance.json \
  -mode ramp -stages 100,300 -hold 4s \
  -write-model pool -write-workers 8 -out /tmp/ramp-pool.json

# 慢消费者隔离：10% 连接 stall（停止读取制造真实背压），其余 fast 连接正常压测
go run ./scripts/loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen 127.0.0.1:18080 -server-duration 60s -stats-interval 1s \
  -write-model pool -write-workers 8 -out /tmp/server-pool-slow.json

go run ./scripts/loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url ws://127.0.0.1:18080/ \
  -mode load -clients 100 -duration 15s -rate 20000 \
  -slow-consumer-ratio 0.1 -slow-consumer-mode stall \
  -out /tmp/driver-slow.json
```

`-slow-consumer-ratio` 为 `[0,1]` 的慢消费者连接占比（按连接序号确定性划分，`ratio>0` 时向上取整至少 1 个，ramp 跨档位新增连接时既有连接归属不变）；`-slow-consumer-mode=none`（默认）关闭，`stall` 阻塞慢连接的读回调，`slow` 在每个下行消息回调内延迟 `-slow-consumer-delay`（默认 100ms）。慢消费者模拟只作用于 `client`/`all` 角色的驱动连接，`server` 角色非默认值会报参数错误。

`-write-model` 为空时不覆盖配置文件中的 `writer_pool_enabled`；`perconn`/`pool` 分别强制关闭/开启 writer 池，`-write-workers` 在 1..64 时覆盖 `writer_pool_workers`（`0` 不覆盖）。2027-01-01 工作树实施（未提交）后启用 writer 池默认采用 PF-08 快慢队列/优先级/老化/慢写驱逐策略（内部保留 `legacyPolicy` 旧 FIFO 回退）；`-write-model perconn` 仍作为回退到每连接写路径的入口，`writer_pool_enabled` 默认仍为 false。`server`/`all` 角色会应用到加载后的 `WSConfig`；`client` 角色也允许设置，但仅用于输出/配置一致性，不改变连接 URL。当前配置仅支持 `writer_pool_enabled`/`writer_pool_workers`，未提供 batch/overflow 参数透传。

`-role server` 默认一直运行直到收到 `SIGINT`/`SIGTERM`，设置 `-server-duration` 可在指定时长后自行退出（`stop_reason=duration`）。**注意：`-server-duration` 从服务端启动即开始计时，必须大于「client 启动延迟 + 全部 stages 的 ramp/auth/settle/hold 总时长」（或保持默认 `0`，driver 结束后用 `SIGINT`/`SIGTERM` 优雅停止）；否则服务端会在 driver 某一档 hold 中优雅停止并关闭全部连接，导致 driver 出现 `echo_errs`/`callback_errors` 且服务端最后快照仍显示 `server_clients>0`（这是服务端到期退出，不是 TLS 证书热更新中断既有连接）。** 服务端会每隔 `-stats-interval` 输出一行 `SERVER_SNAPSHOT` 并在 JSON 的 `server.snapshots` 中保留快照；退出时输出 `SERVER_FINAL`、`# ServerStats selected:` 与完整 JSON。

服务端广播耗时分布（`server_bcast_*`）口径：每次 `broadcastOnce()` 记录一条样本，`-role server` 从启动即开始（含无客户端/idle 期广播与启动期首次广播），`-role all` 则按 load 窗口/ramp 档位在 `resetTraffic()` 时重置、仅统计当前窗口。同步模式 `SendAllSpace` 测提交调用耗时；异步模式 `SendAllSpaceAsync` 从提交前开始计时至 `task.Wait` 返回（含队列等待、worker 派发与入队），若提交失败或 `task.Wait` 超时/返回错误仍记录该次耗时并计入 `bcast_errors`。字段为 `server_bcast_calls`、`server_bcast_p50_us`、`server_bcast_p95_us`、`server_bcast_p99_us`、`server_bcast_max_us`（单位微秒）。`-stats-interval` 快照中的这些值为服务端进程启动以来的累计分布；`SERVER_FINAL`/`server` JSON 汇总为结束时累计值，客户端角色无服务端广播样本，字段为 0。该指标与 driver 端 `broadcast_*`（客户端发送到收到的同机端到端时间）独立，可用于区分服务端 fanout 耗时与 driver 调度/端到端延迟。

## 参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `-profile` | `performance` | `security` 或 `performance` |
| `-config` | 按 profile 选择 `example/config.*.json` | 配置 JSON 路径；严格加载；client/server 角色均会加载用于协议/心跳/TLS 等配置 |
| `-role` | `all` | `all` 单进程驱动+服务端；`server` 只运行服务端与空间广播；`client` 只运行客户端驱动 |
| `-listen` | 空 | `server`/`all` 角色覆盖监听地址（如 `127.0.0.1:18080`；`client` 角色不可用） |
| `-server-url` | 空 | `client` 角色连接的服务端 URL（`ws://` 或 `wss://`）；为空时按配置 `addr` + TLS 推导 |
| `-server-duration` | `0` | `server` 角色最长运行时长；`0` 表示直到信号 |
| `-stats-interval` | `1s` | `server` 角色周期资源/统计快照间隔；`0` 表示仅结束时输出 |
| `-cert` / `-key` | 空 | security 档位运行期注入 TLS 证书/私钥路径（需成对提供；server 用于监听，client 兼容旧行为用于读取 RootCAs，若提供 `-client-ca` 则 RootCAs 以 `-client-ca` 为准） |
| `-mtls` | `false` | 服务端启用 mTLS：通过 `Server.SetTLSConfig` 设置 `ClientAuth=RequireAndVerifyClientCert` 与 `ClientCAs`，要求并校验客户端证书；仅 `server`/`all` 可用，需 `-client-ca` 与 TLS 证书/私钥（`-cert`/`-key` 或配置 `tls_cert_file`/`tls_key_file`）；`all` 还需 `-client-cert`/`-client-key` 作为驱动身份 |
| `-client-ca` | 空 | CA 证书路径：`client`/`all` 用作校验服务端的 `RootCAs`（覆盖 `-cert` 兼容的 RootCAs 来源）；`server`/`all` 配合 `-mtls` 用作服务端校验客户端证书的 `ClientCAs`。`server` 角色单独设置（未开 `-mtls`）报参数错误；非 TLS 目标不可用 |
| `-client-cert` / `-client-key` | 空 | 客户端 mTLS 证书/私钥路径（需成对提供；仅 `client`/`all`，用于向服务端出示客户端证书）；要求 wss/TLS 目标，未设置 `-client-ca` 时沿用 `-cert`/配置证书作为服务端校验 RootCAs |
| `-server-name` | 空 | 客户端 TLS SNI/`ServerName` 覆写（仅 `client`/`all`，非空且非空白；仅 wss/TLS 目标生效），用于按 SNI 名称校验服务端证书 |
| `-mode` | `load` | `load` 固定客户端/时长/总速率；`ramp` 累计阶段爬坡（`server` 角色下不校验负载参数） |
| `-clients` | `16` | load 客户端数 |
| `-duration` | `10s` | load 压测时长（`all`/`client`） |
| `-rate` | `10000` | load 总目标发送速率（msg/s，按客户端均分） |
| `-stages` | `100,300,1000,2000,5000` | ramp 累计连接档位，必须严格递增 |
| `-hold` | `8s` | ramp 每档保持时长 |
| `-send-interval` | `2s` | ramp 每客户端 echo 发送间隔 |
| `-broadcast-interval` | `1s` | 服务端周期空间广播间隔（`all`/`server` 生效；`client` 仅用于显示/阶段参数） |
| `-broadcast-settle-timeout` | `10s` | 独立进程 `client` ramp 每档 hold 前的广播收敛等待上限；收敛成功后将窗口基准推进到所有 fast 客户端收齐的完整轮（排除该轮及更早轮次），超时则本档 `fail`、`STAGE_REASON reason=broadcast_settle_timeout` 并终止后续档位（`all`/`server` 本地广播路径不生效） |
| `-ramp-workers` | `64` | 并发拨号/关闭 worker 数（`all`/`client` 通用） |
| `-dial-rate` | `0` | `client`/`all` 角色新连接建立速率上限（connections/s，正整数；`0` 表示不限速，保持兼容；`server` 角色不可用） |
| `-stagger-echo` | `true` | `load`/`ramp` 客户端 echo 起始相位按连接均匀错开（每连接首条在 `phase` 发送后按间隔发送，避免全量同步突发；设为 `false` 可复现旧同步突发模型） |
| `-write-model` | 空 | writer 写入模型覆盖：空表示不覆盖配置；`perconn` 关闭 `writer_pool_enabled`；`pool` 开启 `writer_pool_enabled`（`server`/`all` 生效；`client` 仅用于输出/配置一致性） |
| `-write-workers` | `0` | writer 池 worker 数覆盖：`0` 表示不覆盖配置；`1..64` 覆盖 `writer_pool_workers`（`server`/`all` 生效；`client` 仅用于输出/配置一致性） |
| `-echo-payload-size` | `64` | echo 消息体目标字节数（`0` 表示仅基础 JSON；范围 `0..1048576`，默认 64 与既有 `echoPayloadLen` 一致） |
| `-broadcast-payload-size` | `64` | 广播消息体目标字节数（`0` 表示仅基础 JSON；范围 `0..1048576`；默认目标 64 时基础 JSON 约 55B 不附加 pad，保持既有行为） |
| `-slow-echo-payload-size` | `0` | 慢消费者 echo 消息体目标字节数（`0` 表示沿用 `-echo-payload-size`；范围 `0..1048576`） |
| `-slow-consumer-ratio` | `0` | 慢消费者连接占比 `[0,1]`（如 `0.1` 表示 10%，上取整至少 1 个；`0` 关闭；仅 `all`/`client` 有效） |
| `-slow-consumer-mode` | `none` | 慢消费者模拟模式：`none` 关闭、`stall` 阻塞慢连接读回调（停止从 socket 读取）、`slow` 每条下行消息延迟 `-slow-consumer-delay` |
| `-slow-consumer-delay` | `100ms` | `slow` 模式每条下行消息处理延迟（必须为正；`stall` 忽略） |
| `-source-ips` | 空 | `client`/`all` 角色拨号本地源 IP 列表（逗号分隔，按连接 ID 轮询绑定；空表示系统默认；单机 loopback 超过临时端口范围时用于分散源 IP，如 50k 档） |
| `-max-goroutines` | `150000` | ramp 模式 goroutine 峰值停止阈值；`client` 分进程高连接档位 driver 自身约 4 goroutine/连接时可调大（如 50k 用 `300000`） |
| `-cpuprofile` | 空 | 可选 CPU profile 输出路径（当前角色进程，本地分析用，勿入库） |
| `-out` | 空 | 汇总文件路径；`.json` 后缀写 JSON，其余写文本（stdout 始终输出文本） |

## 负载模型

- 客户端使用 `connect` 库连接，`OnAuth` 校验 `demo-token` 并加入同一空间，日志 discard；心跳间隔约为服务端 `heartbeat_time_seconds` 的一半。
- 客户端发送 64B JSON 二进制类型 100，服务端原样单播回显（`SendClient` 到发送者）；服务端按 `-broadcast-interval` 周期空间广播类型 101（payload 含 `seq` 与 `ts`）。
- 服务端按配置的 `space_broadcast_async_enabled` 自动选择 `SendAllSpaceAsync`（异步）或 `SendAllSpace`（同步）。
- `all` 角色：驱动与服务端同进程；`server` 角色：仅服务端 + 周期广播 + 进程内 `/proc` 采样；`client` 角色：仅驱动连接 `-server-url`，采样 echo/广播延迟与驱动进程资源。
- 默认 `-stagger-echo=true`：每个客户端 echo 起始相位按 `i*interval/N` 均匀错开（load/ramp 每档重新分布），避免所有连接在同一时刻发送 echo 造成人为同步突发；`-stagger-echo=false` 保持旧同步行为便于对照。服务端角色会输出 `server_bcast_calls/p50/p95/p99/max_us`（同步测 `SendAllSpace`，异步测提交到 `task.Wait` 返回）以及 `SpaceBroadcastSync*/QueueWait*/Fanout*` 等统计字段，详见输出节。
- 独立进程模式下，`server` 在 `OnAuth` 成功并加入空间后向该客户端发送类型 102 认证确认；`client` 以收到的确认数作为 `auth_ok`（并校验超时/连接错误）。
- TLS（`wss`）客户端使用配置/注入的证书构建 `RootCAs`；性能配置走明文 `ws`。mTLS/SNI 为 opt-in 扩展，默认关闭不改变现有行为：
  - `-cert`/`-key`：仍为服务端监听证书/私钥（`server`/`all`），也是客户端旧行为下的 `RootCAs` 来源（`client`/`all`，需与 security 档位校验保持兼容：security 档位仍要求提供 `-cert`/`-key` 或配置 `tls_cert_file`/`tls_key_file`）。
  - `-client-ca`：客户端侧提供时覆盖 `-cert` 作为 `RootCAs`（`client`/`all`）；服务端侧配合 `-mtls` 作为 `ClientCAs`（`server`/`all`）。只使用 `-client-ca` + wss 的纯客户端可走 `-profile performance`（无需 `-cert`/`-key`）。`-role all` 且同一自签 CA 同时签发服务端与客户端证书时，同一 `-client-ca` 文件同时用于客户端 `RootCAs` 与服务端 `ClientCAs`。
  - `-client-cert`/`-client-key`：作为 mTLS 客户端身份证书加入客户端 `tls.Config.Certificates`；与现有 `-cert`/`-key` 独立，`-cert`/`-key` 不改变为客户端身份证书。
  - `-server-name`：客户端 `tls.Config.ServerName` 覆写，同时作为 TLS SNI 发送与证书主机名校验名；非 wss 目标报参数错误。
  - `-mtls`：服务端通过 `Server.SetTLSConfig` 注入自定义 `tls.Config`（证书/私钥沿用文件加载方式，`ClientAuth=RequireAndVerifyClientCert`，`ClientCAs` 来自 `-client-ca`，`MinVersion=TLS1.2`）；设置自定义 TLS 配置后优先于库内证书文件 watcher（见根包 `SetTLSConfig`/`ReloadTLSCert` 语义）；为支持 mTLS 下证书文件轮换，loadtest 为自定义配置提供 `GetCertificate` 动态回调，每次新握手按 `-cert`/`-key` 文件重新加载（已有连接不受影响，文件缺失/损坏时握手失败），因此 `-mtls` 下替换证书文件后新连接会使用新证书。`-mtls` 缺 TLS 证书/私钥或 `-client-ca`、角色不匹配、非 TLS 目标使用客户端 TLS 参数均在参数校验阶段（退出码 2）或 TLS 构造阶段给出明确错误。
- load 与 ramp 阶段均统计 echo 与广播延迟 p50/p95/p99、go/Heap/RSS/FD/CPU、ServerStats 关键计数（仅 `all`/`server` 角色有服务端统计）；ramp 在触达错误率/完整率/资源上限时输出 `STAGE_REASON` 终止后续档位；每档重新启动全部在线客户端 echo loop，hold 结束即停止发送并在最多 5s 内等待在途回显全部返回再快照（跨进程/高连接尾延迟不再误判为丢包），随后进入下一档。
- `client` 角色无法直接读取服务端广播尝试计数，广播完整率的 `bcast_expected` 由广播 payload 的 `seq` 区间（`最大序号-最小序号+1` × 当前 fast 连接数）推导，用于检测丢广播；`bcast_attempts/bcast_submitted` 在 client 输出中为 0。
- 独立进程 `client` ramp 每档在 `waitAuth` 后、hold 开始前先做广播收敛（`-broadcast-settle-timeout`，默认 10s）：解除上一档冻结，等待一轮在全部 fast 客户端（慢消费者不计入）均收齐的新广播，再以该完整轮 `seq` 为窗口基准重置计数，排除爬坡期只覆盖部分连接的残留轮次及其之前轮次（修复 50k 爬坡尾段半轮/旧冻结序号在 hold 窗口被误计为期望轮次的问题）。若超时仍无完整轮，则该档 `status=fail`、`reason=broadcast_settle_timeout` 并停止后续档位，不静默吞掉；hold 结束仍保留冻结 cutoff 与在途排空，窗口内任一轮未收齐仍会拉低完整率并触发门禁。窗口起始仍保留紧邻基准（`base+1/base+2`）的边界半轮容差作为收敛后防御兜底。
- 慢消费者模拟复用 `connect.ClientConnect` 的 `OnBinaryMessage` 回调（该回调同步运行在客户端读循环中）：`stall` 在回调内阻塞直至压测窗口结束/上下文取消，`slow` 在回调内延迟后再继续读取。阻塞读循环会停止从 socket 读取，待接收缓冲区填满后向服务端写路径施加真实 TCP 背压；慢连接仍按正常速率发送 echo 以持续触发服务端回写。
- 慢消费者队列独立计数（`slow_echo_sent/slow_echo_recv/slow_bcast_recv/slow_send_errors`），不计入主指标 `sent/recv/completeness_pct/send_errors` 及 ramp 完整率/错误门禁；开启慢消费者后 ramp 的 `broadcast_errors` 门禁不再触发失败（慢连接被隔离/关闭可能产生服务端广播失败计数，仍输出在结果中）。`client` 角色下认证确认（类型 102）始终放行，不受慢模式阻塞。
- 消息体大小：`-echo-payload-size`/`-broadcast-payload-size` 通过 `pad` 字段将 JSON 填充到目标字节数（目标小于基础 JSON 开销时按基础 JSON 发送，不截断）；`-slow-echo-payload-size` 仅对慢消费者连接的 echo 生效，便于在保持快速 cohort 小消息的同时让慢连接发送缓冲/队列快速饱和（压力验证见 `docs/performance/writer_pool_slow_consumer_validation_2026-12-27.md` §5）。

## 输出

stdout 行稳定供 CI/人工解析：

- `all`/`client` load：`RESULT` / `AUTH` / `LOAD` / `LATENCY` / `RESOURCES` / `STOP`；开启慢消费者时追加 `COHORT` 行（fast/slow 队列连接数与收发/错误计数）；`all` 额外输出 `# ServerStats selected:` 后的 `Key:Value` 行；`LATENCY` 末尾追加 `server_bcast_calls/server_bcast_p50_us/server_bcast_p95_us/server_bcast_p99_us/server_bcast_max_us`
- `all`/`client` ramp：`RAMP_START` / `CONFIG` / `STAGE` / `STAGE_LOAD` / `STAGE_RES`（失败时 `STAGE_REASON`）/ `FINAL`；开启慢消费者时每档追加 `STAGE_COHORT` 行；`RAMP_START`/`CONFIG` 末尾追加 `write_model=perconn|pool write_pool_workers=N`；`client` 角色的 `STAGE_RES`/`FINAL` 不输出 `server_*` 字段；`STAGE_LOAD` 末尾追加 `server_bcast_*` 字段（client 为 0）
- `all`/`client` JSON 汇总在 load/stage 子对象中可选带 `cohorts`（`mode`/`ratio`/`fast`/`slow`，仅在开启慢消费者时输出）
- `server`：`SERVER_START` / `SERVER_CONFIG` / 周期 `SERVER_SNAPSHOT` / `SERVER_FINAL` / `# ServerStats selected:` 后的 `Key:Value` 行；`SERVER_CONFIG` 末尾追加 `write_model=perconn|pool write_pool_workers=N`；`SERVER_SNAPSHOT`/`SERVER_FINAL` 末尾追加 `server_bcast_*` 分布字段与 `server_writer_*` 写完成观测字段，`server.snapshots[]`/`server` JSON 汇总同步包含同名 JSON 字段，`server` JSON 汇总还带 `write_model`/`write_pool_workers`，`# ServerStats selected:` 与 `server_stats` 同步导出广播观测字段（`SpaceBroadcastSync*`、`SpaceBroadcastQueueWait*`、`SpaceBroadcastFanout*`、`SpaceBroadcastWorker*`、`SpaceBroadcastBatch*/QueueDepth/QueueBytes/ActiveTasks/Enqueued/Auth*` 等）以及 `WriterPool*` 字段
- `server_writer_*` 为 writer 写完成口径（与 `server_bcast_*`/`SpaceBroadcast*` 的入队/广播提交口径区分）：`server_writer_writes`、`server_writer_write_nanos`（累计）、`server_writer_write_max_nanos`（最大）、`server_writer_write_p50/p95/p99_nanos`（近似分位）、`server_writer_wait_nanos`（累计等待）、`server_writer_wait_max_nanos`（最大等待）、`server_writer_wait_p50/p95/p99_nanos`（近似分位）、`server_writer_write_errors`、`server_writer_write_close_errors`（关闭/对端关闭窗口的非超时错误，活跃错误 = write_errors - write_close_errors）、`server_writer_write_timeouts`、`server_writer_overflow_workers`、`server_writer_pending_clients`。`WriterPool*` 字段映射自 `ServerStats` 的 writer 池统计（Mode/Workers/BusyWorkers/PendingClients/ActiveClients/OverflowWorkers/Wakes/CoalescedWakes/Writes/WriteNanos/WriteMaxNanos/WriteP50/P95/P99Nanos/WriteErrors/WriteCloseErrors/WriteTimeouts/WaitNanos/WaitMaxNanos/WaitP50/P95/P99Nanos/BatchRequeues/DrainTimeouts/ForceClosed/Panics/SlowWriters）；当前实现缺少对应字段时导出 0
- 上述角色行中的 `role=...` 标识当前进程角色；`-out xxx.json` 输出结构化 JSON 汇总并始终带顶层 `"role"` 字段（`load`/`stages`/`final`/`server` 子对象亦带 `role`；client 角色 `server_stats` 省略）；`-out xxx.txt` 输出与 stdout 相同文本

退出码：`0` 成功；`2` 参数/角色/配置档位错误；`1` 配置加载、服务端启动/运行或压测指标失败（错误、认证不完整、完整率 <95%、Server.Stop 失败等）。

## 测试

```bash
gofmt -l scripts/loadtest
go build ./scripts/loadtest
go test ./scripts/loadtest
```

## 已知限制

- **独立进程边界**：`client` 角色只连接本工具的 `server` 角色（依赖类型 102 认证确认、广播 payload `seq`/`ts` 与单空间 `ramp-room`）；连接不兼容服务端时认证等待会超时并失败。
- **资源归属**：`server` 角色输出 server-only 指标（RSS/CPU/goroutine/FD/ServerStats），`client` 输出 driver-only 指标；`all` 仍为两端同进程合计值（服务端单机保守上界）。驱动端与客户端底板在同一台机器上时，OS 页缓存、CPU 调度与 loopback 仍会互相影响；同机拆分时两个 Go runtime 各自 `GOMAXPROCS` 叠加，且 ramp 每档同步启动 2s echo ticker 突发会显著放大 driver 侧延迟（见 `docs/performance/independent_process_observation_2026-12-27.md` §4.3），容量结论以 server-only 资源为准、延迟结论需独立 driver 主机或与同进程历史对照复核。
- **统计可见性**：`client` 角色下 `server_stats`、`broadcast_attempts/broadcast_submitted`、服务端侧 `server_*` 字段（含 `server_writer_*`）与服务端广播耗时 `server_bcast_*` 不可得（输出为 0）；`bcast_expected` 为基于 `seq` 的驱动端推导值。`server_bcast_*` 为服务端 `broadcastOnce` 调用/fanout 耗时（异步含排队/派发/入队等待），可与 `broadcast_*` 端到端延迟对照定位耗时来源。
- **慢消费者模拟限制**：依赖 `connect.ClientConnect` 同步二进制回调阻塞读循环实现真实背压，不暂停 websocket 控制帧（ping/pong）；服务端可能因 write timeout/heartbeat 或 `slow_consumer_max_drops` 隔离关闭慢连接，该情况按设计不使压测失败（慢连接 send error 仅计入 `slow_send_errors`）。`stall` 模式的慢连接在窗口结束前不会消费已排队下行数据（慢队列 `slow_echo_recv/slow_bcast_recv` 通常为 0 或极少），`slow` 模式的吞吐取决于 `-slow-consumer-delay`。慢队列没有独立延迟分位统计；`server` 角色没有驱动连接，故不支持慢消费者模拟。
- **writer 统计限制**：根包 `ServerStats` 已暴露 `WriterPool*` 字段（含 `Writes/WriteNanos/WriteMaxNanos/WaitNanos/WaitMaxNanos` 以及 `WriteP50/P95/P99Nanos`、`WaitP50/P95/P99Nanos` 近似分位、错误/关闭/超时/溢出/回收等计数），loadtest 的 `WriterPool*` 字段映射与 `server_writer_*` 输出已自动导出这些值；字段缺失或为嵌套结构时兼容读取并在不可得时输出 0（不再等待字段合入）。`-write-model pool` 仅设置配置开关，不修改库内部流程；若服务端池不可用/初始化失败，仍按既有配置流程返回错误。
- 仅支持本机 loopback 与单个空间；TLS 大连接爬坡可通过 `-dial-rate` 限制每秒新建连接数或降低 `-ramp-workers`（也可调大服务端 `auth_timeout_seconds`）避免握手突发超时。`-dial-rate` 默认 `0` 表示不限速、保持原有行为；正整数时首个连接立即建立，后续按 `1/dial-rate` 秒节拍放行，等待响应上下文取消。推荐示例：`-dial-rate 100 -ramp-workers 16`。
- **mTLS/SNI 限制**：`-mtls` 仅覆盖本 harness 的 `server`/`all` 监听路径，通过自定义 `tls.Config` 注入；库内文件 watcher 在自定义配置下不启动（`tls_reload_interval_seconds` watcher 不生效），loadtest 通过自定义 `GetCertificate` 在新握手时按文件重新加载证书实现轮换（已有连接不中断）；`server` 角色不会使用 `-client-cert`/`-client-key`/`-server-name`（参数校验报错），客户端身份只能在 `client`/`all` 提供。`-server-name` 只影响客户端拨号与证书校验，不改变服务端监听/证书选择；本机 loopback 证书需包含对应 SAN（如 `localhost`/`127.0.0.1` 或自定义 SNI 名称）才能通过主机名校验。mTLS/SNI 本地 harness 验证仅证明脚本/库 TLS 配置与探测链路可用，不等同于部署侧生产签核。
- 单机 loopback 的 driver 受 `net.ipv4.ip_local_port_range` 临时端口数量限制（如 `32768 60999` 约 2.82 万/源 IP）；超过该规模时使用 `-source-ips` 分配多个源 IP（每源端口需求均需小于临时端口范围）或调整系统端口范围，生产独立 driver 主机通常不受此限。
- 性能配置 50k 上限评估记录见 `docs/performance/performance_config_50k_upper_bound_2026-12-27.md`。
- **延迟分位内存边界**：driver 的 echo/广播延迟统计使用固定桶直方图（1s 内 10µs 桶、1s 以上 100ms 桶，固定 600 个溢出桶），内存为常量级，不再按样本数保存全部延迟；分位值为桶下界近似（低延迟误差 <10µs、1s 以上 <100ms），`max` 单独精确记录。
- 资源峰值采样间隔 100ms，瞬态峰值可能低估；Linux `/proc` 指标在其他平台返回 0；`CPU` 为角色进程累计平均核数。
- `-cpuprofile` 覆盖当前角色整轮运行（含建连/爬坡/保持/关闭），未按阶段拆分。
- `all` 角色默认不发送认证确认（使用进程内 `OnAuth` 计数），以保持原有负载行为；`server` 角色每连接增加一条 102 小消息用于跨进程认证确认。
