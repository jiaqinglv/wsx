# Kratos 本地实际部署验证记录（2026-12-29）

> **历史说明（2027-01-01）**：本文记录的 2026-12-29 验证使用当时 `Addr=127.0.0.1:0` 自建内部监听的生命周期方式；2027-01-01 工作树新增 `StartHandlerOnly`/`MountedServer`，混合挂载不再自建内部监听，复现请使用新入口（见 [`../kratos_integration.md`](../kratos_integration.md)）。该历史记录仍为当时本地/部署验证，不替代外部签核。
>
> 状态：**本地部署验证记录，不构成独立外部评审或正式生产签核**。本文记录在本地按 Kratos HTTP Server 接入 `adapters/kratos` 实际部署 `wsx` 后，按阻塞项逐项执行的验证结果；证据归档于 [`../../testdata/bench/kratos-deploy-2026-12-29/`](../../testdata/bench/kratos-deploy-2026-12-29/)。
>
> 验证代码基线：`5016eed`（wsx 库代码与 2026-12-29 发布目标一致；后续 `c7a5240`/`8d12b24` 仅修改 `.github/workflows/release.yml`；当前仓库 HEAD 为 `e24faca`，本验证不覆盖当前 HEAD）。环境：本地 Linux amd64、4 逻辑核、Go `1.27.5-X:nodwarf5`、`github.com/go-kratos/kratos/v3 v3.0.0`。

## 1. 部署拓扑与配置

- Kratos HTTP Server 监听 `127.0.0.1:18443`，启用 TLS 1.2+、mTLS（`RequireAndVerifyClientCert`）、多 SNI 证书（`ws.deploy.test` / `alt.deploy.test`），通过 `kratosadapter.RegisterPath(hs, "/ws", wsSrv)` 挂载升级入口；`khttp.Timeout(0)` 关闭默认 1s 请求超时。
- `wsx.Server` 使用 `Addr=127.0.0.1:0`（不对外暴露的内部生命周期监听）、`heartbeat_scan_mode=shadow`、`space_manager_mode=shadow`、`require_tls=true`、`protocol_version=auto`、`malformed_frame_policy=strict`、`space_broadcast_async_enabled=true`、`max_connections=5000`、认证使用 `OnAuth` 校验 `demo-token` 并加入 `ramp-room`，同时按 loadtest 协议回显 100/广播 101/认证确认 102。
- 管理统计端点仅在回环 `127.0.0.1:18081/stats` 暴露，采集 `Server.Stats()` 的 shadow/连接/错误/证书握手指标及进程 goroutine/heap/RSS。
- 本地自签证书：CA（`CN=ws-deploy-ca`）、SNI A（`CN=server-a`, serial `...266B`）、SNI B（`CN=server-b`, serial `...266C`）、mTLS 客户端（`CN=deploy-client`, serial `...266D`）、轮换用 A 证书（`CN=server-a-rotated`, serial `...266E`）；私钥/证书不归档入仓库。
- 接入方式见 [`../kratos_integration.md`](../kratos_integration.md)。

## 2. 负向与正向校验

| 用例 | 结果 |
|---|---|
| SNI `ws.deploy.test` + 客户端证书访问 `/health` | HTTP 200 `ok` |
| SNI `alt.deploy.test` + 客户端证书访问 `/health` | HTTP 200 `ok` |
| 不携带客户端证书访问 `/health` | TLS 握手被拒绝（`certificate required`），符合 mTLS 预期 |
| 使用未受信任 SNI `wrong.deploy.test` 访问 | 证书主机名校验失败，拒绝连接，符合 SNI 预期 |

## 3. mTLS/SNI 部署侧长稳 soak（含证书轮换）

- 驱动：`scripts/loadtest -role client`，`wss://127.0.0.1:18443/ws`，mTLS 客户端证书 + `-server-name ws.deploy.test`，`-mode ramp -stages 100,300,600 -hold 180s -send-interval 2s -broadcast-interval 1s -ramp-workers 16`。
- 总耗时约 9 分 2 秒；三档全部 `status=pass`：连接/认证 100/300/600 全部成功，`ramp_errors=0`、`auth_errors=0`；每档 echo 100%（9001/27001/54001）与广播 100%（18000/54000/108000），`echo_errs/parse_errs=0`；`FINAL`：`connect_errors=0 auth_send_errors=0 callback_errors=0`，driver 收尾 `goroutines_after=5 fds=7`。
- 证书轮换：占用 100 连接期间（19:40:06）原子替换 SNI A 证书/私钥为 `CN=server-a-rotated`（serial `...266E`）；后续新握手使用新证书，`cert_loads` 2→3、`cert_reload_errors=0`，300/600 档全部成功。
- 服务端 stats 观测（soak 期间及结束后）：
  - 300 连接稳定阶段：`heartbeat_scans=207`、`heartbeat_shadow_checks=207`、`heartbeat_shadow_mismatches=0`、`heartbeat_shadow_qualified=true`；`space_manager_shadow_checks=508`、`space_manager_shadow_mismatches=0`；`server_auth_err=0`、`server_echo_err=0`、`server_bcast_err=0`。
  - soak 结束：`heartbeat_scans=557`、`heartbeat_shadow_checks=557`、`heartbeat_shadow_mismatches=0`、`heartbeat_shadow_qualified=true`；`space_manager_shadow_checks=1758`、`space_manager_shadow_mismatches=0`；`server_auth_ok=600`、`auth_err=0`、`echo_err=0`、`bcast_err=0`、`bcast_submitted=557`；`cert_handshakes=602`、`cert_loads=3`、`cert_reload_errors=0`；`clients=0`、`spaces=1`、`pending_connections=0`；`goroutines=28`、`heap_alloc_bytes=13894528`、`rss_kib=68044`。
- 第二 SNI 负载复核：`-stages 20 -hold 5s -server-name alt.deploy.test` 通过（认证 20、echo 50/50、广播 100/100 均 100%，0 错误）。
- 优雅停止：`SIGTERM` 后日志记录 `kratos deployment stopped clients=0 spaces=0 heartbeat_shadow_checks=579 heartbeat_shadow_mismatches=0 space_manager_shadow_checks=1821 space_manager_shadow_mismatches=0`；18443/18081 端口释放，无残留进程。

## 4. 重启与灰度（canary）验证

- 重启动力学部署进程（`19:50:00`），mTLS+SNI `/health` 返回 200。
- 50 连接 / 10s canary ramp 通过：认证 50/50，echo 250/250、广播 500/500 均 100%，0 错误，driver 收尾 `goroutines_after=5 fds=7`。
- 重启后服务端 stats：`server_auth_ok=50`、`auth_err=0`、`echo_err=0`、`bcast_err=0`、`cert_handshakes=51`、`cert_loads=2`、`cert_reload_errors=0`、`heartbeat_shadow_checks=59`、`heartbeat_shadow_mismatches=0`、`space_manager_shadow_checks=160`、`space_manager_shadow_mismatches=0`、`clients=0`、`spaces=1`。
- 再次 `SIGTERM` 优雅停止：`clients=0 spaces=0`、shadow 失配 0；端口释放、无残留进程。

## 5. 阻塞项逐项验证结果

| # | 阻塞项 | 本地 Kratos 部署验证结果 | 仍存边界 |
|---:|---|---|---|
| 1 | 生产/预发长期 shadow 观察 | **本地部署验证通过**：9m+ soak（600 连接）下 heartbeat shadow checks 557/579、mismatches 0、qualified=true；SpaceManager shadow checks 1758/1821、mismatches 0 | 本地 loopback 9 分钟，不是真实生产网络长期运行；不能替代线上更长周期/真实流量观察 |
| 2 | 部署侧 mTLS/SNI 长稳 | **本地部署验证通过**：Kratos 终止 mTLS+双 SNI，9m soak 三档 100% 完成、证书轮换生效（loads 3、errors 0）、无客户端证书/错误 SNI 被拒绝、轮换后新连接正常、优雅停止/重启通过 | 自签证书与本地 Kratos/loopback，非外部 CA/代理/DNS/过期窗口真实部署链；真实部署环境长稳仍需在目标环境复跑 |
| 3 | 正式独立评审签字 | **未关闭（人工项）**：本次为仓库内自动化/本地部署验证记录，未替代独立 reviewer 签字 | 需独立评审人/发布负责人签字 |
| 4 | 生产外部部署与灰度 | **本地部署验证通过**：Kratos 实际部署、健康检查、mTLS/SNI 流量、9m 灰度 soak、canary 50 连接、重启、优雅停止与资源/端口回收均通过 | 本地部署≠外部生产机房/真实业务流量；生产外部部署仍需按发布流程执行并保留线上指标/告警/回滚演练 |
| 5 | 远端 `release.yml` 实际运行 | **已关闭（PASS，历史提交 `8d12b24`）**：修复 release-gate 缺少 `go mod download` 预热模块缓存后，远端 `Release Gate` run `52514471246` 5/5 job success（https://github.com/jiaqinglv/wsx/actions/runs/52514471246） | 仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`；后续正式发布 tag 仍应按发布流程复跑 |

## 6. 远端 `release.yml` 实跑

- 触发方式：推送受控门禁 tag（`v2.1.0-gatecheck-*`）触发远端 `Release Gate` workflow；相关运行记录均挂在该提交 SHA 上。
- 首次及诊断过程发现 release-gate 失败根因：`release.yml` 的 release-gate job 未在 `releasecheck`（内部 `GOPROXY=off`）前预热 Go 模块缓存，fresh runner 上 `go mod verify` 报 `github.com/go-playground/assert/v2@v2.2.0: module lookup disabled by GOPROXY=off`；已在 release.yml 增加 `go mod download` 步骤并提交（`8d12b24`），同时在 releasecheck 失败时输出 check annotation 诊断信息（`c7a5240`）。
- 修复后实跑：`Release Gate` run `52514471246`（head `8d12b24`，https://github.com/jiaqinglv/wsx/actions/runs/52514471246；**仅覆盖历史提交，不代表当前 HEAD `e24faca`**）**5/5 job 全部 success**：`lockgraph`、`coverage`、`leak`、`vulncheck` 及 `release-gate`（`Download Go modules` → `Run releasecheck` → `Full race compatibility regression` → `Full ws_faultinject race regression` → `ws_faultinject race stress - critical concurrent packages`）全部成功；`release-gate` job 完成于 2026-12-29T11:57:41Z。

## 7. 证据与复现

- 驱动报告：`testdata/bench/kratos-deploy-2026-12-29/soak-driver.{json,txt}`、`sni-alt-driver.json`、`restart-driver.json`
- 服务端关键事件与汇总实测值：`soak-server-events.txt`、`restart-server-events.txt`、`summary.txt`（含 sha256 记录）
- 复现要点：Kratos v3 `khttp.NewServer(khttp.Address(...), khttp.Timeout(0), khttp.TLSConfig(tlsConf))` + `kratosadapter.RegisterPath(hs, "/ws", wsSrv)`；`wsx.Server` 使用 `Addr=127.0.0.1:0` 启动内部生命周期/心跳，监听与 TLS 由 Kratos 负责。（**历史方式说明**：2027-01-01 起混合挂载应使用 `StartHandlerOnly`/`MountedServer`，不再绑定 `Addr=127.0.0.1:0` 内部监听，见文首与 [`../kratos_integration.md`](../kratos_integration.md)。）
