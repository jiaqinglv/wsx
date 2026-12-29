# 部署侧 mTLS/SNI 证书轮换长稳自动化 harness 与本地证据（2026-12-29）

> 状态：**本地自动化 harness soak 通过（PASS）**：独立 server/client 进程在 wss mTLS + SNI 下完成 50/100 两档（每档 hold 15s）与 3 次证书文件原子轮换，轮换实际生效 **3/3**，echo/广播 100%、0 错误、清理与资源回落全部通过；证据 `testdata/bench/preprod-mtls-sni-reload-2026-12-29-*`。
>
> **边界声明**：本文仅为本地 loopback 自动化 harness 与内部前置证据，**仍不替代部署侧 long soak/真实证书/代理/过期恢复，部署侧 mTLS/SNI 长稳外部缺口未关闭**。真实 CA/证书链、代理 TLS 终止/透传、DNS/SNI 路由、证书过期窗口、回滚/重启恢复、目标硬件/独立 driver 主机与生产网络仍需部署环境执行并签核。

## 1. 环境与配置

- 日期：2026-12-29；主机：Linux amd64，Intel N100 4 核，15GiB 内存，单机 loopback `127.0.0.1:18458`。
- 工具链：`go version go1.27.5-X:nodwarf5 linux/amd64`、`OpenSSL 4.1.1`、`Python 3.14.10`（脚本仅标准库）。
- 配置基线：`example/config.security.json` 临时副本（严格 JSON，保留全部 security 字段，仅修改 `addr` 并设置 `require_tls=true`、`tls_reload_interval_seconds=2`、`tls_cert_file`/`tls_key_file` 指向临时证书；归档于 [`preprod-mtls-sni-reload-2026-12-29-config.json`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-config.json)）。
- PKI：脚本用 openssl 生成同一 CA 签发的 P-256 证书：服务端两套（CN `mtls.wsx.test`，串号 `1001`/`1002`，SAN `DNS:localhost,IP:127.0.0.1,DNS:mtls.wsx.test`）、客户端证书（CN `wsx-loadtest-client`，串号 `1003`，EKU clientAuth）；服务端 `-mtls -client-ca` 要求并校验客户端证书，客户端 `-server-name mtls.wsx.test`。

## 2. 自动化 harness 接口

脚本：[`.github/scripts/run_mtls_sni_soak.py`](../../.github/scripts/run_mtls_sni_soak.py)（Python3 标准库，无第三方依赖）。

```bash
python3 -m py_compile .github/scripts/run_mtls_sni_soak.py
python3 .github/scripts/run_mtls_sni_soak.py --help
python3 .github/scripts/run_mtls_sni_soak.py --self-test
python3 .github/scripts/run_mtls_sni_soak.py --dry-run

# 2026-12-29 实测命令
python3 .github/scripts/run_mtls_sni_soak.py \
  --port 18458 --stages 50,100 --hold 15s \
  --reload-count 3 --reload-interval 5s \
  --output-dir testdata/bench
```

主要参数：`--port`、`--stages`、`--hold`、`--send-interval`、`--broadcast-interval`、`--stats-interval`、`--ramp-workers`、`--reload-count`、`--reload-interval`、`--reload-start-delay`、`--sni`、`--config`、`--output-dir`、`--output-prefix`、`--server-duration`、`--loadtest-bin`、`--go-bin`、`--allow-reload-not-applied`、`--keep-temp`、`--dry-run`、`--self-test`。

脚本自动：生成 PKI/严格 JSON 配置 → 构建 loadtest → 独立进程启动 server（`-role server -profile security ... -mtls -client-ca ...`）并等待 `SERVER_CONFIG` → 启动 driver（`-role client ... -client-ca -client-cert -client-key -server-name -server-url wss://... -mode ramp -stages 50,100 -hold 15s`）→ 运行期间将第二套证书/私钥原子替换到 server 证书文件路径（并交替回第一套）→ 每次替换后用 Python TLS 探测服务端实际呈现证书串号 → 结束收集 JSON/TXT 并按 `check_loadtest.py` 及补充的 server 清理/Writer/shadow 门禁校验；任一错误或轮换未生效（默认严格门禁）返回非零。

## 3. 实测结果（PASS）

命令输出摘要：

```text
OK: [mtls-sni-reload-driver] all loadtest smoke thresholds passed
OK: [mtls-sni-reload] server auth_ok=100, auth/echo/callback/bcast errors=0, Clients=0, Spaces=0, StopRemainingClients=0, goroutines_after=5, fds=7
OK: [mtls-sni-reload] rotations attempted=3, reload_applied=3, not_applied=0, probe_errors=0
SOAK_PASSED [mtls-sni-reload]: evidence_dir=/data/code/git/ws/testdata/bench
```

Driver（两档全部 `status=pass`，`reason` 为空）：

| 档位 | connected/auth | hold_ms | echo | 广播 | echo_errs / bcast_errors |
|---|---:|---:|---|---|---|
| 50 | 50 / 50 | 15,000 | 375/375 = 100% | 750/750 = 100% | 0 / 0 |
| 100 | 100 / 100 | 15,001 | 750/750 = 100% | 1500/1500 = 100% | 0 / 0 |

收尾：`clients_total=100`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=7`、`stop_err=<nil>`、`stop_reason=""`、`goroutines_after=5`、`fds=7`、`server_clients=0`、`server_spaces=0`。

Server：`duration_ms=60003`、`stop_reason=duration`、`stop_err=<nil>`、`auth_ok=100`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts/submitted=61/61`、`broadcast_errors=0`、`Clients=0`、`Spaces=0`、`StopRemainingClients=0`、`SpaceBroadcastQueueFull/Failed=0`、`BudgetAnomalies=0`、`ForceSettledEntries=0`、`HeartbeatShadowMismatches=0`、`SpaceManagerShadowMismatches=0`、Writer 池 `WriteErrors=WriteCloseErrors=ForceClosed=DrainTimeouts=PendingClients=OverflowWorkers=0`；goroutine `peak=210 / after=5`，FD `peak=109 / after=7`，RSS `peak=27,520KB`。

证书轮换（3 次全部生效；每次替换耗时约 0.31–1.06ms，探测 TLSv1.3）：

| # | 驱动启动后 | 目标套件 | 期望串号 | 观测串号 | 实际生效 |
|---:|---:|---|---:|---:|---|
| 基线 | — | server1 | 1001 | 1001 | — |
| 1 | 2.035s | server2 | 1002 | 1002 | 是 |
| 2 | 7.035s | server1（交替） | 1001 | 1001 | 是 |
| 3 | 12.036s | server2 | 1002 | 1002 | 是 |

汇总：`rotations_attempted=3`、`rotations_applied=3`、`rotations_not_applied=0`、`probe_errors=0`、`reload_failure_detected=false`。

## 4. 问题发现与修复

首次执行同一脚本时轮换实际生效 0/3（旧证据已被本次修复后重跑覆盖）：根因是 `scripts/loadtest` 的 `-mtls` 通过 `Server.SetTLSConfig` 注入自定义 `tls.Config`（静态 `Certificates`），而库内 `shouldWatchTLSCert` 在自定义配置存在时不启动文件 watcher、`ReloadTLSCert` 按既有契约返回冲突；该行为由现有库测试锁定（`tls_mtls_sni_test.go`/`tls_reload_test.go`），不应改变默认语义。

修复（2026-12-29，`scripts/loadtest/main.go` `buildServerMTLSConfig`）：保留 `ClientCAs`/`RequireAndVerifyClientCert`/初始 `Certificates` 契约，同时为 mTLS `tls.Config` 设置 `GetCertificate` 动态回调，每次新握手按文件重新加载 `cert/key`（已有连接不受影响；文件缺失/损坏时返回错误由 TLS 握手 fail-closed），从而在自定义 mTLS 配置下支持证书文件原子替换热更新。新增单测 `TestBuildServerMTLSConfigDynamicCertificateReload` 覆盖首次加载成功与运行期文件缺失失败路径，`scripts/loadtest` 覆盖率保持 100%。仍保留库级契约：自定义 `tls.Config` 下不启动内置文件 watcher、`ReloadTLSCert` 返回冲突；生产 mTLS + 热更新需采用同类自定义 `GetCertificate`/证书管理方案。

## 5. 证据文件与 sha256

证据位于 `testdata/bench/`（清单见 [`preprod-mtls-sni-reload-2026-12-29-sha256.txt`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-sha256.txt)）：

| 文件 | sha256 |
|---|---|
| [`preprod-mtls-sni-reload-2026-12-29-server.json`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-server.json) | `99e742f2e3abd0f7b7bdea945e28de36c31f28ab2b2ed6ae3671abdf5892359c` |
| [`preprod-mtls-sni-reload-2026-12-29-server.txt`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-server.txt) | `a99eedff5c095fbabfc8aece27a530a8ac5919761e9743c1394eb3f8427bbf3b` |
| [`preprod-mtls-sni-reload-2026-12-29-driver.json`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-driver.json) | `a06ac40aaa807ae7a92c905f232ad47db553a041150413d406b6e9dc9ae1103d` |
| [`preprod-mtls-sni-reload-2026-12-29-driver.txt`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-driver.txt) | `62460d51bc3fd00f15f67fc4e503fd9e5d66b6c19eb3d9fff12f3bb6bf3254e2` |
| [`preprod-mtls-sni-reload-2026-12-29-rotations.json`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-rotations.json) | `d2f4a2aee0b9e1fe59024da4cc0d2dd93ff216df867c3ce6290af7139580cd16` |
| [`preprod-mtls-sni-reload-2026-12-29-config.json`](../../testdata/bench/preprod-mtls-sni-reload-2026-12-29-config.json) | `7f55523584f8dc7ea7d877b690df163ab688abae37853cee3d82df876027cb0b` |

## 6. 与既有证据关系和未关闭缺口

- 与 [`mtls_sni_harness_soak_2026-12-29.md`](mtls_sni_harness_soak_2026-12-29.md)（无轮换 50/100 soak）和库级 `tls_mtls_sni_test.go`/`tls_reload_test.go` 互补；不能替代部署侧长稳。
- **外部缺口仍未关闭**：部署侧真实证书链/代理 TLS 终止或透传、DNS/SNI 路由、证书过期窗口、回滚/重启恢复、目标硬件/独立 driver 主机、长时间生产网络观测与独立签核均未完成；本地 50/100 档 15s hold 证据不得表述为部署侧签核通过。
