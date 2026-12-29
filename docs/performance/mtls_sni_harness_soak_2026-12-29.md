# 部署侧 mTLS/SNI 自动化前置：loadtest harness 本地长稳记录（2026-12-29）

> **证据定位**：本文记录 `scripts/loadtest` 新增 opt-in mTLS/SNI 能力（`-mtls`、`-client-ca`、`-client-cert`/`-client-key`、`-server-name`）后的本地独立进程 soak 结果，是「第一部分缺口 #2 部署侧 mTLS/SNI 长稳」的自动化前置证据。**本记录仅证明本机 loopback 上的 harness/库 TLS 配置与探测链路可运行，不替代部署侧（真实代理/域名/证书链/生产网络与目标主机）的正式签核。**

## 1. 环境

- 日期：2026-12-29
- 主机：Linux amd64，Intel N100（4 核），15GiB 内存
- Go：`go version go1.27.5-X:nodwarf5 linux/amd64`
- OpenSSL：`OpenSSL 4.1.1 1 Dec 2026`
- 网络：单机 loopback `127.0.0.1:18443`
- 配置：原样加载 `example/config.security.json`（`require_tls=true`、`default_accept_auth=false`、严格协议/畸形帧/未认证控制帧拒绝、同步广播基线、`max_connections=10000`），仅通过运行期 flag 注入证书/mTLS/SNI，不修改配置文件。
- 进程模型：独立 `-role server` 与 `-role client` 进程，均使用 `wss`。
- 证书：临时自签 CA + 服务端证书（`SAN=DNS:localhost, IP:127.0.0.1, DNS:mtls.wsx.test`，EKU `serverAuth`）+ 客户端证书（CN `wsx-loadtest-client`，EKU `clientAuth`），均为 P-256。客户端使用 `-server-name mtls.wsx.test` 覆写 SNI/证书校验名；服务端通过 `-mtls -client-ca` 启用 `RequireAndVerifyClientCert`。

### 1.1 临时证书生成（openssl）

```bash
mkdir -p /tmp/wsx-mtls-soak && cd /tmp/wsx-mtls-soak
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout ca.key -out ca.crt -days 2 -subj "/CN=wsx-loadtest-mtls-ca" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign,digitalSignature"

openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout server.key -out server.csr -subj "/CN=mtls.wsx.test"
printf '%s\n' 'basicConstraints=CA:FALSE' 'keyUsage=critical,digitalSignature' \
  'extendedKeyUsage=serverAuth' \
  'subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:mtls.wsx.test' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 2 -extfile server.ext

openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout client.key -out client.csr -subj "/CN=wsx-loadtest-client"
printf '%s\n' 'basicConstraints=CA:FALSE' 'keyUsage=critical,digitalSignature' \
  'extendedKeyUsage=clientAuth' > client.ext
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 2 -extfile client.ext
```

## 2. 实测命令

构建：

```bash
go build -o /tmp/wsx-mtls-soak/loadtest ./scripts/loadtest
```

服务端（独立进程，先启动；`-server-duration 50s` 覆盖客户端两档 ramp/hold/close 后自行优雅退出）：

```bash
/tmp/wsx-mtls-soak/loadtest -role server -profile security \
  -config example/config.security.json \
  -cert /tmp/wsx-mtls-soak/server.crt -key /tmp/wsx-mtls-soak/server.key \
  -mtls -client-ca /tmp/wsx-mtls-soak/ca.crt \
  -listen 127.0.0.1:18443 -server-duration 50s \
  -stats-interval 1s -broadcast-interval 1s \
  -out testdata/bench/preprod-mtls-sni-2026-12-29-stages-50-100-server.json \
  > testdata/bench/preprod-mtls-sni-2026-12-29-stages-50-100-server.txt 2>&1
```

客户端（独立进程，50/100 两档，每档 hold 15s）：

```bash
/tmp/wsx-mtls-soak/loadtest -role client -profile security \
  -config example/config.security.json \
  -cert /tmp/wsx-mtls-soak/server.crt -key /tmp/wsx-mtls-soak/server.key \
  -client-ca /tmp/wsx-mtls-soak/ca.crt \
  -client-cert /tmp/wsx-mtls-soak/client.crt -client-key /tmp/wsx-mtls-soak/client.key \
  -server-name mtls.wsx.test \
  -server-url wss://127.0.0.1:18443/ \
  -mode ramp -stages 50,100 -hold 15s -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 16 \
  -out testdata/bench/preprod-mtls-sni-2026-12-29-stages-50-100-client.json \
  > testdata/bench/preprod-mtls-sni-2026-12-29-stages-50-100-client.txt 2>&1
```

备注：`-profile security` 保持既有约束仍要求 `-cert`/`-key`；客户端同时提供 `-client-ca` 时 RootCAs 以 `-client-ca` 为准，`-cert`/`-key` 仅用于满足该 profile 的既有校验/配置注入语义，客户端 mTLS 身份由 `-client-cert`/`-client-key` 独立提供。

## 3. 结果摘要

- 退出码：server `0`（`stop_reason=duration`，`stop_ms=0`，`stop_err=<nil>`），client `0`。
- 客户端两档均 `status=pass`：
  - 50 档：`connected=50`、`auth_ok=50`、`auth_errors=0`、`ramp_errors=0`、`hold_ms=15001`；`echo_sent=376`/`echo_recv=376`（100.00%）、`bcast_recv=750`/`bcast_expected=750`（100.00%）、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`。
  - 100 档：`connected=100`、`auth_ok=100`、`auth_errors=0`、`ramp_errors=0`、`hold_ms=15000`；`echo_sent=750`/`echo_recv=750`（100.00%）、`bcast_recv=1500`/`bcast_expected=1500`（100.00%）、`echo_errs=0`、`parse_errs=0`、`bcast_errors=0`。
- 服务端：`auth_ok=100`、`auth_errors=0`、`server_echo_errors=0`、`callback_errors=0`、`broadcast_attempts=51`、`broadcast_submitted=51`、`broadcast_errors=0`。
- 客户端收尾：`clients_total=100`、`connect_errors=0`、`auth_send_errors=0`、`callback_errors=0`、`close_ms=6`、`stop_err=<nil>`，最终 `goroutines_after=5`、`fds=7`、`rss_kb=25088`。
- 服务端停止后：`server_stats.Clients=0`、`server_stats.Spaces=0`、`StopRemainingClients=0`，`goroutines_after=5`、`fds=7`、`rss_kb=20320`。

| 观测项 | 50 档 | 100 档 | 收尾/停止后 |
|---|---|---|---|
| echo 完整率 | 376/376 = 100.00% | 750/750 = 100.00% | `echo_errs=0` |
| 广播完整率（client 推导） | 750/750 = 100.00% | 1500/1500 = 100.00% | `bcast_errors=0` |
| 认证/连接错误 | `auth_ok=50`，0 错误 | `auth_ok=100`，0 错误 | `connect_errors=0`、`auth_send_errors=0`、`callback_errors=0` |
| client goroutine 峰值 / after | 156 / 106 | 306 / 206 | after=5 |
| client FD | 57 | 107 | 7 |
| client RSS 峰值 | 25,108 KB | 27,640 KB | `rss_kb=25,088 KB` |
| server goroutine 峰值 / after | 210（全程峰值）/ 5 | 210 / 5 | after=5 |
| server FD（snapshot 峰值）/ after | 109 / 7 | 109 / 7 | 7 |
| server RSS 峰值 / after | 26,012 KB / 20,320 KB | 26,012 KB / 20,320 KB | `rss_kb=20,320 KB` |
| server 广播提交/错误 | 51 / 0（全程） | 51 / 0（全程） | `broadcast_errors=0` |
| server Clients / Spaces | — | — | 0 / 0 |

## 4. 证据文件与 sha256

原始输出归档于 `testdata/bench/`：

| 文件 | sha256 |
|---|---|
| `preprod-mtls-sni-2026-12-29-stages-50-100-server.json` | `5e9ee3955bddb35038f316409719f630f388d97ba2aeba07437e20fbb9dc35fa` |
| `preprod-mtls-sni-2026-12-29-stages-50-100-server.txt` | `6a97c65326670aecbe6934660e6235f198a3011a1cdfa72274af7e66db3394f0` |
| `preprod-mtls-sni-2026-12-29-stages-50-100-client.json` | `a83c6139d9b106bfb2bab24c1ce6c976df12bed37d8282ef053c3c08705b8ff1` |
| `preprod-mtls-sni-2026-12-29-stages-50-100-client.txt` | `23fae4d6ecc7da820707d3acc26da33041c1e821396f219e9389dc36eee94f63` |

## 5. 自动化测试与边界说明

- 新增单测 `scripts/loadtest/mtls_sni_test.go` 覆盖：新 flag 解析与成对/互斥/角色错误分支；`buildClientTLSConfigWithFlags` 的 `-client-ca` 覆盖 RootCAs、SNI、客户端证书与错误路径；`buildServerMTLSConfig` 的证书/CA 错误与成功构造；`setupEnvWithServerTLS` 的 `Server.SetTLSConfig` 成功/失败注入；本地 mTLS+SNI 握手正反例（无客户端证书拒绝、非受信 CA 签发客户端证书拒绝、未设置 `-server-name` 时 IP 主机名校验失败）；`run` 端点错误码与独立 mTLS server/client 端到端运行。
- 包测试覆盖率保持 100.0%（`go test -count=1 -coverprofile=/tmp/lt.cov ./scripts/loadtest && go tool cover -func=/tmp/lt.cov | tail -1`）。
- 本次实现未发现库本身缺陷，未修改 `scripts/loadtest/` 之外代码（除本文档与证据文件）。
- 已知限制：`-mtls` 通过自定义 `tls.Config`（`Server.SetTLSConfig`）注入，不走证书文件热更新；本地 loopback/harness 证据不覆盖真实部署侧代理终止 TLS、证书轮换、外部 DNS/SNI 路由与生产网络条件，正式部署侧签核仍需在目标环境执行。
