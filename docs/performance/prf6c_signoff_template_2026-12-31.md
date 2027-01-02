# PRF-6c 独立签核与证据归档模板（2026-12-31）

> **状态：模板 / 待外部签核 / 未完成（TEMPLATE ONLY — PENDING EXTERNAL SIGN-OFF）。** 本文仅提供独立 driver 主机、真实网络、TLS/Nginx 与目标硬件的签核清单、命令与证据归档模板（2027-01-01 修订已补 §4.6 生产/预发长期 shadow 与灰度放量执行清单/指标/判定/回滚/归档，全部保持未完成/待外部签核/NOT EXECUTED）；**不包含任何 PASS 结论、外部签名或实测结果，不得填写为已完成/已签核**。所有签核栏在外部环境实跑并归档原始证据前必须保持“待填/待外部签核/未完成”。本文不改变既有 SLO 数值承诺与阈值冻结口径（见 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §8）；N100 本地 loopback 证据边界见 [`../design/evidence_boundaries_2026-12-29.md`](../design/evidence_boundaries_2026-12-29.md)。
>
> - 日期：2026-12-31；对应整改方案 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) PRF-6c（PF-14 签核/文档部分）；剩余项处置（外部环境 NOT EXECUTED）见 [`remaining_items_disposition_2026-12-31.md`](remaining_items_disposition_2026-12-31.md)
> - 关联：性能审查 [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)（PF-13/PF-14）、SLO 定案 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)（§4/§5/§6/§8/§9）、默认化决策 [`prf2_defaultization_decision_2026-12-31.md`](prf2_defaultization_decision_2026-12-31.md)、loadtest 使用说明 [`../../scripts/loadtest/README.md`](../../scripts/loadtest/README.md)、本地灰度/长稳记录 [`../design/release_signoff_preprod_gray_soak_2026-12-28.md`](../design/release_signoff_preprod_gray_soak_2026-12-28.md)

## 0. 当前签核状态（不得伪造）

| 签核对象 | 当前状态 | 说明 |
|---|---|---|
| 独立 driver 主机（与 server 物理/主机隔离） | **待外部签核 / 未完成** | 现有证据均为同机本地 loopback（含独立进程）；无独立 driver 主机记录 |
| 真实网络链路（非 loopback，含 RTT/丢包/多跳） | **待外部签核 / 未完成** | 未在真实跨主机网络复测 |
| TLS / mTLS / SNI / Nginx 反向代理部署链路 | **待外部签核 / 未完成** | 仅有本地自签证书 loopback 与本地 harness soak；部署侧代理/证书轮换/过期窗口未验证 |
| 目标硬件（生产规格 CPU/内存/网卡/内核/Go 版本） | **待外部签核 / 未完成** | 仅有 N100 4 核本地基线；目标硬件指纹未登记 |
| 独立外部评审与签字（Tier C/对外 SLA） | **待外部签核 / 未完成** | 本模板不构成评审或签字；N100 口径仅为内部验收/观测基线 |
| 生产长期 shadow / 生产灰度放量 | **待外部签核 / 未完成** | 心跳 index/shadow、SpaceManager shadow、版本 shadow 均缺生产长期数据 |

## 1. 签核角色与窗口登记（全部待填）

| 字段 | 内容（待填） |
|---|---|
| 变更/版本 commit、镜像/构建 hash | 待填 |
| 被测服务版本（tag/分支） | 待填 |
| 独立 driver 主机负责人 | 待填 |
| 服务端/目标硬件负责人 | 待填 |
| 网络/代理（Nginx）负责人 | 待填 |
| 独立评审人（external reviewer） | 待填 |
| 发布/签核负责人 | 待填 |
| 签核窗口（开始/结束 UTC） | 待填 |
| 结论（GO / NO-GO / 条件通过） | **待外部签核**（不得预填 PASS） |
| 风险接受范围与回滚责任人 | 待填 |

## 2. 硬件与软件指纹登记表（实跑前必须填写并存档）

> 证据必须带硬件指纹；缺失任一字段的结果不得作为门禁/签核证据。敏感主机名/IP 可在归档中做脱敏占位，但需保留可复核的型号/规格与哈希。

### 2.1 独立 driver 主机

| 字段 | 记录（待填） |
|---|---|
| 主机标识（脱敏占位） | 待填 |
| 操作系统/发行版/内核版本（`uname -a`） | 待填 |
| CPU 型号/物理核/逻辑核（`lscpu`） | 待填 |
| 内存总量/可用量（`free -h`、cgroup 限额） | 待填 |
| 网卡型号/速率/驱动（`ethtool`/`ip -s link`） | 待填 |
| 与 server 的拓扑（同机/同宿主/跨主机/跨机架、RTT、丢包） | 待填；**必须为非 loopback**用于外部签核 |
| 文件描述符/进程上限（`ulimit -n`、`sysctl` 关键项） | 待填 |
| Go 版本与构建参数（`go version`、`go env GOMAXPROCS`、`GOGC`） | 待填 |
| driver 运行时限制（GOMAXPROCS、内存上限、`-max-goroutines`） | 待填 |

### 2.2 目标 server 主机

| 字段 | 记录（待填） |
|---|---|
| 主机标识（脱敏占位） | 待填 |
| 操作系统/内核（`uname -a`） | 待填 |
| CPU 型号/核数、NUMA | 待填 |
| 内存总量、cgroup/容器限额 | 待填 |
| 网卡型号/速率/队列 | 待填 |
| Go 版本、`GOMAXPROCS`、`GOGC` | 待填 |
| 启动配置文件名与内容 hash（如 `example/config.performance.json` + 覆盖项） | 待填 |
| 生效性能形态（`heartbeat_scan_mode`、`server_clients_shards`、`space_broadcast_async_enabled`、`writer_pool_enabled/workers`、`shared_payload_single_charge`、`log_sample_enabled`、`callback_control_enabled`） | 待填 |
| TLS 证书/CA 指纹（SHA-256）、有效期、SNI 列表 | 待填（使用测试/预发证书，不记录私钥内容） |
| Nginx/代理版本、配置 hash、worker 数、上游超时/缓冲/`proxy_buffering` 等关键配置 | 待填 |
| 监控采集方式（metricsadmin/Prometheus 抓取端点、周期）与开关 `writer_pool_metrics`/`broadcast_metrics`/`callback_metrics`（前两者 nil 默认开启；`callback_metrics` nil 默认关闭、仅显式 true 合并） | 待填 |

### 2.3 采集工具与环境指纹

| 字段 | 记录（待填） |
|---|---|
| `scripts/loadtest` 构建 commit/版本 | 待填 |
| 校验脚本 `.github/scripts/check_loadtest.py` 版本/commit | 待填 |
| 基准/压测脚本清单与校验和 | 待填 |
| 时区/时钟同步（NTP）状态 | 待填 |
| 干扰控制（是否与其他负载同机、CPU 频率/节能模式、后台任务） | 待填 |

## 3. 签名场景矩阵（每格实跑后填状态，未跑保持“未完成”）

| 场景 | driver 拓扑 | 传输/代理 | 目标硬件 | 状态 |
|---|---|---|---|---|
| 默认路径 smoke（per-conn/legacy/sync broadcast/单分片） | 同机独立进程 | ws loopback | N100（本地历史） | 仅本地历史，**待独立 driver/目标硬件复测** |
| 默认 vs 池路径 1k/10k/20k 对照（Tier A/B/C 口径） | **独立 driver 主机** | ws 真实网络 | **目标硬件** | **未完成 / 待外部签核** |
| 50k 容量/长稳 soak（30m/1h，pool4，Tier D 仅容量证据） | **独立 driver 主机** | ws 真实网络 | **目标硬件** | 本地 loopback 30m/1h 已有；独立环境 **未完成** |
| 慢消费者矩阵 0/1/5/10% × workers 1/4/8/16 | **独立 driver 主机** | ws 真实网络 | **目标硬件** | 本地矩阵脚本仅 loopback 的 pool 16/16 与 both/perconn 对照历史；独立环境改用 §4.5 的 loadtest 独立命令，**未完成** |
| TLS / wss | **独立 driver 主机** | 真实证书（非自签 loopback） | **目标硬件** | **未完成 / 待外部签核** |
| mTLS + SNI（含证书轮换/失败保旧/过期窗口） | **独立 driver 主机** | 目标 TLS 终止（Nginx 或直连） | **目标硬件** | 本地 harness 历史；部署侧 **未完成** |
| Nginx 反向代理（含 WebSocket Upgrade、超时/缓冲、负载均衡） | **独立 driver 主机** | Nginx → 目标 server | **目标硬件** | **未完成 / 待外部签核** |
| 生产长期 shadow（心跳 index/shadow、SpaceManager/版本 shadow 零失配） | 生产/预发与真实流量 | 生产链路 | **目标硬件** | **未完成 / 待外部签核**（清单/字段/判定/归档/回滚见 §4.6） |
| 生产灰度放量（分级放量、观察门禁与回滚演练） | 生产/预发与真实流量 | 生产链路 | **目标硬件** | **未完成 / 待外部签核**（步骤与门禁见 §4.6.5/§4.6.6） |

## 4. 执行命令模板（外部环境按实际地址/参数填写后执行）

> 以下命令为基于仓库现有 harness 的模板（参见 [`../../scripts/loadtest/README.md`](../../scripts/loadtest/README.md) 与 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §5）；执行前请记录 §2 指纹并把原始输出保存到 §5 归档目录。命令统一使用 shell 变量（`$ARCHIVE_DIR`、`$SERVER_ADDR`、`$SERVER_URL` 等），按 §4.1 设置并 export；**跨主机时在每个主机分别设置同名变量**。server 与 driver 命令块按主机拆分，禁止在 driver 主机或同一 bash 块跨主机执行 `kill`；server 主机启动时记录 PID，由 server 主机显式停止并把退出码写入 `.rc`。不得把模板命令写成已执行结果。

### 4.1 构建与基线记录（先在各主机设置 shell 变量与指纹）

> **ARCHIVE_DIR/跨主机**：server、driver、Nginx 主机需能读写同一共享归档目录（NFS/SMB 等），或各主机先写入本地临时目录，再把 server/Nginx 的原始输出、PID、`.rc`、日志回传（rsync/scp）到最终 `$ARCHIVE_DIR` 后再生成 §5 的 `manifest.sha256`。只在某一主机设置 `$ARCHIVE_DIR` 而假定其他主机可见，会导致产物缺失/校验失败。执行过的命令原样记录到 `$ARCHIVE_DIR/commands.sh`。

```bash
set -euo pipefail
# 必填：证据归档目录、目标环境地址与当前主机角色；禁止用 loopback 地址做外部签核
export ARCHIVE_DIR="${ARCHIVE_DIR:?set ARCHIVE_DIR to the shared/returned evidence archive directory}"
export SERVER_ADDR="${SERVER_ADDR:?set SERVER_ADDR (listen address on target server)}"
export SERVER_URL="${SERVER_URL:?set SERVER_URL (ws:// real-network endpoint)}"
export HOST_ROLE="${HOST_ROLE:?set HOST_ROLE to driver|server|nginx on the host running this block}"
mkdir -p "$ARCHIVE_DIR/environment"
```

**指纹采集（driver / server 主机分别执行；保存为 `environment/${HOST_ROLE}-fingerprint.txt`）**

```bash
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${HOST_ROLE:?}"
mkdir -p "$ARCHIVE_DIR/environment"
FP="$ARCHIVE_DIR/environment/${HOST_ROLE}-fingerprint.txt"
NIC="${NIC:-eth0}"
{
  echo "## date_utc"; date -u
  echo "## uname"; uname -a
  echo "## lscpu"; lscpu
  echo "## free"; free -h
  echo "## ip_s_link"; ip -s link
  echo "## nic_driver"; ethtool -i "$NIC" 2>&1 || true
  echo "## nic_channels"; ethtool -l "$NIC" 2>&1 || true
  echo "## nic_rings"; ethtool -g "$NIC" 2>&1 || true
  echo "## sysctl"; sysctl net.core.somaxconn net.core.netdev_max_backlog net.ipv4.tcp_max_syn_backlog net.ipv4.ip_local_port_range net.ipv4.tcp_tw_reuse net.ipv4.tcp_fin_timeout net.core.rmem_max net.core.wmem_max fs.file-max fs.nr_open 2>&1 || true
  echo "## ulimit_n"; ulimit -n
  echo "## go"; go version; go env GOMAXPROCS GOGC
  echo "## git_head"; git rev-parse HEAD
  echo "## git_status_porcelain"; git status --porcelain
  echo "## git_diff_sha256"; git diff | sha256sum
} > "$FP"
```

**commit / 工作树 / 构建与二进制 hash（driver 与 server 主机分别执行同一 commit 构建并比对二进制 sha256）**

```bash
set -euo pipefail
: "${ARCHIVE_DIR:?}"
git rev-parse HEAD > "$ARCHIVE_DIR/environment/commit.txt"
git status --porcelain > "$ARCHIVE_DIR/environment/git-status-porcelain.txt"
git diff | sha256sum > "$ARCHIVE_DIR/environment/git-diff.sha256"
go build -o /tmp/wsx-loadtest ./scripts/loadtest
sha256sum /tmp/wsx-loadtest | tee "$ARCHIVE_DIR/environment/loadtest.sha256"
```

**TLS 证书 SHA-256/有效期与 Nginx 配置 hash 采集（TLS/mTLS/Nginx 场景在 server/Nginx 主机执行；先按 §4.4 设置 `$SERVER_CERT`/`$CLIENT_CA`/`$CLIENT_CERT` 等变量；只记录证书公钥信息，禁止记录 `$SERVER_KEY` / `$CLIENT_KEY` 私钥内容）**

```bash
set -euo pipefail
: "${ARCHIVE_DIR:?}"
CERT_OUT="$ARCHIVE_DIR/environment/cert-fingerprints.txt"
: > "$CERT_OUT"
if [ -n "${SERVER_CERT:-}" ]; then
  {
    echo "## server_cert_file_sha256"; sha256sum "$SERVER_CERT"
    echo "## server_cert_x509"; openssl x509 -in "$SERVER_CERT" -noout -subject -issuer -serial -dates -fingerprint -sha256
  } >> "$CERT_OUT"
fi
if [ -n "${CLIENT_CA:-}" ]; then
  {
    echo "## client_ca_file_sha256"; sha256sum "$CLIENT_CA"
    echo "## client_ca_x509"; openssl x509 -in "$CLIENT_CA" -noout -subject -issuer -serial -dates -fingerprint -sha256
  } >> "$CERT_OUT"
fi
if [ -n "${CLIENT_CERT:-}" ]; then
  {
    echo "## client_cert_file_sha256"; sha256sum "$CLIENT_CERT"
    echo "## client_cert_x509"; openssl x509 -in "$CLIENT_CERT" -noout -subject -issuer -serial -dates -fingerprint -sha256
  } >> "$CERT_OUT"
fi
```

```bash
# 【Nginx 主机】记录 Nginx 版本/生效配置 hash 与关键指令（无 Nginx 环境跳过）
set -euo pipefail
: "${ARCHIVE_DIR:?}"
if command -v nginx >/dev/null 2>&1; then
  nginx -v > "$ARCHIVE_DIR/environment/nginx-version.txt" 2>&1 || true
  nginx -T > "$ARCHIVE_DIR/environment/nginx-effective-config.txt" 2>&1 || true
  sha256sum "$ARCHIVE_DIR/environment/nginx-effective-config.txt" > "$ARCHIVE_DIR/environment/nginx-config.sha256"
  grep -nE 'worker_processes|worker_connections|proxy_(read|send|connect)_timeout|proxy_buffering|proxy_http_version|proxy_set_header[[:space:]]+(Upgrade|Connection)|upstream|server[[:space:]].*:[0-9]+|ssl_protocols|ssl_certificate|listen ' \
    "$ARCHIVE_DIR/environment/nginx-effective-config.txt" > "$ARCHIVE_DIR/environment/nginx-key-config.txt" || true
fi
```

**server 启动包装脚本（在 server 主机创建；记录真实 PID 并在退出后写入 server rc，避免跨 shell/跨主机无法 `wait` 取退出码）**

```bash
# 【server 主机】创建 run-server.sh
set -euo pipefail
: "${ARCHIVE_DIR:?}"
cat > "$ARCHIVE_DIR/run-server.sh" <<'EOF'
#!/usr/bin/env bash
set -u
if [ "$#" -lt 4 ]; then
  echo "usage: run-server.sh <pid-file> <rc-file> <stdout-file> <cmd> [args...]" >&2
  exit 2
fi
pidfile="$1"; rcfile="$2"; outfile="$3"; shift 3
"$@" >"$outfile" 2>&1 &
child=$!
printf '%s\n' "$child" > "$pidfile"
wait "$child"
rc=$?
printf '%s\n' "$rc" > "$rcfile"
exit "$rc"
EOF
chmod +x "$ARCHIVE_DIR/run-server.sh"
```

### 4.2 独立 driver / 真实网络：perconn 默认路径 vs pool4 两套 server+driver 对照

> **拓扑/参数约束**：server 与 driver 分别在不同主机执行各自代码块，禁止在同一 bash 块中启动 server 后再 driver，或跨主机 `kill`。`-write-model` / `-write-workers` **只在 server 侧生效**；client 角色即使传入也仅影响报告/配置元数据、不改变服务端写模型（README 说明），因此 driver 命令不传写模型参数。两套对照统一 `-server-duration 0`（server 运行到显式停止；历史模板的 180s 固定时长可能在 driver hold 中提前停机），由 server 主机记录 PID、显式停止并保存 server rc。driver 用 `timeout` 包裹并保存真实 rc；`SOURCE_IPS` 可选，只能填 driver 主机真实非 loopback 源 IP。

#### 4.2.1 perconn 默认路径对照

```bash
# 【server 主机】启动 perconn 默认路径 server（-server-duration 0；记录 PID，退出写 server rc）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_ADDR:?}"
mkdir -p "$ARCHIVE_DIR/ramp-perconn"
nohup bash "$ARCHIVE_DIR/run-server.sh" \
  "$ARCHIVE_DIR/ramp-perconn/server.pid" \
  "$ARCHIVE_DIR/ramp-perconn/server.rc" \
  "$ARCHIVE_DIR/ramp-perconn/server.txt" \
  /tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen "$SERVER_ADDR" -server-duration 0 \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model perconn \
  -out "$ARCHIVE_DIR/ramp-perconn/server.json" \
  > "$ARCHIVE_DIR/ramp-perconn/server-launcher.txt" 2>&1 &
for i in $(seq 1 60); do
  grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/ramp-perconn/server.txt" 2>/dev/null && break
  sleep 1
done
grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/ramp-perconn/server.txt"
```

```bash
# 【独立 driver 主机】perconn 对照（SERVER_URL 必须是非 loopback 真实地址）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_URL:?}"
mkdir -p "$ARCHIVE_DIR/ramp-perconn"
SRC_ARGS=()
if [ -n "${SOURCE_IPS:-}" ]; then SRC_ARGS+=(-source-ips "$SOURCE_IPS"); fi
set +e
timeout --signal=INT --kill-after=30s "${DRIVER_TIMEOUT:-20m}" \
  /tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url "$SERVER_URL" \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -stagger-echo=true \
  "${SRC_ARGS[@]}" \
  -out "$ARCHIVE_DIR/ramp-perconn/driver.json" \
  > "$ARCHIVE_DIR/ramp-perconn/driver.txt" 2>&1
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/ramp-perconn/driver.rc"
```

```bash
# 【独立 driver 主机】校验 perconn driver 报告（真实 rc + 收尾资源参数）
set -euo pipefail
: "${ARCHIVE_DIR:?}"
: "${MAX_GOROUTINES_PEAK:?set MAX_GOROUTINES_PEAK from §2 fingerprint/plan}"
: "${MAX_RSS_PEAK_KB:?set MAX_RSS_PEAK_KB from §2 fingerprint/plan}"
: "${MAX_GOROUTINES_AFTER_SLACK:?set MAX_GOROUTINES_AFTER_SLACK}"
: "${MAX_FDS_AFTER:?set MAX_FDS_AFTER}"
rc=$(cat "$ARCHIVE_DIR/ramp-perconn/driver.rc")
set +e
python3 .github/scripts/check_loadtest.py --kind ramp --role client \
  --report "$ARCHIVE_DIR/ramp-perconn/driver.json" --rc "$rc" \
  --label signoff-ramp-perconn \
  --expected-stages 10000,20000 \
  --min-completeness 99.9 \
  --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
  --max-rss-peak-kb "$MAX_RSS_PEAK_KB" \
  --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
  --max-fds-after "$MAX_FDS_AFTER" \
  > "$ARCHIVE_DIR/ramp-perconn/check_loadtest.txt" 2>&1
check_rc=$?
set -e
printf '%s\n' "$check_rc" > "$ARCHIVE_DIR/ramp-perconn/check_loadtest.rc"
cat "$ARCHIVE_DIR/ramp-perconn/check_loadtest.txt"
```

```bash
# 【server 主机】perconn 对照结束：显式停止 server 并读取/校验 server rc
set -euo pipefail
: "${ARCHIVE_DIR:?}"
pid=$(cat "$ARCHIVE_DIR/ramp-perconn/server.pid")
if kill -0 "$pid" 2>/dev/null; then kill -INT "$pid"; fi
for i in $(seq 1 90); do
  [ -f "$ARCHIVE_DIR/ramp-perconn/server.rc" ] && break
  sleep 1
done
[ -f "$ARCHIVE_DIR/ramp-perconn/server.rc" ]
srv_rc=$(cat "$ARCHIVE_DIR/ramp-perconn/server.rc")
printf 'perconn server rc=%s\n' "$srv_rc"
test "$srv_rc" -eq 0
```

#### 4.2.2 pool4 对照

```bash
# 【server 主机】启动 pool4 server（write-model/write-workers 只在 server 侧生效）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_ADDR:?}"
mkdir -p "$ARCHIVE_DIR/ramp-pool4"
nohup bash "$ARCHIVE_DIR/run-server.sh" \
  "$ARCHIVE_DIR/ramp-pool4/server.pid" \
  "$ARCHIVE_DIR/ramp-pool4/server.rc" \
  "$ARCHIVE_DIR/ramp-pool4/server.txt" \
  /tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen "$SERVER_ADDR" -server-duration 0 \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out "$ARCHIVE_DIR/ramp-pool4/server.json" \
  > "$ARCHIVE_DIR/ramp-pool4/server-launcher.txt" 2>&1 &
for i in $(seq 1 60); do
  grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/ramp-pool4/server.txt" 2>/dev/null && break
  sleep 1
done
grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/ramp-pool4/server.txt"
```

```bash
# 【独立 driver 主机】pool4 对照 driver（不传 write-model/write-workers）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_URL:?}"
mkdir -p "$ARCHIVE_DIR/ramp-pool4"
SRC_ARGS=()
if [ -n "${SOURCE_IPS:-}" ]; then SRC_ARGS+=(-source-ips "$SOURCE_IPS"); fi
set +e
timeout --signal=INT --kill-after=30s "${DRIVER_TIMEOUT:-20m}" \
  /tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url "$SERVER_URL" \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -stagger-echo=true \
  "${SRC_ARGS[@]}" \
  -out "$ARCHIVE_DIR/ramp-pool4/driver.json" \
  > "$ARCHIVE_DIR/ramp-pool4/driver.txt" 2>&1
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/ramp-pool4/driver.rc"
```

```bash
# 【独立 driver 主机】校验 pool4 driver 报告
set -euo pipefail
: "${ARCHIVE_DIR:?}"
: "${MAX_GOROUTINES_PEAK:?}"
: "${MAX_RSS_PEAK_KB:?}"
: "${MAX_GOROUTINES_AFTER_SLACK:?}"
: "${MAX_FDS_AFTER:?}"
rc=$(cat "$ARCHIVE_DIR/ramp-pool4/driver.rc")
set +e
python3 .github/scripts/check_loadtest.py --kind ramp --role client \
  --report "$ARCHIVE_DIR/ramp-pool4/driver.json" --rc "$rc" \
  --label signoff-ramp-pool4 \
  --expected-stages 10000,20000 \
  --min-completeness 99.9 \
  --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
  --max-rss-peak-kb "$MAX_RSS_PEAK_KB" \
  --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
  --max-fds-after "$MAX_FDS_AFTER" \
  > "$ARCHIVE_DIR/ramp-pool4/check_loadtest.txt" 2>&1
check_rc=$?
set -e
printf '%s\n' "$check_rc" > "$ARCHIVE_DIR/ramp-pool4/check_loadtest.rc"
cat "$ARCHIVE_DIR/ramp-pool4/check_loadtest.txt"
```

```bash
# 【server 主机】pool4 对照结束：显式停止 server 并读取/校验 server rc
set -euo pipefail
: "${ARCHIVE_DIR:?}"
pid=$(cat "$ARCHIVE_DIR/ramp-pool4/server.pid")
if kill -0 "$pid" 2>/dev/null; then kill -INT "$pid"; fi
for i in $(seq 1 90); do
  [ -f "$ARCHIVE_DIR/ramp-pool4/server.rc" ] && break
  sleep 1
done
[ -f "$ARCHIVE_DIR/ramp-pool4/server.rc" ]
srv_rc=$(cat "$ARCHIVE_DIR/ramp-pool4/server.rc")
printf 'pool4 server rc=%s\n' "$srv_rc"
test "$srv_rc" -eq 0
```

**server 报告校验说明**：`check_loadtest.py --role server` 已支持 server-only 报告校验（`report.role=server` 与 `server` 对象；校验 `stop_reason/stop_err`、`auth_errors/server_echo_errors/callback_errors/broadcast_errors`、`server_stats` 清理/写池清零字段及 `server.resources` 的 goroutine/RSS/alloc/FD 回落；`--kind` 可省略，`--max-goroutines-peak` 必填，可传 `--max-rss-peak-kb`/`--max-total-alloc-kb`/`--max-goroutines-after-slack`/`--max-fds-after`）。命令示例（在 server 主机收到 `server.rc` 后执行，或按归档目录读取）：

```bash
set -euo pipefail
rc=$(cat "$ARCHIVE_DIR/ramp-pool4/server.rc")
set +e
python3 .github/scripts/check_loadtest.py --role server \
  --report "$ARCHIVE_DIR/ramp-pool4/server.json" --rc "$rc" \
  --label signoff-ramp-pool4-server \
  --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
  --max-rss-peak-kb "$MAX_RSS_PEAK_KB" \
  --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
  --max-fds-after "$MAX_FDS_AFTER" \
  > "$ARCHIVE_DIR/ramp-pool4/check_loadtest-server.txt" 2>&1
check_rc=$?
set -e
printf '%s\n' "$check_rc" > "$ARCHIVE_DIR/ramp-pool4/check_loadtest-server.rc"
cat "$ARCHIVE_DIR/ramp-pool4/check_loadtest-server.txt"
test "$check_rc" -eq 0
```

另按 §5 清单人工核对 `server.write_model` / `server.write_pool_workers`（perconn 对照为 `perconn`、pool4 对照为 `pool`/`4`）并写入 `summary.md`；不得以 driver-only 校验替代 server 报告校验。

### 4.3 50k 容量 / 长稳 soak（独立环境，30m/1h 由执行方确认窗口）

> 固定 `-server-duration 0`，driver 结束并排空后在 server 主机显式 `SIGINT` 停止并保存 server rc。**窗口/复测口径**：30m 与 1h 为两个独立窗口（登记起止 UTC 与无饱和复测窗口，覆盖 ramp+settle+hold+driver drain 后才停止 server）；任一硬门禁失败、配置/代码/硬件变更或资源趋势异常时保留失败原始 artifact 与退出码并重跑对应窗口，不复用旧 PASS；固定时长（历史记录中的固定 `-server-duration`）可能提前停机，不再作为当前模板形态。

```bash
# 【server 主机】启动 50k soak server（-server-duration 0；记录 PID，退出写 server rc）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_ADDR:?}"
mkdir -p "$ARCHIVE_DIR/soak"
nohup bash "$ARCHIVE_DIR/run-server.sh" \
  "$ARCHIVE_DIR/soak/server.pid" \
  "$ARCHIVE_DIR/soak/server.rc" \
  "$ARCHIVE_DIR/soak/server.txt" \
  /tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen "$SERVER_ADDR" -server-duration 0 \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out "$ARCHIVE_DIR/soak/server.json" \
  > "$ARCHIVE_DIR/soak/server-launcher.txt" 2>&1 &
for i in $(seq 1 60); do
  grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/soak/server.txt" 2>/dev/null && break
  sleep 1
done
grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/soak/server.txt"
```

```bash
# 【独立 driver 主机】50k soak driver（SOAK_HOLD 取 30m 或 1h；真实网络 SERVER_URL）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_URL:?}"
mkdir -p "$ARCHIVE_DIR/soak"
SOAK_HOLD="${SOAK_HOLD:-60m}"
SRC_ARGS=()
if [ -n "${SOURCE_IPS:-}" ]; then SRC_ARGS+=(-source-ips "$SOURCE_IPS"); fi
set +e
timeout --signal=INT --kill-after=30s "${SOAK_TIMEOUT:-90m}" \
  /tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url "$SERVER_URL" \
  -mode ramp -stages 50000 -hold "$SOAK_HOLD" \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -max-goroutines 300000 \
  "${SRC_ARGS[@]}" \
  -out "$ARCHIVE_DIR/soak/driver.json" \
  > "$ARCHIVE_DIR/soak/driver.txt" 2>&1
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/soak/driver.rc"
```

```bash
# 【独立 driver 主机】校验 50k driver 报告（真实 rc + 收尾资源参数）
set -euo pipefail
: "${ARCHIVE_DIR:?}"
: "${MAX_GOROUTINES_PEAK:?}"
: "${MAX_RSS_PEAK_KB:?}"
: "${MAX_GOROUTINES_AFTER_SLACK:?}"
: "${MAX_FDS_AFTER:?}"
rc=$(cat "$ARCHIVE_DIR/soak/driver.rc")
set +e
python3 .github/scripts/check_loadtest.py --kind ramp --role client \
  --report "$ARCHIVE_DIR/soak/driver.json" --rc "$rc" \
  --label signoff-soak-50k \
  --expected-stages 50000 \
  --min-completeness 99.9 \
  --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
  --max-rss-peak-kb "$MAX_RSS_PEAK_KB" \
  --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
  --max-fds-after "$MAX_FDS_AFTER" \
  > "$ARCHIVE_DIR/soak/check_loadtest.txt" 2>&1
check_rc=$?
set -e
printf '%s\n' "$check_rc" > "$ARCHIVE_DIR/soak/check_loadtest.rc"
cat "$ARCHIVE_DIR/soak/check_loadtest.txt"
```

```bash
# 【server 主机】driver 完成并排空后显式停止 soak server 并校验 server rc
set -euo pipefail
: "${ARCHIVE_DIR:?}"
pid=$(cat "$ARCHIVE_DIR/soak/server.pid")
if kill -0 "$pid" 2>/dev/null; then kill -INT "$pid"; fi
for i in $(seq 1 90); do
  [ -f "$ARCHIVE_DIR/soak/server.rc" ] && break
  sleep 1
done
[ -f "$ARCHIVE_DIR/soak/server.rc" ]
srv_rc=$(cat "$ARCHIVE_DIR/soak/server.rc")
printf 'soak server rc=%s\n' "$srv_rc"
test "$srv_rc" -eq 0
```

> **server 报告校验**：按 §4.2 的 `check_loadtest.py --role server` 命令校验 `server.json`（读取 `server.rc` 作为 `--rc`，带 `--max-goroutines-peak` 等阈值），并人工核对 `server.write_model=pool` / `write_pool_workers=4` 写入 `summary.md`；保存校验原始输出与 rc。
### 4.4 TLS / mTLS+SNI / Nginx 链路

> **私钥边界**：server 私钥 `SERVER_KEY` 只在 server 主机使用；driver 不持有 server 私钥，客户端只需 CA（`CLIENT_CA`）与客户端证书/私钥（`CLIENT_CERT`/`CLIENT_KEY`）。客户端使用 `-profile performance -config example/config.performance.json` 配 `-client-ca/-client-cert/-client-key/-server-name`（`security` profile 会强制要求 `-cert/-key` 成对；README 明确仅用 `-client-ca` 的纯客户端可走 performance profile，避免把 server 证书/私钥带到 driver）。server 统一 `-server-duration 0` + server 主机显式停止并保存 rc（不再用 120s 固定时长）。

```bash
# 设置证书/地址变量（使用预发/测试证书；私钥只放在对应主机，不记录私钥内容）
set -euo pipefail
: "${ARCHIVE_DIR:?}"
: "${SERVER_CERT:?set SERVER_CERT (server 公钥证书路径，server/Nginx 主机)}"
: "${SERVER_KEY:?set SERVER_KEY (server 私钥路径，仅 server/Nginx 主机)}"
: "${CLIENT_CA:?set CLIENT_CA}"
: "${CLIENT_CERT:?set CLIENT_CERT}"
: "${CLIENT_KEY:?set CLIENT_KEY}"
: "${SNI_HOST:?set SNI_HOST}"
: "${WSS_URL:?set WSS_URL (wss:// real-network endpoint)}"
: "${TLS_PROBE_ADDR:?set TLS_PROBE_ADDR (host:port for openssl s_client probe)}"
```

```bash
# 【server 主机】直连 TLS / mTLS+SNI server（-server-duration 0；记录 PID，显式停止保存 rc）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_ADDR:?}"
: "${SERVER_CERT:?}"; : "${SERVER_KEY:?}"; : "${CLIENT_CA:?}"
mkdir -p "$ARCHIVE_DIR/mtls"
nohup bash "$ARCHIVE_DIR/run-server.sh" \
  "$ARCHIVE_DIR/mtls/server.pid" \
  "$ARCHIVE_DIR/mtls/server.rc" \
  "$ARCHIVE_DIR/mtls/server.txt" \
  /tmp/wsx-loadtest -role server -profile security \
  -config example/config.security.json -cert "$SERVER_CERT" -key "$SERVER_KEY" \
  -mtls -client-ca "$CLIENT_CA" \
  -listen "$SERVER_ADDR" -server-duration 0 -stats-interval 1s \
  -out "$ARCHIVE_DIR/mtls/server.json" \
  > "$ARCHIVE_DIR/mtls/server-launcher.txt" 2>&1 &
for i in $(seq 1 60); do
  grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/mtls/server.txt" 2>/dev/null && break
  sleep 1
done
grep -q 'SERVER_CONFIG' "$ARCHIVE_DIR/mtls/server.txt"
# 仅 TLS（非 mTLS）直连场景：去掉 -mtls -client-ca；driver 侧仍只使用 -client-ca 校验服务端
```

```bash
# 【独立 driver 主机】mTLS+SNI driver（只使用 CA + 客户端证书/私钥，不传 -cert/-key，不持有 server 私钥）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${WSS_URL:?}"
: "${CLIENT_CA:?}"; : "${CLIENT_CERT:?}"; : "${CLIENT_KEY:?}"; : "${SNI_HOST:?}"
mkdir -p "$ARCHIVE_DIR/mtls"
SRC_ARGS=()
if [ -n "${SOURCE_IPS:-}" ]; then SRC_ARGS+=(-source-ips "$SOURCE_IPS"); fi
set +e
timeout --signal=INT --kill-after=30s "${TLS_DRIVER_TIMEOUT:-10m}" \
  /tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -client-ca "$CLIENT_CA" \
  -client-cert "$CLIENT_CERT" -client-key "$CLIENT_KEY" \
  -server-name "$SNI_HOST" -server-url "$WSS_URL" \
  -mode ramp -stages 50,100 -hold 15s -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 16 -dial-rate 100 \
  "${SRC_ARGS[@]}" \
  -out "$ARCHIVE_DIR/mtls/driver.json" \
  > "$ARCHIVE_DIR/mtls/driver.txt" 2>&1
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/mtls/driver.rc"
```

```bash
# 【独立 driver 主机】校验 mTLS driver 报告（--role client + 真实 rc + 收尾资源参数）
set -euo pipefail
: "${ARCHIVE_DIR:?}"
: "${MAX_GOROUTINES_PEAK:?}"
: "${MAX_RSS_PEAK_KB:?}"
: "${MAX_GOROUTINES_AFTER_SLACK:?}"
: "${MAX_FDS_AFTER:?}"
rc=$(cat "$ARCHIVE_DIR/mtls/driver.rc")
set +e
python3 .github/scripts/check_loadtest.py --kind ramp --role client \
  --report "$ARCHIVE_DIR/mtls/driver.json" --rc "$rc" \
  --label signoff-mtls-driver \
  --expected-stages 50,100 \
  --min-completeness 99.9 \
  --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
  --max-rss-peak-kb "$MAX_RSS_PEAK_KB" \
  --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
  --max-fds-after "$MAX_FDS_AFTER" \
  > "$ARCHIVE_DIR/mtls/check_loadtest.txt" 2>&1
check_rc=$?
set -e
printf '%s\n' "$check_rc" > "$ARCHIVE_DIR/mtls/check_loadtest.rc"
cat "$ARCHIVE_DIR/mtls/check_loadtest.txt"
```

```bash
# 【server 主机】显式停止 mTLS/SNI server 并校验 server rc
set -euo pipefail
: "${ARCHIVE_DIR:?}"
pid=$(cat "$ARCHIVE_DIR/mtls/server.pid")
if kill -0 "$pid" 2>/dev/null; then kill -INT "$pid"; fi
for i in $(seq 1 90); do
  [ -f "$ARCHIVE_DIR/mtls/server.rc" ] && break
  sleep 1
done
[ -f "$ARCHIVE_DIR/mtls/server.rc" ]
srv_rc=$(cat "$ARCHIVE_DIR/mtls/server.rc")
printf 'mtls server rc=%s\n' "$srv_rc"
test "$srv_rc" -eq 0
```

> **server 报告校验**：按 §4.2 的 `check_loadtest.py --role server` 命令校验 mTLS/SNI server 报告（`--rc` 取 server.rc），并人工核对 `server.write_model`/`write_pool_workers` 等字段写入 `summary.md`；保存校验原始输出与 rc。

#### 4.4.1 证书轮换（新握手生效、已有连接保持）

> 轮换在 driver 运行期间执行；执行前记录旧证书 serial/notAfter，轮换后立即探测新握手证书，并确认 driver 已有连接与错误计数未受影响。`loadtest -mtls` 通过 `GetCertificate` 在每次新握手按 `-cert/-key` 文件重新加载证书（已有连接不受影响）；Nginx 终止 TLS 时用 `nginx -t` 校验后 `nginx -s reload` 平滑重载（旧 worker 在连接关闭前继续使用旧证书）。所有探测输出/时间戳保存到归档，不预填结果。

```bash
# 【server/Nginx 主机】轮换前记录与候选新证书校验（只读公钥信息，不输出私钥内容）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_CERT:?}"; : "${SERVER_KEY:?}"
: "${NEW_SERVER_CERT:?set NEW_SERVER_CERT}"; : "${NEW_SERVER_KEY:?set NEW_SERVER_KEY}"
mkdir -p "$ARCHIVE_DIR/mtls"
openssl x509 -in "$SERVER_CERT" -noout -subject -issuer -serial -dates -fingerprint -sha256 \
  > "$ARCHIVE_DIR/mtls/cert-before-rotation.txt"
openssl x509 -in "$NEW_SERVER_CERT" -noout -subject -issuer -serial -dates -fingerprint -sha256 \
  | tee "$ARCHIVE_DIR/mtls/cert-new-rotation.txt"
openssl pkey -in "$NEW_SERVER_KEY" -check -noout \
  > "$ARCHIVE_DIR/mtls/cert-new-key-check.txt" 2>&1
test "$(openssl x509 -in "$NEW_SERVER_CERT" -noout -pubkey | sha256sum)" = \
     "$(openssl pkey -in "$NEW_SERVER_KEY" -pubout | sha256sum)"
# 原子替换到 server 实际读取的路径（先放同目录临时文件再 mv；Nginx 场景随后 nginx -t && nginx -s reload）
install -m 0644 "$NEW_SERVER_CERT" "$SERVER_CERT.new"
install -m 0600 "$NEW_SERVER_KEY" "$SERVER_KEY.new"
mv "$SERVER_KEY.new" "$SERVER_KEY"
mv "$SERVER_CERT.new" "$SERVER_CERT"
# 若 Nginx 终止 TLS：nginx -t && nginx -s reload（命令见 4.4.4）
```

```bash
# 【独立 driver 主机（或运维探测机）】探测轮换后的新握手证书（与旧 serial 对比），并核对 driver 持续运行
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${TLS_PROBE_ADDR:?}"; : "${SNI_HOST:?}"
: "${CLIENT_CA:?}"; : "${CLIENT_CERT:?}"; : "${CLIENT_KEY:?}"
date -u > "$ARCHIVE_DIR/mtls/probe-after-rotation.time"
openssl s_client -connect "$TLS_PROBE_ADDR" -servername "$SNI_HOST" \
  -CAfile "$CLIENT_CA" -cert "$CLIENT_CERT" -key "$CLIENT_KEY" \
  -verify_return_error </dev/null 2>/dev/null \
  | openssl x509 -noout -subject -issuer -serial -dates -fingerprint -sha256 \
  | tee "$ARCHIVE_DIR/mtls/probe-after-rotation.txt"
# 记录 driver 报告/日志中现有连接未断开且错误计数未增加；轮换完成后再归档 driver JSON/rc 并运行 check_loadtest
```

#### 4.4.2 失败保旧 / 回滚核对

- **Nginx 终止 TLS（配置重载失败保旧）**：先用候选无效配置/无效证书路径执行 `nginx -t`（不覆盖正在使用的配置），预期非零且不得执行 reload；随后核对 `nginx -T` hash 未变化、`openssl s_client` 探测仍返回旧证书 serial，已有连接继续运行。只有 `nginx -t` 返回 0 才允许 `nginx -s reload`。归档 `nginx -t` 输出/退出码与失败前后探测结果。
- **loadtest `-mtls` 文件模式（fail-closed 边界）**：`GetCertificate` 每次新握手重新读取 `-cert/-key` 文件；若替换为损坏/缺失文件，新握手会直接失败（不是回退旧证书），已有连接不受影响。因此部署侧必须先在临时路径完成证书/私钥匹配校验（见 4.4.1）再原子替换以保旧；测试失败路径时在测试环境备份有效证书后临时移走/破坏证书文件（备份不留归档、私钥不复制），记录新握手失败与已有连接保持，随后立即恢复旧的有效证书/私钥并确认新握手恢复。归档失败探针与恢复探针输出，不把该行为表述为 harness 自动保旧。

```bash
# 【Nginx 主机】失败配置不改变生效配置/证书（失败保旧核对；准备一份指向无效证书路径的 STAGED_BAD_NGINX_CONF 副本）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${STAGED_BAD_NGINX_CONF:?set STAGED_BAD_NGINX_CONF to a copy with invalid cert path}"
mkdir -p "$ARCHIVE_DIR/mtls"
set +e
nginx -t -c "$STAGED_BAD_NGINX_CONF" > "$ARCHIVE_DIR/mtls/nginx-bad-config-test.txt" 2>&1
bad_nginx_rc=$?
set -e
printf '%s
' "$bad_nginx_rc" > "$ARCHIVE_DIR/mtls/nginx-bad-config-test.rc"
test "$bad_nginx_rc" -ne 0
# 未执行 nginx -s reload：确认生效配置 hash 与生效证书 serial 仍为旧值（结合 4.4.4 与 probe 输出）
sha256sum "$ARCHIVE_DIR/environment/nginx-effective-config.txt"
```

> 注：Nginx 成功轮换后的重载使用 `nginx -t && nginx -s reload`（在 Nginx 主机执行，保留旧 worker 直至既有连接关闭）；若 `nginx -t` 失败则不得 reload。

```bash
# 【测试环境 server/Nginx 主机】失败/恢复探针（仅在受控测试环境执行；先备份有效证书，私钥保持不动且不复制到归档）
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_CERT:?}"; : "${SERVER_KEY:?}"
: "${TLS_PROBE_ADDR:?}"; : "${SNI_HOST:?}"; : "${CLIENT_CA:?}"; : "${CLIENT_CERT:?}"; : "${CLIENT_KEY:?}"
# 备份放在受控主机本地（不放归档，避免私钥进入证据目录）
cp -a "$SERVER_CERT" "$SERVER_CERT.bak-local"
# 失败探针：临时移走证书使新握手失败（loadtest mTLS 为 fail-closed；Nginx 应先走 nginx -t 拒绝无效配置）
mv "$SERVER_CERT" "$SERVER_CERT.unavailable"
set +e
openssl s_client -connect "$TLS_PROBE_ADDR" -servername "$SNI_HOST" \
  -CAfile "$CLIENT_CA" -cert "$CLIENT_CERT" -key "$CLIENT_KEY" \
  -verify_return_error </dev/null > "$ARCHIVE_DIR/mtls/probe-failure.txt" 2>&1
failure_probe_rc=$?
set -e
printf '%s\n' "$failure_probe_rc" > "$ARCHIVE_DIR/mtls/probe-failure.rc"
# 恢复有效证书/私钥并验证新握手恢复
mv "$SERVER_CERT.unavailable" "$SERVER_CERT"
cp -a "$SERVER_CERT.bak-local" "$SERVER_CERT"
rm -f "$SERVER_CERT.bak-local"
openssl s_client -connect "$TLS_PROBE_ADDR" -servername "$SNI_HOST" \
  -CAfile "$CLIENT_CA" -cert "$CLIENT_CERT" -key "$CLIENT_KEY" \
  -verify_return_error </dev/null 2>/dev/null \
  | openssl x509 -noout -serial -dates -fingerprint -sha256 \
  | tee "$ARCHIVE_DIR/mtls/probe-recovery.txt"
```

#### 4.4.3 过期窗口步骤

1. 使用测试/预发环境的短有效期证书（或临近过期的预发证书），在 `cert-fingerprints.txt` 中记录 `notBefore`/`notAfter`（UTC）与系统时钟 `date -u`；cert-notAfter 必须覆盖计划测试窗口，归档起止时间。
2. 在过期前建立 driver 连接并确认握手成功；在 notAfter 之后发起新握手，记录客户端校验失败（预期新握手失败）；已建立的 TLS 连接在关闭前不因证书到期被重新校验，记录其是否保持/清理行为。
3. 立即安装新的有效证书（按 4.4.1 校验/原子替换或 Nginx reload），验证新握手恢复；保存过期前后 `openssl s_client` 输出、时间戳与恢复记录。若窗口未在外部环境实际执行，保持“待外部执行/NOT EXECUTED”，不得填写模拟结果。

```bash
# 【server/Nginx 主机】过期窗口时间/证书信息记录
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_CERT:?}"
mkdir -p "$ARCHIVE_DIR/mtls"
{
  echo "## probe_time_utc"; date -u
  openssl x509 -in "$SERVER_CERT" -noout -subject -issuer -serial -dates -fingerprint -sha256
} > "$ARCHIVE_DIR/mtls/expiry-window-cert.txt"
```

#### 4.4.4 Nginx 配置 / upstream / 日志核验

> Nginx 链路：将 driver 的 `WSS_URL` 指向 Nginx 的 wss 入口（`SNI_HOST` 为 Nginx server_name），server 仍按目标部署（Nginx 终止 TLS 或透传）启动；driver 复用 §4.4 的 driver/校验块（输出改为 `$ARCHIVE_DIR/nginx/driver.*`、label 为 `signoff-nginx-driver`），并执行下方 Nginx 主机核验。必须保存：Nginx 版本、`nginx -T` 生效配置及 sha256、关键指令（worker_processes/worker_connections、proxy_read/send/connect_timeout、proxy_buffering、proxy_http_version 1.1、Upgrade/Connection 头、upstream 后端、ssl_protocols/ssl_certificate、listen）、access/error 日志、101 Upgrade 与 upstream 错误统计、upstream 状态（如启用 stub_status）。

```bash
# 【Nginx 主机】配置校验、生效配置 hash、关键指令与日志归档
set -euo pipefail
: "${ARCHIVE_DIR:?}"
: "${NGINX_ACCESS_LOG:?set NGINX_ACCESS_LOG}"; : "${NGINX_ERROR_LOG:?set NGINX_ERROR_LOG}"
mkdir -p "$ARCHIVE_DIR/nginx" "$ARCHIVE_DIR/environment"
set +e
nginx -t > "$ARCHIVE_DIR/nginx/nginx-test.txt" 2>&1
nginx_test_rc=$?
set -e
printf '%s\n' "$nginx_test_rc" > "$ARCHIVE_DIR/nginx/nginx-test.rc"
nginx -v > "$ARCHIVE_DIR/environment/nginx-version.txt" 2>&1 || true
nginx -T > "$ARCHIVE_DIR/environment/nginx-effective-config.txt" 2>&1 || true
sha256sum "$ARCHIVE_DIR/environment/nginx-effective-config.txt" > "$ARCHIVE_DIR/environment/nginx-config.sha256"
grep -nE 'worker_processes|worker_connections|proxy_(read|send|connect)_timeout|proxy_buffering|proxy_http_version|proxy_set_header[[:space:]]+(Upgrade|Connection)|upstream|server[[:space:]].*:[0-9]+|ssl_protocols|ssl_certificate|listen ' \
  "$ARCHIVE_DIR/environment/nginx-effective-config.txt" \
  > "$ARCHIVE_DIR/environment/nginx-key-config.txt" || true
cp -a "$NGINX_ACCESS_LOG" "$ARCHIVE_DIR/nginx/nginx-access.log"
cp -a "$NGINX_ERROR_LOG"  "$ARCHIVE_DIR/nginx/nginx-error.log"
if [ -n "${NGINX_STATUS_URL:-}" ]; then
  curl -fsS "$NGINX_STATUS_URL" > "$ARCHIVE_DIR/nginx/nginx-stub-status.txt" || true
fi
ss -tn 2>/dev/null | grep -E ':(443|8443|80|8080)' > "$ARCHIVE_DIR/nginx/nginx-sockets.txt" || true
```

```bash
# 【Nginx 主机】driver 结束后核对 WebSocket Upgrade 与 upstream 错误（原始日志已归档）
set -euo pipefail
: "${ARCHIVE_DIR:?}"
grep -c ' 101 ' "$ARCHIVE_DIR/nginx/nginx-access.log" \
  > "$ARCHIVE_DIR/nginx/nginx-upgrade-101.count" || true
grep -nE 'upstream|connect\(\) failed|no live upstreams|timed out|SSL_do_handshake|upstream timed out' \
  "$ARCHIVE_DIR/nginx/nginx-error.log" \
  > "$ARCHIVE_DIR/nginx/nginx-error-grep.txt" || true
# 核对 nginx-test.rc==0、配置 hash、101 计数与 error 日志，写成 summary.md 核对记录（不预填 PASS）
```

### 4.5 慢消费者矩阵与门禁校验（本地 loopback 矩阵 / 独立环境逐例循环）

> **工具边界（不得混用）**：`.github/scripts/run_slow_consumer_matrix.py` **仅支持本机 loopback**——其服务端 `-listen` 固定为 `127.0.0.1:<port>`、driver `-server-url` 固定为 `ws://127.0.0.1:<port>/`，且无远程 `--server-url`/地址参数；该脚本自行启动并校验 server/driver 子进程，写出 `summary.json` + `report.md`，退出码 `0` 表示全部 PASS、非 0 表示存在 FAIL/构建或执行错误，**不得对其 `summary.json` 调用 `check_loadtest.py`**。独立 driver 主机/真实网络的慢消费者场景必须使用下方按主机拆分的 `scripts/loadtest` 独立命令与逐例循环。

**参数与合法形式说明（保持与代码一致）**

- 0% 用例合法形式：矩阵脚本内部对 0% 传 `-slow-consumer-mode none -slow-consumer-ratio 0`；模板独立命令可用 `-slow-consumer-mode none`（ratio 默认 0）或显式传 `-slow-consumer-mode none -slow-consumer-ratio 0`，两者均通过 `validateSlowConsumer`。非 0 用例必须 `-slow-consumer-mode stall`（或 `slow`）且 `ratio` 严格在 `(0,1)`；`mode=none` 时 `ratio` 必须为 0；非 0 mode 下 `ratio<=0` 或 `ratio>=1` 会被拒绝，且需至少保留 1 个 fast 客户端（覆盖率校验）。
- `--write-model`：默认 `pool`（16 组 = 4 ratio × workers 1/4/8/16）；`perconn` 为默认路径对照；`both` 同时跑 pool+perconn 共 32 组，其中 perconn 不受 workers 影响，因此每个 ratio 的 perconn 实际重复 4 次（脚本行为未改，仅在此注明）。独立环境逐例循环按去重矩阵执行：每个 ratio 只跑 1 次 `perconn`（不传 `-write-workers`）+ `pool` × workers 1/4/8/16，共 4×5=20 例，每例重启 server。
- 独立环境 `SOURCE_IPS` 只能使用 driver 主机真实非 loopback 源 IP（禁止复用脚本默认 `127.0.0.x`）；driver 主机源 IP/端口与防火墙在 §1 窗口登记。

```bash
# 本地 loopback 慢消费者矩阵（仅用于本机回归/归档；默认 loopback 源 IP 已由脚本提供）
# --write-model 默认 pool（16 组）；perconn 为默认路径对照；both 同时跑 pool+perconn（32 组对照，perconn 按 workers 重复 4 次）
set +e
python3 .github/scripts/run_slow_consumer_matrix.py \
  --profile performance --config example/config.performance.json \
  --clients 10000 --stages 10000 --hold 5s \
  --send-interval 2s --broadcast-interval 1s --stats-interval 2s \
  --ramp-workers 16 --slow-consumer-mode stall \
  --write-model pool \
  --output-dir "$ARCHIVE_DIR/slow-consumer-matrix"
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/slow-consumer-matrix.rc"
# rc != 0 即本地矩阵门禁失败；保留 report.md/summary.json 与退出码作为归档证据
```

> **独立环境逐例循环（跨主机）**：下方 server 主机块与 driver 主机块使用相同 CASES 顺序（20 例，见上）；通过共享 `$ARCHIVE_DIR` 的 `server.ready` / `driver.done` / `server.rc` 文件协调，**每例都重启 server**（前一例 server 退出并保存 rc 后才启动下一例），`kill` 只在 server 主机块内执行，禁止同一 bash 块跨主机 kill。若 `ARCHIVE_DIR` 非共享目录，则不能用文件握手自动循环：按例手动在 server/driver 主机分别执行对应块并回传文件（server 主机每例显式停止后确认 rc 再启动下一例）。

```bash
# 【server 主机】独立环境慢消费者逐例循环：每例启动全新 server，等待 driver.done 后显式停止并保存 server rc
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_ADDR:?}"
MATRIX_DIR="$ARCHIVE_DIR/slow-matrix"
mkdir -p "$MATRIX_DIR"
CASES=()
for r in 0 1 5 10; do
  CASES+=("$r perconn 0")
  for w in 1 4 8 16; do CASES+=("$r pool $w"); done
done
for entry in "${CASES[@]}"; do
  read -r ratio_pct model workers <<< "$entry"
  if [ "$model" = pool ]; then case_id="r${ratio_pct}-pool-w${workers}"; else case_id="r${ratio_pct}-perconn"; fi
  case_dir="$MATRIX_DIR/$case_id"
  mkdir -p "$case_dir"
  rm -f "$case_dir/server.ready" "$case_dir/driver.done" "$case_dir/server.rc"
  model_args=(-write-model "$model")
  if [ "$model" = pool ]; then model_args+=(-write-workers "$workers"); fi
  nohup bash "$ARCHIVE_DIR/run-server.sh" \
    "$case_dir/server.pid" "$case_dir/server.rc" "$case_dir/server.txt" \
    /tmp/wsx-loadtest -role server -profile performance \
    -config example/config.performance.json \
    -listen "$SERVER_ADDR" -server-duration 0 \
    -stats-interval 2s -broadcast-interval 1s \
    "${model_args[@]}" \
    -out "$case_dir/server.json" > "$case_dir/server-launcher.txt" 2>&1 &
  for i in $(seq 1 60); do
    grep -q 'SERVER_CONFIG' "$case_dir/server.txt" 2>/dev/null && break
    sleep 1
  done
  grep -q 'SERVER_CONFIG' "$case_dir/server.txt"
  touch "$case_dir/server.ready"
  for i in $(seq 1 1800); do
    [ -f "$case_dir/driver.done" ] && break
    sleep 1
  done
  if [ ! -f "$case_dir/driver.done" ]; then
    echo "timeout waiting driver.done for $case_id" >&2
    touch "$case_dir/driver.timeout"
  fi
  pid=$(cat "$case_dir/server.pid")
  if kill -0 "$pid" 2>/dev/null; then kill -INT "$pid"; fi
  for i in $(seq 1 90); do
    [ -f "$case_dir/server.rc" ] && break
    sleep 1
  done
  [ -f "$case_dir/server.rc" ]
  srv_rc=$(cat "$case_dir/server.rc")
  printf '%s server rc=%s\n' "$case_id" "$srv_rc"
  test "$srv_rc" -eq 0
done
```

```bash
# 【独立 driver 主机】独立环境慢消费者逐例循环：等待 server.ready，运行 driver 并校验，最后写 driver.done 通知 server 主机停止
set -euo pipefail
: "${ARCHIVE_DIR:?}"; : "${SERVER_URL:?}"
: "${MAX_GOROUTINES_PEAK:?}"; : "${MAX_RSS_PEAK_KB:?}"
: "${MAX_GOROUTINES_AFTER_SLACK:?}"; : "${MAX_FDS_AFTER:?}"
MATRIX_DIR="$ARCHIVE_DIR/slow-matrix"
SRC_ARGS=()
if [ -n "${SOURCE_IPS:-}" ]; then SRC_ARGS+=(-source-ips "$SOURCE_IPS"); fi
CASES=()
for r in 0 1 5 10; do
  CASES+=("$r perconn 0")
  for w in 1 4 8 16; do CASES+=("$r pool $w"); done
done
for entry in "${CASES[@]}"; do
  read -r ratio_pct model workers <<< "$entry"
  if [ "$model" = pool ]; then case_id="r${ratio_pct}-pool-w${workers}"; else case_id="r${ratio_pct}-perconn"; fi
  case_dir="$MATRIX_DIR/$case_id"
  mkdir -p "$case_dir"
  for i in $(seq 1 120); do
    [ -f "$case_dir/server.ready" ] && break
    sleep 1
  done
  [ -f "$case_dir/server.ready" ]
  case "$ratio_pct" in
    0) slow_args=(-slow-consumer-mode none) ;;
    1) slow_args=(-slow-consumer-mode stall -slow-consumer-ratio 0.01) ;;
    5) slow_args=(-slow-consumer-mode stall -slow-consumer-ratio 0.05) ;;
    10) slow_args=(-slow-consumer-mode stall -slow-consumer-ratio 0.1) ;;
    *) echo "unsupported ratio_pct=$ratio_pct" >&2; exit 2 ;;
  esac
  set +e
  timeout --signal=INT --kill-after=30s "${SLOW_CASE_TIMEOUT:-10m}" \
    /tmp/wsx-loadtest -role client -profile performance \
    -config example/config.performance.json \
    -server-url "$SERVER_URL" \
    -mode ramp -stages 10000 -hold 5s \
    -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
    "${slow_args[@]}" \
    "${SRC_ARGS[@]}" \
    -out "$case_dir/driver.json" > "$case_dir/driver.txt" 2>&1
  rc=$?
  printf '%s\n' "$rc" > "$case_dir/driver.rc"
  python3 .github/scripts/check_loadtest.py --kind ramp --role client \
    --report "$case_dir/driver.json" --rc "$rc" \
    --label "signoff-slow-${case_id}" \
    --expected-stages 10000 \
    --min-completeness 99.9 \
    --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
    --max-rss-peak-kb "$MAX_RSS_PEAK_KB" \
    --max-goroutines-after-slack "$MAX_GOROUTINES_AFTER_SLACK" \
    --max-fds-after "$MAX_FDS_AFTER" \
    > "$case_dir/check_loadtest.txt" 2>&1
  check_rc=$?
  printf '%s\n' "$check_rc" > "$case_dir/check_loadtest.rc"
  set -e
  cat "$case_dir/check_loadtest.txt"
  # 无论 driver/校验成功与否都通知 server 主机停止并进入下一例；失败保留原始 artifact 与退出码
  touch "$case_dir/driver.done"
done
```

> **校验边界**：独立 driver 报告使用 `check_loadtest.py --kind ramp --role client` 校验（真实 `--rc`、`--expected-stages`、`--max-goroutines-after-slack`、`--max-fds-after` 等适用参数）；server 主机写出的 `server.json` 无 `check_loadtest` 校验模式（同 §4.2 说明），按 §5 清单在 `summary.md` 中人工核对 `server.write_model`/`write_pool_workers`、`stop_reason=signal`、`stop_err=<nil>`、错误计数与 `server_stats` 清理/写池字段。本地矩阵结果以 `report.md`/`summary.json` 与退出码为准，严禁把 `summary.json` 传入 `check_loadtest.py`。

### 4.6 生产/预发长期 shadow 与灰度放量执行清单（外部环境；全部状态：未完成 / 待外部签核 / NOT EXECUTED）

> 本节只提供清单、字段、归档模板、判定口径与回滚步骤，**不包含任何执行结果、测量值、PASS 或签名**；所有窗口、结论、判定、签字栏在外部环境实际执行并归档原始证据前必须保持“未完成/待外部签核/NOT EXECUTED”。本节不改变仓库默认值或配置语义；实际部署的配置、开关与模式须在 §2.2 登记 hash，采集开关须在 §2.2 末行登记（默认端点不导出 WriterPool/SpaceManagerShadow/广播阶段/回调指标，未接入的字段必须记“未采集/未接入”，禁止填 0 或推断为 0）。

#### 4.6.1 前置条件与观测模式

- 环境与拓扑：预发/生产等价环境或受控生产流量窗口；目标硬件、软件、配置与采集工具指纹按 §2.2/§2.3 登记；窗口起止 UTC、流量比例、实例清单（脱敏）、负责人与回滚责任人按 §1 登记。
- 证据前提：同 commit/构建 hash 的仓库内门禁与本地验证仅作预演；生产 shadow/灰度不能由本地 loopback、本地短时 ramp 或 `/tmp` 临时输出替代。
- 观测模式（按实际部署显式配置并登记，不修改代码默认值）：
  - 心跳 shadow/index：`heartbeat_scan_mode=shadow`（影子比对）或按审批配置运行 `index` 并采集心跳 shadow/索引统计与日志；记录实际模式、`HeartbeatScans`、`HeartbeatIndexTracked`、`HeartbeatShadowChecks`、`HeartbeatShadowMismatches`、`HeartbeatShadowQualified` 与索引 rebuild/fallback 计数。
  - 空间管理器 shadow：`space_manager_mode=shadow`（Manager 仍为权威数据源，shadow 仅累计不变量校验统计；`off` 不作为生产观测模式），记录 `SpaceManagerShadowChecks`、`SpaceManagerShadowMismatches`；若实际为 `manager` 仍可按默认观测与不变量测试辅助判断，但须在 summary 中如实标注“未启用 shadow”。
  - 版本 shadow：仅在启用 `RecheckAuthOnSend` 且 `SpaceAuth != nil` 的同步广播成员派发及异步认证重检派发路径只读比对，采集 `Space.MembershipShadowMismatches()`（口径与 `SpaceManagerShadowMismatches` 不同，分开记录，禁止合并计数）；记录该路径是否启用及采样方式。
  - 灰度阶段可叠加 writer 池/异步广播/日志采样/回调控制等 opt-in 配置，但必须逐项登记“是否启用、配置 hash、回滚开关”，未启用的项标注“未启用”，不得写成已验证通过。
- 采集来源：应用周期快照 `Server.Stats()`（原始 `ServerStats` JSON/文本，建议采样周期在 §1 预登记，如 10s/60s）；Prometheus `metricsadmin` 或显式挂载的 `prometheus.Handler` + opt-in `WriteWriterPoolMetrics`/`BroadcastMetricsText`/`CallbackMetricsText`；进程/主机资源（goroutine/FD/RSS/CPU/重启次数）；业务侧连接/认证/echo/广播探针或 loadtest 独立进程报告（如适用）；告警记录。采集端点、开关与采样周期写入 `shadow/window-meta.json`。所有原始采样、聚合与日志均需归档，不能只保留摘要。

#### 4.6.2 指标字段清单（采集与归档字段；缺失记“未采集/未接入”，不填 0）

| 字段（记录名） | 来源 | 必需 | 说明 |
|---|---|---|---|
| `timestamp_utc` / `window_start_utc` / `window_end_utc` | 采集器/执行方 | 是 | UTC 时间与窗口边界 |
| `env` / `stage` / `instance`（脱敏） / `git_commit` / `config_hash` | 部署与 §2 指纹 | 是 | 环境、灰度阶段、实例脱敏标识、commit、生效配置 hash |
| `heartbeat_scan_mode` / `space_manager_mode` / `recheck_auth_on_send` | 生效配置 | 是 | 实际观测模式；未启用 shadow 的项如实记录 |
| `clients` / `spaces` / `pending_connections` / `global_queued_bytes` | `ServerStats` | 是 | 连接/空间/队列水位 |
| `auth_errors` / `callback_errors` / `echo_errors` / `broadcast_errors` | `ServerStats`/loadtest 报告/探针 | 是 | 正确性错误计数（按采集来源如实记录字段名） |
| `heartbeat_scans` / `heartbeat_index_tracked` / `heartbeat_shadow_checks` / `heartbeat_shadow_mismatches` / `heartbeat_shadow_qualified` | `ServerStats` / `ws_server_heartbeat_shadow_*` | 是 | 心跳 shadow 校验与失配（Prometheus 名：`ws_server_heartbeat_shadow_checks_total`、`ws_server_heartbeat_shadow_mismatches_total`、`ws_server_heartbeat_shadow_qualified`） |
| `heartbeat_index_rebuilds` / `heartbeat_index_fallbacks` | `ServerStats` | 是 | 心跳索引重建/回退计数 |
| `space_manager_shadow_checks` / `space_manager_shadow_mismatches` | `ServerStats`；失配也可经 opt-in `ws_server_space_manager_shadow_mismatches_total` | 是 | checks 默认不在 Prometheus 导出，需 Stats/日志采集；未接入 opt-in 的必须注明 |
| `membership_shadow_mismatches` | 应用读取 `Space.MembershipShadowMismatches()`（版本 shadow） | 是（启用版本 shadow 路径时） | 只读版本 shadow 口径，与上项分开 |
| `budget_anomalies` / `force_settled_entries` | `ServerStats` / `ws_server_budget_anomalies_total`、`ws_server_force_settled_entries_total` | 是 | 预算/共享帧守恒异常 |
| `space_broadcast_queue_depth` / `space_broadcast_queue_full` / `space_broadcast_rejected` / `space_broadcast_canceled` / `space_broadcast_completed` / `space_broadcast_failed` / `space_broadcast_*_auth_*` | `ServerStats` / `ws_server_space_broadcast_*`（opt-in/默认按实际导出边界） | 是 | 广播队列/失败/取消/认证槽与阶段观测；记录实际采集端点 |
| `writer_pool_enabled` / `writer_pool_workers` / `writer_pool_write_errors` / `writer_pool_write_close_errors` / `writer_pool_write_timeouts` / `writer_pool_panics` / `writer_pool_drain_timeouts` / `writer_pool_force_closed` / `writer_pool_overflow_workers` / `writer_pool_slow_writers` | `ServerStats` / opt-in `ws_server_writer_pool_*` | 启用池时必需 | 未启用池时记“未启用”，不得填 0 冒充通过 |
| `callback_*` / `stop_notify_*` / `log_sample_*` | `ServerStats` / opt-in `CallbackMetricsText` / metricsadmin 开关 | 启用对应 opt-in 时必需 | 记录超时/残留/丢弃/队列满/回调错误等 |
| `goroutines` / `fds` / `rss_kb` / `cpu` / `restarts` | 进程/主机/容器指标 | 是 | 趋势与泄漏判断 |
| `connect_success_rate` / `auth_success_rate` / `echo_completeness` / `broadcast_completeness` / `latency_p50/p99`（业务或探针口径） | 业务监控/探针/loadtest 报告 | 是（灰度阶段） | 记录口径与窗口；不得与 SLO 冻结口径混填 |
| `alerts` / `incidents` / `notes` | 告警与值班记录 | 是 | 异常、处置、豁免与时间线 |
| `clients_after` / `spaces_after` / `stop_remaining_clients` / `writer_pool_pending_clients` | `ServerStats`/loadtest 收尾 | 是（回滚/停止观察） | 清理归零核对 |

> Prometheus 导出边界：默认 `prometheus.MetricsText`/`Handler` 不含 `WriterPool*`、`SpaceManagerShadowMismatches`、广播阶段与回调指标；使用 `metricsadmin` 时须记录 `writer_pool_metrics`/`broadcast_metrics`/`callback_metrics` 的实际配置值，未启用或未接入的指标必须标注“未采集/未接入”。

#### 4.6.3 观测窗口与采样要求

- 每个 shadow/灰度阶段在 `window-meta.json` 与 §1 登记起止 UTC、流量规模/比例、实例数、采样周期、采集端点与开关、配置 hash、变更项与回滚版本。
- 长期 shadow 窗口须覆盖稳态与业务波动（含建连/断开/重连与广播 churn）；建议覆盖至少一个完整业务周期或执行方与评审人事先书面确认的时长，**具体时长、最小流量与采样周期在外部执行前由评审确认并登记，未达确认窗口不得判定通过**（本文不预填数值、不伪造时长）。
- 灰度放量每个阶段独立窗口：进入前记录基线（错误、延迟、资源、清理），进入后按预登记周期采样并记录起止 UTC、流量比例与实例范围；阶段观察完成后由执行方填写原始事实，结论栏保持“待外部签核”。
- 所有原始采样（JSONL/CSV/文本）、聚合摘要、告警、日志摘录、配置快照、命令与退出码均归档；禁止只保留人工摘要或覆盖失败/异常原始记录。

#### 4.6.4 判定标准（零失配 / 可解释失配；未判定前不得填 PASS）

判定基于预登记窗口与原始归档，由独立评审人复核；以下任一项不满足即 **FAIL / NO-GO** 并触发 §4.6.6 回滚或停止放量：

1. **证据完整性**：§2 指纹、配置 hash、commit、采集端点/开关、窗口起止 UTC、原始采样与日志、`manifest.sha256` 及校验输出齐全；缺失即不得判定。
2. **心跳 shadow/index**：`heartbeat_shadow_checks > 0`（证明比对实际发生）且 `heartbeat_shadow_mismatches == 0`；若 >0 必须逐条解释并提供原始日志/计数/根因/影响面/修复或回滚记录，无法解释或涉及状态/成员不一致一律 FAIL。`heartbeat_shadow_qualified` 与索引 rebuild/fallback 需与预期一致并解释。
3. **空间管理器 shadow**：`space_manager_shadow_checks > 0`（若未启用 shadow 则如实标注并按默认不变量测试/监控说明，不能伪造通过）且 `space_manager_shadow_mismatches == 0`；出现失配须逐条分类与解释，无法证明良性的 FAIL。
4. **版本 shadow**：记录启用路径、采样方式与 `membership_shadow_mismatches`；稳态零失配；churn 下版本推进导致的失配须逐类说明（良性与否、证据、是否影响发送精确复核），未分类或出现成员/权限不一致 FAIL。
5. **正确性与清理**：认证/回调/echo/广播错误增量为 0；广播队列满/拒绝/失败、预算异常 `budget_anomalies`/`force_settled_entries`、写池错误/超时/强制关闭/排空超时、清理残留（`clients`/`spaces`/`stop_remaining_clients`/`writer_pool_pending_clients`）均为 0 或满足预登记冻结阈值；收尾回落至基线。
6. **资源与稳定性**：goroutine/FD/RSS/CPU 无单调增长或泄漏趋势，重启次数与告警在预登记门限内；延迟/完整率满足预登记口径（对外 SLA 仍须独立 driver/目标硬件复测签核，本清单不替代 §4.2–§4.5 与 §6）。
7. **灰度门禁**：每个阶段进入前已检查上一阶段证据与回滚演练记录，阶段内无 P1 正确性告警、无持续错误率/延迟/资源越界；未满足门禁不得进入下一阶段。
8. **异常处理**：任何失败/异常保留原始 artifact 与退出码，禁止覆盖或选择性丢弃；修复后按相同基线重跑并生成新窗口与新归档，不复用旧结论。

“可解释失配”必须包含：发生时间/窗口、原始计数与日志、分类（如良性版本推进/配置重载/时钟/缺陷）、根因证据、影响面评估、处置（修复/回滚/接受）、独立评审人接受记录；执行方自述不构成通过。

#### 4.6.5 灰度放量步骤与门禁（阶段、观察与准入；阶段状态列全部保持“未完成/待外部签核”）

> 放量前须完成回滚演练（§4.6.6）并保留演练记录；每阶段保留上一已知良好版本/配置与回滚责任人。具体比例/时长/实例清单由执行方在 §1 预登记并经评审确认，下表为分级框架，不得预填 PASS。

| 阶段 | 范围（预登记） | 进入条件 | 阶段观察字段（§4.6.2） | 暂停/停止条件 | 退出/下一阶段条件 | 状态 |
|---|---|---|---|---|---|---|
| S0 预发等价 shadow | 预发/等价环境，生产等价配置与真实流量/压测流量 | 指纹/配置 hash/采集开关登记完成；回滚演练完成 | 心跳/空间管理/版本 shadow、错误/清理/资源、采集链路 | 采集缺失、mismatch>0 未解释、错误/资源异常 | 证据完整、§4.6.4 全绿且独立评审人接受 | **未完成 / 待外部签核 / NOT EXECUTED** |
| S1 生产 shadow（只读观测） | 生产目标实例/流量，仅只读 shadow/观测（不改默认行为） | S0 通过并登记生产窗口；值班与回滚责任人到位 | 同上 + 生产错误率/资源/告警/重启 | 任何未解释 mismatch、P1 告警、错误/资源越界 | 达到预登记长期窗口并通过判定 | **未完成 / 待外部签核 / NOT EXECUTED** |
| S2 生产小流量灰度 | 预登记小比例实例或流量（比例待评审确认） | S1 判定通过；回滚演练再次核对 | 错误率/完整率/延迟/资源/shadow/清理/告警 | 门禁越界、错误/延迟/资源异常、回滚演练失效 | 观察窗口满足且无异常，书面评审同意 | **未完成 / 待外部签核 / NOT EXECUTED** |
| S3 扩大灰度 | 预登记更高比例（待评审确认） | S2 通过；配置/版本与 S2 一致或有变更评审 | 同上 | 同上 | 同上 | **未完成 / 待外部签核 / NOT EXECUTED** |
| S4 多数流量 | 预登记多数比例（待评审确认） | S3 通过 | 同上 + 容量/长尾与清理核对 | 同上 | 同上 | **未完成 / 待外部签核 / NOT EXECUTED** |
| S5 全量 | 全量实例/流量 | S4 通过；发布负责人/独立评审人批准前不得预填 | 同上 + 全量稳定性与告警 | 同上 | 全量观察窗口通过并完成正式签核（外部项签署前保持待签核） | **未完成 / 待外部签核 / NOT EXECUTED** |

#### 4.6.6 回滚步骤（演练与执行共用；执行后必须验证并归档）

1. **止损与保留现场**：立即停止灰度放量/暂停进入下一阶段；回切上一已知良好版本或配置（灰度/蓝绿/滚动回滚按部署方案），保留异常实例、日志、指标快照与时间线；不得先重启覆盖现场。
2. **配置回滚（仅在部署配置中修改，不改变仓库默认值；按实际启用项逐项登记）**：
   - 心跳：设置 `heartbeat_scan_mode=legacy`（或恢复变更前登记值），确认扫描/超时/关闭行为恢复。
   - 空间管理：`space_manager_mode=manager`（关闭 `shadow`/`off` 诊断观测）。
   - 写路径：`writer_pool_enabled=false`（若曾启用池）；connect 侧恢复 `WriteEngineMode=""`/`legacy`、`SendQueue.Enabled=false`（若曾启用）并按需恢复 `ClientsRegistryMode=""`/`legacy`、断开 outbox 关闭。
   - 广播/异步：`space_broadcast_async_enabled=false`；恢复 `SetSpaceBroadcastBatchSize` 至变更前值。
   - 计费/配额/分片：`shared_payload_single_charge=false` 或 `shared_payload_legacy_billing=true`；`on_connect_combined_quota=false` 或 `on_connect_combined_quota_legacy=true`；`server_clients_shards` 显式设回变更前值（单分片回退按 JSON 显式 0/1 或 `NewShardedMap(0/1)`/零值 Map 的既有语义，登记实际值）。
   - 回调/日志/错误上报：`callback_control_enabled=false`、`log_sample_enabled=false`、`stop_notify_mode=sync`、`client_error_report_mode=sync` 或省略（按变更前值）。
   - TLS/零拷贝：`require_tls` 与 TLS 热更新恢复变更前配置；FramePool/所有权发送停用并回退默认安全拷贝路径。
3. **验证回滚**：重启/切流后核对连接/认证/echo/广播正常，错误计数为 0，`clients_after`/`spaces_after`/`stop_remaining_clients` 与写池/队列/运行中计数清零，goroutine/FD/RSS 回落至基线，shadow/mismatch 计数停止增长；保存验证命令、输出、UTC 时间与配置 diff。
4. **归档与评审**：归档回滚演练/执行全部输出、配置变更记录、指标、告警与时间线；在 `summary.md` 记录触发原因、影响面、残余风险与后续动作。未在真实生产/预发执行的回滚演练不得写成生产演练通过；所有结论栏保持“待外部签核/NOT EXECUTED”。
5. **回滚触发条件**（至少包括）：未解释的 shadow mismatch、`budget_anomalies`/`force_settled_entries` 增长、认证/回调/echo/广播错误或完整率不达标、广播队列满/失败/强制关闭/清理残留不为 0、资源泄漏或重启/告警异常、配置/指纹/归档链路缺失、值班/评审要求。

#### 4.6.7 归档格式（纳入顶层 `manifest.sha256`；不记录凭据/私钥）

```
signoff-<version>-<YYYY-MM-DD>/
  shadow/
    window-meta.json            # env/stage/config_hash/git_commit/modes/采样周期/端点/开关/起止 UTC/负责人（脱敏）
    samples.jsonl               # 周期原始采样（字段见 §4.6.2；缺失记 null 或字符串“未采集/未接入”）
    logs/                       # 失配/告警/配置重载/探针原始日志摘录
    config/                     # 脱敏生效配置快照与 sha256（不含凭据/私钥）
    summary.md                  # 窗口事实、判定、失配台账、未决项（签核前填“待外部签核”）
  gray/
    S0-preprod-shadow/          # window-meta.json / samples.jsonl / probes / summary.md
    S1-prod-shadow/
    S2-canary-<pct>/            # 比例由执行方登记，目录名不得预填 PASS
    S3-canary-<pct>/
    S4-canary-<pct>/
    S5-full/
    rollback-drill/             # 演练/执行命令、配置 diff、验证输出、时间线
  environment/                  # 按 §4.1 的指纹与配置 hash
  manifest.sha256
```

`shadow/samples.jsonl` 每行一条采样记录模板（`null` 表示未采集，不得填 0；字段可按实际采集增减但须在 `window-meta.json` 说明）：

```json
{"timestamp_utc":"<UTC>","env":"<preprod|prod>","stage":"<S0..S5>","instance":"<redacted>","config_hash":"<sha256>","git_commit":"<sha>","heartbeat_scan_mode":"<recorded>","space_manager_mode":"<recorded>","recheck_auth_on_send":null,"clients":null,"spaces":null,"pending_connections":null,"global_queued_bytes":null,"auth_errors":null,"callback_errors":null,"echo_errors":null,"broadcast_errors":null,"heartbeat_scans":null,"heartbeat_index_tracked":null,"heartbeat_shadow_checks":null,"heartbeat_shadow_mismatches":null,"heartbeat_shadow_qualified":null,"heartbeat_index_rebuilds":null,"heartbeat_index_fallbacks":null,"space_manager_shadow_checks":null,"space_manager_shadow_mismatches":null,"membership_shadow_mismatches":null,"budget_anomalies":null,"force_settled_entries":null,"space_broadcast_queue_full":null,"space_broadcast_failed":null,"writer_pool_enabled":null,"writer_pool_write_errors":null,"writer_pool_force_closed":null,"goroutines":null,"fds":null,"rss_kb":null,"alerts":null,"notes":null}
```

`shadow/summary.md` 必须包含：窗口起止 UTC/流量规模/配置 hash/commit；采集端点与开关；逐项字段事实（缺失说明）；失配台账（时间/类型/计数/原始日志/根因/分类/证据/影响面/处置/评审人接受记录，未见失配须写 checks 数证明已比对）；§4.6.4 判定结果（未判定前写“待外部判定/待外部签核”）；异常/豁免/回滚演练记录；独立评审人与发布负责人签字栏（未签前“待外部签核”）。

## 5. 证据归档模板（每个场景独立目录）

建议目录结构（放入受控证据仓库或发布附件，**不提交/不记录私钥、凭据与私钥内容**；跨主机场景先将 server/Nginx 产物回传到最终归档目录）：

```
signoff-<version>-<YYYY-MM-DD>/
  manifest.sha256
  commands.sh
  environment/
    driver-fingerprint.txt
    server-fingerprint.txt
    nginx-version.txt
    nginx-effective-config.txt
    nginx-config.sha256
    nginx-key-config.txt
    cert-fingerprints.txt
    commit.txt
    git-status-porcelain.txt
    git-diff.sha256
    loadtest.sha256
  scenario-<name>/
    server.txt / server.json / server.pid / server.rc
    driver.txt / driver.json / driver.rc
    check_loadtest-<label>.txt / check_loadtest-<label>.rc
    nginx-access.log / nginx-error.log / nginx-test.txt / nginx-test.rc
    nginx-upgrade-101.count / nginx-error-grep.txt / nginx-stub-status.txt
    cert-rotation/                       # 轮换/失败保旧/过期窗口探针原始输出与时间戳
    metrics-snapshot.txt / prometheus-scrape.txt   # 如启用 metricsadmin/默认采集
    pprof/                               # 必要时 CPU/内存/goroutine pprof
    summary.md                           # 结论、阈值对照、server 字段核对、异常/豁免与批准状态（未签核前填“待外部签核”）
```

**manifest.sha256 生成与校验（在最终归档目录、所有主机产物回传/收集完成后执行；任一失败不得签核）**

```bash
set -euo pipefail
: "${ARCHIVE_DIR:?}"
cd "$ARCHIVE_DIR"
# 生成：排除 manifest.sha256 自身，按路径排序固定清单
find . -type f ! -path './manifest.sha256' -print0 | sort -z | xargs -0 sha256sum > manifest.sha256
# 校验：任一文件缺失/变更返回非零
sha256sum -c manifest.sha256
```

归档清单（逐项核对，缺失即不得签核）：

- [ ] 硬件/软件指纹（driver、server、目标硬件、Nginx 版本与配置 hash、证书 SHA-256/有效期、Go 版本与 GOMAXPROCS/GOGC、sysctl 关键项、网卡驱动/队列/ring、ulimit -n）
- [ ] 执行命令原样脚本（`commands.sh`）与 commit/工作树记录（`git rev-parse HEAD`、`git status --porcelain`、`git diff | sha256sum`）及 loadtest 二进制 `sha256sum`
- [ ] 跨主机归档约定记录（`ARCHIVE_DIR` 共享目录或 rsync/scp 回传清单）；server PID、显式停止记录与 server `.rc`；server 统一 `-server-duration 0`
- [ ] 原始 server/driver 文本与 JSON 报告（`SERVER_SNAPSHOT` / `SERVER_FINAL`、`STAGES` / cohorts、`server_stats`）；§4.2 的 perconn 与 pool4 两套 server+driver 对照原始产物（server 侧 `write_model`/`write_pool_workers` 字段可核对）
- [ ] 校验脚本原始输出与真实退出码：driver 报告用 `check_loadtest.py --role client`（含 `--rc`、`--expected-stages`、`--max-goroutines-after-slack`、`--max-fds-after`）；server 报告用 `check_loadtest.py --role server`（`--rc` 取 server.rc、带 `--max-goroutines-peak` 等资源阈值）；本地矩阵 `report.md`/`summary.json`；另附 `server.write_model`/`write_pool_workers` 人工核对记录
- [ ] 完整性/错误/资源/清理归零（Clients/Spaces/StopRemainingClients/WriterPoolPendingClients/WriterPoolOverflowWorkers/WriterPoolForceClosed/WriterPoolDrainTimeouts/goroutine/FD）原始字段与收尾回落
- [ ] TLS/mTLS/SNI 链路证据：证书指纹/有效期、轮换新握手生效、失败保旧/回滚探测、过期窗口起止 UTC 与恢复记录
- [ ] Nginx 链路证据：版本、`nginx -T` 生效配置与 `nginx-config.sha256`、关键指令（超时/缓冲/Upgrade/upstream/ssl/listen）、`nginx -t` 退出码、access/error 日志、101 Upgrade 与 upstream 错误统计、stub_status（如启用）
- [ ] 生产/预发长期 shadow 与灰度放量证据（§4.6）：`shadow/window-meta.json`、`samples.jsonl`、失配台账与解释、`gray/S0..S5` 阶段记录、回滚演练记录与验证输出；缺失任一窗口/原始采样/失配解释/回滚记录不得签核，相关结论保持“未完成/待外部签核”
- [ ] 场景形态矩阵（§3）逐项状态与未跑项说明
- [ ] 阈值/口径对照（引用 `slo_decision_2026-12-29.md` §2/§8，未修改冻结阈值；任何阈值变更须另附评审记录）
- [ ] 异常、豁免、回滚演练与风险接受记录
- [ ] 独立评审人/发布负责人签字栏（**未签字前保持“待外部签核”**）
- [ ] 归档文件 `manifest.sha256` 已生成，且 `sha256sum -c manifest.sha256` 校验通过并保存输出

## 6. 验收口径与边界

1. **硬门禁**：连接/认证/echo/广播完整率、0 错误、广播队列满/失败/写错误/强制关闭/清理归零（按 SLO §5 与慢消费者矩阵脚本判定）；资源（goroutine/FD/RSS/CPU）记录峰值与收尾回落。
2. **延迟口径**：Tier A（10k p99≤100ms、20k p99≤300ms + p50≤10ms）与 Tier C 同机上界（10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms）为 **N100 4 核内部验收/观测口径**；Tier B ≤20k 严格阈值（写等待等）不变；50k 为 Tier D 容量证据，无延迟承诺。对外 SLA 须在独立 driver/真实网络/目标硬件复测后另立签核。
3. **禁止项**：不得以本地 loopback、单次 smoke、同机 driver 或温度/噪声样本替代独立环境门禁；不得修改冻结阈值而不留评审记录；不得伪造 PASS、数值、签名或未执行命令结果；未签核前所有对外表述必须保留“本地/待外部签核”限定。
4. **与代码批次的关系**：本模板对应 PRF-6c 独立轨，签核依赖外部资源，不作为 PRF-6a/6b 代码完成的阻塞门禁；但未完成前不得宣称外部 SLA 已达成。
5. **执行/校验边界同步**：命令按主机拆分（server/Nginx/driver 各自独立块），server 统一 `-server-duration 0` + server 主机显式停止并保存 server rc；driver 报告使用 `check_loadtest.py --role client`（真实 `--rc` + 收尾资源参数），server 报告使用 `check_loadtest.py --role server`（`--rc` 取 server.rc + 资源阈值；`--kind` 可省略），另人工核对 `server.write_model`/`write_pool_workers`；缺 server/driver rc、硬件/配置指纹、校验原始输出或 `manifest.sha256` 校验记录不得签核。

## 7. 已知未关闭项清单（源自 review PF-14 与 SLO §9，保持既有状态）

| 跟踪项 | 既有状态（已记录） | 处置边界（签核前） |
|---|---|---|
| 独立 driver 主机 / 真实网络 / 目标硬件复测与外部评审签字 | **未完成 / 待外部签核**（SLO §6；review PF-14） | 按本模板执行并归档原始证据；未签核保持“未完成”，不宣称对外 SLA |
| Tier B pool4 20k 写等待 p99≈125.8ms 超 ≤20k 100ms 目标 | **既有未达标记录**（review:103,157；SLO §9；`writer_pool_workers_ab_2026-12-27.md:92`） | ≤20k 严格阈值不变；保持显式披露，待 PRF-5/专项优化后复测评审 |
| Tier A pool16 10k p99≈105ms 超 100ms、20k≈279ms 紧邻 300ms 边界 | **既有未达标/边界记录**（SLO §2/§9；review:157） | pool16 非默认候选；阈值冻结不变，不将边界记录视为达标 |
| Tier C pool4/pool16 同机记录门槛部分超界 | **既有记录**（SLO §2/§9；review:157,184） | 同机数据不写成正式 SLA；对外值待本模板签核 |
| 慢消费者隔离瞬态 fast p99 1.8–4.7s（大消息） | **既有边界披露**（SLO §6/§9；review:185；`slow_consumer_large_message_eval_2026-12-29.md`） | 新模板 fast cohort 完整率 100%，瞬态延迟边界仍需专项优化/评审，不改为延迟承诺 |
| 50k 仅本地 loopback 容量证据、无延迟承诺（30m/1h 本地 PASS） | **既有边界记录**（SLO §2 Tier D/§6/§9；review:157） | 仅功能/资源/回收硬门禁与容量回归参考；真实生产网络/独立 driver/目标硬件/外部签核未完成 |
| `slo_decision_2026-12-29.md:125` pool16 50k 口径不一致 | **已在 PRF-1 治理中统一（2026-12-30/31）** | 保留 §8 冻结/变更记录与 §9 未达标跟踪；不改变数值承诺 |
| 默认观测导出边界（`WriterPool*`/`SpaceManagerShadow`/广播阶段指标） | **opt-in API 已提供；metricsadmin `broadcast_metrics` 开关已接入（PRF-6b 部分）**；默认 `prometheus.MetricsText`/`Handler` 未改 | 默认端点是否合入由 PRF-2 决策评审；本签核需记录实际采集端点与开关状态 |

## 8. 参考文档

- [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md)（PRF-6c 职责、PRF-6b 观测导出、PRF-1 门禁）
- [`performance_architecture_review_2026-12-30.md`](performance_architecture_review_2026-12-30.md)（PF-13/PF-14 与已记录未达标项）
- [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md)（Tier A/B/C/D、验收命令、§6 未关闭项、§8 阈值冻结、§9 跟踪清单）
- [`../design/evidence_boundaries_2026-12-29.md`](../design/evidence_boundaries_2026-12-29.md)（本地 loopback/N100 边界与非正式签核声明）
- [`../design/observability_monitoring_2026-12-29.md`](../design/observability_monitoring_2026-12-29.md)（采集/告警与 metricsadmin 开关）
- [`../design/release_signoff_preprod_gray_soak_2026-12-28.md`](../design/release_signoff_preprod_gray_soak_2026-12-28.md)（本地灰度/长稳记录与外部缺口）
- [`../../scripts/loadtest/README.md`](../../scripts/loadtest/README.md)（loadtest 参数与独立进程/mTLS 用法）
- [`prf2_defaultization_decision_2026-12-31.md`](prf2_defaultization_decision_2026-12-31.md)（默认化决策表，全部候选默认未批准）
