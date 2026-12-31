# PRF-6c 独立签核与证据归档模板（2026-12-31）

> **状态：模板 / 待外部签核 / 未完成（TEMPLATE ONLY — PENDING EXTERNAL SIGN-OFF）。** 本文仅提供独立 driver 主机、真实网络、TLS/Nginx 与目标硬件的签核清单、命令与证据归档模板；**不包含任何 PASS 结论、外部签名或实测结果，不得填写为已完成/已签核**。所有签核栏在外部环境实跑并归档原始证据前必须保持“待填/待外部签核/未完成”。本文不改变既有 SLO 数值承诺与阈值冻结口径（见 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §8）；N100 本地 loopback 证据边界见 [`../design/evidence_boundaries_2026-12-29.md`](../design/evidence_boundaries_2026-12-29.md)。
>
> - 日期：2026-12-31；对应整改方案 [`performance_architecture_fix_plan_2026-12-30.md`](performance_architecture_fix_plan_2026-12-30.md) PRF-6c（PF-14 签核/文档部分）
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
| 监控采集方式（metricsadmin/Prometheus 抓取端点、周期）与开关 `writer_pool_metrics`/`broadcast_metrics` | 待填 |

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
| 慢消费者矩阵 0/1/5/10% × workers 1/4/8/16 | **独立 driver 主机** | ws 真实网络 | **目标硬件** | 本地 16/16 历史；独立环境 **未完成** |
| TLS / wss | **独立 driver 主机** | 真实证书（非自签 loopback） | **目标硬件** | **未完成 / 待外部签核** |
| mTLS + SNI（含证书轮换/失败保旧/过期窗口） | **独立 driver 主机** | 目标 TLS 终止（Nginx 或直连） | **目标硬件** | 本地 harness 历史；部署侧 **未完成** |
| Nginx 反向代理（含 WebSocket Upgrade、超时/缓冲、负载均衡） | **独立 driver 主机** | Nginx → 目标 server | **目标硬件** | **未完成 / 待外部签核** |
| 生产长期 shadow（心跳 index/shadow、SpaceManager/版本 shadow 零失配） | 生产/预发与真实流量 | 生产链路 | **目标硬件** | **未完成 / 待外部签核** |

## 4. 执行命令模板（外部环境按实际地址/参数填写后执行）

> 以下命令为基于仓库现有 harness 的模板（参见 [`../../scripts/loadtest/README.md`](../../scripts/loadtest/README.md) 与 [`slo_decision_2026-12-29.md`](slo_decision_2026-12-29.md) §5）；执行前请记录 §2 指纹并把原始输出保存到 §5 归档目录。命令统一使用 shell 变量（`$ARCHIVE_DIR`、`$SERVER_ADDR`、`$SERVER_URL` 等），按 §4.1 设置并 export；跨主机执行时在对应主机设置同名变量。不得把模板命令写成已执行结果。

### 4.1 构建与基线记录（先设置 shell 变量）

```bash
set -euo pipefail
# 必填：证据归档目录与目标环境地址；禁止用 loopback 地址做外部签核
export ARCHIVE_DIR="${ARCHIVE_DIR:?set ARCHIVE_DIR to the evidence archive directory}"
export SERVER_ADDR="${SERVER_ADDR:?set SERVER_ADDR (listen address on target server)}"
export SERVER_URL="${SERVER_URL:?set SERVER_URL (ws:// real-network endpoint)}"
mkdir -p "$ARCHIVE_DIR"

# 记录指纹（在对应机器执行，输出存档）
uname -a
lscpu
free -h
ip -s link
go version
go env GOMAXPROCS GOGC
ulimit -n
git rev-parse HEAD

# 构建 loadtest（独立 driver 与 server 使用同一 commit）
go build -o /tmp/wsx-loadtest ./scripts/loadtest
```

### 4.2 独立 driver / 真实网络：server-only 与 driver-only

```bash
# 【server 目标硬件】启动服务端（示例：性能 profile + pool4；地址/端口按目标部署）
/tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen "$SERVER_ADDR" -server-duration 180s \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out "$ARCHIVE_DIR/server.json" > "$ARCHIVE_DIR/server.txt" 2>&1

# 【独立 driver 主机】10k/20k 爬坡（SERVER_URL 为真实网络非 loopback 地址）
set +e
/tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url "$SERVER_URL" \
  -mode ramp -stages 10000,20000 -hold 5s \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 16 \
  -stagger-echo=true \
  -out "$ARCHIVE_DIR/driver-10k-20k.json" > "$ARCHIVE_DIR/driver-10k-20k.txt" 2>&1
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/driver-10k-20k.rc"
# 对照：默认 per-conn 路径（去掉 -write-model pool -write-workers 4，或 -write-model perconn）
```

### 4.3 50k 容量 / 长稳 soak（独立环境，30m/1h 由执行方确认窗口）

```bash
# server：-server-duration 0 表示运行直到收到 SIGINT/SIGTERM（避免固定 duration 不足覆盖 ramp+hold+排空）；
# 长稳时长由 driver 的 -hold（示例 60m）控制，driver 结束并完成 drain 后向 server 发送 SIGINT/SIGTERM 优雅停止。
/tmp/wsx-loadtest -role server -profile performance \
  -config example/config.performance.json \
  -listen "$SERVER_ADDR" -server-duration 0 \
  -stats-interval 2s -broadcast-interval 1s \
  -write-model pool -write-workers 4 \
  -out "$ARCHIVE_DIR/soak-server.json" > "$ARCHIVE_DIR/soak-server.txt" 2>&1 &
SERVER_PID=$!
# 若 server 与 driver 位于不同主机，由操作方在 server 主机记录 PID 并在 driver 完成后执行同样信号。

# driver（独立主机；先按 §4.1 设置 SERVER_URL）
set +e
/tmp/wsx-loadtest -role client -profile performance \
  -config example/config.performance.json \
  -server-url "$SERVER_URL" \
  -mode ramp -stages 50000 -hold 60m \
  -send-interval 2s -broadcast-interval 1s -ramp-workers 64 \
  -max-goroutines 300000 \
  -out "$ARCHIVE_DIR/soak-driver.json" > "$ARCHIVE_DIR/soak-driver.txt" 2>&1
rc=$?
set -e
printf '%s\n' "$rc" > "$ARCHIVE_DIR/soak-driver.rc"

# driver 完成并排空后，优雅停止 server（跨主机时在 server 主机执行 kill -INT "$SERVER_PID" 或 Ctrl-C）
kill -INT "$SERVER_PID"
wait "$SERVER_PID"
```

### 4.4 TLS / mTLS+SNI / Nginx 链路

```bash
# 设置证书/地址变量（使用预发/测试证书，不记录私钥内容）
: "${SERVER_CERT:?set SERVER_CERT}"
: "${SERVER_KEY:?set SERVER_KEY}"
: "${CLIENT_CA:?set CLIENT_CA}"
: "${CLIENT_CERT:?set CLIENT_CERT}"
: "${CLIENT_KEY:?set CLIENT_KEY}"
: "${SNI_HOST:?set SNI_HOST}"
: "${WSS_URL:?set WSS_URL (wss:// real-network endpoint)}"

# 直连 TLS / mTLS+SNI（记录证书/CA SHA-256 与有效期）
/tmp/wsx-loadtest -role server -profile security \
  -config example/config.security.json -cert "$SERVER_CERT" -key "$SERVER_KEY" \
  -mtls -client-ca "$CLIENT_CA" \
  -listen "$SERVER_ADDR" -server-duration 120s -stats-interval 1s \
  -out "$ARCHIVE_DIR/mtls-server.json" > "$ARCHIVE_DIR/mtls-server.txt" 2>&1

/tmp/wsx-loadtest -role client -profile security \
  -config example/config.security.json -cert "$SERVER_CERT" -key "$SERVER_KEY" \
  -client-ca "$CLIENT_CA" -client-cert "$CLIENT_CERT" -client-key "$CLIENT_KEY" \
  -server-name "$SNI_HOST" -server-url "$WSS_URL" \
  -mode ramp -stages 50,100 -hold 15s -send-interval 2s -broadcast-interval 1s \
  -ramp-workers 16 -dial-rate 100 \
  -out "$ARCHIVE_DIR/mtls-driver.json" > "$ARCHIVE_DIR/mtls-driver.txt" 2>&1

# Nginx 链路：将 driver 的 -server-url 指向 Nginx wss 入口（记录 Nginx 配置 hash/版本），
# 同时保留 Nginx access/error 日志与 upstream 连接统计。
```

### 4.5 慢消费者矩阵与门禁校验（按目标环境调整规模/源 IP/限速）

```bash
# 独立 driver/真实网络：显式配置 --source-ips（driver 主机可用源 IP 逗号分隔）；
# 若不需要多源 IP，显式传 --source-ips ""（空字符串会省略 driver 的 -source-ips，使用系统默认源地址）。
: "${SOURCE_IPS:=}"
: "${MAX_GOROUTINES_PEAK:?set MAX_GOROUTINES_PEAK}"
: "${MAX_RSS_PEAK_KB:?set MAX_RSS_PEAK_KB}"
python3 .github/scripts/run_slow_consumer_matrix.py \
  --profile performance --config example/config.performance.json \
  --clients 10000 --stages 10000 --hold 5s \
  --send-interval 2s --broadcast-interval 1s --stats-interval 2s \
  --ramp-workers 16 --source-ips "$SOURCE_IPS" --slow-consumer-mode stall \
  --output-dir "$ARCHIVE_DIR/slow-consumer-matrix"

# 使用 §4.2 driver 的真实退出码（已写入 driver-10k-20k.rc）
rc=$(cat "$ARCHIVE_DIR/driver-10k-20k.rc")
python3 .github/scripts/check_loadtest.py --kind ramp \
  --report "$ARCHIVE_DIR/driver-10k-20k.json" --rc "$rc" --label signoff-ramp \
  --min-completeness 99.9 --max-goroutines-peak "$MAX_GOROUTINES_PEAK" \
  --max-rss-peak-kb "$MAX_RSS_PEAK_KB"
```

## 5. 证据归档模板（每个场景独立目录）

建议目录结构（放入受控证据仓库或发布附件，不提交私钥/凭据）：

```
signoff-<version>-<YYYY-MM-DD>/
  manifest.sha256
  environment/
    driver-fingerprint.txt
    server-fingerprint.txt
    nginx-version-config-hash.txt
    cert-fingerprints.txt
    commit-and-build.txt
  commands.sh
  scenario-<name>/
    server.txt / server.json
    driver.txt / driver.json
    check_loadtest-<label>.txt      # 校验器原始输出与退出码
    nginx-access.log / nginx-error.log   # 如经 Nginx
    metrics-snapshot.txt / prometheus-scrape.txt   # 如启用 metricsadmin/默认采集
    pprof/                         # 必要时 CPU/内存/goroutine pprof
    summary.md                     # 结论、阈值对照、异常/豁免与批准状态（未签核前填“待外部签核”）
```

归档清单（逐项核对，缺失即不得签核）：

- [ ] 硬件/软件指纹（driver、server、目标硬件、Nginx、证书、Go 版本与 GOMAXPROCS/GOGC）
- [ ] 执行命令原样脚本（`commands.sh`）与 commit/构建 hash
- [ ] 原始 server/driver 文本与 JSON 报告（`SERVER_SNAPSHOT`/`SERVER_FINAL`、`STAGES`/cohorts、`server_stats`）
- [ ] 校验脚本原始输出（`check_loadtest.py`/矩阵 `report.md`）与退出码
- [ ] 完整性/错误/资源/清理归零（Clients/Spaces/StopRemainingClients/WriterPoolPendingClients/WriterPoolOverflowWorkers/goroutine/FD）原始字段
- [ ] 场景形态矩阵（§3）逐项状态与未跑项说明
- [ ] 阈值/口径对照（引用 `slo_decision_2026-12-29.md` §2/§8，未修改冻结阈值；任何阈值变更须另附评审记录）
- [ ] 异常、豁免、回滚演练与风险接受记录
- [ ] 独立评审人/发布负责人签字栏（**未签字前保持“待外部签核”**）
- [ ] 归档文件 `manifest.sha256` 与可复核位置

## 6. 验收口径与边界

1. **硬门禁**：连接/认证/echo/广播完整率、0 错误、广播队列满/失败/写错误/强制关闭/清理归零（按 SLO §5 与慢消费者矩阵脚本判定）；资源（goroutine/FD/RSS/CPU）记录峰值与收尾回落。
2. **延迟口径**：Tier A（10k p99≤100ms、20k p99≤300ms + p50≤10ms）与 Tier C 同机上界（10k echo≤80ms/广播≤150ms、20k echo≤120ms/广播≤300ms）为 **N100 4 核内部验收/观测口径**；Tier B ≤20k 严格阈值（写等待等）不变；50k 为 Tier D 容量证据，无延迟承诺。对外 SLA 须在独立 driver/真实网络/目标硬件复测后另立签核。
3. **禁止项**：不得以本地 loopback、单次 smoke、同机 driver 或温度/噪声样本替代独立环境门禁；不得修改冻结阈值而不留评审记录；不得伪造 PASS、数值、签名或未执行命令结果；未签核前所有对外表述必须保留“本地/待外部签核”限定。
4. **与代码批次的关系**：本模板对应 PRF-6c 独立轨，签核依赖外部资源，不作为 PRF-6a/6b 代码完成的阻塞门禁；但未完成前不得宣称外部 SLA 已达成。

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
