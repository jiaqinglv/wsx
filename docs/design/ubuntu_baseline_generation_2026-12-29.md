# ubuntu-latest 固定环境基准基线自动生成（2026-12-29）

> 状态：**workflow 已在 ubuntu-latest 真实执行成功（run `52446986163`，`head_sha=da2a9a7`），生成基线已取回并替换 `testdata/bench/1.27.5-linux-amd64-wsx.txt`（sha256 `82b45bff07a61bcfd6f36e5c77ffb1cc2d76ed6aa17c62e4efff15eebb063b78`，cpu `INTEL(R) XEON(R) PLATINUM 8573C`，分支 `ci-bench-baseline` commit `1323e11`）**。同时修正 nightly：benchstat 输入去 `cpu:` 行避免不同 runner CPU 型号被认为不同组而无法比较，并增加 `push: paths: testdata/bench/*-linux-amd64-wsx.txt` 触发复核。取回基线后的 Nightly 复核已通过：push 基线触发的 Nightly run `52459486644`（`86d679d`，event=push）**completed success**，benchstat/allocs 门禁在 ubuntu-latest 通过。

## 1. nightly 失败诊断（run 52428671798 / c5980c4）

### 1.1 可获得的公开证据

- 公开 GitHub API `GET /repos/jiaqinglv/wsx/actions/runs/52428671798` 返回：
  - `name=Nightly`，`event=schedule`，`head_branch=main`，`head_sha=c5980c46ef6c401c218b9447b54fd7533714e976`，`conclusion=failure`。
- `GET /repos/jiaqinglv/wsx/actions/runs/52428671798/jobs` 返回 job `nightly`（job id `162182406145`）：
  - step 1 Set up job success；step 2 Checkout success；step 3 Set up Go success；
  - **step 4 `Benchmark nightly - benchstat time/allocs gate` failure**（`01:53:39Z`–`01:54:38Z`，约 59s）；
  - step 5–7 skipped；step 8–9 Upload failure artifacts success（空 artifacts，`total_count=0`）。
- 公开 check-run annotations 仅有 `Process completed with exit code 1.`，没有具体 stderr 行。
- `GET /repos/jiaqinglv/wsx/actions/runs/52428671798/logs` 返回 `403 {"message":"Must have admin rights to Repository."}`；仓库 HTML job 页面也不含日志内容。未尝试绕过权限，因此无法直接看到失败步骤的具体报错行。

### 1.2 基于代码逻辑的证据链与最可能原因

在失败提交 `c5980c4` 上：

- `go.mod` 声明 `go 1.26.12`；`testdata/bench/` 下与 glob 匹配的基线唯一为 `testdata/bench/1.26.12-linux-amd64-wsx.txt`（`1.27.5-linux-amd64-wsx.txt` 是后续提交 `431fb10` 才新增）。
- 该基线文件头为 `# Go go1.26.12 linux/x86_64 benchmark baseline (generated with go.mod toolchain)`，但 `cpu: Intel(R) N100`，即 **本地 N100 provenance**，不是 `ubuntu-latest` 生成。
- **诊断时点** `HEAD` 的 `go.mod` 已为 `go 1.27.5`，对应唯一基线 `testdata/bench/1.27.5-linux-amd64-wsx.txt` 当时同样标注 `cpu: Intel(R) N100`（本地 N100 provenance），所以即使 `c5980c4` 之外的后续 nightly 运行，只要仍在 `ubuntu-latest` 上对比 N100 基线，同一问题仍存在。**当前状态（后续已修复）**：该文件已替换为 ubuntu-latest 生成的基线（首行 `generated on ubuntu-latest`、`cpu: INTEL(R) XEON(R) PLATINUM 8573C`，sha256 `82b45bff...`）。
- 三个基线文件的基准名/采样格式/allocs 值检查（`1.25.0-linux-amd64-410ee6f.txt`、`1.26.12-linux-amd64-wsx.txt`、`1.27.5-linux-amd64-wsx.txt`）：
  - 5 个期望基准名全部存在，均 6 次采样，每行均含 `ns/op B/op allocs/op`；
  - allocs 值（6 次采样范围）：`BenchmarkCheckHeartbeat10000=0`、`BenchmarkMapRangeInto1000=0`、`BenchmarkSpaceSendAll100=1`、`BenchmarkClientConnectSendData=4`（1.27.5 有一条 `3`，其余 `4`）、`BenchmarkPoolSubmit=5`；
  - 因此基线结构本身不会触发“名称缺失/缺 `allocs/op`/baseline 数量不为 1”这些早失败分支（`c5980c4` 时 `1.26.12-linux-amd64-wsx.txt` 与版本匹配且唯一）。
- step 4 逻辑（`.github/workflows/nightly.yml:37-171`）顺序：先跑 3 条 `go test -run '^$' -bench ... -benchmem -benchtime=1s -count=6 -timeout=15m`（根包 3 个基准 + `./connect` + `./internal/pkg/pool`），再 glob 基线，再 awk allocs 门禁，再 `go run golang.org/x/perf/cmd/benchstat@v0.0.0-20251112180420-cfbd823f7301 -alpha 0.05 -format csv`，最后解析 CSV `sec/op` 的 `geomean` 行并要求 delta 非 `~` 且 `<= +10%`。（**2026-12-31 更新**：nightly awk 已修复为按 `pkg:` 分段逐包校验，要求每个包都存在 `geomean` 行、delta 非空且不为 `~`/`?`，任一包缺失/不可用/超过 `+10%` 均失败；见 `docs/design/ubuntu_baseline_generation_2026-12-29.md` §5 与 `nightly.yml`。）
- step 4 耗时约 59s，说明三条基准命令大概率已执行完（3 包 × 6 次 × ≥1s 采样加编译），失败点更靠后：allocs awk 或 benchstat 时间门禁。
- 最可能原因：**跨机器基线不可比导致 `sec/op` 门禁失败**：
  1. `ubuntu-latest` 与 N100 单核性能/共享负载差异使根包基准 `sec/op` geomean 相对 N100 基线超过 `+10%`，触发 `ERROR: benchmark sec/op geomean regression ... > 10%`；
  2. 或者 6 次采样方差较大/跨机器差异导致 benchstat 输出 `geomean` delta 为 `~`，触发 `ERROR: benchstat sec/op geomean comparison unavailable: ~`（nightly awk 明确把 `~` 判失败）；
  3. 次要可能：allocs 门禁受工具链/环境差异影响（虽然 N100 基线 allocs 与当前期望一致，但这不是设计目标；官方 ubuntu 基线应消除该不确定项）。
- 结论：**根因是基线 provenance 与 nightly runner 不一致（N100 vs ubuntu-latest），不是基准名/文件格式缺失**。不能通过修改门禁阈值或伪造数值解决，必须在 `ubuntu-latest` 用 `go.mod` 同版本真实生成基线。

## 2. 新增 workflow 设计（`.github/workflows/bench-baseline.yml`）

- 触发：
  - `push` 且路径仅匹配 `.github/workflows/bench-baseline.yml`（本文件合入 main 时自动触发一次；后续修改该 workflow 也会触发）；
  - `workflow_dispatch`（手动在任意分支/标签 ref 上触发）。
- 权限与 runner：
  - 顶层 `permissions: contents: write`（仓库默认只读时也能用 `GITHUB_TOKEN` 推送分支）；
  - `runs-on: ubuntu-latest`，`actions/setup-go@v5` + `go-version-file: go.mod`（得到与 `go.mod` 一致的 Go 版本）。
- 生成步骤：
  - 与 nightly 完全相同 3 条命令、5 个基准、参数 `-benchmem -benchtime=1s -count=6 -timeout=15m`；
  - 不调用 `benchstat`、不解析 `go.mod` 浮动版本、不修改 `go.mod/go.sum`（生成后显式 `git diff --quiet -- go.mod go.sum` 校验）；
  - 输出文件名为 `testdata/bench/$(go env GOVERSION | sed 's/^go//')-linux-amd64-wsx.txt`，首行 `# Go <goX.Y.Z> linux/x86_64 benchmark baseline (generated on ubuntu-latest)`，后接三个包原始 `go test` 输出（含 `goos/goarch/pkg/cpu` 与 6 行采样、PASS/ok）；
  - 校验 5 个期望基准均命中、每条基准行均存在 `allocs/op`，并打印每个基准样本数与最大 `allocs/op`、文件 `sha256`、文件内容摘要（头部/pkg/cpu）。
- 提交推送步骤：
  - `actions/checkout@v4` 使用默认 `persist-credentials: true`，`fetch-depth: 0`；
  - `git config user.name "github-actions[bot]"` + `user.email "41898282+github-actions[bot]@users.noreply.github.com"`；
  - 只 add 基线文件并提交，不触碰其他文件；`git push origin HEAD:ci-bench-baseline` 推送到独立分支 `ci-bench-baseline`（不推 `main`，避免分支保护与 push paths 触发的循环）；
  - push 失败时把 stderr/stdout 写入 `artifacts/bench-baseline/push-error.log` 并打印明确错误，同时 `if: failure()` 上传 artifact `bench-baseline-<run_attempt>`（包含生成的基线文件与 push 错误日志），便于无写权限时人工取回；
  - 生成文件后总是复制一份到 `artifacts/bench-baseline/`，即使后续 commit/push 失败也能从 artifact 获取真实生成结果。

## 3. 触发与取回流程（主代理/发布执行者操作）

1. 提交并推送 `.github/workflows/bench-baseline.yml`（及本设计文档）到 `main`；push 本 workflow 文件即触发 `Bench baseline (ubuntu-latest)`。也可在 Actions 页面手动 `Run workflow`。
2. 等待 workflow 成功（约 1 分钟内完成 3 包基准 + 推送分支）。
3. 取回生成的真实基线（不要手工改数值）：
   ```bash
   git fetch origin ci-bench-baseline
   git show origin/ci-bench-baseline:testdata/bench/<go-version>-linux-amd64-wsx.txt > testdata/bench/<go-version>-linux-amd64-wsx.txt
   sha256sum testdata/bench/<go-version>-linux-amd64-wsx.txt
   # 核对文件头 # Go ... generated on ubuntu-latest、cpu 为 GitHub runner CPU、5 个基准各 6 行、每行 allocs/op
   git diff -- testdata/bench/
   git add testdata/bench/<go-version>-linux-amd64-wsx.txt
   # 按仓库流程提交到 main（注意避免覆盖历史 1.25/1.26 基线证据）
   ```
   若 `ci-bench-baseline` 分支已存在导致 push 被拒，workflow 会上传 artifact；从 Actions artifact 下载真实生成文件后按上述方式提交即可（或先删除旧分支再 dispatch）。
4. 提交到 `main` 后复核 nightly：
   - 在 Actions 手动触发 `Nightly`（或等待下一次 schedule），确认 step 4 `Benchmark nightly - benchstat time/allocs gate` 通过；
   - 确认日志中 `Using benchmark baseline: testdata/bench/<go-version>-linux-amd64-wsx.txt`、allocs 5 项 `OK`、`OK: benchmark sec/op geomean delta ...`；
   - 保留旧的 N100 基线 `1.25.0-linux-amd64-410ee6f.txt`、`1.26.12-linux-amd64-wsx.txt` 作为历史证据。

## 4. 本地验证步骤与结果

- **YAML 解析**：`python3 -c "import yaml; ..."` 使用 `yaml.safe_load` 解析 `.github/workflows/bench-baseline.yml`，确认 jobs/steps/run 结构；注意 PyYAML 1.1 会把顶层 `on:` 解析成布尔键 `True`，属于 PyYAML 行为，不影响 GitHub Actions。
- **脚本静态检查**：从解析后的 YAML 提取每个 `run:` 块，用 `bash -n` 检查语法；本地没有 `shellcheck`/`actionlint`，未安装额外工具。
- **核心逻辑模拟**：在临时目录用桩 `go` 命令模拟 `go env GOVERSION`（`go1.27.5`）和 `go test` 输出 5 个基准各 6 次采样，执行生成步骤脚本，验证：
  - 生成文件名/首行头/5 个基准各 6 行且每行含 `allocs/op`；
  - 缺失基准或 `allocs/op` 时校验按预期失败；
  - 打印 sha256 与摘要逻辑正常。
- **releasecheck**：本地执行 `go run scripts/releasecheck/main.go`，确认新增 workflow/文档未破坏文档基线/链接/gofmt/go.mod 只读/契约测试等工作区门禁（执行结果记录见最终交付说明）。
- **未在本地执行**：本机不是 `ubuntu-latest`，本地 Go 为 `go1.27.5-X:nodwarf5`（带自定义后缀，与 CI `go.mod` 版本字符串不一致），因此**不能在本地冒充或生成 ubuntu 基线数值**；所有基线数值必须来自 GitHub Actions ubuntu-latest 的真实运行输出。

## 5. 边界与未完成项

- 本文与新增 workflow 只解决**基线生成自动化**，不修改 `.github/workflows/nightly.yml` 门禁逻辑、不修改根包 Go 代码/`go.mod/go.sum`。
- **历史记录**：在真实 ubuntu 基线被取回并合入 `main` 之前，`ubuntu-latest` 正式基线当时为未完成；不得伪造数值或声明 nightly 已通过。**当前状态（2026-12-29 后续）**：真实 ubuntu 基线已由 run `52446986163` 生成并取回/合入 `testdata/bench/1.27.5-linux-amd64-wsx.txt`（sha256 `82b45bff...`，cpu Xeon 8573C），Nightly push 复核 run `52459486644` 已 **completed success**，该项已关闭。
- 本任务（生成 workflow 设计时点）未执行任何 `git commit`/`git push`；`ci-bench-baseline` 分支已由 workflow 真实运行产生，基线文件后续已取回并合入仓库（当前文件可核对 sha256 `82b45bff...`）。
- 历史残余观察（**已修复，2026-12-31 工作树**）：当时 `nightly.yml` 的 awk 在 benchstat 按包分段输出中遇到每个包的 `geomean` 行都会覆盖 `delta`，最终只保留**最后一个包**的 `sec/op` geomean delta；当前已改为按 `pkg:` 逐包校验（记录 `checked`/`bad`），任一包缺少 `geomean` 行、delta 为空/`~`/`?`、无法解析或 `> +10%` 均失败，全部包通过才成功。`geomean` 为 `~`（统计不显著）仍按失败处理；如需调整门禁语义，需另行评审（workflow 由其他代理负责，本文仅记录）。
