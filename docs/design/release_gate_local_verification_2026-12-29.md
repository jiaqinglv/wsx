# Release Gate 本地等价复核记录（2026-12-29）

> **2026-12-29 后续更新**：远端 `Release Gate` 已通过受控 tag 实际触发并全绿——修复 `release-gate` 在 `releasecheck`（内部 `GOPROXY=off`）前缺少 `go mod download` 预热模块缓存的问题（`8d12b24`，诊断 annotation 改进 `c7a5240`）后，run `52514471246`（head `8d12b24`）`lockgraph`/`coverage`/`leak`/`vulncheck`/`release-gate` 5/5 job success（**仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`**）。远端实跑与本地 Kratos 部署验证记录见 [`kratos_deployment_validation_2026-12-29.md`](kratos_deployment_validation_2026-12-29.md) §6；下方 §1–§4 保留 2026-12-29 较早时点的本地等价复核记录。

> 状态：**本地等价复核记录，不是远端 `release.yml` 实跑，也不构成发布签核**。本文记录 2026-12-29 对 `.github/workflows/release.yml` 各 job 的门禁项、对应命令、本地实际执行情况与已有远端 CI 结果；未实际执行的项明确标注“未执行”，不以本地等价替代远端 release workflow。
>
> 记录基线：`main` `9f67227`（`fix: 修复 OnConnect/OnAuth 槽位释放顺序与异步收尾重复协程竞态`）；当前仓库 HEAD 为 `e24faca`，本记录不代表当前 HEAD 已重新验证。本地工具链：`go1.27.5-X:nodwarf5 linux/amd64`。事实来源：GitHub Actions API（CI run `52474423961`、Nightly run `52459486644`、`release.yml` runs）与本地 `releasecheck`/`lockgraph` 执行结果。

## 1. release.yml job 与本地等价对照

`.github/workflows/release.yml` 由 `v*` tag push 或 `workflow_dispatch` 触发，包含 `release-gate`（needs `lockgraph`/`coverage`/`leak`/`vulncheck`）、`lockgraph`、`coverage`、`leak`、`vulncheck` 五个 job。

| release.yml job / step | workflow 命令（等价入口） | 本地执行情况（2026-12-29） | 最近远端结果（CI run `52474423961`，`9f67227`） | 说明 |
|---|---|---|---|---|
| `release-gate` / `Run releasecheck`（`.github/workflows/release.yml:45-48`） | `go run scripts/releasecheck/main.go -base "$RELEASE_BASE"`（`RELEASE_BASE` 由上一 tag 解析） | **已本地执行**：`go run scripts/releasecheck/main.go`（无 `-base`，比较范围回退 `HEAD^..HEAD`）退出码 0，输出 `releasecheck: OK`；六步全过（docs baseline and links、gofmt、go.mod verify and immutability、go vet、key contract tests、diff whitespace） | `lint` job success（`.github/workflows/ci.yml:62-65` 含同名 releasecheck 步骤） | 本地未解析 tag 前缀，使用默认 `HEAD^..HEAD`；不能替代 tag 上 `release.yml` 实跑 |
| `release-gate` / `Full race compatibility regression`（`:50-51`） | `go test -race -count=1 -timeout=10m -shuffle=on ./...` | **未单独执行**（本次仅以已有 CI 结果核对） | `test-race` job success（CI 命令为 `go test -race -count=1 -timeout=5m -shuffle=on ./...`，另含关键并发包 race `-count=3`） | CI `test-race` 覆盖同范围但超时参数为 5m；本地未重跑不能写成“本地通过” |
| `release-gate` / `Full ws_faultinject race regression`（`:53-54`） | `go test -tags ws_faultinject -race -count=1 -timeout=12m -shuffle=on ./...` | **未单独执行** | `faultinject` job success（同命令） | 以 CI run `52474423961` 结果为准 |
| `release-gate` / `ws_faultinject race stress - critical concurrent packages`（`:56-60`） | `go test -tags ws_faultinject -race -count=3 -timeout=15m -shuffle=on . ./connect ./internal/pkg/pool` | **未单独执行** | `faultinject-stress` job success（同命令） | 以 CI run `52474423961` 结果为准 |
| `lockgraph` / `Check lockgraph baseline`（`:84-85`） | `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` | **已本地执行**：退出码 0，输出 `lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`（**历史基线执行记录**；当前基线为 **119 节点 / 103 边 / 197 未解析**（100/56/157 为历史），HEAD `e24faca`） | `lint` job success（CI 含同名 lockgraph 步骤） | 本地与 CI 一致 |
| `coverage` / `Test coverage (100% per package)`（`:100-153`） | 遍历 `go list ./...`，逐包 `go test -count=1 -timeout=5m -coverprofile=...`，`go tool cover -func` 断言每包 `total >= 100%` | **未单独执行** | `coverage` job success（同命令，覆盖率偶发漏覆盖修复已合入 `9f67227` 所在提交链） | 本地未重跑，不声称本地通过 |
| `leak` / `Goleak helper and targeted leak tests`（`:168-184`） | `go test -count=1 -timeout=8m -v ./internal/goleakutil`；`go test -count=1 -timeout=8m -v -run 'Test.*(Leak\|Goroutine\|Goleak)' ./...` 并断言 `TestGoleakVerifyNoneClean` 与至少一个 PASS | **未单独执行** | `leak` job success（同命令） | 以 CI run `52474423961` 结果为准 |
| `vulncheck` / `Run govulncheck`（`:199-215`） | `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...`；随后校验 `go.mod`/`go.sum` 未被修改 | **未单独执行** | `vulncheck` job success（同命令） | 需联网运行 `go run pkg@version`；本次未在本地重跑 |

## 2. 本地工作区门禁

| 命令 | 结果 |
|---|---|
| `go run scripts/releasecheck/main.go` | 退出码 0；`releasecheck: OK`（docs baseline and links / gofmt / go.mod verify and immutability / go vet / key contract tests / diff whitespace） |
| `go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json` | 退出码 0；`lockgraph: OK (80 nodes, 42 edges, 143 unresolved)`（**历史基线执行记录**；当前为 **119 节点 / 103 边 / 197 未解析**（100/56/157 为历史），HEAD `e24faca`） |
| `git diff --check` | 文档更新后复跑退出码 0，无空白错误 |

## 3. 与远端 release.yml 实跑的差异与边界

- `release.yml/runs` 远端 API 当时 `total_count=0`（无 tag push/手动触发运行记录）；`release-gate` job 当时未在远端实际执行。**2026-12-29 后续当前状态**：修复 release-gate 缺 `go mod download` 预热模块缓存后，已通过受控 tag 实跑 run `52514471246`（head `8d12b24`）**5/5 job success**；该 run 仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca` 已重新通过 Release Gate。
- CI run `52474423961` 是 `push` 到 `main` 触发的 `CI` workflow（9/9 job success），**不是 `release.yml`**；其 `lint`/`test-race`/`coverage`/`leak`/`faultinject`/`faultinject-stress`/`vulncheck` job 与 release.yml 的门禁命令同源或高度重叠，但不能产生 release workflow run 记录。
- 本地只实际执行了 `releasecheck` 与 `lockgraph -check`；`coverage`、`leak`、`vulncheck`、全量 race、全量 `ws_faultinject` race、关键包 `-count=3` 本次**未在本地单独执行**，结果引用 CI run `52474423961`，不伪造本地 PASS。
- `release.yml` 的 `release-gate` 还会解析上一 tag 作为 `RELEASE_BASE`，并在 tag commit 上执行完整门禁；本地无 tag 范围复核与文档工作区复核不等价于该路径。
- 因此本文记录时点 **`release.yml` 远端实跑复核为未完成外部/发布项**；**2026-12-29 后续已由受控 tag 实跑 run `52514471246`（head `8d12b24`）5/5 success 关闭**（仅覆盖历史提交，不代表当前 HEAD `e24faca`；后续正式发布 tag 仍应按发布流程复跑）。

## 4. 结论

本地等价复核确认：`releasecheck` 与 `lockgraph -check` 在记录时点 `9f67227` 工作区通过，CI run `52474423961` 9/9 success 提供其余门禁项最近远端结果；记录时点 `release.yml` 本身 `total_count=0`，仍需 tag/手动实跑（**不得以本地等价或 CI 全绿替代远端 `release.yml` 实跑结论**）。**2026-12-29 后续当前状态**：`release.yml` 已通过受控 tag 实跑 run `52514471246`（head `8d12b24`）5/5 success，该项关闭；该 run 仅覆盖历史提交 `8d12b24`，不代表当前 HEAD `e24faca`。
