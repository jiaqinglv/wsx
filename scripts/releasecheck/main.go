// Command releasecheck 运行 v2 发布前的文档/契约/静态门禁自检。
//
// 只读检查，不访问网络、不修改仓库文件：子进程统一设置 GOPROXY=off、
// GOTOOLCHAIN=local 与 -mod=readonly；若本地模块缓存不完整会直接失败而不是联网。
//
// 用法（在仓库根目录执行）：
//
//	# 本地完整检查（工作区 diff + 最近一次提交 diff 范围）
//	go run scripts/releasecheck/main.go
//
//	# CI/发布：显式指定比较基线（PR base.sha 或 push before），
//	# 会自动取 merge-base 后检查 base..HEAD 的提交范围
//	go run scripts/releasecheck/main.go -base <git-commit>
//
// 检查项：README/CHANGELOG/v2 文档基线一致性与相对链接可解析、B23 状态标记、
// gofmt、go mod verify、go.mod/go.sum 变更受控（允许 go/toolchain 版本声明、
// require 依赖版本行与 go.sum 校验和行更新，拒绝 module 路径、replace/exclude/retract
// 等结构性变更，覆盖工作区/暂存区/与 -base 的提交范围）、
// go vet、关键契约测试（go test -json 断言每个前缀至少一个 PASS，含 internal/apierror
// 同名契约用例）、以及工作区/提交范围 git diff --check。lockgraph 语义检查由 CI 的独立步骤执行（本脚本仅校验基线 JSON 可解析）。
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"
)

var goOfflineEnv = []string{
	"GOPROXY=off",
	"GOTOOLCHAIN=local",
	"GOFLAGS=-mod=readonly",
	"GIT_PAGER=cat",
}

var (
	goModDependencyLineRe = regexp.MustCompile(`^\S+ v\S+(?: // indirect)?$`)
	goSumChecksumLineRe   = regexp.MustCompile(`^\S+ v\S+ h1:[A-Za-z0-9+/=]+$`)
)

// zeroSHA 是 GitHub Actions 在新建分支/标签等场景下 before 字段可能出现的全零 SHA。
const zeroSHA = "0000000000000000000000000000000000000000"

// exitFunc 允许测试替换退出行为；生产环境即 os.Exit。
var exitFunc = os.Exit

// absPath 是 filepath.Abs 的可替换包装。
var absPath = filepath.Abs

// main 是发布检查命令行入口。
func main() {
	exitFunc(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run 解析参数并执行发布检查，返回进程退出码（0 成功/1 检查失败/2 参数错误）。
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("releasecheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("root", ".", "仓库根目录")
	base := fs.String("base", os.Getenv("RELEASECHECK_BASE"), "可选的 git 比较基线（PR base SHA / push before SHA）")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	absRoot, err := absPath(*root)
	if err != nil {
		fmt.Fprintf(stderr, "resolve root: %v\n", err)
		return 1
	}
	if err := runChecks(absRoot, strings.TrimSpace(*base)); err != nil {
		fmt.Fprintln(stderr, "releasecheck: FAIL")
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintln(stdout, "releasecheck: OK")
	return 0
}

// runChecks 执行全部发布检查项。
func runChecks(root, base string) error {
	steps := []struct {
		name string
		fn   func() error
	}{
		{"docs baseline and links", func() error { return checkDocs(root) }},
		{"gofmt", func() error { return checkGofmt(root) }},
		{"go.mod verify and immutability", func() error { return checkGoMod(root, base) }},
		{"go vet", func() error { return checkGoVet(root) }},
		{"key contract tests", func() error { return checkContractTests(root) }},
		{"diff whitespace", func() error { return checkDiff(root, base) }},
	}
	for _, step := range steps {
		fmt.Printf("==> %s\n", step.name)
		if err := step.fn(); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
	}
	return nil
}

// runCmd 执行外部命令并返回输出；测试可替换该变量。
var runCmd = execRun

// execRun 实际执行外部命令并返回合并输出。
func execRun(root string, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), goOfflineEnv...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// requireSubstrings 要求文本包含全部指定子串。
func requireSubstrings(label, doc string, wants []string, issues *[]string) {
	for _, want := range wants {
		if !strings.Contains(doc, want) {
			*issues = append(*issues, fmt.Sprintf("%s missing %q", label, want))
		}
	}
}

// readFile 读取文件内容。
func readFile(root, rel string, issues *[]string) string {
	data, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		*issues = append(*issues, fmt.Sprintf("read %s: %v", rel, err))
		return ""
	}
	return string(data)
}

// checkDocs 检查文档链接与说明。
func checkDocs(root string) error {
	var issues []string
	required := []string{
		"README.md",
		"CHANGELOG.md",
		"NOTICE",
		"LICENSE",
		"go.mod",
		"go.sum",
		"docs/README.md",
		"docs/design/v2_breaking_changes.md",
		"docs/design/defaultization_evidence.md",
		"docs/design/remaining_batches_blockers.md",
		"docs/design/remaining_batches_execution_plan_round2.md",
		"docs/design/lock_graph.json",
		".github/workflows/ci.yml",
		"scripts/lockgraph/main.go",
		"scripts/releasecheck/main.go",
	}
	for _, rel := range required {
		if _, err := os.Stat(filepath.Join(root, rel)); err != nil {
			issues = append(issues, fmt.Sprintf("missing required path %s: %v", rel, err))
		}
	}

	readme := readFile(root, "README.md", &issues)
	requireSubstrings("README.md", readme, []string{
		"## 测试与 CI 门禁",
		"CHANGELOG.md",
		"scripts/releasecheck/main.go",
		"scripts/lockgraph/main.go",
		"docs/design/v2_breaking_changes.md",
		"-tags ws_faultinject",
	}, &issues)

	changelog := readFile(root, "CHANGELOG.md", &issues)
	requireSubstrings("CHANGELOG.md", changelog, []string{
		"Unreleased",
		"v1",
		"v2",
		"回滚",
		"B20",
		"B21",
		"B23",
	}, &issues)

	v2doc := readFile(root, "docs/design/v2_breaking_changes.md", &issues)
	v2Wants := []string{"v1 默认", "回滚", "B23", "CHANGELOG.md"}
	for i := 1; i <= 13; i++ {
		v2Wants = append(v2Wants, fmt.Sprintf("V2-%d", i))
	}
	requireSubstrings("docs/design/v2_breaking_changes.md", v2doc, v2Wants, &issues)

	blockers := readFile(root, "docs/design/remaining_batches_blockers.md", &issues)
	plan := readFile(root, "docs/design/remaining_batches_execution_plan_round2.md", &issues)
	blockersBase := extractBaseline(blockers)
	planBase := extractBaseline(plan)
	if blockersBase == "" {
		issues = append(issues, "docs/design/remaining_batches_blockers.md missing 当前基线 commit")
	}
	if planBase == "" {
		issues = append(issues, "docs/design/remaining_batches_execution_plan_round2.md missing 当前基线 commit")
	}
	if blockersBase != "" && planBase != "" && blockersBase != planBase {
		issues = append(issues, fmt.Sprintf("baseline mismatch: blockers=%s plan=%s", blockersBase, planBase))
	}
	if blockersBase != "" {
		if _, err := runCmd(root, "git", "cat-file", "-e", blockersBase+"^{commit}"); err != nil {
			issues = append(issues, fmt.Sprintf("documented baseline %s is not a commit in this clone: %v", blockersBase, err))
		} else if _, err := runCmd(root, "git", "merge-base", "--is-ancestor", blockersBase, "HEAD"); err != nil {
			issues = append(issues, fmt.Sprintf("documented baseline %s is not an ancestor of HEAD", blockersBase))
		}
	}

	// 关键文档相对链接必须可解析（跳过外部 URL、锚点与代码中的非链接文本由正则限制）。
	for _, rel := range []string{
		"README.md",
		"CHANGELOG.md",
		"docs/design/v2_breaking_changes.md",
	} {
		doc := readFile(root, rel, &issues)
		for _, target := range extractMarkdownLinks(doc) {
			if skipLinkTarget(target) {
				continue
			}
			clean := strings.TrimSuffix(strings.TrimPrefix(target, "<"), ">")
			if idx := strings.IndexByte(clean, '#'); idx >= 0 {
				clean = clean[:idx]
			}
			if clean == "" {
				continue
			}
			resolved := filepath.Join(filepath.Dir(filepath.Join(root, rel)), clean)
			if _, err := os.Stat(resolved); err != nil {
				issues = append(issues, fmt.Sprintf("%s: broken local link %q: %v", rel, target, err))
			}
		}
	}

	if data, err := os.ReadFile(filepath.Join(root, "docs/design/lock_graph.json")); err == nil {
		counts, err := parseLockGraphCounts(data)
		if err != nil {
			issues = append(issues, fmt.Sprintf("docs/design/lock_graph.json invalid JSON: %v", err))
		} else {
			issues = append(issues, checkLockGraphDocs(root, counts)...)
		}
	} else {
		issues = append(issues, fmt.Sprintf("read docs/design/lock_graph.json: %v", err))
	}

	ci := readFile(root, ".github/workflows/ci.yml", &issues)
	requireSubstrings(".github/workflows/ci.yml", ci, []string{
		"fetch-depth: 0",
		"scripts/lockgraph/main.go",
		"scripts/releasecheck/main.go",
		"-tags ws_faultinject",
		"-count=3",
	}, &issues)

	if len(issues) > 0 {
		return fmt.Errorf("documentation baseline violations:\n  - %s", strings.Join(issues, "\n  - "))
	}
	return nil
}

// lockGraphCounts 是从 docs/design/lock_graph.json 读取的当前锁图规模。
type lockGraphCounts struct {
	nodes      int
	edges      int
	unresolved int
}

// lockGraphDocFiles 是必须与当前基线数字一致的权威文档；历史报告/审计快照不在此列。
var lockGraphDocFiles = []string{
	"README.md",
	"docs/README.md",
	"internal/lockgraph/README.md",
	"docs/design/state_ownership_refactor_plan.md",
	"docs/design/v2_breaking_changes.md",
}

// parseLockGraphCounts 解析基线 JSON 并统计节点/边/未解析数量。
func parseLockGraphCounts(data []byte) (lockGraphCounts, error) {
	var raw struct {
		Nodes      []json.RawMessage `json:"nodes"`
		Edges      []json.RawMessage `json:"edges"`
		Unresolved []json.RawMessage `json:"unresolved"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return lockGraphCounts{}, err
	}
	return lockGraphCounts{nodes: len(raw.Nodes), edges: len(raw.Edges), unresolved: len(raw.Unresolved)}, nil
}

// lockGraphTripleRe 匹配“N 节点 / M 边 / K 未解析”形式的状态三元组。
var lockGraphTripleRe = regexp.MustCompile(`(\d+)\s*节点\s*[/、]\s*(\d+)\s*边\s*[/、]\s*(\d+)\s*未解析`)

var historicalMarkers = []string{"历史", "上一轮", "此前", "当时", "审查时点", "旧基线", "原基线"}

// containsHistorical 判断文本是否带有历史快照标记。
func containsHistorical(s string) bool {
	for _, marker := range historicalMarkers {
		if strings.Contains(s, marker) {
			return true
		}
	}
	return false
}

// enclosingParen 返回包含 [start,end) 的最内层括号边界，未包围返回 -1。
func enclosingParen(runes []rune, start, end int) (int, int) {
	open, depth := -1, 0
	for i := start - 1; i >= 0; i-- {
		switch runes[i] {
		case ')', '）':
			depth++
		case '(', '（':
			if depth == 0 {
				open = i
				break
			}
			depth--
		}
		if open >= 0 {
			break
		}
	}
	if open < 0 {
		return -1, -1
	}
	closeIdx, depth := -1, 0
	for i := end; i < len(runes); i++ {
		switch runes[i] {
		case '(', '（':
			depth++
		case ')', '）':
			if depth == 0 {
				closeIdx = i
				break
			}
			depth--
		}
		if closeIdx >= 0 {
			break
		}
	}
	return open, closeIdx
}

// isHistoricalMatch 判断某个状态三元组是否明确标注为历史/上一轮/当时快照。
func isHistoricalMatch(line string, startByte, endByte int) bool {
	runes := []rune(line)
	start := utf8.RuneCountInString(line[:startByte])
	end := utf8.RuneCountInString(line[:endByte])
	if open, closeIdx := enclosingParen(runes, start, end); open >= 0 && closeIdx >= 0 {
		inner := string(runes[open+1 : closeIdx])
		if !strings.Contains(inner, "当前") && containsHistorical(inner) {
			return true
		}
	}
	prefix := string(runes[:start])
	if idx := strings.LastIndexAny(prefix, "；。，、\n()（）"); idx >= 0 {
		prefix = prefix[idx+1:]
	}
	if containsHistorical(prefix) {
		return true
	}
	hasCurrent := strings.Contains(prefix, "当前") || strings.Contains(prefix, "最新")
	rest := string(runes[end:])
	suffix := rest
	if idx := strings.IndexAny(suffix, "；。\n()（）"); idx >= 0 {
		suffix = suffix[:idx]
	}
	if !hasCurrent && containsHistorical(suffix) {
		return true
	}
	// “N 节点/M 边/K 未解析（历史）”直接后缀标注。
	trimmed := strings.TrimLeft(rest, " ")
	if strings.HasPrefix(trimmed, "（历史") || strings.HasPrefix(trimmed, "(历史") {
		return true
	}
	return false
}

// checkDocLockGraphCounts 校验单份文档中所有非历史 lockgraph 三元组与当前基线一致。
func checkDocLockGraphCounts(rel, doc string, want lockGraphCounts) []string {
	var issues []string
	found := false
	for lineNo, line := range strings.Split(doc, "\n") {
		for _, loc := range lockGraphTripleRe.FindAllStringSubmatchIndex(line, -1) {
			if isHistoricalMatch(line, loc[0], loc[1]) {
				continue
			}
			found = true
			nodes := line[loc[2]:loc[3]]
			edges := line[loc[4]:loc[5]]
			unresolved := line[loc[6]:loc[7]]
			got := nodes + "/" + edges + "/" + unresolved
			wantStr := fmt.Sprintf("%d/%d/%d", want.nodes, want.edges, want.unresolved)
			if got != wantStr {
				issues = append(issues, fmt.Sprintf("%s:%d lockgraph counts %s do not match baseline %s", rel, lineNo+1, got, wantStr))
			}
		}
	}
	if !found {
		issues = append(issues, fmt.Sprintf("%s missing non-historical lockgraph node/edge/unresolved counts", rel))
	}
	return issues
}

// checkLockGraphDocs 校验权威文档中的 lockgraph 状态数字一致性。
func checkLockGraphDocs(root string, want lockGraphCounts) []string {
	var issues []string
	for _, rel := range lockGraphDocFiles {
		var fileIssues []string
		doc := readFile(root, rel, &fileIssues)
		if len(fileIssues) > 0 {
			issues = append(issues, fileIssues...)
			continue
		}
		issues = append(issues, checkDocLockGraphCounts(rel, doc, want)...)
	}
	return issues
}

// extractBaseline 从文档提取基线信息。
func extractBaseline(doc string) string {
	re := regexp.MustCompile(`\b[0-9a-f]{7,40}\b`)
	for _, line := range strings.Split(doc, "\n") {
		if !strings.Contains(line, "当前基线") {
			continue
		}
		if m := re.FindString(line); m != "" {
			return m
		}
	}
	return ""
}

var markdownLinkRe = regexp.MustCompile(`\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)`)

// extractMarkdownLinks 提取 Markdown 链接。
func extractMarkdownLinks(doc string) []string {
	var links []string
	inFence := false
	for _, line := range strings.Split(doc, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		for _, m := range markdownLinkRe.FindAllStringSubmatch(line, -1) {
			links = append(links, m[1])
		}
	}
	return links
}

// skipLinkTarget 判断链接目标是否应跳过。
func skipLinkTarget(target string) bool {
	if target == "" || strings.HasPrefix(target, "#") || strings.HasPrefix(target, "/") {
		return true
	}
	for _, prefix := range []string{"http://", "https://", "mailto:", "tel:", "data:"} {
		if strings.HasPrefix(target, prefix) {
			return true
		}
	}
	return strings.Contains(target, "{{") || strings.Contains(target, "}}")
}

// checkGofmt 检查 Go 代码格式。
func checkGofmt(root string) error {
	out, err := runCmd(root, "gofmt", "-l", ".")
	if err != nil {
		return err
	}
	if files := strings.TrimSpace(out); files != "" {
		return fmt.Errorf("files need gofmt:\n%s", files)
	}
	return nil
}

// fileDigest 计算文件内容摘要。
func fileDigest(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// goModSnapshot 获取 go.mod 依赖快照。
func goModSnapshot(root string) (map[string]string, error) {
	snap := make(map[string]string, 2)
	for _, rel := range []string{"go.mod", "go.sum"} {
		digest, err := fileDigest(filepath.Join(root, rel))
		if err != nil {
			return nil, fmt.Errorf("snapshot %s: %w", rel, err)
		}
		snap[rel] = digest
	}
	return snap, nil
}

// checkGoMod 检查 go.mod/go.sum 状态。
func checkGoMod(root, base string) error {
	before, err := goModSnapshot(root)
	if err != nil {
		return err
	}
	if _, err := runCmd(root, "go", "mod", "verify"); err != nil {
		return err
	}
	after, err := goModSnapshot(root)
	if err != nil {
		return err
	}
	for rel := range before {
		if before[rel] != after[rel] {
			return fmt.Errorf("%s was modified during releasecheck (read-only gate must not mutate module files)", rel)
		}
	}
	if err := checkModuleFilesDiff(root, "git", "diff", "--no-renames"); err != nil {
		return fmt.Errorf("go.mod/go.sum modified in working tree: %w", err)
	}
	if err := checkModuleFilesDiff(root, "git", "diff", "--cached", "--no-renames"); err != nil {
		return fmt.Errorf("go.mod/go.sum modified in index: %w", err)
	}
	base = strings.TrimSpace(base)
	if base != "" && base != zeroSHA {
		if _, err := runCmd(root, "git", "cat-file", "-e", base+"^{commit}"); err != nil {
			fmt.Printf("  base commit %s unavailable (force-push/new history); falling back to HEAD^..HEAD\n", base)
			base = ""
		}
	}
	if base != "" && base != zeroSHA {
		target := base
		if out, err := runCmd(root, "git", "merge-base", base, "HEAD"); err == nil {
			if mb := strings.TrimSpace(out); mb != "" {
				target = mb
			}
		}
		if err := checkModuleFilesDiff(root, "git", "diff", "--no-renames", target+"..HEAD"); err != nil {
			return fmt.Errorf("go.mod/go.sum modified in committed range %s..HEAD: %w", target, err)
		}
		return nil
	}
	if _, err := runCmd(root, "git", "rev-parse", "--verify", "HEAD^"); err == nil {
		if err := checkModuleFilesDiff(root, "git", "diff", "--no-renames", "HEAD^..HEAD"); err != nil {
			return fmt.Errorf("go.mod/go.sum modified in committed range HEAD^..HEAD: %w", err)
		}
	}
	return nil
}

// checkModuleFilesDiff 校验 go.mod/go.sum 变更范围：允许 go/toolchain 版本声明行、
// require 依赖版本行（module version [// indirect]）及 go.sum 校验和行更新，
// 拒绝 module 路径、replace/exclude/retract 或其他 go.mod/go.sum 内容变更。
func checkModuleFilesDiff(root string, gitArgs ...string) error {
	args := append([]string{}, gitArgs[1:]...)
	args = append(args, "--", "go.mod", "go.sum")
	out, err := runCmd(root, gitArgs[0], args...)
	if err != nil {
		return err
	}
	if strings.TrimSpace(out) == "" {
		return nil
	}
	file := ""
	for _, line := range strings.Split(out, "\n") {
		switch {
		case strings.HasPrefix(line, "diff --git "):
			parts := strings.Fields(line)
			if len(parts) > 0 {
				file = parts[len(parts)-1]
			}
			continue
		case strings.HasPrefix(line, "index "),
			strings.HasPrefix(line, "--- "),
			strings.HasPrefix(line, "+++ "),
			strings.HasPrefix(line, "@@"),
			line == "":
			continue
		}
		if !strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "-") {
			continue
		}
		if file != "b/go.mod" && file != "b/go.sum" {
			return fmt.Errorf("%s modified (only go.mod/go.sum dependency updates are allowed)", strings.TrimPrefix(file, "b/"))
		}
		content := strings.TrimSpace(line[1:])
		if file == "b/go.mod" {
			if strings.HasPrefix(content, "go ") || strings.HasPrefix(content, "toolchain ") ||
				goModDependencyLineRe.MatchString(content) {
				continue
			}
			return fmt.Errorf("go.mod has unsupported change: %q", content)
		}
		if !goSumChecksumLineRe.MatchString(content) {
			return fmt.Errorf("go.sum has unsupported change: %q", content)
		}
	}
	return nil
}

// checkGoVet 执行 go vet 检查。
func checkGoVet(root string) error {
	_, err := runCmd(root, "go", "vet", "./...")
	return err
}

// checkContractTests 执行契约测试。
func checkContractTests(root string) error {
	pattern := `^(TestRound8|TestDefaultizationContract|TestErrorConstantsContract|TestLegacyErrorIsAsAndSpaceConflictContract)`
	checks := []struct {
		pkg      string
		prefixes []string
	}{
		{".", []string{"TestRound8", "TestDefaultizationContract", "TestErrorConstantsContract", "TestLegacyErrorIsAsAndSpaceConflictContract"}},
		{"./internal/apierror", []string{"TestErrorConstantsContract", "TestLegacyErrorIsAsAndSpaceConflictContract"}},
	}
	for _, check := range checks {
		out, err := runCmd(root, "go", "test", "-json", "-count=1", "-run", pattern, check.pkg)
		if err != nil {
			return err
		}
		passed := map[string]bool{}
		for _, line := range strings.Split(out, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var event struct {
				Action string `json:"Action"`
				Test   string `json:"Test"`
			}
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				continue
			}
			if event.Action == "pass" && event.Test != "" && !strings.Contains(event.Test, "/") {
				passed[event.Test] = true
			}
		}
		for _, prefix := range check.prefixes {
			found := false
			for name := range passed {
				if strings.HasPrefix(name, prefix) {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("%s: contract test prefix %s had no PASS", check.pkg, prefix)
			}
		}
	}
	return nil
}

// checkDiff 检查工作区差异是否干净。
func checkDiff(root, base string) error {
	if _, err := runCmd(root, "git", "diff", "--check"); err != nil {
		return err
	}
	if _, err := runCmd(root, "git", "diff", "--cached", "--check"); err != nil {
		return err
	}

	base = strings.TrimSpace(base)
	if base != "" && base != zeroSHA {
		if _, err := runCmd(root, "git", "cat-file", "-e", base+"^{commit}"); err != nil {
			fmt.Printf("  base commit %s unavailable (force-push/new history); falling back to HEAD^..HEAD\n", base)
			base = ""
		}
	}
	if base != "" && base != zeroSHA {
		target := base
		if out, err := runCmd(root, "git", "merge-base", base, "HEAD"); err == nil {
			if mb := strings.TrimSpace(out); mb != "" {
				target = mb
			}
		}
		fmt.Printf("  committed range: %s..HEAD\n", target)
		if _, err := runCmd(root, "git", "diff", "--check", target+"..HEAD"); err != nil {
			return err
		}
		return nil
	}

	if _, err := runCmd(root, "git", "rev-parse", "--verify", "HEAD^"); err == nil {
		fmt.Println("  committed range: HEAD^..HEAD (no base supplied)")
		if _, err := runCmd(root, "git", "diff", "--check", "HEAD^..HEAD"); err != nil {
			return err
		}
		return nil
	}
	fmt.Println("  root commit: git show --check HEAD")
	_, err := runCmd(root, "git", "show", "--check", "--format=", "HEAD")
	return err
}
