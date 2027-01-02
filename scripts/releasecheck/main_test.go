package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type cmdCall struct {
	root string
	name string
	args []string
}

type cmdStub struct {
	calls []cmdCall
	fn    func(root, name string, args ...string) (string, error)
}

func stubRunCmd(t *testing.T, fn func(root, name string, args ...string) (string, error)) *cmdStub {
	t.Helper()
	stub := &cmdStub{fn: fn}
	old := runCmd
	runCmd = func(root, name string, args ...string) (string, error) {
		stub.calls = append(stub.calls, cmdCall{root: root, name: name, args: append([]string(nil), args...)})
		return stub.fn(root, name, args...)
	}
	t.Cleanup(func() { runCmd = old })
	return stub
}

func writeTestFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", rel, err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

const testBaselineSHA = "deadbeef"

func makeGoodReleaseRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	writeTestFile(t, root, "README.md", strings.Join([]string{
		"## 测试与 CI 门禁",
		"CHANGELOG.md scripts/releasecheck/main.go scripts/lockgraph/main.go",
		"docs/design/v2_breaking_changes.md -tags ws_faultinject",
		"[v2](docs/design/v2_breaking_changes.md) [skip](#x) [http](https://example.com) [frag](docs/README.md#x) [empty](<#>)",
		"当前 1 节点 / 2 边 / 3 未解析",
	}, "\n"))
	writeTestFile(t, root, "CHANGELOG.md", "Unreleased v1 v2 回滚 B20 B21 B23\n")
	v2 := []string{"v1 默认", "回滚", "B23", "CHANGELOG.md", "1 节点 / 2 边 / 3 未解析"}
	for i := 1; i <= 13; i++ {
		v2 = append(v2, "V2-"+string(rune('0'+i/10))+string(rune('0'+i%10)))
	}
	// Use plain ASCII V2-N tokens above; avoid leading zero for 1..9.
	for i := 0; i < len(v2); i++ {
		if strings.HasPrefix(v2[i], "V2-") {
			v2[i] = "V2-" + strings.TrimLeft(v2[i][3:], "0")
		}
	}
	writeTestFile(t, root, "docs/design/v2_breaking_changes.md", strings.Join(v2, " ")+"\n")
	writeTestFile(t, root, "NOTICE", "notice\n")
	writeTestFile(t, root, "LICENSE", "license\n")
	writeTestFile(t, root, "go.mod", "module example.com/x\n")
	writeTestFile(t, root, "go.sum", "")
	writeTestFile(t, root, "docs/README.md", "当前 1 节点 / 2 边 / 3 未解析\n")
	writeTestFile(t, root, "docs/design/defaultization_evidence.md", "evidence\n")
	writeTestFile(t, root, "docs/design/remaining_batches_blockers.md", "当前基线 `"+testBaselineSHA+"`\n")
	writeTestFile(t, root, "docs/design/remaining_batches_execution_plan_round2.md", "当前基线 `"+testBaselineSHA+"`\n")
	writeTestFile(t, root, "docs/design/lock_graph.json", `{"version":1,"nodes":[{"id":"A"}],"edges":[{"from":"A","to":"B"},{"from":"B","to":"C"}],"unresolved":[{"file":"a"},{"file":"b"},{"file":"c"}]}`)
	writeTestFile(t, root, "internal/lockgraph/README.md", "当前 1 节点 / 2 边 / 3 未解析\n")
	writeTestFile(t, root, "docs/design/state_ownership_refactor_plan.md", "当前 1 节点 / 2 边 / 3 未解析\n")
	writeTestFile(t, root, "scripts/lockgraph/main.go", "package main\n")
	writeTestFile(t, root, "scripts/releasecheck/main.go", "package main\n")
	writeTestFile(t, root, ".github/workflows/ci.yml", "fetch-depth: 0\nscripts/lockgraph/main.go\nscripts/releasecheck/main.go\n-tags ws_faultinject\n-count=3\n")
	return root
}

func goodDocsCmd(root, name string, args ...string) (string, error) {
	if name == "git" && len(args) > 0 {
		switch args[0] {
		case "cat-file", "merge-base", "rev-parse", "diff", "show":
			return "", nil
		}
	}
	return "", nil
}

func TestExecRun(t *testing.T) {
	dir := t.TempDir()
	out, err := execRun(dir, "sh", "-c", "printf ok")
	if err != nil || out != "ok" {
		t.Fatalf("execRun success = %q, %v", out, err)
	}
	out, err = execRun(dir, "sh", "-c", "echo boom; exit 2")
	if err == nil || !strings.Contains(out, "boom") || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("execRun failure = %q, %v", out, err)
	}
}

func TestParseLockGraphCounts(t *testing.T) {
	got, err := parseLockGraphCounts([]byte(`{"nodes":[{}],"edges":[{},{}],"unresolved":[{}]}`))
	if err != nil || got.nodes != 1 || got.edges != 2 || got.unresolved != 1 {
		t.Fatalf("counts = %+v, %v", got, err)
	}
	if _, err := parseLockGraphCounts([]byte(`{`)); err == nil {
		t.Fatal("expected invalid json error")
	}
}

func TestCheckDocLockGraphCounts(t *testing.T) {
	want := lockGraphCounts{nodes: 10, edges: 20, unresolved: 30}
	doc := strings.Join([]string{
		"当前 10 节点 / 20 边 / 30 未解析",
		"（历史快照：9 节点 / 8 边 / 7 未解析）",
		"上一轮 1 节点 / 2 边 / 3 未解析",
		"4 节点 / 5 边 / 6 未解析（历史）",
		"5 节点 / 6 边 / 7 未解析 为历史",
		"（外层（内层）历史 8 节点 / 9 边 / 10 未解析）",
		"（未闭合历史 11 节点 / 12 边 / 13 未解析",
		"（outer (inner) 当前 10 节点 / 20 边 / 30 未解析）",
		"（当前 10 节点 / 20 边 / 30 未解析 (inner)）",
	}, "\n")
	if issues := checkDocLockGraphCounts("x.md", doc, want); len(issues) != 0 {
		t.Fatalf("unexpected issues: %v", issues)
	}
	if issues := checkDocLockGraphCounts("x.md", "当前 11 节点 / 20 边 / 30 未解析", want); len(issues) != 1 || !strings.Contains(issues[0], "do not match") {
		t.Fatalf("mismatch issues = %v", issues)
	}
	if issues := checkDocLockGraphCounts("x.md", "no lockgraph triple", want); len(issues) != 1 || !strings.Contains(issues[0], "missing non-historical") {
		t.Fatalf("missing issues = %v", issues)
	}
	// Nested historical parenthetical without "当前".
	if issues := checkDocLockGraphCounts("x.md", "（外层（内层）历史 10 节点 / 20 边 / 30 未解析）", want); len(issues) != 1 {
		t.Fatalf("nested historical should be skipped and then missing: %v", issues)
	}
}

func TestCheckLockGraphDocs(t *testing.T) {
	root := t.TempDir()
	want := lockGraphCounts{nodes: 1, edges: 2, unresolved: 3}
	for _, rel := range lockGraphDocFiles {
		writeTestFile(t, root, rel, "当前 1 节点 / 2 边 / 3 未解析\n")
	}
	if issues := checkLockGraphDocs(root, want); len(issues) != 0 {
		t.Fatalf("unexpected issues: %v", issues)
	}
	// Missing doc and mismatching doc.
	if err := os.Remove(filepath.Join(root, "README.md")); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, root, "docs/README.md", "当前 9 节点 / 9 边 / 9 未解析\n")
	issues := checkLockGraphDocs(root, want)
	if len(issues) != 2 {
		t.Fatalf("issues = %v", issues)
	}
}

func TestExtractAndLinkHelpers(t *testing.T) {
	if got := extractBaseline("no baseline\n当前基线 abcdef1\n"); got != "abcdef1" {
		t.Fatalf("baseline = %q", got)
	}
	if got := extractBaseline("当前基线 nodigits\n"); got != "" {
		t.Fatalf("baseline no digits = %q", got)
	}
	doc := "```\n[ignored](a.md)\n```\n[ok](b.md)\n[anchor](#x)\n[web](https://x)\n[abs](/x)\n"
	links := extractMarkdownLinks(doc)
	if len(links) != 4 {
		t.Fatalf("links = %v", links)
	}
	for _, target := range []string{"", "#x", "/x", "http://x", "https://x", "mailto:a", "tel:1", "data:x", "{{x}}"} {
		if !skipLinkTarget(target) {
			t.Errorf("skipLinkTarget(%q) = false", target)
		}
	}
	if skipLinkTarget("a.md") {
		t.Fatal("normal link should not be skipped")
	}
}

func TestCheckDocsFailuresAndSuccess(t *testing.T) {
	root := makeGoodReleaseRoot(t)
	stubRunCmd(t, goodDocsCmd)
	if err := checkDocs(root); err != nil {
		t.Fatalf("checkDocs good root: %v", err)
	}

	// Each mutation exercises a specific issue branch.
	cases := []struct {
		name   string
		mutate func(t *testing.T, root string)
		want   string
	}{
		{"missing required", func(t *testing.T, root string) {
			if err := os.Remove(filepath.Join(root, "LICENSE")); err != nil {
				t.Fatal(err)
			}
		}, "missing required path LICENSE"},
		{"missing readme content", func(t *testing.T, root string) {
			writeTestFile(t, root, "README.md", "empty\n")
		}, "README.md missing"},
		{"missing changelog content", func(t *testing.T, root string) {
			writeTestFile(t, root, "CHANGELOG.md", "empty\n")
		}, "CHANGELOG.md missing"},
		{"missing v2 content", func(t *testing.T, root string) {
			writeTestFile(t, root, "docs/design/v2_breaking_changes.md", "empty\n")
		}, "v2_breaking_changes.md missing"},
		{"missing baseline blockers", func(t *testing.T, root string) {
			writeTestFile(t, root, "docs/design/remaining_batches_blockers.md", "none\n")
		}, "blockers.md missing 当前基线 commit"},
		{"missing baseline plan", func(t *testing.T, root string) {
			writeTestFile(t, root, "docs/design/remaining_batches_execution_plan_round2.md", "none\n")
		}, "round2.md missing 当前基线 commit"},
		{"baseline mismatch", func(t *testing.T, root string) {
			writeTestFile(t, root, "docs/design/remaining_batches_execution_plan_round2.md", "当前基线 `12345678`\n")
		}, "baseline mismatch"},
		{"broken local link", func(t *testing.T, root string) {
			writeTestFile(t, root, "README.md", "## 测试与 CI 门禁\nCHANGELOG.md scripts/releasecheck/main.go scripts/lockgraph/main.go docs/design/v2_breaking_changes.md -tags ws_faultinject\n[bad](nope.md)\n当前 1 节点 / 2 边 / 3 未解析\n")
		}, "broken local link"},
		{"invalid lockgraph json", func(t *testing.T, root string) {
			writeTestFile(t, root, "docs/design/lock_graph.json", "{")
		}, "invalid JSON"},
		{"missing lockgraph json", func(t *testing.T, root string) {
			if err := os.Remove(filepath.Join(root, "docs/design/lock_graph.json")); err != nil {
				t.Fatal(err)
			}
		}, "missing required path docs/design/lock_graph.json"},
		{"lockgraph counts mismatch", func(t *testing.T, root string) {
			writeTestFile(t, root, "docs/README.md", "当前 9 节点 / 9 边 / 9 未解析\n")
		}, "do not match baseline"},
		{"missing ci content", func(t *testing.T, root string) {
			writeTestFile(t, root, ".github/workflows/ci.yml", "")
		}, ".github/workflows/ci.yml missing"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := makeGoodReleaseRoot(t)
			tc.mutate(t, r)
			err := checkDocs(r)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("checkDocs error = %v, want %q", err, tc.want)
			}
		})
	}

	// Baseline commit unavailable and not ancestor branches.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 && args[0] == "cat-file" {
			return "", errors.New("no commit")
		}
		return "", nil
	})
	if err := checkDocs(root); err == nil || !strings.Contains(err.Error(), "not a commit") {
		t.Fatalf("cat-file failure = %v", err)
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 && args[0] == "merge-base" {
			return "", errors.New("not ancestor")
		}
		return "", nil
	})
	if err := checkDocs(root); err == nil || !strings.Contains(err.Error(), "not an ancestor") {
		t.Fatalf("merge-base failure = %v", err)
	}
}

func TestGofmtAndVetAndContract(t *testing.T) {
	root := t.TempDir()
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		return "", nil
	})
	if err := checkGofmt(root); err != nil {
		t.Fatalf("checkGofmt ok: %v", err)
	}
	if err := checkGoVet(root); err != nil {
		t.Fatalf("checkGoVet ok: %v", err)
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "gofmt" {
			return "a.go\n", nil
		}
		if name == "go" && len(args) > 0 && args[0] == "vet" {
			return "", errors.New("vet failed")
		}
		return "", nil
	})
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "gofmt" {
			return "", errors.New("gofmt failed")
		}
		return "", nil
	})
	if err := checkGofmt(root); err == nil {
		t.Fatal("expected gofmt run error")
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "gofmt" {
			return "a.go\n", nil
		}
		if name == "go" && len(args) > 0 && args[0] == "vet" {
			return "", errors.New("vet failed")
		}
		return "", nil
	})
	if err := checkGofmt(root); err == nil || !strings.Contains(err.Error(), "need gofmt") {
		t.Fatalf("checkGofmt err = %v", err)
	}
	if err := checkGoVet(root); err == nil {
		t.Fatal("expected vet error")
	}

	passLine := func(test string) string {
		return `{"Action":"pass","Test":"` + test + `"}`
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[len(args)-1] == "./internal/apierror" {
			return strings.Join([]string{passLine("TestErrorConstantsContractX"), passLine("TestLegacyErrorIsAsAndSpaceConflictContractX")}, "\n"), nil
		}
		return strings.Join([]string{
			passLine("TestRound8X"), passLine("TestDefaultizationContractX"),
			passLine("TestErrorConstantsContractX"), passLine("TestLegacyErrorIsAsAndSpaceConflictContractX"),
		}, "\n"), nil
	})
	if err := checkContractTests(root); err != nil {
		t.Fatalf("checkContractTests ok: %v", err)
	}
	// Invalid lines/subtests/other actions skipped, missing prefix fails.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[len(args)-1] == "./internal/apierror" {
			return "", errors.New("test failed")
		}
		return "\nnot-json\n" + passLine("TestRound8X/sub") + "\n" + passLine("TestRound8X") + "\n" + `{"Action":"run","Test":"TestDefaultizationContractX"}` + "\n" + passLine("TestDefaultizationContractX") + "\n" + passLine("TestErrorConstantsContractX") + "\n" + passLine("TestLegacyErrorIsAsAndSpaceConflictContractX"), nil
	})
	if err := checkContractTests(root); err == nil || !strings.Contains(err.Error(), "test failed") {
		t.Fatalf("checkContractTests run error = %v", err)
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[len(args)-1] == "./internal/apierror" {
			return passLine("TestErrorConstantsContractX") + "\n" + passLine("TestLegacyErrorIsAsAndSpaceConflictContractX"), nil
		}
		return passLine("TestRound8X"), nil
	})
	if err := checkContractTests(root); err == nil || !strings.Contains(err.Error(), "had no PASS") {
		t.Fatalf("checkContractTests missing pass = %v", err)
	}
	// Invalid JSON line and empty test name skipped; all prefixes covered.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[len(args)-1] == "./internal/apierror" {
			return passLine("TestErrorConstantsContractX") + "\n" + passLine("TestLegacyErrorIsAsAndSpaceConflictContractX"), nil
		}
		return "\nnot-json\n" + `{"Action":"pass","Test":""}` + "\n" + passLine("TestRound8X") + "\n" + passLine("TestDefaultizationContractX") + "\n" + passLine("TestErrorConstantsContractX") + "\n" + passLine("TestLegacyErrorIsAsAndSpaceConflictContractX"), nil
	})
	if err := checkContractTests(root); err != nil {
		t.Fatalf("checkContractTests skip lines: %v", err)
	}
}

func TestCheckModuleFilesDiff(t *testing.T) {
	diffCases := []struct {
		out     string
		wantErr string
	}{
		{"", ""},
		{"diff --git a/go.mod b/go.mod\nindex 1..2\n--- a/go.mod\n+++ b/go.mod\n@@ -1 +1 @@\n go 1.24\n+toolchain go1.27.5\n", ""},
		{"diff --git a/go.mod b/go.mod\n+\tgithub.com/gin-gonic/gin v1.9.1\n-\tgithub.com/gin-gonic/gin v1.8.1\n+\tgithub.com/bytedance/sonic v1.9.1 // indirect\n", ""},
		{"diff --git a/go.sum b/go.sum\n+github.com/gin-gonic/gin v1.9.1 h1:4idEAncQnU5cB7BeOkPtxjfCSye0AAm1R0RVIqJ+Jmg=\n-github.com/gin-gonic/gin v1.8.1/go.mod h1:ji8BvRH1azfM+SYow9zQ6SZMvR8qOMZHmsCuWR9tTTk=\n", ""},
		{"diff --git a/go.sum b/go.sum\n+x\n", "go.sum has unsupported change"},
		{"diff --git a/go.mod b/go.mod\n+require example.com/x v1.0.0\n", "go.mod has unsupported change"},
		{"diff --git a/go.mod b/go.mod\n+something\n", "go.mod has unsupported change"},
		{"diff --git a/go.mod b/go.mod\n+replace example.com/x => ./local\n", "go.mod has unsupported change"},
		{"diff --git a/go.mod b/go.mod\n+module example.com/y\n", "go.mod has unsupported change"},
		{"diff --git a/go.work b/go.work\n+use ./x\n", "only go.mod/go.sum dependency updates are allowed"},
	}
	for _, tc := range diffCases {
		stubRunCmd(t, func(root, name string, args ...string) (string, error) {
			return tc.out, nil
		})
		err := checkModuleFilesDiff(t.TempDir(), "git", "diff")
		if tc.wantErr == "" && err != nil {
			t.Errorf("diff %q: unexpected err %v", tc.out, err)
		}
		if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
			t.Errorf("diff %q: err=%v want %q", tc.out, err, tc.wantErr)
		}
	}
	// runCmd failure propagates.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) { return "", errors.New("git boom") })
	if err := checkModuleFilesDiff(t.TempDir(), "git", "diff"); err == nil {
		t.Fatal("expected git error")
	}
}

func TestCheckGoMod(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, root, "go.mod", "module x\n")
	writeTestFile(t, root, "go.sum", "")
	// Missing files -> snapshot error.
	if err := checkGoMod(t.TempDir(), ""); err == nil || !strings.Contains(err.Error(), "snapshot") {
		t.Fatalf("missing go.mod = %v", err)
	}
	// Success with base empty and HEAD^ available.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) { return "", nil })
	if err := checkGoMod(root, ""); err != nil {
		t.Fatalf("checkGoMod ok: %v", err)
	}
	// Working tree diff failure.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 1 && args[1] == "--no-renames" && !strings.Contains(strings.Join(args, " "), "--cached") {
			return "diff --git a/go.sum b/go.sum\n+x\n", nil
		}
		return "", nil
	})
	if err := checkGoMod(root, ""); err == nil || !strings.Contains(err.Error(), "working tree") {
		t.Fatalf("working tree diff = %v", err)
	}
	// Cached diff failure.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) >= 2 && args[1] == "--cached" {
			return "diff --git a/go.sum b/go.sum\n+x\n", nil
		}
		return "", nil
	})
	if err := checkGoMod(root, ""); err == nil || !strings.Contains(err.Error(), "index") {
		t.Fatalf("cached diff = %v", err)
	}
	// verify mutates go.mod during check.
	modPath := filepath.Join(root, "go.mod")
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "go" && len(args) > 0 && args[0] == "mod" {
			if err := os.WriteFile(modPath, []byte("module x\n// mutated\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return "", nil
	})
	if err := checkGoMod(root, ""); err == nil || !strings.Contains(err.Error(), "modified during") {
		t.Fatalf("mutate during verify = %v", err)
	}
	writeTestFile(t, root, "go.mod", "module x\n")
	// Snapshot failure after verify (go.mod removed during check).
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "go" && len(args) > 0 && args[0] == "mod" {
			if err := os.Remove(modPath); err != nil {
				t.Fatal(err)
			}
		}
		return "", nil
	})
	if err := checkGoMod(root, ""); err == nil || !strings.Contains(err.Error(), "snapshot") {
		t.Fatalf("after snapshot error = %v", err)
	}
	writeTestFile(t, root, "go.mod", "module x\n")
	// go mod verify failure.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "go" {
			return "", errors.New("verify failed")
		}
		return "", nil
	})
	if err := checkGoMod(root, ""); err == nil {
		t.Fatal("expected verify failure")
	}
	// Root commit without HEAD^ and zero base.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 && args[0] == "rev-parse" {
			return "", errors.New("no head^")
		}
		return "", nil
	})
	if err := checkGoMod(root, zeroSHA); err != nil {
		t.Fatalf("root commit fallback = %v", err)
	}
	// Base unavailable -> fallback HEAD^ path.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 && args[0] == "cat-file" {
			return "", errors.New("gone")
		}
		return "", nil
	})
	if err := checkGoMod(root, "abc1234"); err != nil {
		t.Fatalf("base fallback = %v", err)
	}
	// Base available with merge-base success and committed diff failure.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 {
			switch args[0] {
			case "merge-base":
				return "base1234\n", nil
			case "diff":
				if len(args) > 2 && strings.Contains(args[len(args)-1], "..HEAD") || len(args) > 1 && strings.Contains(strings.Join(args, " "), "..HEAD") {
					if len(args) > 0 && args[len(args)-1] != "--" {
						return "diff --git a/go.sum b/go.sum\n+x\n", nil
					}
				}
			}
		}
		return "", nil
	})
	if err := checkGoMod(root, "abc1234"); err == nil {
		t.Fatal("committed range diff failure expected")
	}
	// HEAD^..HEAD committed diff failure (base empty).
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 && args[0] == "diff" && strings.Contains(strings.Join(args, " "), "HEAD^..HEAD") {
			return "diff --git a/go.sum b/go.sum\n+x\n", nil
		}
		return "", nil
	})
	if err := checkGoMod(root, ""); err == nil || !strings.Contains(err.Error(), "HEAD^..HEAD") {
		t.Fatalf("HEAD^..HEAD diff = %v", err)
	}
	// Base available merge-base failure still checks base..HEAD (empty output success).
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "git" && len(args) > 0 && args[0] == "merge-base" {
			return "", errors.New("no merge base")
		}
		return "", nil
	})
	if err := checkGoMod(root, "abc1234"); err != nil {
		t.Fatalf("base merge-base fallback = %v", err)
	}
}

func TestCheckDiff(t *testing.T) {
	root := t.TempDir()
	stubRunCmd(t, func(root, name string, args ...string) (string, error) { return "", nil })
	if err := checkDiff(root, ""); err != nil {
		t.Fatalf("checkDiff ok: %v", err)
	}
	// Base available merge-base success.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "merge-base" {
			return "base1234\n", nil
		}
		return "", nil
	})
	if err := checkDiff(root, "abc1234"); err != nil {
		t.Fatalf("checkDiff base: %v", err)
	}
	// Base unavailable -> fallback HEAD^.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "cat-file" {
			return "", errors.New("gone")
		}
		return "", nil
	})
	if err := checkDiff(root, "abc1234"); err != nil {
		t.Fatalf("checkDiff fallback: %v", err)
	}
	// Base zero and no HEAD^ -> root commit show.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "rev-parse" {
			return "", errors.New("no parent")
		}
		return "", nil
	})
	if err := checkDiff(root, zeroSHA); err != nil {
		t.Fatalf("checkDiff root: %v", err)
	}
	// Base merge-base failure (target stays base).
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "merge-base" {
			return "", errors.New("no base")
		}
		return "", nil
	})
	if err := checkDiff(root, "abc1234"); err != nil {
		t.Fatalf("checkDiff merge-base fail: %v", err)
	}
	// diff --check failure paths.
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "diff" {
			return "", errors.New("whitespace")
		}
		return "", nil
	})
	if err := checkDiff(root, ""); err == nil {
		t.Fatal("expected diff failure")
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 1 && args[0] == "diff" && args[1] == "--cached" {
			return "", errors.New("cached whitespace")
		}
		return "", nil
	})
	if err := checkDiff(root, ""); err == nil {
		t.Fatal("expected cached diff failure")
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "diff" && strings.Contains(strings.Join(args, " "), "base1234..HEAD") {
			return "", errors.New("base range whitespace")
		}
		if len(args) > 0 && args[0] == "merge-base" {
			return "base1234\n", nil
		}
		return "", nil
	})
	if err := checkDiff(root, "abc1234"); err == nil {
		t.Fatal("expected base range diff failure")
	}
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "diff" && strings.Contains(strings.Join(args, " "), "HEAD^..HEAD") {
			return "", errors.New("head range whitespace")
		}
		return "", nil
	})
	if err := checkDiff(root, ""); err == nil {
		t.Fatal("expected head range diff failure")
	}
}

func TestRunChecksAndRunAndMain(t *testing.T) {
	root := makeGoodReleaseRoot(t)
	stubRunCmd(t, func(root, name string, args ...string) (string, error) {
		if name == "go" && len(args) > 0 && args[0] == "test" {
			passLine := func(test string) string { return `{"Action":"pass","Test":"` + test + `"}` }
			if len(args) > 0 && args[len(args)-1] == "./internal/apierror" {
				return strings.Join([]string{passLine("TestErrorConstantsContractX"), passLine("TestLegacyErrorIsAsAndSpaceConflictContractX")}, "\n"), nil
			}
			return strings.Join([]string{
				passLine("TestRound8X"), passLine("TestDefaultizationContractX"),
				passLine("TestErrorConstantsContractX"), passLine("TestLegacyErrorIsAsAndSpaceConflictContractX"),
			}, "\n"), nil
		}
		return "", nil
	})
	if err := runChecks(root, ""); err != nil {
		t.Fatalf("runChecks ok: %v", err)
	}
	if err := runChecks(root, "abc1234"); err != nil {
		t.Fatalf("runChecks base ok: %v", err)
	}
	// runChecks failure path.
	bad := t.TempDir()
	if err := runChecks(bad, ""); err == nil {
		t.Fatal("expected runChecks failure")
	}

	// run(): flag error, abs error, check failure, success.
	var out, errBuf bytes.Buffer
	if code := run([]string{"-unknown"}, &out, &errBuf); code != 2 {
		t.Fatalf("flag error code = %d", code)
	}
	oldAbs := absPath
	absPath = func(string) (string, error) { return "", errors.New("abs failed") }
	if code := run(nil, &out, &errBuf); code != 1 || !strings.Contains(errBuf.String(), "resolve root") {
		t.Fatalf("abs error code=%d stderr=%q", code, errBuf.String())
	}
	absPath = func(string) (string, error) { return root, nil }
	if code := run(nil, &out, &errBuf); code != 0 || !strings.Contains(out.String(), "releasecheck: OK") {
		t.Fatalf("run success code=%d stdout=%q", code, out.String())
	}
	absPath = func(string) (string, error) { return bad, nil }
	errBuf.Reset()
	if code := run(nil, &out, &errBuf); code != 1 || !strings.Contains(errBuf.String(), "FAIL") {
		t.Fatalf("run failure code=%d stderr=%q", code, errBuf.String())
	}
	absPath = oldAbs

	// main() success and failure via exitFunc stub.
	oldExit := exitFunc
	oldArgs := os.Args
	t.Cleanup(func() {
		exitFunc = oldExit
		os.Args = oldArgs
	})
	absPath = func(string) (string, error) { return root, nil }
	t.Cleanup(func() { absPath = oldAbs })
	code := -1
	exitFunc = func(c int) { code = c }
	os.Args = []string{"releasecheck"}
	main()
	if code != 0 {
		t.Fatalf("main code = %d", code)
	}
	absPath = func(string) (string, error) { return bad, nil }
	main()
	if code != 1 {
		t.Fatalf("main failure code = %d", code)
	}
}
