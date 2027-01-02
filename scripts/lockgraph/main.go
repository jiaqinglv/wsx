//go:build ignore

// Command lockgraph 生成或校验仓库锁节点/锁边基线。
//
// 用法（在仓库根目录执行）:
//
//	# 生成/刷新初始基线
//	go run scripts/lockgraph/main.go -baseline docs/design/lock_graph.json
//
//	# 校验当前代码：未登记节点/边/未解析项、反向边、环、过期项
//	go run scripts/lockgraph/main.go -check -baseline docs/design/lock_graph.json
//
// 默认只扫描根包非 _test.go 文件与 internal/、connect/ 下非 _test.go 文件。
// 豁免写在基线 JSON 的 exemptions 字段（kind=edge/node/unresolved，必须带 reason；
// unresolved 豁免还必须带 owner 与 deadline(YYYY-MM-DD)）。-check 同时输出
// unresolved 相对基线的趋势（当前/基线/新增/移除）；新增未解析项默认失败，
// 除非命中显式未解析豁免。
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/jiaqinglv/wsx/internal/lockgraph"
)

// main 是锁图扫描/检查命令行入口。
func main() {
	check := flag.Bool("check", false, "校验基线而不是生成")
	root := flag.String("root", ".", "仓库根目录")
	baselinePath := flag.String("baseline", "docs/design/lock_graph.json", "基线 JSON 路径")
	flag.Parse()

	baselineFile := *baselinePath
	if !filepath.IsAbs(baselineFile) {
		baselineFile = filepath.Join(*root, baselineFile)
	}

	graph, err := lockgraph.Scan(lockgraph.DefaultScanConfig(*root))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if *check {
		baseline, err := lockgraph.ReadBaseline(baselineFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		report := lockgraph.Check(baseline, graph)
		trend := fmt.Sprintf("baseline %d, +%d/-%d", report.UnresolvedBaseline, report.UnresolvedAdded, report.UnresolvedRemoved)
		if !report.OK() {
			fmt.Fprintf(os.Stderr, "lockgraph: unresolved trend %s\n", trend)
			for _, issue := range report.Issues {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", issue.Kind, issue.Message)
			}
			os.Exit(1)
		}
		fmt.Printf("lockgraph: OK (%d nodes, %d edges, %d unresolved; %s)\n",
			report.Nodes, report.Edges, report.UnresolvedCurrent, trend)
		return
	}

	baseline := lockgraph.GenerateBaseline(graph)
	old, err := lockgraph.ReadBaseline(baselineFile)
	switch {
	case err == nil:
		baseline.Exemptions = old.Exemptions
	case errors.Is(err, fs.ErrNotExist):
		// 首次生成基线时允许文件不存在。
	default:
		fmt.Fprintln(os.Stderr, "lockgraph: existing baseline is unreadable:", err)
		os.Exit(1)
	}
	if err := lockgraph.WriteBaseline(baselineFile, baseline); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("lockgraph: wrote %s (%d nodes, %d edges, %d unresolved, %d exemptions)\n",
		baselineFile, len(graph.Nodes), len(graph.Edges), len(graph.Unresolved), len(baseline.Exemptions))
}
