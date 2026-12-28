// Package lockgraph 提供纯 Go 标准库的锁节点/锁边静态扫描与基线校验基础。
//
// 扫描器基于 AST 识别字段锁、包级锁与局部锁节点，并分析函数体内直接嵌套的
// 锁获取顺序（含 defer、分支/循环合并、TryLock 条件与常见锁类型推断）、闭包继承
// 父作用域持锁、同包函数/方法调用的直接锁获取传播；持锁调用无法解析目标时记入
// unresolved。
// 基线文件记录节点、边、未解析项、拓扑顺序与可配置豁免；检查时报告
// 未登记节点/边/未解析项、反向边、环与过期基线项。
package lockgraph

// Version 是基线 JSON 的 schema 版本。
const Version = 1

// ScanConfig 描述扫描范围。Root 是相对路径（默认 "."）；
// NonRecursiveDirs 只扫描目录本身的非 _test.go 文件；RecursiveDirs 递归扫描
// 其下子目录（跳过 SkipDirNames 与隐藏目录）。
type ScanConfig struct {
	Root             string
	NonRecursiveDirs []string
	RecursiveDirs    []string
	SkipDirNames     []string
}

// DefaultScanConfig 返回面向本仓库的默认扫描配置：根包文件 + internal 递归。
// connect/adapters 暂不纳入默认范围：其锁域与根包状态锁高度耦合，扩大基线会显著
// 增加节点/边与未解析项评审成本；当前门禁聚焦根包与 internal 锁序。
func DefaultScanConfig(root string) ScanConfig {
	return ScanConfig{
		Root:             root,
		NonRecursiveDirs: []string{"."},
		RecursiveDirs:    []string{"internal"},
		SkipDirNames:     []string{"testdata", "vendor", ".git"},
	}
}

// Node 表示一个锁节点（字段锁、包级锁或局部/参数锁）。
type Node struct {
	ID      string `json:"id"`
	Package string `json:"package"`
	Owner   string `json:"owner,omitempty"`
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Type    string `json:"type"`
	File    string `json:"file"`
	Line    int    `json:"line"`
}

// Edge 表示已观察到的嵌套锁边 From -> To（先持有 From 再获取 To）。
type Edge struct {
	From     string `json:"from"`
	To       string `json:"to"`
	File     string `json:"file,omitempty"`
	Line     int    `json:"line,omitempty"`
	Function string `json:"function,omitempty"`
}

// Unresolved 记录无法静态解析的锁获取/释放表达式。
type Unresolved struct {
	File     string `json:"file"`
	Line     int    `json:"line"`
	Function string `json:"function"`
	Expr     string `json:"expr"`
	Action   string `json:"action"`
	Reason   string `json:"reason"`
}

// Graph 是一次扫描得到的锁节点/锁边图。
type Graph struct {
	Version    int          `json:"version"`
	Nodes      []Node       `json:"nodes"`
	Edges      []Edge       `json:"edges"`
	Unresolved []Unresolved `json:"unresolved,omitempty"`
}

// Exemption 是基线中的可配置豁免。
// Kind 支持: "edge"(From/To)、"node"(ID)、"unresolved"(File/Function/Expr)。
type Exemption struct {
	Kind     string `json:"kind"`
	From     string `json:"from,omitempty"`
	To       string `json:"to,omitempty"`
	ID       string `json:"id,omitempty"`
	File     string `json:"file,omitempty"`
	Function string `json:"function,omitempty"`
	Expr     string `json:"expr,omitempty"`
	Reason   string `json:"reason"`
}

// Baseline 是可提交的锁图基线（Order 为外->内拓扑顺序）。
type Baseline struct {
	Version    int          `json:"version"`
	Order      []string     `json:"order,omitempty"`
	Nodes      []Node       `json:"nodes"`
	Edges      []Edge       `json:"edges"`
	Unresolved []Unresolved `json:"unresolved,omitempty"`
	Exemptions []Exemption  `json:"exemptions,omitempty"`
}

// Issue 是检查结果中的一条问题。
type Issue struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

// CheckReport 是一次基线检查结果。
type CheckReport struct {
	Issues []Issue `json:"issues"`
}

// OK 表示检查没有发现任何问题。
func (r CheckReport) OK() bool { return len(r.Issues) == 0 }
