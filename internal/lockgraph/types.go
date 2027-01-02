// Package lockgraph 提供纯 Go 标准库的锁节点/锁边静态扫描与基线校验基础。
//
// 扫描器基于 AST 识别字段锁、包级锁与局部锁节点，并分析函数体内直接嵌套的
// 锁获取顺序（含 defer、分支/循环合并、TryLock 条件与常见锁类型推断）、闭包继承
// 父作用域持锁、局部锁变量/别名、同包函数/方法调用的多层锁摘要传播与已知 owner
// 方法摘要；may-held 分支下的已解析调用锁边与未知调用 unresolved 同样被覆盖。
// 基线文件记录节点、边、未解析项、拓扑顺序与可配置豁免；检查时报告
// 未登记节点/边/未解析项、反向边、环、过期基线项与豁免元数据问题，并给出
// unresolved 趋势计数；unresolved 豁免需 reason/owner/deadline。
package lockgraph

// Version 是基线 JSON 的 schema 版本。
const Version = 1

// ScanConfig 描述扫描范围。Root 是相对路径（默认 "."）；
// NonRecursiveDirs 只扫描目录本身的非 _test.go 文件；RecursiveDirs 递归扫描
// 其下子目录（跳过 SkipDirNames 与隐藏目录）。
type ScanConfig struct {
	// Root 扫描根目录。
	Root string
	// NonRecursiveDirs 仅扫描目录本身文件的目录列表。
	NonRecursiveDirs []string
	// RecursiveDirs 递归扫描子目录的目录列表。
	RecursiveDirs []string
	// SkipDirNames 递归扫描时跳过的目录名列表。
	SkipDirNames []string
}

// DefaultScanConfig 返回面向本仓库的默认扫描配置：根包文件 + internal/ 与
// connect/ 递归。connect/ 的锁域与根包状态锁高度耦合，纳入扫描以静态门禁覆盖
// closingGIDMu/owner/Client 锁序，避免仅靠人工评审。
func DefaultScanConfig(root string) ScanConfig {
	return ScanConfig{
		Root:             root,
		NonRecursiveDirs: []string{"."},
		RecursiveDirs:    []string{"internal", "connect"},
		SkipDirNames:     []string{"testdata", "vendor", ".git"},
	}
}

// Node 表示一个锁节点（字段锁、包级锁或局部/参数锁）。
type Node struct {
	// ID 节点唯一标识。
	ID string `json:"id"`
	// Package 节点所属包。
	Package string `json:"package"`
	// Owner 节点所属接收者/结构体。
	Owner string `json:"owner,omitempty"`
	// Name 锁名称。
	Name string `json:"name"`
	// Kind 节点类别（字段锁/包级锁/局部锁）。
	Kind string `json:"kind"`
	// Type 锁类型。
	Type string `json:"type"`
	// File 定义所在文件。
	File string `json:"file"`
	// Line 定义所在行号。
	Line int `json:"line"`
}

// Edge 表示已观察到的嵌套锁边 From -> To（先持有 From 再获取 To）。
type Edge struct {
	// From 先持有的锁节点 ID。
	From string `json:"from"`
	// To 后获取的锁节点 ID。
	To string `json:"to"`
	// File 观察到的源码文件。
	File string `json:"file,omitempty"`
	// Line 观察到的源码行号。
	Line int `json:"line,omitempty"`
	// Function 所在函数名。
	Function string `json:"function,omitempty"`
}

// Unresolved 记录无法静态解析的锁获取/释放表达式。
type Unresolved struct {
	// File 源码文件。
	File string `json:"file"`
	// Line 源码行号。
	Line int `json:"line"`
	// Function 所在函数名。
	Function string `json:"function"`
	// Expr 无法解析的锁表达式。
	Expr string `json:"expr"`
	// Action 加锁/解锁动作。
	Action string `json:"action"`
	// Reason 无法解析原因。
	Reason string `json:"reason"`
}

// Graph 是一次扫描得到的锁节点/锁边图。
type Graph struct {
	// Version 图格式版本。
	Version int `json:"version"`
	// Nodes 锁节点集合。
	Nodes []Node `json:"nodes"`
	// Edges 锁嵌套边集合。
	Edges []Edge `json:"edges"`
	// Unresolved 无法静态解析的记录。
	Unresolved []Unresolved `json:"unresolved,omitempty"`
}

// Exemption 是基线中的可配置豁免。
// Kind 支持: "edge"(From/To)、"node"(ID)、"unresolved"(File/Function/Expr)。
// unresolved 豁免必须显式填写 Reason、Owner 与 Deadline（YYYY-MM-DD），
// 到期后 Check 报 expired_exemption；旧基线未使用这些字段时保持兼容解析。
type Exemption struct {
	// Kind 豁免类型（edge/node/unresolved）。
	Kind string `json:"kind"`
	// From 边豁免的起始节点。
	From string `json:"from,omitempty"`
	// To 边豁免的目标节点。
	To string `json:"to,omitempty"`
	// ID 节点豁免的节点 ID。
	ID string `json:"id,omitempty"`
	// File 未解析豁免的源码文件。
	File string `json:"file,omitempty"`
	// Function 未解析豁免的函数名。
	Function string `json:"function,omitempty"`
	// Expr 未解析豁免的锁表达式。
	Expr string `json:"expr,omitempty"`
	// Reason 豁免原因。
	Reason string `json:"reason"`
	// Owner 未解析豁免责任人（unresolved 必填）。
	Owner string `json:"owner,omitempty"`
	// Deadline 未解析豁免期限，格式 YYYY-MM-DD（unresolved 必填）。
	Deadline string `json:"deadline,omitempty"`
}

// Baseline 是可提交的锁图基线（Order 为外->内拓扑顺序）。
type Baseline struct {
	// Version 基线格式版本。
	Version int `json:"version"`
	// Order 外到内的锁获取顺序。
	Order []string `json:"order,omitempty"`
	// Nodes 基线锁节点集合。
	Nodes []Node `json:"nodes"`
	// Edges 基线锁嵌套边集合。
	Edges []Edge `json:"edges"`
	// Unresolved 已接受的未解析记录。
	Unresolved []Unresolved `json:"unresolved,omitempty"`
	// Exemptions 豁免列表。
	Exemptions []Exemption `json:"exemptions,omitempty"`
}

// Issue 是检查结果中的一条问题。
type Issue struct {
	// Kind 问题类别。
	Kind string `json:"kind"`
	// Message 问题描述。
	Message string `json:"message"`
}

// CheckReport 是一次基线检查结果。
type CheckReport struct {
	// Issues 检查发现的问题列表。
	Issues []Issue `json:"issues"`
	// Nodes 当前扫描节点数。
	Nodes int `json:"nodes,omitempty"`
	// Edges 当前扫描边数。
	Edges int `json:"edges,omitempty"`
	// UnresolvedCurrent 当前扫描未解析项数。
	UnresolvedCurrent int `json:"unresolved_current,omitempty"`
	// UnresolvedBaseline 基线未解析项数。
	UnresolvedBaseline int `json:"unresolved_baseline,omitempty"`
	// UnresolvedAdded 相对基线新增未解析项数（含已豁免）。
	UnresolvedAdded int `json:"unresolved_added,omitempty"`
	// UnresolvedRemoved 相对基线减少/消失未解析项数。
	UnresolvedRemoved int `json:"unresolved_removed,omitempty"`
}

// OK 表示检查没有发现任何问题。
func (r CheckReport) OK() bool { return len(r.Issues) == 0 }
