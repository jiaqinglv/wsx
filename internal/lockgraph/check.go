package lockgraph

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// GenerateBaseline 从扫描图生成基线（用当前边计算外->内拓扑顺序，不伪造豁免）。
func GenerateBaseline(g *Graph) *Baseline {
	if g == nil {
		g = &Graph{}
	}
	b := &Baseline{
		Version:    Version,
		Nodes:      append([]Node(nil), g.Nodes...),
		Edges:      append([]Edge(nil), g.Edges...),
		Unresolved: append([]Unresolved(nil), g.Unresolved...),
	}
	b.Order = topoOrder(b.Nodes, b.Edges)
	return b
}

// topoOrder 对锁节点按边做拓扑排序，返回外到内顺序与未排序节点。
func topoOrder(nodes []Node, edges []Edge) []string {
	seen := map[string]bool{}
	indeg := map[string]int{}
	adj := map[string][]string{}
	var ids []string
	add := func(id string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
		indeg[id] = 0
	}
	for _, n := range nodes {
		add(n.ID)
	}
	for _, e := range edges {
		if e.From == "" || e.To == "" || e.From == e.To {
			continue
		}
		add(e.From)
		add(e.To)
		adj[e.From] = append(adj[e.From], e.To)
		indeg[e.To]++
	}
	sort.Strings(ids)
	queue := make([]string, 0, len(ids))
	for _, id := range ids {
		if indeg[id] == 0 {
			queue = append(queue, id)
		}
	}
	sort.Strings(queue)
	var order []string
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		order = append(order, id)
		neighbors := append([]string(nil), adj[id]...)
		sort.Strings(neighbors)
		for _, nxt := range neighbors {
			indeg[nxt]--
			if indeg[nxt] == 0 {
				queue = append(queue, nxt)
				sort.Strings(queue)
			}
		}
	}
	if len(order) < len(ids) {
		done := map[string]bool{}
		for _, id := range order {
			done[id] = true
		}
		for _, id := range ids {
			if !done[id] {
				order = append(order, id)
			}
		}
	}
	return order
}

// ReadBaseline 从文件读取基线 JSON。
func ReadBaseline(path string) (*Baseline, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("lockgraph: read baseline: %w", err)
	}
	var b Baseline
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("lockgraph: parse baseline: %w", err)
	}
	return &b, nil
}

// WriteBaseline 以稳定缩进写入基线 JSON。
func WriteBaseline(path string, b *Baseline) error {
	data, _ := json.MarshalIndent(b, "", "  ")
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("lockgraph: write baseline: %w", err)
	}
	return nil
}

// exemptionSet 是编译后的豁免匹配集合。
type exemptionSet struct {
	edges      map[[2]string]bool
	nodes      map[string]bool
	unresolved []Exemption
}

// compileExemptions 校验并编译豁免配置为匹配集合。
func compileExemptions(list []Exemption) (exemptionSet, []Issue) {
	ex := exemptionSet{edges: map[[2]string]bool{}, nodes: map[string]bool{}}
	var issues []Issue
	for _, e := range list {
		if strings.TrimSpace(e.Reason) == "" {
			issues = append(issues, Issue{Kind: "invalid_exemption", Message: "exemption missing reason"})
			continue
		}
		switch e.Kind {
		case "edge":
			if e.From == "" || e.To == "" {
				issues = append(issues, Issue{Kind: "invalid_exemption", Message: "edge exemption requires from and to"})
				continue
			}
			ex.edges[[2]string{e.From, e.To}] = true
		case "node":
			if e.ID == "" {
				issues = append(issues, Issue{Kind: "invalid_exemption", Message: "node exemption requires id"})
				continue
			}
			ex.nodes[e.ID] = true
		case "unresolved":
			if e.File == "" && e.Function == "" && e.Expr == "" {
				issues = append(issues, Issue{Kind: "invalid_exemption", Message: "unresolved exemption requires file, function or expr"})
				continue
			}
			if strings.TrimSpace(e.Owner) == "" {
				issues = append(issues, Issue{Kind: "invalid_exemption", Message: "unresolved exemption requires owner"})
				continue
			}
			if strings.TrimSpace(e.Deadline) == "" {
				issues = append(issues, Issue{Kind: "invalid_exemption", Message: "unresolved exemption requires deadline (YYYY-MM-DD)"})
				continue
			}
			if _, err := time.Parse("2006-01-02", e.Deadline); err != nil {
				issues = append(issues, Issue{Kind: "invalid_exemption", Message: "unresolved exemption deadline must be YYYY-MM-DD: " + e.Deadline})
				continue
			}
			if e.Deadline < time.Now().Format("2006-01-02") {
				issues = append(issues, Issue{Kind: "expired_exemption", Message: "unresolved exemption expired on " + e.Deadline + ": " + e.Reason})
				continue
			}
			ex.unresolved = append(ex.unresolved, e)
		default:
			issues = append(issues, Issue{Kind: "invalid_exemption", Message: "unknown exemption kind " + e.Kind})
		}
	}
	return ex, issues
}

// edge 报告指定锁边是否被豁免。
func (e exemptionSet) edge(from, to string) bool {
	return e.edges[[2]string{from, to}]
}

// unresolvedMatch 报告未解析记录是否匹配豁免条件。
func (e exemptionSet) unresolvedMatch(u Unresolved) bool {
	for _, x := range e.unresolved {
		if (x.File == "" || x.File == u.File) &&
			(x.Function == "" || x.Function == u.Function) &&
			(x.Expr == "" || x.Expr == u.Expr) {
			return true
		}
	}
	return false
}

// unresolvedKey 生成未解析记录的去重键。
func unresolvedKey(u Unresolved) string {
	return strings.Join([]string{u.File, u.Function, u.Action, u.Expr, u.Reason}, "\x00")
}

// Check 校验当前图是否符合基线：未登记节点/边/未解析项、反向边、环与过期项。
func Check(b *Baseline, g *Graph) CheckReport {
	if b == nil {
		return CheckReport{Issues: []Issue{{Kind: "invalid_baseline", Message: "nil baseline"}}}
	}
	if g == nil {
		return CheckReport{Issues: []Issue{{Kind: "invalid_baseline", Message: "nil graph"}}}
	}
	var issues []Issue
	if b.Version != Version {
		issues = append(issues, Issue{Kind: "invalid_baseline", Message: fmt.Sprintf("unsupported baseline version %d", b.Version)})
	}
	ex, exIssues := compileExemptions(b.Exemptions)
	issues = append(issues, exIssues...)

	baseNodes := map[string]bool{}
	for _, n := range b.Nodes {
		baseNodes[n.ID] = true
	}
	observedNodes := map[string]bool{}
	for _, n := range g.Nodes {
		observedNodes[n.ID] = true
		if !baseNodes[n.ID] && !ex.nodes[n.ID] {
			issues = append(issues, Issue{Kind: "unregistered_node", Message: "unregistered node " + n.ID})
		}
	}
	for id := range baseNodes {
		if !observedNodes[id] && !ex.nodes[id] {
			issues = append(issues, Issue{Kind: "stale_node", Message: "baseline node not observed: " + id})
		}
	}

	baseEdges := map[[2]string]bool{}
	for _, e := range b.Edges {
		baseEdges[[2]string{e.From, e.To}] = true
	}
	observedEdges := map[[2]string]bool{}
	for _, e := range g.Edges {
		key := [2]string{e.From, e.To}
		observedEdges[key] = true
		if !baseEdges[key] && !ex.edge(e.From, e.To) {
			issues = append(issues, Issue{Kind: "unregistered_edge", Message: fmt.Sprintf("unregistered edge %s -> %s", e.From, e.To)})
		}
	}
	for key := range baseEdges {
		if !observedEdges[key] && !ex.edge(key[0], key[1]) {
			issues = append(issues, Issue{Kind: "stale_edge", Message: fmt.Sprintf("baseline edge not observed: %s -> %s", key[0], key[1])})
		}
	}

	ranks := map[string]int{}
	for i, id := range b.Order {
		if id == "" {
			issues = append(issues, Issue{Kind: "invalid_baseline", Message: "empty node id in order"})
			continue
		}
		if _, dup := ranks[id]; dup {
			issues = append(issues, Issue{Kind: "invalid_baseline", Message: "duplicate node in order: " + id})
			continue
		}
		if !baseNodes[id] {
			issues = append(issues, Issue{Kind: "invalid_baseline", Message: "order references unknown node: " + id})
			continue
		}
		ranks[id] = i
	}
	orderedBaseNodes := make([]string, 0, len(baseNodes))
	for id := range baseNodes {
		orderedBaseNodes = append(orderedBaseNodes, id)
	}
	sort.Strings(orderedBaseNodes)
	for _, id := range orderedBaseNodes {
		if _, ok := ranks[id]; !ok {
			issues = append(issues, Issue{Kind: "invalid_baseline", Message: "order missing base node: " + id})
		}
	}
	for _, e := range g.Edges {
		if ex.edge(e.From, e.To) {
			continue
		}
		rf, okf := ranks[e.From]
		rt, okt := ranks[e.To]
		if okf && okt && rf > rt {
			issues = append(issues, Issue{
				Kind:    "reverse_edge",
				Message: fmt.Sprintf("reverse edge %s -> %s (order ranks %d > %d)", e.From, e.To, rf, rt),
			})
		}
	}

	cycleEdges := make([]Edge, 0, len(g.Edges))
	for _, e := range g.Edges {
		if !ex.edge(e.From, e.To) {
			cycleEdges = append(cycleEdges, e)
		}
	}
	nodeIDs := make([]string, 0, len(observedNodes))
	for id := range observedNodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	if cycle := findCycle(nodeIDs, cycleEdges); len(cycle) > 0 {
		issues = append(issues, Issue{Kind: "cycle", Message: "lock edge cycle: " + strings.Join(cycle, " -> ")})
	}

	baseUnresolved := map[string]Unresolved{}
	for _, u := range b.Unresolved {
		baseUnresolved[unresolvedKey(u)] = u
	}
	observedUnresolved := map[string]bool{}
	added, removed := 0, 0
	for _, u := range g.Unresolved {
		key := unresolvedKey(u)
		observedUnresolved[key] = true
		if _, ok := baseUnresolved[key]; !ok {
			added++
			if !ex.unresolvedMatch(u) {
				issues = append(issues, Issue{
					Kind:    "unregistered_unresolved",
					Message: fmt.Sprintf("unregistered unresolved %s:%d %s %s (%s)", u.File, u.Line, u.Function, u.Expr, u.Reason),
				})
			}
		}
	}
	for key, u := range baseUnresolved {
		if !observedUnresolved[key] {
			removed++
			if !ex.unresolvedMatch(u) {
				issues = append(issues, Issue{
					Kind:    "stale_unresolved",
					Message: fmt.Sprintf("baseline unresolved not observed: %s:%d %s %s (%s)", u.File, u.Line, u.Function, u.Expr, u.Reason),
				})
			}
		}
	}

	sort.Slice(issues, func(i, j int) bool {
		if issues[i].Kind != issues[j].Kind {
			return issues[i].Kind < issues[j].Kind
		}
		return issues[i].Message < issues[j].Message
	})
	return CheckReport{
		Issues:             issues,
		Nodes:              len(g.Nodes),
		Edges:              len(g.Edges),
		UnresolvedCurrent:  len(g.Unresolved),
		UnresolvedBaseline: len(b.Unresolved),
		UnresolvedAdded:    added,
		UnresolvedRemoved:  removed,
	}
}

// findCycle 在锁边图中查找并返回一个环路径。
func findCycle(nodes []string, edges []Edge) []string {
	adj := map[string][]string{}
	for _, e := range edges {
		if e.From == "" || e.To == "" || e.From == e.To {
			continue
		}
		adj[e.From] = append(adj[e.From], e.To)
	}
	for k := range adj {
		sort.Strings(adj[k])
	}
	color := map[string]int{} // 0=white, 1=gray, 2=black
	var stack, cycle []string
	var dfs func(string) bool
	dfs = func(u string) bool {
		color[u] = 1
		stack = append(stack, u)
		for _, v := range adj[u] {
			switch color[v] {
			case 1:
				idx := 0
				for i, n := range stack {
					if n == v {
						idx = i
						break
					}
				}
				cycle = append(append([]string(nil), stack[idx:]...), v)
				return true
			case 0:
				if dfs(v) {
					return true
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[u] = 2
		return false
	}
	all := append([]string(nil), nodes...)
	seen := map[string]bool{}
	for _, n := range all {
		seen[n] = true
	}
	for k := range adj {
		if !seen[k] {
			seen[k] = true
			all = append(all, k)
		}
	}
	sort.Strings(all)
	for _, n := range all {
		if color[n] == 0 && dfs(n) {
			return cycle
		}
	}
	return nil
}
