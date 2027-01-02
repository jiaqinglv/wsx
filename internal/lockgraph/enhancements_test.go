package lockgraph

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

func scanSource(t *testing.T, files map[string]string) *Graph {
	t.Helper()
	root := t.TempDir()
	for rel, src := range files {
		writeFile(t, root, rel, src)
	}
	g, err := Scan(ScanConfig{Root: root, NonRecursiveDirs: []string{"."}})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return g
}

func TestMultiLayerHelperSummaryPropagation(t *testing.T) {
	g := scanSource(t, map[string]string{"a.go": `package ws

import "sync"

type Box struct {
	mu    sync.Mutex
	mid   sync.Mutex
	inner sync.Mutex
}

func (b *Box) deep() {
	b.inner.Lock()
	b.inner.Unlock()
}

func (b *Box) midLayer() {
	b.deep()
}

func firstLayer(b *Box) {
	b.midLayer()
}

func forwardCaller(b *Box) {
	b.mid.Lock()
	defer b.mid.Unlock()
	hiddenLater(b)
}

func hiddenLater(b *Box) {
	b.inner.Lock()
	b.inner.Unlock()
}

func use(b *Box) {
	b.mu.Lock()
	defer b.mu.Unlock()
	firstLayer(b)
}
`})
	edges := edgeSet(g)
	for _, want := range [][2]string{
		{"Box.mu", "Box.inner"},
		{"Box.mid", "Box.inner"},
	} {
		if !edges[want] {
			t.Fatalf("missing multi-layer propagated edge %v; edges=%v", want, edges)
		}
	}
}

func TestMayHeldPropagatesEdgesAndUnresolved(t *testing.T) {
	g := scanSource(t, map[string]string{"a.go": `package ws

import "sync"

type Box struct {
	mu    sync.Mutex
	inner sync.Mutex
}

func helper(b *Box) {
	b.inner.Lock()
	b.inner.Unlock()
}

func use(b *Box, cond bool) {
	if cond {
		b.mu.Lock()
	}
	helper(b)
	b.unknown()
	unknownFn()
}
`})
	if edges := edgeSet(g); !edges[[2]string{"Box.mu", "Box.inner"}] {
		t.Fatalf("missing may-held edge Box.mu -> Box.inner; edges=%v", edges)
	}
	reasons := map[string]bool{}
	for _, u := range g.Unresolved {
		reasons[u.Reason] = true
	}
	for _, want := range []string{
		"unknown lock summary for Box.unknown while holding locks",
		"unknown callee unknownFn while holding locks",
	} {
		if !reasons[want] {
			t.Errorf("missing may-held unresolved %q; got %v", want, reasons)
		}
	}
}

func TestLocalAliasesAndKnownMethodSummaries(t *testing.T) {
	g := scanSource(t, map[string]string{"a.go": `package ws

import (
	"sync"
	atomic "sync/atomic"

	cm "example/concurrentmap"
)

type Map[K comparable, V any] = cm.Map[K, V]

type Box struct {
	mu    sync.Mutex
	inner sync.Mutex
	refs  *Map[string, int]
	n     atomic.Int64
}

func use(b *Box) {
	mu := &b.mu
	alias := mu
	alias.Lock()
	b.refs.Get("k")
	b.refs.Set("k", 1)
	b.refs.Unknown("k")
	b.n.Load()
	b.inner.Lock()
	b.inner.Unlock()
	alias.Unlock()
}

func locals() {
	var l sync.Mutex
	p := &l
	q := p
	q.Lock()
	q.Unlock()
	var m sync.Mutex
	r := &m
	r.Lock()
	r.Unlock()
}
`})
	nodes := nodeIDs(g)
	for _, id := range []string{"Box.mu", "Box.inner", "locals.local.l", "locals.local.m"} {
		if !nodes[id] {
			t.Errorf("missing node %q; got %v", id, nodes)
		}
	}
	if edges := edgeSet(g); !edges[[2]string{"Box.mu", "Box.inner"}] {
		t.Fatalf("missing alias edge Box.mu -> Box.inner; edges=%v", edges)
	}
	for _, u := range g.Unresolved {
		if strings.Contains(u.Expr, "refs.Get") || strings.Contains(u.Expr, "refs.Set") || strings.Contains(u.Expr, "n.Load") {
			t.Fatalf("known method should be resolved: %+v", u)
		}
	}
	foundUnknownMap := false
	for _, u := range g.Unresolved {
		if strings.Contains(u.Reason, "unknown lock summary for Map.Unknown") {
			foundUnknownMap = true
		}
	}
	if !foundUnknownMap {
		t.Fatalf("missing unknown Map method unresolved: %+v", g.Unresolved)
	}
}

func TestAnalyzeFunctionsSummaryWithoutCollectFunctionInfo(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", "package x\nfunc f() {}\n", 0)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	p := newPkg(".", fset)
	p.files = []fileInfo{{rel: "x.go", imports: map[string]string{}, file: f}}
	c := &collector{fset: fset, nodes: map[string]Node{}, edges: map[string]Edge{}, unresolved: map[string]Unresolved{}}
	p.analyzeFunctions(c)
}

func TestPropagateCallSummaryBranches(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", `package x
func f() {
	len(x)
	obj.Do()
	pkg.Do()
}
`, 0)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	var calls []*ast.CallExpr
	ast.Inspect(f, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok {
			calls = append(calls, c)
		}
		return true
	})
	p := newPkg(".", fset)
	c := &collector{fset: fset, nodes: map[string]Node{}, edges: map[string]Edge{}, unresolved: map[string]Unresolved{}}
	file := &fileInfo{rel: "x.go", imports: map[string]string{"pkg": "example/pkg"}}
	a := &funcAnalyzer{p: p, c: c, file: file, label: "F", summaryOnly: true}
	a.propagateCall(calls[0], newState()) // resolved builtin with acquired == nil

	p.typeNames["Known"] = true
	aFull := &funcAnalyzer{p: p, c: c, file: file, label: "F"}
	stHeld := newState()
	stHeld.held["L"] = struct{}{}
	aFull.propagateCall(calls[1], stHeld)

	stTyped := newState()
	stTyped.types["obj"] = "UnknownType"
	stTyped.held["L"] = struct{}{}
	aFull.propagateCall(calls[1], stTyped)

	stPkg := newState()
	stPkg.types["pkg"] = "UnknownType"
	aFull.propagateCall(calls[2], stPkg)
}

func TestClosuresBoolRefinementAndControlFlowNil(t *testing.T) {
	g := scanSource(t, map[string]string{"a.go": `package ws

import "sync"

type Box struct {
	mu    sync.Mutex
	inner sync.Mutex
	pmu   *sync.Mutex
}

func withCB(fn func()) { _ = fn }

func lockSelf(b *Box) {
	b.mu.Lock()
	b.mu.Unlock()
}

func closures(b *Box) {
	b.mu.Lock()
	unlock := func() {
		b.mu.Unlock()
	}
	unlock()
	b.inner.Lock()
	b.inner.Unlock()
	b.mu.Lock()
	lockSelf(b)
	b.mu.Unlock()
	withCB(func() {
		b.inner.Lock()
		b.inner.Unlock()
	})
	withParam := func(mu *sync.Mutex) {
		mu.Unlock()
	}
	withParam(nil)
	withResult := func() int { return 0 }
	_ = withResult()
}

func declTracking(b *Box) {
	var fnVar = func() {}
	_ = fnVar
	var boolVar = true
	_ = boolVar
	var numVar = 1
	_ = numVar
	if b != nil {
		fnVar = 1
		_ = fnVar
		boolVar = b.mu == b.mu
		_ = boolVar
	}
}

func boolFlow(b *Box, cond bool) {
	f := true
	if f {
		b.mu.Lock()
		b.mu.Unlock()
	}
	if !f {
		b.inner.Lock()
	} else {
		b.inner.Unlock()
	}
	f = false
	if f {
		b.inner.Lock()
	} else {
		b.mu.Lock()
		b.mu.Unlock()
	}
	if f {
		b.inner.Lock()
	}
	if !f {
		b.inner.Lock()
		b.inner.Unlock()
	}
	if cond {
		b.inner.Lock()
		b.inner.Unlock()
	}
	f = cond
	_ = f
}

func nilFlow(b *Box) {
	al := b.pmu
	if b.pmu == nil {
		_ = al
	}
	if b.pmu != nil {
		b.pmu.Lock()
		b.pmu.Unlock()
	}
	if nil == b.pmu {
		_ = al
	}
	_ = al
}

func stopInAssign() {
	stop := func() int { return 0 }
	_ = stop
	x := stop()
	_ = x
}

func stopInDecl() {
	stop := func() int { return 0 }
	_ = stop
	var x = stop()
	_ = x
}

func stopInIfInit() {
	stop := func() int { return 0 }
	_ = stop
	if x := stop(); x != 0 {
	}
}

func stopInIfCond() {
	stop := func() int { return 0 }
	_ = stop
	if stop() != nil {
	}
}

func stopClosureReturnNil() {
	stop := func() { return }
	stop()
}

func stopInFor() {
	stopI := func() int { return 0 }
	_ = stopI
	for ; stopI() != 0; {
	}
}

func stopInRange() {
	stopS := func() []int { return nil }
	_ = stopS
	for range stopS() {
	}
}

func stopInSwitch() {
	stopV := func() int { return 0 }
	_ = stopV
	switch stopV() {
	case 1:
	}
}

func stopInTypeSwitch() {
	stopT := func() any { return nil }
	_ = stopT
	switch stopT().(type) {
	default:
	}
}
`})
	edges := edgeSet(g)
	if edges[[2]string{"Box.mu", "Box.inner"}] {
		t.Fatalf("callback argument should not inherit held outer lock: %v", edges)
	}
	for _, u := range g.Unresolved {
		if strings.Contains(u.Expr, "withParam") || strings.Contains(u.Expr, "withResult") {
			t.Fatalf("local closure call should be resolved: %+v", u)
		}
	}
}

func TestStateCloneMergeClosureBoolAndNilHelpers(t *testing.T) {
	f1 := &ast.FuncLit{}
	f2 := &ast.FuncLit{}
	a := newState()
	a.aliases["x"] = "A"
	a.closures["f"] = f1
	a.closures["h"] = f1
	a.bools["x"] = true
	a.bools["y"] = true
	b := newState()
	b.aliases["x"] = "B"
	b.closures["f"] = f1
	b.closures["h"] = f2
	b.closures["g"] = f2
	b.bools["x"] = true
	b.bools["y"] = false
	b.bools["z"] = false
	m := mergeStates(a, b)
	if m.closures["f"] != f1 || m.closures["g"] != f2 {
		t.Fatalf("closure merge = %+v", m.closures)
	}
	if _, ok := m.closures["h"]; ok {
		t.Fatalf("conflicting closure should be dropped: %+v", m.closures)
	}
	if !m.bools["x"] || m.bools["z"] {
		t.Fatalf("bool merge = %+v", m.bools)
	}
	if _, ok := m.bools["y"]; ok {
		t.Fatalf("conflicting bool should be dropped: %+v", m.bools)
	}
	if _, _, ok := nilCheckExpr(parseExpr(t, "x == y")); ok {
		t.Fatal("non-nil comparison should not match")
	}
	if _, _, ok := nilCheckExpr(parseExpr(t, "x")); ok {
		t.Fatal("plain ident should not match")
	}
	if _, ok := boolLiteral(parseExpr(t, "x")); ok {
		t.Fatal("plain ident should not be bool literal")
	}
	if _, ok := boolLiteral(parseExpr(t, "1")); ok {
		t.Fatal("number should not be bool literal")
	}
	if !isNilIdent(parseExpr(t, "nil")) || isNilIdent(parseExpr(t, "x")) {
		t.Fatal("isNilIdent mismatch")
	}
	// Direct nil/control-flow analyzer guards.
	p := newPkg(".", nil)
	c := &collector{nodes: map[string]Node{}, edges: map[string]Edge{}, unresolved: map[string]Unresolved{}}
	file := &fileInfo{rel: "x.go", imports: map[string]string{}}
	fa := &funcAnalyzer{p: p, c: c, file: file, label: "F"}
	selectStmt := &ast.SelectStmt{Body: &ast.BlockStmt{}}
	if got := fa.analyzeSelect(selectStmt, nil); got != nil {
		t.Fatal("nil select state should stay nil")
	}
	if got := fa.analyzeSelect(selectStmt, newState()); got == nil {
		t.Fatal("empty select should keep state")
	}
	acl := &ast.FuncLit{Type: &ast.FuncType{}, Body: &ast.BlockStmt{}}
	if got := fa.analyzeClosureCall(acl, newState()); got == nil {
		t.Fatal("closure call with empty body should keep state")
	}
}
