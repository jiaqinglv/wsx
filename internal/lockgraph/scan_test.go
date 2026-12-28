package lockgraph

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

func scanFixture(t *testing.T) *Graph {
	t.Helper()
	root := t.TempDir()
	writeFile(t, root, "root.go", `package ws

import (
	"sync"
	_ "unsafe"
	. "fmt"
)

type AliasTask = Task

type Task struct {
	mu    sync.RWMutex
	sub   *Sub
	items []*Sub
	tasks map[*Sub]int
}

type Sub struct {
	mu    sync.Mutex
	inner sync.Mutex
}

type LockHolder struct {
	ServerMutex *sync.RWMutex
}

type NoMu struct {
	x int
}

var packageMu sync.Mutex
var fallbackMu sync.RWMutex
var anon = struct {
	mu sync.Mutex
	n  int
}{n: 1}
var typedAnon struct {
	mu sync.Mutex
}
var typedTask Task

func globalLock() *sync.Mutex { return &packageMu }
func helperNoLock() *sync.Mutex { return nil }
func declareOnly() *sync.Mutex
func nestedHelper() *sync.Mutex {
	_ = func() *sync.Mutex { return &packageMu }
	return &packageMu
}
func blankParam(_ *sync.Mutex) {}
func makeHolder() (*Sub, bool) { return &Sub{}, true }
func genericFn[A, B any](a A, b B) {}
func loopPost() {
	for j := 0; j < 1; j++ {
		packageMu.Lock()
		packageMu.Unlock()
	}
}
func emptySelect() { select{} }

func (h *LockHolder) serverLock() *sync.RWMutex {
	if h != nil && h.ServerMutex != nil {
		return h.ServerMutex
	}
	return &fallbackMu
}
func (h *LockHolder) otherLock() *sync.RWMutex { return &fallbackMu }
func (s *Sub) spaceLock() *sync.RWMutex { return &fallbackMu }
func (s *Sub) dupLock() *sync.Mutex { return &s.mu }
func (t *Task) dupLock() *sync.Mutex { return &t.mu }

func exercise(h *LockHolder, t *Task, s *Sub, cond bool, ch chan int, x any, mu *sync.Mutex, pp **sync.Mutex) {
	lock := h.serverLock()
	lock.Lock()
	defer lock.Unlock()
	t.mu.Lock()
	s.mu.Lock()
	s.mu.Unlock()
	t.mu.Unlock()

	sub := t.sub
	sub.mu.Lock()
	sub.inner.Lock()
	sub.inner.Unlock()
	sub.mu.Unlock()

	for _, it := range t.items {
		it.mu.Lock()
		it.mu.Unlock()
	}
	for k := range t.tasks {
		k.mu.Lock()
		k.mu.Unlock()
	}

	var at *AliasTask
	at = &Task{}
	at.mu.Lock()
	at.mu.Unlock()

	var lm sync.Mutex
	lm.Lock()
	lm.Unlock()

	var pm *sync.Mutex
	if cond {
		pm = mu
		pm.Lock()
		pm.Unlock()
	}
	if pm != nil {
		pm.Lock()
		pm.Unlock()
	}

	packageMu.Lock()
	globalLock().Lock()
	globalLock().Unlock()
	packageMu.Unlock()

	anon.mu.Lock()
	anon.mu.Unlock()

	if !lock.TryLock() {
		return
	}
	lock.Unlock()
	if lock.TryLock() {
		lock.Unlock()
	} else {
		lock.Unlock()
	}
	if cond {
		s.mu.Lock()
	} else {
		s.inner.Lock()
		s.inner.Unlock()
	}
	s.mu.Unlock()

	defer lock.Lock()
	go lock.Lock()

	switch cond {
	case true:
		t.mu.Lock()
		t.mu.Unlock()
	default:
		s.mu.Lock()
		s.mu.Unlock()
	}
	switch cond {
	case true:
		t.mu.Lock()
		t.mu.Unlock()
	}
	switch x.(type) {
	case int:
		t.mu.Lock()
		t.mu.Unlock()
	default:
		s.mu.Lock()
		s.mu.Unlock()
	}
	switch x.(type) {
	case int:
	}

	select {
	case <-ch:
		t.mu.Lock()
		t.mu.Unlock()
	default:
		s.mu.Lock()
		s.mu.Unlock()
	}

	for i := 0; cond; i++ {
		t.mu.Lock()
		t.mu.Unlock()
		if cond {
			continue
		}
		break
	}

	defer func() {
		t.mu.Lock()
		t.mu.Unlock()
	}()
	go func() {
		s.mu.Lock()
		s.mu.Unlock()
	}()

lbl:
	for range []int{1} {
		x = x
		x++
		ch <- 1
		_ = []int{1}[0:1:1]
		_ = x.(int)
		_ = map[int]int{1: 2}
		_ = []func(){func() { t.mu.Lock(); t.mu.Unlock() }}[0]
		mm := map[int]func(){1: func() { s.mu.Lock(); s.mu.Unlock() }}
		_ = mm
		_ = (*int)(nil)
		_ = cond && func() bool { t.mu.Lock(); t.mu.Unlock(); return true }()
		if cond {
			break lbl
		}
	}

	notify, ok := makeHolder()
	if ok {
		notify.mu.Lock()
		notify.mu.Unlock()
	}

	if z := 1; z > 0 {
	}
	if helperNoLock() != nil {
	}
	if !lock.TryLock() {
		lock.Unlock()
	} else {
		lock.Unlock()
	}
	switch z := 1; z {
	case 1:
	}
	switch z := 1; x.(type) {
	case int:
	}
	switch cond {
	case true:
		fallthrough
	default:
	}
	genericFn[int, string](1, "x")
	var inferred = &Task{}
	var aliasLock = globalLock()
	aliasLock.Lock()
	aliasLock.Unlock()
	_ = inferred

	const c = 1
	var _ = c
	var v Task
	_ = v
	_ = (*pp)
	_ = lock
}

func exerciseUnresolved(h *LockHolder, n *NoMu, u any, ch chan *sync.Mutex, ghost interface{}, pp **sync.Mutex, pMu *sync.Mutex) {
	h.missingLock().Lock()
	missingFunc().Lock()
	h.unknownField.Lock()
	n.mu.Lock()
	u.mu.Lock()
	u.nope.Lock()
	why.Lock()
	why.Unlock()
	(<-ch).Lock()
	([]int{}).Lock()
	(*pMu).Lock()
	(*pMu).Unlock()
	ghost.mu.Lock()
	ghost.mu.Unlock()
	ghost.spaceLock().Lock()
	ghost.spaceLock().Unlock()
	ghost.dupLock().Lock()
	ghost.dupLock().Unlock()
	ghost.serverLock().Lock()
	ghost.serverLock().Unlock()
	h.spaceLock().Lock()
	h.spaceLock().Unlock()
	helperNoLock().Lock()
	func() *sync.Mutex { return &packageMu }().Lock()
	h.ServerMutex.Lock()
	h.ServerMutex.Unlock()
	if u.mu.TryLock() {
		return
	}
	h.serverLock().Lock()
	h.serverLock().Unlock()
	globalLock().Lock()
	globalLock().Unlock()
	fallbackMu.Lock()
	fallbackMu.Unlock()
	_, _ = ghost, pMu
}
`)
	writeFile(t, root, "root_test.go", "this is not go source")
	writeFile(t, root, "other/bad.go", "package broken import")
	writeFile(t, root, "internal/pkg/sub/helper.go", `package sub

import "sync"

type Box struct {
	mu sync.RWMutex
	m  map[int]*Inner
}

type Inner struct {
	mu sync.Mutex
}

func use(b *Box) {
	b.mu.Lock()
	for _, in := range b.m {
		in.mu.Lock()
		in.mu.Unlock()
	}
	b.mu.Unlock()
}
`)
	writeFile(t, root, "internal/pkg/sub/helper_test.go", "this is not go source")
	writeFile(t, root, "internal/pkg/sub/testdata/bad.go", "package broken import")
	writeFile(t, root, "internal/pkg/sub/.hidden/bad.go", "package broken import")
	writeFile(t, root, "internal/pkg/sub/vendor/bad.go", "package broken import")

	g, err := Scan(ScanConfig{
		Root:             root,
		NonRecursiveDirs: []string{"."},
		RecursiveDirs:    []string{"internal"},
		SkipDirNames:     []string{"testdata", "vendor", ".git"},
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return g
}

func nodeIDs(g *Graph) map[string]bool {
	out := map[string]bool{}
	for _, n := range g.Nodes {
		out[n.ID] = true
	}
	return out
}

func edgeSet(g *Graph) map[[2]string]bool {
	out := map[[2]string]bool{}
	for _, e := range g.Edges {
		out[[2]string{e.From, e.To}] = true
	}
	return out
}

func TestScanComprehensive(t *testing.T) {
	g := scanFixture(t)
	nodes := nodeIDs(g)
	for _, id := range []string{
		"Task.mu", "Sub.mu", "Sub.inner", "LockHolder.ServerMutex",
		"packageMu", "fallbackMu", "anon.mu", "exercise.local.lm",
		"internal.pkg.sub.Box.mu", "internal.pkg.sub.Inner.mu",
		"exerciseUnresolved.local.pMu",
	} {
		if !nodes[id] {
			t.Errorf("missing node %q; got %v", id, nodes)
		}
	}
	if nodes["exerciseUnresolved.local.pm"] {
		t.Errorf("pointer local var should not create node: %v", nodes)
	}
	edges := edgeSet(g)
	wantEdges := [][2]string{
		{"LockHolder.ServerMutex", "Task.mu"},
		{"Task.mu", "Sub.mu"},
		{"Sub.mu", "Sub.inner"},
		{"LockHolder.ServerMutex", "packageMu"},
		{"internal.pkg.sub.Box.mu", "internal.pkg.sub.Inner.mu"},
	}
	for _, want := range wantEdges {
		if !edges[want] {
			t.Errorf("missing edge %v -> %v; edges=%v", want[0], want[1], edges)
		}
	}
	if len(g.Unresolved) == 0 {
		t.Fatal("expected unresolved entries")
	}
	reasons := map[string]bool{}
	for _, u := range g.Unresolved {
		reasons[u.Reason] = true
	}
	for _, want := range []string{
		"unknown lock helper method LockHolder.missingLock",
		"unknown lock helper function missingFunc",
		"unknown lock field unknownField",
		"field mu is not a lock on type NoMu",
		"ambiguous lock field mu",
		"unknown lock identifier why",
		"unsupported lock expression",
		"unknown lock helper method LockHolder.spaceLock",
		"unsupported lock helper call",
		"unknown lock helper method dupLock",
		"deferred lock acquisition not analyzed",
		"goroutine lock acquisition not analyzed",
	} {
		found := false
		for r := range reasons {
			if strings.Contains(r, want) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("missing unresolved reason %q; got %v", want, reasons)
		}
	}
	for _, u := range g.Unresolved {
		if u.Action != "lock" && u.Action != "unlock" {
			t.Errorf("bad action: %+v", u)
		}
	}
}

func TestScanErrors(t *testing.T) {
	if _, err := Scan(ScanConfig{Root: t.TempDir()}); err == nil {
		t.Fatal("expected no dirs error")
	}
	root := t.TempDir()
	if _, err := Scan(ScanConfig{Root: root, NonRecursiveDirs: []string{"missing"}}); err == nil {
		t.Fatal("expected read dir error")
	}
	if _, err := Scan(ScanConfig{Root: root, RecursiveDirs: []string{"missing"}}); err == nil {
		t.Fatal("expected scan dir error")
	}
	badRoot := t.TempDir()
	writeFile(t, badRoot, "bad.go", "package x\nfunc {")
	if _, err := Scan(ScanConfig{Root: badRoot, NonRecursiveDirs: []string{"."}}); err == nil {
		t.Fatal("expected parse error")
	}
	cfg, err := normalizeConfig(ScanConfig{NonRecursiveDirs: []string{"."}})
	if err != nil || cfg.Root != "." {
		t.Fatalf("normalize default root = %+v, %v", cfg, err)
	}
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	if _, err := Scan(DefaultScanConfig(missingRoot)); err == nil {
		t.Fatal("expected root missing error")
	}
}

func TestScanEmptyRootAndDedup(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "a.go", `package x

import "sync"

type X struct{ mu sync.Mutex }
var v sync.Mutex

func f(x *X) {
	x.mu.Lock()
	x.mu.Unlock()
	v.Lock()
	v.Unlock()
	x.mu.Lock()
	x.mu.Unlock()
}
`)
	g, err := Scan(ScanConfig{
		Root:             root,
		NonRecursiveDirs: []string{"."},
		RecursiveDirs:    []string{"."},
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(g.Nodes) != 2 || len(g.Edges) != 0 {
		t.Fatalf("unexpected graph: %+v", g)
	}
	if g.Version != Version {
		t.Fatalf("version = %d", g.Version)
	}
}

func TestParseImportsAndTypeHelpers(t *testing.T) {
	// parseImports handles bad string and blank/dot imports.
	imports := parseImports(astFileWithImports(t))
	if imports["sync"] != "sync" {
		t.Fatalf("imports = %v", imports)
	}
	// baseTypeName covers common type forms.
	if got := baseTypeName(nil); got != "" {
		t.Fatalf("nil base = %q", got)
	}
	// Direct coverage for resolver/state helpers.
	p := newPkg(".", nil)
	if p.canonicalType("A") != "A" {
		t.Fatal("canonical self")
	}
	p.typeAliases["A"] = "B"
	p.typeAliases["B"] = "C"
	if got := p.canonicalType("A"); got != "C" {
		t.Fatalf("canonical = %q", got)
	}
	// Alias cycle stops.
	p.typeAliases["C"] = "A"
	if got := p.canonicalType("A"); got == "" {
		t.Fatal("alias cycle should return a name")
	}
	// Field range helpers.
	if k, v := rangeFieldType(parseExpr(t, "map[int]*T")); k != "int" || v != "T" {
		t.Fatalf("map range = %q,%q", k, v)
	}
	if k, v := rangeFieldType(parseExpr(t, "[]*T")); k != "" || v != "T" {
		t.Fatalf("slice range = %q,%q", k, v)
	}
	if k, v := rangeFieldType(&ast.Ellipsis{Elt: parseExpr(t, "T")}); k != "" || v != "T" {
		t.Fatalf("ellipsis range = %q,%q", k, v)
	}
	if k, v := rangeFieldType(parseExpr(t, "int")); k != "" || v != "" {
		t.Fatalf("plain range = %q,%q", k, v)
	}
	if st, ok := unwrapStructType(parseExpr(t, "(struct{ x int })")); !ok || st == nil {
		t.Fatal("unwrap struct")
	}
	if _, ok := unwrapStructType(parseExpr(t, "int")); ok {
		t.Fatal("unwrap non-struct")
	}
	// mutexType cases.
	if got, ok := mutexType(parseExpr(t, "sync.Mutex"), map[string]string{"sync": "sync"}); !ok || got != "sync.Mutex" {
		t.Fatalf("mutexType = %q,%v", got, ok)
	}
	if got, ok := mutexType(parseExpr(t, "(*sync.RWMutex)"), map[string]string{"sync": "sync"}); !ok || got != "*sync.RWMutex" {
		t.Fatalf("mutexType ptr = %q,%v", got, ok)
	}
	if _, ok := mutexType(nil, nil); ok {
		t.Fatal("nil mutexType")
	}
	if _, ok := mutexType(parseExpr(t, "sync.Once"), map[string]string{"sync": "sync"}); ok {
		t.Fatal("Once is not mutex")
	}
	if _, ok := mutexType(parseExpr(t, "other.Mutex"), map[string]string{"sync": "sync"}); ok {
		t.Fatal("non-sync selector")
	}
	if _, ok := mutexType(parseExpr(t, "Mutex"), map[string]string{"sync": "sync"}); ok {
		t.Fatal("unqualified Mutex")
	}
	if got := baseTypeName(parseExpr(t, "pkg.T")); got != "T" {
		t.Fatalf("selector base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "[]*T")); got != "T" {
		t.Fatalf("slice base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "map[int]*T")); got != "T" {
		t.Fatalf("map base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "chan T")); got != "T" {
		t.Fatalf("chan base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "M[int]")); got != "M" {
		t.Fatalf("index base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "M[int,string]")); got != "M" {
		t.Fatalf("indexlist base = %q", got)
	}
	if got := baseTypeName(&ast.Ellipsis{Elt: parseExpr(t, "T")}); got != "T" {
		t.Fatalf("ellipsis base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "(T)")); got != "T" {
		t.Fatalf("paren base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "func()")); got != "" {
		t.Fatalf("func base = %q", got)
	}
	if got := baseTypeName(parseExpr(t, "*T")); got != "T" {
		t.Fatalf("star base = %q", got)
	}
	// state helpers.
	if mergeStates(nil, nil) != nil {
		t.Fatal("merge nil")
	}
	a := newState()
	a.aliases["x"] = "A"
	a.types["x"] = "T"
	b := newState()
	b.aliases["x"] = "B"
	b.types["x"] = "T"
	m := mergeStates(a, b)
	if _, ok := m.aliases["x"]; ok {
		t.Fatal("conflicting alias should be dropped")
	}
	if m.types["x"] != "T" {
		t.Fatal("same type should be kept")
	}
	c := newState()
	c.aliases["y"] = "Y"
	c.types["y"] = "U"
	m2 := mergeStates(a, c)
	if m2.aliases["x"] != "A" || m2.aliases["y"] != "Y" || m2.types["y"] != "U" {
		t.Fatalf("one-sided merge = %+v", m2)
	}
	if mergeStates(a, nil) != a || mergeStates(nil, c) != c {
		t.Fatal("merge with nil")
	}
	if mergeAll(nil) != nil {
		t.Fatal("mergeAll empty")
	}
}

func TestDirectHelpersAndCollector(t *testing.T) {
	fset := token.NewFileSet()
	p := newPkg(".", fset)
	p.lockFields["F"] = map[string]string{"T": "T.F"}
	p.lockFields["Unique"] = map[string]string{"T": "U"}
	p.lockFields["Amb"] = map[string]string{"A": "A.amb", "B": "B.amb"}
	p.packageVars["pv"] = "PV"
	p.packageVarTypes["pvType"] = "T"
	p.structFields["S"] = map[string]string{"f": "T"}
	p.funcReturns["newT"] = "T"
	p.methodReturns["S.m"] = "T"
	p.typeAliases["Alias"] = "T"
	types := map[string]string{"x": "S", "m": "M", "alias": "Alias"}
	exprCases := []struct {
		src  string
		want string
	}{
		{"x", "S"},
		{"alias", "T"},
		{"pvType", "T"},
		{"unknown", ""},
		{"(x)", "S"},
		{"*x", "S"},
		{"&x", "S"},
		{"x.f", "T"},
		{"m[0]", "M"},
		{"m[int, string]", "M"},
		{"S{}", "S"},
		{"x.(T)", "T"},
		{"new(T)", "T"},
		{"newT()", "T"},
		{"x.m()", "T"},
		{"foo()", ""},
	}
	for _, tc := range exprCases {
		if got := p.exprType(parseExpr(t, tc.src), types); got != tc.want {
			t.Errorf("exprType(%q) = %q, want %q", tc.src, got, tc.want)
		}
	}
	noType := &ast.TypeAssertExpr{X: parseExpr(t, "x")}
	if got := p.exprType(noType, types); got != "" {
		t.Fatalf("type assert no type = %q", got)
	}

	// helper return resolver branches.
	if got := resolveHelperReturnExpr(parseExpr(t, "u.Unique"), p, ""); got != "U" {
		t.Fatalf("unique helper field = %q", got)
	}
	if got := resolveHelperReturnExpr(parseExpr(t, "u.Amb"), p, ""); got != "" {
		t.Fatalf("ambiguous helper field = %q", got)
	}
	p.packageVars["pkgLock"] = "PKG"
	lockFile := &fileInfo{rel: "x.go", imports: map[string]string{}}
	c := &collector{
		fset:       fset,
		nodes:      map[string]Node{},
		edges:      map[string]Edge{},
		unresolved: map[string]Unresolved{},
	}
	a := &funcAnalyzer{p: p, c: c, file: lockFile, label: "F"}
	st := newState()
	st.aliases["al"] = "AL"
	if id, _ := p.resolveLockRef(parseExpr(t, "al"), st); id != "AL" {
		t.Fatalf("alias resolve = %q", id)
	}
	if id, _ := p.resolveLockRef(parseExpr(t, "&pv"), st); id != "PV" {
		t.Fatalf("addr resolve = %q", id)
	}
	if id, _ := p.resolveLockRef(parseExpr(t, "*al"), st); id != "AL" {
		t.Fatalf("star resolve = %q", id)
	}
	if id, _ := p.resolveLockRef(parseExpr(t, "ghost.Unique"), st); id != "U" {
		t.Fatalf("unique field resolve = %q", id)
	}
	if _, reason := p.resolveLockRef(parseExpr(t, "!pv"), st); reason != "unsupported lock expression" {
		t.Fatalf("bad unary reason = %q", reason)
	}
	if _, reason := p.resolveLockRef(parseExpr(t, "ghost"), st); reason != "unknown lock identifier ghost" {
		t.Fatalf("bad ident reason = %q", reason)
	}
	if _, reason := p.resolveLockRef(parseExpr(t, "ghost.nope"), st); reason != "unknown lock field nope" {
		t.Fatalf("bad field reason = %q", reason)
	}

	// Explicit nil/unsupported statement and expression paths.
	if _, _, _, ok := tryLockCall(parseExpr(t, "x.Close()")); ok {
		t.Fatal("non-trylock call")
	}
	if _, _, _, ok := tryLockCall(parseExpr(t, "f()")); ok {
		t.Fatal("non-selector call")
	}
	if got := a.analyzeExpr(nil, st); got != st {
		t.Fatal("nil expr")
	}
	if got := a.analyzeExpr(parseExpr(t, "x"), nil); got != nil {
		t.Fatal("nil state expr")
	}
	if got := a.analyzeStmt(&ast.EmptyStmt{}, st); got != st {
		t.Fatal("empty stmt")
	}
	if got := a.analyzeStmt(&ast.BadStmt{}, st); got != st {
		t.Fatal("bad stmt")
	}

	// Collector dedup and deterministic sorting of all unresolved fields.
	c.addNode(Node{ID: "A"})
	c.addNode(Node{ID: "A"})
	c.addEdge("A", "B", "f.go", "F", 1)
	c.addEdge("A", "B", "g.go", "F", 2)
	c.addEdge("A", "C", "f.go", "F", 3)
	u := Unresolved{File: "f.go", Line: 1, Function: "F", Expr: "e", Action: "lock", Reason: "r"}
	c.addUnresolved(u)
	c.addUnresolved(u)
	g := c.graph()
	if len(g.Nodes) != 1 || len(g.Edges) != 2 || len(g.Unresolved) != 1 {
		t.Fatalf("collector dedup = %+v", g)
	}
	pairs := []map[string]Unresolved{
		{"1": {File: "b"}, "2": {File: "a"}},
		{"1": {File: "a", Line: 2}, "2": {File: "a", Line: 1}},
		{"1": {File: "a", Line: 1, Function: "b"}, "2": {File: "a", Line: 1, Function: "a"}},
		{"1": {File: "a", Line: 1, Function: "f", Expr: "b"}, "2": {File: "a", Line: 1, Function: "f", Expr: "a"}},
		{"1": {File: "a", Line: 1, Function: "f", Expr: "e", Action: "b"}, "2": {File: "a", Line: 1, Function: "f", Expr: "e", Action: "a"}},
		{"1": {File: "a", Line: 1, Function: "f", Expr: "e", Action: "l", Reason: "b"}, "2": {File: "a", Line: 1, Function: "f", Expr: "e", Action: "l", Reason: "a"}},
	}
	for _, pair := range pairs {
		c.unresolved = pair
		if got := c.graph(); len(got.Unresolved) != 2 {
			t.Fatalf("pair graph = %+v", got)
		}
	}
}
