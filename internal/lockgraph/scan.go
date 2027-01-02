package lockgraph

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// fileInfo 是已解析 Go 源文件及其 import 别名映射。
type fileInfo struct {
	rel     string
	imports map[string]string
	file    *ast.File
}

// rangeInfo 是 range 迭代中 key/value 变量类型信息。
type rangeInfo struct {
	key   string
	value string
}

// pkgInfo 是待分析包的 AST、文件与类型信息集合。
type pkgInfo struct {
	dirRel          string
	prefix          string
	files           []fileInfo
	lockFields      map[string]map[string]string // field -> owner type -> node id
	structFields    map[string]map[string]string // owner type -> field -> base type
	fieldRangeTypes map[string]map[string]rangeInfo
	packageVars     map[string]string
	packageVarTypes map[string]string
	typeAliases     map[string]string
	helperMethods   map[string]string // Type.Method -> node id
	helperByMethod  map[string]string // Method -> node id（唯一时）
	helperFuncs     map[string]string
	methodReturns   map[string]string // Type.Method -> base result type
	funcReturns     map[string]string // Func -> base result type
	funcAcquires    map[string]map[string]bool
	methodAcquires  map[string]map[string]bool
	funcNames       map[string]bool
	methodNames     map[string]bool
	typeNames       map[string]bool
	fset            *token.FileSet
}

// collector 收集锁节点、锁边与未解析记录以构建锁图。
type collector struct {
	fset       *token.FileSet
	nodes      map[string]Node
	edges      map[string]Edge
	unresolved map[string]Unresolved
}

// state 是单个分析路径上的锁持有状态集合。
type state struct {
	held     map[string]struct{} // may-held locks (union across branches)
	must     map[string]struct{} // definitely-held locks (intersection across branches)
	aliases  map[string]string
	closures map[string]*ast.FuncLit
	bools    map[string]bool
	types    map[string]string
}

// Scan 扫描配置指定的 Go 非测试源码并生成锁节点/锁边图。
func Scan(cfg ScanConfig) (*Graph, error) {
	cfg, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	rootAbs, _ := filepath.Abs(cfg.Root)
	files, err := collectFiles(rootAbs, cfg)
	if err != nil {
		return nil, err
	}
	c := &collector{
		fset:       token.NewFileSet(),
		nodes:      map[string]Node{},
		edges:      map[string]Edge{},
		unresolved: map[string]Unresolved{},
	}
	groups := map[string]*pkgInfo{}
	var dirs []string
	for _, abs := range files {
		rel, _ := filepath.Rel(rootAbs, abs)
		rel = filepath.ToSlash(rel)
		dirRel := filepath.ToSlash(filepath.Dir(rel))
		f, err := parser.ParseFile(c.fset, abs, nil, 0)
		if err != nil {
			return nil, fmt.Errorf("lockgraph: parse %s: %w", rel, err)
		}
		p := groups[dirRel]
		if p == nil {
			p = newPkg(dirRel, c.fset)
			groups[dirRel] = p
			dirs = append(dirs, dirRel)
		}
		p.files = append(p.files, fileInfo{rel: rel, imports: parseImports(f), file: f})
	}
	sort.Strings(dirs)
	for _, dir := range dirs {
		p := groups[dir]
		p.collectDecls(c)
		p.collectFunctionInfo()
		p.analyzeFunctions(c)
	}
	return c.graph(), nil
}

// normalizeConfig 校验并补全扫描配置默认值。
func normalizeConfig(cfg ScanConfig) (ScanConfig, error) {
	if cfg.Root == "" {
		cfg.Root = "."
	}
	if len(cfg.NonRecursiveDirs) == 0 && len(cfg.RecursiveDirs) == 0 {
		return cfg, errors.New("lockgraph: no scan directories configured")
	}
	return cfg, nil
}

// collectFiles 按配置收集待扫描的 Go 源文件列表。
func collectFiles(rootAbs string, cfg ScanConfig) ([]string, error) {
	seen := map[string]bool{}
	var files []string
	addFile := func(abs string) {
		if !seen[abs] {
			seen[abs] = true
			files = append(files, abs)
		}
	}
	addDir := func(dirRel string, recursive bool) error {
		dirAbs := filepath.Join(rootAbs, filepath.FromSlash(dirRel))
		if !recursive {
			entries, err := os.ReadDir(dirAbs)
			if err != nil {
				return fmt.Errorf("lockgraph: read dir %s: %w", dirRel, err)
			}
			for _, e := range entries {
				if !e.IsDir() && isGoSource(e.Name()) {
					addFile(filepath.Join(dirAbs, e.Name()))
				}
			}
			return nil
		}
		skip := map[string]bool{}
		for _, name := range cfg.SkipDirNames {
			skip[name] = true
		}
		err := filepath.WalkDir(dirAbs, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if p != dirAbs && shouldSkipDir(d.Name(), skip) {
					return filepath.SkipDir
				}
				return nil
			}
			if isGoSource(d.Name()) {
				addFile(p)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("lockgraph: scan dir %s: %w", dirRel, err)
		}
		return nil
	}
	for _, d := range cfg.NonRecursiveDirs {
		if err := addDir(d, false); err != nil {
			return nil, err
		}
	}
	for _, d := range cfg.RecursiveDirs {
		if err := addDir(d, true); err != nil {
			return nil, err
		}
	}
	sort.Strings(files)
	return files, nil
}

// shouldSkipDir 判断目录是否应跳过（隐藏目录或配置名称）。
func shouldSkipDir(name string, skip map[string]bool) bool {
	return strings.HasPrefix(name, ".") || skip[name]
}

// isGoSource 判断文件是否为非测试 Go 源文件。
func isGoSource(name string) bool {
	return strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
}

// parseImports 解析文件 import 别名到包路径的映射。
func parseImports(f *ast.File) map[string]string {
	m := map[string]string{}
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		name := path.Base(p)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "_" || name == "." {
			continue
		}
		m[name] = p
	}
	return m
}

// newPkg 创建包信息并解析包内源文件 AST 与类型声明。
func newPkg(dirRel string, fset *token.FileSet) *pkgInfo {
	prefix := ""
	if dirRel != "." && dirRel != "" {
		prefix = strings.ReplaceAll(dirRel, "/", ".")
	}
	return &pkgInfo{
		dirRel:          dirRel,
		prefix:          prefix,
		lockFields:      map[string]map[string]string{},
		structFields:    map[string]map[string]string{},
		fieldRangeTypes: map[string]map[string]rangeInfo{},
		packageVars:     map[string]string{},
		packageVarTypes: map[string]string{},
		typeAliases:     map[string]string{},
		helperMethods:   map[string]string{},
		helperByMethod:  map[string]string{},
		helperFuncs:     map[string]string{},
		methodReturns:   map[string]string{},
		funcReturns:     map[string]string{},
		funcAcquires:    map[string]map[string]bool{},
		methodAcquires:  map[string]map[string]bool{},
		funcNames:       map[string]bool{},
		methodNames:     map[string]bool{},
		typeNames:       map[string]bool{},
		fset:            fset,
	}
}

// joinID 使用分隔符拼接节点 ID 片段。
func joinID(parts ...string) string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, ".")
}

// lineAt 将 token 位置转换为源码行号。
func lineAt(fset *token.FileSet, pos token.Pos) int {
	return fset.Position(pos).Line
}

// collectDecls 收集包内类型、结构体字段锁与声明信息。
func (p *pkgInfo) collectDecls(c *collector) {
	for i := range p.files {
		fi := &p.files[i]
		for _, decl := range fi.file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			switch gd.Tok {
			case token.TYPE:
				for _, spec := range gd.Specs {
					ts := spec.(*ast.TypeSpec)
					p.typeNames[ts.Name.Name] = true
					if st, ok := ts.Type.(*ast.StructType); ok {
						p.collectStruct(ts.Name.Name, st, fi, c)
						continue
					}
					if ts.Assign.IsValid() {
						if alias := baseTypeName(ts.Type); alias != "" {
							p.typeAliases[ts.Name.Name] = alias
						}
					}
				}
			case token.VAR:
				for _, spec := range gd.Specs {
					vs := spec.(*ast.ValueSpec)
					mt, isLock := mutexType(vs.Type, fi.imports)
					for i, name := range vs.Names {
						if isLock {
							id := joinID(p.prefix, name.Name)
							c.addNode(Node{
								ID: id, Package: p.dirRel, Name: name.Name, Kind: "package",
								Type: mt, File: fi.rel, Line: lineAt(p.fset, name.Pos()),
							})
							p.packageVars[name.Name] = id
							continue
						}
						if st, ok := unwrapStructType(vs.Type); ok {
							p.collectStruct(name.Name, st, fi, c)
							p.packageVarTypes[name.Name] = name.Name
							continue
						}
						if vs.Type == nil && i < len(vs.Values) {
							if lit, ok := vs.Values[i].(*ast.CompositeLit); ok {
								if st, ok := unwrapStructType(lit.Type); ok {
									p.collectStruct(name.Name, st, fi, c)
									p.packageVarTypes[name.Name] = name.Name
									continue
								}
							}
						}
						if base := baseTypeName(vs.Type); base != "" {
							p.packageVarTypes[name.Name] = base
						}
					}
				}
			}
		}
	}
}

// unwrapStructType 去除括号并返回结构体类型。
func unwrapStructType(expr ast.Expr) (*ast.StructType, bool) {
	for {
		p, ok := expr.(*ast.ParenExpr)
		if !ok {
			break
		}
		expr = p.X
	}
	st, ok := expr.(*ast.StructType)
	return st, ok
}

// collectStruct 收集结构体字段中的锁节点与类型信息。
func (p *pkgInfo) collectStruct(owner string, st *ast.StructType, fi *fileInfo, c *collector) {
	fields := map[string]string{}
	for _, field := range st.Fields.List {
		base := baseTypeName(field.Type)
		rkey, rval := rangeFieldType(field.Type)
		mt, isLock := mutexType(field.Type, fi.imports)
		for _, name := range field.Names {
			if base != "" {
				fields[name.Name] = base
			}
			if rkey != "" || rval != "" {
				if p.fieldRangeTypes[owner] == nil {
					p.fieldRangeTypes[owner] = map[string]rangeInfo{}
				}
				p.fieldRangeTypes[owner][name.Name] = rangeInfo{key: rkey, value: rval}
			}
			if !isLock {
				continue
			}
			id := joinID(p.prefix, owner, name.Name)
			c.addNode(Node{
				ID: id, Package: p.dirRel, Owner: owner, Name: name.Name,
				Kind: "field", Type: mt, File: fi.rel, Line: lineAt(p.fset, name.Pos()),
			})
			if p.lockFields[name.Name] == nil {
				p.lockFields[name.Name] = map[string]string{}
			}
			p.lockFields[name.Name][owner] = id
		}
	}
	if len(fields) > 0 {
		p.structFields[owner] = fields
	}
}

// canonicalType 解析类型别名/本地类型并返回规范类型名。
func (p *pkgInfo) canonicalType(name string) string {
	seen := map[string]bool{}
	for name != "" && !seen[name] {
		next, ok := p.typeAliases[name]
		if !ok {
			break
		}
		seen[name] = true
		name = next
	}
	return name
}

// collectFunctionInfo 收集函数/方法签名与返回值信息。
func (p *pkgInfo) collectFunctionInfo() {
	methodIDs := map[string]map[string]bool{}
	for i := range p.files {
		fi := &p.files[i]
		for _, decl := range fi.file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			recv := receiverType(fd)
			name := fd.Name.Name
			if recv != "" {
				p.methodNames[recv+"."+name] = true
				if _, ok := p.methodAcquires[recv+"."+name]; !ok {
					p.methodAcquires[recv+"."+name] = map[string]bool{}
				}
			} else {
				p.funcNames[name] = true
				if _, ok := p.funcAcquires[name]; !ok {
					p.funcAcquires[name] = map[string]bool{}
				}
			}
			if ret := firstResultType(fd); ret != "" {
				if recv != "" {
					p.methodReturns[recv+"."+name] = ret
				} else {
					p.funcReturns[name] = ret
				}
			}
			if !returnsMutex(fd, fi.imports) {
				continue
			}
			ids := helperReturnLocks(fd, p, recv)
			chosen := chooseHelperNode(ids, recv, p)
			if chosen == "" {
				continue
			}
			if recv != "" {
				p.helperMethods[recv+"."+name] = chosen
				if methodIDs[name] == nil {
					methodIDs[name] = map[string]bool{}
				}
				methodIDs[name][chosen] = true
			} else {
				p.helperFuncs[name] = chosen
			}
		}
	}
	for name, ids := range methodIDs {
		if len(ids) == 1 {
			for id := range ids {
				p.helperByMethod[name] = id
			}
		}
	}
}

// receiverType 返回方法接收者类型名。
func receiverType(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return ""
	}
	return baseTypeName(fd.Recv.List[0].Type)
}

// firstResultType 返回函数第一个返回值的类型名。
func firstResultType(fd *ast.FuncDecl) string {
	if fd.Type.Results == nil || len(fd.Type.Results.List) == 0 {
		return ""
	}
	return baseTypeName(fd.Type.Results.List[0].Type)
}

// funcLabel 返回函数或方法的可读标签（接收者.名称）。
func funcLabel(fd *ast.FuncDecl) string {
	if recv := receiverType(fd); recv != "" {
		return recv + "." + fd.Name.Name
	}
	return fd.Name.Name
}

// returnsMutex 判断函数返回值是否包含锁类型或锁指针。
func returnsMutex(fd *ast.FuncDecl, imports map[string]string) bool {
	if fd.Type.Results == nil {
		return false
	}
	for _, field := range fd.Type.Results.List {
		if _, ok := mutexType(field.Type, imports); ok {
			return true
		}
	}
	return false
}

// helperReturnLocks 推断 helper 返回的锁节点 ID 列表。
func helperReturnLocks(fd *ast.FuncDecl, p *pkgInfo, recv string) []string {
	if fd.Body == nil {
		return nil
	}
	var ids []string
	ast.Inspect(fd.Body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		ret, ok := n.(*ast.ReturnStmt)
		if !ok {
			return true
		}
		for _, res := range ret.Results {
			if id := resolveHelperReturnExpr(res, p, recv); id != "" {
				ids = append(ids, id)
			}
		}
		return false
	})
	return ids
}

// resolveHelperReturnExpr 将 return 表达式解析为锁节点 ID。
func resolveHelperReturnExpr(expr ast.Expr, p *pkgInfo, recv string) string {
	expr = unwrapParen(expr)
	if u, ok := expr.(*ast.UnaryExpr); ok && u.Op == token.AND {
		return resolveHelperReturnExpr(u.X, p, recv)
	}
	switch e := expr.(type) {
	case *ast.SelectorExpr:
		if recv != "" {
			if id := p.lockFields[e.Sel.Name][recv]; id != "" {
				return id
			}
		}
		if cands := p.lockFields[e.Sel.Name]; len(cands) == 1 {
			for _, id := range cands {
				return id
			}
		}
	case *ast.Ident:
		return p.packageVars[e.Name]
	}
	return ""
}

// chooseHelperNode 从候选节点中按接收者优先选择 helper 返回锁节点。
func chooseHelperNode(ids []string, recv string, p *pkgInfo) string {
	if recv != "" {
		for _, id := range ids {
			for _, byOwner := range p.lockFields {
				if byOwner[recv] == id {
					return id
				}
			}
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	return sorted[0]
}

// analyzeFunctions 对包内全部函数声明执行锁图分析。
func (p *pkgInfo) analyzeFunctions(c *collector) {
	var decls []struct {
		fi *fileInfo
		fd *ast.FuncDecl
	}
	for i := range p.files {
		fi := &p.files[i]
		for _, decl := range fi.file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			decls = append(decls, struct {
				fi *fileInfo
				fd *ast.FuncDecl
			}{fi, fd})
		}
	}
	// Summary pass: collect lock acquisitions per function (including
	// same-package transitive helper calls) so callers can propagate effects.
	// Fixed-point iteration handles helpers declared after their callers and
	// multi-layer helper chains.
	for pass := 0; pass <= len(decls); pass++ {
		changed := false
		for _, d := range decls {
			acquired := map[string]bool{}
			tmp := &collector{fset: c.fset, nodes: map[string]Node{}, edges: map[string]Edge{}, unresolved: map[string]Unresolved{}}
			a := &funcAnalyzer{p: p, c: tmp, file: d.fi, label: funcLabel(d.fd), summaryOnly: true, acquired: acquired}
			st := newState()
			if d.fd.Recv != nil {
				a.bindFieldList(d.fd.Recv, st, false)
			}
			if d.fd.Type.Params != nil {
				a.bindFieldList(d.fd.Type.Params, st, true)
			}
			if d.fd.Type.Results != nil {
				a.bindFieldList(d.fd.Type.Results, st, false)
			}
			a.analyzeStmts(d.fd.Body.List, st)
			key := funcLabel(d.fd)
			target := p.funcAcquires
			if receiverType(d.fd) != "" {
				target = p.methodAcquires
			}
			prev := target[key]
			if prev == nil {
				prev = map[string]bool{}
				target[key] = prev
			}
			for node := range acquired {
				if !prev[node] {
					prev[node] = true
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}
	for _, d := range decls {
		a := &funcAnalyzer{p: p, c: c, file: d.fi, label: funcLabel(d.fd)}
		st := newState()
		if d.fd.Recv != nil {
			a.bindFieldList(d.fd.Recv, st, false)
		}
		if d.fd.Type.Params != nil {
			a.bindFieldList(d.fd.Type.Params, st, true)
		}
		if d.fd.Type.Results != nil {
			a.bindFieldList(d.fd.Type.Results, st, false)
		}
		a.analyzeStmts(d.fd.Body.List, st)
	}
}

// unwrapParen 去除多层括号表达式。
func unwrapParen(expr ast.Expr) ast.Expr {
	for {
		p, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = p.X
	}
}

// mutexType 判断 AST 类型表达式是否表示受支持的锁类型。
func mutexType(expr ast.Expr, imports map[string]string) (string, bool) {
	if expr == nil {
		return "", false
	}
	ptr := false
	expr = unwrapParen(expr)
	for {
		star, ok := expr.(*ast.StarExpr)
		if !ok {
			break
		}
		ptr = true
		expr = unwrapParen(star.X)
	}
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || imports[id.Name] != "sync" {
		return "", false
	}
	switch sel.Sel.Name {
	case "Mutex", "RWMutex":
	default:
		return "", false
	}
	name := "sync." + sel.Sel.Name
	if ptr {
		name = "*" + name
	}
	return name, true
}

// baseTypeName 返回表达式的基础类型名（去除指针/选择器）。
func baseTypeName(expr ast.Expr) string {
	if expr == nil {
		return ""
	}
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return e.Sel.Name
	case *ast.StarExpr:
		return baseTypeName(e.X)
	case *ast.ParenExpr:
		return baseTypeName(e.X)
	case *ast.IndexExpr:
		return baseTypeName(e.X)
	case *ast.IndexListExpr:
		return baseTypeName(e.X)
	case *ast.ArrayType:
		return baseTypeName(e.Elt)
	case *ast.MapType:
		return baseTypeName(e.Value)
	case *ast.Ellipsis:
		return baseTypeName(e.Elt)
	case *ast.ChanType:
		return baseTypeName(e.Value)
	default:
		return ""
	}
}

// rangeFieldType 返回 range 表达式 key/value 的类型名。
func rangeFieldType(expr ast.Expr) (string, string) {
	expr = unwrapParen(expr)
	switch e := expr.(type) {
	case *ast.MapType:
		return baseTypeName(e.Key), baseTypeName(e.Value)
	case *ast.ArrayType:
		return "", baseTypeName(e.Elt)
	case *ast.Ellipsis:
		return "", baseTypeName(e.Elt)
	}
	return "", ""
}

// newState 创建空的锁持有状态。
func newState() *state {
	return &state{
		held:     map[string]struct{}{},
		must:     map[string]struct{}{},
		aliases:  map[string]string{},
		closures: map[string]*ast.FuncLit{},
		bools:    map[string]bool{},
		types:    map[string]string{},
	}
}

// clone 深拷贝锁持有状态集合。
func (s *state) clone() *state {
	out := newState()
	for k := range s.held {
		out.held[k] = struct{}{}
	}
	for k := range s.must {
		out.must[k] = struct{}{}
	}
	for k, v := range s.aliases {
		out.aliases[k] = v
	}
	for k, v := range s.closures {
		out.closures[k] = v
	}
	for k, v := range s.bools {
		out.bools[k] = v
	}
	for k, v := range s.types {
		out.types[k] = v
	}
	return out
}

// withoutHeld 返回清空持锁集合的状态副本，用于分析回调实参（不假定调用方
// 持锁期间同步执行该回调）。
func (s *state) withoutHeld() *state {
	out := s.clone()
	out.held = map[string]struct{}{}
	out.must = map[string]struct{}{}
	return out
}

// mergeStates 合并两个分支状态的 may-held 与 must-held 集合。
func mergeStates(a, b *state) *state {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	out := newState()
	for k := range a.held {
		out.held[k] = struct{}{}
	}
	for k := range b.held {
		out.held[k] = struct{}{}
	}
	for k := range a.must {
		if _, ok := b.must[k]; ok {
			out.must[k] = struct{}{}
		}
	}
	for k, v := range a.aliases {
		if bv, ok := b.aliases[k]; !ok || bv == v {
			out.aliases[k] = v
		}
	}
	for k, v := range b.aliases {
		if _, ok := out.aliases[k]; !ok {
			if _, inA := a.aliases[k]; !inA {
				out.aliases[k] = v
			}
		}
	}
	for k, v := range a.closures {
		if bv, ok := b.closures[k]; !ok || bv == v {
			out.closures[k] = v
		}
	}
	for k, v := range b.closures {
		if _, ok := out.closures[k]; !ok {
			if _, inA := a.closures[k]; !inA {
				out.closures[k] = v
			}
		}
	}
	for k, v := range a.bools {
		if bv, ok := b.bools[k]; !ok || bv == v {
			out.bools[k] = v
		}
	}
	for k, v := range b.bools {
		if _, ok := out.bools[k]; !ok {
			if _, inA := a.bools[k]; !inA {
				out.bools[k] = v
			}
		}
	}
	for k, v := range a.types {
		if bv, ok := b.types[k]; !ok || bv == v {
			out.types[k] = v
		}
	}
	for k, v := range b.types {
		if _, ok := out.types[k]; !ok {
			if _, inA := a.types[k]; !inA {
				out.types[k] = v
			}
		}
	}
	return out
}

// mergeAll 合并多个分支状态。
func mergeAll(states []*state) *state {
	var out *state
	for _, s := range states {
		out = mergeStates(out, s)
	}
	return out
}

// exprType 在本地类型环境中推断表达式的类型名。
func (p *pkgInfo) exprType(expr ast.Expr, types map[string]string) string {
	switch e := expr.(type) {
	case *ast.Ident:
		if typ := types[e.Name]; typ != "" {
			return p.canonicalType(typ)
		}
		return p.canonicalType(p.packageVarTypes[e.Name])
	case *ast.ParenExpr:
		return p.exprType(e.X, types)
	case *ast.StarExpr:
		return p.exprType(e.X, types)
	case *ast.UnaryExpr:
		return p.exprType(e.X, types)
	case *ast.SelectorExpr:
		base := p.exprType(e.X, types)
		if base != "" {
			if fields := p.structFields[p.canonicalType(base)]; fields != nil {
				return p.canonicalType(fields[e.Sel.Name])
			}
		}
	case *ast.IndexExpr:
		return p.exprType(e.X, types)
	case *ast.IndexListExpr:
		return p.exprType(e.X, types)
	case *ast.CompositeLit:
		return p.canonicalType(baseTypeName(e.Type))
	case *ast.TypeAssertExpr:
		if e.Type != nil {
			return p.canonicalType(baseTypeName(e.Type))
		}
	case *ast.CallExpr:
		if id, ok := e.Fun.(*ast.Ident); ok {
			if id.Name == "new" && len(e.Args) == 1 {
				return p.canonicalType(baseTypeName(e.Args[0]))
			}
			return p.canonicalType(p.funcReturns[id.Name])
		}
		if sel, ok := e.Fun.(*ast.SelectorExpr); ok {
			if base := p.exprType(sel.X, types); base != "" {
				return p.canonicalType(p.methodReturns[p.canonicalType(base)+"."+sel.Sel.Name])
			}
		}
	}
	return ""
}

// rangeTypes 推断 range 表达式 key/value 的类型名。
func (p *pkgInfo) rangeTypes(expr ast.Expr, types map[string]string) (string, string) {
	expr = unwrapParen(expr)
	if sel, ok := expr.(*ast.SelectorExpr); ok {
		base := p.canonicalType(p.exprType(sel.X, types))
		if info, ok := p.fieldRangeTypes[base][sel.Sel.Name]; ok {
			return p.canonicalType(info.key), p.canonicalType(info.value)
		}
	}
	return "", p.exprType(expr, types)
}

// resolveLockRef 将锁表达式解析为锁节点 ID 与解析失败原因。
func (p *pkgInfo) resolveLockRef(expr ast.Expr, st *state) (string, string) {
	expr = unwrapParen(expr)
	switch e := expr.(type) {
	case *ast.Ident:
		if id := st.aliases[e.Name]; id != "" {
			return id, ""
		}
		if id := p.packageVars[e.Name]; id != "" {
			return id, ""
		}
		return "", "unknown lock identifier " + e.Name
	case *ast.UnaryExpr:
		if e.Op == token.AND {
			return p.resolveLockRef(e.X, st)
		}
		return "", "unsupported lock expression"
	case *ast.StarExpr:
		return p.resolveLockRef(e.X, st)
	case *ast.SelectorExpr:
		sel := e.Sel.Name
		candidates := p.lockFields[sel]
		if len(candidates) == 0 {
			return "", "unknown lock field " + sel
		}
		owner := p.exprType(e.X, st.types)
		if owner != "" {
			if id := candidates[owner]; id != "" {
				return id, ""
			}
			return "", "field " + sel + " is not a lock on type " + owner
		}
		if len(candidates) == 1 {
			for _, id := range candidates {
				return id, ""
			}
		}
		return "", "ambiguous lock field " + sel
	case *ast.CallExpr:
		return p.resolveHelperCall(e, st)
	default:
		return "", "unsupported lock expression"
	}
}

// resolveHelperCall 解析返回锁的 helper 调用目标。
func (p *pkgInfo) resolveHelperCall(call *ast.CallExpr, st *state) (string, string) {
	switch fun := unwrapParen(call.Fun).(type) {
	case *ast.SelectorExpr:
		method := fun.Sel.Name
		owner := p.exprType(fun.X, st.types)
		if owner != "" {
			if id := p.helperMethods[owner+"."+method]; id != "" {
				return id, ""
			}
			return "", "unknown lock helper method " + owner + "." + method
		}
		if id := p.helperByMethod[method]; id != "" {
			return id, ""
		}
		return "", "unknown lock helper method " + method
	case *ast.Ident:
		if id := p.helperFuncs[fun.Name]; id != "" {
			return id, ""
		}
		return "", "unknown lock helper function " + fun.Name
	default:
		return "", "unsupported lock helper call"
	}
}

// funcAnalyzer 是单函数锁图分析器的运行状态。
type funcAnalyzer struct {
	p           *pkgInfo
	c           *collector
	file        *fileInfo
	label       string
	summaryOnly bool
	acquired    map[string]bool
}

// bindFieldList 将函数参数/接收者绑定到状态并注册锁节点。
func (a *funcAnalyzer) bindFieldList(fl *ast.FieldList, st *state, allowMutex bool) {
	for _, field := range fl.List {
		mt, isLock := mutexType(field.Type, a.file.imports)
		base := baseTypeName(field.Type)
		for _, name := range field.Names {
			if name.Name == "_" {
				continue
			}
			if isLock && allowMutex {
				id := a.localNode(name, mt)
				st.aliases[name.Name] = id
				st.types[name.Name] = mt
			} else if base != "" {
				st.types[name.Name] = a.p.canonicalType(base)
			}
		}
	}
}

// localNode 为局部锁变量创建/复用节点 ID。
func (a *funcAnalyzer) localNode(name *ast.Ident, mt string) string {
	id := joinID(a.p.prefix, a.label, "local", name.Name)
	a.c.addNode(Node{
		ID: id, Package: a.p.dirRel, Owner: a.label, Name: name.Name,
		Kind: "local", Type: mt, File: a.file.rel, Line: lineAt(a.p.fset, name.Pos()),
	})
	return id
}

// addUnresolved 幂等记录未解析锁操作。
func (a *funcAnalyzer) addUnresolved(pos token.Pos, action string, expr ast.Expr, reason string) {
	if a.summaryOnly {
		return
	}
	a.c.addUnresolved(Unresolved{
		File: a.file.rel, Line: lineAt(a.p.fset, pos), Function: a.label,
		Expr: exprString(a.p.fset, expr), Action: action, Reason: reason,
	})
}

// acquire 为当前已持有锁集与新获取锁添加嵌套边。
func (a *funcAnalyzer) acquire(st *state, node string, pos token.Pos) {
	for held := range st.held {
		a.c.addEdge(held, node, a.file.rel, a.label, lineAt(a.p.fset, pos))
	}
	if a.acquired != nil {
		a.acquired[node] = true
	}
	st.held[node] = struct{}{}
	st.must[node] = struct{}{}
}

// analyzeStmts 顺序分析语句列表并传递锁状态。
func (a *funcAnalyzer) analyzeStmts(list []ast.Stmt, st *state) *state {
	for _, stmt := range list {
		st = a.analyzeStmt(stmt, st)
		if st == nil {
			return nil
		}
	}
	return st
}

// analyzeStmt 按语句类型分派锁状态分析。
func (a *funcAnalyzer) analyzeStmt(stmt ast.Stmt, st *state) *state {
	switch s := stmt.(type) {
	case *ast.BlockStmt:
		return a.analyzeStmts(s.List, st)
	case *ast.ExprStmt:
		return a.analyzeExpr(s.X, st)
	case *ast.AssignStmt:
		return a.analyzeAssign(s, st)
	case *ast.DeclStmt:
		return a.analyzeDecl(s, st)
	case *ast.IfStmt:
		return a.analyzeIf(s, st)
	case *ast.ForStmt:
		return a.analyzeFor(s, st)
	case *ast.RangeStmt:
		return a.analyzeRange(s, st)
	case *ast.SwitchStmt:
		return a.analyzeSwitch(s, st)
	case *ast.TypeSwitchStmt:
		return a.analyzeTypeSwitch(s, st)
	case *ast.SelectStmt:
		return a.analyzeSelect(s, st)
	case *ast.DeferStmt:
		return a.analyzeDefer(s, st)
	case *ast.GoStmt:
		return a.analyzeGo(s, st)
	case *ast.ReturnStmt:
		for _, res := range s.Results {
			st = a.analyzeExpr(res, st)
		}
		return nil
	case *ast.BranchStmt:
		switch s.Tok {
		case token.BREAK, token.CONTINUE, token.GOTO:
			return nil
		}
		return st
	case *ast.LabeledStmt:
		return a.analyzeStmt(s.Stmt, st)
	case *ast.IncDecStmt:
		return a.analyzeExpr(s.X, st)
	case *ast.SendStmt:
		st = a.analyzeExpr(s.Chan, st)
		return a.analyzeExpr(s.Value, st)
	case *ast.EmptyStmt:
		return st
	default:
		return st
	}
}

// analyzeExpr 分析表达式中的函数调用与锁操作副作用。
func (a *funcAnalyzer) analyzeExpr(expr ast.Expr, st *state) *state {
	if expr == nil || st == nil {
		return st
	}
	switch e := expr.(type) {
	case *ast.FuncLit:
		a.analyzeFuncLit(e, st)
	case *ast.ParenExpr:
		return a.analyzeExpr(e.X, st)
	case *ast.UnaryExpr:
		return a.analyzeExpr(e.X, st)
	case *ast.BinaryExpr:
		st = a.analyzeExpr(e.X, st)
		return a.analyzeExpr(e.Y, st)
	case *ast.StarExpr:
		return a.analyzeExpr(e.X, st)
	case *ast.SelectorExpr:
		return a.analyzeExpr(e.X, st)
	case *ast.IndexExpr:
		st = a.analyzeExpr(e.X, st)
		return a.analyzeExpr(e.Index, st)
	case *ast.IndexListExpr:
		st = a.analyzeExpr(e.X, st)
		for _, idx := range e.Indices {
			st = a.analyzeExpr(idx, st)
		}
	case *ast.SliceExpr:
		st = a.analyzeExpr(e.X, st)
		if e.Low != nil {
			st = a.analyzeExpr(e.Low, st)
		}
		if e.High != nil {
			st = a.analyzeExpr(e.High, st)
		}
		if e.Max != nil {
			st = a.analyzeExpr(e.Max, st)
		}
	case *ast.TypeAssertExpr:
		st = a.analyzeExpr(e.X, st)
	case *ast.CallExpr:
		return a.analyzeCall(e, st)
	case *ast.CompositeLit:
		for _, elt := range e.Elts {
			st = a.analyzeExpr(elt, st)
		}
	case *ast.KeyValueExpr:
		st = a.analyzeExpr(e.Key, st)
		return a.analyzeExpr(e.Value, st)
	}
	return st
}

// analyzeCall 分析函数调用并更新锁状态。
func (a *funcAnalyzer) analyzeCall(call *ast.CallExpr, st *state) *state {
	if sel, ok := unwrapParen(call.Fun).(*ast.SelectorExpr); ok {
		if action, isLock := lockMethodAction(sel.Sel.Name); isLock {
			return a.applyLockCall(call, sel, action, st)
		}
	}
	st = a.analyzeExpr(call.Fun, st)
	for _, arg := range call.Args {
		if st != nil {
			if _, isFuncLit := unwrapParen(arg).(*ast.FuncLit); isFuncLit {
				st = a.analyzeExpr(arg, st.withoutHeld())
				continue
			}
		}
		st = a.analyzeExpr(arg, st)
	}
	if st != nil {
		if id, ok := unwrapCallTarget(call.Fun).(*ast.Ident); ok {
			if lit := st.closures[id.Name]; lit != nil {
				delete(st.closures, id.Name)
				st = a.analyzeClosureCall(lit, st)
				if st != nil {
					st.closures[id.Name] = lit
				}
				return st
			}
		}
	}
	a.propagateCall(call, st)
	return st
}

// analyzeClosureCall 在当前状态上内联分析局部闭包变量的调用体（含解锁等状态迁移）。
func (a *funcAnalyzer) analyzeClosureCall(lit *ast.FuncLit, st *state) *state {
	child := &funcAnalyzer{
		p: a.p, c: a.c, file: a.file, label: a.label + ".funcLit",
		summaryOnly: a.summaryOnly, acquired: a.acquired,
	}
	if lit.Type.Params != nil {
		child.bindFieldList(lit.Type.Params, st, true)
	}
	if lit.Type.Results != nil {
		child.bindFieldList(lit.Type.Results, st, false)
	}
	return child.analyzeStmts(lit.Body.List, st)
}

var callBuiltins = map[string]bool{
	"append": true, "cap": true, "clear": true, "close": true, "complex": true,
	"copy": true, "delete": true, "imag": true, "len": true, "make": true,
	"max": true, "min": true, "new": true, "panic": true, "print": true,
	"println": true, "real": true, "recover": true,
}

var builtinTypes = map[string]bool{
	"any": true, "bool": true, "byte": true, "complex64": true, "complex128": true,
	"error": true, "float32": true, "float64": true, "int": true, "int8": true,
	"int16": true, "int32": true, "int64": true, "rune": true, "string": true,
	"uint": true, "uint8": true, "uint16": true, "uint32": true, "uint64": true,
	"uintptr": true,
}

// unwrapCallTarget 剥离括号并解析调用目标表达式。
func unwrapCallTarget(expr ast.Expr) ast.Expr {
	expr = unwrapParen(expr)
	switch e := expr.(type) {
	case *ast.IndexExpr:
		return unwrapCallTarget(e.X)
	case *ast.IndexListExpr:
		return unwrapCallTarget(e.X)
	}
	return expr
}

// knownNoLockMethods 是已知 owner/常见类型方法锁摘要表：这些方法内部只使用
// 自身私有锁（或纯原子/无锁实现），不会获取调用方可见的其他锁，也不调用
// 外部回调，因此可在持锁调用时安全视为已解析摘要（无可传播边）。
var knownNoLockMethods = map[string]map[string]bool{
	"Map": {
		"Get": true, "Set": true, "Del": true, "Len": true, "Range": true,
		"Insert": true, "GetOrInsert": true, "SnapshotInto": true, "RangeInto": true,
		"Snapshot": true, "Clear": true, "CompareAndDelete": true, "ShardCount": true,
		"String": true,
	},
	"MapBuffer": {
		"Snapshot": true, "Range": true, "Clear": true, "Len": true, "Cap": true,
	},
	"WaitGroup": {
		"Add": true, "Done": true, "Wait": true,
	},
	"error": {
		"Error": true,
	},
	"Time": {
		"Add": true, "Sub": true, "Before": true, "After": true, "Equal": true,
		"IsZero": true, "Unix": true, "UnixNano": true, "UTC": true,
	},
}

func init() {
	for _, owner := range []string{"Int32", "Int64", "Uint32", "Uint64", "Uintptr", "Bool", "Pointer", "Value"} {
		knownNoLockMethods[owner] = map[string]bool{
			"Load": true, "Store": true, "Add": true, "Sub": true, "Swap": true,
			"CompareAndSwap": true, "CompareAndDelete": true, "And": true, "Or": true,
		}
	}
}

// knownMethodSummary 查询已知 owner 方法的锁摘要；命中时返回该摘要无外部锁获取。
func knownMethodSummary(owner, method string) (map[string]bool, bool) {
	methods, ok := knownNoLockMethods[owner]
	if !ok || !methods[method] {
		return nil, false
	}
	return nil, true
}

// propagateCall 将 helper 调用对锁状态的获取/释放传播到当前状态。
func (a *funcAnalyzer) propagateCall(call *ast.CallExpr, st *state) {
	if st == nil {
		return
	}
	target := unwrapCallTarget(call.Fun)
	var acquired map[string]bool
	resolved := false
	unknownReason := ""
	switch t := target.(type) {
	case *ast.Ident:
		if name := t.Name; callBuiltins[name] || builtinTypes[name] || a.p.typeNames[name] {
			resolved = true
		} else if acq, ok := a.p.funcAcquires[name]; ok {
			acquired, resolved = acq, true
		} else if _, imported := a.file.imports[name]; !imported {
			unknownReason = "unknown callee " + name
		}
	case *ast.SelectorExpr:
		method := t.Sel.Name
		owner := a.p.canonicalType(a.p.exprType(t.X, st.types))
		if owner != "" {
			if acq, ok := a.p.methodAcquires[owner+"."+method]; ok {
				acquired, resolved = acq, true
			} else if _, ok := knownMethodSummary(owner, method); ok {
				resolved = true
			} else if a.p.typeNames[owner] || a.p.structFields[owner] != nil {
				unknownReason = "unknown lock summary for " + owner + "." + method
			} else if id, ok := t.X.(*ast.Ident); ok && a.file.imports[id.Name] != "" {
				return
			} else if len(st.held) > 0 {
				unknownReason = "unknown receiver type for method " + method
			}
		} else if id, ok := t.X.(*ast.Ident); ok && a.file.imports[id.Name] != "" {
			return
		} else if len(st.held) > 0 {
			unknownReason = "unknown receiver type for method " + method
		}
	case *ast.FuncLit:
		resolved = true // analyzed as a closure with inherited held locks
	}
	if !resolved {
		if a.summaryOnly {
			return
		}
		if len(st.held) > 0 && unknownReason != "" {
			a.addUnresolved(call.Pos(), "call", call, unknownReason+" while holding locks")
		}
		return
	}
	if a.summaryOnly {
		if a.acquired != nil {
			for node := range acquired {
				a.acquired[node] = true
			}
		}
		return
	}
	if len(st.held) == 0 {
		return
	}
	for node := range acquired {
		if _, alreadyHeld := st.held[node]; alreadyHeld {
			continue
		}
		for held := range st.held {
			a.c.addEdge(held, node, a.file.rel, a.label, lineAt(a.p.fset, call.Pos()))
		}
	}
}

// lockMethodAction 将锁方法名映射为 acquire/release/unlock 动作。
func lockMethodAction(name string) (string, bool) {
	switch name {
	case "Lock", "RLock", "TryLock", "TryRLock":
		return "lock", true
	case "Unlock", "RUnlock":
		return "unlock", true
	}
	return "", false
}

// applyLockCall 将锁方法调用应用到状态并记录节点/边。
func (a *funcAnalyzer) applyLockCall(call *ast.CallExpr, sel *ast.SelectorExpr, action string, st *state) *state {
	node, reason := a.p.resolveLockRef(sel.X, st)
	if node == "" {
		a.addUnresolved(call.Pos(), action, call, reason)
		return st
	}
	if action == "lock" {
		a.acquire(st, node, call.Pos())
	} else {
		delete(st.held, node)
		delete(st.must, node)
	}
	return st
}

// analyzeAssign 分析赋值右侧表达式并更新变量类型与锁状态。
func (a *funcAnalyzer) analyzeAssign(s *ast.AssignStmt, st *state) *state {
	for _, rhs := range s.Rhs {
		st = a.analyzeExpr(rhs, st)
	}
	if st == nil {
		return nil
	}
	if len(s.Lhs) != len(s.Rhs) {
		if len(s.Rhs) == 1 {
			if id, ok := s.Lhs[0].(*ast.Ident); ok && id.Name != "_" {
				if typ := a.p.exprType(s.Rhs[0], st.types); typ != "" {
					st.types[id.Name] = typ
				}
			}
		}
		return st
	}
	for i, lhs := range s.Lhs {
		id, ok := lhs.(*ast.Ident)
		if !ok || id.Name == "_" {
			continue
		}
		rhs := s.Rhs[i]
		if node, _ := a.p.resolveLockRef(rhs, st); node != "" {
			st.aliases[id.Name] = node
		} else {
			delete(st.aliases, id.Name)
		}
		if lit, ok := unwrapParen(rhs).(*ast.FuncLit); ok {
			st.closures[id.Name] = lit
		} else {
			delete(st.closures, id.Name)
		}
		if b, ok := boolLiteral(rhs); ok {
			st.bools[id.Name] = b
		} else {
			delete(st.bools, id.Name)
		}
		if typ := a.p.exprType(rhs, st.types); typ != "" {
			if s.Tok == token.DEFINE || st.types[id.Name] == "" {
				st.types[id.Name] = typ
			}
		}
	}
	return st
}

// analyzeDecl 分析 var 声明并注册局部锁变量。
func (a *funcAnalyzer) analyzeDecl(s *ast.DeclStmt, st *state) *state {
	gd, ok := s.Decl.(*ast.GenDecl)
	if !ok || gd.Tok != token.VAR {
		return st
	}
	for _, spec := range gd.Specs {
		vs := spec.(*ast.ValueSpec)
		mt, isLock := mutexType(vs.Type, a.file.imports)
		base := baseTypeName(vs.Type)
		for i, name := range vs.Names {
			if name.Name == "_" {
				continue
			}
			if isLock && !strings.HasPrefix(mt, "*") {
				id := a.localNode(name, mt)
				st.aliases[name.Name] = id
				st.types[name.Name] = mt
			} else if isLock {
				st.types[name.Name] = strings.TrimPrefix(mt, "*")
			} else if base != "" {
				st.types[name.Name] = a.p.canonicalType(base)
			}
			if i < len(vs.Values) {
				rhs := vs.Values[i]
				st = a.analyzeExpr(rhs, st)
				if st == nil {
					return nil
				}
				if node, _ := a.p.resolveLockRef(rhs, st); node != "" {
					st.aliases[name.Name] = node
				}
				if lit, ok := unwrapParen(rhs).(*ast.FuncLit); ok {
					st.closures[name.Name] = lit
				} else {
					delete(st.closures, name.Name)
				}
				if b, ok := boolLiteral(rhs); ok {
					st.bools[name.Name] = b
				} else {
					delete(st.bools, name.Name)
				}
				if vs.Type == nil {
					if typ := a.p.exprType(rhs, st.types); typ != "" {
						st.types[name.Name] = typ
					}
				}
			}
		}
	}
	return st
}

// boolLiteral 识别 true/false 标识符常量。
func boolLiteral(expr ast.Expr) (bool, bool) {
	id, ok := unwrapParen(expr).(*ast.Ident)
	if !ok {
		return false, false
	}
	switch id.Name {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

// boolCondition 识别已知取值的 `x` / `!x` 布尔条件；negated 表示逻辑取反。
func (st *state) boolCondition(cond ast.Expr) (value, known, negated bool) {
	expr := unwrapParen(cond)
	if u, ok := expr.(*ast.UnaryExpr); ok && u.Op == token.NOT {
		negated = true
		expr = unwrapParen(u.X)
	}
	id, ok := expr.(*ast.Ident)
	if !ok {
		return false, false, negated
	}
	value, known = st.bools[id.Name]
	return value, known, negated
}

// analyzeIf 分析 if 语句各分支并合并锁状态。
func (a *funcAnalyzer) analyzeIf(s *ast.IfStmt, st *state) *state {
	if s.Init != nil {
		st = a.analyzeStmt(s.Init, st)
	}
	if st == nil {
		return nil
	}
	if recv, call, negated, ok := tryLockCall(s.Cond); ok {
		return a.analyzeTryLockIf(s, recv, call, negated, st)
	}
	if value, known, negated := st.boolCondition(s.Cond); known {
		if negated {
			value = !value
		}
		if value {
			return a.analyzeStmt(s.Body, st)
		}
		if s.Else != nil {
			return a.analyzeStmt(s.Else, st)
		}
		return st
	}
	st = a.analyzeExpr(s.Cond, st)
	if st == nil {
		return nil
	}
	thenState := st.clone()
	elseState := st.clone()
	if expr, equalNil, ok := nilCheckExpr(s.Cond); ok {
		if equalNil {
			pruneNilExpr(a.p, thenState, expr)
		} else {
			pruneNilExpr(a.p, elseState, expr)
		}
	}
	thenState = a.analyzeStmt(s.Body, thenState)
	if s.Else != nil {
		elseState = a.analyzeStmt(s.Else, elseState)
	}
	return mergeStates(thenState, elseState)
}

// nilCheckExpr 识别 `x == nil` / `x != nil` 形式的条件并返回非 nil 侧表达式。
func nilCheckExpr(cond ast.Expr) (ast.Expr, bool, bool) {
	bin, ok := unwrapParen(cond).(*ast.BinaryExpr)
	if !ok || (bin.Op != token.EQL && bin.Op != token.NEQ) {
		return nil, false, false
	}
	equalNil := bin.Op == token.EQL
	if isNilIdent(bin.Y) {
		return unwrapParen(bin.X), equalNil, true
	}
	if isNilIdent(bin.X) {
		return unwrapParen(bin.Y), equalNil, true
	}
	return nil, false, false
}

// isNilIdent 判断表达式是否为 nil 标识符。
func isNilIdent(expr ast.Expr) bool {
	id, ok := unwrapParen(expr).(*ast.Ident)
	return ok && id.Name == "nil"
}

// pruneNilExpr 在 x == nil 分支移除 x 的锁别名/选择器对应节点与持锁状态，
// 避免把条件性赋值的局部锁变量或条件加锁字段误当成该分支仍持锁。
func pruneNilExpr(p *pkgInfo, st *state, expr ast.Expr) {
	if id, ok := unwrapParen(expr).(*ast.Ident); ok {
		node := st.aliases[id.Name]
		delete(st.aliases, id.Name)
		if node != "" {
			delete(st.held, node)
			delete(st.must, node)
		}
		return
	}
	if node, _ := p.resolveLockRef(expr, st); node != "" {
		delete(st.held, node)
		delete(st.must, node)
		for name, alias := range st.aliases {
			if alias == node {
				delete(st.aliases, name)
			}
		}
	}
}

// tryLockCall 识别 TryLock 条件表达式及是否取反。
func tryLockCall(cond ast.Expr) (ast.Expr, *ast.CallExpr, bool, bool) {
	expr := unwrapParen(cond)
	negated := false
	if u, ok := expr.(*ast.UnaryExpr); ok && u.Op == token.NOT {
		negated = true
		expr = unwrapParen(u.X)
	}
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return nil, nil, false, false
	}
	sel, ok := unwrapParen(call.Fun).(*ast.SelectorExpr)
	if !ok || (sel.Sel.Name != "TryLock" && sel.Sel.Name != "TryRLock") {
		return nil, nil, false, false
	}
	return sel.X, call, negated, true
}

// analyzeTryLockIf 分析 TryLock 条件 if 分支的锁获取与释放。
func (a *funcAnalyzer) analyzeTryLockIf(s *ast.IfStmt, recv ast.Expr, call *ast.CallExpr, negated bool, st *state) *state {
	st = a.analyzeExpr(recv, st)
	succ := st.clone()
	fail := st.clone()
	if node, reason := a.p.resolveLockRef(recv, st); node == "" {
		a.addUnresolved(call.Pos(), "lock", call, reason)
	} else {
		a.acquire(succ, node, call.Pos())
	}
	var thenState, elseState *state
	if negated {
		thenState = a.analyzeStmt(s.Body, fail)
		if s.Else != nil {
			elseState = a.analyzeStmt(s.Else, succ)
		} else {
			elseState = succ
		}
	} else {
		thenState = a.analyzeStmt(s.Body, succ)
		if s.Else != nil {
			elseState = a.analyzeStmt(s.Else, fail)
		} else {
			elseState = fail
		}
	}
	return mergeStates(thenState, elseState)
}

// analyzeFor 分析 for 循环并合并循环体锁状态。
func (a *funcAnalyzer) analyzeFor(s *ast.ForStmt, st *state) *state {
	if s.Init != nil {
		st = a.analyzeStmt(s.Init, st)
	}
	if s.Cond != nil {
		st = a.analyzeExpr(s.Cond, st)
	}
	if st == nil {
		return nil
	}
	pre := st.clone()
	body := a.analyzeStmt(s.Body, pre.clone())
	if s.Post != nil && body != nil {
		body = a.analyzeStmt(s.Post, body)
	}
	return mergeStates(pre, body)
}

// analyzeRange 分析 range 循环并推断迭代变量类型。
func (a *funcAnalyzer) analyzeRange(s *ast.RangeStmt, st *state) *state {
	st = a.analyzeExpr(s.X, st)
	if st == nil {
		return nil
	}
	keyType, valType := a.p.rangeTypes(s.X, st.types)
	if keyType != "" {
		if id, ok := s.Key.(*ast.Ident); ok && id.Name != "_" {
			st.types[id.Name] = keyType
		}
	}
	if valType != "" {
		if id, ok := s.Value.(*ast.Ident); ok && id.Name != "_" {
			st.types[id.Name] = valType
		}
	}
	pre := st.clone()
	body := a.analyzeStmt(s.Body, pre.clone())
	return mergeStates(pre, body)
}

// analyzeSwitch 分析 switch 各分支并合并锁状态。
func (a *funcAnalyzer) analyzeSwitch(s *ast.SwitchStmt, st *state) *state {
	if s.Init != nil {
		st = a.analyzeStmt(s.Init, st)
	}
	if s.Tag != nil {
		st = a.analyzeExpr(s.Tag, st)
	}
	if st == nil {
		return nil
	}
	base := st.clone()
	var results []*state
	hasDefault := false
	for _, raw := range s.Body.List {
		clause := raw.(*ast.CaseClause)
		cs := base.clone()
		for _, expr := range clause.List {
			cs = a.analyzeExpr(expr, cs)
		}
		if clause.List == nil {
			hasDefault = true
		}
		cs = a.analyzeStmts(clause.Body, cs)
		results = append(results, cs)
	}
	if !hasDefault {
		results = append(results, base.clone())
	}
	return mergeAll(results)
}

// analyzeTypeSwitch 分析 type switch 各分支并合并锁状态。
func (a *funcAnalyzer) analyzeTypeSwitch(s *ast.TypeSwitchStmt, st *state) *state {
	if s.Init != nil {
		st = a.analyzeStmt(s.Init, st)
	}
	if s.Assign != nil {
		st = a.analyzeStmt(s.Assign, st)
	}
	if st == nil {
		return nil
	}
	base := st.clone()
	var results []*state
	hasDefault := false
	for _, raw := range s.Body.List {
		clause := raw.(*ast.CaseClause)
		if clause.List == nil {
			hasDefault = true
		}
		cs := base.clone()
		cs = a.analyzeStmts(clause.Body, cs)
		results = append(results, cs)
	}
	if !hasDefault {
		results = append(results, base.clone())
	}
	return mergeAll(results)
}

// analyzeSelect 分析 select 各 case 分支并合并锁状态。
func (a *funcAnalyzer) analyzeSelect(s *ast.SelectStmt, st *state) *state {
	if st == nil {
		return nil
	}
	base := st.clone()
	var results []*state
	for _, raw := range s.Body.List {
		clause := raw.(*ast.CommClause)
		cs := base.clone()
		if clause.Comm != nil {
			cs = a.analyzeStmt(clause.Comm, cs)
		}
		cs = a.analyzeStmts(clause.Body, cs)
		results = append(results, cs)
	}
	if len(results) == 0 {
		return base
	}
	return mergeAll(results)
}

// analyzeDefer 分析 defer 调用中的解锁/加锁副作用。
func (a *funcAnalyzer) analyzeDefer(s *ast.DeferStmt, st *state) *state {
	if sel, ok := unwrapParen(s.Call.Fun).(*ast.SelectorExpr); ok {
		if action, isLock := lockMethodAction(sel.Sel.Name); isLock {
			if action == "unlock" {
				return st
			}
			a.addUnresolved(s.Call.Pos(), action, s.Call, "deferred lock acquisition not analyzed")
			return st
		}
	}
	return a.analyzeExpr(s.Call, st)
}

// analyzeGo 分析 go 语句中的锁操作（新 goroutine 独立状态）。
func (a *funcAnalyzer) analyzeGo(s *ast.GoStmt, st *state) *state {
	if sel, ok := unwrapParen(s.Call.Fun).(*ast.SelectorExpr); ok {
		if action, isLock := lockMethodAction(sel.Sel.Name); isLock {
			a.addUnresolved(s.Call.Pos(), action, s.Call, "goroutine lock acquisition not analyzed")
			return st
		}
	}
	// Goroutine calls run asynchronously: analyze function literal/arguments for
	// their own lock context but do not propagate the callee's lock effects into
	// the spawning function.
	st = a.analyzeExpr(s.Call.Fun, st)
	for _, arg := range s.Call.Args {
		st = a.analyzeExpr(arg, st)
	}
	return st
}

// analyzeFuncLit 以继承的 may-held 状态分析函数字面量。
func (a *funcAnalyzer) analyzeFuncLit(lit *ast.FuncLit, parent *state) {
	st := newState()
	for k := range parent.held {
		st.held[k] = struct{}{}
	}
	for k := range parent.must {
		st.must[k] = struct{}{}
	}
	for k, v := range parent.types {
		st.types[k] = v
	}
	for k, v := range parent.aliases {
		st.aliases[k] = v
	}
	child := &funcAnalyzer{p: a.p, c: a.c, file: a.file, label: a.label + ".funcLit", summaryOnly: a.summaryOnly}
	if lit.Type.Params != nil {
		child.bindFieldList(lit.Type.Params, st, true)
	}
	if lit.Type.Results != nil {
		child.bindFieldList(lit.Type.Results, st, false)
	}
	child.analyzeStmts(lit.Body.List, st)
}

// exprString 将 AST 表达式格式化为源码文本。
func exprString(fset *token.FileSet, expr ast.Expr) string {
	var buf bytes.Buffer
	_ = printer.Fprint(&buf, fset, expr)
	return buf.String()
}

// addNode 幂等向锁图添加节点。
func (c *collector) addNode(n Node) {
	if _, exists := c.nodes[n.ID]; exists {
		return
	}
	c.nodes[n.ID] = n
}

// addEdge 幂等向锁图添加嵌套锁边。
func (c *collector) addEdge(from, to, file, function string, line int) {
	if from == "" || to == "" || from == to {
		return
	}
	key := from + "\x00" + to
	if _, exists := c.edges[key]; exists {
		return
	}
	c.edges[key] = Edge{From: from, To: to, File: file, Line: line, Function: function}
}

// addUnresolved 幂等记录未解析锁操作。
func (c *collector) addUnresolved(u Unresolved) {
	key := strings.Join([]string{u.File, u.Function, u.Action, u.Expr, u.Reason}, "\x00")
	if _, exists := c.unresolved[key]; exists {
		return
	}
	c.unresolved[key] = u
}

// graph 将收集结果排序并构建最终锁图。
func (c *collector) graph() *Graph {
	nodes := make([]Node, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	edges := make([]Edge, 0, len(c.edges))
	for _, e := range c.edges {
		edges = append(edges, e)
	}
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].From != edges[j].From {
			return edges[i].From < edges[j].From
		}
		return edges[i].To < edges[j].To
	})
	unresolved := make([]Unresolved, 0, len(c.unresolved))
	for _, u := range c.unresolved {
		unresolved = append(unresolved, u)
	}
	sort.Slice(unresolved, func(i, j int) bool {
		if unresolved[i].File != unresolved[j].File {
			return unresolved[i].File < unresolved[j].File
		}
		if unresolved[i].Line != unresolved[j].Line {
			return unresolved[i].Line < unresolved[j].Line
		}
		if unresolved[i].Function != unresolved[j].Function {
			return unresolved[i].Function < unresolved[j].Function
		}
		if unresolved[i].Expr != unresolved[j].Expr {
			return unresolved[i].Expr < unresolved[j].Expr
		}
		if unresolved[i].Action != unresolved[j].Action {
			return unresolved[i].Action < unresolved[j].Action
		}
		return unresolved[i].Reason < unresolved[j].Reason
	})
	return &Graph{Version: Version, Nodes: nodes, Edges: edges, Unresolved: unresolved}
}
