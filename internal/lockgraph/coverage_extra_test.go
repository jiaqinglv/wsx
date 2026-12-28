package lockgraph

import (
	"go/ast"
	"go/token"
	"testing"
)

func TestCoverageLockgraphUnwrapAndPropagateEdges(t *testing.T) {
	fset := token.NewFileSet()
	p := newPkg(".", fset)
	file := &fileInfo{rel: "x.go", imports: map[string]string{"pkg": "example/pkg"}}
	c := &collector{
		fset:       fset,
		nodes:      map[string]Node{},
		edges:      map[string]Edge{},
		unresolved: map[string]Unresolved{},
	}
	a := &funcAnalyzer{p: p, c: c, file: file, label: "F"}

	if id, ok := unwrapCallTarget(parseExpr(t, "f[int]")).(*ast.Ident); !ok || id.Name != "f" {
		t.Fatal("unwrapCallTarget IndexExpr failed")
	}
	if id, ok := unwrapCallTarget(parseExpr(t, "f[int, string]")).(*ast.Ident); !ok || id.Name != "f" {
		t.Fatal("unwrapCallTarget IndexListExpr failed")
	}
	a.propagateCall(&ast.CallExpr{Fun: ast.NewIdent("len")}, nil)

	st := newState()
	a.propagateCall(&ast.CallExpr{Fun: ast.NewIdent("len")}, st)

	stHeld := newState()
	stHeld.held["L"] = struct{}{}
	a.propagateCall(&ast.CallExpr{Fun: parseExpr(t, "pkg.Do")}, stHeld)

	stHeld2 := newState()
	stHeld2.held["L"] = struct{}{}
	stHeld2.must["L"] = struct{}{}
	a.propagateCall(&ast.CallExpr{Fun: parseExpr(t, "obj.Do")}, stHeld2)
	if len(c.unresolved) == 0 {
		t.Fatal("expected unresolved receiver reason")
	}

	goStmt := &ast.GoStmt{Call: &ast.CallExpr{
		Fun:  ast.NewIdent("f"),
		Args: []ast.Expr{ast.NewIdent("x")},
	}}
	a.analyzeGo(goStmt, newState())
}
