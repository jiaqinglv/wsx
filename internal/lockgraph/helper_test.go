package lockgraph

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

func parseExpr(t *testing.T, src string) ast.Expr {
	t.Helper()
	expr, err := parser.ParseExpr(src)
	if err != nil {
		t.Fatalf("ParseExpr(%q): %v", src, err)
	}
	return expr
}

func astFileWithImports(t *testing.T) *ast.File {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", `package x
import (
	"sync"
	_ "unsafe"
	. "fmt"
	s "math"
)
`, 0)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	f.Imports = append(f.Imports, &ast.ImportSpec{
		Path: &ast.BasicLit{Kind: token.STRING, Value: `"`},
	})
	return f
}
