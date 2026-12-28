package seal

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"strings"
	"testing"
)

// The ctx keys of this package are unexported types, so no code but this
// package's can set an origin or a start mark on a ctx.
func TestContextKeysAreUnexported(t *testing.T) {
	pkgs, err := parser.ParseDir(token.NewFileSet(), ".", func(fi fs.FileInfo) bool { return !strings.HasSuffix(fi.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	keys := 0
	for _, p := range pkgs {
		ast.Inspect(p, func(n ast.Node) bool {
			if ts, ok := n.(*ast.TypeSpec); ok && strings.HasSuffix(strings.ToLower(ts.Name.Name), "key") {
				keys++
				if ts.Name.IsExported() {
					t.Errorf("the ctx key type %s is exported", ts.Name.Name)
				}
			}
			return true
		})
	}
	if keys < 2 {
		t.Fatalf("found %d ctx key types, want the origin's and the start mark's", keys)
	}
}
