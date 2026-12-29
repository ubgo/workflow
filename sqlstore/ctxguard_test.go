package sqlstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoStatementIsCancelledOnSQLite reads the code of the store and the
// outbox and fails on a statement sent to the *sql.DB under a ctx other than
// whole's (Store.whole says what a cancelled statement does to the pool), or
// a transaction begun anywhere but in the places below, which use whole's
// rule themselves. Store.single hands its statement a connection and whole's ctx,
// so that one is not read here.
func TestNoStatementIsCancelledOnSQLite(t *testing.T) {
	begins := map[string]bool{"table.go:read": true, "table.go:begin": true}
	seen := 0
	for _, dir := range []string{".", "outbox"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, name, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range f.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok || !onDB(call) || len(call.Args) == 0 {
						return true
					}
					seen++
					name := call.Fun.(*ast.SelectorExpr).Sel.Name
					if name == "BeginTx" && begins[filepath.Base(fset.Position(call.Pos()).Filename)+":"+fn.Name.Name] || wholeCtx(call.Args[0]) {
						return true
					}
					t.Errorf("%s: %s in %s may be cancelled: give it whole(ctx)", fset.Position(call.Pos()), name, fn.Name.Name)
					return true
				})
			}
		}
	}
	if seen < 10 {
		t.Fatalf("only %d statements found: the test no longer sees how the code sends them", seen)
	}
}

// onDB reports whether a call sends a statement to a field named db: a method
// of it that takes a ctx, a helper given it (sqlb.One, sqlb.Each), or the
// store clock's read of it. migrate.Auto is left out: it runs before a store
// is used.
func onDB(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if isDB(sel.X) {
		return strings.HasSuffix(sel.Sel.Name, "Context") || sel.Sel.Name == "BeginTx"
	}
	return sel.Sel.Name != "Auto" && len(call.Args) > 1 && isDB(call.Args[1])
}

func isDB(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "db"
}

func wholeCtx(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && (sel.Sel.Name == "whole" || sel.Sel.Name == "WithoutCancel")
}
