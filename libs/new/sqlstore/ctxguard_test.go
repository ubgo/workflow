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
// outbox and fails on a statement sent to the *sql.DB itself. On SQLite such a
// statement is wrong under either ctx: under the caller's it may be cut short
// (Store.whole says what that does to the pool), and under whole's it waits
// for a connection without an end. dbx.DB.Single takes the connection under the
// first and runs the statement under the second. A transaction is begun only in
// the places below, which do the same themselves.
func TestNoStatementIsCancelledOnSQLite(t *testing.T) {
	begins := map[string]bool{"read": true, "begin": true}
	onPostgres := map[string]bool{"judgeSlow": true} // never runs on SQLite
	single := map[string]bool{"single": true, "Single": true, "exec": true}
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
					if !ok || len(call.Args) == 0 {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					name := sel.Sel.Name
					if single[name] {
						seen++
						return true
					}
					if !onDB(call) || name == "BeginTx" && begins[fn.Name.Name] || onPostgres[fn.Name.Name] {
						return true
					}
					t.Errorf("%s: %s in %s goes to the pool itself: send it through Single", fset.Position(call.Pos()), name, fn.Name.Name)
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
