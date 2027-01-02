package gates

import (
	"go/ast"
	"go/token"
	"testing"
)

// TestEveryLoopOverRowsAsksForTheError: rows.Next and the Scan of a bufio.Scanner say
// false at an error too. A loop that does not ask Err afterwards takes the part it got for
// the whole, and a test that counts rows then passes or fails for another reason.
func TestEveryLoopOverRowsAsksForTheError(t *testing.T) {
	loops := 0
	source(t, func(_ string, fset *token.FileSet, f *ast.File) {
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			asked := map[string]bool{}
			ast.Inspect(fn, func(n ast.Node) bool {
				if c, ok := n.(ast.Expr); ok {
					asked[methodOf(c, "Err")] = true
				}
				return true
			})
			ast.Inspect(fn, func(n ast.Node) bool {
				loop, ok := n.(*ast.ForStmt)
				if !ok {
					return true
				}
				for _, name := range []string{"Next", "Scan"} {
					rows := methodOf(loop.Cond, name)
					if rows == "" || mapRange(loop.Init) {
						continue
					}
					if loops++; !asked[rows] {
						t.Errorf("%s: a loop over %s.%s, and nothing asks %s.Err", fset.Position(loop.Pos()), rows, name, rows)
					}
				}
				return true
			})
		}
	})
	if loops < 20 {
		t.Errorf("found %d loops over rows: the test looks past them", loops)
	}
}

// methodOf is the variable x of a call x.name() without arguments, "" for anything else.
func methodOf(e ast.Expr, name string) string {
	c, ok := e.(*ast.CallExpr)
	if !ok || len(c.Args) > 0 {
		return ""
	}
	s, ok := c.Fun.(*ast.SelectorExpr)
	if !ok || s.Sel.Name != name {
		return ""
	}
	x, _ := s.X.(*ast.Ident)
	if x == nil {
		return ""
	}
	return x.Name
}

// mapRange reports whether a loop begins with it := v.MapRange(), whose Next has no error.
func mapRange(init ast.Stmt) bool {
	a, ok := init.(*ast.AssignStmt)
	return ok && len(a.Rhs) == 1 && isMapRange(a.Rhs[0])
}

func isMapRange(e ast.Expr) bool {
	c, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	s, ok := c.Fun.(*ast.SelectorExpr)
	return ok && s.Sel.Name == "MapRange"
}
