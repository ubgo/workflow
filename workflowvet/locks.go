package workflowvet

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/types/typeutil"
)

func (u *unit) locks(list []ast.Stmt) {
	for i, s := range list {
		mu := u.lockCall(s, "Lock", "RLock")
		if mu == "" {
			continue
		}
		for _, later := range list[i+1:] {
			if u.lockCall(later, "Unlock", "RUnlock") == mu {
				break
			}
			if d, ok := later.(*ast.DeferStmt); ok && u.lockCall(&ast.ExprStmt{X: d.Call}, "Unlock", "RUnlock") == mu {
				break
			}
			if u.makesCall(later) {
				u.advise(s.Pos(), mu+" stays locked if the run pauses at a saved call: unlock it with a defer, or before the call")
				break
			}
		}
	}
}

// lockCall returns what a statement locks or unlocks, "" for any other.
func (u *unit) lockCall(s ast.Stmt, names ...string) string {
	e, ok := s.(*ast.ExprStmt)
	if !ok {
		return ""
	}
	c, ok := e.X.(*ast.CallExpr)
	if !ok {
		return ""
	}
	f, _ := typeutil.Callee(u.info, c).(*types.Func)
	sel, ok := c.Fun.(*ast.SelectorExpr)
	if f == nil || f.Pkg() == nil || f.Pkg().Path() != "sync" || !ok {
		return ""
	}
	for _, n := range names {
		if f.Name() == n {
			return types.ExprString(sel.X)
		}
	}
	return ""
}
