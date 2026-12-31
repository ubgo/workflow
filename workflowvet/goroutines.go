package workflowvet

import (
	"go/ast"
	"go/types"
	"strings"

	"golang.org/x/tools/go/ast/astutil"
	"golang.org/x/tools/go/types/typeutil"
)

// goroutines finds saved calls made outside the goroutines a pass starts, and
// branches that use the Ctx of the flow around them.
func (u *unit) goroutines(body ast.Node) {
	raw := func(l *ast.FuncLit, how string) {
		eachCall(l.Body, func(c *ast.CallExpr) bool {
			if u.saved(c) != "" || u.helperCalls(c, map[ast.Node]bool{}) {
				u.advise(c.Pos(), "a saved call "+how+": only the flow's own goroutines may make one: use workflow.Go and the Ctx it gives")
				return false
			}
			return true
		})
	}
	u.flowCode(body, func(n ast.Node, _ []ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			if l, ok := astutil.Unparen(n.Call.Fun).(*ast.FuncLit); ok {
				raw(l, "in a go statement")
				return false
			}
			if u.saved(n.Call) != "" || u.helperCalls(n.Call, map[ast.Node]bool{}) {
				u.advise(n.Pos(), "a saved call in a go statement: only the flow's own goroutines may make one: use workflow.Go and the Ctx it gives")
			}
		case *ast.CallExpr:
			if f, _ := typeutil.Callee(u.info, n).(*types.Func); startsInErrgroup(f) {
				if l, ok := astutil.Unparen(n.Args[0]).(*ast.FuncLit); ok {
					raw(l, "in an errgroup")
					return false
				}
			} else if f != nil && f.FullName() == "(*sync.WaitGroup).Go" {
				if l, ok := astutil.Unparen(n.Args[0]).(*ast.FuncLit); ok {
					raw(l, "in a WaitGroup's goroutine")
					return false
				}
			}
			if u.callee(n) == "Go" && len(n.Args) > 1 {
				if l, ok := astutil.Unparen(n.Args[1]).(*ast.FuncLit); ok {
					u.outerCtx(l)
				}
			}
		}
		return true
	})
}

// outerCtx finds a Ctx used in a branch's literal and declared outside it.
func (u *unit) outerCtx(l *ast.FuncLit) {
	ast.Inspect(l.Body, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		v, ok := u.info.Uses[id].(*types.Var)
		if ok && isCtx(v.Type()) && (v.Pos() < l.Pos() || v.Pos() > l.End()) {
			u.advise(id.Pos(), "a Go branch uses the Ctx of the flow around it ("+id.Name+"): use the one its function is given")
		}
		return true
	})
}

// startsInErrgroup reports whether f is the Go or TryGo of an errgroup.
func startsInErrgroup(f *types.Func) bool {
	if f == nil || f.Pkg() == nil || !strings.HasSuffix(f.Pkg().Path(), "sync/errgroup") {
		return false
	}
	return f.Name() == "Go" || f.Name() == "TryGo"
}
