package workflowvet

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/types/typeutil"
)

// reach returns a body and the package's functions it calls, directly or not,
// that take a Ctx.
func (u *unit) reach(body ast.Node) []ast.Node {
	out := []ast.Node{body}
	seen := map[ast.Node]bool{body: true}
	for i := 0; i < len(out); i++ {
		ast.Inspect(out[i], func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			obj := u.info.Uses[id]
			if f, ok := obj.(*types.Func); ok {
				obj = f.Origin()
			}
			if fd := u.funcs[obj]; fd != nil && fd.Body != nil && u.takesCtx(fd.Type) && !seen[fd.Body] {
				seen[fd.Body] = true
				out = append(out, fd.Body)
			}
			return true
		})
	}
	return out
}

func (u *unit) savesCalls(body ast.Node) bool {
	found := false
	for _, n := range u.reach(body) {
		ast.Inspect(n, func(n ast.Node) bool {
			if c, ok := n.(*ast.CallExpr); ok && u.saved(c) != "" {
				found = true
			}
			return !found
		})
	}
	return found
}

// makesCall reports whether a node makes a saved call, itself or through
// functions of the package.
func (u *unit) makesCall(n ast.Node) bool { return u.makesCallIn(n, map[ast.Node]bool{}) }

func (u *unit) makesCallIn(n ast.Node, seen map[ast.Node]bool) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok && !found {
			found = u.saved(c) != "" || u.helperCalls(c, seen)
		}
		return !found
	})
	return found
}

// helperCalls reports whether a call goes to a function of the package that
// takes a Ctx and makes a saved call.
func (u *unit) helperCalls(c *ast.CallExpr, seen map[ast.Node]bool) bool {
	f, _ := typeutil.Callee(u.info, c).(*types.Func)
	if f == nil {
		return false
	}
	fd := u.funcs[f.Origin()]
	if fd == nil || fd.Body == nil || !u.takesCtx(fd.Type) || seen[fd.Body] {
		return false
	}
	seen[fd.Body] = true
	return u.makesCallIn(fd.Body, seen)
}
