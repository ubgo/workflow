package workflowvet

import (
	"go/ast"
	"go/types"
	"slices"

	"golang.org/x/tools/go/ast/astutil"
)

// lostErrors finds a Future of a Go branch that is thrown away: no Get can then
// tell the flow that the branch failed. One that is read on any path is fine: a
// race takes the first result and leaves the others.
func (u *unit) lostErrors(body ast.Node) {
	u.flowCode(body, func(n ast.Node, stack []ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if ok && isFuture(u.info.TypeOf(c)) && u.dropped(body, c, stack) {
			u.advise(c.Pos(), "nobody can Get this branch's result, so its error is lost and the run ends done: keep the Future and call Get")
		}
		return true
	})
}

// isFuture reports whether t is a *workflow.Future.
func isFuture(t types.Type) bool {
	p, ok := types.Unalias(t).(*types.Pointer)
	if !ok {
		return false
	}
	n, ok := types.Unalias(p.Elem()).(*types.Named)
	return ok && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == library && n.Obj().Name() == "Future"
}

// dropped reports whether the result of the call c goes nowhere: c is a
// statement, or its result is given to _ or to a variable nobody reads. stack is
// what c stands in.
func (u *unit) dropped(body ast.Node, c *ast.CallExpr, stack []ast.Node) bool {
	for len(stack) > 0 {
		if _, ok := stack[len(stack)-1].(*ast.ParenExpr); !ok {
			break
		}
		stack = stack[:len(stack)-1]
	}
	if len(stack) == 0 {
		return false
	}
	switch s := stack[len(stack)-1].(type) {
	case *ast.ExprStmt:
		return true
	case *ast.AssignStmt:
		return u.givenAway(body, c, s.Lhs, s.Rhs)
	case *ast.ValueSpec:
		names := make([]ast.Expr, len(s.Names))
		for i, n := range s.Names {
			names[i] = n
		}
		return u.givenAway(body, c, names, s.Values)
	}
	return false
}

// givenAway reports whether to[i], which the call c in from[i] is assigned to,
// is _ or a variable of this function that nothing reads.
func (u *unit) givenAway(body ast.Node, c *ast.CallExpr, to, from []ast.Expr) bool {
	for i, e := range from {
		if astutil.Unparen(e) != ast.Expr(c) || len(to) != len(from) {
			continue
		}
		id, ok := to[i].(*ast.Ident)
		if !ok {
			return false
		}
		if id.Name == "_" {
			return true
		}
		o := u.object(id)
		return o.Pos() >= body.Pos() && o.Pos() < body.End() && !u.reads(body, o)
	}
	return false
}

// reads reports whether code under body uses the variable v. To assign to it is
// no use, and neither is _ = v. A named result is used by any return.
func (u *unit) reads(body ast.Node, v types.Object) bool {
	unread := map[*ast.Ident]bool{}
	read := false
	ast.Inspect(body, func(n ast.Node) bool {
		if t, ok := n.(*ast.FuncType); ok && t.Results != nil {
			for _, f := range t.Results.List {
				read = read || slices.ContainsFunc(f.Names, func(id *ast.Ident) bool { return u.info.Defs[id] == v })
			}
		}
		a, ok := n.(*ast.AssignStmt)
		if !ok {
			return true
		}
		for i, l := range a.Lhs {
			id, ok := l.(*ast.Ident)
			if !ok {
				continue
			}
			unread[id] = true
			if id.Name == "_" && len(a.Lhs) == len(a.Rhs) {
				if x, ok := astutil.Unparen(a.Rhs[i]).(*ast.Ident); ok {
					unread[x] = true
				}
			}
		}
		return true
	})
	ast.Inspect(body, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && u.info.Uses[id] == v && !unread[id] {
			read = true
		}
		return !read
	})
	return read
}
