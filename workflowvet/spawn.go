package workflowvet

import (
	"go/ast"

	"golang.org/x/tools/go/ast/astutil"
)

// lostChildren finds a Spawn whose group nobody waits on.
func (u *unit) lostChildren(body ast.Node) {
	u.flowCode(body, func(n ast.Node, stack []ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok || u.callee(c) != "Spawn" || u.accepted(c.Pos(), "cancel-at-close") {
			return true
		}
		for _, o := range c.Args {
			if oc, ok := astutil.Unparen(o).(*ast.CallExpr); ok && u.callee(oc) == "Detach" {
				return true
			}
		}
		if len(stack) == 0 || u.groupRead(body, stack[len(stack)-1]) {
			return true
		}
		u.fail(c.Pos(), "nobody waits on this Spawn's group, so its children are cancelled when the flow ends: add workflow.Detach(), wait on Done, or accept it with //workflowvet:cancel-at-close")
		return true
	})
}

// groupRead reports whether the group a statement assigns is waited on, or
// goes somewhere this check cannot follow.
func (u *unit) groupRead(body, stmt ast.Node) bool {
	a, ok := stmt.(*ast.AssignStmt)
	if !ok {
		_, dropped := stmt.(*ast.ExprStmt)
		return !dropped // returned or passed on
	}
	id, ok := a.Lhs[0].(*ast.Ident)
	if !ok {
		return true
	}
	if id.Name == "_" {
		return false
	}
	group := u.object(id)
	only := map[*ast.Ident]bool{} // uses that wait on nothing
	ast.Inspect(body, func(n ast.Node) bool {
		if s, ok := n.(*ast.SelectorExpr); ok && (s.Sel.Name == "Size" || s.Sel.Name == "Child") {
			if x, ok := s.X.(*ast.Ident); ok {
				only[x] = true
			}
		}
		return true
	})
	read := false
	ast.Inspect(body, func(n ast.Node) bool {
		if x, ok := n.(*ast.Ident); ok && u.info.Uses[x] == group && x != id && !only[x] {
			read = true
		}
		return !read
	})
	return read
}
