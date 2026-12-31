package workflowvet

import (
	"go/ast"
	"go/token"
	"go/types"

	"golang.org/x/tools/go/ast/astutil"
	"golang.org/x/tools/go/types/typeutil"
)

// determinism finds decisions between calls on something that is not the input
// or a saved result.
func (u *unit) determinism(body ast.Node) {
	u.flowCode(body, func(n ast.Node, stack []ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			u.changingCall(n)
		case *ast.RangeStmt:
			if u.unordered(n.X) && u.makesCall(n.Body) {
				u.advise(n.Pos(), "saved calls made while ranging over a map come in another order on the next pass: sort the keys first")
			}
		case *ast.SelectorExpr: // a clock kept as a value, or a field of a package variable
			return u.changingField(n, stack)
		case *ast.Ident:
			u.changingVar(n, stack)
		}
		return true
	})
}

// changingCall tells of a call that reads what may differ on the next pass.
func (u *unit) changingCall(n *ast.CallExpr) {
	f, _ := typeutil.Callee(u.info, n).(*types.Func)
	if what := changes(f); what != "" {
		u.advise(n.Pos(), "a flow body reads "+what+" ("+f.Pkg().Name()+"."+f.Name()+"), which differs on its next pass: read it inside workflow.Run")
	} else if what, by := u.changesInside(f, map[*types.Func]bool{}); what != "" {
		u.advise(n.Pos(), "a flow body reads "+what+" ("+by+", through "+f.Name()+"), which differs on its next pass: read it inside workflow.Run")
	}
}

// changingField tells of such a function used as a value, and of a field of a
// package variable. It reports whether to look inside the expression too.
func (u *unit) changingField(n *ast.SelectorExpr, stack []ast.Node) bool {
	if f, ok := u.info.Uses[n.Sel].(*types.Func); ok && !called(n, stack) {
		if what := changes(f); what != "" {
			u.advise(n.Pos(), "a flow body uses "+f.Pkg().Name()+"."+f.Name()+" as a value, and "+what+" differs on its next pass: read it inside workflow.Run")
		}
		return true
	}
	id := rootIdent(n)
	if f, ok := u.info.Uses[n.Sel].(*types.Var); !ok || !f.IsField() || id == nil || assigned(n, stack) {
		return true
	}
	if v, ok := u.info.Uses[id].(*types.Var); ok && v.Parent() == u.pkg.Scope() && basic(u.info.TypeOf(n)) {
		u.advise(n.Pos(), "a flow body reads the package variable "+types.ExprString(n)+", which may change while a run waits: read it inside workflow.Run, or make it a constant")
		return false
	}
	return true
}

// changingVar tells of a package variable that is read.
func (u *unit) changingVar(n *ast.Ident, stack []ast.Node) {
	v, ok := u.info.Uses[n].(*types.Var)
	if !ok || v.Pkg() == nil || v.Parent() != v.Pkg().Scope() {
		return
	}
	if b, ok := v.Type().Underlying().(*types.Basic); ok && b.Kind() != types.Invalid && !assigned(n, stack) {
		u.advise(n.Pos(), "a flow body reads the package variable "+v.Name()+", which may change while a run waits: read it inside workflow.Run, or make it a constant")
	}
}

// changing are the functions whose answer differs between two passes.
var changing = map[string]string{
	"time.Now": "the time", "time.Since": "the time", "time.Until": "the time",
	"os.Getenv": "an environment variable", "os.LookupEnv": "an environment variable", "os.Environ": "the environment",
}

// changes says what a function reads that may differ on the next pass.
func changes(f *types.Func) string {
	if f == nil || f.Pkg() == nil {
		return ""
	}
	switch f.Pkg().Path() {
	case "math/rand", "math/rand/v2", "crypto/rand":
		return "a random value"
	}
	if f.Signature().Recv() != nil {
		return ""
	}
	return changing[f.Pkg().Path()+"."+f.Name()]
}

// called reports whether an expression is the function of a call.
func called(e ast.Expr, stack []ast.Node) bool {
	for i := len(stack) - 1; i >= 0; i-- {
		switch p := stack[i].(type) {
		case *ast.ParenExpr:
			continue
		case *ast.CallExpr:
			return astutil.Unparen(p.Fun) == e
		}
		return false
	}
	return false
}

// changesInside is changes for what a function of the package reads itself or
// through others. One that takes a Ctx is flow code and is checked as such.
func (u *unit) changesInside(f *types.Func, seen map[*types.Func]bool) (what, by string) {
	if f == nil || seen[f.Origin()] {
		return "", ""
	}
	seen[f.Origin()] = true
	fd := u.funcs[f.Origin()]
	if fd == nil || fd.Body == nil || u.takesCtx(fd.Type) {
		return "", ""
	}
	eachCall(fd.Body, func(c *ast.CallExpr) bool {
		if what != "" {
			return false
		}
		g, _ := typeutil.Callee(u.info, c).(*types.Func)
		if w := changes(g); w != "" {
			what, by = w, g.Pkg().Name()+"."+g.Name()
		} else {
			what, by = u.changesInside(g, seen)
		}
		return what == ""
	})
	return what, by
}

// unordered reports whether a range goes over a map: over it, over the
// iterators the maps package makes of it, or over one that a function of the
// package makes.
func (u *unit) unordered(e ast.Expr) bool {
	if _, ok := u.info.TypeOf(e).Underlying().(*types.Map); ok {
		return true
	}
	if _, ok := u.info.TypeOf(e).Underlying().(*types.Signature); !ok {
		return false
	}
	c, ok := astutil.Unparen(e).(*ast.CallExpr)
	if !ok {
		return false
	}
	f, _ := typeutil.Callee(u.info, c).(*types.Func)
	if f == nil || f.Pkg() == nil {
		return false
	}
	if f.Pkg().Path() == "maps" {
		return true
	}
	fd, found := u.funcs[f.Origin()], false
	if fd == nil || fd.Body == nil {
		return false
	}
	ast.Inspect(fd.Body, func(n ast.Node) bool {
		if r, ok := n.(*ast.RangeStmt); ok {
			if _, ok := u.info.TypeOf(r.X).Underlying().(*types.Map); ok {
				eachCall(r.Body, func(c *ast.CallExpr) bool { // it yields while it ranges, and does not sort first
					found = found || u.isYield(c)
					return !found
				})
			}
		}
		return !found
	})
	return found
}

// isYield reports whether a call is an iterator's: to a function value that
// answers whether to go on.
func (u *unit) isYield(c *ast.CallExpr) bool {
	if _, ok := typeutil.Callee(u.info, c).(*types.Var); !ok {
		return false
	}
	t := u.info.TypeOf(c)
	return t != nil && types.Identical(t.Underlying(), types.Typ[types.Bool])
}

// assigned reports whether an expression is the target of an assignment, which
// reads nothing.
func assigned(id ast.Expr, stack []ast.Node) bool {
	if len(stack) == 0 {
		return false
	}
	a, ok := stack[len(stack)-1].(*ast.AssignStmt)
	if !ok || a.Tok != token.ASSIGN {
		return false
	}
	for _, l := range a.Lhs {
		if l == id {
			return true
		}
	}
	return false
}
