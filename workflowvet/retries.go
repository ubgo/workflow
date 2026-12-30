package workflowvet

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/ast/astutil"
	"golang.org/x/tools/go/types/typeutil"
)

// retries finds policies that never retry, and a Retry with nothing to retry.
func (u *unit) retries() {
	bounded := u.boundedLater()
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			if l, ok := n.(*ast.CompositeLit); ok && isPolicy(u.info.TypeOf(l)) && !bounded[l] {
				u.unbounded(l)
			}
			return true
		})
	}
	for _, d := range u.flows {
		if d.retry != nil && d.body != nil && !u.retriable(d.body) {
			u.advise(d.retry.Pos(), "flow "+d.name+" has Retry and makes no Do or Run, so nothing is retried: use JobRetry to run a plain job's body again")
		}
	}
}

func isPolicy(t types.Type) bool {
	n, ok := types.Unalias(t).(*types.Named)
	return ok && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == library && n.Obj().Name() == "RetryPolicy"
}

// unbounded reports a policy that sets delays and no number of tries. In v0.2
// Max was that number, and its code still compiles.
func (u *unit) unbounded(l *ast.CompositeLit) {
	delay := ""
	for _, e := range l.Elts {
		kv, ok := e.(*ast.KeyValueExpr)
		if !ok {
			return // every field is given
		}
		switch k, _ := kv.Key.(*ast.Ident); {
		case k == nil:
		case k.Name == "Attempts" || k.Name == "Until":
			return
		case delay == "":
			delay = k.Name
		}
	}
	if delay != "" {
		u.advise(l.Pos(), "this RetryPolicy sets "+delay+" and neither Attempts nor Until, so it never retries: Attempts is the number of tries, and Max is the longest delay")
	}
}

// boundedLater are the policies kept in a variable whose Attempts or Until the
// package sets by itself.
func (u *unit) boundedLater() map[*ast.CompositeLit]bool {
	lits, set := map[*ast.CompositeLit]types.Object{}, map[types.Object]bool{}
	keep := func(id *ast.Ident, v ast.Expr) {
		if e, ok := astutil.Unparen(v).(*ast.UnaryExpr); ok {
			v = e.X
		}
		if l, ok := astutil.Unparen(v).(*ast.CompositeLit); ok {
			lits[l] = u.info.ObjectOf(id)
		}
	}
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.ValueSpec:
				for i, v := range n.Values {
					if len(n.Names) == len(n.Values) {
						keep(n.Names[i], v)
					}
				}
			case *ast.AssignStmt:
				for i, l := range n.Lhs {
					if id, ok := l.(*ast.Ident); ok && len(n.Lhs) == len(n.Rhs) {
						keep(id, n.Rhs[i])
					}
					if s, ok := l.(*ast.SelectorExpr); ok && (s.Sel.Name == "Attempts" || s.Sel.Name == "Until") {
						if id := rootIdent(s); id != nil {
							set[u.info.ObjectOf(id)] = true
						}
					}
				}
			}
			return true
		})
	}
	out := map[*ast.CompositeLit]bool{}
	for l, obj := range lits {
		out[l] = obj != nil && set[obj]
	}
	return out
}

// retriable reports whether a body makes a Do or a Run, or hands its Ctx to
// code this check cannot read, which may.
func (u *unit) retriable(body ast.Node) bool {
	found := false
	for _, n := range u.reach(body) {
		ast.Inspect(n, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok || found {
				return !found
			}
			switch k := u.callee(c); {
			case k == "Do" || k == "Run":
				found = true
			case k == "":
				found = u.handsCtxOn(c)
			}
			return !found
		})
	}
	return found
}

// handsCtxOn reports whether a call gives a Ctx to a function whose body this
// package does not have, other than as a plain context.
func (u *unit) handsCtxOn(c *ast.CallExpr) bool {
	if f, _ := typeutil.Callee(u.info, c).(*types.Func); f != nil {
		if fd := u.funcs[f.Origin()]; fd != nil && fd.Body != nil && u.takesCtx(fd.Type) {
			return false // reach goes into it
		}
	}
	sig, ok := u.info.TypeOf(c.Fun).Underlying().(*types.Signature)
	if !ok {
		return false
	}
	for i, a := range c.Args {
		t := u.info.TypeOf(a)
		if t == nil || !holdsCtx(t) {
			continue
		}
		if i < sig.Params().Len() && isStdContext(sig.Params().At(i).Type()) {
			continue
		}
		return true
	}
	return false
}
