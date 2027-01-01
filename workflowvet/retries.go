package workflowvet

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"

	"golang.org/x/tools/go/ast/astutil"
	"golang.org/x/tools/go/types/typeutil"
)

// retries finds policies that never retry, and a Retry with nothing to retry.
func (u *unit) retries() {
	for _, l := range u.policies() {
		u.unbounded(l)
	}
	for _, d := range u.flows {
		if d.retry == nil || d.body == nil || u.retriable(d.body) {
			continue
		}
		hint := "use JobRetry to run a plain job's body again"
		if u.savesCalls(d.body) {
			hint = "it is the policy of Do and Run only, and a child has its own"
		}
		u.advise(d.retry.Pos(), "flow "+d.name+" has Retry and makes no Do or Run, so nothing is retried: "+hint)
	}
}

// jobs finds a JobRetry on a body that makes a saved call, where it ends.
func (u *unit) jobs() {
	for _, d := range u.flows {
		if !d.jobRetry || d.body == nil {
			continue
		}
		for _, n := range u.reach(d.body) {
			eachCall(n, func(c *ast.CallExpr) bool {
				if k := u.saved(c); k != "" && k != "Event" {
					u.advise(c.Pos(), "flow "+d.name+" has JobRetry and makes a saved call: from the first one on, the body is never retried as a whole: use Retry on the calls")
					return false
				}
				return true
			})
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
			if v := u.info.Types[kv.Value].Value; v == nil || constant.Sign(v) != 0 {
				return
			}
		case delay == "":
			delay = k.Name
		}
	}
	if delay != "" {
		u.advise(l.Pos(), "this RetryPolicy sets "+delay+" and neither Attempts nor Until, so it is refused: Attempts is the number of tries, and Max is the longest delay")
	}
}

// policies are the literals that are a policy as it is used: what Retry or
// JobRetry gets, or the one value of a variable they get that nothing changes.
// Any other literal may be finished elsewhere.
func (u *unit) policies() []*ast.CompositeLit {
	out, used := u.policyArgs()
	for obj, l := range u.policyVars() {
		if used[obj] {
			out = append(out, l)
		}
	}
	return out
}

// policyArgs are the policies that Retry and JobRetry get as a literal, and the
// variables they get.
func (u *unit) policyArgs() (literals []*ast.CompositeLit, vars map[types.Object]bool) {
	vars = map[types.Object]bool{}
	for _, f := range u.files {
		eachCall(f, func(c *ast.CallExpr) bool {
			if k := u.callee(c); (k != "Retry" && k != "JobRetry") || len(c.Args) != 1 {
				return true
			}
			if l := u.policyLiteral(c.Args[0]); l != nil {
				literals = append(literals, l)
			} else if id, ok := astutil.Unparen(c.Args[0]).(*ast.Ident); ok {
				vars[u.info.ObjectOf(id)] = true
			}
			return true
		})
	}
	return literals, vars
}

// policyVars are the variables declared with a policy that nothing changes
// later, each with its literal.
func (u *unit) policyVars() map[types.Object]*ast.CompositeLit {
	out := map[types.Object]*ast.CompositeLit{}
	for obj, v := range u.setOnce(func(v ast.Expr) bool { return u.policyLiteral(v) != nil }) {
		out[obj] = u.policyLiteral(v)
	}
	return out
}

// setOnce are the variables declared with a value that keep wants and that nothing in the package
// changes later, each with that value.
func (u *unit) setOnce(keep func(ast.Expr) bool) map[types.Object]ast.Expr {
	value := map[types.Object]ast.Expr{}
	var changed []types.Object
	change := func(e ast.Expr) {
		if id := rootIdent(e); id != nil {
			changed = append(changed, u.info.ObjectOf(id))
		}
	}
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.ValueSpec:
				for i, v := range n.Values {
					if len(n.Names) == len(n.Values) && keep(v) {
						value[u.info.ObjectOf(n.Names[i])] = v
					}
				}
			case *ast.AssignStmt:
				for i, l := range n.Lhs {
					id, _ := l.(*ast.Ident)
					if id == nil || u.info.Defs[id] == nil || len(n.Lhs) != len(n.Rhs) {
						change(l)
					} else if keep(n.Rhs[i]) {
						value[u.info.Defs[id]] = n.Rhs[i]
					}
				}
			case *ast.IncDecStmt:
				change(n.X)
			case *ast.UnaryExpr:
				if n.Op == token.AND {
					change(n.X)
				}
			}
			return true
		})
	}
	for _, obj := range changed {
		delete(value, obj)
	}
	return value
}

// policyLiteral is the expression when it is a RetryPolicy written out, or nil.
func (u *unit) policyLiteral(e ast.Expr) *ast.CompositeLit {
	l, _ := astutil.Unparen(e).(*ast.CompositeLit)
	if l == nil || !isPolicy(u.info.TypeOf(l)) {
		return nil
	}
	return l
}

// retriable reports whether a body makes a Do or a Run, or hands its Ctx to
// code this check cannot read, which may.
func (u *unit) retriable(body ast.Node) bool {
	found := false
	for _, n := range u.reach(body) {
		eachCall(n, func(c *ast.CallExpr) bool {
			if found {
				return false
			}
			switch k := u.callee(c); {
			case k == "Do" || k == "Run":
				found = true
			case k == "Go" && len(c.Args) > 1:
				found = !u.readable(c.Args[1])
			case k == "":
				found = u.handsCtxOn(c)
			}
			return !found
		})
	}
	return found
}

// readable reports whether a function given to Go is one reach looks into.
func (u *unit) readable(e ast.Expr) bool {
	var id *ast.Ident
	switch x := astutil.Unparen(e).(type) {
	case *ast.FuncLit:
		return true
	case *ast.Ident:
		id = x
	case *ast.SelectorExpr:
		id = x.Sel
	}
	f, _ := u.info.ObjectOf(id).(*types.Func)
	return f != nil && u.funcs[f.Origin()] != nil
}

// handsCtxOn reports whether a call gives a Ctx to a function whose body this
// package does not have, other than as a plain context.
func (u *unit) handsCtxOn(c *ast.CallExpr) bool {
	if f, _ := typeutil.Callee(u.info, c).(*types.Func); f != nil {
		if fd := u.funcs[f.Origin()]; fd != nil && fd.Body != nil && u.takesCtx(fd.Type) {
			return false // reach goes into it
		}
	}
	if s, ok := astutil.Unparen(c.Fun).(*ast.SelectorExpr); ok {
		if t := u.info.TypeOf(s.X); t != nil && !isCtx(t) && holdsCtx(t) {
			return true // the receiver has it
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
