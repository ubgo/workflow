package workflowvet

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/ast/astutil"
	"golang.org/x/tools/go/types/typeutil"
)

// defers finds side effects in a defer, which runs on every park, and locks
// held over a saved call.
func (u *unit) defers(body ast.Node) {
	u.flowCode(body, func(n ast.Node, stack []ast.Node) bool {
		switch n := n.(type) {
		case *ast.DeferStmt:
			// It runs when its own function ends. One that makes no saved call (a
			// plain job, an action in a variable) never pauses.
			around := body
			for _, s := range stack {
				if l, ok := s.(*ast.FuncLit); ok {
					around = l.Body
				}
			}
			u.deferred(n.Call, u.makesCall(around))
			return false
		case *ast.BlockStmt:
			u.locks(n.List)
		case *ast.CaseClause:
			u.locks(n.Body)
		}
		return true
	})
}

// deferred finds the side effects in one defer. Where the function around it
// pauses, those of the standard library that take no context count too.
func (u *unit) deferred(call *ast.CallExpr, pauses bool) {
	onlyFailed := u.afterFailure(call)
	ast.Inspect(call, func(n ast.Node) bool {
		if onlyFailed[n] {
			return false
		}
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if u.callee(c) != "" {
			return false // a saved call in a defer runs once
		}
		sig, ok := types.Unalias(u.info.TypeOf(c.Fun)).(*types.Signature)
		if ok && sig.Params().Len() > 0 && isStdContext(sig.Params().At(0).Type()) || pauses && hasEffect(typeutil.StaticCallee(u.info, c)) {
			u.advise(c.Pos(), "a side effect in a defer runs every time the run pauses: make it a saved call, which runs once")
		}
		return true
	})
}

// afterFailure are the statements under n that run only after a panic or an
// error: a park is neither, so they never run on one. They stand in an if on a
// value that is not nil, or after an if that returned when it was nil, where
// the value is an error or what recover gave.
func (u *unit) afterFailure(n ast.Node) map[ast.Node]bool {
	out := map[ast.Node]bool{}
	ast.Inspect(n, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.IfStmt:
			if u.failure(n.Cond, token.NEQ) {
				out[n.Body] = true
			}
		case *ast.BlockStmt:
			for i, s := range n.List {
				f, ok := s.(*ast.IfStmt)
				if !ok || !u.failure(f.Cond, token.EQL) || len(f.Body.List) == 0 {
					continue
				}
				if _, ok := f.Body.List[len(f.Body.List)-1].(*ast.ReturnStmt); ok {
					for _, later := range n.List[i+1:] {
						out[later] = true
					}
				}
			}
		}
		return true
	})
	return out
}

// failure reports whether a condition holds only when (NEQ), or only when not
// (EQL), an error or a recovered value is there.
func (u *unit) failure(cond ast.Expr, op token.Token) bool {
	b, ok := astutil.Unparen(cond).(*ast.BinaryExpr)
	if !ok {
		return false
	}
	if b.Op == token.LAND && op == token.NEQ {
		return u.failure(b.X, op) || u.failure(b.Y, op)
	}
	if b.Op != op || !u.info.Types[b.Y].IsNil() {
		return false
	}
	t := u.info.TypeOf(b.X)
	i, ok := t.Underlying().(*types.Interface)
	return ok && (i.Empty() || types.Identical(t, types.Universe.Lookup("error").Type()))
}

// effects are the functions and methods of the standard library that do
// something outside the program and take no context, by the start of the name.
// What releases a thing the pass took (Close, Rollback, os.Remove) is not
// among them.
var effects = map[string][]string{
	"net/smtp":     {"SendMail"},
	"net/http":     {"Get", "Head", "Post", "Do"},
	"log":          {"Print", "Output", "Fatal", "Panic"},
	"log/slog":     {"Debug", "Info", "Warn", "Error"},
	"fmt":          {"Print"},
	"database/sql": {"Exec"},
	"os/exec":      {"Run", "Start", "Output", "CombinedOutput"},
}

func hasEffect(f *types.Func) bool {
	if f == nil || f.Pkg() == nil {
		return false
	}
	if f.Pkg().Path() == "net/http" { // Header.Get and Request.PostFormValue do nothing outside
		if r := f.Signature().Recv(); r != nil && !strings.HasSuffix(r.Type().String(), "net/http.Client") {
			return false
		}
	}
	return slices.ContainsFunc(effects[f.Pkg().Path()], func(start string) bool { return strings.HasPrefix(f.Name(), start) })
}
