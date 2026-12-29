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

func (u *unit) advise(pos token.Pos, msg string) {
	u.report(Finding{Pos: u.fset.Position(pos), Message: msg, Advice: true})
}

func (u *unit) fail(pos token.Pos, msg string) {
	u.report(Finding{Pos: u.fset.Position(pos), Message: msg})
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

// determinism finds decisions between calls on something that is not the input
// or a saved result.
func (u *unit) determinism(body ast.Node) {
	u.flowCode(body, func(n ast.Node, stack []ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			f, _ := typeutil.Callee(u.info, n).(*types.Func)
			if what := changes(f); what != "" {
				u.advise(n.Pos(), "a flow body reads "+what+" ("+f.Pkg().Name()+"."+f.Name()+"), which differs on its next pass: read it inside workflow.Run")
			} else if what, by := u.changesInside(f, map[*types.Func]bool{}); what != "" {
				u.advise(n.Pos(), "a flow body reads "+what+" ("+by+", through "+f.Name()+"), which differs on its next pass: read it inside workflow.Run")
			}
		case *ast.RangeStmt:
			if u.unordered(n.X) && u.makesCall(n.Body) {
				u.advise(n.Pos(), "saved calls made while ranging over a map come in another order on the next pass: sort the keys first")
			}
		case *ast.SelectorExpr: // a clock kept as a value, or a field of a package variable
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
		case *ast.Ident:
			v, ok := u.info.Uses[n].(*types.Var)
			if !ok || v.Pkg() == nil || v.Parent() != v.Pkg().Scope() {
				return true
			}
			if b, ok := v.Type().Underlying().(*types.Basic); ok && b.Kind() != types.Invalid && !assigned(n, stack) {
				u.advise(n.Pos(), "a flow body reads the package variable "+v.Name()+", which may change while a run waits: read it inside workflow.Run, or make it a constant")
			}
		}
		return true
	})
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
	ast.Inspect(fd.Body, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok || what != "" {
			return what == ""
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
				ast.Inspect(r.Body, func(n ast.Node) bool { // it yields while it ranges, and does not sort first
					if y, ok := n.(*ast.CallExpr); ok && u.isYield(y) {
						found = true
					}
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

// goroutines finds saved calls made outside the goroutines a pass starts, and
// branches that use the Ctx of the flow around them.
func (u *unit) goroutines(body ast.Node) {
	raw := func(l *ast.FuncLit, how string) {
		ast.Inspect(l.Body, func(n ast.Node) bool {
			if c, ok := n.(*ast.CallExpr); ok && (u.saved(c) != "" || u.helperCalls(c, map[ast.Node]bool{})) {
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
			if f, _ := typeutil.Callee(u.info, n).(*types.Func); f != nil && f.Pkg() != nil && strings.HasSuffix(f.Pkg().Path(), "sync/errgroup") && (f.Name() == "Go" || f.Name() == "TryGo") {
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

// holdsCtx reports whether a type is a Ctx, or a struct with one in it.
func holdsCtx(t types.Type) bool {
	if p, ok := t.Underlying().(*types.Pointer); ok {
		t = p.Elem()
	}
	if s, ok := t.Underlying().(*types.Struct); ok {
		for i := range s.NumFields() {
			if isCtx(s.Field(i).Type()) {
				return true
			}
		}
	}
	return isCtx(t)
}

// kept finds a Ctx stored where it outlives its pass.
func (u *unit) kept() {
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.StructType:
				for _, fl := range n.Fields.List {
					if t := u.info.TypeOf(fl.Type); t != nil && isCtx(t) && len(fl.Names) > 0 { // embedding wraps one, for a value
						u.advise(fl.Pos(), "a workflow.Ctx in a struct field outlives its pass: pass it as an argument")
					}
				}
			case *ast.GenDecl:
				for _, s := range n.Specs {
					v, ok := s.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, id := range v.Names {
						if o := u.info.Defs[id]; o != nil && o.Parent() == u.pkg.Scope() && holdsCtx(o.Type()) {
							u.advise(id.Pos(), "a workflow.Ctx in a package variable outlives its pass: pass it as an argument")
						}
					}
				}
			}
			return true
		})
	}
}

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
			pauses, onlyFailed := u.makesCall(around), u.afterFailure(n.Call)
			ast.Inspect(n.Call, func(n ast.Node) bool {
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
			return false
		case *ast.BlockStmt:
			u.locks(n.List)
		case *ast.CaseClause:
			u.locks(n.Body)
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

// loops finds calls in a loop that say nothing about the item: an id built
// from a place in a list, or an input that is the same every time round.
func (u *unit) loops(body ast.Node) {
	u.flowCode(body, func(n ast.Node, stack []ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		kind := u.saved(c)
		if kind == "" || kind == "Go" || len(c.Args) < 2 {
			return true
		}
		var loop ast.Node
		for _, s := range stack {
			switch s.(type) {
			case *ast.ForStmt, *ast.RangeStmt:
				loop = s
			case *ast.FuncLit:
				loop = nil
			}
		}
		if loop == nil {
			return true
		}
		index, counter := u.places(loop)
		if v := u.uses(c.Args[1], index); v != "" {
			u.advise(c.Args[1].Pos(), "the id is built from "+v+", a place in a list: an id names the call site, and the item goes in the input")
		} else if v := u.uses(c.Args[1], counter); v != "" && kind != "Run" {
			u.advise(c.Args[1].Pos(), "the id is built from the loop counter "+v+": an id names the call site, and the turn goes in the input")
		}
		if (kind == "Do" || kind == "Call" || kind == "Spawn") && len(c.Args) > 3 && !u.fromLoop(c.Args[3], loop) {
			u.advise(c.Args[3].Pos(), "the input is the same every time round the loop, so two items share one identity: put the item's id in it")
		}
		return true
	})
}

// places are a loop's index over a list, and its counters.
func (u *unit) places(loop ast.Node) (index, counter map[types.Object]bool) {
	index, counter = map[types.Object]bool{}, map[types.Object]bool{}
	switch l := loop.(type) {
	case *ast.RangeStmt:
		id, ok := l.Key.(*ast.Ident)
		if !ok {
			break
		}
		switch u.info.TypeOf(l.X).Underlying().(type) {
		case *types.Slice, *types.Array, *types.Pointer:
			index[u.object(id)] = true
		case *types.Basic: // range over an integer, or a string
			counter[u.object(id)] = true
		}
	case *ast.ForStmt:
		if a, ok := l.Init.(*ast.AssignStmt); ok {
			for _, x := range a.Lhs {
				if id, ok := x.(*ast.Ident); ok {
					counter[u.object(id)] = true
				}
			}
		}
	}
	return index, counter
}

func (u *unit) object(id *ast.Ident) types.Object {
	if o := u.info.Defs[id]; o != nil {
		return o
	}
	return u.info.Uses[id]
}

// uses returns the name of the first of vars that e reads.
func (u *unit) uses(e ast.Expr, vars map[types.Object]bool) string {
	name := ""
	ast.Inspect(e, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && name == "" && vars[u.info.Uses[id]] {
			name = id.Name
		}
		return name == ""
	})
	return name
}

// fromLoop reports whether e reads anything the loop declares or assigns.
func (u *unit) fromLoop(e ast.Expr, loop ast.Node) bool {
	changed := map[types.Object]bool{}
	ast.Inspect(loop, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.Ident:
			if o := u.info.Defs[n]; o != nil {
				changed[o] = true
			}
		case *ast.AssignStmt:
			for _, l := range n.Lhs {
				if id := rootIdent(l); id != nil {
					changed[u.object(id)] = true
				}
			}
		case *ast.IncDecStmt:
			if id := rootIdent(n.X); id != nil {
				changed[u.object(id)] = true
			}
		}
		return true
	})
	return u.uses(e, changed) != ""
}

// rootIdent is the variable an assignment changes: x of x, x.f and x[i].
func rootIdent(e ast.Expr) *ast.Ident {
	for {
		switch x := astutil.Unparen(e).(type) {
		case *ast.Ident:
			return x
		case *ast.SelectorExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		case *ast.StarExpr:
			e = x.X
		default:
			return nil
		}
	}
}

// jobs finds a JobRetry on a body that makes a saved call, where it ends.
func (u *unit) jobs() {
	for _, d := range u.flows {
		if !d.jobRetry || d.body == nil {
			continue
		}
		for _, n := range u.reach(d.body) {
			ast.Inspect(n, func(n ast.Node) bool {
				c, ok := n.(*ast.CallExpr)
				if k := ""; ok {
					if k = u.saved(c); k != "" && k != "Event" {
						u.advise(c.Pos(), "flow "+d.name+" has JobRetry and makes a saved call: from the first one on, the body is never retried as a whole: use Retry on the calls")
						return false
					}
				}
				return true
			})
		}
	}
}
