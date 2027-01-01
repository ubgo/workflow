package workflowvet

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/ast/astutil"
	"golang.org/x/tools/go/types/typeutil"
)

const library = "github.com/ubgo/workflow"

// unit is one package under check.
type unit struct {
	fset  *token.FileSet
	files []*ast.File
	pkg   *types.Package
	info  *types.Info
	mod   string // the module's path

	flows  []*flowDef
	byVar  map[types.Object]*flowDef      // package variables that hold a flow
	funcs  map[types.Object]*ast.FuncDecl // functions and methods of the package
	accept map[sourceLine]map[string]bool // file line: the //workflowvet: marks that cover it
	report func(Finding)

	optionVars map[types.Object]ast.Expr // what the variables hold that are an option, see optionValue
	unread     map[types.Object]bool     // what unreadOption has named
	advised    map[Finding]bool          // two flows with one option have one advice about it
}

// index finds the package's flows, functions and accepted lines.
func (u *unit) index() {
	u.byVar, u.funcs = map[types.Object]*flowDef{}, map[types.Object]*ast.FuncDecl{}
	u.accept = map[sourceLine]map[string]bool{}
	for _, f := range u.files {
		u.marks(f)
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok {
				u.funcs[u.info.Defs[fd.Name]] = fd
			}
		}
	}
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.ValueSpec:
				for i, v := range n.Values {
					if i < len(n.Names) {
						u.define(u.info.Defs[n.Names[i]], v)
					}
				}
			case *ast.AssignStmt:
				for i, v := range n.Rhs {
					if id, ok := n.Lhs[min(i, len(n.Lhs)-1)].(*ast.Ident); ok && len(n.Lhs) == len(n.Rhs) {
						u.define(u.object(id), v)
					}
				}
			case *ast.CallExpr:
				u.flowOf(n)
			}
			return true
		})
	}
	for _, d := range u.flows {
		if d.body == nil {
			continue
		}
		for _, n := range u.reach(d.body) {
			eachCall(n, func(c *ast.CallExpr) bool {
				d.continues = d.continues || u.callee(c) == "ContinueAsNew"
				return true
			})
		}
	}
}

// marks reads the //workflowvet: comments of a file.
func (u *unit) marks(f *ast.File) {
	for _, g := range f.Comments {
		for _, c := range g.List {
			mark, ok := strings.CutPrefix(c.Text, "//workflowvet:")
			if !ok {
				continue
			}
			name, _, _ := strings.Cut(mark, " ")
			p := u.fset.Position(c.Pos())
			u.mark(p.Filename, p.Line, name)
			u.mark(p.Filename, p.Line+1, name) // on its own line, it covers the next one
		}
	}
}

// sourceLine is one line of one file.
type sourceLine struct {
	file string
	line int
}

func (u *unit) mark(file string, line int, name string) {
	k := sourceLine{file, line}
	if u.accept[k] == nil {
		u.accept[k] = map[string]bool{}
	}
	u.accept[k][name] = true
}

// accepted reports whether the line of pos carries a mark.
func (u *unit) accepted(pos token.Pos, name string) bool {
	p := u.fset.Position(pos)
	return u.accept[sourceLine{p.Filename, p.Line}][name]
}

func (u *unit) advise(pos token.Pos, msg string) {
	f := Finding{Pos: u.fset.Position(pos), Message: msg, Advice: true}
	if u.advised[f] {
		return
	}
	if u.advised == nil {
		u.advised = map[Finding]bool{}
	}
	u.advised[f] = true
	u.report(f)
}

func (u *unit) fail(pos token.Pos, msg string) {
	u.report(Finding{Pos: u.fset.Position(pos), Message: msg})
}

// callee is the name of the library function a call calls, "" for any other.
func (u *unit) callee(call *ast.CallExpr) string {
	f, _ := typeutil.Callee(u.info, call).(*types.Func)
	if f == nil || f.Pkg() == nil || f.Pkg().Path() != library {
		return ""
	}
	return f.Name()
}

// savedCalls are the functions that make a saved call, and where each has its
// id. Go has none.
var savedCalls = map[string]bool{"Do": true, "Run": true, "Call": true, "Spawn": true, "Sleep": true, "Wait": true, "Select": true, "Event": true, "Go": true}

func (u *unit) saved(call *ast.CallExpr) string {
	if n := u.callee(call); savedCalls[n] {
		return n
	}
	return ""
}

// isCtx reports whether t is workflow.Ctx.
func isCtx(t types.Type) bool {
	n, ok := types.Unalias(t).(*types.Named)
	return ok && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == library && n.Obj().Name() == "Ctx"
}

// isStdContext reports whether t is context.Context.
func isStdContext(t types.Type) bool {
	n, ok := types.Unalias(t).(*types.Named)
	return ok && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == "context" && n.Obj().Name() == "Context"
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

func basic(t types.Type) bool {
	_, ok := t.Underlying().(*types.Basic)
	return ok
}

// takesCtx reports whether a function has a workflow.Ctx parameter: it is flow
// code.
func (u *unit) takesCtx(ft *ast.FuncType) bool {
	for _, f := range ft.Params.List {
		if t := u.info.TypeOf(f.Type); t != nil && isCtx(t) {
			return true
		}
	}
	return false
}

// eachCall calls fn for each call under n. It goes into a call only when fn
// says so.
func eachCall(n ast.Node, fn func(*ast.CallExpr) bool) {
	ast.Inspect(n, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		return !ok || fn(c)
	})
}

// flowFuncs calls fn for every function that is flow code and not inside
// another one.
func (u *unit) flowFuncs(fn func(node ast.Node, body *ast.BlockStmt)) {
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.FuncDecl:
				if n.Body != nil && u.takesCtx(n.Type) {
					fn(n, n.Body)
					return false
				}
			case *ast.FuncLit:
				if u.takesCtx(n.Type) {
					fn(n, n.Body)
					return false
				}
			}
			return true
		})
	}
}

// runLiterals are the function literals Run executes under body: code
// that may read the clock.
func (u *unit) runLiterals(body ast.Node) map[*ast.FuncLit]bool {
	out := map[*ast.FuncLit]bool{}
	eachCall(body, func(c *ast.CallExpr) bool {
		if u.callee(c) == "Run" {
			for _, a := range c.Args {
				if l, ok := astutil.Unparen(a).(*ast.FuncLit); ok {
					out[l] = true
				}
			}
		}
		return true
	})
	return out
}

// flowCode walks a flow function without the functions Run executes.
func (u *unit) flowCode(body ast.Node, fn func(n ast.Node, stack []ast.Node) bool) {
	skip := u.runLiterals(body)
	var stack []ast.Node
	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if l, ok := n.(*ast.FuncLit); ok && skip[l] {
			return false
		}
		if !fn(n, stack) {
			return false
		}
		stack = append(stack, n)
		return true
	})
}

// constString is an expression's constant string value.
func (u *unit) constString(e ast.Expr) (string, bool) {
	tv, ok := u.info.Types[e]
	if !ok || tv.Value == nil || tv.Value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(tv.Value), true
}

func (u *unit) constInt(e ast.Expr) (int, bool) {
	tv, ok := u.info.Types[e]
	if !ok || tv.Value == nil {
		return 0, false
	}
	n, exact := constant.Int64Val(constant.ToInt(tv.Value))
	return int(n), exact
}

// idText is a call's id: its value, or its source text when it is built.
func (u *unit) idText(e ast.Expr) string {
	if s, ok := u.constString(e); ok {
		return s
	}
	return types.ExprString(e)
}

func (u *unit) object(id *ast.Ident) types.Object {
	if o := u.info.Defs[id]; o != nil {
		return o
	}
	return u.info.Uses[id]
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

// method is the function a selector names, as it was declared.
func (u *unit) method(e *ast.SelectorExpr) types.Object {
	if f, ok := u.info.Uses[e.Sel].(*types.Func); ok {
		return f.Origin()
	}
	return nil
}
