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
	accept map[int]map[string]bool        // file line: the //workflowvet: marks that cover it
	report func(Finding)
}

// flowDef is one Define or Ref.
type flowDef struct {
	call         *ast.CallExpr
	name         string // "" when it is not a constant
	version      int
	ref          bool
	in, out      types.Type
	body         ast.Node // the function, when it is in this package
	upgrade      int      // UpgradeFrom, 0 without it
	carries      bool     // ContinueFrom
	jobRetry     bool
	retry        ast.Expr // the Retry option, nil without one
	signals      []signalDef
	continues    bool // the body calls ContinueAsNew
	bodyIdentity types.Object
}

type signalDef struct {
	name string
	typ  types.Type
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
	ast.Inspect(body, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok && u.callee(c) == "Run" {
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

// index finds the package's flows, functions and accepted lines.
func (u *unit) index() {
	u.byVar, u.funcs = map[types.Object]*flowDef{}, map[types.Object]*ast.FuncDecl{}
	u.accept = map[int]map[string]bool{}
	for _, f := range u.files {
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
						obj := u.info.Defs[id]
						if obj == nil {
							obj = u.info.Uses[id]
						}
						u.define(obj, v)
					}
				}
			case *ast.CallExpr:
				u.flowOf(n)
			}
			return true
		})
	}
	for _, d := range u.flows {
		if d.body != nil {
			for _, n := range u.reach(d.body) {
				ast.Inspect(n, func(n ast.Node) bool {
					if c, ok := n.(*ast.CallExpr); ok && u.callee(c) == "ContinueAsNew" {
						d.continues = true
					}
					return true
				})
			}
		}
	}
}

// acceptKey is one line of one file.
func acceptKey(file string, line int) int {
	h := line
	for _, c := range file {
		h = h*31 + int(c)
	}
	return h
}

func (u *unit) mark(file string, line int, name string) {
	k := acceptKey(file, line)
	if u.accept[k] == nil {
		u.accept[k] = map[string]bool{}
	}
	u.accept[k][name] = true
}

// accepted reports whether the line of pos carries a mark.
func (u *unit) accepted(pos token.Pos, name string) bool {
	p := u.fset.Position(pos)
	return u.accept[acceptKey(p.Filename, p.Line)][name]
}

// define binds a variable to the flow its value makes, through the methods
// that return a changed copy (LimitBy).
func (u *unit) define(obj types.Object, v ast.Expr) {
	for obj != nil {
		c, ok := astutil.Unparen(v).(*ast.CallExpr)
		if !ok {
			return
		}
		if d := u.flowOf(c); d != nil {
			u.byVar[obj] = d
			return
		}
		sel, ok := astutil.Unparen(c.Fun).(*ast.SelectorExpr)
		if !ok || u.callee(c) != "LimitBy" {
			return
		}
		v = sel.X
	}
}

// flowOf reads a Define or Ref call, once.
func (u *unit) flowOf(c *ast.CallExpr) *flowDef {
	name := u.callee(c)
	if name != "Define" && name != "Ref" {
		return nil
	}
	for _, d := range u.flows {
		if d.call == c {
			return d
		}
	}
	res, ok := types.Unalias(u.info.TypeOf(c)).(*types.Named)
	if !ok || res.TypeArgs().Len() != 2 {
		return nil
	}
	d := &flowDef{call: c, ref: name == "Ref", version: 1, in: res.TypeArgs().At(0), out: res.TypeArgs().At(1)}
	d.name, _ = u.constString(c.Args[0])
	if d.name == "" && !d.ref {
		u.advise(c.Args[0].Pos(), "the check cannot read this flow's name, so nothing is checked about its payload types: give Define a constant")
	}
	opts := c.Args[1:]
	if !d.ref {
		d.body, d.bodyIdentity = u.function(c.Args[1])
		opts = c.Args[2:]
		if d.body == nil {
			u.advise(c.Args[1].Pos(), "the check cannot find the body of this flow, so nothing is checked about its calls: give Define a function or a method of this package")
		}
	}
	for _, o := range opts {
		oc, ok := astutil.Unparen(o).(*ast.CallExpr)
		if !ok || u.callee(oc) == "" {
			u.advise(o.Pos(), "the check cannot read this option, so a version, an upgrade or a signal in it is not checked: write it in the Define")
			continue
		}
		switch u.callee(oc) {
		case "Version":
			if n, ok := u.constInt(oc.Args[0]); ok {
				d.version = n
			} else {
				u.advise(oc.Args[0].Pos(), "the check cannot read this version, so it takes the flow for version 1: give Version a constant")
			}
		case "UpgradeFrom":
			if n, ok := u.constInt(oc.Args[0]); ok {
				d.upgrade = n
			} else {
				d.upgrade = 1
				u.advise(oc.Args[0].Pos(), "the check cannot read this version, so it compares with every older one: give UpgradeFrom a constant")
			}
		case "ContinueFrom":
			d.carries = true
		case "JobRetry":
			d.jobRetry = true
		case "Retry":
			d.retry = oc
		case "Accepts":
			for _, s := range oc.Args {
				if sd, ok := u.signal(s); ok {
					d.signals = append(d.signals, sd)
				}
			}
		}
	}
	u.flows = append(u.flows, d)
	return d
}

// function finds the body a Define was given: a literal, or a function of the
// package.
func (u *unit) function(e ast.Expr) (ast.Node, types.Object) {
	switch e := astutil.Unparen(e).(type) {
	case *ast.FuncLit:
		return e.Body, nil
	case *ast.Ident:
		obj := u.info.Uses[e]
		if fd := u.funcs[obj]; fd != nil && fd.Body != nil {
			return fd.Body, obj
		}
	case *ast.SelectorExpr: // a method of a value
		if obj := u.method(e); obj != nil {
			if fd := u.funcs[obj]; fd != nil && fd.Body != nil {
				return fd.Body, obj
			}
		}
	case *ast.CallExpr: // a function or method that returns the body
		var obj types.Object
		switch f := astutil.Unparen(e.Fun).(type) {
		case *ast.Ident:
			obj = u.info.Uses[f]
		case *ast.SelectorExpr:
			obj = u.method(f)
		}
		if fd := u.funcs[obj]; fd != nil && fd.Body != nil {
			return fd.Body, obj
		}
	}
	return nil, nil
}

// method is the function a selector names, as it was declared.
func (u *unit) method(e *ast.SelectorExpr) types.Object {
	if f, ok := u.info.Uses[e.Sel].(*types.Func); ok {
		return f.Origin()
	}
	return nil
}

// signal reads a signal expression: its payload type, and its name when the
// variable is made with a constant one in this package.
func (u *unit) signal(e ast.Expr) (signalDef, bool) {
	n, ok := types.Unalias(u.info.TypeOf(e)).(*types.Named)
	if !ok || n.Obj().Name() != "Signal" || n.TypeArgs().Len() != 1 {
		return signalDef{}, false
	}
	s := signalDef{name: types.ExprString(e), typ: n.TypeArgs().At(0)}
	var obj types.Object
	switch x := astutil.Unparen(e).(type) {
	case *ast.Ident:
		obj = u.info.Uses[x]
	case *ast.SelectorExpr:
		obj = u.info.Uses[x.Sel]
	}
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			v, ok := n.(*ast.ValueSpec)
			if !ok {
				return true
			}
			for i, id := range v.Names {
				if i >= len(v.Values) || u.info.Defs[id] != obj || obj == nil {
					continue
				}
				ast.Inspect(v.Values[i], func(n ast.Node) bool {
					if c, ok := n.(*ast.CallExpr); ok && u.callee(c) == "NewSignal" {
						if name, ok := u.constString(c.Args[0]); ok {
							s.name = name
						}
					}
					return true
				})
			}
			return true
		})
	}
	return s, true
}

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

// flowNamed resolves the flow a Call, Spawn or Schedule names. A flow of
// another package keeps its variable's name.
func (u *unit) flowNamed(e ast.Expr) (*flowDef, string) {
	switch x := astutil.Unparen(e).(type) {
	case *ast.Ident:
		obj := u.info.Uses[x]
		if d := u.byVar[obj]; d != nil {
			return d, d.name
		}
		return nil, x.Name
	case *ast.SelectorExpr:
		return nil, types.ExprString(x)
	case *ast.CallExpr:
		if d := u.flowOf(x); d != nil {
			return d, d.name
		}
	}
	return nil, types.ExprString(e)
}
