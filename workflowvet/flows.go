package workflowvet

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/ast/astutil"
)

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
		u.option(d, o)
	}
	u.flows = append(u.flows, d)
	return d
}

// option reads one option of a Define or a Ref into its flow.
func (u *unit) option(d *flowDef, o ast.Expr) {
	oc, ok := astutil.Unparen(o).(*ast.CallExpr)
	if !ok || u.callee(oc) == "" {
		u.advise(o.Pos(), "the check cannot read this option, so a version, an upgrade or a signal in it is not checked: write it in the Define")
		return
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

// signal reads a signal expression: its payload type, and its name when the
// variable is made with a constant one in this package.
func (u *unit) signal(e ast.Expr) (signalDef, bool) {
	n, ok := types.Unalias(u.info.TypeOf(e)).(*types.Named)
	if !ok || n.Obj().Name() != "Signal" || n.TypeArgs().Len() != 1 {
		return signalDef{}, false
	}
	s := signalDef{name: types.ExprString(e), typ: n.TypeArgs().At(0)}
	if name, ok := u.signalName(e); ok {
		s.name = name
	}
	return s, true
}

// signalName is the constant name NewSignal gives a package's variable.
func (u *unit) signalName(e ast.Expr) (name string, ok bool) {
	var obj types.Object
	switch x := astutil.Unparen(e).(type) {
	case *ast.Ident:
		obj = u.info.Uses[x]
	case *ast.SelectorExpr:
		obj = u.info.Uses[x.Sel]
	}
	if obj == nil {
		return "", false
	}
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			v, isVar := n.(*ast.ValueSpec)
			if !isVar {
				return true
			}
			for i, value := range v.Values {
				if i >= len(v.Names) || u.info.Defs[v.Names[i]] != obj {
					continue
				}
				eachCall(value, func(c *ast.CallExpr) bool {
					if u.callee(c) == "NewSignal" {
						if text, constant := u.constString(c.Args[0]); constant {
							name, ok = text, true
						}
					}
					return true
				})
			}
			return true
		})
	}
	return name, ok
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

func (d *flowDef) owner() owner { return owner{d.name, d.version} }
