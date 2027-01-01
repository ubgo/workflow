package workflowvet

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/ast/astutil"
)

// option reads one option of a Define or a Ref into its flow, or a slice of them. use is what
// stands in the Define, and e is that too, or what the variable there was set to.
func (u *unit) option(d *flowDef, use, e ast.Expr) {
	e = astutil.Unparen(e)
	switch x := e.(type) {
	case *ast.CallExpr:
		if u.callee(x) != "" {
			u.optionCall(d, use, x)
			return
		}
		if u.isAppend(x) {
			for _, a := range x.Args {
				u.option(d, use, a)
			}
			return
		}
	case *ast.CompositeLit:
		for _, v := range x.Elts {
			if kv, ok := v.(*ast.KeyValueExpr); ok {
				v = kv.Value
			}
			u.option(d, use, v)
		}
		return
	case *ast.Ident:
		if v := u.optionValue(x); v != nil {
			u.option(d, use, v)
			return
		}
	}
	switch optionType(u.info.TypeOf(e)) { // its type alone says what it is
	case "RetryOption":
		d.retry = use
	case "TimeoutOption":
		d.timeout = use
	case "QueueOption":
	default:
		u.unreadOption(use, e)
	}
}

// optionCall reads an option made by a function of the library.
func (u *unit) optionCall(d *flowDef, use ast.Expr, c *ast.CallExpr) {
	switch u.callee(c) {
	case "Version":
		if n, ok := u.constInt(c.Args[0]); ok {
			d.version = n
		} else {
			u.advise(c.Args[0].Pos(), "the check cannot read this version, so it takes the flow for version 1: give Version a constant")
		}
	case "UpgradeFrom":
		if n, ok := u.constInt(c.Args[0]); ok {
			d.upgrade = n
		} else {
			d.upgrade = 1
			u.advise(c.Args[0].Pos(), "the check cannot read this version, so it compares with every older one: give UpgradeFrom a constant")
		}
	case "ContinueFrom":
		d.carries = true
	case "JobRetry":
		d.jobRetry = true
	case "Retry":
		d.retry = use
	case "Timeout":
		d.timeout = use
	case "Accepts":
		for _, s := range c.Args {
			if sd, ok := u.signal(s); ok {
				d.signals = append(d.signals, sd)
			}
		}
	}
}

// unreadOption says that e, which use is or leads to, cannot be read: once for each variable and
// function, however many flows use it.
func (u *unit) unreadOption(use, e ast.Expr) {
	what, obj := "this option", types.Object(nil)
	if c, ok := e.(*ast.CallExpr); ok {
		if obj = u.named(astutil.Unparen(c.Fun)); obj != nil {
			what = "what " + obj.Name() + " returns, here and wherever it is used"
		}
	} else if obj = u.named(e); obj != nil {
		what = "the option " + obj.Name() + ", here and wherever it is used"
	}
	if obj != nil {
		if u.unread[obj] {
			return
		}
		if u.unread == nil {
			u.unread = map[types.Object]bool{}
		}
		u.unread[obj] = true
	}
	u.advise(use.Pos(), "the check cannot read "+what+", so a version, an upgrade or a signal in it is not checked: "+
		"write it in the Define, or in a variable of this package that is set once")
}

// named is the variable, field or function that an expression names, or nil.
func (u *unit) named(e ast.Expr) types.Object {
	switch x := e.(type) {
	case *ast.Ident:
		return u.info.Uses[x]
	case *ast.SelectorExpr:
		return u.info.Uses[x.Sel]
	}
	return nil
}

// optionValue is what a variable of the package holds, an option or a slice of them, when it is
// set once and nothing changes it, else nil.
func (u *unit) optionValue(id *ast.Ident) ast.Expr {
	if u.optionVars == nil {
		u.optionVars = u.setOnce(func(v ast.Expr) bool { return optionType(u.info.TypeOf(v)) != "" })
		for obj := range u.sharedSlices() {
			delete(u.optionVars, obj)
		}
	}
	return u.optionVars[u.info.Uses[id]]
}

// sharedSlices are the variables with a slice of options that other code gets too, which may put
// another option into it. A Define and an append only read it.
func (u *unit) sharedSlices() map[types.Object]bool {
	reads, out := map[*ast.Ident]bool{}, map[types.Object]bool{}
	for _, f := range u.files {
		eachCall(f, func(c *ast.CallExpr) bool {
			if k := u.callee(c); k == "Define" || k == "Ref" || u.isAppend(c) {
				for _, a := range c.Args {
					if id, ok := astutil.Unparen(a).(*ast.Ident); ok {
						reads[id] = true
					}
				}
			}
			return true
		})
	}
	for id, obj := range u.info.Uses {
		if _, slice := obj.Type().Underlying().(*types.Slice); slice && !reads[id] {
			out[obj] = true
		}
	}
	return out
}

func (u *unit) isAppend(c *ast.CallExpr) bool {
	id, ok := astutil.Unparen(c.Fun).(*ast.Ident)
	if !ok {
		return false
	}
	b, ok := u.info.Uses[id].(*types.Builtin)
	return ok && b.Name() == "append"
}

// optionType is the name of the library's type of an option, or of the elements of a slice, "" for any other type.
func optionType(t types.Type) string {
	if t == nil {
		return ""
	}
	if s, ok := t.Underlying().(*types.Slice); ok {
		t = s.Elem()
	}
	n, ok := types.Unalias(t).(*types.Named)
	if !ok || n.Obj().Pkg() == nil || n.Obj().Pkg().Path() != library {
		return ""
	}
	switch name := n.Obj().Name(); name {
	case "DefineOption", "RetryOption", "TimeoutOption", "QueueOption":
		return name
	}
	return ""
}
