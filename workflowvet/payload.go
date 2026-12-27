package workflowvet

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/ast/astutil"
)

// payload is one type a flow writes or decodes.
type payload struct {
	key  string // "report v1 in", "order v2 result charge"
	flow string // "report v1"
	pos  token.Pos
	typ  types.Type
	// input says the type reaches a call's input, whose saved bytes must not
	// change: a field added to it needs a tag that leaves its zero out.
	input bool
	built bool // its call's id is an expression, and the key holds its text
}

func versioned(d *flowDef) string { return fmt.Sprintf("%s v%d", d.name, d.version) }

// payloads lists every payload type of the package's flows: each version's
// input and output, the signals it accepts, each call's result, and each
// input a call, a child or a schedule is given. The calls of a function that no
// flow of the package reaches are kept under the function's name: a flow of
// another package may call it.
func (u *unit) payloads() []payload {
	var out []payload
	add := func(flow, role string, pos token.Pos, t types.Type, input bool) {
		if t != nil {
			out = append(out, payload{key: flow + " " + role, flow: flow, pos: pos, typ: t, input: input})
		}
	}
	reached := map[ast.Node]bool{} // the functions some flow of the package calls
	calls := func(who string, b ast.Node) {
		reached[b] = true
		fed := u.feeding(b)
		built := func(id ast.Expr, from int) { // marks what was listed since
			_, constant := u.constString(id)
			for i := range out[from:] {
				out[from+i].built = !constant
			}
		}
		ast.Inspect(b, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok || len(c.Args) < 2 {
				return true
			}
			from := len(out)
			switch u.saved(c) {
			case "Do":
				id := u.idText(c.Args[1])
				add(who, "input "+id, c.Args[3].Pos(), u.info.TypeOf(c.Args[3]), true)
				add(who, "result "+id, c.Pos(), first(u.info.TypeOf(c)), fed[c])
			case "Run":
				add(who, "result "+u.idText(c.Args[1]), c.Pos(), first(u.info.TypeOf(c)), fed[c])
			case "Call", "Spawn":
				id := u.idText(c.Args[1])
				if in, res, ok := flowTypes(u.info.TypeOf(c.Args[2])); ok {
					add(who, "child input "+id, c.Args[2].Pos(), in, true)
					add(who, "child result "+id, c.Args[2].Pos(), res, fed[c])
				}
			}
			built(c.Args[1], from)
			return true
		})
	}
	for _, d := range u.flows {
		if d.name == "" || d.ref {
			if d.body != nil {
				for _, b := range u.reach(d.body) {
					reached[b] = true // said once, at the Define
				}
			}
			continue
		}
		who := versioned(d)
		add(who, "in", d.call.Pos(), d.in, false)
		add(who, "out", d.call.Pos(), d.out, false)
		for _, s := range d.signals {
			add(who, "signal "+s.name, d.call.Pos(), s.typ, false)
		}
		if d.body == nil {
			continue
		}
		for _, b := range u.reach(d.body) {
			calls(who, b)
		}
	}
	for _, f := range u.files { // the rest are helpers and bodies for flows of other packages
		for _, dl := range f.Decls {
			if fd, ok := dl.(*ast.FuncDecl); ok && fd.Body != nil && u.takesCtx(fd.Type) && !reached[fd.Body] {
				calls("func "+funcName(fd), fd.Body)
			}
		}
	}
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok || u.callee(c) != "Schedule" {
				return true
			}
			_, flow := u.flowNamed(c.Args[0])
			name, constant := u.constString(c.Args[1])
			if in, _, ok := flowTypes(u.info.TypeOf(c.Args[0])); ok && constant && flow != "" {
				add(flow, "schedule "+name, c.Pos(), in, false)
			}
			return true
		})
	}
	return out
}

// funcName is a function's name in its package, with a method's type.
func funcName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return fd.Name.Name
	}
	return strings.TrimPrefix(types.ExprString(fd.Recv.List[0].Type), "*") + "." + fd.Name.Name
}

// first is a call's first result.
func first(t types.Type) types.Type {
	if tup, ok := t.(*types.Tuple); ok {
		if tup.Len() == 0 {
			return nil
		}
		return tup.At(0).Type()
	}
	return t
}

// flowTypes are the input and output types of a Flow value.
func flowTypes(t types.Type) (in, out types.Type, ok bool) {
	n, _ := types.Unalias(t).(*types.Named)
	if n == nil || n.Obj().Name() != "Flow" || n.Obj().Pkg() == nil || n.Obj().Pkg().Path() != library || n.TypeArgs().Len() != 2 {
		return nil, nil, false
	}
	return n.TypeArgs().At(0), n.TypeArgs().At(1), true
}

// feeding finds the calls whose result is handed whole to another call's
// input, where a field added to it changes that call's saved bytes.
func (u *unit) feeding(body ast.Node) map[*ast.CallExpr]bool {
	from := map[types.Object]*ast.CallExpr{}
	ast.Inspect(body, func(n ast.Node) bool {
		a, ok := n.(*ast.AssignStmt)
		if !ok || len(a.Rhs) != 1 {
			return true
		}
		c, ok := astutil.Unparen(a.Rhs[0]).(*ast.CallExpr)
		if !ok || u.saved(c) == "" {
			return true
		}
		if id, ok := a.Lhs[0].(*ast.Ident); ok {
			from[u.object(id)] = c
		}
		return true
	})
	out := map[*ast.CallExpr]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch u.saved(c) {
		case "Do", "Call", "Spawn":
			if len(c.Args) < 4 {
				return true
			}
			ast.Inspect(c.Args[3], func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.SelectorExpr: // a field of it, which its new fields do not change
					if _, plain := astutil.Unparen(n.X).(*ast.Ident); plain {
						if _, isField := u.info.Uses[n.Sel].(*types.Var); isField && basic(u.info.TypeOf(n)) {
							return false
						}
					}
				case *ast.Ident:
					if src := from[u.info.Uses[n]]; src != nil {
						out[src] = true
					}
				}
				return true
			})
		}
		return true
	})
	return out
}

func basic(t types.Type) bool {
	_, ok := t.Underlying().(*types.Basic)
	return ok
}
