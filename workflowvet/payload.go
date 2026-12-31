package workflowvet

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/ast/astutil"
)

// payload is one type a flow writes or decodes.
type payload struct {
	key payloadKey // of the first place that writes it
	pos token.Pos
	typ types.Type
	// input says the type reaches a call's input, whose saved bytes must not
	// change: a field added to it needs a tag that leaves its zero out.
	input bool
	built bool // its call's id is an expression, and the key holds its text
}

// payloads lists every payload type of the package's flows: each version's
// input and output, the signals it accepts, each call's result, and each
// input a call, a child or a schedule is given. The calls of a function that no
// flow of the package reaches are kept under the function's name: a flow of
// another package may call it.
func (u *unit) payloads() []payload {
	l := &payloadList{unit: u, reached: map[ast.Node]bool{}}
	for _, d := range u.flows {
		l.flow(d)
	}
	l.helpers()
	l.schedules()
	return l.out
}

// payloadList is the list payloads makes.
type payloadList struct {
	*unit
	out     []payload
	reached map[ast.Node]bool // the functions some flow of the package calls
}

func (l *payloadList) add(key payloadKey, pos token.Pos, t types.Type, input bool) {
	if t != nil {
		l.out = append(l.out, payload{key: key, pos: pos, typ: t, input: input})
	}
}

// flow lists what one version of a flow takes, returns and accepts, and its
// calls.
func (l *payloadList) flow(d *flowDef) {
	if d.name == "" || d.ref {
		if d.body != nil {
			for _, b := range l.reach(d.body) {
				l.reached[b] = true // said once, at the Define
			}
		}
		return
	}
	who := d.owner()
	l.add(who.inputKey(), d.call.Pos(), d.in, false)
	l.add(payloadKey{owner: who, role: roleOut}, d.call.Pos(), d.out, false)
	for _, s := range d.signals {
		l.add(payloadKey{owner: who, role: roleSignal, id: s.name}, d.call.Pos(), s.typ, false)
	}
	if d.body == nil {
		return
	}
	for _, b := range l.reach(d.body) {
		l.calls(who, b)
	}
}

// calls lists what the calls in one function are given and give back.
func (l *payloadList) calls(who owner, b ast.Node) {
	l.reached[b] = true
	fed := l.feeding(b)
	eachCall(b, func(c *ast.CallExpr) bool {
		if len(c.Args) < 2 {
			return true
		}
		from := len(l.out)
		switch l.saved(c) {
		case "Do":
			id := l.idText(c.Args[1])
			l.add(payloadKey{owner: who, role: roleInput, id: id}, c.Args[3].Pos(), l.info.TypeOf(c.Args[3]), true)
			l.add(payloadKey{owner: who, role: roleResult, id: id}, c.Pos(), first(l.info.TypeOf(c)), fed[c])
		case "Run":
			l.add(payloadKey{owner: who, role: roleResult, id: l.idText(c.Args[1])}, c.Pos(), first(l.info.TypeOf(c)), fed[c])
		case "Call", "Spawn":
			id := l.idText(c.Args[1])
			if in, res, ok := flowTypes(l.info.TypeOf(c.Args[2])); ok {
				l.add(payloadKey{owner: who, role: roleChildInput, id: id}, c.Args[2].Pos(), in, true)
				l.add(payloadKey{owner: who, role: roleChildResult, id: id}, c.Args[2].Pos(), res, fed[c])
			}
		}
		_, constant := l.constString(c.Args[1])
		for i := range l.out[from:] { // what this call listed
			l.out[from+i].built = !constant
		}
		return true
	})
}

// helpers lists the calls of the functions no flow reached, so it comes after
// every flow: they are helpers and bodies for flows of other packages.
func (l *payloadList) helpers() {
	for _, f := range l.files {
		for _, dl := range f.Decls {
			if fd, ok := dl.(*ast.FuncDecl); ok && fd.Body != nil && l.takesCtx(fd.Type) && !l.reached[fd.Body] {
				l.calls(parseOwner("func "+funcName(fd)), fd.Body)
			}
		}
	}
}

// schedules lists the inputs the package's schedules start their flows with.
func (l *payloadList) schedules() {
	for _, f := range l.files {
		eachCall(f, func(c *ast.CallExpr) bool {
			if l.callee(c) != "Schedule" {
				return true
			}
			_, flow := l.flowNamed(c.Args[0])
			name, constant := l.constString(c.Args[1])
			if in, _, ok := flowTypes(l.info.TypeOf(c.Args[0])); ok && constant && flow != "" {
				l.add(payloadKey{owner: owner{flow: flow}, role: roleSchedule, id: name}, c.Pos(), in, false)
			}
			return true
		})
	}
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
	from := u.resultVars(body)
	out := map[*ast.CallExpr]bool{}
	eachCall(body, func(c *ast.CallExpr) bool {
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

// resultVars are the variables that hold a saved call's result, each with its call.
func (u *unit) resultVars(body ast.Node) map[types.Object]*ast.CallExpr {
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
	return from
}
