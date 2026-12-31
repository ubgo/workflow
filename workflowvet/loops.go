package workflowvet

import (
	"go/ast"
	"go/types"
)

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
			why := "so two items share one identity: put the item's id in it"
			if kind == "Do" {
				why = "yet each round is a request of its own with a new key: to try a failed call again use Retry, which keeps the key; for several items put the item's id in the input"
			}
			u.advise(c.Args[3].Pos(), "the input is the same every time round the loop, "+why)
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
