package workflowvet

import (
	"go/ast"
	"go/types"
	"strings"
)

// foreignInputs finds call inputs whose type, or a type inside it, another
// module declares.
func (u *unit) foreignInputs() {
	for _, f := range u.files {
		ast.Inspect(f, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch u.callee(c) {
			case "Do", "Call", "Spawn":
			default:
				return true
			}
			if len(c.Args) < 4 || u.accepted(c.Pos(), "frozen") {
				return true
			}
			if t := u.foreign(u.info.TypeOf(c.Args[3]), map[types.Type]bool{}); t != nil {
				u.fail(c.Args[3].Pos(), "the input holds "+types.TypeString(t, nil)+", which another module declares: an upgrade that adds a field to it stops every waiting run: copy it into a type of your own, or accept it with //workflowvet:frozen")
			}
			return true
		})
	}
}

// foreign returns the first named type inside t that another module declares.
func (u *unit) foreign(t types.Type, seen map[types.Type]bool) types.Type {
	t = types.Unalias(t)
	if t == nil || seen[t] {
		return nil
	}
	seen[t] = true
	if n, ok := t.(*types.Named); ok {
		if p := n.Obj().Pkg(); p != nil && !u.ours(p.Path()) {
			if standard(p.Path()) {
				return nil
			}
			return n
		}
	}
	switch x := t.Underlying().(type) {
	case *types.Pointer:
		return u.foreign(x.Elem(), seen)
	case *types.Slice:
		return u.foreign(x.Elem(), seen)
	case *types.Array:
		return u.foreign(x.Elem(), seen)
	case *types.Map:
		if f := u.foreign(x.Key(), seen); f != nil {
			return f
		}
		return u.foreign(x.Elem(), seen)
	case *types.Struct:
		for i := range x.NumFields() {
			if name, _ := jsonName(x, i); name == "" {
				continue
			}
			if f := u.foreign(x.Field(i).Type(), seen); f != nil {
				return f
			}
		}
	}
	return nil
}

// ours reports whether a package is in the module under check, or is the
// library, whose types the compatibility promise freezes.
func (u *unit) ours(path string) bool {
	return u.mod == "" || path == u.pkg.Path() || path == u.mod || strings.HasPrefix(path, u.mod+"/") || path == library || strings.HasPrefix(path, library+"/")
}

// standard reports whether a package is the standard library's: its first
// element has no dot.
func standard(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
