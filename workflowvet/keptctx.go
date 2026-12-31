package workflowvet

import "go/ast"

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
