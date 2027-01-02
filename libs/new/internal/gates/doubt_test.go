package gates

import (
	"go/ast"
	"go/token"
	"strings"
	"testing"
)

// doubtReaders are the two functions of journal that read Stand.UndoBegan: one for every text
// that names a thing, one for the list of its states.
var doubtReaders = map[string]bool{"doubt": true, "state": true}

// A text that says by a rule of its own whether something may be back leaves out a doubt that
// the others tell, and whoever reads it gives the money back twice. So the words come from
// Stand.doubt and Stand.state alone: nobody else in journal reads what they are made of, or
// makes a Doubt.
func TestADoubtIsReadInOnePlace(t *testing.T) {
	found := map[string]bool{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		if !strings.HasPrefix(name, "journal/") || strings.Count(name, "/") != 1 || strings.HasSuffix(name, "_test.go") {
			return
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			allowed := map[ast.Node]bool{} // a method that is called, and a field that is set
			ast.Inspect(fn, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.CallExpr:
					allowed[n.Fun] = true
				case *ast.AssignStmt:
					for _, to := range n.Lhs {
						allowed[to] = true
					}
				case *ast.SelectorExpr:
					switch {
					case n.Sel.Name != "UndoBegan" || allowed[n]:
					case doubtReaders[fn.Name.Name] && name == "journal/doubt.go":
						found[fn.Name.Name] = true
					default:
						t.Errorf("%s: %s reads UndoBegan: ask Stand.doubt or Stand.state", fset.Position(n.Pos()), fn.Name.Name)
					}
				case *ast.Ident:
					if (n.Name == "DoubtRefund" || n.Name == "DoubtUndo") && name != "journal/doubt.go" {
						t.Errorf("%s: %s names a Doubt by itself: ask Stand.doubt", fset.Position(n.Pos()), fn.Name.Name)
					}
				}
				return true
			})
		}
	})
	for fn := range doubtReaders {
		if !found[fn] {
			t.Errorf("%s does not read UndoBegan any more: take it out of the table", fn)
		}
	}
}
