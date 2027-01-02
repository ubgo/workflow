package gates

import (
	"go/ast"
	"go/token"
	"strings"
	"testing"
)

// parentReaders are the functions of journal and undo that read the run above by its id,
// each with what it does when another run has that id by now.
var parentReaders = map[string]string{
	"journal/lease.go Above":           "compares the instance",
	"journal/children.go callerOf":     "compares the instance",
	"journal/childstart.go startChild": "asks for the lease of the pass that makes the call",
}

// A run id may name another run once the first is gone. So whoever wants the run that made
// a call asks View.Above, and does not read it by Parent.Run.
func TestTheRunAboveIsReadInOnePlace(t *testing.T) {
	found := map[string]bool{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		in := strings.HasPrefix(name, "journal/") && strings.Count(name, "/") == 1 || strings.HasPrefix(name, "undo/")
		if !in || strings.HasSuffix(name, "_test.go") {
			return
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || !readsARun(call) {
					return true
				}
				at := name + " " + fn.Name.Name
				if parentReaders[at] == "" {
					t.Errorf("%s: %s reads a run by Parent.Run, which may name another run by now: use View.Above", fset.Position(call.Pos()), fn.Name.Name)
				}
				found[at] = true
				return true
			})
		}
	})
	for at := range parentReaders {
		if !found[at] {
			t.Errorf("%s does not read the run above any more: take it out of the table", at)
		}
	}
}

// readsARun reports whether the call reads a run, by Parent.Run.
func readsARun(call *ast.CallExpr) bool {
	name := ""
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		name = fn.Name
	case *ast.SelectorExpr:
		name = fn.Sel.Name
	}
	if name != "read" && name != "find" && name != "Run" && name != "View" {
		return false
	}
	for _, arg := range call.Args {
		if run, ok := arg.(*ast.SelectorExpr); ok && run.Sel.Name == "Run" {
			if parent, ok := run.X.(*ast.SelectorExpr); ok && parent.Sel.Name == "Parent" {
				return true
			}
		}
	}
	return false
}
