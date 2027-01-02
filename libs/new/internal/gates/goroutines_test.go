package gates

import (
	"go/ast"
	"go/token"
	"path"
	"strings"
	"testing"
)

// goroutines are the goroutines that the library starts, by file, each with a reason why
// a panic of the app's code does not end the process there. A new one needs a look: what
// code of the app does it run, and who recovers? Then raise the number here.
var goroutines = map[string]int{
	"attempt.go":                  1, // exec recovers
	"branch.go":                   3, // the branch recovers; watchStall runs no code of the app
	"clock/wake.go":               1, // looks at the clock alone
	"engine/guard.go":             1, // apart raises it at the caller
	"engine/housekeep.go":         1, // lives
	"engine/idle.go":              1, // guard
	"engine/lease.go":             2, // lives; guard
	"engine/loop.go":              1, // lives
	"engine/pass.go":              1, // runs no code of the app
	"engine/schedule.go":          1, // guard
	"inline_pass.go":              1, // runs no code of the app
	"internal/hostkit/keptlog.go": 1, // apart drops it
	"pass.go":                     2, // root recovers; the other only waits
	"sentry/event.go":             1, // recovers
	"sentry/reporter.go":          1, // send recovers
	"sqlstore/outbox/deliver.go":  1, // guard recovers
	"sqlstore/outbox/relay.go":    1, // guard
}

// TestEveryGoroutineWasLookedAt: a panic in a goroutine that nobody recovers ends the
// process, with all its workers.
func TestEveryGoroutineWasLookedAt(t *testing.T) {
	found := map[string]int{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		if !library(name) || strings.HasSuffix(path.Dir(name), "test") { // a suite may end its own test binary
			return
		}
		ast.Inspect(f, func(n ast.Node) bool {
			starts := false
			switch n := n.(type) {
			case *ast.GoStmt:
				starts = true
			case *ast.CallExpr:
				s, ok := n.Fun.(*ast.SelectorExpr)
				_, lit := firstArg(n).(*ast.FuncLit)
				starts = ok && s.Sel.Name == "Go" && len(n.Args) == 1 && lit
			}
			if starts {
				if found[name]++; found[name] > goroutines[name] {
					t.Errorf("%s starts a goroutine that the table of this test does not know", fset.Position(n.Pos()))
				}
			}
			return true
		})
	})
	for name, n := range goroutines {
		if found[name] < n {
			t.Errorf("%s starts %d goroutines and the table says %d: lower it", name, found[name], n)
		}
	}
}

// firstArg is the first argument of a call, nil for none.
func firstArg(c *ast.CallExpr) ast.Expr {
	if len(c.Args) == 0 {
		return nil
	}
	return c.Args[0]
}
