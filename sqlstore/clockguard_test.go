package sqlstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// TestStoredTimesComeFromTheTransaction reads the package's code and fails
// on any source of a time other than the transaction's database time
// (sqlTx.now; design 6.5, C2): the process's clock (time.Now), the store's
// estimate of the database's clock (clock.now, clock.latest, clock.dueBy),
// an injected clock read outside clock.go, or the database's time read past
// sqlTx.now (txNow). Each place allowed below says why it stores no time.
func TestStoredTimesComeFromTheTransaction(t *testing.T) {
	allowed := map[string]string{
		"store.go:Open":        "the journal's own clock, read only by journal Deliver and Reset when given no time; Store.Deliver and Backend.Reset always give the transaction's",
		"table.go:writeRow":    "clock.dueBy: whether to notify at commit, never stored",
		"table.go:lockWriteBy": "a wait deadline for SQLite's write lock, a duration",
		"dead.go:endDead":      "how long this claim has worked on dead runs, a duration",
		"claim.go:Claim":       "how long this claim has taken so far, a duration",
		"dead.go:finishOthers": "the time a read asks by; the write judges by the transaction's",
		"flows.go:mark":        "when this process last wrote a node's time, to throttle the next write; kept in memory, never stored",
		"flows.go:due":         "when this process last wrote a node's time, to throttle the next write; kept in memory, never stored",
		"flows.go:renewed":     "when this process last wrote a node's time, to throttle the next write; kept in memory, never stored",
		"flows.go:renewedAt":   "when this process last wrote a node's time, to throttle the next write; kept in memory, never stored",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") || name == "clock.go" { // clock.go is the clock itself
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			where := name + ":" + fn.Name.Name
			if allowed[where] != "" {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					if src := clockSource(sel); src != "" {
						t.Errorf("%s: %s reads %s; a stored time comes from sqlTx.now (design 6.5)", fset.Position(sel.Pos()), where, src)
					}
				}
				return true
			})
		}
	}
}

// clockSource names the clock a selector reads, or "" when it reads none.
func clockSource(sel *ast.SelectorExpr) string {
	name := sel.Sel.Name
	switch x := sel.X.(type) {
	case *ast.Ident:
		if x.Name == "time" && name == "Now" {
			return "time.Now"
		}
	case *ast.SelectorExpr:
		if x.Sel.Name == "clock" && (name == "now" || name == "latest" || name == "dueBy") {
			return "the clock estimate (clock." + name + ")"
		}
		if x.Sel.Name == "fixed" && name == "Now" {
			return "the injected clock"
		}
	}
	if name == "txNow" {
		return "txNow"
	}
	return ""
}
