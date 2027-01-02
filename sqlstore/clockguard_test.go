package sqlstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"strings"
	"testing"
)

// TestStoredTimesComeFromTheTransaction reads the package's code and fails on
// any source of a time other than the transaction's database time (sqlTx.now):
// the process's clock (time.Now), the store's estimate of the database's clock
// (clock.now, clock.latest, clock.dueBy), an injected clock read outside
// clock.go, or the database's time read past sqlTx.now (txNow). Each place
// allowed below says why it stores no time.
func TestStoredTimesComeFromTheTransaction(t *testing.T) {
	allowed := map[string]string{
		"Open":         "the journal's own clock, read only by journal Deliver and Reset when given no time; Store.Deliver and Backend.Reset always give the transaction's",
		"writeRow":     "clock.dueBy: whether to notify at commit, never stored",
		"lockWriteBy":  "a wait deadline for SQLite's write lock, a duration",
		"leave":        "how long a write held SQLite's lock, a duration",
		"letIn":        "when a write began, for that duration; kept in memory, never stored",
		"endsSoon":     "how much of its ctx's time a write has left, a duration",
		"isResting":    "when the gate rests, by the machine's clock that all its processes share; never stored",
		"endDead":      "how long this claim has worked on dead runs, a duration",
		"again":        "how long a write has worked, a duration",
		"allow":        "how much of its ctx's time a write has left, a duration",
		"exec":         "how long a statement took, for its error; a duration",
		"Claim":        "how long this claim has taken so far, a duration",
		"halfUsed":     "how much of its caller's time a read has used, a duration",
		"pruneRuns":    "how long this step of a prune has taken so far, a duration",
		"pruneBuckets": "how much of its ctx's time a prune gives to buckets, a duration",
		"finishOthers": "the time a read asks by; the write judges by the transaction's",
		"lastWrite":    "how long ago this process last wrote a node's row, to throttle the next write; a duration",
		"warnUnread":   "when this process last logged a row it cannot read, to log it no more often; kept in memory, never stored",
		"noteWrite":    "when this process last wrote a node's row, to throttle the next write; kept in memory, never stored",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	gone := maps.Clone(allowed)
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
			where := fn.Name.Name
			delete(gone, where)
			if allowed[where] != "" {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					if src := clockSource(sel); src != "" {
						t.Errorf("%s: %s reads %s; a stored time comes from sqlTx.now", fset.Position(sel.Pos()), where, src)
					}
				}
				return true
			})
		}
	}
	for where := range gone {
		t.Errorf("%s is allowed to read a clock, and no function has that name: take it out of the list or give its new name", where)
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
