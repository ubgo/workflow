package gates

import (
	"go/ast"
	"go/token"
	"strings"
	"testing"
)

// requestReaders are the functions that compare the request of two calls, each with the
// reason why the request alone is enough there, or what it compares beside it. The same
// request sent by another action may be another provider, which never saw the key: whoever
// takes the two for one may pay twice, or tell that a refund was made that was not.
var requestReaders = map[string]string{
	"match.go isMadeBy":                   "compares the action too, and whether the key is sent",
	"match.go whyNotMade":                 "says that the action is another one",
	"attempt.go olderWork":                "compares the action too",
	"attempt.go howItStood":               "names the action too",
	"attempt.go isAnswered":               "compares the action too, and whether the older one had a key",
	"history.go asksAnew":                 "one record before and after a write",
	"journal/compensation.go isUnsentFor": "never sure, so a person looks whatever the action was",
	"journal/compensation.go isToldBy":    "compares the action too, and whether the older one had a key",
	"journal/forward.go asksFor":          "a child, whose flow is in its request",
	"journal/forward.go owed":             "compares the action too",
	"journal/plan.go newKeys":             "refuses NextKey for what any action gave back, or may have",
	"journal/plan.go childrenOf":          "a child, whose flow is in its request",
	"journal/plannotes.go tellsEarlier":   "a line for a person on what NextKey names, whoever sent it",
	"journal/plan.go standIn":             "what NextKey names, whoever sent it",
	"journal/plannotes.go asking":         "a line for a person on what NextKey names, whoever sent it",
	"journal/stands.go isAskedFor":        "NextKey gives the request a new key, whoever sent it",
	"journal/undone.go checkUndone":       "a call that an undo gives back, by the identity undo wrote down, and every call with it has to run again",
	"journal/undone.go nameAt":            "what NextKey names, whoever sent it",
}

// TestEveryReaderOfARequestWasLookedAt: a new comparison of requests needs a look at what
// the action means there, and a line in the table.
func TestEveryReaderOfARequestWasLookedAt(t *testing.T) {
	found := map[string]bool{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		core := !strings.Contains(name, "/") || strings.HasPrefix(name, "journal/") && strings.Count(name, "/") == 1 || strings.HasPrefix(name, "undo/")
		if !core || strings.HasSuffix(name, "_test.go") {
			return
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				b, ok := n.(*ast.BinaryExpr)
				if !ok || b.Op != token.EQL && b.Op != token.NEQ || !isRequest(b.X) && !isRequest(b.Y) || isLiteral(b.X) || isLiteral(b.Y) {
					return true
				}
				at := name + " " + fn.Name.Name
				if found[at] = true; requestReaders[at] == "" {
					t.Errorf("%s: %s compares requests, and the table of this test does not know why that is enough", fset.Position(b.Pos()), fn.Name.Name)
				}
				return true
			})
		}
	})
	for at := range requestReaders {
		if !found[at] {
			t.Errorf("%s compares no requests any more: take it out of the table", at)
		}
	}
}

// isRequest reports whether e reads a field called Request.
func isRequest(e ast.Expr) bool {
	s, ok := e.(*ast.SelectorExpr)
	return ok && s.Sel.Name == "Request"
}

func isLiteral(e ast.Expr) bool {
	_, ok := e.(*ast.BasicLit)
	return ok
}
