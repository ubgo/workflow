package gates

import (
	"go/ast"
	"go/token"
	"regexp"
	"strings"
	"testing"
)

var (
	exampleName = regexp.MustCompile(`\bExample(?:[A-Z]\w*|_\w+)\b`)
	oneExample  = regexp.MustCompile(`\b[Tt]he (?:\w+ )?example\b`)
)

// TestExamplesAreNamedInFull: a comment that sends its reader to an example gives the name of
// its function, since "go doc" finds it by that alone.
func TestExamplesAreNamedInFull(t *testing.T) {
	have := map[string]bool{}
	type mention struct {
		at   token.Position
		text string
	}
	var said []mention
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		if strings.HasSuffix(name, "_test.go") {
			for _, d := range f.Decls {
				if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Example") {
					have[fn.Name.Name] = true
				}
			}
			return
		}
		if f.Name.Name == "main" || strings.Contains(name, "internal/") {
			return // nobody outside reads it
		}
		for _, c := range f.Comments {
			said = append(said, mention{fset.Position(c.Pos()), strings.Join(strings.Fields(c.Text()), " ")})
		}
	})
	if len(have) < 50 {
		t.Fatalf("found %d examples: the gate reads the wrong files", len(have))
	}
	for _, m := range said {
		names := exampleName.FindAllString(m.text, -1)
		for _, n := range names {
			if !have[n] {
				t.Errorf("%s: a comment names %s, and there is no such example", m.at, n)
			}
		}
		if s := oneExample.FindString(m.text); s != "" && len(names) == 0 && !strings.Contains(m.text, "engine.Example") {
			t.Errorf("%s: a comment says %q: name its function, as in ExampleEngine_Reset", m.at, s)
		}
	}
}
