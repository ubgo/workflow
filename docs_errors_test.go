package workflow_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestEveryErrorIsOnThePage: docs/reference/errors.md promises every error a
// caller can compare with. A name of the root package stands alone; journal
// and engine give some of those again, as the same value.
func TestEveryErrorIsOnThePage(t *testing.T) {
	page, err := os.ReadFile("docs/reference/errors.md")
	if err != nil {
		t.Fatal(err)
	}
	apart := []string{"legacy", "examples", "bench", "internal", "testdata", "enginetest", "libtest", "x"}
	found := map[string]string{} // the name on the page, and where it is declared
	err = filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case d.IsDir() && p != "." && (slices.Contains(apart, d.Name()) || strings.HasPrefix(d.Name(), ".")):
			return filepath.SkipDir
		case d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go"):
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, name := range errorValues(f) {
			if f.Name.Name != "workflow" {
				name = f.Name.Name + "." + name
			}
			found[name] = p
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(found) < 30 {
		t.Fatalf("only %d errors found: the search looks in the wrong place", len(found))
	}
	for name, where := range found {
		pkg, short, _ := strings.Cut(name, ".")
		if _, root := found[short]; root && (pkg == "journal" || pkg == "engine") {
			continue
		}
		if !strings.Contains(string(page), "| `"+name+"` |") {
			t.Errorf("docs/reference/errors.md has no row for %s (%s)", name, where)
		}
	}
	for line := range strings.Lines(string(page)) {
		if name, ok := strings.CutPrefix(line, "| `"); ok {
			if name, _, _ = strings.Cut(name, "`"); found[name] == "" {
				t.Errorf("docs/reference/errors.md has a row for %s, which is not in the code", name)
			}
		}
	}
}

// errorValues is the exported Err… variables a file declares.
func errorValues(f *ast.File) []string {
	var names []string
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.VAR {
			continue
		}
		for _, s := range g.Specs {
			for _, n := range s.(*ast.ValueSpec).Names {
				if strings.HasPrefix(n.Name, "Err") && n.IsExported() {
					names = append(names, n.Name)
				}
			}
		}
	}
	return names
}
