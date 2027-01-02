package enginetest

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// The package comment says what is where: each test file stands there once, and no other.
func TestEveryTestFileIsInTheList(t *testing.T) {
	doc, err := parser.ParseFile(token.NewFileSet(), "doc.go", nil, parser.ParseComments|parser.PackageClauseOnly)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]int{}
	for line := range strings.Lines(doc.Doc.Text()) {
		// "\tsubject   names", or the names alone behind the same room
		if row, ok := strings.CutPrefix(line, "\t"); ok {
			_, names, _ := strings.Cut(row, "  ")
			for _, name := range strings.Fields(names) {
				listed[name]++
			}
		}
	}
	files, err := filepath.Glob("*_test.go")
	if err != nil || len(files) < 100 {
		t.Fatalf("%d test files, %v: the search looks in the wrong place", len(files), err)
	}
	for _, f := range files {
		name := strings.TrimSuffix(f, "_test.go")
		if listed[name] != 1 {
			t.Errorf("doc.go lists %s %d times: give it one place, in the line of what it checks", f, listed[name])
		}
		delete(listed, name)
	}
	for name := range listed {
		t.Errorf("doc.go lists %s, and there is no %s_test.go", name, name)
	}
}
