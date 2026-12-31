package gates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The root package stays small. Raising either number is a decision, made in
// the pull request that needs it.
const (
	maxRootFiles = 30  // one job each
	maxRootGo    = 37  // with the tests that need unexported names; every other test is in internal/contracttest
	maxRootNames = 151 // a name comes in when another goes, or with a reason in the review of its change
)

func TestRootStaysSmall(t *testing.T) {
	files, names := exported(t, ".")
	if files > maxRootFiles {
		t.Errorf("the root package has %d files, the limit is %d", files, maxRootFiles)
	}
	if len(names) > maxRootNames {
		t.Errorf("the root package exports %d names, the limit is %d", len(names), maxRootNames)
	}
	all, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) > maxRootGo {
		t.Errorf("the root holds %d .go files with its tests, the limit is %d: a test belongs in internal/contracttest", len(all), maxRootGo)
	}
	t.Logf("%d files, %d with the tests, %d exported names", files, len(all), len(names))
}

// exported counts a package's non-test files and its exported top-level names;
// methods and fields do not count. Every one has a doc comment.
func exported(t *testing.T, dir string) (files int, names []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	add := func(id *ast.Ident, docs ...*ast.CommentGroup) {
		if !id.IsExported() {
			return
		}
		names = append(names, id.Name)
		if !slices.ContainsFunc(docs, func(c *ast.CommentGroup) bool { return c != nil }) {
			t.Errorf("%s has no doc comment", id.Name)
		}
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		files++
		f, err := parser.ParseFile(fset, dir+"/"+e.Name(), nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					add(d.Name, d.Doc)
				} else if d.Name.IsExported() && d.Doc == nil && exportedReceiver(d) {
					t.Errorf("method %s has no doc comment", d.Name.Name)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.TypeSpec:
						add(s.Name, s.Doc, d.Doc, s.Comment)
					case *ast.ValueSpec:
						for _, n := range s.Names {
							add(n, s.Doc, d.Doc, s.Comment)
						}
					}
				}
			}
		}
	}
	return files, names
}

func exportedReceiver(d *ast.FuncDecl) bool {
	x := d.Recv.List[0].Type
	for {
		switch y := x.(type) {
		case *ast.StarExpr:
			x = y.X
		case *ast.IndexExpr:
			x = y.X
		case *ast.IndexListExpr:
			x = y.X
		case *ast.Ident:
			return y.IsExported()
		default:
			return false
		}
	}
}
