package gates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// maxPartFiles and maxPartNames bound the engine and each package below it: a
// package has one job, and a file one part of it. What does not fit is the job
// of another package.
const (
	maxPartFiles = 20
	maxPartNames = 80 // exported types, functions, variables and constants
)

// maxMethods is how many exported methods the engine's two big types have. The
// names of a package do not count methods, so without this a type would take
// what no longer fits in its package. A new one that needs only the store is a
// function of a package beside the engine. CheckSends is a method: it needs the
// bodies registered with the engine and its log too. ResumeSchedule is one, so
// that PauseSchedule needs no argument that turns its meaning round. Lacked and
// OpenPayload are: they ask the engine's own codec, as a claim does.
var maxMethods = map[string]int{"Engine": 42, "Worker": 5}

// maxStatements is the longest function of a library package, in statements: a
// long literal or a call with one argument per line costs nothing. A longer one
// is in longFuncs with the reason it is one piece.
const maxStatements = 60

type long struct {
	statements int // its ceiling: it may shrink, not grow
	why        string
}

var longFuncs = map[string]long{}

// sleepsInTests is how many time.Sleep calls the tests of a directory may hold.
// A sleep makes a test slow and, on a loaded machine, wrong: wait for the thing
// itself, or use clock.Fake. The numbers only go down.
var sleepsInTests = map[string]int{
	"sqlstore/enginetest": 11,
}

// ownContexts lists the functions of library packages that make a context of
// their own, and why the caller's does not do.
var ownContexts = map[string]string{
	"..cancelKey":                     "asks the context package, once, what it looks up; ends at once",
	"..cancelState":                   "as cancelKey",
	"cli.Main":                        "is the program",
	"engine.Engine.logf":              "most lines come from a loop or a renewal, which serve no caller",
	"otel.Instrumentation.record":     "an Observed carries no ctx",
	"otel.Instrumentation.runSpan":    "as record: the span is a root",
	"otel.Instrumentation.status":     "as record",
	"sqlstore/outbox.entry.startable": "asks what Start refuses, and starts nothing: the caller's ctx may be that of a call",
	"sqlstore/pgxtx.conn.Begin":       "the driver interface gives it no ctx",
	"workflowtest.Answers":            "an option gets none; it asks how Send encodes a value, and sends nothing",
	"workflowtest.Check":              "a test gives it none; the run ends with the call",
	"workflowtest.ReplayDir":          "as Check",
}

// source calls fn for each Go file of the repository but what the go tool passes over.
func source(t *testing.T, fn func(name string, fset *token.FileSet, f *ast.File)) {
	t.Helper()
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata" || d.Name() == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		fn(filepath.ToSlash(p), fset, f)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// library reports whether the file is code an app runs: no test, no example, no
// benchmark, no suite or tool of the repository's own.
func library(name string) bool {
	dir := path.Dir(name)
	if dir == "." {
		dir = ""
	}
	l, ok := layerOf(dir)
	return ok && l != repository && l != experiments && !strings.HasSuffix(name, "_test.go")
}

// statements counts the statements of a declaration, those of the functions
// inside it too. A block is not one.
func statements(d ast.Decl) (count int) {
	ast.Inspect(d, func(n ast.Node) bool {
		switch n.(type) {
		case *ast.BlockStmt:
		case ast.Stmt:
			count++
		}
		return true
	})
	return count
}

func isFunc(d ast.Decl) bool { _, ok := d.(*ast.FuncDecl); return ok }

// declName is "Name" or "Recv.Name" of a function, and the first name of
// another declaration.
func declName(decl ast.Decl) string {
	d, ok := decl.(*ast.FuncDecl)
	if !ok {
		if v, ok := decl.(*ast.GenDecl).Specs[0].(*ast.ValueSpec); ok {
			return v.Names[0].Name
		}
		return ""
	}
	if d.Recv == nil {
		return d.Name.Name
	}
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
			return y.Name + "." + d.Name.Name
		default:
			return d.Name.Name
		}
	}
}

// calls counts the calls of pkg.name in n.
func calls(n ast.Node, pkg string, names ...string) (count int) {
	ast.Inspect(n, func(n ast.Node) bool {
		if s, ok := n.(*ast.SelectorExpr); ok {
			if x, ok := s.X.(*ast.Ident); ok && x.Name == pkg {
				for _, name := range names {
					if s.Sel.Name == name {
						count++
					}
				}
			}
		}
		return true
	})
	return count
}

// The engine, each package below it and the others of its layer stay one job
// each (exported counts them, and asks for a comment on every name). Of the
// packages at engine/ only the path counts: another layer in the table does not
// get one out.
func TestEnginePartsStaySmall(t *testing.T) {
	seen := 0
	for dir, l := range layers {
		if l != engines && !strings.HasPrefix(dir+"/", "engine/") || slices.Contains(engineSuites, dir) {
			continue
		}
		seen++
		files, names := exported(t, dir)
		if files > maxPartFiles {
			t.Errorf("%s has %d files, the limit is %d", dir, files, maxPartFiles)
		}
		if len(names) > maxPartNames {
			t.Errorf("%s has %d exported names, the limit is %d", dir, len(names), maxPartNames)
		}
		t.Logf("%s: %d files, %d exported names", dir, files, len(names))
	}
	if seen < 8 {
		t.Errorf("checked %d packages, want the engine, the six below it and memory", seen)
	}
}

func TestEngineTypesStaySmall(t *testing.T) {
	methods := map[string]int{}
	source(t, func(name string, _ *token.FileSet, f *ast.File) {
		if path.Dir(name) != "engine" || strings.HasSuffix(name, "_test.go") {
			return
		}
		for _, d := range f.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv != nil && fn.Name.IsExported() {
				recv, _, _ := strings.Cut(declName(d), ".")
				methods[recv]++
			}
		}
	})
	for name, limit := range maxMethods {
		if n := methods[name]; n > limit || n == 0 {
			t.Errorf("engine.%s has %d exported methods, the limit is %d", name, n, limit)
		}
	}
}

func TestCodeStaysReadable(t *testing.T) {
	seenLong, seenCtx, sleeps := map[string]bool{}, map[string]bool{}, map[string]int{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		dir := path.Dir(name)
		// These two suites are one long list of cases, each with a *testing.T of its own.
		listed := dir == "engine/backendtest" || dir == "recorder/recordertest"
		if strings.HasSuffix(name, "_test.go") || listed {
			sleeps[dir] += calls(f, "time", "Sleep")
			return
		}
		if !library(name) {
			return
		}
		// A suite is a test: it has no caller's context to take, and does not sleep.
		suite := dir == "journal/journaltest"
		if suite {
			sleeps[dir] += calls(f, "time", "Sleep")
		}
		for _, d := range f.Decls {
			id := dir + "." + declName(d)
			if n := statements(d); isFunc(d) && n > maxStatements {
				seenLong[id] = true
				if l, ok := longFuncs[id]; !ok {
					t.Errorf("%s has %d statements, the limit is %d: split it, or list it in longFuncs with the reason", id, n, maxStatements)
				} else if n > l.statements || l.why == "" {
					t.Errorf("%s has %d statements, its limit is %d, and it needs a reason", id, n, l.statements)
				}
			}
			if !suite && calls(d, "context", "Background", "TODO") > 0 {
				seenCtx[id] = true
				if ownContexts[id] == "" {
					t.Errorf("%s makes a context of its own: take the caller's, or list it in ownContexts with the reason", id)
				}
			}
		}
	})
	for id := range longFuncs {
		if !seenLong[id] {
			t.Errorf("longFuncs lists %s, which is gone or short: take it out", id)
		}
	}
	for id := range ownContexts {
		if !seenCtx[id] {
			t.Errorf("ownContexts lists %s, which is gone or makes none: take it out", id)
		}
	}
	for dir, n := range sleeps {
		if n > sleepsInTests[dir] {
			t.Errorf("the tests in %s call time.Sleep %d times, the limit is %d: wait for the thing itself", dir, n, sleepsInTests[dir])
		}
	}
	for dir, n := range sleepsInTests {
		if n > sleeps[dir] {
			t.Logf("the tests in %s call time.Sleep %d times and the limit is %d: lower it", dir, sleeps[dir], n)
		}
	}
}
