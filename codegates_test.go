package workflow_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
	"testing"
)

// maxEngineFiles bounds the engine package (design 9.3): each file has one job.
const maxEngineFiles = 30

// maxFuncLines is the longest function of a library package. A longer one is
// in longFuncs with the reason it is one piece.
const maxFuncLines = 80

type long struct {
	lines int // its ceiling: it may shrink, not grow
	why   string
}

var longFuncs = map[string]long{
	"..begin":                           {98, "the one decision table of a call: every state its record can be in"},
	"..try":                             {130, "one try of an action, in order: the save before it, the action, the save after it"},
	"..pass.ending":                     {85, "the one place that says how a pass ends"},
	"..Spawn":                           {93, "checks every item before it saves anything"},
	"journal.Store.Begin":               {104, "the lease step: one transaction whose order is the rule"},
	"journal.Store.Settle":              {82, "the settle step: one transaction whose order is the rule"},
	"journal.ResetPlan.describe":        {83, "one pass over the calls that sorts each into the plan's lists"},
	"journal.ResetPlan.inTheWay":        {88, "one pass over the calls that refuses what a reset may not cross"},
	"sqlstore.runsTable":                {163, "the DDL of one table with a line on each column and index"},
	"sqlstore.sqlTx.writeRow":           {93, "one statement and its forty columns in order"},
	"sqlstore.sqlTx.query":              {85, "builds one statement, a filter at a time"},
	"sqlstore.sqlTx.pruneStep":          {83, "one transaction whose lock order is the rule"},
	"admin.adviceFor":                   {87, "one table: what to do about each kind of failure"},
	"recorder/sqlrecorder.Store.schema": {87, "the DDL of its tables"},
	"undo.planner.children":             {85, "one pass over the records that start children"},
	"undo.planner.doEffects":            {97, "one pass over a group of effects, each kind in its place"},
	"update.Ask":                        {104, "one request from send to reply, in order"},
	"workflowvet.diff":                  {85, "the one comparison of two types, a kind at a time"},
	"workflowvet.unit.payloads":         {86, "one list, a kind of payload at a time"},
}

// sleepsInTests is how many time.Sleep calls the tests of a directory may hold.
// A sleep makes a test slow and, on a loaded machine, wrong: wait for the thing
// itself, or use clock.Fake. The numbers only go down.
var sleepsInTests = map[string]int{
	".": 15, "admin": 1, "engine": 29, "engine/backendtest": 12, "recorder/recordertest": 1, "examples/determinism": 1, "examples/workers": 1, "filestore": 2, "recorder/sqlrecorder/sqltest": 13, "otel/sdktest": 5, "sentry": 6, "sqlstore/enginetest": 73, "update": 2, "workflowtest": 7,
}

// ownContexts lists the functions of library packages that make a context of
// their own, and why the caller's does not do.
var ownContexts = map[string]string{
	"..cancelKey":                    "asks the context package, once, what it looks up; ends at once",
	"..cancelState":                  "as cancelKey",
	"cli.Main":                       "is the program",
	"engine.Engine.giveBackOperator": "gives a lease back after the caller's ctx ended; ten seconds at most",
	"engine.Engine.logf":             "a log line has no caller",
	"engine.Worker.Drain":            "waits for passes it stopped, which end by themselves",
	"otel.Instrumentation.record":    "an Observed carries no ctx",
	"otel.Instrumentation.runSpan":   "as record: the span is a root",
	"otel.Instrumentation.status":    "as record",
	"sqlstore.Backend.passOver":      "logs only",
	"sqlstore/outbox.Relay.release":  "gives entries back after the relay's ctx ended; bounded",
	"sqlstore/pgxtx.conn.Begin":      "the driver interface gives it no ctx",
}

// source calls fn for each Go file of the repository but legacy/ and the tools.
func source(t *testing.T, fn func(name string, fset *token.FileSet, f *ast.File)) {
	t.Helper()
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "legacy" || d.Name() == "testdata" || d.Name() == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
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

func TestCodeStaysReadable(t *testing.T) {
	engineFiles := 0
	seenLong, seenCtx, sleeps := map[string]bool{}, map[string]bool{}, map[string]int{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		dir := path.Dir(name)
		// A suite is a list of cases, each with a *testing.T of its own.
		suite := dir == "workflowtest" || dir == "engine/backendtest" || dir == "recorder/recordertest"
		if strings.HasSuffix(name, "_test.go") || suite {
			sleeps[dir] += calls(f, "time", "Sleep")
			return
		}
		if dir == "engine" {
			engineFiles++
		}
		if !library(name) {
			return
		}
		for _, d := range f.Decls {
			id := dir + "." + declName(d)
			if n := fset.Position(d.End()).Line - fset.Position(d.Pos()).Line + 1; isFunc(d) && n > maxFuncLines {
				seenLong[id] = true
				if l, ok := longFuncs[id]; !ok {
					t.Errorf("%s has %d lines, the limit is %d: split it, or list it in longFuncs with the reason", id, n, maxFuncLines)
				} else if n > l.lines || l.why == "" {
					t.Errorf("%s has %d lines, its limit is %d, and it needs a reason", id, n, l.lines)
				}
			}
			if calls(d, "context", "Background", "TODO") > 0 {
				seenCtx[id] = true
				if ownContexts[id] == "" {
					t.Errorf("%s makes a context of its own: take the caller's, or list it in ownContexts with the reason", id)
				}
			}
		}
	})
	if engineFiles > maxEngineFiles {
		t.Errorf("the engine has %d files, the limit is %d", engineFiles, maxEngineFiles)
	}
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
