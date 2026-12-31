package gates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"strings"
	"testing"
)

// sleepsInTests is how many times the tests of a directory may let time pass.
// That makes a test slow and, on a loaded machine, wrong: wait for the thing
// itself, or use clock.Fake. The numbers only go down.
var sleepsInTests = map[string]int{}

func TestTestsDoNotSleep(t *testing.T) {
	sleeps := map[string]int{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		dir := path.Dir(name)
		if !strings.HasSuffix(name, "_test.go") && !strings.HasSuffix(dir, "test") { // a package of tests has files of both kinds
			return
		}
		for _, n := range passesTime(f) {
			sleeps[dir]++
			if sleeps[dir] > sleepsInTests[dir] {
				t.Errorf("%s only lets time pass; %s may do so %d times: wait for the thing itself, with a deadline that fails the test", fset.Position(n.Pos()), dir, sleepsInTests[dir])
			}
		}
	})
	for dir, n := range sleepsInTests {
		if n > sleeps[dir] {
			t.Errorf("the tests in %s let time pass %d times and the limit is %d: lower it", dir, sleeps[dir], n)
		}
	}
}

// passesTime lists what in f waits for nothing but time: time.Sleep, a turn of
// runtime.Gosched, a receive from a timer or a ticker on its own, a select or a
// range with nothing else in it, and a sleep of the database.
func passesTime(f ast.Node) (found []ast.Node) {
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.SelectorExpr:
			if isName(n, "time", "Sleep") || isName(n, "runtime", "Gosched") {
				found = append(found, n)
			}
		case *ast.ExprStmt:
			if fromTimer(n.X) {
				found = append(found, n)
			}
		case *ast.AssignStmt:
			if len(n.Rhs) == 1 && fromTimer(n.Rhs[0]) {
				found = append(found, n)
			}
		case *ast.RangeStmt:
			if isTimer(n.X) {
				found = append(found, n)
			}
		case *ast.SelectStmt:
			timers, others := 0, 0
			for _, c := range n.Body.List {
				switch comm := c.(*ast.CommClause).Comm.(type) {
				case nil: // default
				case *ast.ExprStmt:
					if fromTimer(comm.X) {
						timers++
					} else {
						others++
					}
				case *ast.AssignStmt:
					if fromTimer(comm.Rhs[0]) {
						timers++
					} else {
						others++
					}
				default:
					others++
				}
			}
			if timers > 0 && others == 0 {
				found = append(found, n)
			}
			for _, c := range n.Body.List { // the cases are judged; what they run is not
				for _, s := range c.(*ast.CommClause).Body {
					found = append(found, passesTime(s)...)
				}
			}
			return false
		case *ast.BasicLit:
			if n.Kind == token.STRING && strings.Contains(strings.ToLower(n.Value), "pg_"+"sleep") {
				found = append(found, n)
			}
		}
		return true
	})
	return found
}

// fromTimer says that x receives from a timer of the time package.
func fromTimer(x ast.Expr) bool {
	u, ok := x.(*ast.UnaryExpr)
	return ok && u.Op == token.ARROW && isTimer(u.X)
}

// isTimer says that x is time.After(d), time.Tick(d) or the field C of a value,
// which a time.Timer and a time.Ticker have. The timers of a clock.Clock have a
// method C, and a clock.Fake fires them.
func isTimer(x ast.Expr) bool {
	switch x := x.(type) {
	case *ast.CallExpr:
		return isName(x.Fun, "time", "After") || isName(x.Fun, "time", "Tick")
	case *ast.SelectorExpr:
		return x.Sel.Name == "C"
	}
	return false
}

func isName(x ast.Expr, pkg, name string) bool {
	s, ok := x.(*ast.SelectorExpr)
	if !ok || s.Sel.Name != name {
		return false
	}
	p, ok := s.X.(*ast.Ident)
	return ok && p.Name == pkg
}

func TestPassesTimeSeesEveryForm(t *testing.T) {
	for body, want := range map[string]int{
		`time.Sleep(d)`:                                                  1,
		`nap := time.Sleep; nap(d)`:                                      1,
		`for !ok() { runtime.Gosched() }`:                                1,
		`<-time.After(d)`:                                                1,
		`_ = <-time.After(d)`:                                            1,
		`<-time.NewTimer(d).C`:                                           1,
		`tick := time.NewTicker(d); for !ok() { <-tick.C }`:              1,
		`for ; !ok(); <-tick.C {}`:                                       1,
		`for range tick.C { if ok() { break } }`:                         1,
		`for range time.Tick(d) { look() }`:                              1,
		`select { case <-time.After(d): }`:                               1,
		`select { case <-time.After(d): default: }`:                      1,
		`select { case now := <-tick.C: use(now); case <-timer.C: }`:     1,
		`go func() { time.Sleep(d); stop() }()`:                          1,
		`select { case <-done: time.Sleep(d); case <-other: }`:           1,
		`exec("SELECT PG_` + `SLEEP(1)")`:                                1,
		`select { case <-done: case <-time.After(d): t.Fatal("late") }`:  0,
		`select { case ch <- 1: case <-time.After(d): t.Fatal("late") }`: 0,
		`select { case v := <-ch: use(v); case <-ctx.Done(): }`:          0,
		`late := time.After(d); use(late)`:                               0,
		`timer := fake.NewTimer(d); fake.Advance(d); <-timer.C()`:        0,
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", "package x\nfunc f() {\n"+body+"\n}", 0)
		if err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		if got := len(passesTime(f)); got != want {
			t.Errorf("%s: %d, want %d", body, got, want)
		}
	}
}
