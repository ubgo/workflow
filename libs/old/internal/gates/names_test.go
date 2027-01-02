package gates

import (
	"go/ast"
	"go/token"
	"path"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// history are the words that say when a test was written, not what it checks.
var history = map[string]bool{
	"review": true, "reviews": true, "reviewed": true,
	"round": true, "rounds": true,
	"spike": true, "spikes": true,
	"wave": true, "waves": true,
	"regress": true, "regression": true, "regressions": true,
}

// numbered are the names that end in a number with a meaning of its own.
var numbered = map[string]string{
	"v02":                      "the old version",
	"BenchmarkBetween1000":     "a thousand times",
	"TestAnInputThatIsNotUTF8": "the encoding",
	"TestLeaksFindsBase64":     "the encoding",
}

var wordsOf = regexp.MustCompile(`[A-Z]?[a-z]+|[A-Z]+|[0-9]+`)

// badName says what is wrong with the name of a file (without its ending), a
// folder, a test or a case.
func badName(name string) string {
	for _, w := range wordsOf.FindAllString(name, -1) {
		if history[strings.ToLower(w)] {
			return "says " + strings.ToLower(w)
		}
	}
	if l := strings.ReplaceAll(strings.ToLower(name), "preview", ""); strings.Contains(l, "review") || strings.Contains(l, "regress") {
		return "says review or regress"
	}
	return ""
}

// endsInNumber is for the names that are one identifier: guard2, TestLease3.
func endsInNumber(name string) string {
	if n := name[len(name)-1]; n >= '0' && n <= '9' && numbered[name] == "" {
		return "ends in a number"
	}
	return ""
}

// A file and a test are named after what they check, never after the review
// that asked for them, nor by a number that counts them.  Of cases it reads the
// names written in the t.Run itself, not those in a table.
func TestNamesSayWhatIsChecked(t *testing.T) {
	folders := map[string]bool{}
	source(t, func(name string, _ *token.FileSet, f *ast.File) {
		complain := func(what, name, why string) {
			if why != "" {
				t.Errorf("%s %s %s: name it after what it checks", what, name, why)
			}
		}
		for _, dir := range strings.Split(path.Dir(name), "/") {
			if !folders[dir] {
				folders[dir] = true
				complain("the folder", dir, badName(dir))
			}
		}
		stem := strings.TrimSuffix(strings.TrimSuffix(path.Base(name), ".go"), "_test")
		complain("the file", name, badName(stem)+endsInNumber(stem))
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.FuncDecl:
				if regexp.MustCompile(`^(Test|Fuzz|Benchmark|Example)`).MatchString(n.Name.Name) && n.Recv == nil {
					complain(name+": the test", n.Name.Name, badName(n.Name.Name)+endsInNumber(n.Name.Name))
				}
			case *ast.CallExpr:
				if s, ok := n.Fun.(*ast.SelectorExpr); ok && s.Sel.Name == "Run" && len(n.Args) == 2 {
					if l, ok := n.Args[0].(*ast.BasicLit); ok && l.Kind == token.STRING {
						c, _ := strconv.Unquote(l.Value)
						complain(name+": the case", c, badName(c))
					}
				}
			}
			return true
		})
	})
}

func TestNameRuleRefuses(t *testing.T) {
	for name, bad := range map[string]bool{
		"review3": true, "round4": true, "TestReviewChild": true, "TestRegressKey": true, "spikes": true, "forwardreview2": true, "childreview": true,
		"preview": false, "TestPlanPreview": false, "ground": false, "around": false, "forward_refunds": false,
	} {
		if got := badName(name) != ""; got != bad {
			t.Errorf("%s: refused %v, want %v", name, got, bad)
		}
	}
	for name, bad := range map[string]bool{"guard2": true, "r2": true, "TestLease3": true, "v02": false, "e2e": false, "utf8names": false} {
		if got := endsInNumber(name) != ""; got != bad {
			t.Errorf("%s: refused %v, want %v", name, got, bad)
		}
	}
}
