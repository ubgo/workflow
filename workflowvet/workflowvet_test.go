package workflowvet

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var wanted = regexp.MustCompile(`"([^"]+)"`)

// Every line of the test flows says what the check must report on it, and it
// must report nothing else.
func TestFindings(t *testing.T) {
	found, err := Check(Options{Dir: "testdata/flows", Env: alone()}, "./...")
	if err != nil {
		t.Fatal(err)
	}
	type line struct {
		file string
		n    int
	}
	got := map[line][]Finding{}
	for _, f := range found {
		k := line{filepath.Base(f.Pos.Filename), f.Pos.Line}
		got[k] = append(got[k], f)
		if advice := k.file == "advice.go"; f.Advice != advice {
			t.Errorf("%s: advice %v", f, f.Advice)
		}
	}
	checked := 0
	for _, path := range []string{"advice/advice.go", "errs/errs.go", "clean/clean.go"} {
		b, err := os.ReadFile("testdata/flows/" + path)
		if err != nil {
			t.Fatal(err)
		}
		for i, text := range strings.Split(string(b), "\n") {
			k := line{filepath.Base(path), i + 1}
			_, want, _ := strings.Cut(text, "// want ")
			for _, w := range wanted.FindAllStringSubmatch(want, -1) {
				checked++
				if len(got[k]) == 0 || !strings.Contains(got[k][0].Message, w[1]) {
					t.Errorf("%s:%d: got %v, want %q", path, i+1, got[k], w[1])
					continue
				}
				got[k] = got[k][1:]
			}
			for _, f := range got[k] {
				t.Errorf("not wanted: %s", f)
			}
		}
	}
	if checked < 20 {
		t.Fatalf("only %d expectations read", checked)
	}
}

// A //workflowvet: mark covers its line of its own file. The two names here
// once gave one key, so the mark in the first took the finding of the second.
func TestAMarkCoversItsOwnFileOnly(t *testing.T) {
	const flow = `package app

import "github.com/ubgo/workflow"

var _ = workflow.Define("NAME", func(ctx workflow.Ctx, in int) (int, error) {
	_, err := workflow.Spawn(ctx, "s", child, []int{1})MARK
	return in, err
})
`
	r := newRelease(t)
	r.write("flowAa.go", strings.NewReplacer("NAME", "marked", "MARK", " //workflowvet:cancel-at-close").Replace(flow))
	r.write("flowBB.go", strings.NewReplacer("NAME", "bare", "MARK", "").Replace(flow))
	got := r.check(`
var child = workflow.Define("child", func(workflow.Ctx, int) (int, error) { return 0, nil })
`, Options{Update: true})
	if n := strings.Count(got, "nobody waits on this Spawn's group"); n != 1 {
		t.Errorf("%d findings, want the one of the file with no mark:\n%s", n, got)
	}
}
