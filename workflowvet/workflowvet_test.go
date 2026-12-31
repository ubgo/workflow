package workflowvet

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// alone keeps the test modules out of this repository's workspace.
func alone() []string { return append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod") }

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

// release is one state of a small app: the check reads it, and keeps its
// snapshot between states, as commits do.
type release struct {
	t   *testing.T
	dir string
}

func newRelease(t *testing.T) *release {
	t.Helper()
	lib, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	r := &release{t, t.TempDir()}
	r.write("go.mod", "module example.com/app\n\ngo 1.24.0\n\nrequire github.com/ubgo/workflow v0.0.0\n\nreplace github.com/ubgo/workflow => "+lib+"\n")
	return r
}

func (r *release) write(name, text string) {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(text), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

const app = `package app

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
)

var _ = time.Now
var _ cron.Spec
var _ context.Context

type act[In, Out any] struct{}

func (act[In, Out]) Name() string                        { return "act" }
func (act[In, Out]) Run(context.Context, In) (o Out, err error) { return }
`

// check runs one state of the app and returns its errors as one text.
func (r *release) check(flows string, opt Options) string {
	r.t.Helper()
	r.write("app.go", app+flows)
	opt.Dir, opt.Env = r.dir, alone()
	found, err := Check(opt, ".")
	if err != nil {
		r.t.Fatal(err)
	}
	var out []string
	for _, f := range found {
		if !f.Advice {
			out = append(out, f.Message)
		}
	}
	return strings.Join(out, "\n")
}

func TestTypeCheck(t *testing.T) {
	flow := func(types string) string {
		return types + `
var sig = workflow.NewSignal[Sig]("go")
var F = workflow.Define("f", func(ctx workflow.Ctx, in In) (Out, error) {
	r, err := workflow.Do(ctx, "charge", act[Pay, Res]{}, Pay{})
	if err != nil {
		return Out{}, err
	}
	_, err = workflow.Do(ctx, "ship", act[Res, int]{}, r)
	return Out{}, err
}, workflow.Accepts(sig))
`
	}
	const base = `
type In struct { ID string; N int32; When time.Time }
type Out struct { OK bool }
type Sig struct { By string ` + "`json:\"by\"`" + ` }
type Pay struct { Cents int64; Lines []Line }
type Line struct { SKU string; Next *Line }
type Res struct { Ref string }
`
	edit := func(pairs ...string) string { return strings.NewReplacer(pairs...).Replace(base) }
	for name, c := range map[string]struct{ types, says string }{
		"nothing":                          {base, ""},
		"a field added to an input":        {edit("When time.Time", "When time.Time; Extra string"), ""},
		"a field added to a signal":        {edit("`json:\"by\"`", "`json:\"by\"`; Note string"), ""},
		"a field removed":                  {edit("; N int32", ""), "f v1 in: field N (int32) is gone"},
		"a field renamed":                  {edit("ID string", "Ident string"), "field ID (string) is now called Ident"},
		"a signal's JSON name changed":     {edit("json:\"by\"", "json:\"who\""), "f v1 signal go: field by (string) is now called who"},
		"a Go name changed, JSON kept":     {edit("By string", "Who string"), ""},
		"a number widened":                 {edit("N int32", "N int64"), ""},
		"a number narrowed":                {edit("N int32", "N int16"), "N was int32 and is now int16"},
		"a retype":                         {edit("ID string", "ID int"), "ID was string and is now int"},
		"a new required tag":               {edit("N int32", "N int32 `workflow:\"required\"`"), "field N is now workflow:\"required\""},
		"a call input grows":               {edit("Cents int64", "Cents int64; Tip int"), "f v1 input charge: field Tip (int) is new in a saved call input"},
		"a call input grows, omitted":      {edit("Cents int64", "Cents int64; Tip int `json:\",omitempty\"`"), ""},
		"a struct with omitempty only":     {edit("Cents int64", "Cents int64; At time.Time `json:\",omitempty\"`"), "add omitzero"},
		"a struct with omitzero":           {edit("Cents int64", "Cents int64; At time.Time `json:\",omitzero\"`"), ""},
		"deep in a call input":             {edit("SKU string", "SKU string; Qty int"), "field Lines[].Qty (int) is new"},
		"a result that feeds a call grows": {edit("Ref string", "Ref string; Fee int"), "f v1 result charge: field Fee"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRelease(t)
			if got := r.check(flow(base), Options{Update: true}); got != "" {
				t.Fatalf("the first release: %s", got)
			}
			if _, err := os.Stat(filepath.Join(r.dir, SnapshotFile)); err != nil {
				t.Fatal(err)
			}
			got := r.check(flow(c.types), Options{})
			if (c.says == "") != (got == "") || !strings.Contains(got, c.says) {
				t.Fatalf("said %q, want %q", got, c.says)
			}
		})
	}
}

// The release of a schedule whose newer version drops a field the older one
// reads fails, although no version changed its own type.
func TestTypeCheckAcrossVersions(t *testing.T) {
	const versions = `
type In1 struct { Region string; Day string }
type In2 struct { Day string }
func one(workflow.Ctx, In1) (int, error) { return 0, nil }
func two(workflow.Ctx, In2) (int, error) { return 0, nil }
var ReportV1 = workflow.Define("report", one)
`
	r := newRelease(t)
	if got := r.check(versions+`var Report = workflow.Define("report", two, workflow.Version(2))`, Options{Update: true}); got != "" {
		t.Fatalf("a bump that drops a field: %s", got)
	}
	for name, last := range map[string]string{
		"a schedule":     `var Report = workflow.Define("report", two, workflow.Version(2)); var Nightly = workflow.Schedule(Report, "nightly", cron.Spec{Expr: "0 2 * * *"}, In2{})`,
		"an upgrade":     `var Report = workflow.Define("report", two, workflow.Version(2), workflow.UpgradeFrom(1))`,
		"a continuation": `var Report = workflow.Define("report", two, workflow.Version(2), workflow.ContinueFrom(1))`,
	} {
		if got := r.check(versions+last, Options{}); !strings.Contains(got, "field Region, which version 1 reads") {
			t.Errorf("%s: %q", name, got)
		}
	}
	if got := r.check(versions+`var Nightly = workflow.Schedule(ReportV1, "nightly", cron.Spec{Expr: "0 2 * * *"}, In1{})`, Options{Accept: []string{"report v2 in"}}); got != "" {
		t.Errorf("a schedule that keeps the field: %q", got)
	}
}

// A version whose body is gone while another one takes over its runs is not
// gone, and stays in the snapshot: its runs may outlive many releases.
func TestSnapshotKeepsWhatIsTakenOver(t *testing.T) {
	flow := func(typ, opts string) string {
		return `
type In struct { ` + typ + ` }
var F = workflow.Define("f", func(workflow.Ctx, In) (int, error) { return 0, nil }` + opts + `)`
	}
	r := newRelease(t)
	r.check(flow("A, B string", ""), Options{Update: true})
	second := flow("A, B string", `, workflow.Version(2), workflow.UpgradeFrom(1)`)
	for range 2 { // two releases on
		if got := r.check(second, Options{Update: true}); got != "" {
			t.Fatalf("version 2 takes over version 1: %q", got)
		}
	}
	third := flow("A string", `, workflow.Version(3), workflow.UpgradeFrom(1)`)
	if got := r.check(third, Options{Accept: []string{"f v3 in"}}); got != "" {
		t.Fatalf("accepted: %q", got)
	}
	for _, v := range []string{"version 1", "version 2"} {
		if got := r.check(third, Options{}); !strings.Contains(got, "takes over the runs of "+v) || strings.Contains(got, "this version is gone") {
			t.Fatalf("version 3 without field B: %q", got)
		}
	}
	apart := flow("A, B string", `, workflow.Version(3), workflow.UpgradeFrom(2)`)
	if got := r.check(apart, Options{}); !strings.Contains(got, "f v1 in: this version is gone") || strings.Contains(got, "f v2 in: this version is gone") {
		t.Fatalf("version 3 takes over version 2 only: %q", got)
	}
	if got := r.check(apart, Options{Update: true, Accept: []string{"f v1 in"}}); got != "" {
		t.Fatalf("the end of version 1, accepted: %q", got)
	}
	if got := r.check(apart, Options{}); got != "" {
		t.Fatalf("after it was accepted: %q", got)
	}
}

// A difference accepted against a version that is taken over is accepted once,
// and the next difference is found again. To accept the end of that version is
// enough on its own.
func TestSnapshotRemembersWhatWasAccepted(t *testing.T) {
	flow := func(typ, opts string) string {
		return `
type In struct { ` + typ + ` }
var F = workflow.Define("f", func(workflow.Ctx, In) (int, error) { return 0, nil }` + opts + `)`
	}
	const takes = `, workflow.Version(3), workflow.UpgradeFrom(1)`
	for _, accept := range []string{"f v3 in", "f v1 in"} {
		r := newRelease(t)
		r.check(flow("A, B, C string", ""), Options{Update: true})
		less := flow("A, B string", takes)
		if got := r.check(less, Options{Update: true, Accept: []string{accept}}); got != "" {
			t.Fatalf("accepted as %q: %q", accept, got)
		}
		if got := r.check(less, Options{}); got != "" {
			t.Fatalf("accepted as %q before: %q", accept, got)
		}
		got := r.check(flow("A string", takes), Options{})
		if still := strings.Contains(got, "takes over the runs of version 1"); !strings.Contains(got, "field B") || still != (accept == "f v3 in") {
			t.Fatalf("accepted as %q, then without field B: %q", accept, got)
		}
	}
}

func TestSnapshotUpdate(t *testing.T) {
	const v1 = `
type In struct { A, B string }
var F = workflow.Define("f", func(workflow.Ctx, In) (int, error) { return 0, nil })
`
	v2 := strings.Replace(v1, "A, B string", "A string", 1)
	r := newRelease(t)
	r.check(v1, Options{Update: true})
	file := filepath.Join(r.dir, SnapshotFile)
	before, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.check(v2, Options{Update: true}); !strings.Contains(got, "field B") {
		t.Fatalf("an update over a break: %q", got)
	}
	if after, _ := os.ReadFile(file); string(after) != string(before) {
		t.Fatal("a refused update wrote the snapshot")
	}
	if got := r.check(v2, Options{Update: true, Accept: []string{"f v1 in"}}); got != "" {
		t.Fatalf("an accepted break: %q", got)
	}
	if got := r.check(v2, Options{}); got != "" {
		t.Fatalf("after it was accepted: %q", got)
	}
	if got := r.check(`var G = workflow.Define("g", func(workflow.Ctx, int) (int, error) { return 0, nil })`, Options{}); !strings.Contains(got, "f v1 in: this version is gone") {
		t.Fatalf("a version deleted: %q", got)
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
