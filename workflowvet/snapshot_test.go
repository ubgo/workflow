package workflowvet

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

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

// everyKey has a payload of each kind of key: a helper and a method no flow
// reaches, one named like a version and one like a role, an id that is an
// expression, one named like a role, one in two places, and a version that is
// taken over.
const everyKey = `
type Row struct { Total int64 }
type svc[K, V any] struct{}
func one(context.Context) (int, error) { return 1, nil }
func child(ctx workflow.Ctx) (int, error) { return workflow.Run(ctx, "result", one) }
func v2(ctx workflow.Ctx) (int, error) { return workflow.Run(ctx, "x", one) }
func (svc[K, V]) body(ctx workflow.Ctx) (int, error) { return workflow.Run(ctx, "x", one) }
var paid = workflow.NewSignal[Row]("paid")
var kid = workflow.Define("kid", func(workflow.Ctx, string) (int, error) { return 0, nil })
var report = workflow.Define("report", func(ctx workflow.Ctx, in string) (int, error) {
	_, _ = workflow.Do(ctx, "in", act[string, Row]{}, in)
	_, _ = workflow.Do(ctx, "a<"+in, act[string, Row]{}, in)
	_, _ = workflow.Do(ctx, "in", act[string, int]{}, in)
	_, _ = workflow.Call(ctx, "kid", kid, in)
	_, err := workflow.Wait(ctx, "paid", paid)
	return 0, err
}, workflow.Accepts(paid), workflow.Version(2), workflow.UpgradeFrom(1))
var nightly = workflow.Schedule(report, "nightly", cron.Spec{Expr: "0 2 * * *"}, "")
`

// A snapshot that a release committed stays readable, and an update that
// changes nothing writes it again byte for byte.
func TestSnapshotFileStaysTheSame(t *testing.T) {
	committed, err := os.ReadFile("testdata/snapshot/" + SnapshotFile)
	if err != nil {
		t.Fatal(err)
	}
	r := newRelease(t)
	r.write(SnapshotFile, string(committed))
	if got := r.check(everyKey, Options{Update: true}); got != "" {
		t.Fatalf("nothing changed: %s", got)
	}
	after, err := os.ReadFile(filepath.Join(r.dir, SnapshotFile))
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(committed) {
		t.Fatalf("the file was written another way:\n%s", after)
	}
	const changed, takes = "Total was int64 and is now string: ", "version 2 takes over the runs of version 1 (UpgradeFrom) and reads what they saved: "
	var want []string
	for _, key := range []string{"report v2 signal paid", "report v2 result in", `report v2 result "a<" + in`} {
		want = append(want, key+": "+changed+fixVersion, key+": "+takes+changed+"read it with the older version's type, or take UpgradeFrom out and keep the old body until its runs end")
	}
	if got := r.check(rep(everyKey, "Total int64", "Total string"), Options{}); got != strings.Join(want, "\n") {
		t.Errorf("got\n%s\nwant\n%s", got, strings.Join(want, "\n"))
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

func TestSnapshotCallNamedIn(t *testing.T) {
	s := rep(rvBase, "NAME", "in")
	if got := rvPair(t, s, s); got != "" {
		t.Fatalf("nothing changed: %s", got)
	}
}

// TestSnapshotScheduleNamedIn: the key of a schedule with this name ends as the
// key of a version's input does, and is not one.
func TestSnapshotScheduleNamedIn(t *testing.T) {
	const s = `
var F = workflow.Define("f", func(workflow.Ctx, int) (int, error) { return 0, nil })
var Nightly = workflow.Schedule(F, "in", cron.Spec{Expr: "0 2 * * *"}, 1)
`
	if got := rvPair(t, s, s); got != "" {
		t.Fatalf("nothing changed: %s", got)
	}
}

func TestSnapshotMethodBody(t *testing.T) {
	s := `
type P struct { ID int64 }
type R struct { ID int64 }
type svc struct{}
func (svc) body(ctx workflow.Ctx, in P) (R, error) { return workflow.Do(ctx, "x", act[P, R]{}, in) }
var F = workflow.Define("f", svc{}.body)
`
	if got := rvPair(t, s, rep(s, "type R struct { ID int64 }", "type R struct { Num string }")+"\n"); got == "" {
		t.Fatal("silent")
	} else {
		t.Log(got)
	}
	if got := rvPair(t, rep(s, "(R, error) { return workflow", "(int, error) { _, err := workflow", "in) }", "in); return 0, err }"), rep(s, "(R, error) { return workflow", "(int, error) { _, err := workflow", "in) }", "in); return 0, err }", "type R struct { ID int64 }", "type R struct { Num string }")); got == "" {
		t.Fatal("a call result of a body that is a method was renamed and retyped, and the check is silent")
	}
}

func TestSnapshotOneIDTwoTexts(t *testing.T) {
	s := `
type P struct { ID int64 }
type R struct { ID int64 }
type T struct { ID int64 }
func one(ctx workflow.Ctx, id string) error { _, err := workflow.Do(ctx, id, act[P, R]{}, P{}); return err }
func two(ctx workflow.Ctx, id string) error { _, err := workflow.Do(ctx, id, act[P, T]{}, P{}); return err }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (string, error) {
	if err := two(ctx, "b"); err != nil { return "", err }
	return "", one(ctx, "a")
})
`
	for _, x := range []string{"R", "T"} {
		if got := rvPair(t, s, rep(s, "type "+x+" struct { ID int64 }", "type "+x+" struct { ID string }")); got == "" {
			t.Errorf("%s.ID went from a number to a string and the check is silent", x)
		}
	}
}

func TestSnapshotGeneric(t *testing.T) {
	s := `
type P struct { ID int64 }
type R struct { ID int64 }
func step[I, O any](ctx workflow.Ctx, id string, in I) (O, error) { return workflow.Do(ctx, id, act[I, O]{}, in) }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (string, error) {
	_, err := step[P, R](ctx, "a", in)
	return "", err
})
`
	r := newRelease(t)
	r.write("app.go", app+s)
	found, err := Check(Options{Dir: r.dir, Env: alone(), Update: true}, ".")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(found, func(f Finding) bool { return f.Advice && strings.Contains(f.Message, "type parameter") }) {
		t.Errorf("a payload whose type nobody knows is not reported: %v", found)
	}
}

// The places of one id are told apart by what they save, not by their order.
func TestSnapshotOneIDInTwoPlaces(t *testing.T) {
	s := `
type P struct { ID int64 }
type R struct { ID int64 }
type T struct { Name string }
func one(ctx workflow.Ctx, id string) error { _, err := workflow.Do(ctx, id, act[P, R]{}, P{}); return err }
func two(ctx workflow.Ctx, id string) error { _, err := workflow.Do(ctx, id, act[P, R]{}, P{}); return err }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (string, error) {
	if err := one(ctx, "b"); err != nil { return "", err }
	return "", two(ctx, "a")
})
`
	other := "func two(ctx workflow.Ctx, id string) error { _, err := workflow.Do(ctx, id, act[P, T]{}, P{}); return err }"
	two := "func two(ctx workflow.Ctx, id string) error { _, err := workflow.Do(ctx, id, act[P, R]{}, P{}); return err }"
	if got := rvPair(t, s, rep(s, two, other)); got == "" {
		t.Error("one of two equal results is now another type and the check is silent")
	}
	none := rep(s, two, "", "two(ctx, \"a\")", "nil")
	added := rep(none, "if err := one", "if err := three(ctx, \"c\"); err != nil { return \"\", err }\n	if err := one") + rep(other, "two", "three")
	if got := rvPair(t, none, added); got != "" {
		t.Errorf("a new call before the old one, with the old one unchanged: %s", got)
	}
	if got := rvPair(t, s, none); got != "" {
		t.Errorf("one of two calls is gone: %s", got)
	}
}
