package workflowvet

import (
	"os"
	"slices"
	"strings"
	"testing"
)

const rvBase = `
type P struct { ID int64 ; Note *string }
type R struct { ID int64 }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (R, error) {
	return workflow.Do(ctx, "NAME", act[P, R]{}, in)
})
`

func rvPair(t *testing.T, a, b string) string {
	r := newRelease(t)
	if got := r.check(a, Options{Update: true}); got != "" {
		t.Fatal("setup: ", got)
	}
	return r.check(b, Options{})
}

// rep replaces each pair in turn
func rep(s string, p ...string) string { return strings.NewReplacer(p...).Replace(s) }

func TestRegressStringTag(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "type R struct { ID int64 }", "type R struct { ID int64 `json:\",string\"` }")); got == "" {
		t.Fatal("5 became \"5\" and the check is silent")
	}
}

func TestRegressPointer(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "*string", "string")); got == "" {
		t.Fatal("a call input's null became \"\" and the check is silent")
	}
}

func TestRegressOmitAdded(t *testing.T) {
	s := rep(rvBase, "NAME", "x")
	if got := rvPair(t, s, rep(s, "type P struct { ID int64 ;", "type P struct { ID int64 `json:\",omitzero\"`;")); got == "" {
		t.Fatal("a call input's 0 is now left out and the check is silent")
	}
}

func TestRegressCallNamedIn(t *testing.T) {
	s := rep(rvBase, "NAME", "in")
	if got := rvPair(t, s, s); got != "" {
		t.Fatalf("nothing changed: %s", got)
	}
}

func TestRegressEmbedded(t *testing.T) {
	s := rep(rvBase, "NAME", "x") + "\ntype Base struct { A string }\n"
	s = rep(s, "type R struct { ID int64 }", "type R struct { ID int64; Base `json:\",omitempty\"` }")
	if got := rvPair(t, s, rep(s, "Base `json:\",omitempty\"`", "A string")); got != "" {
		t.Fatalf("the same JSON: %s", got)
	}
}

func TestRegressMethodBody(t *testing.T) {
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

func TestRegressSameIDText2(t *testing.T) {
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

func TestRegressGeneric(t *testing.T) {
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
func TestRegressSameIDPlaces(t *testing.T) {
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

func TestRegressAcrossVersions(t *testing.T) {
	base := `
type N1 struct { Region string }
type P1 struct { ID int64; To N1 }
type N2 struct { Region string }
type P2 struct { ID int64; To N2 }
type R struct { ID int64 }
var F1 = workflow.Define("f", func(ctx workflow.Ctx, in P1) (R, error) { return R{}, nil })
var F2 = workflow.Define("f", func(ctx workflow.Ctx, in P2) (R, error) { return R{}, nil }, workflow.Version(2), workflow.ContinueFrom(1))
`
	for name, s := range map[string]string{
		"top level removed": rep(base, "type P2 struct { ID int64;", "type P2 struct {"),
		"nested removed":    rep(base, "type N2 struct { Region string }", "type N2 struct { }"),
		"retyped":           rep(base, "type P2 struct { ID int64;", "type P2 struct { ID string;"),
		"in a list":         rep(base, "type N2 struct { Region string }", "type N2 struct { }", "To N1", "To []N1", "To N2", "To []N2"),
		"quoted":            rep(base, "type P2 struct { ID int64;", "type P2 struct { ID int64 `json:\",string\"`;"),
	} {
		r := newRelease(t)
		if got := r.check(s, Options{Update: true}); got == "" {
			t.Errorf("%s: version 2 cannot read version 1's bytes and the check is silent", name)
		}
	}
}

func TestRegressShadowed(t *testing.T) {
	s := rep(rvBase, "NAME", "x") + "\ntype Base struct { ID int64 }\n"
	s = rep(s, "type R struct { ID int64 }", "type R struct { ID int64; Base }")
	if got := rvPair(t, s, rep(s, "type R struct { ID int64;", "type R struct { ID string;")); got == "" {
		t.Error("ID went from a number to a string and the check is silent")
	}
}

func TestRegressPointerOmitted(t *testing.T) {
	s := rep(rvBase, "NAME", "x", "Note *string", "Note string `json:\",omitempty\"`")
	if got := rvPair(t, s, rep(s, "Note string", "Note *string")); got != "" {
		t.Errorf("unset is left out before and after: %s", got)
	}
}

// A type inside itself, and a number that grows, read in both versions.
func TestRegressAcrossVersionsSame(t *testing.T) {
	r := newRelease(t)
	if got := r.check(`
type N1 struct { Region string; Next *N1 }
type P1 struct { ID int32; To N1 }
type N2 struct { Region string; Next *N2 }
type P2 struct { ID int64; To N2 }
type R struct { ID int64 }
var F1 = workflow.Define("f", func(ctx workflow.Ctx, in P1) (R, error) { return R{}, nil })
var F2 = workflow.Define("f", func(ctx workflow.Ctx, in P2) (R, error) { return R{}, nil }, workflow.Version(2), workflow.ContinueFrom(1))
`, Options{Update: true}); got != "" {
		t.Error(got)
	}
}

// Of two embedded fields with one name, encoding/json uses the tagged one, or
// neither.
func TestRegressEmbeddedClash(t *testing.T) {
	for _, c := range []struct {
		a, b, from, to string
		told           bool
	}{
		{"ID int64", "ID int64", "type A struct { ID int64 }", "type A struct { ID string }", false},
		{"X int64 `json:\"ID\"`", "ID int64", "type B struct { ID int64 }", "type B struct { ID string }", false},
		{"X int64 `json:\"ID\"`", "ID int64", "type A struct { X int64", "type A struct { X string", true},
	} {
		s := rep(rvBase, "NAME", "x", "type R struct { ID int64 }", "type R struct { A; B }") + "\ntype A struct { " + c.a + " }\ntype B struct { " + c.b + " }\n"
		if got := rvPair(t, s, rep(s, c.from, c.to)); (got != "") != c.told {
			t.Errorf("%s to %s: %q", c.from, c.to, got)
		}
	}
}

// A pointer to a zero was written under omitempty; the plain zero is not.
func TestRegressPointerOmittedBack(t *testing.T) {
	s := rep(rvBase, "NAME", "x", "Note *string", "Note *string `json:\",omitempty\"`")
	if got := rvPair(t, s, rep(s, "Note *string", "Note string")); !strings.Contains(got, "leaves it out") {
		t.Errorf("%q", got)
	}
}

const r4Input = `
type Base struct { A string }
type P struct { ID int64 ; Base }
type R struct { ID int64 }
var F = workflow.Define("f", func(ctx workflow.Ctx, in P) (R, error) {
	return workflow.Do(ctx, "x", act[P, R]{}, in)
})
`

func TestRegressInputNowNull(t *testing.T) {
	small := rep(r4Input, "ID int64 ; Base", "ID int32 ; Base") // its values read into an any, its unset one is null
	if got := rvPair(t, small, rep(small, "ID int32 ; Base", "ID any ; Base")); got == "" {
		t.Error("an unset int32 of a call input was 0 and is null, and the check is silent")
	}
	if got := rvPair(t, r4Input, rep(r4Input, "type R struct { ID int64 }", "type R struct { ID any }")); got == "" {
		t.Error("a 64-bit number read into an any comes back as another, and the check is silent")
	}
	if got := rvPair(t, r4Input, rep(r4Input, "ID int64 ; Base", "ID any ; Base")); got == "" {
		t.Error("an unset field of a call input was 0 and is null, and the check is silent")
	}
}

func TestRegressEmbeddedPointer(t *testing.T) {
	if got := rvPair(t, r4Input, rep(r4Input, "ID int64 ; Base", "ID int64 ; *Base")); got == "" {
		t.Error(`a call input wrote "A":"" and leaves it out now, and the check is silent`)
	}
}

func TestRegressRecursiveTypeRenamed(t *testing.T) {
	s := `
type Node struct { Name string ; Kids []Node }
var F = workflow.Define("f", func(ctx workflow.Ctx, in Node) (int, error) { return 0, nil })
`
	if got := rvPair(t, s, rep(s, "Node", "Tree")); got != "" {
		t.Errorf("only the Go name changed, the JSON is the same: %s", got)
	}
}

// A slice, a map and an any are null when unset, as a pointer is.
func TestRegressNullEitherWay(t *testing.T) {
	s := rep(r4Input, "ID int64 ; Base", "ID int64 ; L []string ; Base")
	if got := rvPair(t, s, rep(s, "L []string", "L *[]string")); got != "" {
		t.Errorf("null before and after: %s", got)
	}
	if got := rvPair(t, s, rep(s, "L []string", "L any")); got != "" {
		t.Errorf("null before and after: %s", got)
	}
	s = rep(s, "L []string", "L int32 `json:\",omitempty\"`")
	if got := rvPair(t, s, rep(s, "L int32", "L any")); got != "" {
		t.Errorf("unset is left out before and after: %s", got)
	}
}

// advice is all the check says about flows, as one text.
func advice(t *testing.T, flows string) string {
	r := newRelease(t)
	r.write("app.go", app+flows)
	found, err := Check(Options{Dir: r.dir, Env: alone()}, "./...")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range found {
		out = append(out, f.String())
	}
	return strings.Join(out, "\n")
}

// TestUnreadableDefine: what the check cannot read of a flow, it says.
func TestUnreadableDefine(t *testing.T) {
	for want, s := range map[string]string{
		"cannot read this flow's name": `
var name = "f"
var F = workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) { return "", nil })`,
		"cannot read this option": `
var sig = workflow.NewSignal[int]("go")
var opts = []workflow.DefineOption{workflow.Accepts(sig)}
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, opts...)`,
		"cannot read this version": `
var two = 2
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return "", nil }, workflow.Version(two))`,
	} {
		if got := advice(t, s); !strings.Contains(got, want) {
			t.Errorf("want %q, got %q", want, got)
		}
	}
}

// TestCallsInAHelperPackage: a flow's calls may sit in a package without a flow.
func TestCallsInAHelperPackage(t *testing.T) {
	r := newRelease(t)
	put := func(field string) string {
		r.write("app.go", `package app

import (
	"github.com/ubgo/workflow"
	"example.com/app/steps"
)

var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	return steps.Charge(ctx, in)
})
`)
		if err := os.MkdirAll(r.dir+"/steps", 0o755); err != nil {
			t.Fatal(err)
		}
		r.write("steps/steps.go", `package steps

import (
	"context"
	"github.com/ubgo/workflow"
)

type R struct { `+field+` string }

type act struct{}

func (act) Name() string { return "charge" }
func (act) Run(context.Context, string) (R, error) { return R{}, nil }

func Charge(ctx workflow.Ctx, in string) (string, error) {
	r, err := workflow.Do(ctx, "charge", act{}, in)
	return r.`+field+`, err
}
`)
		found, err := Check(Options{Dir: r.dir, Env: alone(), Update: true}, "./...")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, f := range found {
			out = append(out, f.String())
		}
		return strings.Join(out, "\n")
	}
	if got := put("Ref"); got != "" {
		t.Fatal(got)
	}
	if got := put("Reference"); !strings.Contains(got, "func Charge result charge") {
		t.Fatal("the saved result of a call in a helper package was renamed and the check is silent")
	}
}

// TestAdviceBehindHelpers: a decision or a call one function away is seen, and
// what only looks like one is not.
func TestAdviceBehindHelpers(t *testing.T) {
	for name, s := range map[string]string{
		"time behind a helper": `
func isLate() bool { return time.Now().Hour() > 17 }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	if isLate() { return workflow.Do(ctx, "a", act[string, string]{}, in) }
	return workflow.Do(ctx, "b", act[string, string]{}, in)
})`,
		"package variable that is a struct": `
var cfg struct{ Fast bool }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	if cfg.Fast { return workflow.Do(ctx, "a", act[string, string]{}, in) }
	return workflow.Do(ctx, "b", act[string, string]{}, in)
})`,
		"map range with the call in a helper": `
func one(ctx workflow.Ctx, k string) error { _, err := workflow.Do(ctx, "a", act[string, string]{}, k); return err }
var F = workflow.Define("f", func(ctx workflow.Ctx, in map[string]int) (string, error) {
	for k := range in { if err := one(ctx, k); err != nil { return "", err } }
	return "", nil
})`,
		"go statement with a helper": `
func one(ctx workflow.Ctx, k string) error { _, err := workflow.Do(ctx, "a", act[string, string]{}, k); return err }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	go one(ctx, in)
	return "", nil
})`,
		"range over maps.Keys": `
func keys(m map[string]int) func(func(string) bool) { return func(y func(string) bool) { for k := range m { if !y(k) { return } } } }
var F = workflow.Define("f", func(ctx workflow.Ctx, in map[string]int) (string, error) {
	for k := range keys(in) { if _, err := workflow.Do(ctx, "a", act[string, string]{}, k); err != nil { return "", err } }
	return "", nil
})`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := advice(t, s); got == "" {
				t.Error("silent")
			} else {
				t.Log(got)
			}
		})
	}
}

func TestNoAdviceBehindHelpers(t *testing.T) {
	if got := advice(t, `
type conf struct{ Name string }
var sig = workflow.NewSignal[int]("go")
var a = act[string, string]{}
func label(in string) string { return in + "!" }
func listed(m map[string]int) func(func(string) bool) {
	return func(y func(string) bool) {
		var ks []string
		for k := range m { ks = append(ks, k) }
		for _, k := range ks { if !y(k) { return } }
	}
}
var F = workflow.Define("f", func(ctx workflow.Ctx, in map[string]int) (string, error) {
	c := conf{Name: "x"}
	for k := range listed(in) { if _, err := workflow.Do(ctx, "a", a, label(k)+c.Name); err != nil { return "", err } }
	_, err := workflow.Wait(ctx, "w", sig)
	return "", err
}, workflow.Accepts(sig))`); got != "" {
		t.Error(got)
	}
}

// TestAdviceOutOfSight: a rule broken one function away, in a goroutine another
// call starts, through a function kept as a value or in a field.
func TestAdviceOutOfSight(t *testing.T) {
	const one = `
func one(ctx workflow.Ctx, k string) error { _, err := workflow.Do(ctx, "a", act[string, string]{}, k); return err }
`
	for name, s := range map[string]string{
		"go literal, call in a helper": one + `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	go func() { _ = one(ctx, in) }()
	return "", nil
})`,
		"branch literal, outer ctx to helper": one + `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	u := workflow.Go(ctx, func(c workflow.Ctx) (string, error) { return "", one(ctx, in) })
	return u.Get(ctx)
})`,
		"WaitGroup.Go": `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = workflow.Do(ctx, "a", act[string, string]{}, in) })
	wg.Wait()
	return "", nil
})`,
		"lock held over a call": `
var mu sync.Mutex
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	mu.Lock()
	s, err := workflow.Do(ctx, "a", act[string, string]{}, in)
	mu.Unlock()
	return s, err
})`,
		"time.Now as value": `
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	now := time.Now
	if now().Hour() > 3 { return "", nil }
	return workflow.Do(ctx, "a", act[string, string]{}, in)
})`,
		"embedded ctx kept in struct var": `
type h struct { workflow.Ctx }
var keep h
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	keep = h{ctx}
	return "", nil
})`,
		"defer closure with ctx side effect": `
func notify(ctx context.Context) {}
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	defer func() { notify(ctx) }()
	return workflow.Do(ctx, "a", act[string, string]{}, in)
})`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := adviceOn(t, s); got == "" {
				t.Error("silent")
			}
		})
	}
}

func adviceOn(t *testing.T, s string) string {
	r := newRelease(t)
	head := strings.Replace(app, `"time"`, "\"sync\"\n\t\"time\"", 1) + "\nvar _ sync.Mutex\n"
	r.write("app.go", head+s)
	found, err := Check(Options{Dir: r.dir, Env: alone()}, ".")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range found {
		out = append(out, f.String())
	}
	return strings.Join(out, "\n")
}

const numberTypes = `
type P struct { A string; F FIELD }
type R struct { X RES }
var sig = workflow.NewSignal[S]("go")
type S struct { V SIGF }
var F = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	r, err := workflow.Do(ctx, "x", act[P, R]{}, P{A: in})
	_ = r
	if err != nil { return "", err }
	_, err = workflow.Wait(ctx, "w", sig)
	return "", err
}, workflow.Accepts(sig))
`

func TestJSONNumberIsNotAString(t *testing.T) {
	r := newRelease(t)
	check := func(field string, o Options) int {
		src := strings.Replace(app, `"time"`, "\"encoding/json\"\n\t\"time\"", 1) + "\nvar _ json.Number\n"
		r.write("app.go", src+rep(numberTypes, "FIELD", field, "RES", "int", "SIGF", "int"))
		o.Dir, o.Env = r.dir, alone()
		found, err := Check(o, ".")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, f := range found {
			if !f.Advice {
				n++
			}
		}
		return n
	}
	if n := check("json.Number", Options{Update: true}); n != 0 {
		t.Fatalf("setup: %d findings", n)
	}
	if check("string", Options{}) == 0 {
		t.Error("json.Number became string and nothing was said")
	}
}

// Every change of a type is said once, in one order: the old fields by name,
// then the new ones. What ends the look at a field hides what comes after it.
func TestDiffSaysEachChangeInOrder(t *testing.T) {
	str, num := &shape{Kind: "string"}, &shape{Kind: "int"}
	array := func(n int64, of *shape) *shape { return &shape{Kind: "array", Len: n, Elem: of} }
	byKey := func(key string, of *shape) *shape { return &shape{Kind: "map", Key: key, Elem: of} }
	old := &shape{Kind: "object", Fields: map[string]field{
		"a": {Type: array(2, str)},
		"b": {Type: byKey("string", num)},
		"c": {Type: num},
		"d": {Type: &shape{Kind: "float64"}},
		"e": {Type: str},
		"f": {Type: str, OmitZero: true},
		"g": {Type: str},
		"h": {Type: &shape{Kind: "bool"}},
		"k": {Type: &shape{Kind: "bool"}}, // i already stands in for h
	}}
	now := &shape{Kind: "object", Fields: map[string]field{
		"a": {Type: array(3, num)},
		"b": {Type: byKey("int", str)},
		"c": {Type: str, Quoted: true, Required: true},
		"e": {Type: num, OmitZero: true},
		"f": {Type: str},
		"g": {Type: str, Under: true},
		"i": {Type: &shape{Kind: "bool"}, Required: true},
		"j": {Type: num},
	}}
	want := []string{
		"a had 2 elements and now has 3: " + fixVersion,
		"a[] was string and is now int: " + fixVersion,
		"the keys of b were string and are now int: " + fixVersion,
		"b[] was int and is now string: " + fixVersion,
		`field c is now workflow:"required", so a saved payload without it stops its run: ` + fixRequired,
		"field c changed the string option of its json tag, so neither side reads the other's: " + fixVersion,
		"field d (float64) is gone, so older code reads it as empty: " + fixVersion,
		"field e now leaves its zero value out of a saved call input, which stops waiting runs: " + fixInput,
		"e was string and is now int: " + fixVersion,
		"field f no longer leaves its zero value out of a saved call input, which stops waiting runs: " + fixOmit,
		"field g moved into or out of an embedded pointer, which leaves it out of a saved call input when nil and stops waiting runs: " + fixInput,
		"field h (bool) is now called i, so each side reads the other's as empty: " + fixVersion,
		"field k (bool) is gone, so older code reads it as empty: " + fixVersion,
		`field i is new and workflow:"required", so a saved payload without it stops its run: ` + fixRequired,
		"field j (int) is new in a saved call input and writes bytes at its zero value, which stops waiting runs: " + fixOmit,
	}
	if got := diff(old, now, "", true); !slices.Equal(got, want) {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
