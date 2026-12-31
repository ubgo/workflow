package workflowvet

import (
	"strings"
	"testing"
)

// taken is a flow whose version 2 takes over the waiting runs of version 1 and
// reads what they saved: a call's result, a child's and a signal. NEW1 to NEW3
// are the types version 2 reads them with.
const taken = `
type Res1 struct { Ref string }
type Res2 struct { NEW1 }
type Kid1 struct { Ref string }
type Kid2 struct { NEW2 }
type Sig1 struct { Ref string }
type Sig2 struct { NEW3 }
var sig1 = workflow.NewSignal[Sig1]("go")
var sig2 = workflow.NewSignal[Sig2]("go")
var kid1 = workflow.Define("kid", func(workflow.Ctx, string) (Kid1, error) { return Kid1{}, nil })
var kid2 = workflow.Define("kid2", func(workflow.Ctx, string) (Kid2, error) { return Kid2{}, nil })
var F2 = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	_, _ = workflow.Do(ctx, "charge", act[string, Res2]{}, in)
	_, _ = workflow.Run(ctx, "read", func(context.Context) (Res2, error) { return Res2{}, nil })
	_, _ = workflow.Call(ctx, "kid", kid2, in)
	_, err := workflow.Wait(ctx, "w", sig2)
	return "", err
}, workflow.Accepts(sig2), workflow.Version(2)TAKES)
`

const takenV1 = `
var F1 = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	_, _ = workflow.Do(ctx, "charge", act[string, Res1]{}, in)
	_, _ = workflow.Run(ctx, "read", func(context.Context) (Res1, error) { return Res1{}, nil })
	_, _ = workflow.Call(ctx, "kid", kid1, in)
	_, err := workflow.Wait(ctx, "w", sig1)
	return "", err
}, workflow.Accepts(sig1))
`

func TestUpgradeReadsSavedValues(t *testing.T) {
	const same, renamed, from = "Ref string", "Reference string", ", workflow.UpgradeFrom(1)"
	flows := func(res, kid, sig, takes string) string {
		return rep(taken, "NEW1", res, "NEW2", kid, "NEW3", sig, "TAKES", takes)
	}
	for name, c := range map[string]struct {
		flows string
		says  []string // each a finding's start and text; none: nothing is said
	}{
		"the same types":           {flows(same, same, same, from), nil},
		"a new optional field":     {flows(same+"; More string", same, same, from), nil},
		"a result renamed":         {flows(renamed, same, same, from), []string{"f v2 result charge: ", "f v2 result read: "}},
		"a child's result renamed": {flows(same, renamed, same, from), []string{"f v2 child result kid: "}},
		"a signal renamed":         {flows(same, same, renamed, from), []string{"f v2 signal go: "}},
		"a retyped field":          {flows("Ref int", same, same, from), []string{"f v2 result charge: ", "Ref was string and is now int"}},
		"a new required field":     {flows(same+"; Must string `workflow:\"required\"`", same, same, from), []string{"f v2 result charge: ", "Must is new"}},
		"no takeover":              {flows(renamed, renamed, renamed, ""), nil},
		"only the next generation": {flows(renamed, renamed, renamed, ", workflow.ContinueFrom(1)"), nil},
	} {
		check := func(where, got string) {
			for _, s := range c.says {
				if !strings.Contains(got, s) {
					t.Errorf("%s, %s: %q does not say %q", name, where, got, s)
				}
			}
			if len(c.says) == 0 && got != "" {
				t.Errorf("%s, %s: %s", name, where, got)
			}
			if strings.Contains(got, fixVersion) {
				t.Errorf("%s, %s: the version was raised already: %q", name, where, got)
			}
			if len(c.says) > 0 && !strings.Contains(got, "takes over the runs of version 1") {
				t.Errorf("%s, %s: %q does not say why", name, where, got)
			}
		}
		check("beside the old body", newRelease(t).check(c.flows+takenV1, Options{}))
		r := newRelease(t) // the usual upgrade: the old body is gone, and only the last release's snapshot knows its types
		if got := r.check(flows(same, same, same, "")+takenV1, Options{Update: true}); got != "" {
			t.Fatalf("setup: %s", got)
		}
		only(t, r, "f v1 ")
		check("after the old body went", r.check(c.flows, Options{Accept: endOf(c.flows)}))
	}
}

// UpgradeFrom(2) takes no run of version 1 over, so what version 1 saved is
// nobody's to read.
func TestUpgradeFromALaterVersion(t *testing.T) {
	src := rep(taken, "NEW1", "Reference string", "NEW2", "Ref string", "NEW3", "Ref string", "TAKES", ", workflow.UpgradeFrom(2)", "Version(2)", "Version(3)")
	if got := newRelease(t).check(src+takenV1, Options{}); got != "" {
		t.Fatal(got)
	}
}

// A field of the input that version 1 saved and version 2 lacks is read as
// empty too, also when the old body is gone.
func TestUpgradeReadsTheInput(t *testing.T) {
	const v1 = `
type In1 struct { Region, Day string }
var F1 = workflow.Define("f", func(workflow.Ctx, In1) (int, error) { return 0, nil })
`
	const v2 = `
type In2 struct { Day string }
var F2 = workflow.Define("f", func(workflow.Ctx, In2) (int, error) { return 0, nil }, workflow.Version(2), workflow.UpgradeFrom(1))
`
	r := newRelease(t)
	if got := r.check(v1, Options{Update: true}); got != "" {
		t.Fatal(got)
	}
	if got := r.check(v2, Options{}); !strings.Contains(got, "f v2 in: version 2 takes over the runs of version 1 (UpgradeFrom) and reads what they saved: field Region") {
		t.Fatalf("%q", got)
	}
}

// endOf accepts that version 1 is gone, where no body takes its runs over.
func endOf(flows string) []string {
	if strings.Contains(flows, "UpgradeFrom(1)") {
		return nil
	}
	return []string{"f v1 in"}
}

// only keeps the snapshot's keys that start with a prefix.
func only(t *testing.T, r *release, prefix string) {
	t.Helper()
	s, err := readSnapshot(r.dir)
	if err != nil {
		t.Fatal(err)
	}
	kept := snapshot{}
	for k, v := range s {
		if strings.HasPrefix(k.String(), prefix) {
			kept[k] = v
		}
	}
	if err := kept.write(r.dir); err != nil {
		t.Fatal(err)
	}
}

// An id that is an expression is known by its text only, so one written another
// way has no counterpart in the older version: the check cannot compare what the
// call saved, and says so. It says nothing of a call that is only gone, or new.
func TestUpgradeCannotPairABuiltID(t *testing.T) {
	const old = `
var F1 = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	id := "charge-" + in
	_ = id
	CALL
	return "", nil
})
`
	const now = `
var F2 = workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
	id, who := "charge-" + in, "charge-" + in
	_, _ = id, who
	CALL
	return "", nil
}, workflow.Version(2)TAKES)
`
	const kid = `
type Res1 struct { Ref string }
type Res2 struct { Reference string }
var kid1 = workflow.Define("kid", func(workflow.Ctx, string) (Res1, error) { return Res1{}, nil })
var kid2 = workflow.Define("kid2", func(workflow.Ctx, string) (Res2, error) { return Res2{}, nil })
`
	do := func(id, res string) string {
		return "_, _ = workflow.Do(ctx, " + id + ", act[string, " + res + "]{}, in)"
	}
	const from, says = ", workflow.UpgradeFrom(1)", "nothing is checked about it"
	for name, c := range map[string]struct {
		was, is, takes string
		says           string
	}{
		"renamed":              {do("id", "Res1"), do("who", "Res2"), from, "f v2 result who: "},
		"now a constant":       {do("id", "Res1"), do(`"charge"`, "Res2"), from, "f v2 result charge: "},
		"was a constant":       {do(`"charge"`, "Res1"), do("id", "Res2"), from, "f v2 result id: "},
		"in a Run":             {"_, _ = workflow.Run(ctx, id, func(context.Context) (Res1, error) { return Res1{}, nil })", "_, _ = workflow.Run(ctx, who, func(context.Context) (Res2, error) { return Res2{}, nil })", from, "f v2 result who: "},
		"in a child":           {"_, _ = workflow.Call(ctx, id, kid1, in)", "_, _ = workflow.Call(ctx, who, kid2, in)", from, "f v2 child result who: "},
		"both plain constants": {do(`"charge"`, "Res1"), do(`"pay"`, "Res2"), from, ""},
		"the same text":        {do("id", "Res1"), do("id", "Res1"), from, ""},
		"gone":                 {do("id", "Res1"), "", from, ""},
		"new":                  {"", do("who", "Res2"), from, ""},
		"new beside it":        {do("id", "Res1"), do("id", "Res1") + "\n\t" + do("who", "Res2"), from, ""},
		"gone beside one":      {do("id", "Res1") + "\n\t" + do(`id+"x"`, "Res1"), do("id", "Res1"), from, ""},
		"new beside two":       {do("id", "Res1") + "\n\t" + do("id", "Res1"), do("id", "Res1") + "\n\t" + do("id", "Res1") + "\n\t" + do("who", "Res2"), from, ""},
		"no takeover":          {do("id", "Res1"), do("who", "Res2"), "", ""},
	} {
		v1, v2 := kid+rep(old, "CALL", c.was), rep(now, "CALL", c.is, "TAKES", c.takes)
		look := func(where string, r *release, flows string) {
			r.write("app.go", app+flows)
			found, err := Check(Options{Dir: r.dir, Env: alone(), Accept: endOf(c.takes)}, ".")
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, f := range found {
				if strings.Contains(f.Message, says) {
					got = append(got, f.Message)
				}
			}
			if c.says == "" && len(got) > 0 || c.says != "" && (len(got) != 1 || !strings.HasPrefix(got[0], c.says)) {
				t.Errorf("%s, %s: %q, want one about %q", name, where, got, c.says)
			}
		}
		look("beside the old body", newRelease(t), v1+v2)
		r := newRelease(t)
		if got := r.check(v1, Options{Update: true}); got != "" {
			t.Fatalf("setup: %s", got)
		}
		look("after the old body went", r, kid+v2)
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
