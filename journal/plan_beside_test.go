package journal

import (
	"slices"
	"strings"
	"testing"
)

// The first card was refused, and the second one paid. A reset asks the first again under
// a new key: when it pays now, the body never comes to the second, whose charge stands.
func TestAPlanNamesWhatStandsBesideACallThatMayWorkNow(t *testing.T) {
	first := rec(1, "first#0", StatusFailed, definite, keyed)
	second := rec(2, "second#0", StatusDone, keyed)
	refusedToo, third := rec(2, "second#0", StatusFailed, definite, keyed), rec(3, "third#0", StatusDone, keyed)
	ship := rec(3, "ship#0", StatusFailed, keyed)
	for name, c := range map[string]struct {
		recs []Record
		from string
		says string // "": no note
	}{
		"refused, and another paid":          {[]Record{first, second, ship}, FromStart, "after first#0 failed, and did second#0:"},
		"nobody knows, and another paid":     {[]Record{rec(1, "first#0", StatusFailed, keyed), second, ship}, FromStart, "after first#0 failed, and did second#0:"},
		"another paid with no key":           {[]Record{first, rec(2, "second#0", StatusDone), ship}, FromStart, "did second#0:"},
		"two were refused":                   {[]Record{first, refusedToo, third}, FromStart, "after first#0, second#0 failed, and did third#0:"},
		"the refused one stays":              {[]Record{first, second, ship}, "second#0", ""},
		"nothing was done after the refusal": {[]Record{rec(1, "a#0", StatusDone, keyed), rec(2, "b#0", StatusFailed, keyed)}, FromStart, ""},
		"what came after only reads":         {[]Record{first, rec(2, "look#0", StatusDone, readOnly)}, FromStart, ""},
		"what failed only reads":             {[]Record{rec(1, "look#0", StatusFailed, definite, readOnly), second}, FromStart, ""},
		"what came after has no effect":      {[]Record{first, rec(2, "count#0", StatusDone, noEffect)}, FromStart, ""},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := PlanReset(view(c.recs...), ResetRequest{From: c.from}, nil)
			if err != nil {
				t.Fatal(err)
			}
			i := slices.IndexFunc(p.Notes, func(n string) bool { return strings.Contains(n, "stands beside it") })
			if c.says == "" && i >= 0 || c.says != "" && (i < 0 || !strings.Contains(p.Notes[i], c.says)) {
				t.Errorf("want a note with %q; the notes are %q", c.says, p.Notes)
			}
		})
	}
}

// The same inside a child that starts again.
func TestAPlanNamesWhatStandsBesideACallOfAChild(t *testing.T) {
	kid := view(rec(1, "first#0", StatusFailed, definite, keyed), rec(2, "second#0", StatusDone, keyed), rec(3, "ship#0", StatusFailed, keyed))
	kid.Run, kid.Parent = "kid", &Parent{Run: "r"}
	v := view(rec(1, "pay#0", StatusFailed, kind(KindCall), func(r *Record) { r.Request = "i/pay~h0#0" }))
	v.Children = []ChildLink{{Record: "pay#0", Run: "kid", Identity: "i/pay~h0#0"}}
	p, err := PlanReset(v, ResetRequest{From: "pay#0"}, func(RunID) (View, error) { return kid, nil })
	if err != nil {
		t.Fatal(err)
	}
	if notes := strings.Join(p.Notes, "\n"); !strings.Contains(notes, "child pay#0: the body went on after first#0 failed, and did second#0:") {
		t.Errorf("no note on the charge of the child's second card: %s", notes)
	}
}
