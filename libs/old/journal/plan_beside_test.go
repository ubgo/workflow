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
	unclear := rec(1, "first#0", StatusFailed, keyed)
	second := rec(2, "second#0", StatusDone, keyed)
	unclearToo := rec(2, "second#0", StatusFailed, keyed)
	refusedToo, third := rec(2, "second#0", StatusFailed, definite, keyed), rec(3, "third#0", StatusDone, keyed)
	ship := rec(3, "ship#0", StatusFailed, definite, keyed)
	lostShip := rec(3, "ship#0", StatusFailed, keyed)
	for name, c := range map[string]struct {
		recs []Record
		from string
		says string // "": no note
	}{
		"refused, and another paid":          {[]Record{first, second, ship}, FromStart, "after first#0 failed, and made second#0:"},
		"nobody knows, and another paid":     {[]Record{unclear, second, ship}, FromStart, "after first#0 failed, and made second#0:"},
		"nobody knows of the last call":      {[]Record{first, second, lostShip}, FromStart, "and made second#0, ship#0 (nobody knows whether it was done):"},
		"another paid with no key":           {[]Record{first, rec(2, "second#0", StatusDone), ship}, FromStart, "made second#0:"},
		"two were refused":                   {[]Record{first, refusedToo, third}, FromStart, "after first#0, second#0 failed, and made third#0:"},
		"nobody knows of the second either":  {[]Record{first, unclearToo}, FromStart, "after first#0 failed, and made second#0 (nobody knows whether it was done):"},
		"a child was refused, another paid":  {[]Record{rec(1, "first#0", StatusFailed, definite, noEffect, kind(KindCall)), second, ship}, FromStart, "after first#0 failed, and made second#0:"},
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

// What was given back does not stand, so nobody has to hear of it.
func TestNothingStandsBesideAFailedCallWhenItWasGivenBack(t *testing.T) {
	recs := []Record{rec(1, "first#0", StatusFailed, definite, keyed), rec(2, "second#0", StatusDone, keyed)}
	for name, c := range map[string]struct {
		back []Record
		says bool
	}{
		"it stands":                       {nil, true},
		"it was given back":               {[]Record{rec(3, "refund#0", StatusDone, keyed, undoes("second#0"))}, false},
		"nobody knows whether it is back": {[]Record{rec(3, "refund#0", StatusFailed, keyed, undoes("second#0"))}, true},
	} {
		v := view(append(slices.Clone(recs), c.back...)...)
		text, err := v.besideFailed(v.stretches()[0], 0, nil)
		if err != nil || (text != "") != c.says {
			t.Errorf("%s: %q, %v", name, text, err)
		}
	}
}

// The second card was done in attempt 1 and refused under the same key in attempt 2: the
// charge of attempt 1 stands.
func TestAPlanNamesAnOlderChargeBesideAFailedCall(t *testing.T) {
	v := view(rec(3, "first#0", StatusFailed, definite, keyed, attempt(2)), rec(4, "second#0", StatusFailed, definite, keyed, attempt(2)))
	v.Attempt, v.Past = 2, []Stretch{older(1, rec(1, "first#0", StatusFailed, definite, keyed), rec(2, "second#0", StatusDone, keyed))}
	text, err := v.besideFailed(v.stretches()[0], 0, nil)
	if err != nil || !strings.Contains(text, "after first#0 failed, and made second#0:") {
		t.Errorf("%q, %v", text, err)
	}
}

// The same inside a child that starts again.
func TestAPlanNamesWhatStandsBesideACallOfAChild(t *testing.T) {
	kid := view(rec(1, "first#0", StatusFailed, definite, keyed), rec(2, "second#0", StatusDone, keyed), rec(3, "ship#0", StatusFailed, definite, keyed))
	kid.Run, kid.Parent = "kid", &Parent{Run: "r"}
	v := view(rec(1, "pay#0", StatusFailed, kind(KindCall), func(r *Record) { r.Request = "i/pay~h0#0" }))
	v.Children = []ChildLink{{Record: "pay#0", Run: "kid", Identity: "i/pay~h0#0"}}
	p, err := PlanReset(v, ResetRequest{From: "pay#0"}, func(RunID) (View, error) { return kid, nil })
	if err != nil {
		t.Fatal(err)
	}
	if notes := strings.Join(p.Notes, "\n"); !strings.Contains(notes, "child pay#0: the body went on after first#0 failed, and made second#0:") {
		t.Errorf("no note on the charge of the child's second card: %s", notes)
	}
}

// A child that a prune deleted cannot start again. The error of its call tells the operator
// to look at the provider, and names the reset that makes a new child.
func TestTheCallOfAPrunedChildSaysWhatToDo(t *testing.T) {
	const from = `reset run r from `
	for name, c := range map[string]struct {
		call string
		size int
		want string
	}{
		"a Call":              {"pay#0", 0, from + `pay#0 with NextKey("pay#0")`},
		"one item of a Spawn": {"parts#0", 2, from + `parts#0 with NextKey("parts#0/ab12#0")`},
	} {
		t.Run(name, func(t *testing.T) {
			parent := newRun(BeginRequest{Run: "r"})
			at := Address{Instance: "i", Attempt: 2, Key: c.call}
			start := &childStart{parent: parent, at: at, req: BeginRequest{
				Pruned: &PrunedChild{Run: "gone", Status: RunDone},
				Parent: &Parent{Run: "r", Identity: "i/parts/ab1234567890abcd#0", Size: c.size},
			}}
			text := start.missing().Error()
			for _, want := range []string{"child run gone was pruned after it ended done", "Look at the provider first", c.want} {
				if !strings.Contains(text, want) {
					t.Errorf("the error does not say %q: %s", want, text)
				}
			}
		})
	}
}
