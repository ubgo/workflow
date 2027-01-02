package journal

import (
	"strings"
	"testing"
)

// A child charged in its second generation (ContinueAsNew). Its parent started it again, and it
// came to a second generation once more. When that one began with another input it has another
// instance, and nothing of it asks for the older charge. The charge stands all the same, so the
// plan of a reset of the child alone names it. What nobody knows of is named too.
func TestAPlanNamesAChargeOfAnotherGenerationWithItsNumber(t *testing.T) {
	for name, c := range map[string]struct {
		older  string // the instance of the second generation of attempt 1
		lost   bool   // nobody knows whether that charge was made
		pruned bool
	}{
		"the same input":            {"j", false, false},
		"the same input, no answer": {"j", true, false},
		"another input":             {"k", false, false},
		"another input, no answer":  {"k", true, false},
		"another input, pruned":     {"k", false, true},
	} {
		was := rec(2, "charge#0", StatusDone, keyed, func(r *Record) { r.Request = c.older + "/charge~h0#0" })
		if c.lost {
			was.Status, was.Definite, was.KeyUse = StatusFailed, false, KeyOpen
		}
		now := rec(5, "ship#0", StatusFailed, keyed, attempt(2), func(r *Record) { r.Request = "j/ship~h0#0" })
		older, want := Stretch{Instance: c.older, Generation: 2, Attempt: 1, Called: true, Records: []Record{was}}, "charge#0"
		if c.pruned {
			older, want = Stretch{Generation: 2, Attempt: 1, Pruned: &PrunedStretch{Instance: c.older, Stood: true}}, "generation 2"
		}
		v := View{Run: "r", Status: RunFailed, FirstInstance: "i", Instance: "j", Generation: 2, Attempt: 2, Records: []Record{now}, Past: []Stretch{
			{Instance: "i", Generation: 1, Attempt: 1, Called: true},
			older,
			{Instance: "i", Generation: 1, Attempt: 2, Called: true, Continued: true},
		}}
		if n := len(v.Stands()); n != 2 { // the older charge, and the parcel of which nobody knows
			t.Fatalf("%s: setting: %d things stand", name, n)
		}
		p, err := PlanReset(v, ResetRequest{From: FromStart}, nil)
		if err != nil {
			t.Fatal(name, err)
		}
		said := 0
		for _, line := range append(p.Notes, p.Unknown...) {
			if strings.Contains(line, want) && strings.Contains(line, "attempt 1") {
				said++
			}
		}
		if said != 1 {
			t.Errorf("%s: %d lines of the plan name the charge of attempt 1, want one: %q, %q", name, said, p.Notes, p.Unknown)
		}
	}
}
