package journal

import (
	"strings"
	"testing"
)

// Attempt 1 charged, and attempt 2 was refused that charge with another input and gave the
// older one back, but nobody can say whether that refund covers it. A note that says that
// the charge stands would make somebody refund it a second time by hand. The same for a
// charge of a child that was left behind.
func TestANoteTellsWhatMayHaveBeenGivenBack(t *testing.T) {
	const said, other = "may have been given back", "i/pay~hB#0"
	pay := func(k Kind, request string, seq int64, n int, status Status) Record {
		return rec(seq, "pay#0", status, keyed, definite, attempt(n), func(r *Record) { r.Kind, r.Request = k, request })
	}
	refund := rec(3, "refund#0", StatusDone, keyed, undoes("pay#0"), attempt(2))
	mail := rec(4, "mail#0", StatusFailed, keyed, attempt(2))
	for name, k := range map[string]Kind{"pay#0 of attempt 1 is done": KindDo, "left child r_old behind (charge#0": KindCall} {
		was, now := pay(k, "i/pay~hA#0", 1, 1, StatusDone), pay(k, other, 2, 2, StatusFailed)
		v := view(now, refund, mail)
		v.Attempt, v.Past = 2, []Stretch{older(1, was)}
		if k == KindCall {
			v.Past[0].Children = []ChildLink{{Run: "r_old", Record: "pay#0", Identity: was.Request}}
			v.Children = []ChildLink{{Run: "r_new", Record: "pay#0", Identity: other}}
		}
		p, err := PlanReset(v, ResetRequest{From: "mail#0"}, reader(map[RunID]View{
			"r_old": {Run: "r_old", Key: was.Request, Status: RunDone, Generation: 1, Attempt: 1, Records: []Record{does("charge#0", "o/charge", keyed)}},
			"r_new": {Run: "r_new", Key: other, Status: RunFailed, Generation: 1, Attempt: 1},
		}))
		if err != nil {
			t.Fatal(name, err)
		}
		notes := strings.Join(p.Notes, "\n")
		if strings.Contains(notes, "stands") || !strings.Contains(notes, name) || !strings.Contains(notes, said) {
			t.Errorf("notes %q, want %q with %q", notes, name, said)
		}
		listed := false
		for _, e := range p.Effects {
			listed = listed || e.State == EffectMayBeGivenBack && strings.Contains(string(e.State), said)
		}
		if !listed {
			t.Errorf("%s: the effects are %+v", name, p.Effects)
		}
	}
}
