package journal

import (
	"strings"
	"testing"
)

// A call without a key was made again by later attempts, and each made something: three
// parcels are booked. The plan shows the newest one, so a line of its own counts the others,
// for the run and for a child that starts again.
func TestAPlanCountsEveryBookingWithoutAKey(t *testing.T) {
	const beside = " too, with no key: that stands beside the newest one"
	book := func(n int, more ...func(*Record)) Record {
		return rec(int64(n), "book#0", StatusDone, append([]func(*Record){attempt(n)}, more...)...)
	}
	lost := func(r *Record) { r.Status, r.Definite = StatusFailed, false }
	refused := func(r *Record) { r.Status = StatusFailed }
	for name, c := range map[string]struct {
		first, second, now Record
		says               string // "": no such line
	}{
		"made by each":                  {book(1), book(2), book(3), "book#0 was done in attempts 1 and 2" + beside},
		"once before":                   {book(1, refused), book(2), book(3), "book#0 was done in attempt 2" + beside},
		"the newest had no answer":      {book(1), book(2), book(3, lost), "book#0 was done in attempt 1" + beside}, // attempt 2 has a line that says more
		"with a key":                    {book(1, keyed), book(2, keyed), book(3, keyed), ""},
		"it only looks":                 {book(1, readOnly), book(2, readOnly), book(3, readOnly), ""},
		"each with an input of its own": {book(1, request("i/book~hA#0")), book(2, request("i/book~hB#0")), book(3, request("i/book~hC#0")), ""},
	} {
		v := view(c.now)
		v.Attempt, v.Past = 3, []Stretch{older(1, c.first), older(2, c.second)}
		below := v
		below.Run, below.Key = "r_child", "i/child~hA#0"
		above := view(rec(1, "child#0", StatusFailed, kind(KindCall), request("i/child~hA#0")))
		above.Children = []ChildLink{{Run: "r_child", Record: "child#0", Identity: "i/child~hA#0"}}
		for _, at := range []struct {
			who, from string
			v         View
		}{{"", "book#0", v}, {"child child#0: ", "child#0", above}} {
			p, err := PlanReset(at.v, ResetRequest{From: at.from}, reader(map[RunID]View{"r_child": below}))
			if err != nil {
				t.Fatal(name, err)
			}
			notes, want := strings.Join(p.Notes, "\n"), at.who+c.says
			if strings.Contains(notes, beside) != (c.says != "") || c.says != "" && !strings.Contains(notes, want) {
				t.Errorf("%s, from %s: notes %q, want one with %q", name, at.from, p.Notes, c.says)
			}
			if n := strings.Count(notes, beside); n > 1 {
				t.Errorf("%s, from %s: %d lines count the older ones, want one", name, at.from, n)
			}
		}
	}
}
