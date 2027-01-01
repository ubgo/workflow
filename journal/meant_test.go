package journal

import "testing"

// A refund may be linked to a call that sent nothing, so the generation that holds such a call
// stays as long as the older attempt that made the request it meant.
func TestACallThatSentNothingIsNeededByTheOneItStandsFor(t *testing.T) {
	for name, c := range map[string]struct {
		meant string
		want  bool
	}{"the request of the older attempt": {"i/pay~hA#0", true}, "another one": {"i/pay~hN#0", false}, "nobody knows": {"", false}} {
		late := rec(2, "pay#1", StatusFailed, attempt(2), definite, func(r *Record) { r.Request, r.Meant = "", c.meant })
		late.Definite = true
		st := &RunState{}
		st.Past = []*PastState{
			{Instance: "i", Generation: 1, Attempt: 1, Records: []*Stored{{Record: does("pay#0", "i/pay~hA#0", keyed)}}},
			{Instance: "i", Generation: 1, Attempt: 2, Records: []*Stored{{Record: late}}},
		}
		if got := st.isNeededByOlder([]int{1}); got != c.want {
			t.Errorf("%s: needed %v, want %v", name, got, c.want)
		}
	}
}

// The older work of a call that sent nothing is found by what it meant, at any place, and never
// for sure; where nobody knows what it meant, by its place.
func TestWhatACallThatSentNothingStandsFor(t *testing.T) {
	a, b := does("pay#0", "i/pay~hA#0", keyed), does("pay#1", "i/pay~hB#0", keyed)
	for name, c := range map[string]struct {
		key, meant string
		ofA, ofB   bool
	}{
		"A, at its place":     {"pay#0", a.Request, true, false},
		"A, at a new place":   {"pay#2", a.Request, true, false},
		"A, where B was":      {"pay#1", a.Request, true, true}, // the flow was told of B too
		"a new item":          {"pay#2", "i/pay~hN#0", false, false},
		"nobody knows, at B":  {"pay#1", "", false, true},
		"nobody knows, apart": {"pay#2", "", false, false},
	} {
		late := rec(9, c.key, StatusFailed, attempt(2), definite, func(r *Record) { r.Request, r.Meant = "", c.meant })
		v := view(late)
		v.Attempt, v.Past = 2, []Stretch{older(1, a, b)}
		for _, x := range []struct {
			e    Record
			want bool
		}{{a, c.ofA}, {b, c.ofB}} {
			work := v.sameWork(x.e, v.Past[0])
			if got := len(work) == 2; got != x.want || got && work[1].sure {
				t.Errorf("%s: it stands for %s: %v, want %v, and never for sure: %+v", name, x.e.Key, got, x.want, work)
			}
		}
	}
}
