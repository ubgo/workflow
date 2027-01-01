package journal

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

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

// unsent is a call of attempt 2 that sent nothing, and meant the request.
func unsent(seq int64, key string, k Kind, meant string, more ...func(*Record)) Record {
	return rec(seq, key, StatusFailed, append([]func(*Record){kind(k), definite, attempt(2), func(r *Record) { r.Meant = meant }}, more...)...)
}

// Attempt 1 called the child of A at part#0. Attempt 2 came to C first, and sent nothing for A.
// Its call part#1 is the one that goes on with the child of A, and a plan says so there.
func TestAPlanKnowsTheChildOfACallThatMovedAndSentNothing(t *testing.T) {
	const a, c = "i/part~hA#0", "i/part~hC#0"
	v := view(rec(2, "part#0", StatusDone, kind(KindCall), request(c), attempt(2)), unsent(3, "part#1", KindCall, a))
	v.Attempt, v.Children = 2, []ChildLink{{Run: "r_c", Record: "part#0", Identity: c}}
	was := older(1, rec(1, "part#0", StatusFailed, kind(KindCall), request(a)))
	was.Children = []ChildLink{{Run: "r_a", Record: "part#0", Identity: a}}
	v.Past = []Stretch{was}
	kids := map[RunID]View{
		"r_a": {Run: "r_a", Key: a, Status: RunFailed, Generation: 1, Attempt: 1, Records: []Record{does("charge#0", "o/charge", keyed)}},
		"r_c": {Run: "r_c", Key: c, Status: RunDone, Generation: 1, Attempt: 1},
	}
	const left = "part#1: if it is made with another input this time, child r_a stays as it is: charge#0 stands"
	for from, says := range map[string]bool{"part#0": true, "part#1": false} { // from part#1 no answer before it changes
		p, err := PlanReset(v, ResetRequest{From: from}, reader(kids))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(strings.Join(p.Notes, "\n"), left) != says {
			t.Errorf("from %s: notes %q, want %q among them: %v", from, p.Notes, left, says)
		}
	}
}

// NextKey names a Do that sent nothing: the note says where the older attempt made it.
func TestNextKeyOfACallThatMovedAndSentNothingSaysWhereItWasMade(t *testing.T) {
	const a = "i/charge~hA#0"
	v := view(rec(2, "charge#0", StatusDone, keyed, request("i/charge~hC#0"), attempt(2)), unsent(3, "charge#1", KindDo, a, keyed))
	v.Attempt, v.Past = 2, []Stretch{older(1, rec(1, "charge#0", StatusDone, keyed, request(a)))}
	p, err := PlanReset(v, ResetRequest{From: "charge#1", NextKey: []string{"charge#1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const says = "NextKey gives charge#1, there charge#0, of attempt 1 a new key"
	if !slices.Equal(p.Raises, []string{a}) || !slices.ContainsFunc(p.Notes, func(note string) bool {
		return strings.Contains(note, says) && strings.Contains(note, "makes a second one")
	}) {
		t.Errorf("raises %v, notes %q; want %s and %q", p.Raises, p.Notes, a, says)
	}
}

// Nobody knows whether the refund of attempt 1 was made. In attempt 2 it stood at another place
// and sent nothing. The way on is a reset from there, which sends it under its own key.
func TestTheWayToRepeatARefundThatMovedAndSentNothing(t *testing.T) {
	const back = "i/refund~hB#0"
	charge := rec(1, "b#0", StatusDone, keyed)
	v := view(charge, rec(2, "c#0", StatusFailed, keyed, attempt(2)), rec(3, "refund#0", StatusFailed, keyed, definite, attempt(2), request("i/refund~hC#0")),
		unsent(4, "refund#1", KindDo, back, keyed, undoes("b#0")))
	v.Attempt, v.Past = 2, []Stretch{older(1, charge, rec(3, "refund#0", StatusFailed, keyed, request(back), undoes("b#0")))}
	_, err := PlanReset(v, ResetRequest{From: "c#0"}, nil)
	var no *ForwardError
	if !errors.As(err, &no) {
		t.Fatalf("setting: a reset from c#0 would forget the refund: %v", err)
	}
	if no.Ways[0].Text != "reset from refund#1, which sends it again under its own key" {
		t.Errorf("ways %q", no.Ways)
	}
	followed(t, "moved", v, no, nil)
}
