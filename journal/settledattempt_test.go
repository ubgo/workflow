package journal

import (
	"strings"
	"testing"
)

// A compensation that earlier resets kept is a record of an older attempt than
// the run's: what an operator settled about it holds as long as that record says
// the same, whichever attempt the run is in by now.
func TestSettledHoldsForAKeptCompensation(t *testing.T) {
	charge := Record{Key: "charge#0", ID: "charge", Kind: KindDo, Request: "r/charge", Keyed: true, Status: StatusDone, Attempt: 1}
	refund := Record{Key: "back#0", ID: "back", Kind: KindDo, Request: "r/back", Keyed: true, Status: StatusDone, Attempt: 1, Compensates: "charge#0"}
	recs := []Record{charge, refund}
	recs[0].Compensation = charge.settled(recs, 3)
	if _, undone := undoneBy(recs[0], recs, 4); undone {
		t.Errorf("the operator's answer is lost: %+v", recs[0].Compensation)
	}
	if by, ok := recs[0].standsSettled(recs, 4); !ok || len(by) != 1 {
		t.Errorf("it no longer says that it stands: %v", by)
	}
}

// View says that a job's body read its key: without it a plan would warn of a
// repeat that its provider matches.
func TestAKeyedJobIsNoRepeatWithoutAKey(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		w.settle("k", w.work("k"), Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec, BodyKeyed: keyed, BodyUnsure: false})
		w.settle("p", w.lease, Settlement{Status: RunWaiting})
		v, err := w.st.View(bg, "p")
		w.no(err)
		p, err := PlanReset(v, ResetRequest{From: "c#0", Now: w.now}, func(id RunID) (View, error) { return w.st.View(bg, id) })
		w.no(err)
		if told := len(p.Notes) > 0; told == keyed {
			t.Errorf("it read its key %v: notes %q", keyed, p.Notes)
		}
	}
}

// What a child gave back itself is no repeat: its own note says what becomes of it.
func TestAGivenBackEffectIsNoRepeatWithoutAKey(t *testing.T) {
	for _, back := range []bool{false, true} {
		charge := Record{Key: "charge#0", ID: "charge", Kind: KindDo, Request: "k/charge", Status: StatusDone, Attempt: 1}
		recs := []Record{charge}
		if back {
			recs = append(recs, Record{Key: "back#0", ID: "back", Kind: KindDo, Request: "k/back", Keyed: true, Status: StatusDone, Attempt: 1, Compensates: "charge#0"})
		}
		k := View{Run: "k", Status: RunDone, Attempt: 1, Generation: 1, Records: recs}
		p := View{Run: "p", Status: RunFailed, Attempt: 1, Generation: 1, Children: []ChildLink{{Record: "c#0", Run: "k", Identity: "key"}},
			Records: []Record{{Key: "c#0", ID: "c", Kind: KindCall, Request: "key", Status: StatusDone, Attempt: 1, Seq: 1}}}
		plan, err := PlanReset(p, ResetRequest{From: "c#0"}, reader(map[RunID]View{"k": k}))
		if err != nil {
			t.Fatal(err)
		}
		if told := strings.Contains(strings.Join(plan.Notes, "\n"), "charge#0 is done, and is made again with no key"); told == back {
			t.Errorf("given back %v: notes %q", back, plan.Notes)
		}
	}
}
