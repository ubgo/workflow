package journal

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// A child charges and continues as new. Its second generation fails, is reset, and ends
// done. The parent gives the call back, which covers the charge of the first generation.
// The end of a run that the first generation had started may come at any time: it changes
// nothing about the charge.
func TestALateEndDoesNotUncoverAnEndedGeneration(t *testing.T) {
	for _, late := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		w.deliver("go")
		k := w.runs["k"]
		first := Address{Instance: k.Instance, Attempt: 1, Key: "g#0"}
		l := w.work("k")
		charge := Record{Key: "a#0", ID: "a", Kind: KindDo, Status: StatusDone, Definite: true, Keyed: true, Request: "i/a", Attempt: 1}
		w.no(w.st.Put(bg, "k", l, charge))
		w.continueChild(l)

		l = w.work("k")
		w.no(w.st.Put(bg, "k", l, Record{Key: "b#0", ID: "b", Kind: KindRun, Status: StatusFailed, ReadOnly: true, Attempt: 1}))
		w.settle("k", l, Settlement{Status: RunFailed, Err: &SavedError{Msg: "no"}, Anchor: "b#0"})
		if late {
			w.no(k.deliver(Record{ID: first.EndSignal(), DeliveryID: "late", Output: []byte(`{}`), At: w.now}, w.now))
		}
		b, err := w.st.Begin(bg, BeginRequest{Run: "k", Operator: true, Now: w.now})
		w.no(err)
		_, err = w.st.Reset(bg, "k", b.Lease, ResetRequest{From: "b#0", Now: w.now})
		w.no(err)
		w.done("k")
		if k.Generation != 2 || k.Attempt != 2 || k.Status != RunDone {
			t.Fatalf("setting: the child is %s in generation %d, attempt %d", k.Status, k.Generation, k.Attempt)
		}

		w.no(w.st.Put(bg, "p", w.lease,
			Record{Key: "c#0", ID: "c", Kind: KindCall, Status: StatusDone, Definite: true, Request: "key", Attempt: 1},
			Record{Key: "u#0", ID: "u", Kind: KindDo, Status: StatusDone, Definite: true, Keyed: true, Request: "i/u", Compensates: "c#0", Attempt: 1,
				Started: w.now.Add(time.Minute)}))
		read := func(id RunID) (View, error) { return w.st.View(bg, id) }
		seen := false
		w.no(Standings(read, "p", func(s Standing) error {
			if s.Run == "k" && s.Record.Key == "a#0" {
				seen = true
				if s.Word != UndoneDone {
					t.Errorf("late end %v: the charge of generation 1 has the word %q, want %q", late, s.Word, UndoneDone)
				}
			}
			return nil
		}))
		if !seen {
			t.Fatalf("setting: late end %v: the charge is not among the standings", late)
		}
	}
}

// secondGeneration makes a parent whose child charged with no key in its second
// generation, started g there, and was started again by a reset of the parent. It returns
// the call that started g.
func (w *world) secondGeneration() Address {
	w.t.Helper()
	w.create(w.req)
	w.deliver("go")
	w.continueChild(w.work("k"))
	l := w.work("k")
	w.no(w.st.Put(bg, "k", l, Record{Key: "a#0", ID: "a", Kind: KindDo, Status: StatusDone, Definite: true, Request: "i2/a", Attempt: 1}))
	at := Address{Instance: w.runs["k"].Instance, Attempt: 1, Key: "g#0"}
	w.settle("k", l, Settlement{Status: RunWaiting})
	w.resetParent()
	w.create(w.req)
	if k := w.runs["k"]; k.Generation != 1 || k.Attempt != 2 {
		w.t.Fatalf("setting: the child is in generation %d, attempt %d", k.Generation, k.Attempt)
	}
	return at
}

// The plan of the next reset names the charge of generation 2, whether or not the end of a
// run that this generation had started came after the child started again.
func TestALateEndDoesNotHideAChargeFromAPlan(t *testing.T) {
	for _, late := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		at := w.secondGeneration()
		k := w.runs["k"]
		w.done("k")
		if late {
			before := len(k.Past)
			w.no(k.deliver(Record{ID: at.EndSignal(), DeliveryID: "late", Output: []byte(`{}`), At: w.now}, w.now))
			if len(k.Past) != before {
				t.Errorf("the late end made a stretch of its own: %d, there were %d", len(k.Past), before)
			}
		}
		read := func(id RunID) (View, error) { return w.st.View(bg, id) }
		p, err := read("p")
		w.no(err)
		plan, err := PlanReset(p, ResetRequest{From: "c#0"}, read)
		w.no(err)
		if notes := strings.Join(plan.Notes, "\n"); !strings.Contains(notes, "g2/a#0") {
			t.Errorf("late end %v: the plan does not name the charge of generation 2: %q", late, notes)
		}
	}
}

// A child that starts again may come to a second generation 2, with another input. What the
// first one did is not told to a pass of the other: a Run has the same name in both.
func TestAPassIsNotToldOfAnotherGenerationWithItsNumber(t *testing.T) {
	for _, same := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		x := Record{Key: "x#0", ID: "x", Kind: KindRun, Status: StatusDone, Definite: true}
		second := func(instance string) Lease {
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, Continue: &Continue{Input: []byte(`{}`), Codec: JSONCodec, Instance: instance}})
			return w.work("k")
		}
		l := second("i_a")
		x.Attempt = 1
		w.no(w.st.Put(bg, "k", l, x))
		w.settle("k", l, Settlement{Status: RunWaiting})
		w.resetParent()
		w.create(w.req)
		l = second(map[bool]string{false: "i_b", true: "i_a"}[same])
		w.no(w.st.Put(bg, "k", l, Record{Key: "b#0", ID: "b", Kind: KindRun, Status: StatusFailed, Definite: true, Attempt: 2}))
		w.settle("k", l, Settlement{Status: RunFailed, Err: &SavedError{Msg: "no"}, Anchor: "b#0"})
		b, err := w.st.Begin(bg, BeginRequest{Run: "k", Operator: true, Now: w.now})
		w.no(err)
		_, err = w.st.Reset(bg, "k", b.Lease, ResetRequest{From: "b#0", Now: w.now})
		w.no(err)
		if k := w.runs["k"]; k.Generation != 2 || k.Attempt != 3 {
			t.Fatalf("setting: the child is in generation %d, attempt %d", k.Generation, k.Attempt)
		}
		stood := w.runs["k"].stood()
		if told := slices.ContainsFunc(stood, func(c StoodCall) bool { return c.Key == x.Key }); told != same {
			t.Errorf("the same generation %v: the pass is told of x#0: %v", same, told)
		}
	}
}

// An end that comes to a generation whose attempt was pruned changes nothing, also when a
// later attempt of the same generation is kept.
func TestALateEndOfAPrunedAttemptChangesNothing(t *testing.T) {
	st := &RunState{StateGeneration: StateGeneration{Instance: "i1", Generation: 1}, StateAttempt: StateAttempt{Attempt: 2}}
	st.Run = "k"
	st.Past = []*PastState{{Generation: 1, Attempt: 1, Pruned: &PrunedStretch{Children: 1}}}
	if err := st.deliver(Record{ID: Address{Instance: "i1", Attempt: 1, Key: "g#0"}.EndSignal(), DeliveryID: "late"}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if len(st.Past) != 1 || len(st.Past[0].Records) != 0 || len(st.SignalCount) != 0 || len(st.Signals) != 0 {
		t.Errorf("history %+v, counts %v", st.Past[0], st.SignalCount)
	}
}

// sameStretch names two parts of a history that are of one attempt in one generation, or
// that are not in order: "" when there are none.
func sameStretch(st *RunState) string {
	for i, p := range st.Past {
		if i == 0 {
			continue
		}
		if was := st.Past[i-1]; p.Attempt < was.Attempt || p.Attempt == was.Attempt && p.Generation <= was.Generation {
			return fmt.Sprintf("run %s: generation %d of attempt %d comes after generation %d of attempt %d",
				st.Run, p.Generation, p.Attempt, was.Generation, was.Attempt)
		}
	}
	return ""
}

// What two dead tries of a job wrote, and what the third left, is one part of the history.
func TestAJobHasOneHistoryForEachAttempt(t *testing.T) {
	w := newWorld(t, shapes[0])
	w.create(w.req)
	for range 2 { // each worker dies after its event
		w.no(w.st.Put(bg, "k", w.work("k"), Record{Key: "try#0", ID: "try", Kind: KindEvent, Status: StatusDone, Attempt: 1}))
	}
	w.settle("k", w.work("k"), Settlement{Status: RunFailed, Err: &SavedError{Msg: "no"}})
	b, err := w.st.Begin(bg, BeginRequest{Run: "k", Operator: true, Now: w.now})
	w.no(err)
	_, err = w.st.Reset(bg, "k", b.Lease, ResetRequest{From: FromBody, Now: w.now})
	w.no(err)
	k := w.runs["k"]
	if len(k.Past) != 1 || len(k.Past[0].Records) != 2 || k.Past[0].BodyEnd == "" {
		t.Errorf("the history has %d parts: %+v; want one, with 2 events and the end of the body", len(k.Past), k.Past)
	}
}

// The events of a job's dead try stay beside the calls of the try that came after it, and
// one may have the key of a call there: who asks for the call gets the call.
func TestACallIsFoundBesideAnEventWithItsKey(t *testing.T) {
	s := Stretch{Records: []Record{{Key: "pay#0", Kind: KindEvent, Status: StatusDone}, {Key: "pay#0", Kind: KindDo, Status: StatusDone}}}
	if r := s.record("pay#0"); r.Kind != KindDo {
		t.Errorf("found a record of kind %s", r.Kind)
	}
}

// The history is in order, the oldest first, also when an older attempt gets its part
// after a later one, and an attempt that has a part gets no second one.
func TestAPartOfTheHistoryHasItsPlace(t *testing.T) {
	st := &RunState{}
	for _, at := range [][2]int{{1, 1}, {2, 1}, {2, 3}, {1, 4}, {2, 2}, {1, 1}, {2, 3}, {2, 4}, {1, 3}} { // generation, attempt
		if p := st.stretchFor("i", at[0], at[1]); p.Generation != at[0] || p.Attempt != at[1] {
			t.Fatalf("asked for %v, got generation %d, attempt %d", at, p.Generation, p.Attempt)
		}
	}
	if two := sameStretch(st); two != "" || len(st.Past) != 7 {
		t.Errorf("%d parts, want 7: %s", len(st.Past), two)
	}
}
