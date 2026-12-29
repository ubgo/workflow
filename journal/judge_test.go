package journal

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// A payment that was replaced, or is about to be: what its parent asks about it.
func paidBy(kid View, declines int) (View, ReadRun) {
	call := does("pay#0", "id", func(r *Record) { r.Kind, r.Status, r.Definite, r.Seq = KindCall, StatusFailed, false, 1 })
	p := View{Run: "p", Status: RunFailed, Generation: 1, Attempt: 1, Records: []Record{call}, Children: []ChildLink{{Run: "kid", Record: "pay#0", Identity: "id"}}}
	if declines > 0 {
		p.Declines = map[string]int{"id": declines}
	}
	runs := map[RunID]View{"below": {Run: "below", Status: RunWaiting, Attempt: 1, Generation: 1}}
	if kid.Run != "" {
		runs[kid.Run] = kid
	}
	return p, reader(runs)
}

// A yes is about what a run did, so it cannot be given while the run, or one
// below it, may still do more.
func TestAYesIsForARunThatEnded(t *testing.T) {
	kid := View{Run: "kid", Status: RunFailed, Attempt: 1, Generation: 1, Records: []Record{does("card#0", "kid/card")}}
	parent := func(kid View) string {
		_, read := paidBy(kid, 0)
		st := RunState{Accepted: map[RunID]string{"kid": "an older yes"}}
		if err := st.accept(read, []RunID{"kid"}); err != nil {
			t.Fatal(err)
		}
		return st.Accepted["kid"]
	}
	if yes := parent(kid); yes == "" || yes == "an older yes" {
		t.Errorf("the yes for a run that ended is %q", yes)
	}
	live := kid
	live.Status = RunWaiting
	if yes := parent(live); yes != "" {
		t.Error("a yes was saved for a run that may still act")
	}
	below := kid
	below.Children = []ChildLink{{Run: "below", Record: "k#0", Identity: "k"}}
	if yes := parent(below); yes != "" {
		t.Error("a yes was saved while a run below it may still act")
	}
}

// Nobody can say what a run that is gone did: that is a question, for a new
// child in its place.
func TestAReplacedRunThatIsGoneIsAsked(t *testing.T) {
	p, read := paidBy(View{Run: "newer", Key: "id", Status: RunFailed, Attempt: 1, Generation: 1}, 1)
	p.Children = append(p.Children, ChildLink{Run: "newer", Record: "pay#0", Identity: "id"})
	_, err := PlanReset(p, ResetRequest{From: "pay#0"}, read)
	if err == nil || !strings.Contains(err.Error(), "child pay#0 (kid) is gone, so nobody can say what it made") || !strings.Contains(err.Error(), `NextKey("pay#0")`) {
		t.Errorf("the plan says %v", err)
	}
	if _, err := PlanReset(p, ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, read); err != nil {
		t.Errorf("its own way on: %v", err)
	}
}

// NextKey asks the runs below the replaced child to stop, a detached one too: a
// new child would start a second one beside it.
func TestNextKeyStopsADetachedRunBelow(t *testing.T) {
	for detached, stops := range map[bool]string{true: "[below]", false: "[]"} { // the other is asked through the run that started it
		kid := View{Run: "kid", Status: RunFailed, Attempt: 1, Generation: 1,
			Records:  []Record{does("k#0", "k", func(r *Record) { r.Kind = KindSpawn })},
			Children: []ChildLink{{Run: "below", Record: "k#0", Identity: "k", Detached: detached}}}
		p, read := paidBy(kid, 0)
		plan, err := PlanReset(p, ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, read)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(plan.stop) != stops || !strings.Contains(strings.Join(plan.Notes, "\n"), "below may still act and is asked to stop") {
			t.Errorf("detached %v: it stops %v and says %q", detached, plan.stop, plan.Notes)
		}
	}
}

// An item that only an older list had is not asked about while the newest list
// is without it, unless that list is still being started.
func TestAsksOfAnItem(t *testing.T) {
	link := func(id string) ChildLink { return ChildLink{Run: RunID("r_" + id), Record: "s#0", Identity: id} }
	for status, want := range map[Status]bool{StatusDone: false, StatusRunning: true} {
		s := does("s#0", "", func(r *Record) { r.Kind, r.Status, r.Attempt = KindSpawn, status, 2 })
		v := View{Instance: "i", Generation: 1, Attempt: 2, Records: []Record{s}, Children: []ChildLink{link("new")},
			Past: []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Children: []ChildLink{link("new"), link("old")}}}}
		if got := v.asksOf(s, "old"); got != want {
			t.Errorf("a list that is %s: asks about an item of the one before it: %v, want %v", status, got, want)
		}
		if !v.asksOf(s, "new") || v.asksOf(s, "never") {
			t.Errorf("a list that is %s: an item it has, or one no list had, is judged wrong", status)
		}
	}
}

// A run whose own refund is under way is waited for when a cancel is on its way
// to it, whoever sent that: by this reset, or before.
func TestARunThatStillRefundsIsStopping(t *testing.T) {
	refund := does("u#0", "i/u", undoes("a#0"), func(r *Record) { r.Status, r.Definite = StatusRunning, false })
	for _, c := range []struct{ asked, stops, want bool }{{false, false, false}, {true, false, true}, {false, true, true}} {
		v := View{Run: "r", Status: RunRunning, Attempt: 1, Generation: 1, CancelAsked: c.asked, Records: []Record{does("a#0", "i/a"), refund}}
		u := v.undone()
		if len(u) != 1 {
			t.Fatal(u)
		}
		runs, err := v.undoing(reader(nil), u[0], c.stops, func(x Standing) bool { return x.Stopping })
		if err != nil || (len(runs) == 1) != c.want {
			t.Errorf("asked before %v, asked now %v: waits for %v, %v", c.asked, c.stops, runs, err)
		}
	}
}

// KeepCompensated is refused while what gives the effect back may still act, for
// an effect of the run itself as for one of its child.
func TestNoWordOnARefundThatStillRuns(t *testing.T) {
	saga := func(run RunID, link ChildLink) View {
		return View{Run: run, Status: RunFailed, Attempt: 1, Generation: 1, Children: []ChildLink{link}, Records: []Record{
			does("a#0", string(run)+"/a", func(r *Record) { r.Seq, r.Keyed = 1, true }),
			does("u#0", string(run)+"/u", undoes("a#0"), func(r *Record) { r.Seq, r.Kind, r.Status, r.Definite = 2, KindCall, StatusFailed, false })}}
	}
	for status, refused := range map[RunStatus]bool{RunRunning: true, RunFailed: false} {
		void := View{Run: "void", Status: status, Attempt: 1, Generation: 1, Records: []Record{does("v#0", "void/v", func(r *Record) { r.Status, r.Definite = StatusFailed, false })}}
		own := saga("own", ChildLink{Run: "void", Record: "u#0", Identity: "own/u"})
		top := View{Run: "top", Status: RunFailed, Attempt: 1, Generation: 1, Children: []ChildLink{{Run: "own", Record: "kid#0", Identity: "id"}},
			Records: []Record{does("kid#0", "id", func(r *Record) { r.Seq, r.Kind, r.Status, r.Definite = 1, KindCall, StatusFailed, false })}}
		read := reader(map[RunID]View{"void": void, "own": own})
		for name, c := range map[string]struct {
			v   View
			req ResetRequest
		}{
			"its own":      {own, ResetRequest{From: "u#0", KeepCompensated: []string{"a#0"}}},
			"of its child": {top, ResetRequest{From: "kid#0", KeepCompensated: []string{"kid#0/a#0"}}},
		} {
			_, err := PlanReset(c.v, c.req, read)
			if got := err != nil && strings.Contains(err.Error(), "run void still works on giving it back: wait for that run to end, or cancel it, then reset again"); got != refused || err != nil && !got {
				t.Errorf("%s, the refund %s: %v", name, status, err)
			}
		}
	}
}

// LastPass is when a run last could act: each end of a pass moves it, and what
// an operator does to a run that nothing works on does not.
func TestLastPass(t *testing.T) {
	for name, c := range map[string]struct {
		end   func(w *world, l Lease)
		moves bool
	}{
		"it ended": {func(w *world, l Lease) {
			w.settle("k", l, Settlement{Status: RunFailed, Err: &SavedError{Msg: "no"}, Now: w.now})
		}, true},
		"it was given back": {func(w *world, l Lease) { w.settle("k", l, Settlement{Abandon: true, Now: w.now}) }, true},
		"its worker died and the run was cancelled": {func(w *world, _ Lease) {
			_, err := w.st.Cancel(bg, "k", w.now, true)
			w.no(err)
		}, true},
		"it still runs and is asked to stop": {func(w *world, _ Lease) {
			_, err := w.st.Cancel(bg, "k", w.now, false)
			w.no(err)
		}, false},
	} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		l := w.work("k")
		w.now = w.now.Add(time.Hour)
		c.end(w, l)
		if got := w.runs["k"].LastPass.Equal(w.now); got != c.moves {
			t.Errorf("%s: its last pass was at %v, now is %v", name, w.runs["k"].LastPass, w.now)
		}
		if !c.moves {
			continue
		}
		at := w.now
		w.now = w.now.Add(time.Hour)
		b, err := w.st.Begin(bg, BeginRequest{Run: "k", Operator: true, Now: w.now})
		w.no(err)
		if _, err := w.st.Settle(bg, b.Lease, Settlement{Run: "k", Status: RunCancelled, Now: w.now}); err != nil && !errors.Is(err, ErrRunEnded) {
			t.Fatal(name, err)
		}
		if got := w.runs["k"].LastPass; !got.Equal(at) {
			t.Errorf("%s: an operator's cancel moved it to %v", name, got)
		}
	}
}
