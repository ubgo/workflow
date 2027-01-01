package journal

import (
	"context"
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
		st := RunState{StateHistory: StateHistory{Accepted: map[RunID]string{"kid": "an older yes"}}}
		if err := st.saveAcceptance(read, []RunID{"kid"}); err != nil {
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
		plan, steps, err := planReset(p, ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, read)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(steps.stop) != stops || !strings.Contains(strings.Join(plan.Notes, "\n"), "below may still act and is asked to stop") {
			t.Errorf("detached %v: it stops %v and says %q", detached, steps.stop, plan.Notes)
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
		if got := v.isAskedAbout(s, "old"); got != want {
			t.Errorf("a list that is %s: asks about an item of the one before it: %v, want %v", status, got, want)
		}
		if !v.isAskedAbout(s, "new") || v.isAskedAbout(s, "never") {
			t.Errorf("a list that is %s: an item it has, or one no list had, is judged wrong", status)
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

// clockTable is a table whose writes know the store's time (ClockTx).
type clockTable struct {
	*memTable
	now time.Time
	err error
}

func (c *clockTable) Update(_ context.Context, fn func(Tx) error) error { return fn(c) }

func (c *clockTable) Now() (time.Time, error) { return c.now, c.err }

// A host's clock may be ahead of the store's or behind it. The end of each pass, and the
// refunds it is compared with, have the store's time.
func TestAPassEndsByTheStoresClock(t *testing.T) {
	store := time.Unix(5000, 0)
	for name, end := range map[string]func(w *world, l Lease){
		"it ended": func(w *world, l Lease) {
			w.settle("k", l, Settlement{Status: RunFailed, Err: &SavedError{Msg: "no"}})
		},
		"it was given back": func(w *world, l Lease) { w.settle("k", l, Settlement{Abandon: true}) },
		"its worker died and the run was cancelled": func(w *world, _ Lease) {
			_, err := w.st.Cancel(bg, "k", w.now, true)
			w.no(err)
		},
		"its worker died and an operator takes the run": func(w *world, _ Lease) {
			_, err := w.st.Begin(bg, BeginRequest{Run: "k", Operator: true, Now: w.now})
			w.no(err)
		},
	} {
		for _, off := range []time.Duration{-time.Minute, time.Minute} {
			for _, asked := range []bool{false, true} { // whether the table tells the time, or the option
				w := newWorld(t, shapes[0])
				tab := &clockTable{memTable: &memTable{runs: w.runs}, now: store}
				opt := StoreOptions{Exclusive: true}
				var in Table = tab
				if !asked {
					opt.Now, in = func() time.Time { return store }, tab.memTable
				}
				w.create(w.req)
				w.st, w.now = NewStore(in, opt), store.Add(off)
				end(w, w.work("k"))
				if got := w.runs["k"].LastPass; !got.Equal(store) {
					t.Errorf("%s, the host is %v off, a ClockTx %v: its last pass ended at %v, want the store's %v", name, off, asked, got, store)
				}
			}
		}
	}
}

// A store that cannot tell its time saves nothing of the end: the time of the host would
// stand beside times of the store.
func TestAPassDoesNotEndWithoutTheStoresTime(t *testing.T) {
	w := newWorld(t, shapes[0])
	w.create(w.req)
	no := errors.New("no time")
	w.st = NewStore(&clockTable{memTable: &memTable{runs: w.runs}, err: no}, StoreOptions{})
	_, err := w.st.Settle(bg, w.work("k"), Settlement{Run: "k", Status: RunDone, Now: w.now})
	if st := w.runs["k"]; !errors.Is(err, no) || st.Status != RunRunning || !st.LastPass.IsZero() {
		t.Errorf("%v, the run is %s and its last pass %v; want the store's error and a run that is as it was", err, w.runs["k"].Status, st.LastPass)
	}
}
