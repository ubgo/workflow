package journal

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// One View each: what the matrix of TestWhatStands cannot reach by playing.

func does(key, request string, change ...func(*Record)) Record {
	r := Record{Key: key, ID: SignalName(key), Kind: KindDo, Request: request, Status: StatusDone, Definite: true, Attempt: 1}
	for _, f := range change {
		f(&r)
	}
	return r
}

func TestStandsReadsOneRun(t *testing.T) {
	charge := does("a#0", "i/a")
	refund := does("u#0", "i/u", undoes("a#0"))
	settled := func(was Undone, attempt int) func(*Record) {
		return func(r *Record) {
			r.Compensation = []Compensation{{By: "u#0", Request: "i/u", Attempt: attempt, Outcome: UndoneSettled, Was: was}}
		}
	}
	lost := func(r *Record) { r.Status, r.Definite = StatusFailed, false }
	second := func(r *Record) { r.Attempt = 2 }
	body := func(end BodyEnd, called bool) Stretch {
		return Stretch{Instance: "i", Generation: 1, Attempt: 1, BodyKey: "b", BodyEnd: end, Called: called}
	}
	for name, c := range map[string]struct {
		v    View
		want string
	}{
		"a charge given back":              {View{Attempt: 1, Records: []Record{charge, refund}}, "a#0 done given back"},
		"a refund an operator overruled":   {View{Attempt: 1, Records: []Record{does("a#0", "i/a", settled(UndoneDone, 1)), refund}}, "a#0 done"},
		"and a second refund of it":        {View{Attempt: 2, Records: []Record{does("a#0", "i/a", settled(UndoneDone, 1)), does("u#0", "i/u", undoes("a#0"), second)}}, "a#0 done given back"},
		"nobody knew about, and again":     {View{Attempt: 2, Records: []Record{does("a#0", "i/a", settled(UndoneUnknown, 1)), does("u#0", "i/u", undoes("a#0"), second)}}, "a#0 done given back"},
		"a pruned generation that did":     {View{Attempt: 1, Past: []Stretch{{Pruned: &PrunedStretch{Stood: true}}}}, "pruned"},
		"a pruned generation that did not": {View{Attempt: 1, Past: []Stretch{{Pruned: &PrunedStretch{}}}}, ""},
		"a no answers for an unkeyed try only where it was one key": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, func(r *Record) { r.Status = StatusFailed })},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", lost)}}}}, "a#0 unknown reached"},
		"a body that was done, then one that only called":    {View{Attempt: 2, BodyKey: "b", Records: []Record{does("s#0", "", func(r *Record) { r.Kind = KindSleep })}, Past: []Stretch{body(BodyDone, false)}}, "body done"},
		"a body that was unknown, then one that only called": {View{Attempt: 2, BodyKey: "b", Records: []Record{does("s#0", "", func(r *Record) { r.Kind = KindWait })}, Past: []Stretch{body(BodyUnknown, false)}}, "body unknown reached"},
	} {
		var got []string
		for _, s := range c.v.Stands() {
			if s.Record.Compensates != "" {
				continue
			}
			x := s.Record.Key
			switch {
			case s.Pruned:
				got = append(got, "pruned")
				continue
			case s.Body():
				x = "body"
			}
			x += map[bool]string{true: " done", false: " unknown"}[s.Done]
			if s.GivenBack {
				x += " given back"
			}
			if s.Reached {
				x += " reached"
			}
			got = append(got, x)
		}
		if s := strings.Join(got, ", "); s != c.want {
			t.Errorf("%s: %q, want %q", name, s, c.want)
		}
	}
}

// TestStandingsBelow: a run is spoken for by the compensation of the call that
// started it, wherever that is, and never while it may still act.
func TestStandingsBelow(t *testing.T) {
	call := does("k#0", "kid", func(r *Record) { r.Kind = KindCall })
	void := does("u#0", "i/u", undoes("k#0"))
	kids := []ChildLink{{Run: "kid", Record: "k#0", Identity: "kid"}}
	for status, live := range map[RunStatus]string{RunFailed: "", RunCancelled: "", RunDone: "", RunQueued: "kid live, ", RunWaiting: "kid live, ", RunRunning: "kid live, ", RunChanged: "kid live, "} {
		runs := map[RunID]View{
			"top": {Run: "top", Status: RunFailed, Attempt: 1, Generation: 1, Records: []Record{call, void}, Children: kids},
			"kid": {Run: "kid", Status: status, Attempt: 1, Generation: 1, Records: []Record{does("a#0", "i/a")}},
		}
		var got []string
		err := standings(func(id RunID) (View, error) { return runs[id], nil }, "top", "top", false, func(s standing) error {
			if s.Live {
				got = append(got, fmt.Sprint(s.Run, " live"))
			} else {
				got = append(got, fmt.Sprint(s.At, " ", s.Record.Key, " spoken ", s.Spoken))
			}
			return nil
		})
		if s, want := strings.Join(got, ", "), live+"top/k#0 a#0 spoken true"; err != nil || s != want {
			t.Errorf("below a compensated call, %s: %q, %v; want %q", status, s, err, want)
		}
	}
}

// TestReplacedChildIsPast: a child the call would no longer start was judged by
// the reset that replaced it; the next plan neither enters nor refuses it.
func TestReplacedChildIsPast(t *testing.T) {
	paid := does("a#0", "kid/a", func(r *Record) { r.Attempt = 1 })
	kid := View{Run: "k", Key: "id", Status: RunFailed, Generation: 1, Attempt: 2, Past: []Stretch{{Attempt: 1, Generation: 1, Records: []Record{paid}}}}
	call := does("c#0", "id", func(r *Record) { r.Kind, r.Status, r.Definite, r.Seq = KindCall, StatusFailed, false, 1 })
	void := does("u#0", "p/u", undoes("c#0"), func(r *Record) { r.Seq = 2 })
	for name, c := range map[string]struct {
		declines map[string]int
		refused  bool
	}{"the child that would start": {nil, true}, "one that was replaced": {map[string]int{"id": 1}, false}} {
		p := View{Run: "p", Status: RunFailed, Generation: 1, Attempt: 2, Declines: c.declines, Records: []Record{call, void}, Children: []ChildLink{{Run: "k", Record: "c#0", Identity: "id"}}}
		_, err := PlanReset(p, ResetRequest{From: "c#0"}, func(RunID) (View, error) { return kid, nil })
		if got := errors.Is(err, ErrMisuse); got != c.refused || err != nil && !got {
			t.Errorf("%s: %v, want refused %v", name, err, c.refused)
		}
	}
}

// TestSettledHoldsForItsAnswer: an operator's word is about one answer of one
// attempt: a later one to the same request takes it back.
func TestSettledHoldsForItsAnswer(t *testing.T) {
	e := does("a#0", "i/a")
	lost := func(r *Record) { r.Status, r.Definite = StatusFailed, false }
	first := does("u#0", "i/u", undoes("a#0"), lost)
	e.Compensation = e.settled([]Record{e, first}, 1)
	if _, undone := undoneBy(e, []Record{e, first}, 1); undone {
		t.Error("the word does not hold for the answer it is about")
	}
	again := does("u#0", "i/u", undoes("a#0"), lost, func(r *Record) { r.Attempt = 2 })
	if u, undone := undoneBy(e, []Record{e, again}, 2); !undone || !u.unknown() {
		t.Error("the same refund, asked again and lost again, is hidden by an old word")
	}
}

// TestDeadWorkerOfAJob: nobody knows what a plain job's body did when its
// worker died, so a later definite no is none, unless a pass was only given
// back before the body began.
func TestDeadWorkerOfAJob(t *testing.T) {
	no := Settlement{Status: RunFailed, BodyDefinite: true, Err: &SavedError{Msg: "no"}}
	for name, c := range map[string]struct {
		first    func(*world)
		definite bool
	}{
		"one try, a no":             {func(*world) {}, true},
		"the worker died":           {func(w *world) { w.work("k") }, false},
		"given back, never began":   {func(w *world) { w.settle("k", w.work("k"), Settlement{Abandon: true}) }, true},
		"given back after it began": {func(w *world) { w.settle("k", w.work("k"), Settlement{Abandon: true, BodyUnsure: true}) }, false},
		"a try that never read a key": {func(w *world) {
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, BodyTries: 1, BodyUnsure: true})
		}, false},
		"a try that did read its key": {func(w *world) {
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, BodyTries: 1, BodyKeyed: true})
		}, true},
	} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		c.first(w)
		w.settle("k", w.work("k"), no)
		if ends := w.ends(); len(ends) != 1 || ends[0].Definite != c.definite {
			t.Errorf("%s: %+v, want definite %v", name, ends, c.definite)
		}
	}
}
