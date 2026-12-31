package journal

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// One View each: what the matrix of TestWhatStands cannot reach by playing.

func does(key, request string, change ...func(*Record)) Record {
	r := Record{Key: key, ID: SignalName(key), Kind: KindDo, Request: request, Status: StatusDone, Definite: true, Attempt: 1}
	for _, f := range change {
		f(&r)
	}
	return r
}

// A refund that is done says nothing of an older one that got no answer when another action
// sent it, or when its answer was none to the key: both may have paid.
func TestWhichRefundSettlesAnOlderOne(t *testing.T) {
	by := func(action string) func(*Record) { return func(r *Record) { r.Action = action } }
	second := func(r *Record) { r.Attempt, r.Seq = 2, 5 }
	for name, c := range map[string]struct {
		again []func(*Record)
		sure  bool
	}{
		"the same":                {[]func(*Record){keyed, by("bank")}, true},
		"another action":          {[]func(*Record){keyed, by("other")}, false},
		"it sends no key":         {[]func(*Record){by("bank")}, false},
		"it did not read its key": {[]func(*Record){keyed, by("bank"), func(r *Record) { r.KeyUse = KeyUnread }}, false},
	} {
		lost := does("u#0", "i/u", undoes("a#0"), keyed, by("bank"), func(r *Record) { r.Status, r.Definite, r.Seq = StatusFailed, false, 2 })
		v := View{Instance: "i", Attempt: 2, Records: []Record{does("a#0", "i/a", keyed), does("u#0", "i/u", append(c.again, undoes("a#0"), second)...)},
			Past: []Stretch{{Instance: "i", Attempt: 1, Records: []Record{lost}}}}
		stands := slices.DeleteFunc(v.Stands(), func(s Stand) bool { return s.Record.Compensates != "" })
		if len(stands) != 1 || stands[0].GivenBack != c.sure {
			t.Errorf("%s: %+v, want the charge given back for sure: %v", name, stands, c.sure)
		}
	}
}

func TestStandsReadsOneRun(t *testing.T) {
	charge := does("a#0", "i/a")
	refund := does("u#0", "i/u", undoes("a#0"))
	lost := func(r *Record) { r.Status, r.Definite = StatusFailed, false }
	second := func(r *Record) { r.Attempt = 2 }
	third := func(r *Record) { r.Attempt = 3 }
	refused := func(r *Record) { r.Status = StatusFailed }
	unread := func(r *Record) { r.KeyUse = KeyUnread }
	open := func(r *Record) { r.KeyUse = KeyOpen }
	unsure := func(r *Record) { r.Unsure = true }
	run := kind(KindRun)
	body := func(end BodyEnd, called bool) Stretch {
		return Stretch{Instance: "i", Generation: 1, Attempt: 1, BodyKey: "b", BodyEnd: end, Called: called}
	}
	keyedBody := body(BodyUnknown, false)
	keyedBody.BodyKeyed = true
	for name, c := range map[string]struct {
		v    View
		want string
	}{
		"a charge given back":                {View{Attempt: 1, Records: []Record{charge, refund}}, "a#0 done given back"},
		"given back twice":                   {View{Attempt: 2, Records: []Record{charge, does("u#0", "i/u", undoes("a#0"), second)}, Past: []Stretch{{Attempt: 1, Records: []Record{charge, refund}}}}, "a#0 done given back, a#0 done given back"},
		"given back by an attempt before":    {View{Attempt: 2, Records: []Record{charge}, Past: []Stretch{{Attempt: 1, Records: []Record{refund}}}}, "a#0 done given back"},
		"made again after it was given back": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second)}, Past: []Stretch{{Attempt: 1, Records: []Record{charge, refund}}}}, "a#0 done, a#0 done given back"},
		"given back in part":                 {View{Attempt: 1, Records: []Record{charge, refund, does("v#0", "i/v", undoes("a#0"), lost)}}, "a#0 done"},
		"a pruned generation that did":       {View{Attempt: 1, Past: []Stretch{{Pruned: &PrunedStretch{Stood: true}}}}, "pruned"},
		"a pruned generation that did not":   {View{Attempt: 1, Past: []Stretch{{Pruned: &PrunedStretch{}}}}, ""},
		"made again under one key":           {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed)}, Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done, a#0 done reached"},
		"made again under a new key": {View{Attempt: 2, Declines: map[string]int{"i/a": 1}, Records: []Record{does("a#0", "i/a", second, keyed)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed, lost)}}}}, "a#0 done, a#0 unknown"},
		"a no does not settle what was done under its key": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, func(r *Record) { r.Status = StatusFailed })},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done"},
		"a no settles what was unknown under its key": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, func(r *Record) { r.Status = StatusFailed })},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed, lost)}}}}, ""},
		"a no answers for an unkeyed try only where it was one key": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, func(r *Record) { r.Status = StatusFailed })},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", lost)}}}}, "a#0 unknown"},
		"refused under its key, then given back": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, refused), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done given back"},
		"refused twice under its key, then given back": {View{Attempt: 3, Records: []Record{does("a#0", "i/a", third, keyed, refused), does("u#0", "i/u", undoes("a#0"), third)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}, {Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, refused)}}}}, "a#0 done given back"},
		"refused at another place, then given back there": {View{Attempt: 2, Records: []Record{does("a#1", "i/a", second, keyed, refused), does("u#0", "i/u", undoes("a#1"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done given back"},
		"lost, refused before it read the key, then given back": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, refused, unread), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed, lost, open)}}}}, "a#0 unknown given back"},
		"refused, and nobody knows of the refund": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, refused), does("u#0", "i/u", undoes("a#0"), second, lost)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done"},
		"refused, and the refund was refused": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed, refused), does("u#0", "i/u", undoes("a#0"), second, refused)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done"},
		"done again under its key, then given back": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, keyed), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done given back, a#0 done given back reached"},
		"done again under another key, then given back": {View{Attempt: 2, Declines: map[string]int{"i/a": 1}, Records: []Record{does("a#0", "i/a", second, keyed), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done given back, a#0 done"},
		"refused under another key, then given back": {View{Attempt: 2, Declines: map[string]int{"i/a": 1}, Records: []Record{does("a#0", "i/a", second, keyed, refused), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done"},
		"refused in another generation, then given back": {View{Attempt: 2, Instance: "j", Records: []Record{does("a#0", "i/a", second, keyed, refused), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Instance: "i", Records: []Record{does("a#0", "i/a", keyed)}}}}, "a#0 done"},
		"a Run that was refused after a reset, then given back": {View{Attempt: 2, Records: []Record{does("a#0", "", second, run, refused), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "", run)}}}}, "a#0 done given back"},
		"a Run that was done twice and then refused: nobody knows which was given back": {View{Attempt: 3, Records: []Record{does("a#0", "", third, run, refused), does("u#0", "i/u", undoes("a#0"), third)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "", run)}}, {Attempt: 2, Records: []Record{does("a#0", "", second, run)}}}}, "a#0 done, a#0 done"},
		"a Run that was done again after a reset, then given back": {View{Attempt: 2, Records: []Record{does("a#0", "", second, run), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "", run)}}}}, "a#0 done given back, a#0 done"},
		"done after a try in doubt, then given back": {View{Attempt: 1, Records: []Record{does("a#0", "i/a", unsure), does("u#0", "i/u", undoes("a#0"))}}, "a#0 done"},
		"done after a try in doubt, refused after a reset, then given back": {View{Attempt: 2, Records: []Record{does("a#0", "i/a", second, refused), does("u#0", "i/u", undoes("a#0"), second)},
			Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", unsure)}}}}, "a#0 done"},
		"a body's no settles an older try of the body under its key": {View{Attempt: 2, BodyKey: "b", BodyEnd: BodyNo, BodyKeyed: true,
			Past: []Stretch{keyedBody}}, ""},
		"a body that saved a call says nothing of an older one": {View{Attempt: 2, BodyKey: "b", BodyEnd: BodyNo, BodyKeyed: true, Records: []Record{does("a#0", "i/a", second)},
			Past: []Stretch{keyedBody}}, "a#0 done, body unknown"},
		"a body that was done twice with no key":          {View{Attempt: 2, BodyKey: "b", BodyEnd: BodyDone, Past: []Stretch{body(BodyDone, false)}}, "body done, body done"},
		"a body that was done, then one that only called": {View{Attempt: 2, BodyKey: "b", Records: []Record{does("s#0", "", func(r *Record) { r.Kind = KindSleep })}, Past: []Stretch{body(BodyDone, false)}}, "body done"},
		"a body that sent its key, unknown, then one that only called": {View{Attempt: 2, BodyKey: "b", Records: []Record{does("s#0", "", func(r *Record) { r.Kind = KindWait })},
			Past: []Stretch{{Instance: "i", Generation: 1, Attempt: 1, BodyKey: "b", BodyEnd: BodyUnknown, BodyKeyed: true}}}, "body unknown"},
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

// A key that did its work and was refused later is held, until what it did was given back
// for sure: the next ask needs another key then, or the provider may repeat its old answer.
func TestAKeyIsHeldUntilItsWorkWasGivenBack(t *testing.T) {
	second := func(r *Record) { r.Attempt = 2 }
	failed := func(definite bool) func(*Record) {
		return func(r *Record) { r.Status, r.Definite = StatusFailed, definite }
	}
	refused := does("a#0", "i/a", second, keyed, failed(true))
	for name, c := range map[string]struct {
		later []Record
		held  bool
	}{
		"not given back":                 {[]Record{refused}, true},
		"refused by another action":      {[]Record{does("a#0", "i/a", second, keyed, failed(true), func(r *Record) { r.Action = "other" })}, true},
		"given back":                     {[]Record{refused, does("u#0", "i/u", undoes("a#0"), second)}, false},
		"nobody knows of the refund":     {[]Record{refused, does("u#0", "i/u", undoes("a#0"), second, failed(false))}, true},
		"the refund was refused as well": {[]Record{refused, does("u#0", "i/u", undoes("a#0"), second, failed(true))}, true},
	} {
		v := View{Attempt: 2, Records: c.later, Past: []Stretch{{Attempt: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}
		if held := v.heldIn(v.stretches()[0])["i/a"].done == 1; held != c.held {
			t.Errorf("%s: held %v, want %v", name, held, c.held)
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
		err := standingWalk{func(id RunID) (View, error) { return runs[id], nil }, func(s Standing) error {
			if s.Live {
				got = append(got, fmt.Sprint(s.Run, " live"))
			} else {
				got = append(got, fmt.Sprint(s.Path, " ", s.Record.Key, " spoken ", s.Word == UndoneDone))
			}
			return nil
		}}.run("top", "top", compensationClaim{}, false)
		if s, want := strings.Join(got, ", "), live+"top/k#0 a#0 spoken "+fmt.Sprint(status != RunRunning); err != nil || s != want {
			t.Errorf("below a compensated call, %s: %q, %v; want %q", status, s, err, want)
		}
	}
}

// What an older attempt of a child did, when its last one never came there again: the
// refund of a child that failed may have been for it, since the error named it, and the
// one of a child that ended done was not. The list of a refused reset says the same.
func TestARefundOfAFailedChildMayBeForItsOlderWork(t *testing.T) {
	call := does("k#0", "kid", func(r *Record) { r.Kind = KindCall })
	kids := []ChildLink{{Run: "kid", Record: "k#0", Identity: "kid"}}
	for status, want := range map[RunStatus]EffectState{RunFailed: EffectMayBeGivenBack, RunCancelled: EffectMayBeGivenBack, RunDone: EffectStands} {
		top := View{Run: "top", Status: RunFailed, Attempt: 1, Generation: 1, Records: []Record{call, does("u#0", "i/u", undoes("k#0"))}, Children: kids}
		kid := View{Run: "kid", Status: status, Attempt: 2, Generation: 1, Past: []Stretch{{Attempt: 1, Generation: 1, Records: []Record{does("a#0", "i/a", keyed)}}}}
		all, err := top.effects("top", func(RunID) (View, error) { return kid, nil })
		if i := slices.IndexFunc(all, func(e Effect) bool { return e.Run == "kid" }); err != nil || i < 0 || all[i].State != want {
			t.Errorf("a child that ended %s: %+v, %v; want its charge %q", status, all, err, want)
		}
	}
}

// The parcel gave the card's call back, and the order gave the failed parcel back. When the
// card worked on after the parcel's refund, that one says nothing of it, and the order's
// may, when it was made later still.
func TestARefundOfAFailedRunStandsBehindTheOnesBelowIt(t *testing.T) {
	at := func(minute int) time.Time { return time.Date(2026, 1, 1, 0, minute, 0, 0, time.UTC) }
	made := func(minute int) func(*Record) { return func(r *Record) { r.Started = at(minute) } }
	one := func(run RunID, call string) []ChildLink { return []ChildLink{{Run: run, Record: call, Identity: "x"}} }
	for name, c := range map[string]struct {
		cardEnds, orderGives, parcelGives int  // when; 0: the order gives nothing back
		refused                           bool // the card's own refund, of which the parcel may hear
		charged                           int  // when the card began its charge; 0: nobody saved it
		want                              Undone
	}{
		"the parcel's refund came last":                         {5, 0, 10, false, 4, UndoneDone},
		"the card charged after it":                             {15, 0, 10, false, 14, ""},
		"the card charged before it, and ended after it":        {15, 0, 10, false, 4, UndoneUnknown},
		"nobody knows when the card charged":                    {15, 0, 10, false, 0, UndoneUnknown},
		"the card charged, and then the order's came":           {15, 20, 10, false, 14, UndoneUnknown},
		"the card charged after both":                           {25, 20, 10, false, 24, ""},
		"the card charged before both, and ended after them":    {25, 20, 10, false, 4, UndoneUnknown},
		"the card could not, and the parcel's refund came last": {5, 0, 10, true, 4, UndoneUnknown},
		"the card could not, and charged after the parcel's":    {15, 0, 10, true, 14, ""},
	} {
		order := View{Run: "order", Status: RunFailed, Attempt: 1, Generation: 1, Children: one("parcel", "parcel#0"),
			Records: []Record{does("parcel#0", "p", kind(KindCall), func(r *Record) { r.Status, r.Definite = StatusFailed, false })}}
		if c.orderGives > 0 {
			order.Records = append(order.Records, does("refund#0", "i/r", undoes("parcel#0"), made(c.orderGives)))
		}
		runs := map[RunID]View{"order": order,
			"parcel": {Run: "parcel", Status: RunFailed, Attempt: 1, Generation: 1, LastPass: at(c.parcelGives + 1), Children: one("card", "card#0"),
				Records: []Record{does("card#0", "c", kind(KindCall)), does("refund#0", "j/r", undoes("card#0"), made(c.parcelGives))}},
			"card": {Run: "card", Status: RunDone, Attempt: 1, Generation: 1, LastPass: at(c.cardEnds), Records: []Record{does("charge#0", "k/c")}}}
		if c.charged > 0 {
			runs["card"].Records[0].Started = at(c.charged)
		}
		if c.refused {
			card := runs["card"]
			card.Records = append(card.Records, does("own#0", "k/o", undoes("charge#0"), func(r *Record) { r.Status = StatusFailed }))
			runs["card"] = card
		}
		var got []Undone
		err := Standings(func(id RunID) (View, error) { return runs[id], nil }, "order", func(s Standing) error {
			got = append(got, s.Word)
			return nil
		})
		if err != nil || !slices.Equal(got, []Undone{c.want}) {
			t.Errorf("%s: %q, %v; want %q", name, got, err, c.want)
		}
	}
}

// TestReplacedChildIsPast: an operator's yes to making again what stands of a
// child holds for the next plans too, for as long as nothing of it changed.
func TestReplacedChildIsPast(t *testing.T) {
	paid := does("a#0", "kid/a", func(r *Record) { r.Attempt = 1 })
	kid := View{Run: "k", Key: "id", Status: RunFailed, Generation: 1, Attempt: 2, Past: []Stretch{{Attempt: 1, Generation: 1, Records: []Record{paid}}}}
	call := does("c#0", "id", func(r *Record) { r.Kind, r.Status, r.Definite, r.Seq = KindCall, StatusFailed, false, 1 })
	for name, c := range map[string]struct {
		declines map[string]int
		yes      bool
		more     bool // it did more after the yes
		refused  bool
	}{
		"the child that would start":           {nil, false, false, false},
		"one that was replaced unasked":        {map[string]int{"id": 1}, false, false, true},
		"one that was replaced":                {map[string]int{"id": 1}, true, false, false},
		"one that did more after it was asked": {map[string]int{"id": 1}, true, true, true},
	} {
		p := View{Run: "p", Status: RunFailed, Generation: 1, Attempt: 2, Declines: c.declines, Records: []Record{call}, Children: []ChildLink{{Run: "k", Record: "c#0", Identity: "id"}}}
		kid := kid
		read := func(RunID) (View, error) { return kid, nil }
		if c.yes {
			now, err := standsNow(read, "k")
			if err != nil {
				t.Fatal(err)
			}
			p.Accepted = map[RunID]string{"k": now}
		}
		if c.more {
			kid.Past = append(kid.Past[:1:1], Stretch{Attempt: 2, Generation: 1, Records: []Record{does("b#0", "kid/b", func(r *Record) { r.Attempt = 2 })}})
			kid.Attempt = 3
		}
		_, err := PlanReset(p, ResetRequest{From: "c#0"}, read)
		if got := errors.Is(err, ErrMisuse); got != c.refused || err != nil && !got {
			t.Errorf("%s: %v, want refused %v", name, err, c.refused)
		}
	}
}

// TestDeadWorkerOfAJob: nobody knows what a plain job's body did when its
// worker died, so a later definite no is none, unless a pass was only given
// back before the body began. Nor does a no of a try that never read the key speak
// for an older try that did: only one under the same key does.
func TestDeadWorkerOfAJob(t *testing.T) {
	no := Settlement{Status: RunFailed, BodyDefinite: true, Err: &SavedError{Msg: "no"}}
	for name, c := range map[string]struct {
		first       func(*world)
		definite    bool // after a no of a try that never read the key
		underTheKey bool // after a no of a try that did
	}{
		"one try, a no":             {func(*world) {}, true, true},
		"the worker died":           {func(w *world) { w.work("k") }, false, false},
		"given back, never began":   {func(w *world) { w.settle("k", w.work("k"), Settlement{Abandon: true}) }, true, true},
		"given back after it began": {func(w *world) { w.settle("k", w.work("k"), Settlement{Abandon: true, BodyUnsure: true}) }, false, false},
		"given back after it read its key": {func(w *world) {
			w.settle("k", w.work("k"), Settlement{Abandon: true, BodyKeyed: true})
		}, false, true},
		"a try that never read a key": {func(w *world) {
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, BodyTries: 1, BodyUnsure: true})
		}, false, false},
		"a try that did read its key": {func(w *world) {
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, BodyTries: 1, BodyKeyed: true})
		}, false, true},
	} {
		for keyed, want := range map[bool]bool{false: c.definite, true: c.underTheKey} {
			w := newWorld(t, shapes[0])
			w.create(w.req)
			c.first(w)
			no.BodyKeyed, no.BodyUnsure = keyed, !keyed
			w.settle("k", w.work("k"), no)
			if ends := w.ends(); len(ends) != 1 || ends[0].Definite != want {
				t.Errorf("%s, then a no, keyed %v: %+v, want definite %v", name, keyed, ends, want)
			}
		}
	}
}

// TestAJobThatMayHaveWorkedTwice: a job that is done after a try that got no answer may
// have done its work twice, unless both tries sent the same key. One clean try is no
// doubt, with a key or without. A ContinueAsNew ends a body as done does.
func TestAJobThatMayHaveWorkedTwice(t *testing.T) {
	try := func(set Settlement) func(*world) {
		return func(w *world) { w.settle("k", w.work("k"), set) }
	}
	for name, c := range map[string]struct {
		before      func(*world)
		without     bool // the try that is done read no key
		underTheKey bool // it read its key
	}{
		"one try":                          {func(*world) {}, false, false},
		"the worker died":                  {func(w *world) { w.work("k") }, true, true},
		"given back, never began":          {try(Settlement{Abandon: true}), false, false},
		"given back after it began":        {try(Settlement{Abandon: true, BodyUnsure: true}), true, true},
		"given back after it read its key": {try(Settlement{Abandon: true, BodyKeyed: true}), true, false},
		"a lost try without a key":         {try(Settlement{Status: RunQueued, BodyTries: 1, BodyUnsure: true}), true, true},
		"a lost try with its key":          {try(Settlement{Status: RunQueued, BodyTries: 1, BodyKeyed: true}), true, false},
	} {
		for keyed, want := range map[bool]bool{false: c.without, true: c.underTheKey} {
			for _, continues := range []bool{false, true} {
				w := newWorld(t, shapes[0])
				w.create(w.req)
				c.before(w)
				done := Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec, BodyKeyed: keyed, BodyUnsure: !keyed}
				if continues {
					done.Status, done.Output, done.Codec = RunQueued, nil, ""
					done.Continue = &Continue{Input: []byte(`2`), Codec: JSONCodec, Instance: "i_2"}
				}
				w.settle("k", w.work("k"), done)
				v, err := w.st.View(bg, "k")
				w.no(err)
				got := v.BodyTwice
				if continues {
					if len(v.Past) != 1 || v.BodyTwice {
						t.Fatalf("%s: %d older stretches, and the new body may have worked twice: %v", name, len(v.Past), v.BodyTwice)
					}
					got = v.Past[0].BodyTwice
				}
				if got != want {
					t.Errorf("%s, then done, keyed %v, continues %v: may have worked twice %v, want %v", name, keyed, continues, got, want)
				}
			}
		}
	}
}
