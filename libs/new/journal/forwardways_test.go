package journal

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// followed holds the refusal to each reset it offers, typed from its words alone,
// which say the same as its Reset: a way on is named only where it is true.
func followed(t *testing.T, name string, v View, no *ForwardError, read ReadRun) {
	t.Helper()
	for _, w := range no.Ways {
		words, _, _ := strings.Cut(w.Text, ", which ")
		from, ok := strings.CutPrefix(words, "reset from ")
		if ok != (w.Reset != nil) {
			t.Errorf("%s: %q has the reset %+v", name, w, w.Reset)
		}
		if !ok {
			continue
		}
		from, options, _ := strings.Cut(from, " with ")
		req := ResetRequest{From: from, KeepDone: strings.Contains(options, "KeepDone"), DropSignals: strings.Contains(options, "DropSignals")}
		if w.Reset != nil && !reflect.DeepEqual(*w.Reset, req) {
			t.Errorf("%s: %q has the reset %+v", name, w, *w.Reset)
		}
		if _, err := PlanReset(v, req, read); err != nil {
			t.Errorf("%s: %q is refused: %v", name, w, err)
		}
	}
}

// keptKid is a child that an earlier attempt called and that gave something of
// its own back: done, it stays only with KeepDone.
func keptKid(gaveBack bool) (View, Stretch) {
	kid := View{Run: "kid", Status: RunDone, Instance: "k", Generation: 1, Attempt: 1, Records: []Record{rec(1, "part#0", StatusDone, keyed)}}
	if gaveBack {
		kid.Records = append(kid.Records, rec(2, "undo#0", StatusDone, undoes("part#0"), keyed))
	}
	return kid, Stretch{Instance: "i", Generation: 1, Attempt: 1, Children: []ChildLink{{Run: "kid", Record: "again#0", Identity: "id"}},
		Records: []Record{rec(1, "again#0", StatusDone, kind(KindCall))}}
}

// TestForwardWaysSayKeepDone: an offered reset has the KeepDone of the refused
// request, in its words too (found by InteractSuite, seed 8869887021806015889:
// the words named the call alone, and that reset was refused).
func TestForwardWaysSayKeepDone(t *testing.T) {
	const again, after = ", which sends it again under its own key", ", which was made after the last compensation"
	lost := []Record{rec(2, "a#0", StatusDone, keyed), rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed)}
	done := []Record{rec(2, "a#0", StatusDone, keyed), rec(3, "ua#0", StatusDone, undoes("a#0"), keyed), rec(4, "d#0", StatusFailed, keyed)}
	for name, c := range map[string]struct {
		calls    []Record
		gaveBack bool // the child of an earlier attempt gave something back
		keep     bool // the refused request has KeepDone
		way      string
	}{
		"sent again":                       {lost, true, true, "reset from ua#0 with KeepDone" + again},
		"sent again, it was not asked for": {lost, true, false, ""},
		"sent again, allowed either way":   {lost, false, true, "reset from ua#0 with KeepDone" + again},
		"sent again, plainly asked":        {lost, false, false, "reset from ua#0" + again},
		"made after":                       {done, true, true, "reset from d#0 with KeepDone" + after},
		"made after, it was not asked for": {done, true, false, ""},
		"made after, allowed either way":   {done, false, true, "reset from d#0 with KeepDone" + after},
		"made after, plainly asked":        {done, false, false, "reset from d#0" + after},
	} {
		kid, earlier := keptKid(c.gaveBack)
		v := view(c.calls...)
		v.Attempt, v.Past = 2, []Stretch{earlier}
		read := reader(map[RunID]View{"kid": kid})
		_, err := PlanReset(v, ResetRequest{From: "a#0", KeepDone: c.keep}, read)
		var no *ForwardError
		if !errors.As(err, &no) {
			t.Fatalf("%s: %v", name, err)
		}
		switch {
		case c.way == "" && len(no.Ways) != 1:
			t.Errorf("%s: ways %q, want a new run alone", name, no.Ways)
		case c.way != "" && no.Ways[0].Text != c.way:
			t.Errorf("%s: ways %q, want %q first", name, no.Ways, c.way)
		}
		followed(t, name, v, no, read)
	}
}

// TestForwardWaysOfARefusedChildStart: the write that starts a child refuses on
// behalf of the run that calls it. The ways are resets of that run, and the
// KeepDone in them is the one its attempt was begun with, which a next reset does
// not have by itself.
func TestForwardWaysOfARefusedChildStart(t *testing.T) {
	for name, c := range map[string]struct {
		gaveBack, keep bool
		way            string
	}{
		"begun with it":                      {true, true, "reset from ua#0 with KeepDone, which sends it again under its own key"},
		"begun without it, and it is needed": {true, false, ""},
		"begun with it, allowed either way":  {false, true, "reset from ua#0 with KeepDone, which sends it again under its own key"},
		"begun without it, and not needed":   {false, false, "reset from ua#0, which sends it again under its own key"},
	} {
		for _, drop := range []bool{false, true} {
			refusedStart(t, name, c.gaveBack, c.keep, drop, c.way)
		}
	}
}

// refusedStart refuses the start of a child in an attempt that was begun with or
// without KeepDone and DropSignals, and looks at the ways on.
func refusedStart(t *testing.T, name string, gaveBack, keep, drop bool, way string) {
	if way != "" && drop {
		way = strings.Replace(strings.Replace(way, " with KeepDone", " with KeepDone and DropSignals", 1), "from ua#0, which", "from ua#0 with DropSignals, which", 1)
	}
	kid, earlier := keptKid(gaveBack)
	pay := View{Run: "pay", Status: RunFailed, Instance: "p", Generation: 1, Attempt: 1,
		Records: []Record{rec(1, "charge#0", StatusDone, keyed), rec(2, "refund#0", StatusDone, undoes("charge#0"), keyed)}}
	state := func(v View) *RunState {
		st := &RunState{
			StateIdentity:   StateIdentity{Run: v.Run, FirstInstance: v.Instance},
			StateGeneration: StateGeneration{Instance: v.Instance, Generation: 1},
			StateAttempt:    StateAttempt{Attempt: v.Attempt},
			StateStanding:   StateStanding{Status: v.Status},
			StateRecords:    StateRecords{Calls: map[string]*Stored{}},
			StateFamily:     StateFamily{Children: v.Children},
		}
		for _, r := range v.Records {
			st.Calls[r.Key] = &Stored{Record: r}
		}
		return st
	}
	v := view(rec(2, "a#0", StatusDone, keyed), rec(3, "pay#0", StatusWaiting, kind(KindCall)), rec(4, "ua#0", StatusFailed, undoes("a#0"), keyed))
	v.Attempt = 2
	order := state(v)
	order.Status, order.KeepDone, order.DropSignals = RunRunning, keep, drop
	past := &PastState{Instance: "i", Generation: 1, Attempt: 1, Children: earlier.Children}
	for _, r := range earlier.Records {
		past.Records = append(past.Records, &Stored{Record: r})
	}
	order.Past = []*PastState{past}
	runs := map[RunID]*RunState{"r": order, "kid": state(kid), "pay": state(pay)}
	tx := plainTable{runs}
	start := &childStart{tx: tx, parent: order, st: runs["pay"], req: BeginRequest{Parent: &Parent{Run: "r", Identity: "pid", Address: Address{Instance: "i", Attempt: 2, Key: "pay#0"}.String()}}}
	err := start.checkForwardOnly()
	var no *ForwardError
	if !errors.As(err, &no) || !errors.Is(err, ErrUnsettled) {
		t.Fatalf("%s: %v", name, err)
	}
	if no.Run != "r" {
		t.Errorf("%s: the refusal is about run %s, want the run that calls", name, no.Run)
	}
	switch {
	case way == "" && len(no.Ways) != 1:
		t.Errorf("%s: ways %q, want a new run alone", name, no.Ways)
	case way != "" && no.Ways[0].Text != way:
		t.Errorf("%s: ways %q, want %q first", name, no.Ways, way)
	}
	followed(t, name, order.view(), no, readerOf(tx))
}

// TestForwardOffersNoRefusedResume: a stopped child whose lost compensation is only in
// the history goes on with a resume, but not once a run above gave something back
// since: that resume would be refused.
func TestForwardOffersNoRefusedResume(t *testing.T) {
	kid := view(rec(1, "book#0", StatusDone, keyed), rec(3, "next#0", StatusFailed, keyed, attempt(2)))
	kid.Run, kid.Status, kid.Attempt = "kid", RunChanged, 2
	kid.Past = []Stretch{older(1, rec(2, "unbook#0", StatusFailed, undoes("book#0"), keyed))}
	kid.Parent = &Parent{Run: "top", Size: 2, Address: Address{Instance: "i", Attempt: 1, Key: "ship#0"}.String()}
	for name, more := range map[string][]Record{"nothing given back": nil, "given back above": {rec(3, "refund#0", StatusDone, undoes("charge#0"), keyed)}} {
		top := view(append([]Record{rec(1, "charge#0", StatusDone, keyed), rec(2, "ship#0", StatusWaiting, kind(KindSpawn))}, more...)...)
		top.Run, top.Children = "top", []ChildLink{{Run: "kid", Record: "ship#0", Identity: "id"}}
		_, err := PlanReset(kid, ResetRequest{From: "book#0"}, reader(map[RunID]View{"top": top, "kid": kid}))
		var no *ForwardError
		if !errors.As(err, &no) {
			t.Fatalf("%s: %v", name, err)
		}
		if offers := slices.ContainsFunc(no.Ways, func(w Way) bool { return w.Resume }); offers != (more == nil) {
			t.Errorf("%s: a resume is offered: %v, in %q", name, offers, no.Ways)
		}
	}
}

// TestForwardWaysKeepADoneChild: a done child made something that has no key. A
// request with KeepDone is refused for another reason, and its offer keeps the
// child: typed without KeepDone it would be allowed too, and make that thing a
// second time.
func TestForwardWaysKeepADoneChild(t *testing.T) {
	kid := View{Run: "kid", Status: RunDone, Instance: "k", Generation: 1, Attempt: 1, Records: []Record{rec(1, "print#0", StatusDone)}}
	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "ua#0", StatusFailed, undoes("a#0"), keyed), rec(3, "label#0", StatusDone, kind(KindCall)))
	v.Children = []ChildLink{{Run: "kid", Record: "label#0", Identity: "id"}}
	read := reader(map[RunID]View{"kid": kid})
	_, err := PlanReset(v, ResetRequest{From: "a#0", KeepDone: true}, read)
	var no *ForwardError
	if !errors.As(err, &no) || !strings.HasPrefix(no.Ways[0].Text, "reset from ua#0 with KeepDone, ") {
		t.Fatalf("%v, want an offer that keeps the child", err)
	}
	followed(t, "keyless", v, no, read)
	const twice = "print#0 is done, and is made again with no key"
	for keep, again := range map[bool]bool{true: false, false: true} {
		p, err := PlanReset(v, ResetRequest{From: "ua#0", KeepDone: keep}, read)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(strings.Join(p.Notes, "; "), twice); got != again {
			t.Errorf("KeepDone %v: made again %v, want %v: %q", keep, got, again, p.Notes)
		}
	}
}
