package journal

import (
	"errors"
	"strings"
	"testing"
)

// TestThePlanTellsOfLostSignals: a plan says before anything else that a call
// will fail because a pruned generation of its child took signals, and the
// call made again does fail. With DropSignals neither says so.
func TestThePlanTellsOfLostSignals(t *testing.T) {
	for _, drop := range []bool{false, true} {
		w := newWorld(t, shape{})
		w.create(w.req)
		w.thinned()
		w.done("k")
		read := func(id RunID) (View, error) { return w.st.View(bg, id) }
		v, err := read("p")
		w.no(err)
		p, err := PlanReset(v, ResetRequest{From: "c#0", DropSignals: drop}, read)
		w.no(err)
		said := len(p.Notes) > 0 && strings.Contains(p.Notes[0], "child c#0: generation 1 (k) was pruned: the signals it took") && strings.Contains(p.Notes[0], "DropTakenSignals()")
		if said == drop {
			t.Errorf("drop %v: the plan notes %q", drop, p.Notes)
		}
		w.resetParent()
		w.req.DropSignals = drop
		if b := w.create(w.req); b.Unstarted == drop {
			t.Errorf("drop %v: the call made again: %+v", drop, b)
		}
	}
}

// TestTheWriteAsksWithDropSignals: with DropSignals a child whose pruned
// generation took signals does start again, so the write that starts it asks
// what stands below it, as it does of a child with nothing pruned.
func TestTheWriteAsksWithDropSignals(t *testing.T) {
	for _, thin := range []bool{false, true} {
		w := newWorld(t, shape{})
		w.create(w.req)
		if thin {
			w.thinned()
		}
		l := w.work("k")
		w.grandchild(l, false)
		g := w.work("g")
		w.no(w.st.Put(bg, "g", g, Record{Key: "charge#0", ID: "charge", Kind: KindDo, Request: "r", Keyed: true, Status: StatusDone, Attempt: 1}))
		w.settle("g", g, Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec})
		w.settle("k", l, Settlement{Status: RunFailed, Err: &SavedError{Msg: "x"}})
		w.resetParent()
		w.runs["k"].Declines = map[string]int{"gkey": 1} // the grandchild's call moved to a new key since the plan
		w.req.DropSignals = true
		if b, _, err := w.st.Create(bg, w.req); !errors.Is(err, ErrUnsettled) {
			t.Errorf("a pruned generation %v: the child starts over a charge that stands below it: %+v, %v", thin, b, err)
		}
	}
}
