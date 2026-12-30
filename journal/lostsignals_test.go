package journal

import (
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
