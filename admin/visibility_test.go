package admin

import (
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// An error that names a run names the way to it too ("child pay#0/charge#0
// (r_…) made card#0"), so it is shown only to somebody who may see each run
// from the one they asked about down to that one.
func TestTextsOnTheWayToARun(t *testing.T) {
	id := func(c string) workflow.RunID { return workflow.RunID("r_" + strings.Repeat(c, 32)) }
	top, asked, mid, leaf, gone := id("a"), id("b"), id("c"), id("d"), id("e")
	above := map[workflow.RunID]workflow.RunID{leaf: mid, mid: asked, asked: top}
	for _, c := range []struct {
		hidden workflow.RunID
		named  workflow.RunID
		tells  bool
	}{
		{"", leaf, false}, {leaf, leaf, true}, {mid, leaf, true}, {mid, asked, false},
		{top, leaf, false}, // above the run asked about: not on the way
		{"", gone, true},
	} {
		l := &runLinks{self: asked, runs: map[workflow.RunID]bool{asked: true}, above: map[workflow.RunID]workflow.RunID{}}
		l.ask = func(r workflow.RunID) (workflow.RunID, bool) { return above[r], r != c.hidden && r != gone }
		msg := "child pay#0/charge#0 (" + string(c.named) + ") made card#0"
		if got := l.mentionsHidden(msg); got != c.tells {
			t.Errorf("hidden %q, named %q: %v", c.hidden, c.named, got)
		}
		if s := l.redactIDs(msg); strings.Contains(s, string(c.named)) != l.canSee(c.named) || !strings.Contains(s, "made card#0") {
			t.Errorf("hidden %q, named %q: %s", c.hidden, c.named, s)
		}
	}
}

// A hidden run may have given something back: that is no effect of its own, and
// only the reasons of the refusal name it.
func TestRefusalNamesHiddenCompensator(t *testing.T) {
	asked, seen, hidden := workflow.RunID("r_"+strings.Repeat("a", 32)), workflow.RunID("r_"+strings.Repeat("b", 32)), workflow.RunID("r_"+strings.Repeat("c", 32))
	l := &runLinks{self: asked, runs: map[workflow.RunID]bool{asked: true}, above: map[workflow.RunID]workflow.RunID{}}
	l.ask = func(r workflow.RunID) (workflow.RunID, bool) { return asked, r != hidden }
	f := l.forward(&journal.ForwardError{Run: asked, Top: asked, Ways: []journal.Way{{NewRun: true, Text: "start a new run"}},
		Why:     []journal.Blocker{{Text: "secret#0/back#0 (run " + string(hidden) + ") gave back pay#0", Runs: []workflow.RunID{hidden}}},
		Effects: []journal.Effect{{Run: seen, Key: "card#0", State: journal.EffectGivenBack, By: "secret#0/back#0"}}})
	if f.Hidden == 0 || f.Why != nil || f.Ways != nil || len(f.Effects) != 1 || f.Effects[0].By != "" {
		t.Errorf("%+v", f)
	}
}
