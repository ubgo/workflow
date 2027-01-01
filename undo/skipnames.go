package undo

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// noteNames notes each name of this run that somebody could take for one of Skip: of each
// call that acts, of the body of each attempt, and of each ended generation that was
// pruned. A name is one that settles nothing until the plan finds what it settles: what did
// something, also where nothing is left to undo, and another try of that (noteSettling). A
// Call or Spawn that started a child has no such name: what the child did has names of its
// own, and refuse notes the name of a child that cannot be read.
func (w *runPlanner) noteNames() {
	note := func(path string, settles bool) { w.names[path] = w.names[path] || settles }
	for _, r := range w.calls {
		w.actions[w.path(r.name)] = r.Action
		if r.Kind == journal.KindDo || r.Kind == journal.KindRun || r.Compensates != "" {
			ran := r.Kind == journal.KindRun && !r.OnlyLooks() && (r.Status == journal.StatusDone || r.Unknown())
			otherLinked := r.compensates && r.Compensates == ""                           // only a call that acted is that
			note(w.path(r.name), r.gaveBack || otherLinked || ran && r.Compensates == "") // planRequest says it of any other Do
		}
	}
	names := namerFor(w.view)
	note(w.path(names.name(w.view.Generation, 0, journal.FromBody)), false)
	for _, s := range w.view.Past {
		note(w.path(names.name(s.Generation, max(s.Attempt, 1), journal.FromBody)), false)
		if s.Pruned != nil {
			note(w.path("g"+strconv.Itoa(s.Generation)), false)
		}
	}
}

// noteSettling notes that Skip settles something by the names of those tries that settles
// holds for.
func (w *runPlanner) noteSettling(tries []callRecord, settles func(callRecord) bool) {
	for _, r := range tries {
		if settles(r) {
			w.names[w.path(r.name)] = true
		}
	}
}

// Skipped is a name in Skip that settled something, so this undo did not look at it. It does
// not say that the thing stands: an earlier undo, the flow or a person may have given it back.
// One payment has two lines when Skip named two tries of it.
type Skipped struct {
	// Key is the name that Skip was given: "pay#0", or "a1/pay#0" of an older attempt.
	Key string `json:"key"`

	// Action is the name of the action of the call that Key names, "" for a Run, a body, a
	// generation and a child run.
	Action string `json:"action,omitempty"`
}

// skipped are the names in Skip that settled something, sorted.
func (p *planner) skipped() (out []Skipped) {
	for _, name := range slices.Sorted(maps.Keys(p.skip)) {
		if p.names[name] {
			out = append(out, Skipped{Key: name, Action: p.actions[name]})
		}
	}
	return out
}

// checkSkips refuses a name in Skip that settles nothing, since the run and the runs below
// it do not have it or what it names did nothing: who gave a charge back by hand and named
// it wrongly would have it given back twice. It lists the names that settle something,
// those of the effects that would be undone first.
func (p *planner) checkSkips(effects []effect) error {
	var wrong []string
	for _, name := range slices.Sorted(maps.Keys(p.skip)) {
		switch settles, known := p.names[name]; {
		case !known:
			wrong = append(wrong, strconv.Quote(name)+", which the run did not do")
		case !settles:
			wrong = append(wrong, strconv.Quote(name)+", which did nothing, so it settles nothing")
		}
	}
	if len(wrong) == 0 {
		return nil
	}
	maps.DeleteFunc(p.names, func(_ string, settles bool) bool { return !settles })
	var have []string
	for _, e := range effects {
		have = append(have, e.Path)
		delete(p.names, e.Path)
	}
	const most = 20
	have = append(have, slices.Sorted(maps.Keys(p.names))...)
	if n := len(have) - most; n > 0 {
		have = append(have[:most], fmt.Sprintf("and %d more", n))
	}
	return fmt.Errorf("%w: Skip names %s. Nothing was undone. The names that settle something: %s",
		workflow.ErrMisuse, strings.Join(wrong, "; "), cmp.Or(strings.Join(have, ", "), "none"))
}
