package undo

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// noteNames notes what Skip may name in this run, also where nothing is left to undo:
// each call that did something itself or gave something back, the body of each attempt,
// and each ended generation that was pruned. A Call or Spawn that started a child is
// no such name: what the child did has names of its own, and refuse notes the name of a
// child that cannot be read.
func (w *runPlanner) noteNames() {
	for _, r := range w.calls {
		if r.Kind == journal.KindDo || r.Kind == journal.KindRun || r.Compensates != "" {
			w.names[w.path(r.name)] = true
		}
	}
	names := namerFor(w.view)
	w.names[w.path(names.name(w.view.Generation, 0, journal.FromBody))] = true
	for _, s := range w.view.Past {
		w.names[w.path(names.name(s.Generation, max(s.Attempt, 1), journal.FromBody))] = true
		if s.Pruned != nil {
			w.names[w.path("g"+strconv.Itoa(s.Generation))] = true
		}
	}
}

// checkSkips refuses a name in Skip that the run and the runs below it do not have: who
// gave a charge back by hand and named it wrongly would have it given back twice. It
// lists the names there are, those of the effects that would be undone first.
func (p *planner) checkSkips(effects []effect) error {
	var wrong []string
	for _, name := range slices.Sorted(maps.Keys(p.skip)) {
		if !p.names[name] {
			wrong = append(wrong, strconv.Quote(name))
		}
	}
	if len(wrong) == 0 {
		return nil
	}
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
	return fmt.Errorf("%w: Skip names %s, which the run did not do, so nothing was undone: the names there are: %s",
		workflow.ErrMisuse, strings.Join(wrong, ", "), strings.Join(have, ", "))
}
