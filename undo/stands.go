package undo

import (
	"slices"

	"github.com/ubgo/workflow/journal"
)

// bodies names every body of the run, in any kept attempt and generation,
// whose work is in no saved call and stands or may stand (design 4.7, "What
// may stand"): a plain job, or a flow that worked in its body. It is the one
// place undo asks that. An unknown one is settled by nothing: the view does
// not say whether the body read its key, by which a later no could speak for
// it.
func bodies(v journal.View) (names []string) {
	n := namerOf(v)
	add := func(generation, attempt int, end journal.BodyEnd) {
		if end == journal.BodyDone || end == journal.BodyUnknown {
			names = append(names, n.name(generation, attempt, journal.FromBody))
		}
	}
	for _, s := range v.Past {
		add(s.Generation, max(s.Attempt, 1), s.Trace())
	}
	if !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits) {
		add(v.Generation, 0, v.BodyEnd)
	}
	return names
}

// passedRuns names the Runs whose work stands or may stand: a Run has no undo
// by its definition, so undo passes over it and says so.
func passedRuns(recs []rec, state map[int]outcome) (names []string) {
	for i, r := range recs {
		if r.Kind == journal.KindRun && !r.ReadOnly && !r.NoEffect && r.Compensates == "" && state[i] != journal.UndoneDone &&
			(r.Status == journal.StatusDone || r.Unknown()) {
			names = append(names, r.name)
		}
	}
	return names
}
