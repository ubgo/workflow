package undo

import "github.com/ubgo/workflow/journal"

// What of a run stands or may stand is journal.View.Stands's to say (design
// 4.7, "What may stand"); undo asks it for the work it has no action for.

// standsWhere names what stands or may stand in v, in any kept attempt and
// generation, that is wanted, as the run page names it: key is a stand's call,
// or its body.
func standsWhere(v journal.View, wanted func(journal.Stand) bool, key func(journal.Stand) string) (names []string) {
	n := namerOf(v)
	for _, s := range v.Stands() {
		if wanted(s) {
			names = append(names, n.name(s.Generation, max(s.Attempt, 1), key(s)))
		}
	}
	return names
}

// bodies names every body whose work is in no saved call: a plain job, or a
// flow that worked in its body.
func bodies(v journal.View) []string {
	return standsWhere(v, journal.Stand.Body, func(journal.Stand) string { return journal.FromBody })
}

// passedRuns names the Runs: a Run has no undo by its definition, so undo
// passes over it and says so. One that is a compensation, or that one gave
// back, is not named.
func passedRuns(v journal.View) []string {
	return standsWhere(v, func(s journal.Stand) bool {
		return s.Record.Kind == journal.KindRun && s.Record.Compensates == "" && !s.GivenBack
	}, func(s journal.Stand) string { return s.Record.Key })
}
