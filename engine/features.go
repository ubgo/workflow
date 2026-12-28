package engine

import "github.com/ubgo/workflow/journal"

// FeatureLister is optional: a backend that says which author-facing
// features it has (design 8.2). One without it is judged by its abilities.
type FeatureLister interface {
	Features() journal.Features
}

// Features is the author-facing summary of the backend (design 8.2): what
// the backend says, else what its abilities imply. workflowtest.Requires
// compares it with what flows and schedules need.
func (e *Engine) Features() journal.Features {
	if fl, ok := e.be.(FeatureLister); ok {
		return fl.Features()
	}
	var out journal.Features
	if e.Has(CapSchedules) {
		out = append(out, journal.Schedules, journal.ScheduleZones)
	}
	if e.Has(CapTx) {
		out = append(out, journal.TxStart)
	}
	if e.Has(CapNotify) {
		out = append(out, journal.InstantWake)
	}
	if e.Has(CapView) || e.Has(CapQuery) {
		out = append(out, journal.RunHistory)
	}
	return out
}
