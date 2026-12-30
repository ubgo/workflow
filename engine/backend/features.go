package backend

import "github.com/ubgo/workflow/journal"

// FeatureLister is optional: a backend that says which author-facing
// features it has. One without it is judged by its abilities.
type FeatureLister interface {
	Features() journal.Features
}

// Features is the author-facing summary of a backend: what it says of itself,
// else what its abilities imply. workflowtest.Requires compares it with what
// flows and schedules need.
func Features(be Backend) journal.Features {
	if fl, ok := be.(FeatureLister); ok {
		return fl.Features()
	}
	var out journal.Features
	if Has(be, CapSchedules) {
		out = append(out, journal.Schedules, journal.ScheduleZones)
	}
	if Has(be, CapTx) {
		out = append(out, journal.TxStart)
	}
	if Has(be, CapNotify) {
		out = append(out, journal.InstantWake)
	}
	if Has(be, CapView) || Has(be, CapQuery) {
		out = append(out, journal.RunHistory)
	}
	return out
}
