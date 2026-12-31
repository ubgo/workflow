package backend

import "github.com/ubgo/workflow/journal"

// FeatureLister is an optional interface for a backend that says itself what it
// offers to the author of a flow. Without it Features derives that from its
// abilities.
type FeatureLister interface {
	// Features lists what the backend offers.
	Features() journal.Features
}

// Features lists what a backend offers to the author of a flow: what it says
// itself (FeatureLister), else what follows from its abilities.
// workflowtest.Requires compares it with what your flows and schedules need.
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
