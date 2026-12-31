package sqlstore

import (
	"slices"

	"github.com/ubgo/workflow/journal"
)

// Features is what every store has, for a test with workflowtest.Requires that a
// flow's needs are met before it is deployed. A backend with a listener
// (WithListener) also has journal.InstantWake; Engine.Features says what a running
// engine has.
var Features = journal.Features{
	journal.Durable,
	journal.MultiNode,
	journal.Schedules,
	journal.ScheduleZones,
	journal.TxStart,
	journal.RunHistory,
}

// Features implements backend.FeatureLister.
func (b *Backend) Features() journal.Features {
	f := slices.Clone(Features)
	if b.s.listener != nil {
		f = append(f, journal.InstantWake)
	}
	return f
}
