package sqlstore

import (
	"slices"

	"github.com/ubgo/workflow/journal"
)

// Features is what every store has (design 8.2), for a test at the desk with
// workflowtest.Requires. A backend with a listener (WithListener) also has
// journal.InstantWake: Engine.Features says what a running one has.
var Features = journal.Features{journal.Durable, journal.MultiNode, journal.Schedules, journal.ScheduleZones, journal.TxStart, journal.RunHistory}

// Features implements engine.FeatureLister.
func (b *Backend) Features() journal.Features {
	f := slices.Clone(Features)
	if b.s.listener != nil {
		f = append(f, journal.InstantWake)
	}
	return f
}
