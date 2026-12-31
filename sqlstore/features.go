package sqlstore

import "github.com/ubgo/workflow/journal"

// Features returns what every store has, for a test with workflowtest.Requires that a
// flow's needs are met before it is deployed. A backend with a listener
// (WithListener) also has journal.InstantWake; Engine.Features says what a running
// engine has. Each call returns a list of its own, which the caller may change.
func Features() journal.Features {
	return journal.Features{
		journal.Durable,
		journal.MultiNode,
		journal.Schedules,
		journal.ScheduleZones,
		journal.TxStart,
		journal.RunHistory,
	}
}

// Features implements backend.FeatureLister.
func (b *Backend) Features() journal.Features {
	f := Features()
	if b.s.listener != nil {
		f = append(f, journal.InstantWake)
	}
	return f
}
