package memory

import "github.com/ubgo/workflow/journal"

// Features returns what the memory backend has: schedules in any zone, a wake
// within the process, and the history of runs while the process lives. It is
// not durable and serves one process. Compare it with what your flows need
// before you choose this backend for more than tests. Each call returns a list
// of its own, which the caller may change.
func Features() journal.Features {
	return journal.Features{journal.Schedules, journal.ScheduleZones, journal.InstantWake, journal.RunHistory}
}

// Features implements backend.FeatureLister: it answers the function Features.
func (b *Backend) Features() journal.Features { return Features() }
