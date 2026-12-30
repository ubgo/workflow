package memory

import "github.com/ubgo/workflow/journal"

// Features is what the memory backend has: schedules in any
// zone, a wake within the process, and the history of runs while the process
// lives. It is not durable and serves one process.
var Features = journal.Features{journal.Schedules, journal.ScheduleZones, journal.InstantWake, journal.RunHistory}

// Features implements backend.FeatureLister.
func (b *Backend) Features() journal.Features { return Features }
