// Package memory is storage for an engine that keeps every run in the memory of
// this process. Use it in tests, in tools, and to try the engine without a
// database.
//
//	eng := engine.New(memory.New())
//
// It has keys, signals, child runs, schedules, limits, pauses, versions, queries
// and pruning, as package sqlstore has over a database. So a flow tested here
// moves to a database without a change; only the line that makes the storage is
// another one. What it lacks is a start inside a transaction of your own
// database, and workers in other processes. Several engines of this process may
// share one [Backend].
//
// When the process ends, every run is gone, the waiting ones too. Do not keep
// work here that must survive a restart or a deploy: take sqlstore, or package
// filestore for a tool with no engine. Finished runs stay in memory until they
// are pruned, so a process that lives long needs engine.Retention.
//
// # Tests with a clock that jumps
//
// Give the storage and the engine the same fake clock, and a flow that sleeps
// for a day ends at once:
//
//	c := clock.NewFake(start)
//	eng := engine.New(memory.New(memory.WithClock(c)), engine.Clock(c))
//
// Call the engine's Idle before each jump. A jump in the middle of a run also
// ends the time a worker may hold it, as if that worker had died, and the run
// is taken a second time.
//
// A long jump makes all that came due in it late, at the end of it. To let each thing happen
// at its own time, go from one to the next: the earliest time ahead of the clock among
// RunRow.DueAt of the queued and waiting runs (Engine.Query) and ScheduleRow.Next of the
// schedules that are not paused (Engine.Schedules). Call Idle, set the clock to it, and so on.
// Two things show in neither: what ends the wait of a run for a full limit (its whole-run
// Timeout, and the next look at a limit with MaxOf or HeldOutside), and the prune of
// engine.Retention.
//
// To get past the delay before another try, advance by the longest it can be:
// the policy's Max, which bounds the Jitter too. Without a Max it is the doubled
// delay and the share of Jitter more. Max does not bound a delay that the action or
// the policy names itself, with RetryAfter, Snooze or DelayFor: advance by that one.
// A flow with several tries needs Idle and Advance for each.
package memory
