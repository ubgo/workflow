# Leaving Hatchet

Bob's help desk is on v0.2, but its runs are not in his database. They live in [Hatchet](https://github.com/hatchet-dev/hatchet), which the app reaches through the driver module `github.com/ubgo/workflow/hatchet`. v0.3 has no such driver, so the desk moves to [`sqlstore`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore) on the Postgres it already has. On the evening of the move the old worker is stopped, and at two at night Hatchet still fires the nightly report. It never stopped: only the worker did.

This page says what is different when the old runs are in Hatchet. Read [Moving from v0.2](moving-from-v0.2.md) first for the code and the names, and [Handing over work that waits](handing-over-from-v0.2.md) for runs that wait for days.

## What has no equal

Look at this list before you plan. Each line has a way out.

| In v0.2 with the driver | In v0.3 |
|---|---|
| Cron with seconds: `CronSeconds`, `Schedule.Seconds` | `@every 5s` for a fixed step. A schedule at second 5 of each minute has no form: start it at the minute, and `Sleep` first |
| A cron fires while no worker is up, and the run waits in Hatchet | Nothing fires without a worker. When one is back, the [misfire rule](../concepts/schedules-and-limits.md) decides which ticks are made up |
| A batch that cancels the rest after a failure | A `Spawn` with [`ReportEach`](https://pkg.go.dev/github.com/ubgo/workflow#ReportEach), and `Wait` on `Ended`. Return a result that says "stopped", and no error: only a parent that is done cancels its children |
| A key of your own on a spawned child | The library makes the key. Put your own name for the work into the child's input |
| `UpstreamLimit.Wait` in a loop | [`lib/ratelimit`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit): `Take` before the call, or `TakeOrSnooze` inside it, which gives up after 100 waits |
| `ConcurrencyQueueNewest` | `LimitBy` lets every reply run, one after the other. As before, the run looks whether a newer message is there, and ends |
| Hatchet's own dashboard | The [admin page](admin.md) |

One thing gets better: a start can be in [one transaction](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx) with your own rows.

## On v0.1? Go to v0.2.8 first

Everything here was tried with an app on v0.2.8. **A move straight from v0.1.1 was not tried.** So take two steps:

1. Update the app to `github.com/ubgo/workflow@v0.2.8` and `github.com/ubgo/workflow/hatchet@v0.2.5`, on the same Hatchet. Only code that builds or compares `Caps` has to change; the [changelog](../../CHANGELOG.md) has a table for it under 0.2.0.
2. Let it work for some days. Then begin with the next part.

The first step is not a formality. In v0.1 `Cancel` could say yes to a delayed run that was due in a few seconds, and Hatchet started it all the same. A hand-over would do that work twice. Since v0.2.1 `Cancel` returns an error then.

We did not test how the new version takes over runs that the old one has left on Hatchet. Update at a quiet hour, with few runs open, and look at each that was.

## Before the evening

Release the app once more on v0.2, with these four changes:

1. **A switch that closes the desk.** Keep it in a row of your database. Everything that starts a run reads the row with `FOR SHARE` in the transaction around its start, and answers 503 when the desk is closed. So the program that closes it waits for the starts under way.
2. **Save each event before you send it.** `Signal` in v0.2 returns no error when nobody waits. A decision that comes while its run is being handed over would be lost, and the sender would read 200. Write the decision into the refund's row first. Let the hand-over lock the same row when it writes its note. Then one of the two wins, and the other knows it.
3. **The hand-over**, as on the page about it. Do not go by the status `waiting` there: with this driver a run that waits may read `running` for as long as it waits. Decide by your own tables, for example "the question is sent, and no decision is saved".
4. **A list of what is open.** The query on `wf_runs` finds nothing here. Ask `Runs` of the client for the states `scheduled`, `queued`, `running` and `waiting`. **It leaves out the runs that a cron fired.** Ask Hatchet's own API or dashboard for those. Count open batches in your own table too.

## The evening

1. **Close the desk.** The old worker stays up.
2. **Take every schedule off Hatchet**, those from `Workflow.Cron` too. `WithoutScheduler` does not exist here, and stopping the worker stops nothing:

   ```go
   schedules, err := client.Schedules(ctx) // of the v0.2 client
   if err != nil {
   	return err
   }
   for _, s := range schedules {
   	if err := client.Unschedule(ctx, s.ID); err != nil {
   		return err
   	}
   }
   ```

   Do it again in each round of the next step: an old worker that restarts can bring one back.
3. **Hand over what waits, and let the rest finish.** Leave out what is due within a minute: it ends by itself. Go on until nothing is open, and has not been for 15 seconds. One empty answer is no proof, because Hatchet shows a new run a moment late and may still fire a tick.
4. **Stop the old worker.**
5. **Put the new schedules, and make up the missed ticks.** [`PutSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.PutSchedule) fixes the first tick of a schedule before any worker is up. What lies between the closing and that tick is yours:

<!-- snippet: examples/moving-from-v0.2/ticks_test.go#missed -->
```go
// missed returns the ticks of a schedule that nobody fired between the closing
// of the old program and the first tick of the new one. fired are the ticks
// that the old program did, from the app's own table.
func missed(row engine.ScheduleRow, closed time.Time, fired func(time.Time) bool) ([]time.Time, error) {
	s, err := cron.Parse(row.Def.Spec.Expr)
	if err != nil {
		return nil, err
	}
	loc := row.Def.Spec.Loc
	if loc == nil {
		loc = time.UTC
	}
	var ticks []time.Time
	for _, tick := range s.Between(closed.Add(-time.Hour), row.Next, loc, 10_000) { // an hour earlier: one may have been lost before
		if tick.Before(row.Next) && !fired(tick) {
			ticks = append(ticks, tick)
		}
	}
	return ticks, nil
}
```

   Start each with its time in the input, since a run started by hand has no `Tick`, and with a key made of that time. For this your app needs a table with a row per tick.
6. **Take the notes over, start the new workers and the new web processes, and open the desk.**

## How long both run

Both programs are up only from step 1 to step 4, and only the old one works. The longest run that you cannot hand over decides how long: for the help desk a reply with all its tries, about twelve minutes at worst. Without a hand-over it would be the refund, three days.

We tried this by hand with a help desk of six workflows on a real Hatchet engine, on v0.2.8, while requests kept coming. It was closed for about 80 seconds. Of 130 reminders and 48 decisions on refunds, each was done once, and no tick was done twice. It is not a test that runs with each release, so try your own move on a copy.

## The way back

Until step 6 the old program can [take its notes back](handing-over-from-v0.2.md#calling-it-off). Two things are special here:

- **A cron from `Workflow.Cron` does not come back by itself.** Hatchet makes its trigger only when the workflow's declaration changes, so after `Unschedule` the same worker brings none, and says nothing. Start the worker once without `Cron`, stop it, and start it with `Cron`. Then look at `Schedules`. Do this before you start any run, since a wait that is given to a worker about to stop can fail its run.
- **There is no `EnqueueTx`.** A crash between the enqueue and the note would start a refund twice. Put a label with your own id on each run, and look for an open run with that label before you start one.

## Pitfalls

- **Old run ids in links.** They mean nothing to v0.3. Before you stop, copy how each run ended into a table of your own, and for work that was handed over, the id of its new run.
- **Two pools on one Postgres.** For an evening the old web, the new web and a worker share it with the runs, which it did not hold before. Set a maximum on each pool, and count them together.
- **Hatchet's own database.** Keep Hatchet until nobody asks about an old run any more. Then switch it off.

## Next

- [Moving from v0.2](moving-from-v0.2.md): the code, the names, and what behaves differently.
- [Schedules and limits](../concepts/schedules-and-limits.md): what happens to ticks that were missed.
