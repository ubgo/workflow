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

1. Update the app to `github.com/ubgo/workflow@v0.2.8` and `github.com/ubgo/workflow/hatchet@v0.2.5`, on the same Hatchet. Only code that builds or compares `Caps` has to change; the [changelog](../../CHANGELOG.md) has a table for it under 0.2.0. Two things behave differently: a wait now lasts its full time, also when the step's `Timeout` is shorter, and the text of a timeout error is another one.
2. Let it work for some days. Then begin with the next part.

The first step is not a formality. In v0.1 `Cancel` could say yes to a delayed run that was due in a few seconds, and Hatchet started it all the same. A hand-over that cancels such a run would do its work twice. Since v0.2.1 `Cancel` returns an error then.

We did not test how the new version takes over runs that the old one has left on Hatchet. Update at a quiet hour, with few runs open, and look at each that was.

## Before the evening

Release the app once more on v0.2, with these five changes:

1. **A row that says who has the desk:** `old`, `closed` or `new`, and when it was closed. The old program starts runs only under `old`, the new one only under `new`. A web handler reads the row with `FOR SHARE` in the transaction around its start, and answers 503 under any other word. The old one takes a decision only under `old` and `closed`: under `new` it would send it to Hatchet, where nobody waits. So the program that closes the desk waits for the starts under way. A consumer stops reading its queue. **A step of a run that is open must still be able to start runs**, or its next job is lost: put the check into the handlers, not into the client. Closing the desk a second time keeps the first time.
2. **Save each event before you send it.** `Signal` in v0.2 returns no error when nobody waits. A decision that comes while its run is being handed over would be lost, and the sender would read 200. Write the decision into the refund's row first. Let the hand-over lock the same row when it writes its note. Then one of the two wins, and the other knows it.
3. **The hand-over**, as on the page about it. Do not go by the status `waiting` there: with this driver a run that waits may read `running` for as long as it waits. Decide by your own tables, for example "the question is sent, and no decision is saved". When a decision is saved and its run still waits, send it again: the program may have died before it was sent.
4. **A list of what is open.** The query on `wf_runs` finds nothing here. The list has five parts:
   - `Runs` of the driver's own client, `*hatchet.Client`, for the states `scheduled`, `queued`, `running` and `waiting`. If other apps use the same Hatchet, ask for each of your workflows by name.
   - The runs that a cron fired. `Runs` leaves them out, so ask Hatchet's own API or dashboard.
   - Open batches, in your own table.
   - The outbox, if you use the one of v0.2: no entry is `pending`. Its relay must work until then.
   - Failed runs, which nobody can retry once the old worker is gone. [Settle them](moving-from-v0.2.md#the-order-of-a-move).
5. **A table with a row per tick**, with the schedule's name and the tick's time, written by the run. It shows later which ticks nobody did.

## The evening

1. **Close the desk.** The old worker stays up.
2. **Take your schedules off Hatchet**, those from `Workflow.Cron` too. `WithoutScheduler` does not exist here, and stopping the worker stops nothing. `Schedules` also lists those of other apps on the same Hatchet, and what you remove there does not come back by itself. So go by your own list, and write down what you took:

   ```go
   schedules, err := client.Schedules(ctx) // client is the *hatchet.Client itself
   if err != nil {
   	return err
   }
   for _, s := range schedules {
   	if !ours[s.Workflow] { // the names of this app's workflows
   		continue
   	}
   	log.Info("removed", "workflow", s.Workflow, "name", s.Name, "cron", s.Cron, "paused", s.Paused, "labels", s.Labels)
   	if err := client.Unschedule(ctx, s.ID); err != nil {
   		return err
   	}
   }
   ```

   The input of a schedule is not in the list. If you made some at run time, for example one per customer, keep their inputs in a table of your own.

   Do it again in each round of the next step: an old worker that restarts can bring one back.
3. **Hand over what waits, and let the rest finish.** Leave out what is due within a minute: it ends by itself. Go on until the list is empty, and stays empty for a while. One empty answer is no proof, because Hatchet shows a new run some seconds late and may still fire a tick. We waited 15 seconds, which is a guess.
4. **Stop everything old:** the worker, each web process, each consumer, the relay. An old web process that stays up and does not obey the row starts work on Hatchet that nobody does. Then look at `Schedules` once more: a worker that restarted late may have put one back.
5. **Take the schedules over,** right before step 6. For each one, call this:

<!-- snippet: examples/moving-from-v0.2/ticks_test.go#missed -->
```go
// takeSchedule puts a schedule into the new tables and starts the ticks that
// nobody fired since the closing of the old program. fired are those that
// anybody did, the new program too, from the app's own table. Until the first
// new worker is up it can be called again.
func takeSchedule(ctx context.Context, eng *engine.Engine, report workflow.Flow[time.Time, string], def workflow.ScheduleDef, closed time.Time, fired func(time.Time) bool) error {
	// PutSchedule keeps the next tick of a schedule that is there, from a call
	// before or from a move that was called off. So delete it first.
	if err := eng.DeleteSchedule(ctx, def.Flow, def.Name); err != nil && !errors.Is(err, workflow.ErrNotFound) {
		return err
	}
	if err := eng.PutSchedule(ctx, def); err != nil {
		return err
	}
	rows, err := eng.Schedules(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.Def.Flow != def.Flow || row.Def.Name != def.Name {
			continue
		}
		ticks, err := missed(row, closed, fired)
		if err != nil {
			return err
		}
		for _, tick := range ticks {
			key := "tick/" + def.Name + "/" + tick.UTC().Format(time.RFC3339)
			_, err := report.Start(ctx, eng, tick, workflow.Key(key))
			if errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) {
				continue // a call before this one has started it
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// missed returns the ticks before the first one of the new schedule that
// nobody fired. It looks from an hour before the closing: one may have been
// lost then.
func missed(row engine.ScheduleRow, closed time.Time, fired func(time.Time) bool) ([]time.Time, error) {
	s, err := cron.Parse(row.Def.Spec.Expr)
	if err != nil {
		return nil, err
	}
	loc := row.Def.Spec.Loc
	if loc == nil {
		loc = time.UTC
	}
	all := s.Between(closed.Add(-time.Hour), row.Next, loc, maxTicks)
	if len(all) == maxTicks {
		return nil, fmt.Errorf("schedule %s: more than %d ticks since the closing", row.Def.Name, maxTicks)
	}
	return slices.DeleteFunc(all, func(tick time.Time) bool { return !tick.Before(row.Next) || fired(tick) }), nil
}
```

   A run started by hand has no `Tick`, so it gets the time in its input. If a tick has passed before step 6, do the schedules once more. With a step of seconds that is not possible: where each tick has work of its own, give the schedule [`Misfire(FireAll, 0)`](../concepts/schedules-and-limits.md). **Do not call this once a new worker is up**, or ticks can be done twice.
6. **[Take the notes over](handing-over-from-v0.2.md#the-new-program-takes-over), start the new workers and the new web processes, and set the row to `new`.**

## How long it takes

The desk is closed from step 1 to step 6. The old program works until step 4, the new one from step 6, and never both. The longest run that you cannot hand over decides how long that is: for the help desk a reply with all its tries, about twelve minutes at worst. Without a hand-over it would be the refund, three days.

We tried this by hand with a help desk of eight workflows on a real Hatchet engine, on v0.2.8, while requests kept coming. It was closed for about 80 seconds. Of 130 reminders and 48 decisions on refunds, each was done once, and no tick was done twice. That was our own program, and this page has become stricter since then: its steps were checked by reading, and only step 5 and its undoing are tested. So try your own move on a copy first.

## The way back

Until step 6 begins, the old program can [take its notes back](handing-over-from-v0.2.md#calling-it-off). Four things are special here, in this order:

1. **The new schedules must go**, with the runs they were given. Otherwise the next evening finds them, and loses ticks or does them twice:

<!-- snippet: examples/moving-from-v0.2/ticks_test.go#leave -->
```go
// leaveSchedule undoes takeSchedule when the move is called off before a new
// worker was up: the old program fires the schedule and makes up its ticks.
func leaveSchedule(ctx context.Context, eng *engine.Engine, def workflow.ScheduleDef) error {
	if err := eng.DeleteSchedule(ctx, def.Flow, def.Name); err != nil && !errors.Is(err, workflow.ErrNotFound) {
		return err
	}
	_, err := eng.CancelMatching(ctx, engine.RunQuery{Flow: def.Flow, Statuses: []workflow.RunStatus{workflow.StatusQueued}})
	return err
}
```

2. **A cron from `Workflow.Cron` does not come back by itself.** Hatchet makes its trigger only when the workflow's declaration changes, so after `Unschedule` the same worker brings none, and says nothing. Start the worker once without `Cron`, stop it, and start it with `Cron`. Make the named schedules again. Then compare `Schedules` with what you wrote down. Do this before you start any run, since a wait that is given to a worker about to stop can fail its run.
3. **There is no `EnqueueTx`.** A crash between the enqueue and the note could start a refund twice. So give each run an `IdempotencyKey` and a label with the id of its note, not of the refund: an older run for the same refund may have ended well. After a crash wait a minute, since the list is late. Then look for a run with that label in any state but `cancelled`, and start one only if there is none. The key alone is not enough: Hatchet forgets it when the first step has ended.
4. **The ticks of the pause are yours.** Compare the table of ticks with the schedule, and start what is missing with `Backfill` of v0.2, which gives each run its tick's time. Give it only the range that was missed. Then set the row to `old`, and clear the time of the closing, or the next evening keeps this one's.

## Pitfalls

- **Old run ids in links.** They mean nothing to v0.3. Before you stop, copy how each run ended into a table of your own, and for work that was handed over, the id of its new run.
- **Two pools on one Postgres.** For an evening the old web, the new web and a worker share it with the runs, which it did not hold before. Set a maximum on each pool, and count them together.
- **Hatchet's own database.** Keep Hatchet until nobody asks about an old run any more. Then switch it off.

## Next

- [Moving from v0.2](moving-from-v0.2.md): the code, the names, and what behaves differently.
- [Schedules and limits](../concepts/schedules-and-limits.md): what happens to ticks that were missed.
