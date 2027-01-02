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
| `UpstreamLimit.Wait` in a loop | [`lib/ratelimit`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit): `Hold` before the call, or `TakeOrSnooze` inside it, which gives up after 100 waits |
| `ConcurrencyQueueNewest` | `LimitBy` lets every reply run, one after the other. As before, the run looks whether a newer message is there, and ends |
| Hatchet's own dashboard | The [admin page](admin.md) |

One thing gets better: a start can be in [one transaction](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx) with your own rows.

## On v0.1? Go to v0.2.8 first

We tried this road from v0.1.1 with the two steps below. **A move straight from v0.1.1 to v0.3 was not tried.**

1. Update the app to `github.com/ubgo/workflow@v0.2.8` and `github.com/ubgo/workflow/hatchet@v0.2.5`, on the same Hatchet. Only code that builds or compares `Caps` has to change; the [changelog](../../CHANGELOG.md) has a table for it under 0.2.0. Two things behave differently: a wait now lasts its full time, also when the step's `Timeout` is shorter, and the text of a timeout error is another one.
2. Let it work for some days, and then begin with the next part. In our trial it was some minutes.

The first step is not a formality. In v0.1 `Cancel` could say yes to a delayed run that was due in a few seconds, and Hatchet started it all the same. A hand-over that cancels such a run would do its work twice. Since v0.2.1 `Cancel` returns an error then.

The new version goes on with the runs that the old one left on Hatchet. We stopped the two old workers three times with runs open, once with a kill in the middle of steps, and started the new ones. Delayed runs, replies, runs between two tries, a parent with its children and a batch of 200 all ended, each effect once. Look at three things before:

- **A wait that began on v0.1 keeps its short end.** There it ends at the step's `Timeout`. Two refunds, on a step with a timeout of a minute, ended as "not paid" before the new version was up. With a longer timeout they went on.
- **The outbox has no way back.** From v0.2.17 on, `sqlstore` renames its table, and v0.1.1 does not find it any more.
- **A batch manager on the default sources.** `WithCompletionSource()` with nothing in it meant "the defaults" in v0.1, and means "none" since.

## Before the evening

Release the app once more on v0.2, with these five changes:

1. **A row that says who has the desk:** `old`, `closed` or `new`, and when it was closed. The old program starts runs only under `old`, the new one only under `new`. A web handler reads the row with `FOR SHARE` in the transaction around its start, and answers 503 under any other word. The old worker reads it before it makes its named schedules, and makes them only under `old`. The old web takes a decision only under `old` and `closed`: under `new` it would send it to Hatchet, where nobody waits. So the program that closes the desk waits for the starts under way. A consumer stops reading its queue. **A step of a run that is open must still be able to start runs**, or its next job is lost: put the check into the handlers, not into the client. Closing the desk a second time keeps the first time.
2. **Save each event before you send it.** `Signal` in v0.2 returns no error when nobody waits. A decision that comes while its run is being handed over would be lost, and the sender would read 200. Write the decision into the refund's row first. Let the hand-over lock the same row when it writes its note. Then one of the two wins, and the other knows it.
3. **The hand-over**, as on the page about it. Do not go by the status `waiting` there: with this driver a run that waits may read `running` for as long as it waits. Decide by your own tables, for example "the question is sent, and no decision is saved". When a decision is saved and its run still waits, send it again: the program may have died before it was sent.

   The `confirm` of that page needs one more case. A delayed run without a key, which is every delayed run that v0.1 made, is gone from `Runs` once it is cancelled. When `Runs` finds nothing, ask `Status` for the same ref. It says `cancelled` after about ten seconds for each run, so ask for several at a time.
4. **A list of what is open.** The query on `wf_runs` finds nothing here. The list has five parts:
   - `Runs` of the driver's own client, `*hatchet.Client`, for the states `scheduled`, `queued`, `running` and `waiting`. If other apps use the same Hatchet, ask for each of your workflows by name.
   - The runs that a cron fired. `Runs` leaves them out, so ask Hatchet's own API or dashboard.
   - Open batches, in your own table.
   - The outbox, if you use the one of v0.2: no entry is `pending`. Its relay must work until then.
   - Failed runs, which nobody can retry once the old worker is gone. [Settle them](moving-from-v0.2.md#the-order-of-a-move).
5. **A table with a row per tick**, with the schedule's name and the tick's time, written by the run. It shows later which ticks nobody did. Write down too when each schedule was made, which ones are paused, and from when on every old worker wrote this table. Let this release work for more than an hour before the evening. A schedule's name in v0.3 has no `/`, so choose the new names now.

## The evening

1. **Close the desk.** The old worker stays up.
2. **Take your schedules off Hatchet**, those from `Workflow.Cron` too. `WithoutScheduler` does not exist here, and stopping the worker stops nothing. `Schedules` also lists those of other apps on the same Hatchet, and what you remove there does not come back by itself. So go by your own list, and write down what you took. This is code for your v0.2 release:

   <!-- no snippet: it is code for v0.2, and the examples are built with v0.3 -->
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

   A run may stay on the list as `running` for ever although its work is done. We saw one, the child of a run from the update. If your own tables say that the work is done, `Cancel` takes it off the list.
4. **Stop everything old:** the worker, each web process, each consumer, the relay. An old web process that stays up and does not obey the row starts work on Hatchet that nobody does. Then look at `Schedules` once more: a worker that restarted late may have put one back.
5. **Take the schedules over,** right before step 6. For a paused one call `PutSchedule` and then `PauseSchedule`: no tick of it is made up now. When you let it go on one day with `ResumeSchedule`, the pause counts as missed ticks; if you do not want them, give it `Misfire(Skip, 0)`. For each other one call the function below. `since` is the latest of three times: an hour before the closing, because a tick may have been lost then; when the schedule was made; and from when on every old worker wrote the table of ticks. Ticks from before that table would be done twice:

<!-- snippet: examples/moving-from-v0.2/ticks_test.go#missed -->
```go
// takeSchedule puts a schedule into the new tables and starts the ticks after
// since that nobody fired. input makes a run's input from its tick, the same one
// at each call. fired says what anybody did, the new program too, from the
// app's own table. Until the first new worker is up it can be called again.
func takeSchedule[In, Out any](ctx context.Context, eng *engine.Engine, flow workflow.Flow[In, Out], def workflow.ScheduleDef, input func(tick time.Time) In, since time.Time, fired func(time.Time) bool) error {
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
		ticks, err := missed(row, since, fired)
		if err != nil {
			return err
		}
		for _, tick := range ticks {
			key := "tick/" + def.Name + "/" + tick.UTC().Format(time.RFC3339)
			_, err := flow.Start(ctx, eng, input(tick), workflow.Key(key))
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

// missed returns the ticks after since and before the first one of the new
// schedule that nobody fired.
func missed(row backend.ScheduleRow, since time.Time, fired func(time.Time) bool) ([]time.Time, error) {
	if since.IsZero() || !since.Before(row.Next) {
		return nil, fmt.Errorf("schedule %s: no ticks can be missed since %v", row.Def.Name, since)
	}
	s, err := cron.Parse(row.Def.Spec.Expr)
	if err != nil {
		return nil, err
	}
	loc := row.Def.Spec.Loc
	if loc == nil {
		loc = time.UTC
	}
	all := s.Between(since, row.Next, loc, maxTicks)
	if len(all) == maxTicks {
		return nil, fmt.Errorf("schedule %s: more than %d ticks were missed", row.Def.Name, maxTicks)
	}
	return slices.DeleteFunc(all, func(tick time.Time) bool { return !tick.Before(row.Next) || fired(tick) }), nil
}
```

   A run started by hand has no `Tick`, so `input` puts the time into its input. If a tick has passed before step 6, do the schedules once more. With a step of seconds that is not possible: where each tick has work of its own, give the schedule [`Misfire(FireAll, 0)`](../concepts/schedules-and-limits.md). **Do not call this once a new worker is up**, or ticks can be done twice.
6. **[Take the notes over](handing-over-from-v0.2.md#the-new-program-takes-over), start the new workers and the new web processes, and set the row to `new`.** Then look at `Schedules` on Hatchet once more, and again the next day. In our trial an old worker that did not read the row was started by mistake. It put two schedules back, and each of their ticks was done twice until we removed them. We added the check of the row after that and tried it on its own, for some seconds: such a worker put none back, neither under `closed` nor under `new`.

## How long it takes

The desk is closed from step 1 to step 6. The old program works until step 4, the new one from step 6, and never both. The longest run that you cannot hand over decides how long that is: for the help desk a reply with all its tries, about twelve minutes at worst. Without a hand-over it would be the refund, three days.

We did this evening for real, with a help desk of our own on a real Hatchet engine. Requests kept coming, two workers were up, and runs of every kind were open. We killed the hand-over, the take-over and the way back in the middle, and called each again.

| What we did | Closed for |
|---|---|
| The whole evening, with a planned break of two minutes | 182 seconds |
| The evening up to step 5, then the way back | 159 seconds, 28 of them for a repair |
| The whole evening after that | 50 seconds |
| Back to v0.2 after step 6 | 56 seconds |

In these four, each reminder, refund, reply and tick came once, except the ticks of the old worker in step 6. Our program also made up ticks from before a schedule was made, which `since` now leaves out. An evening before them stopped at faults of this page and of our program, which are corrected.

**Not tried:**

- the code of step 5 on the real desk in its present form: `input` and `since` came after the trial, and only [its tests](../../examples/moving-from-v0.2/ticks_test.go) run it
- an old worker that reads the row, through a whole evening
- calling the move off while runs are still open on Hatchet
- the waits on the way back, which came after the trial: for open runs of a tick, and for refunds to take their decision
- schedules slower than a minute, with seconds or in a time zone
- a consumer of a queue, and an outbox entry that is still pending in step 3
- a worker or web process killed during the evening
- a Hatchet or Postgres that is down for a while
- the load of a real app, since all ran on one machine

So try your own move on a copy first.

## The way back

Until step 6 begins, the old program can [take its notes back](handing-over-from-v0.2.md#calling-it-off). **If runs are still open on Hatchet, go on with step 3 until the list is empty, and only then go back.** The second point below can fail a run that still waits. Four things are special here, in this order:

1. **The new schedules must go**, with the runs they were given. Otherwise the next evening finds them, and loses ticks or does them twice:

<!-- snippet: examples/moving-from-v0.2/ticks_test.go#leave -->
```go
// leaveSchedule undoes takeSchedule when the move is called off before a new
// worker was up: the old program fires the schedule and makes up its ticks.
func leaveSchedule(ctx context.Context, eng *engine.Engine, def workflow.ScheduleDef) error {
	if err := eng.DeleteSchedule(ctx, def.Flow, def.Name); err != nil && !errors.Is(err, workflow.ErrNotFound) {
		return err
	}
	_, err := eng.CancelMatching(ctx, backend.RunQuery{Flow: def.Flow, Statuses: []workflow.RunStatus{workflow.StatusQueued}})
	return err
}
```

2. **A cron from `Workflow.Cron` does not come back by itself.** Hatchet makes its trigger only when the workflow's declaration changes, so after `Unschedule` the same worker brings none, and says nothing. Start the worker once without `Cron`, stop it, and start it with `Cron`. Make the named schedules again, with a command of its own, since the worker makes none while the desk is closed. Pause those that were paused. Then compare `Schedules` with what you wrote down, and write down the time: from now on Hatchet fires again. Do this before you start any run, since a wait that is given to a worker about to stop can fail its run.
3. **There is no `EnqueueTx`.** A crash between the enqueue and the note could start a refund twice. So give each run an `IdempotencyKey` and a label with the id of its note, not of the refund: an older run for the same refund may have ended well. After a crash wait a minute, since the list is late. Then look for a run with that label in any state but `cancelled`, and start one only if there is none. The key alone is not enough: Hatchet forgets it when the first step has ended. When all are back and wait, send each saved decision again until the refund's own row says that it is decided: one that came before its run waited was lost.
4. **The ticks of the pause are yours.** `BackfillPlan` of v0.2 lists them, from some minutes before the closing to the time you wrote down in the second point, but none from before the schedule was made. Go through them one by one: if your table of ticks has it, leave it out, else call `Backfill` with a range that holds only this tick. It gives the run its tick's time. With `hatchet` v0.2.5 `Backfill` fails with "Additional metadata filters must be in the format key:value". Give it `struct{ workflow.Client }{client}` in place of `client`: that hides the call that fails. But that call is also how `Backfill` finds a run that has ended, so **never give it a whole range again**: it would do the finished ticks twice. One by one, as above, each came once, also after a kill. A tick is in your table only when its run has written it.

   So **before each call, the first one too, wait until no run of a tick is open**, those that Hatchet fired included. See them where the list of what is open gets them. After a crash wait a minute first, since the list is late.

   Then set the row to `old`, and clear the time of the closing, or the next evening keeps this one's.

After step 6 the way back is longer: the new program gives away what waits, and the old one takes it, [as on the other page](handing-over-from-v0.2.md#calling-it-off). We did it once with a function of our own. If you want that road, write and try it before the evening.

## Pitfalls

- **Old run ids in links.** They mean nothing to v0.3. Before you stop, copy how each run ended into a table of your own, and for work that was handed over, the id of its new run.
- **Two pools on one Postgres.** For an evening the old web, the new web and a worker share it with the runs, which it did not hold before. Set a maximum on each pool, and count them together. A web handler that holds the row of the desk needs a second connection for its start: give the check a pool of its own, or all handlers can wait for each other.
- **Hatchet's own database.** Keep Hatchet until nobody asks about an old run any more. Then switch it off.

## Next

- [Moving from v0.2](moving-from-v0.2.md): the code, the names, and what behaves differently.
- [Schedules and limits](../concepts/schedules-and-limits.md): what happens to ticks that were missed.
