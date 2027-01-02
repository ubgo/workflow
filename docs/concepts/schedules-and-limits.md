# Schedules and limits

Every night at half past two Maria's shop writes a report. On Friday evening the server stopped, and nobody noticed until Monday morning. How many reports should there be on Monday: three, one or none? And a seller asks for ten payouts at once, but the bank takes one at a time. Which one goes first, and what do the other nine do meanwhile?

A **schedule** decides when a run starts. A **limit** decides how many runs go on at once. Both hold for all your workers together, on however many machines. How to declare them is in [Workers and storage](../start/workers.md#schedules). This page says what exactly they do. The program is [examples/schedules-and-limits](../../examples/schedules-and-limits/main.go).

## A tick

A schedule has a flow, a name, a time and an input. Each time it is due is a **tick**, and a tick starts one run. The run's key is made from the schedule's name and the tick, so ten workers that see the same tick start one run between them.

The time is a [cron expression](https://pkg.go.dev/github.com/ubgo/workflow/cron#Parse) with five fields, or `@hourly`, `@daily` and the like, or `@every 90m`. An `@every` counts from the start of 1970 in UTC, not from the moment you make the schedule: `@every 24h` fires at midnight UTC in every time zone, and the first run of `@every 90m` may come after a minute. If you do not want to write the fields yourself, [`cron.DailyAt("02:30")`](https://pkg.go.dev/github.com/ubgo/workflow/cron#DailyAt) does it, and [`cron.Describe`](https://pkg.go.dev/github.com/ubgo/workflow/cron#Describe) says an expression in words.

<!-- snippet: examples/schedules-and-limits/main.go#schedules -->
```go
var berlin = zone("Europe/Berlin")

func zone(name string) *time.Location {
	loc, err := cron.LoadZone(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// nightly is half past two at night, in Berlin.
var nightly = cron.Spec{Expr: "30 2 * * *", Loc: berlin}
```

Without `Loc` the time is UTC. It is never the zone of the machine: a schedule in `time.Local`, or in a zone without a name, is refused, since the next worker may read it as another one. So is one that never fires, such as `0 0 30 2 *`: there is no 30 February. In a small container the names of the zones may be missing. Then import `github.com/ubgo/workflow/cron/tzdata`, which brings them along.

The flow reads its tick with [`workflow.Info(ctx).Tick`](https://pkg.go.dev/github.com/ubgo/workflow#RunInfo). That is the planned time, also when the run starts late. A run that you [trigger by hand](#change-a-schedule-while-it-runs) has the moment of the trigger there.

## Ticks that were missed

A tick is late when no worker looked in time. What happens then is the schedule's [`Misfire`](https://pkg.go.dev/github.com/ubgo/workflow#Misfire) rule:

<!-- snippet: examples/schedules-and-limits/main.go#misfire -->
```go
workflow.Schedule(fl, "newest", nightly, "FireOnce"),
workflow.Schedule(fl, "none", nightly, "Skip", workflow.Misfire(workflow.Skip, 0)),
workflow.Schedule(fl, "every", nightly, "FireAll", workflow.Misfire(workflow.FireAll, 0)),
workflow.Schedule(fl, "recent", nightly, "FireAll, two days", workflow.Misfire(workflow.FireAll, 48*time.Hour)),
```

From Friday evening to Monday morning three nights were missed:

<!-- snippet: examples/schedules-and-limits/output.txt#outage -->
```text
-- Monday 09:00, nobody looked since Friday evening
FireAll, two days: report for 2027-01-10
FireAll, two days: report for 2027-01-11
FireAll: report for 2027-01-09
FireAll: report for 2027-01-10
FireAll: report for 2027-01-11
FireOnce: report for 2027-01-11
-- Tuesday 02:30
FireAll, two days: report for 2027-01-12
FireAll: report for 2027-01-12
FireOnce: report for 2027-01-12
Skip: report for 2027-01-12
```

| Rule | Take it when |
|---|---|
| `FireOnce`, if you say nothing | the newest run makes the older ones pointless: a report on the current state, a clean-up, a sync |
| `Skip` | late is worse than never: a mail that says "good morning" |
| `FireAll` | each tick has work of its own: the invoices of *that* day |

The second value is a window. With 48 hours, only ticks of the last two days are made up. For `FireAll` always think about it: a schedule that fires each minute missed about 3,700 ticks from Friday to Monday.

The one run of `FireOnce` has the newest of the ticks as its `Tick`. The runs of `FireAll` are all due at once and go on side by side, in no order: Sunday's report may be done before Saturday's. If two of them must not run at a time, give the flow a [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) of one, and not `SkipIfRunning`, which would leave out missed days: the two together are refused. Work that needs the day before to be finished belongs in one flow, not in ticks.

Such a flow takes `FireOnce`, and its one run does every day up to its `Tick` that is not done yet. After a long gap these are many calls, and [a long history is slow](../reference/limits.md#calls-and-time). So go on with [`ContinueAsNew`](waiting.md#runs-that-live-for-months) after each hundred days: the next generation has the same `Tick`. If the order does not matter, [`Spawn`](children.md#many-children-spawn) a child for each day, with the day in its input.

A long catch-up is still at work when the next tick comes, and the run of that tick would do the same days once more. Give the flow a `LimitBy` of one: the later run waits, and then finds the days done. Or give the schedule [`SkipIfRunning`](https://pkg.go.dev/github.com/ubgo/workflow#SkipIfRunning): that tick starts nothing, and the tick after it does its day.

A tick up to a minute late still counts as on time, whatever the rule says. So a daily job loses nothing in a deploy that takes half a minute, not even with `Skip`. `FireOnce` still makes one run of all ticks it finds. For a schedule that fires every few seconds, where each tick counts, take `FireAll`.

## The night the clock changes

In March an hour is missing, and in October one comes twice. The library follows one idea: **a daily job runs once a day, and an hourly job runs once an hour.**

<!-- snippet: examples/schedules-and-limits/main.go#dst -->
```go
for _, expr := range []string{"30 2 * * *", "30 * * * *"} {
	s, err := cron.Parse(expr)
	if err != nil {
		return err
	}
	for _, night := range []time.Time{
		time.Date(2027, 3, 28, 1, 0, 0, 0, berlin),    // at 2 the clock goes to 3
		time.Date(2027, 10, 31, 1, 0, 0, 0, berlin)} { // at 3 the clock goes back to 2
		fmt.Fprintf(w, "%-10s %s:", expr, night.Format("2 Jan"))
		for _, at := range s.Between(night, night.Add(4*time.Hour), berlin, 10) {
			fmt.Fprint(w, " ", at.Format("15:04 MST"))
		}
		fmt.Fprintln(w)
	}
}
```

<!-- snippet: examples/schedules-and-limits/output.txt#dst -->
```text
30 2 * * * 28 Mar: 03:00 CEST
30 2 * * * 31 Oct: 02:30 CEST
30 * * * * 28 Mar: 01:30 CET 03:30 CEST 04:30 CEST 05:30 CEST
30 * * * * 31 Oct: 01:30 CEST 02:30 CEST 02:30 CET 03:30 CET
```

Half past two does not exist on 28 March, so the daily job runs at the first moment after the gap. On 31 October it exists twice, and the job takes the first one. The hourly job just goes on with real time.

One trap comes from cron itself: when you restrict both the day of the month *and* the day of the week, it fires on either. `0 9 13 * FRI` is each 13th and each Friday, not Friday the 13th.

## When the run of the last tick still goes on

Usually nothing special: the new tick starts a second run beside it. [`SkipIfRunning`](https://pkg.go.dev/github.com/ubgo/workflow#SkipIfRunning) leaves the tick out instead. Here a run asks somebody to count the stock, each hour, and waits for the answer:

<!-- snippet: examples/schedules-and-limits/main.go#overlap -->
```go
workflow.Schedule(stock, "hourly", cron.Spec{Expr: "@hourly"}, "lamps", workflow.SkipIfRunning()),
```

<!-- snippet: examples/schedules-and-limits/output.txt#overlap -->
```text
-- 19:00
count, please, 19:00
-- 20:00
(nothing)
-- 21:00
(nothing)
-- the first count is done
(nothing)
-- 22:00
count, please, 22:00
```

At eight and at nine nobody was asked again. A run that waits still goes on, also one that waits for its next try: give its calls an `Until` shorter than the time between two ticks. A run that failed does not, so one broken night does not stop the schedule for ever.

If a hundred schedules fire at midnight, spread them. [`Jitter`](https://pkg.go.dev/github.com/ubgo/workflow#Jitter)`(10*time.Minute)` starts each run up to ten minutes after its tick, always the same distance for the same tick. The tick that the flow reads stays midnight.

## Change a schedule while it runs

A schedule is a row in the store. Your code writes it when a worker starts, and an operator may change it:

<!-- snippet: examples/schedules-and-limits/main.go#operate -->
```go
run, err := eng.TriggerSchedule(ctx, "report", "nightly") // now, once more
if err != nil {
	return err
}
if err := eng.PauseSchedule(ctx, "report", "nightly"); err != nil {
	return err
}
all, err := eng.Schedules(ctx)
if err != nil {
	return err
}
for _, s := range all {
	fmt.Fprintln(w, s.Def.Flow, s.Def.Name, "next", s.Next.In(berlin).Format("Mon 15:04"), "paused:", s.Paused)
}
```

<!-- snippet: examples/schedules-and-limits/output.txt#operate -->
```text
report nightly next Sat 02:30 paused: true
-- the run that was triggered
acme: report for 2027-01-08
```

- **Trigger** starts a run now, also of a paused schedule. The next tick stays where it was. With `SkipIfRunning` it starts nothing while an earlier run goes on, and returns `ErrSkipped`. The ticks see its run as they see one of their own.
- **Pause** (`PauseSchedule`) stops the ticks until `ResumeSchedule`. A tick that a worker is starting at that moment may still start its run. What was missed meanwhile follows the `Misfire` rule.
- **Delete** removes the row. If a worker still declares the schedule, it writes it again at its next start. So remove the line of code first, and delete the row after the last old worker is gone.

**When you change it in code, raise its [`Revision`](https://pkg.go.dev/github.com/ubgo/workflow#Revision).** During a deploy, old and new workers declare different things, and the highest revision wins. A new version of the flow is no change to its schedule, so leave the revision as it is then. If you change the schedule and forget to raise it, the new worker does not start:

<!-- snippet: examples/schedules-and-limits/output.txt#revision -->
```text
workflow: misuse: schedule nightly of flow report is declared otherwise under revision 0: raise its Revision
```

A tick starts the version of the flow that all workers have. A new version takes over when the last old worker is gone, see [Production](../start/production.md#a-deploy-and-taking-it-back).

## Who holds a place

A limit is a number and a key. At most that many runs with the same key go on at once. The others stay `queued`. A run takes its place when a worker first takes it, and gives it back when it ends. In between it may wait three days for a person, and it holds its place all that time. Often that is what you want: one open payout per seller. If you only want to protect a machine or an API from too much work at once, add [`ReleaseWhileWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#ReleaseWhileWaiting).

Two flows ask a person to say yes. Both have a limit of 1 per seller, and only one of them gives its place back while it waits:

<!-- snippet: examples/schedules-and-limits/output.txt#hold -->
```text
-- two payouts of one seller, at most 1 at once
hold: alice 1 asks
release: alice 1 asks
release: alice 2 asks
```

The second run of `hold` starts when the first one has its answer. A run that gave its place back needs one again to go on, and may have to queue for it.

| The run | Holds its place? |
|---|---|
| is queued | no |
| runs | yes |
| waits, sleeps, or pauses before a retry | yes, unless `ReleaseWhileWaiting` |
| failed or changed | no. It takes one again when it goes on |
| done or cancelled | no |

So a limit is wrong for a shelf or a seat, which stays taken when the run fails. That is a row in your own table: see [this example](https://pkg.go.dev/github.com/ubgo/workflow/engine#example-package-PlacesInATable).

## Two limits at once

One payout per seller, and three in all, because the bank says so:

<!-- snippet: examples/schedules-and-limits/main.go#two -->
```go
payout := workflow.Define("payout", body(t.paper, "payout"), workflow.Accepts(Yes)).
	LimitBy(1, seller).
	LimitBy(3, func(Payout) string { return "payouts" })
```

Four sellers ask for two payouts each:

<!-- snippet: examples/schedules-and-limits/output.txt#two -->
```text
-- four sellers with two payouts each, at most 1 a seller and 3 in all
payout: alice 1 asks
payout: bob 1 asks
payout: carol 1 asks
```

A run takes all its places or none when it first starts. The second payout of alice does not hold one of the three places while it waits for the first.

Later it may hold some and need others: it slept and gave one back, or it continues with another input. If a place it needs is taken, it keeps those it has and waits, so no other run of its conversation gets in between. There is one exception. If a run that has the needed place is itself stuck waiting for another one, the first run gives back everything it holds and starts to wait anew. So two runs never wait for each other for ever.

Many waiting runs of one key do not hold up a run of another key. A run that found its key full keeps its turn: it goes before the runs that came or woke later.

**A key is shared by every flow that makes the same text.** That is useful when two flows call the same bank. It is a surprise when two flows both use the bare number of a customer. Put a word in front, as in `"seller:"`.

**An empty key is refused** with `ErrMisuse`. When some work has no key of its own, such as the order of a guest without an account, return an id of that work.

Waiting runs of one flow and version get a free place by [`Priority`](https://pkg.go.dev/github.com/ubgo/workflow#Priority), and then in the order in which they were due. This is not strict. A worker takes several runs at once, ten by default, and they ask for a place side by side. So a run of low priority can get one before an urgent run that was taken with it. There are two ways out:

- **Urgent runs first:** give the flow a [`Queue`](https://pkg.go.dev/github.com/ubgo/workflow#Queue) of its own and one worker for it, in one process. How many [`Slots`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Slots) it may have depends on your runs:
  - **They never wait, or they give the place back** while they do (a sleep, a child and the pause before a retry are waiting too), with [`ReleaseWhileWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#ReleaseWhileWaiting): no more slots than the limit.
  - **They keep the place while they wait**, as a house does while the fitters are on its roof: one slot, and no `ReleaseWhileWaiting`. Such a run frees its slot in the worker, but keeps the place. So with one slot the runs ask for a place one after the other. Long work in one of them holds up the others: put it in a child with a queue of its own.

  With that worker in two processes the limit still holds, but a run of low priority may be first again.
- **A strict order**, such as payouts one after the other: put them into one flow.

## Skip instead of wait

Sometimes a second run is pointless while the first one works, such as two refreshes of the same page:

<!-- snippet: examples/schedules-and-limits/main.go#skip -->
```go
refresh := workflow.Define("refresh", body(t.paper, "refresh"), workflow.Accepts(Yes)).
	LimitBy(1, func(p Payout) string { return "refresh:" + p.Seller }, workflow.SkipWhenFull())
```

<!-- snippet: examples/schedules-and-limits/main.go#skipped -->
```go
if _, err := refresh.Start(ctx, eng, Payout{"alice", 1}); err != nil {
	return err
}
_, err := refresh.Start(ctx, eng, Payout{"alice", 1})
fmt.Fprintln(w, "skipped:", errors.Is(err, workflow.ErrSkipped))
```

<!-- snippet: examples/schedules-and-limits/output.txt#skip -->
```text
skipped: true
```

With [`SkipWhenFull`](https://pkg.go.dev/github.com/ubgo/workflow#SkipWhenFull) no run is made, and `Start` says so with [`ErrSkipped`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). Runs that are queued count here too. Only a `Start` is skipped: the run of a schedule's tick and a child of `Call` or `Spawn` wait in the queue all the same. For a schedule use [`SkipIfRunning`](https://pkg.go.dev/github.com/ubgo/workflow#SkipIfRunning). Do not use it for work that must be done: the first run may have read its data before the change that the second one was about.

## Another number for each customer

`LimitBy` has one number for all keys. When each shop pays for its own number, let the worker ask for it:

<!-- snippet: examples/schedules-and-limits/main.go#maxof -->
```go
byPlan := engine.MaxOf("shop:", func(ctx context.Context, key string) (backend.Limit, error) {
	n, err := readPlan(ctx, strings.TrimPrefix(key, "shop:")) // your own table
	if err != nil {
		return backend.Limit{}, err // the cap it had stays
	}
	return backend.MaxRuns(n), nil
})
```

Give it to `eng.Worker(byPlan)`. Acme pays for two exports at once, globex for one:

<!-- snippet: examples/schedules-and-limits/output.txt#plans -->
```text
-- three exports of acme, two of globex
acme exports
acme exports
globex exports
```

It is asked when a run is about to take its place, so a new plan counts from the next run on. A `Start` does not ask: with `SkipWhenFull` it goes by the last answer, and when no run of the customer is there it makes one, which asks. Give it to every worker, and keep it fast. If it fails, the last number stays, and it also stays when you take `MaxOf` out of the code. For a single change by hand of a key that no `MaxOf` answers there is [`SetLimit`](../guides/operations.md#change-a-limit).

## Hold the payments of one customer

A customer disputes a bill, and nothing more may be taken until that is settled. All others go on. [`Pause`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Pause) would stop the whole flow. So give the payments a limit with a key for each customer:

<!-- snippet: examples/schedules-and-limits/main.go#held -->
```go
// Bill is money that a customer owes.
type Bill struct {
	Customer string `json:"customer"`
	N        int    `json:"n"`
}

// customer is the limit key of all payments of one customer.
func customer(b Bill) string { return "customer:" + b.Customer }

// Payment takes the money of one bill. ReleaseWhileWaiting lets a hold reach the payments that
// wait for their next try too. Without it they keep their place, and are tried all the same.
func Payment(bank workflow.Action[Bill, string]) workflow.Flow[Bill, string] {
	return workflow.Define("payment", func(ctx workflow.Ctx, b Bill) (string, error) {
		return workflow.Do(ctx, "pay", bank, b, workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: time.Hour, Until: 72 * time.Hour}))
	}).LimitBy(5, customer, workflow.ReleaseWhileWaiting())
}
```

To hold Acme, let nobody in under its key. It works at once in every process, and stays after a restart:

<!-- snippet: examples/schedules-and-limits/main.go#hold -->
```go
if err := eng.SetLimit(ctx, customer(Bill{Customer: "acme"}), backend.MaxRuns(0)); err != nil {
	return err
}
```

**Not for a key that a `MaxOf` answers.** Its next answer replaces the 0 when a run is about to be let in, and the payments go out. There, let `MaxOf` itself answer `backend.MaxRuns(0)` for Acme until the hold is over, such as from a column beside the plan.

To let go, give the number back. `SetLimit` does not remember it:

<!-- snippet: examples/schedules-and-limits/main.go#letgo -->
```go
if err := eng.SetLimit(ctx, customer(Bill{Customer: "acme"}), backend.MaxRuns(5)); err != nil {
	return err
}
```

<!-- snippet: examples/schedules-and-limits/output.txt#held -->
```text
-- the bank is closed: the first try of acme 1 fails
(nothing)
-- acme is held for five days, and the bank is open
globex 1 is paid
-- acme may go on
acme 2 is paid
acme 1 is failed
-- acme 1 is reset from its call
acme 1 is paid
```

**The time limits go on during the hold.** The `Until` of 72 hours counts from the first try. Acme 1 had that try before the hold, so its time was over after five days: it failed with no second try, though the bank was open. Acme 2 had no try yet and was paid. So after a hold look at the failed runs of that customer, and reset each from its call, which gives it the whole time again:

<!-- snippet: examples/schedules-and-limits/main.go#again -->
```go
if err := eng.Reset(ctx, first.Ref(), journal.ResetRequest{From: "pay#0"}); err != nil {
	return err
}
```

Before such a reset, think of what the bank still knows: a try may have been paid with its answer lost, and after some days [the same key pays again](giving-back.md#what-goes-together). The `Timeout` of a `Wait` goes on too. A `Timeout` on `Define` is worse: it cancels the held run, and no reset brings that back.

## At most three calls to the bank

A limit counts runs, and a run that waits for its place does nothing at all. To limit only the calls to one service, put the [`Do`](https://pkg.go.dev/github.com/ubgo/workflow#Do) in a small flow of its own, give that flow the limit, and [`Call`](https://pkg.go.dev/github.com/ubgo/workflow#Call) it. The rest of the big flow is then not held back. When its calls are tried again for long, add [`ReleaseWhileWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#ReleaseWhileWaiting), or a few that fail [stop all others](giving-back.md#what-goes-together).

The action must stop when its context ends. One that goes on after its `Timeout` still talks to the bank, and the limit no longer counts it.

## A limit is not a rate

"At most 5 at once" is not "at most 5 a second". Five calls that take 10 milliseconds each are 500 a second. When a provider counts requests per second, use [`lib/ratelimit`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit) inside the flow or the action. It holds the run until there is room, without a slot of the worker, but with its place under a `LimitBy`. In the flow it counts one request and not the tries of a `Retry`: with one, put it into the action. Its counters live in memory or, for several workers, in the SQL store.

And [`Slots`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Slots) is something else again: how much *one worker* does at once, whatever the keys are.

## Pitfalls

- **A flow that calls itself under its own limit.** The child waits for a place that its parent holds, for ever. Add `ReleaseWhileWaiting`.
- **A flow that holds one limit and calls a child that needs another.** Say the parent holds the account, and its child needs the conversation. A run that holds the conversation wakes up and needs the account. Now all three wait for each other, and nobody gives way: the parent keeps its place to the end, as you asked. Put `ReleaseWhileWaiting` on the parent's limit, or put the limit on the child only. The worker looks for such waits every five minutes and logs the limit, the run, the holder and the child. [`limits.WaitOf`](https://pkg.go.dev/github.com/ubgo/workflow/engine/limits#WaitOf) tells you the same for one run.
- **A limit of 1 on a flow that waits for people.** One person on holiday stops the whole line.
- **One key for everything.** All starts and ends take turns at one row. Fine for hundreds of runs a minute, and slow for hundreds a second.
- **The day of the report from the clock.** Take it from the tick, in your own zone.
- **The work of a tick in the schedule's input.** The input is always the same. What changes from tick to tick is only the tick.

## Next

- [Workers and storage](../start/workers.md): declare a schedule, a queue and a limit.
- [Operations](../guides/operations.md): pause, trigger and change them by hand.
- [Production](../start/production.md): what to watch.
