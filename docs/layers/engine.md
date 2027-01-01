# The engine

Alice orders a lamp. The shop charges her card, Maria packs the lamp, and a mail goes out. On this Monday the bank is busy at the first try, Maria needs an hour, and the mail server is down. Nobody restarted a program, and Alice paid once. The part that brought her order through all this is the engine.

An **engine** joins your flows to a place where runs are kept, the **backend**. It starts runs, wakes them when their time comes, and lets a person look at them and repair them. [Workers and storage](../start/workers.md) shows how to start one. This page shows what it does while it runs, which settings it has, and which method answers which question.

## What it does with one order

Here is the flow. It has two calls and a wait between them.

<!-- snippet: examples/engine/main.go#flow -->
```go
// fulfil takes the money, waits until the lamp is packed, and writes a mail.
var fulfil = workflow.Define("order.fulfil", func(ctx workflow.Ctx, order string) (string, error) {
	twice := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Minute})
	if _, err := workflow.Do(ctx, "charge", bank, order, twice); err != nil {
		return "", err
	}
	if _, err := workflow.Wait(ctx, "packed", packed); err != nil {
		return "", err
	}
	return workflow.Do(ctx, "mail", mail, order)
}, workflow.Accepts(packed))
```

The engine is made from a backend and options. A **worker** of the engine runs the flows you register on it.

<!-- snippet: examples/engine/main.go#engine -->
```go
eng := engine.New(be,
	engine.Clock(clk), // for this example only: a clock moved by hand
	engine.Observe(watch(w)),
	engine.Lease(time.Minute),
	engine.Retention(30*24*time.Hour),
)
worker := eng.Worker(engine.Slots(4), engine.Needs(backend.CapPrune))
if err := worker.Register(fulfil); err != nil {
	return err
}
```

[`Observe`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Observe) gives the engine a function that is told about each change after it was saved. Ours prints it.

<!-- snippet: examples/engine/main.go#watch -->
```go
// watch prints what the engine does. It is told after each thing was saved.
func watch(w io.Writer) workflow.Observer {
	return func(o workflow.Observed) {
		switch {
		case o.Record.Key != "":
			fmt.Fprintf(w, "    %s is %s\n", o.Record.Key, o.Record.Status)
		case o.Status == workflow.StatusRunning:
			fmt.Fprintln(w, "  pass begins")
		case o.Left != "":
			fmt.Fprintf(w, "  pass ends, the run is %s\n", o.Status)
		}
	}
}
```

This is Alice's order, with a clock that we move by hand:

<!-- snippet: examples/engine/output.txt#story -->
```text
alice orders a lamp
  pass begins
    charge#0 is running
    charge#0 is retry
  pass ends, the run is waiting
a minute later
  pass begins
    charge#0 is running
    charge#0 is done
    packed#0 is waiting
  pass ends, the run is waiting
maria packed the lamp
  pass begins
    packed#0 is done
    mail#0 is running
    mail#0 is failed
  pass ends, the run is failed
```

A **pass** is one run of the flow function from its top. The order needed three passes so far, and between them nothing was held: no goroutine, no connection.

1. A worker takes the run and calls the function. The bank is busy, and the call has a retry a minute later. The function stops there. The run is saved as waiting.
2. A minute later the run is due. A worker takes it and calls the function again from its top. The charge works. The flow gets to `Wait`, nobody has answered, and the function stops again.
3. Maria's signal wakes the run. The function runs from its top. The charge is not made again, because its result is saved. The mail fails, there is no retry, and the flow returns the error. The run is failed.

Every pass reads the whole history of the run. That is cheap for ten calls and slow for ten thousand, see [Known limits](../reference/limits.md).

## How a worker holds a run

A worker that takes a run gets a **lease** on it: a time until which no other worker may touch the run. The worker renews the lease about three times in each length. When it dies, nobody renews, the lease ends, and another worker takes the run over.

A worker that is slow but not dead is the harder case. Its machine sleeps for two minutes and wakes up. By then another worker has the run. The old one learns this when it next renews the lease or saves something, and then stops the pass. The backend refuses every write that comes with an old lease, so the old worker cannot change the run any more. The work outside, such as a request on its way to the bank, cannot be called back. That is why an action sends its [call key](../concepts/flows-and-calls.md#callkey-why-a-call-can-run-twice).

[`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease) sets the length. It is 30 seconds unless you say otherwise. A shorter lease means a faster takeover after a crash, and more writes. Your calls may be much longer than the lease, since it is renewed while they run.

## Settings

The engine works without any option. These are the ones to know, with what you get when you say nothing.

| Option | Without it | Set it when |
|---|---|---|
| [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease) | 30 s | a takeover after a crash must be faster |
| [`Poll`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Poll) | 1 s | a second of delay for work started elsewhere is too long, or too often to ask |
| [`Grace`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Grace) | 5 s | the body of a plain job needs longer to clean up at a stop, or a branch computes for longer outside a call. Calls are waited for anyway: their time at a deploy is the deadline of [`Drain`](../start/workers.md#what-happens-at-a-stop-and-at-a-kill) |
| [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention) | runs stay for ever | always, in production |
| [`KeptKeys`](https://pkg.go.dev/github.com/ubgo/workflow/engine#KeptKeys) | 90 days | a kept key must block a second start for longer |
| [`MaxReclaims`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxReclaims) | 5 | a call that kills its process should fail sooner |
| [`History`](https://pkg.go.dev/github.com/ubgo/workflow/engine#History) | 20,000 calls and waits, 32 MB | a run needs more, or should stop sooner |
| [`Codec`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Codec) | plain JSON | payloads must be encrypted, see [Secrets](../concepts/secrets.md) |
| [`Errors`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Errors) | none | your own error types should survive saving |
| [`Observe`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Observe), [`Hook`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Hook) | none | you want metrics, traces or a log of your own |
| [`Logger`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Logger) | `slog.Default` | the lines belong in a log of their own, or nowhere (nil) |
| [`InterceptStart`](https://pkg.go.dev/github.com/ubgo/workflow/engine#InterceptStart) | none | every start must pass a check, see [guard](../libraries/guard.md) |
| [`CheckGoroutines`](https://pkg.go.dev/github.com/ubgo/workflow/engine#CheckGoroutines) | on in tests only | you want the check for calls in a wrong goroutine elsewhere too |

One database may serve several programs. Then give them the same `Codec`, `Errors` and `KeptKeys`, since each may read what another wrote, and the same `Retention`: it deletes the ended runs of all programs, so the shortest one counts.

A worker has options of its own. [`Slots`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Slots) is how many runs it works on at once, 10 by default. [`Queues`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Queues) limits it to some queues. [`Needs`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Needs) makes the start fail when the backend cannot do something you count on:

- `engine.Needs(backend.CapPrune)` on a backend without pruning gives an error on the first day. Without it, you find out when the disk is full.

An engine with [`StartOnly`](https://pkg.go.dev/github.com/ubgo/workflow/engine#StartOnly) starts and reads runs and never works on them. A web server uses it, with the workers in another program.

## Which method for which question

| You want to | Method |
|---|---|
| start a run | `Start` of the flow, with the engine as host |
| start a run in your own transaction | [`Tx`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx), and [`Wake`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Wake) after the commit |
| read one run | [`Info`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Info) |
| list runs | [`Query`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Query) |
| send a signal | [`workflow.Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send) |
| end a run | [`Cancel`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Cancel), [`CancelMatching`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.CancelMatching) |
| let a failed run go on over what it has | [`Resume`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Resume) |
| run it again from a call | [`PlanReset`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.PlanReset), then [`ResetAt`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.ResetAt) |
| hold a queue or a flow back | [`Pause`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Pause), [`Unpause`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Unpause) |
| change how many runs one key may have | [`SetLimit`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.SetLimit) |
| hold a schedule back | [`PauseSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.PauseSchedule), [`ResumeSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.ResumeSchedule) |
| fire a schedule now | [`TriggerSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.TriggerSchedule) |
| know if old code can go | [`Versions`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Versions), [`Stranded`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Stranded) |
| see which workers live | [`Nodes`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Nodes) |
| see who holds a full limit | [`limits.WaitOf`](https://pkg.go.dev/github.com/ubgo/workflow/engine/limits#WaitOf) |
| choose the version new runs get | [`versions.SetCurrent`](https://pkg.go.dev/github.com/ubgo/workflow/engine/versions#SetCurrent), [`versions.Ramp`](https://pkg.go.dev/github.com/ubgo/workflow/engine/versions#Ramp) |
| keep histories for the check before a deploy | [`history.WriteLive`](https://pkg.go.dev/github.com/ubgo/workflow/engine/history#WriteLive), [`history.Read`](https://pkg.go.dev/github.com/ubgo/workflow/engine/history#Read) for one run |

The last three are functions of small packages beside the engine, `engine/limits`, `engine/versions` and `engine/history`. Give them `eng.Backend()`, or `eng` itself where the version is set. `WriteLive` also takes the flows you deploy.

Some of these need an ability that a backend may lack. The method then returns `workflow.ErrUnsupported`. It never does half of the work. [Backends](backends.md#what-each-backend-can-do) has the list.

## Repair a failed run

Bob has started the mail server again. He looks for failed runs, asks what a reset would do, and does it:

<!-- snippet: examples/engine/main.go#repair -->
```go
page, err := eng.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusFailed}, Limit: 50})
if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
	fmt.Fprintln(w, "cannot read:", damaged.Names) // the page has the others
} else if err != nil {
	return err
}
left := 0
for _, row := range page.Runs {
	run := workflow.RunRef{ID: row.ID}
	points, err := history.ResetPoints(ctx, eng.Backend(), run)
	if err == nil && (len(points) == 0 || points[0].IsGuess) {
		// The flow's own code failed, or somebody went on with the run since we read it.
		fmt.Fprintf(w, "%s is left alone: no call of it is known to have failed\n", row.Key)
		left++
		continue
	}
	var from journal.ResetRequest
	var plan journal.ResetPlan
	if err == nil {
		from = journal.ResetRequest{From: points[0].From, KeepDone: points[0].KeepDone} // the best one
		plan, err = eng.PlanReset(ctx, run, from)
	}
	if err == nil && needsAPerson(plan) {
		fmt.Fprintf(w, "%s is left alone: look at its plan\n", row.Key)
		left++
		continue
	}
	if err == nil {
		fmt.Fprintf(w, "%s failed at %s: %s\n", row.Key, from.From, row.Err.Msg)
		fmt.Fprintf(w, "a reset keeps %v and makes %d call again\n", plan.Kept, len(plan.Again))
		// Only if nobody touched the run since we read it.
		seen := engine.RunAt{Attempt: row.Attempt, Generation: row.Generation}
		err = eng.ResetAt(ctx, run, from, seen)
	}
	if leaveAlone(err) {
		fmt.Fprintf(w, "%s is left alone: %v\n", row.Key, err)
		left++
		continue // the runs after it still need their repair
	}
	if err != nil {
		return err
	}
}
if left > 0 {
	fmt.Fprintf(w, "%d of %d failed runs are left alone\n", left, len(page.Runs))
}
```

<!-- snippet: examples/engine/output.txt#repair -->
```text
bob repairs the mail server and looks for failed runs
order-7 failed at mail#0: mail#0: the mail server is down
a reset keeps [charge#0 packed#0] and makes 1 call again
  pass begins
    mail#0 is running
    mail#0 is done
  pass ends, the run is done
```

The charge stays. Only the mail is made again.

`history.ResetPoints` says where a failed run may begin again, the best place first: the failed call that the error comes from, or a `Spawn` with a failed child. Each has its reason, in `Why`. The loop also reads the plan before it acts. A call that sends no key, or an older try of which nobody knows what became, could be done twice. Such a run is for a person:

<!-- snippet: examples/engine/main.go#person -->
```go
// needsAPerson says that a reset may do something twice, or that the plan has more to
// say than which calls run again.
func needsAPerson(p journal.ResetPlan) bool {
	noKey := func(c journal.PlannedCall) bool { return c.NoKey }
	return slices.ContainsFunc(p.Again, noKey) || len(p.Unknown) > 0 || len(p.Notes) > 0
}
```

`ResetAt` takes the state in which Bob saw the run. If a colleague reset the same run a moment before, the call returns `engine.ErrMovedOn`, and the run is not reset twice. It does not look at the children, and one that still runs may charge meanwhile. When a person decides, give the plan's `Mark` back in `ResetRequest.Seen` as well: when anything that the plan showed has changed, the reset returns `journal.ErrPlanChanged` and does nothing. Such an error is about one run, so the loop goes on to the next one:

<!-- snippet: examples/engine/main.go#alone -->
```go
// leaveAlone says that err is about this one run: somebody reset it, continued it,
// cancelled it or deleted it since we read it.
func leaveAlone(err error) bool {
	return slices.ContainsFunc([]error{
		engine.ErrMovedOn, journal.ErrLeaseLost, workflow.ErrRunEnded,
		workflow.ErrNotFound, workflow.ErrExists,
		// The plan's answer for a run that somebody reset to its start: it has no calls
		// yet. Also for a child whose parent went on without it.
		workflow.ErrMisuse,
	}, func(target error) bool { return errors.Is(err, target) })
}
```

Every other error stops the loop, for example when the database does not answer. The page [Recovering a failed run](../concepts/recovery.md) explains how to choose the call to start from.

A run can also fail with no failed call: the flow's own code returned an error. A reset then gives the same answer again, unless you deploy other code first. So the loop leaves such a run alone. It also leaves a run whose `Spawn` had a child that failed: begin that one [from the `Spawn`](../concepts/recovery.md#what-a-reset-does).

## What happens by itself

While a worker runs, the engine also:

- fires the schedules that are due,
- takes over runs whose lease ended,
- deletes ended runs older than the retention every five minutes, beside its other work: up to 10,000 at a time, and the next 10,000 ten seconds later while more is left,
- writes a warning to the log when it stays behind with that for five minutes,
- writes a warning to the log when runs wait for a flow or a version that no live worker has.

Several workers may do this at the same time on one database. A tick of a schedule still starts one run.

## In a test

Give the backend and the engine the same fake clock, as in the example, and move it. [`Idle`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Idle) waits until nothing is left to do at the clock's time. A test of thirty days takes milliseconds. A retry that waits, or a run that the store refused to save, goes on only when you move the clock: move it in small steps where that may happen. For most tests `RunInline` is enough, see [Testing flows](../start/testing.md).

## Pitfalls

- **An observer that blocks holds up the work.** It is called in the middle of a pass. Put slow things into a channel, and drop them when it is full.
- **An observer without a lock.** Several goroutines call it at once: runs work side by side, and so do the branches of one run. Protect what it writes to.
- **An observer is not a queue.** It hears of a change at most once. When the process dies after the save, nobody hears of it. Work that must happen belongs in the flow.
- **`Clock` is for tests.** On SQLite and Postgres the database's clock decides what is due and when a lease ends. Do not set another clock in production.
- **`Resume` is not `Reset`.** `Resume` keeps the saved failure of a call, so the flow gets the same error again. To make a failed call again, reset from it.
- **No retention.** Without [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention) the tables grow for ever.

## Next

- [Backends](backends.md): where runs are kept, and how to write a place of your own.
- [What a run can be](../reference/run-states.md): each state, and what is allowed in it.
- [Without an engine](without-an-engine.md): the same flows in a small tool.
- [Production](../start/production.md): several workers, deploys, and what to alert on.
- [Operations](../guides/operations.md): what to do with a run that stopped.
