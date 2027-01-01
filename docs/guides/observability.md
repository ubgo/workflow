# Watch your flows: numbers, traces, messages and a history

On Thursday order 2 did not leave the shop. Three people ask about it. Bob wants to be told at once when an order stops, and not to find out at noon. Alice, who looks after the servers, wants to see how often the courier fails, and if it is slow. And in March the accountant asks what happened to order 2, when its run was deleted long ago.

There is a module for each of them. All three watch the same thing: the engine tells an **observer** about every saved call and every change of a run's state.

| Question | Module | Where the answer lands |
|---|---|---|
| How many, how often, how slow? What did this run do in this minute? | [`otel`](https://pkg.go.dev/github.com/ubgo/workflow/otel) | your OpenTelemetry collector |
| What stopped just now? | [`sentry`](https://pkg.go.dev/github.com/ubgo/workflow/sentry) | your Sentry project |
| What happened to order 2 last winter? | [`recorder`](https://pkg.go.dev/github.com/ubgo/workflow/recorder), with [`sqlrecorder`](https://pkg.go.dev/github.com/ubgo/workflow/recorder/sqlrecorder) | tables of your own |

You need none of them to run flows, and each works alone. An app downloads only those it imports. To look at a run that is still there, take the [admin page](admin.md). The program is [examples/observability](../../examples/observability/main.go).

## Put them on the engine

<!-- snippet: examples/observability/main.go#watch -->
```go
// watchers is what watches the shop's engine. Its parts are made once, when
// the program starts.
type watchers struct {
	otel    *otel.Instrumentation
	sentry  *sentry.Reporter
	history *recorder.Recorder
}

func newWatchers(tp trace.TracerProvider, mp metric.MeterProvider, hub *sentrygo.Hub, history recorder.Store, clk clock.Clock) (w watchers, err error) {
	w.otel, err = otel.New(otel.WithTracerProvider(tp), otel.WithMeterProvider(mp), otel.WithClock(clk))
	if err != nil {
		return w, err
	}
	if w.sentry, err = sentry.New(hub, sentry.WithChanged()); err != nil {
		return w, err
	}
	w.history, err = recorder.New(history, recorder.WithClock(clk))
	return w, err
}

// options puts them on an engine.
func (w watchers) options() []engine.Option {
	return []engine.Option{
		engine.Observe(w.otel.Observer()), engine.Hook(w.otel.Hooks()),
		engine.Observe(w.sentry.Observer()),
		engine.Observe(w.history.Observer()),
	}
}
```

Nothing here is global. You give `otel` your providers and `sentry` your hub, the ones your app has already. Without a provider it makes nothing.

An observer is called while a run is worked on, so it must be quick. Nothing can end it, so one that blocks stops the worker. `sentry` and `recorder` therefore only note what they hear. The slow part runs beside it, in three loops that you start once:

<!-- snippet: examples/observability/main.go#run -->
```go
// run does the slow part, the sending and the writing, until ctx ends.
func (w watchers) run(ctx context.Context, eng *engine.Engine, fail func(error)) (wait func(), err error) {
	src, err := recorder.FromEngine(eng)
	if err != nil {
		return nil, err
	}
	month := 30 * 24 * time.Hour
	fill, err := w.history.Reconciler(src, recorder.WithRetention(recorder.Retention{
		Rule: recorder.Rule{Calls: 6 * month, Runs: 24 * month},
	}))
	if err != nil {
		return nil, err
	}
	parts := []func(context.Context) error{w.sentry.Start, w.history.Run, fill.Run}
	done := make(chan error, len(parts))
	for _, part := range parts {
		go func() { done <- part(ctx) }()
	}
	return func() {
		for range parts {
			if err := <-done; err != nil {
				fail(err)
			}
		}
	}, nil
}
```

When the program ends, stop in this order: drain the worker, end the ctx of these loops and wait for them, then send what is left:

<!-- snippet: examples/observability/main.go#stop -->
```go
// stop sends what is left. Call it after the worker has drained and run's
// parts have ended, and before the providers of otel are shut down.
func (w watchers) stop(ctx context.Context) error {
	var err error
	if !w.sentry.Flush(ctx) {
		err = errors.New("some failures were not sent to sentry")
	}
	return errors.Join(err, w.otel.Shutdown(ctx))
}
```

Put all this on every process that has an engine, also on one with `StartOnly`: a run that somebody cancels from the web process is told of there.

The example runs three orders. The courier has no driver for the second one, and has none a minute later.

## Numbers

<!-- snippet: examples/observability/output.txt#numbers -->
```text
workflow.call.records{call.action=bank.charge, call.kind=do, call.status=done, flow=order} 3
workflow.call.records{call.action=courier.book, call.kind=do, call.status=done, flow=order} 2
workflow.call.records{call.action=courier.book, call.kind=do, call.status=failed, flow=order} 1
workflow.call.records{call.action=courier.book, call.kind=do, call.status=retry, flow=order} 1
workflow.runs.ended{flow=order, run.status=done} 2
workflow.runs.ended{flow=order, run.status=failed} 1
```

Alice makes two graphs of these. `workflow.runs.ended` with `run.status=failed` is what people must repair. `workflow.call.records` with `call.status=retry` is the courier having a bad day, while the orders still get through. Two more numbers are durations: `workflow.call.try.duration` for each try, and `workflow.call.duration` for a call with all its tries and the waiting between them.

The counters count **changes, not runs**. A run that fails, is reset and is done counts once as failed and once as done. So read them for each status, and do not add them up. If you need an exact number, ask the engine.

One number is missing so far: orders that nobody works on. A deploy forgot the old version, and no worker has its code. Such a run does nothing, so no observer hears of it. Somebody has to ask the store, and `otel` does when you tell it how:

<!-- snippet: examples/observability/main.go#unserved -->
```go
// unserved measures the orders that no worker can take, whichever process they
// were started from. Call it in one process.
func (w watchers) unserved(eng *engine.Engine) error {
	_, err := w.otel.WatchUnserved(func(ctx context.Context) (runs []otel.UnservedRuns) {
		versions, err := eng.Unserved(ctx, 5*time.Minute)
		if err != nil {
			slog.WarnContext(ctx, "which orders have no worker?", "error", err)
		}
		for _, v := range versions {
			runs = append(runs, otel.UnservedRuns{Flow: v.Flow, Version: v.Pin, Runs: v.ForWorkers()})
		}
		return runs
	})
	return err
}
```

`workflow.runs.unserved` then has one line for each flow and version that has waited more than five minutes for a worker. Set an alarm on "more than 0". The line ends when a worker with this version is there, and also while the store does not answer: then only the log tells you. The other metrics go on. The answer is about all processes, so one of them is enough: take an engine that has no flow registered, since its own count as served. If several ask, take the largest number and do not add them up.

No run id, no key and no label becomes part of a number. With them, each order would make a new line in your metrics store, and the bill would show it.

## Traces

This is order 2:

<!-- snippet: examples/observability/output.txt#spans -->
```text
09:00 workflow.flow order, waiting
  workflow.do bank.charge, try 0: ok
  workflow.do courier.book, try 0: error
09:01 workflow.flow order, failed
  workflow.do courier.book, try 1: error
```

A run is worked on in pieces. Order 2 was charged, failed at the courier, and waited a minute without a worker. Then a worker took it up again. **Each piece is a trace of its own**, with a span for each try inside it. All of them have the attribute `workflow.run`, so search for the run's id to see them all. They cannot be one trace, since another process on another day may do the next piece.

A call that was saved before does not run again, so it has no span in the second piece.

A trace of the web request that started the run does not go on in the run. Put its id into a label if you need to get from one to the other, and turn that label on with [`WithLabels`](https://pkg.go.dev/github.com/ubgo/workflow/otel#WithLabels).

## A message for each run that stopped

<!-- snippet: examples/observability/output.txt#sentry -->
```text
error: courier#0: the call failed; its text is not sent (see WithErrorText)
  workflow.call = courier
  workflow.flow = order
  workflow.status = failed
  workflow.version = 1
  workflow.what = run
```

There were two failed tries, and one message. The first try needed nobody, since the call was tried again by itself. With [`WithTries`](https://pkg.go.dev/github.com/ubgo/workflow/sentry#WithTries) you get one for each failed try. [`WithChanged`](https://pkg.go.dev/github.com/ubgo/workflow/sentry#WithChanged), as above, adds runs that a deploy stopped.

If the courier stops forty orders, Sentry shows one issue with forty events, since they have the same flow and the same kind of error. The id of the run is in each event, under `workflow`. With it, open the run in the admin.

It sends as well as it can. When 256 messages wait, it drops the next one, and [`Dropped`](https://pkg.go.dev/github.com/ubgo/workflow/sentry#Reporter.Dropped) counts it. So this is not your only alarm. The [check in Production](../start/production.md#what-to-alert-on) asks the store, and misses nothing.

## The text of an error stays at home

The courier said "no driver for order-2". Sentry was not told that, and the traces have not got it either. An error often repeats what it was given: a name, an address, a card number. What is sent is which call failed, and the code of the error if it has one.

Do your errors hold nothing private? Then turn the text on with [`sentry.WithErrorText`](https://pkg.go.dev/github.com/ubgo/workflow/sentry#WithErrorText) and [`otel.WithErrorText`](https://pkg.go.dev/github.com/ubgo/workflow/otel#WithErrorText). Inputs and results are never sent. Labels are sent when you name them.

## A history that stays

The engine keeps a finished run as long as [`Retention`](../start/production.md#retention) says, a month perhaps. The recorder copies each run to tables of your own, and there you keep it for years. They can be in another database:

<!-- snippet: examples/observability/main.go#sql -->
```go
db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)")
if err != nil {
	return nil, nil, err
}
history, err := sqlrecorder.New(db, sqlrecorder.SQLite) // or Postgres, or MySQL
if err != nil {
	return nil, nil, err
}
err = history.Migrate(ctx)
```

In March the engine has deleted what was done. The history still has it:

<!-- snippet: examples/observability/main.go#query -->
```go
page, err := history.Runs(ctx, recorder.Query{Flow: "order", Labels: map[string]string{"shop": "lisbon"}})
if err != nil {
	return err
}
for _, r := range page.Runs {
	full, err := history.Run(ctx, r.ID) // with its calls
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "%s: %s, %d calls\n", r.Key, r.Status, len(full.Calls))
}
```

<!-- snippet: examples/observability/output.txt#history -->
```text
the engine pruned 2 runs
order-3: done, 2 calls
order-2: failed, 2 calls
order-1: done, 2 calls
```

The recorder hears of a run in two ways. The observer writes each change at once. If the process dies before it wrote one, that change is lost, so every 30 seconds the reconciler compares with the engine and copies what is missing. **The engine must keep a run longer than the reconciler needs to see it.** With a retention of a day or more there is nothing to think about.

Keep in mind what it holds:

- **No inputs and no results**, only their size. [`WithInputs`](https://pkg.go.dev/github.com/ubgo/workflow/recorder#WithInputs) and [`WithOutputs`](https://pkg.go.dev/github.com/ubgo/workflow/recorder#WithOutputs) keep them, up to a size you give. [`JSONPaths`](https://pkg.go.dev/github.com/ubgo/workflow/recorder#JSONPaths) blots out single fields first.
- **The texts of errors, keys and labels**, for as long as you keep the history. Think of the customer who asks to be forgotten.
- **It is a copy to read.** You cannot resume or reset a run from it.

[`WithRetention`](https://pkg.go.dev/github.com/ubgo/workflow/recorder#WithRetention), as above, drops the calls after six months and the runs after two years. Without it, the history grows for ever.

## An observer of your own

[`engine.Observe`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Observe) takes any function, for example one that writes a line in your log for each run that ends. Give it as often as you like. Let it note things and return: whatever it waits for, the run waits for too. The page [The engine](../layers/engine.md#what-it-does-with-one-order) shows one. In a tool without an engine, give the same observers to `RunInline` with [`workflow.Observe`](https://pkg.go.dev/github.com/ubgo/workflow#Observe).

## Pitfalls

- **`Observer` without `Hooks`.** Then `otel` has the pieces of a run, but no span for a try and no duration of one. Give it both.
- **The providers shut down first.** Then the last spans are lost. Stop the worker first, the providers last.
- **The loops were never started.** Nothing arrives at Sentry until it is flushed, and the history stays nearly empty. No error says so.
- **An alarm on `failed` only.** A run that a deploy stopped is `changed`.
- **A run id in the name of a span or of a metric.** Leave it in the attributes, where it is.

## Next

- [Production](../start/production.md#what-to-alert-on): what to ask the store once a minute.
- [Operations](operations.md): what to do with the run that stopped.
- [Secrets](../concepts/secrets.md): what may be in an error.
