# Production

Maria's shop runs on one server. On Tuesday she deploys a new version of the order flow, which mails the buyer at the end. An hour later she sees that the mail is wrong, and takes the deploy back. One order was started by the new code meanwhile. It must not be lost, and it must not be finished by code that does not know it. The older orders must go on as if nothing had happened.

This page is about the time after your first worker runs: a second process, a real database, deploys that you can take back, and the few numbers to watch. It builds on [Workers and storage](workers.md). The program is [examples/production](../../examples/production/main.go).

## One program, three jobs

A shop in production has three kinds of process. They can be one binary with three commands.

| Process | How many | What it does |
|---|---|---|
| migrate | once in each deploy | calls [`Migrate`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store.Migrate) and ends |
| worker | one or more | registers the flows, runs them, fires the schedules |
| web | as you need | starts runs and sends signals, with an engine that has [`StartOnly`](https://pkg.go.dev/github.com/ubgo/workflow/engine#StartOnly) |

You can run the worker inside the web process while the app is small. Split them when a heavy job makes the pages slow, or when you want to deploy one without the other. No flow changes for that.

All processes set the engine up in one function, so that they agree:

<!-- snippet: examples/production/main.go#engine -->
```go
// newEngine is the one place where the shop sets its engine up, so that all
// its programs agree. server names the machine in the lists of the admin.
func newEngine(store *sqlstore.Store, server string, log *slog.Logger, more ...engine.Option) *engine.Engine {
	return engine.New(store.Backend(), append([]engine.Option{
		engine.Node(fmt.Sprintf("%s-%d", server, os.Getpid())), // never the same for two processes
		engine.Retention(30 * 24 * time.Hour),                  // delete what was done a month ago
		engine.Logger(log),                                     // the shop's own log
	}, more...)...)
}
```

[`Node`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Node) is the name you will see beside a running run. Two processes must not have the same one. Without the option each start gets a random name, which works as well and tells you less.

### When the web server is a program of its own

It then has no body of the flow, only a [`Ref`](https://pkg.go.dev/github.com/ubgo/workflow#Ref): the name, the types and the signals it sends. Say the web server learns to send `cancel`, and the workers still run last week's flow. The signal is saved, nobody ever takes it, and no error says so. [`CheckSends`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.CheckSends) asks when the program starts:

<!-- snippet: examples/production/main.go#web -->
```go
// order is all the web server knows of the flow: what it starts, and the
// signals it sends. The body is in the worker's program.
var order = workflow.Ref[string, string]("order", workflow.Accepts(Packed))

// openWeb sets up the web server's engine. It fails when workers run and none
// of them accepts a signal of the order.
func openWeb(ctx context.Context, store *sqlstore.Store, server string, log *slog.Logger, more ...engine.Option) (*engine.Engine, error) {
	eng := newEngine(store, server, log, append(more, engine.StartOnly())...)
	return eng, eng.CheckSends(ctx, order)
}
```

It returns [`ErrUnknownSignal`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables) for a signal that no version the living workers serve accepts. So **deploy the workers first**, then the web server. If you cannot, log the error and go on. One version that accepts the signal is enough. If an older version runs beside it and does not accept the signal, the log names it: a run that is still on that version saves the signal and never takes it. When no worker lives, or a worker of an older release does not say what it accepts, there is a line in the log and no error. It knows only the signals the `Ref` lists in `Accepts`, and it compares names, not types.

## Postgres

SQLite is a good database for one machine. Move to Postgres when a second machine should run the work, or when many processes write at once: SQLite has one writer at a time.

<!-- snippet: examples/production/main.go#postgres -->
```go
func openPostgres(dsn string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("pgx", dsn) // import _ "github.com/jackc/pgx/v5/stdlib"
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)
	db.SetConnMaxLifetime(30 * time.Minute)
	return sqlstore.Open(db, pg.Dialect{}, opts...)
}
```

**How many connections?** Multiply before you deploy: 20 connections in each of 6 processes are 120, and a small Postgres allows 100. A worker needs at most about one for each run it executes at the same moment, which is [`Slots`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Slots), 10 unless you say otherwise. Add some for the rest of your app. The store keeps a quarter of the pool free for taking runs and renewing leases, so that a busy app cannot make its own worker look dead. If the pool is too small, the work gets slow. It does not get wrong.

**A pooler in between.** Let the workers connect to Postgres directly if you can. [`pgnotify`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/pgnotify) does not work behind a pooler in transaction mode. Without it, a worker sees what another process started at its next look, up to a second later. For the rest, your driver must keep no prepared statements from one transaction to the next, unless the pooler supports them. Try it with your own pooler before you rely on it: our tests run without one.

**Where the tables are.** They start with `flow_` and live in your app's database, so [`eng.Tx`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx) can save an order and start its run together. [`WithSchema`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#WithSchema) puts them into a schema of their own.

**Backups.** The runs are in your backup like every other table. When you restore one, everything since then is forgotten, but it happened. So start no worker yet, and let nothing in from outside: no customers, no webhooks. Only the process with the admin may run, with [`StartOnly`](https://pkg.go.dev/github.com/ubgo/workflow/engine#StartOnly), so that you can use the commands. Then look at five groups:

| Since the backup | What happens when the workers start | What to do before |
|---|---|---|
| a run that is in the backup went on | it makes its own calls again, with the **same** keys. A provider that still knows the keys does nothing twice | for a provider that takes no key, look what it did |
| a run began, also a child of a run in the backup | it is gone. Whoever starts it again gets **new** keys, and the provider charges again. A parent starts its child again by itself | compare with the provider's list. Start only what is missing there, and cancel a parent whose child was already paid |
| a schedule fired | its [`Misfire`](../concepts/schedules-and-limits.md#ticks-that-were-missed) rule may fire it again by itself, with **new** keys | delete it, see below |
| you cancelled or undid a run, paused something or set a limit | the run goes on, also with a charge you gave back. The pause and the limit are gone | do it again, the cancel first |
| a signal came in | it is lost, and the run waits for it | send it again |

A switch to a replica that was behind is such a restore too, and so is a power cut on Postgres with `synchronous_commit` off: the last seconds are forgotten. Where runs move money, use a synchronous replica, or use the same list.

**The schedules** need a decision each, because a pause only puts the missed ticks off. Is all it did since the backup done, and does a worker declare it in code? Then delete it with `workflow schedule report nightly delete`: the worker writes it again when it starts, and its first tick is the next one. If it was paused, or somebody had changed it by hand, do that again afterwards. A tick that never ran is a day somebody misses: start the flow by hand with that day as its input. `workflow trigger` gives it the present time.

## Leases and timeouts

A worker holds each run it executes by a lease, and renews it while it lives. The defaults suit most apps. A few numbers must fit together:

| Number | Default | Set it so that |
|---|---|---|
| `Timeout` of a call | none | every call to the outside has one. Without it, a provider that never answers keeps a slot for ever |
| [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease) | 30 s | it is the longest pause you accept after a crash. It may be shorter than a call: it is renewed meanwhile |
| the time limit of `Drain` | yours, 20 s in the example | most calls end within it |
| [`Grace`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Grace) | 5 s | a plain job can clean up. Calls get nothing from it |
| the stop time of your platform | often 10 or 30 s | it is longer than the two before together. Otherwise a stop is a kill |
| [`Poll`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Poll) | 1 s | it is the delay you accept for work of another process |

A run that waits or sleeps holds no lease, no slot and no connection. A million of them cost disk space.

## Retention

A finished run stays for ever, unless you set [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention). With 30 days, as above, the workers delete what ended more than a month ago, a part every few minutes. While more is left they go on after ten seconds, so a worker deletes 1,000 runs a second at most, less on a slow database. A worker behind for five minutes writes `the prune is behind` to the log: start more workers. Of a run that lives on with `ContinueAsNew` they delete the [old generations](../concepts/waiting.md#runs-that-live-for-months), of 500 such runs every five minutes for each worker. For many thousands, call [`Engine.Prune`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Prune) once a night with a larger number.

- Only `done` and `cancelled` runs are deleted. A `failed` or `changed` one waits for a person, however old it is. If nobody will come for the old ones, cancel them once a night, for example with the function below. A cancel gives no money back. So for each such run go in this order: clear up the calls of which nobody knows what became, cancel, [undo](../libraries/undo.md#before-you-undo) before the retention deletes the run, and only then start its work anew. The cancel also frees the key of a run started without `KeepKey`, so a webhook that repeats charges again: stop it before.
- A child stays as long as its parent. Of a parent that lives on with `ContinueAsNew`, the children of an old generation go with it. And an [undo](../libraries/undo.md) stays as long as the run it gave something back for.
- A key kept with [`KeepKey`](https://pkg.go.dev/github.com/ubgo/workflow#KeepKey) is remembered for 90 days after the run ended, also when the run is gone. [`KeptKeys`](https://pkg.go.dev/github.com/ubgo/workflow/engine#KeptKeys) changes that. If a payment must never be started twice, not even after a year, keep that fact in your own table. With an encrypting codec, keep an old hash key for as long as well.
- What people should still see after a month belongs in your own tables too.

<!-- snippet: examples/production/main.go#giveup -->
```go
// giveUp cancels the failed runs that were started before t and that nobody
// has repaired. t says nothing of when a run failed: leave out a flow that lives for
// months, whose run may have failed only tonight. Retention deletes them later, like every cancelled run. A run that
// cannot be read stops no other: the error names it at the end. It leaves a failed undo
// alone: call undo again for it, for a cancelled one is never made again.
//
// Run it when nobody repairs runs: one that is reset between the last look and the
// cancel is cancelled all the same. A cancel gives no money back: call undo for such a run
// afterwards, before Retention deletes it. It also frees a key without KeepKey, so stop a
// webhook that repeats before the cancel, and start the work anew only after the undo.
func giveUp(ctx context.Context, eng *engine.Engine, t time.Time) (n int, err error) {
	var unread error
	q := backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusFailed}, Limit: 200}
	for {
		page, err := eng.Query(ctx, q)
		if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
			unread = errors.Join(unread, err) // the page has the others
		} else if err != nil {
			return n, err
		}
		for _, r := range page.Runs {
			if !r.Created.Before(t) || r.Flow == undo.FlowName {
				continue
			}
			ref := workflow.RunRef{ID: r.ID}
			now, err := eng.Get(ctx, ref)
			if err == nil && (now.Status != workflow.StatusFailed || now.Attempt != r.Attempt) {
				continue // somebody repairs it, or tried to
			}
			if err == nil {
				err = eng.Cancel(ctx, ref)
			}
			if errors.Is(err, workflow.ErrRunEnded) || errors.Is(err, workflow.ErrNotFound) {
				continue // it ended or was deleted since we read it
			}
			if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
				unread = errors.Join(unread, err) // a run above or below it cannot be read
				continue
			}
			if err != nil {
				return n, err
			}
			n++
		}
		if page.Next == "" {
			return n, unread
		}
		q.After = page.Next
	}
}
```

A failed run has no end time, because a person can still continue it. So this goes by the day it was started.

## A deploy, and taking it back

Deploy in this order:

1. **Migrate.** Old processes go on working beside it, unless the note of the release under [Upgrading](../reference/upgrading.md) says that they must stop first.
2. **The workers.** Each stops as in [Workers and storage](workers.md#what-happens-at-a-stop-and-at-a-kill), and its runs go on elsewhere. One after the other is fine: old and new workers share the runs, and each takes only versions it has the code of.
3. **The web processes.** They come last, because a run started with a flow value of your code gets that value's version. A web process that starts version 2 before a worker has it makes runs that wait.

A flow whose calls changed needs a new [version](../concepts/versions.md), and the old body stays registered beside it: `worker.Register(v1, v2)`. That is also what makes a way back possible. This is Maria's Tuesday, run by the program:

<!-- snippet: examples/production/output.txt#rollback -->
```text
-- monday, the release with version 1
charge order-1
-- tuesday, the release with versions 1 and 2
charge order-2
-- an hour later, back to the release with version 1
ship order-1
-- six minutes later
check: queue "": the oldest run is 6m0s late
check: 1 run(s) of order version 2: no worker has this version
-- wednesday, versions 1 and 2 again, repaired
ship order-2
mail order-2
check: nothing to do
```

Order 1 had started on version 1, so every release could finish it. Order 2 was on version 2. The old release left it alone, and it waited, with its charge saved, until the repaired release came back. Nothing was charged twice and nothing was lost.

Four rules for the way back:

- **Turn the order round.** The web processes go back first, then the workers. Otherwise the web goes on starting version 2 when no worker has it any more.
- **Skip the migrate step of the older release.** If the newer one had changed the tables, it refuses with [`ErrSchemaTooNew`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#pkg-variables), and that is all it does.
- **Repair forward soon.** The runs of the newer version wait until some worker has its code. If you cannot repair it, you can [move runs that have done nothing yet](../guides/operations.md#move-a-run-to-another-version), and cancel the others. A cancel gives nothing back: order 2 is charged, so [undo it](../guides/operations.md#undo-a-run-that-is-done) afterwards.
- **Never give the repaired code the old number if its calls changed.** Runs of version 2 exist now. A different version 2 stops them as changed. If the repair makes other calls, it is version 3.

Schedules follow by themselves. A tick starts the highest version that all living workers have, so the first new worker of a deploy does not change what the tick starts, and a way back takes it back. That is so until somebody sets the version by hand, with a ramp too: then it stays as set until you call [`versions.FollowFleet`](https://pkg.go.dev/github.com/ubgo/workflow/engine/versions#FollowFleet). So end a ramp before a way back. If you want to give a new version to a tenth of the ticks first, use [`versions.Ramp`](https://pkg.go.dev/github.com/ubgo/workflow/engine/versions#Ramp):

<!-- snippet: examples/operator-tool/main.go#ramp -->
```go
// ramp keeps new runs on version from, and sends pct percent of them to version to.
func ramp(ctx context.Context, eng *engine.Engine, flow string, from, to, pct int, by string) error {
	if err := versions.SetCurrent(ctx, eng, flow, from, by); err != nil {
		return err // no live worker serves it, for one
	}
	now, err := versions.Read(ctx, eng.Backend(), flow)
	if err != nil {
		return err
	}
	// Refused if somebody else has changed the setting since it was read.
	return versions.Ramp(ctx, eng, flow, to, pct, by, versions.Expect(now.Rev), versions.Reason("try it out"))
}
```

This is for ticks, and for a start that names the flow and not its version. A start through the `Flow` value gets the version of that value.

Before you remove an old body, ask how many runs still need it: [`Versions`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Versions), or `workflow versions` on the command line. The option [`StrictStrand`](https://pkg.go.dev/github.com/ubgo/workflow/engine#StrictStrand) makes a worker refuse to start when no worker is left that has the code of such runs. Then the deploy fails, and not the runs. The old workers count for as long as they run, so in a deploy that replaces them one by one only the last start is refused: ask `workflow versions` before it. It looks at older versions only, so it does not stop a way back that leaves runs of a newer one waiting. The check below names those.

## What to alert on

Two questions cover most of it: did something stop, and does something wait that should not? The store answers both:

<!-- snippet: examples/production/main.go#check -->
```go
// check says what somebody should look at now. Nothing is good news.
func check(ctx context.Context, eng *engine.Engine) (alerts []string, err error) {
	const patience = 5 * time.Minute
	adm := admin.New(eng)
	health, err := adm.Health(ctx) // fails when the database does not answer
	if err != nil {
		return nil, err
	}
	var unread []string
	others := func(err error) error { // a run that cannot be read hides no other
		if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
			unread = append(unread, damaged.Names...)
			return nil
		}
		return err
	}
	const many = 100
	for _, status := range []workflow.RunStatus{workflow.StatusFailed, workflow.StatusChanged} {
		page, err := eng.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{status}, Limit: many})
		if err = others(err); err != nil {
			return nil, err
		}
		if n := len(page.Runs); n == many {
			alerts = append(alerts, fmt.Sprintf("%d runs or more are %s", many, status))
		} else if n > 0 {
			alerts = append(alerts, fmt.Sprintf("%d run(s) %s", n, status))
		}
	}
	stats, err := adm.Queues(ctx)
	if err = others(err); err != nil {
		return nil, err
	}
	slices.Sort(unread) // both lists may have named it
	if unread = slices.Compact(unread); len(unread) > 0 {
		alerts = append(alerts, fmt.Sprintf("%d run(s) cannot be read: %v", len(unread), unread))
	}
	for _, q := range stats.Queues {
		if late := health.At.Sub(q.OldestDue); !q.OldestDue.IsZero() && !q.Paused && late > patience {
			alerts = append(alerts, fmt.Sprintf("queue %q: the oldest run is %s late", q.Name, late))
		}
	}
	if stats.Truncated { // it reads 10,000 runs, see admin.WithQueueScan
		alerts = append(alerts, fmt.Sprintf("only %d runs were looked at: others may be late", stats.Scanned))
	}
	unserved, err := eng.Unserved(ctx, patience)
	if err != nil {
		return nil, err
	}
	for _, v := range unserved {
		alerts = append(alerts, fmt.Sprintf("%d run(s) of %s version %d: no worker has this version", v.ForWorkers(), v.Flow, v.Pin))
	}
	nodes, err := adm.Nodes(ctx)
	if err == nil && len(nodes) == 0 {
		alerts = append(alerts, "no worker is alive")
	}
	return alerts, err
}
```

Run it once a minute from any one process, also one with `StartOnly`, and send what it returns to where your team reads. In the story it said on Tuesday that order 2 had no worker.

| It says | What it means | What to do |
|---|---|---|
| failed | a run stopped with an error and waits for a person | [look at the run](../guides/operations.md#a-failed-run) |
| changed | the code no longer fits a run | [bring the old body back](../guides/operations.md#a-changed-run) |
| only 10000 runs were looked at | more are alive, so a queue that is late may be missing here | raise [`WithQueueScan`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithQueueScan), which makes the check slower |
| the oldest run is late | too few slots, a limit that is full, or workers that hang | look at the queues, then at the calls without a `Timeout` |
| no worker has this version | a deploy or a way back left runs behind | deploy a worker that has it |
| no worker is alive | nothing runs at all | start one |
| an error | the database does not answer | the workers go on by themselves when it is back |

`late` also counts runs of a flow you paused, and runs that wait for a place under a limit. If a long line is normal for you, give that work a [queue](workers.md#queues-and-limits) of its own with more patience.

**Keys.** If you encrypt, or hash with a key of your own, ask `eng.Lacked(ctx, patience)` in the same way, in a program with the same codec as the workers. It names the runs that wait for a key the codec does not have, and says `Partial` when it did not look at every run; a worker also warns of them in its log, once for each flow and key. [Put the key back](../concepts/secrets.md#change-a-key), and they run.

**The log.** The engine writes to [`slog.Default`](https://pkg.go.dev/log/slog#Default), as the stores do. So call `slog.SetDefault` before you make them, or give each your own logger; the engine takes it with [`Logger`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Logger). For JSON on stderr that is `slog.New(slog.NewJSONHandler(os.Stderr, nil))`. Lines with the level `ERROR` are worth a message to somebody. `lease renewal failed` again and again means that the database is slow or far away.

**Numbers and traces.** [`otel`](https://pkg.go.dev/github.com/ubgo/workflow/otel) counts ended runs by status and measures how long calls take, and draws a trace of each run. It sees what happens in its own process. What does *not* happen, only the check above sees. One part of it can be a number as well: [runs without a worker](../guides/observability.md#numbers). [`sentry`](https://pkg.go.dev/github.com/ubgo/workflow/sentry) reports errors with their context.

## Limits to know

- **One run's history** holds 20,000 calls and waits, and 32 MB of outputs. An endless loop goes on with [`ContinueAsNew`](../concepts/waiting.md#runs-that-live-for-months), and thousands of items are [children](../concepts/children.md).
- **Large values** go into a file store or a table of your own, and the call returns the name. Every later pass of the run reads its saved values again.
- **One limit key is one row.** All runs that share a key take turns at it, so a key that everybody shares slows everybody. Put the customer into the key where you can.
- **Ten slots a worker** is a start, not advice. Work that waits for the network can have 50. Work that uses the processor should not have more than there are cores. Raise the pool together with the slots.

## Checklist

- [ ] Every call to the outside has a `Timeout`, and a `Retry` where trying again helps.
- [ ] Every call that costs money sends its [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey).
- [ ] `Migrate` is a step of the deploy, before the workers.
- [ ] Workers are deployed before what starts runs.
- [ ] The worker drains on SIGTERM, and the platform waits longer than that.
- [ ] Processes × connections is below what Postgres allows, with room for a deploy that runs old and new together.
- [ ] `Retention` is set.
- [ ] The check runs each minute, and you have seen it say something: stop the workers once and wait.
- [ ] [`workflowvet`](workflowvet.md) runs in CI, and its type snapshot is written at each release.
- [ ] The admin is behind your login, see [Operations](../guides/operations.md#who-may-do-what).
- [ ] Somebody has reset a failed run on a test system. Do not learn it on a Friday night.
- [ ] You restored a backup once.

## Next

- [Operations](../guides/operations.md): find a run, and put it right.
- [workflowvet](workflowvet.md): find mistakes before the deploy.
- [Changing a flow](../concepts/versions.md): what needs a new version.
