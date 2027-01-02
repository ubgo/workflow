# Workers and storage

Bob buys a lamp for 40 EUR. The shop takes the money, waits until Maria has packed the lamp, and mails him. Maria may need two days. Meanwhile the shop is deployed again, and once its server dies while the bank is being called. Bob must pay once and get one mail.

[Your first flow](first-flow.md) ran in the calling process with `RunInline`. Here your app starts a run and goes on, and a worker does the work, perhaps in another process. The program is [examples/workers](../../examples/workers/main.go).

## The smallest program

The flow is an ordinary one. `Order` and the actions `bank` and `mail` are in the program:

<!-- snippet: examples/workers/main.go#flow -->
```go
var Packed = workflow.NewSignal[string]("packed")

var Fulfil = workflow.Define("order.fulfil", func(ctx workflow.Ctx, o Order) (string, error) {
	if _, err := workflow.Do(ctx, "charge", bank, o); err != nil {
		return "", err
	}
	who, err := workflow.Wait(ctx, "packed", Packed)
	if err != nil {
		return "", err
	}
	return workflow.Do(ctx, "mail", mail, o.Buyer+", your lamp was packed by "+who)
}, workflow.Accepts(Packed), workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}))
```

Three things run it. A backend stores the runs. An [engine](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine) starts runs and sends them signals: it is the [`Host`](https://pkg.go.dev/github.com/ubgo/workflow#Host) that other pages mention. A [worker](https://pkg.go.dev/github.com/ubgo/workflow/engine#Worker) takes runs that are due and executes them.

<!-- snippet: examples/workers/main.go#shop -->
```go
func shop(ctx context.Context, w io.Writer, be backend.Backend) error {
	eng := engine.New(be)
	worker := eng.Worker()
	if err := worker.Register(Fulfil); err != nil {
		return err
	}
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()

	run, err := Fulfil.Start(ctx, eng, Order{ID: "42", Buyer: "bob", Euros: 40}, workflow.Key("order-42"))
	if err != nil {
		return err
	}
	if err := workflow.Send(ctx, eng, run.Ref(), Packed, "maria"); err != nil {
		return err
	}
	result, err := run.Result(ctx)
	fmt.Fprintf(w, "result: %q, error: %v\n", result, err)
	return err
}
```

[`Start`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.Start) saves the run and returns at once with a [`Handle`](https://pkg.go.dev/github.com/ubgo/workflow#Handle). `Result` waits for the end. With [`memory`](https://pkg.go.dev/github.com/ubgo/workflow/memory) as the backend this is a complete program:

<!-- snippet: examples/workers/main.go#memory -->
```go
return shop(ctx, w, memory.New())
```

<!-- snippet: examples/workers/output.txt#memory -->
```text
bank: took 40 EUR for order 42
mail: bob, your lamp was packed by maria
result: "sent", error: <nil>
```

Memory is gone when the process ends. That is right for tests and for work you can lose.

This program ends its worker when the order is done. A worker that stays until the program is told to stop needs [a clean stop](#what-happens-at-a-stop-and-at-a-kill).

## The same on a file

The SQL store is a module of its own, needs Go 1.25, and brings no driver:

```sh
go get github.com/ubgo/workflow/sqlstore@v0.3 modernc.org/sqlite@latest
```

The dialect comes from `github.com/ubgo/sqlb/sqlite`, or from `github.com/ubgo/sqlb/pg` for Postgres, and the driver is a blank import of `modernc.org/sqlite`.

<!-- snippet: examples/workers/main.go#sqlite -->
```go
func openSQLite(path string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	return sqlstore.Open(db, sqlite.Dialect{}, opts...)
}
```

Now give `shop` this backend. Nothing else changes, and it prints the same lines:

<!-- snippet: examples/workers/main.go#on-sqlite -->
```go
store, err := openSQLite(path)
if err != nil {
	return err
}
defer store.DB().Close()
if err := store.Migrate(ctx); err != nil {
	return err
}
return shop(ctx, w, store.Backend())
```

[`Migrate`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store.Migrate) creates the tables, whose names start with `flow_`. Nothing else does: without them a worker refuses to start. Run it as a step of your deploy, before the new workers start. A second call changes nothing, and several processes may call it at once.

**Your own tables in the same file wait behind the worker.** SQLite lets one write in at a time and keeps no queue: a connection that finds the file busy sleeps up to 100 ms and tries again. A busy worker writes many times a second, so every 1.5 seconds it stops writing for a tenth of a second. Your app's write gets in then, so it may wait for about two seconds. A worker that keeps the file busy all the time is 7 to 9 % slower for it, an idle one is not. What to do:

- Set `busy_timeout` to 10 seconds on every handle that writes to the file, as above: `_pragma=busy_timeout(10000)`. That is time for several such pauses, also on a slow machine. SQLite's own default is 0, and then a write that finds the file busy fails at once.
- When that time is over, the write fails with `SQLITE_BUSY` ("database is locked"). Nothing of it was saved, and the runs are not harmed. Roll the transaction back and do all of it again:

<!-- snippet: examples/workers/main.go#app-write -->
```go
// appWrite runs fn in a transaction of the app's own, and all of it again when the
// SQLite file was busy for the whole busy_timeout.
func appWrite(ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) error) error {
	once := func() error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback() // after a commit it does nothing
		if err := fn(tx); err != nil {
			return err
		}
		return tx.Commit()
	}
	for try := 1; ; try++ {
		err := once()
		var sqliteErr interface{ Code() int }
		busy := errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == 5 // SQLITE_BUSY
		if !busy || try == 5 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(try) * 50 * time.Millisecond):
		}
	}
}
```

- Keep your own transactions short. While one is open and has written, every worker waits for it.
- Do not open the file with `_txlock=immediate` for the store. Its reads then take the write lock too, and your writes wait longer.
- Several programs on one file pause at the same moments of the machine's clock. When single writes are slow, a tenth of a second and more, the pauses may not meet, and your app waits longer. In a test with two slow programs one write of a hundred waited more than 10 seconds. So set `busy_timeout(30000)` when several programs run workers on one file, and let your write run again as above. When several programs are busy on one file most of the time, use Postgres.
- If your app writes much beside a busy worker, keep its tables in a second file. Then a run cannot start in your own transaction any more: the [`outbox`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/outbox) does that job.
- Or use [Postgres](production.md#postgres), where a write waits only for the rows it shares with others.

## Stop, and go on elsewhere

On Monday Bob's card is charged, the run waits, and the process stops. The run is now rows in the file: its input, the saved charge, and what it waits for. A web process needs no worker to read it or to send it a signal:

<!-- snippet: examples/workers/main.go#web -->
```go
web := engine.New(store.Backend(), engine.StartOnly())
run := Fulfil.Attach(web, ref)
info, err := run.Info(ctx)
if err != nil {
	return err
}
fmt.Fprintf(w, "order 43 is %s for %s\n", info.Status, info.WaitingFor)
if err := workflow.Send(ctx, web, run.Ref(), Packed, "maria"); err != nil {
	return err
}
```

`ref` is what `run.Ref()` returned at the start, a small struct that you keep beside the order, for example as JSON. On Tuesday another process starts a worker on the file:

<!-- snippet: examples/workers/output.txt#restart -->
```text
bank: took 40 EUR for order 43
-- monday evening, no worker runs
order 43 is waiting for signal packed
the page says: queued
-- tuesday, another process
mail: bob, your lamp was packed by maria
result: "sent", error: <nil>
the page says: done, sent
```

The bank was not called again. Any worker that registered the flow can go on with the run, and no worker owns it.

## Start a run from your app

<!-- snippet: examples/workers/main.go#starts -->
```go
order := Order{ID: "45", Buyer: "alice", Euros: 90}
first, err := Fulfil.Start(ctx, eng, order, workflow.Key("order-45"), workflow.KeepKey(), workflow.At(now.Add(time.Hour)))
if err != nil {
	return err
}
again, err := Fulfil.Start(ctx, eng, order, workflow.Key("order-45"), workflow.KeepKey())
fmt.Fprintln(w, "exists:", errors.Is(err, workflow.ErrExists), "the same run:", again.Ref() == first.Ref())

order.Euros = 95
_, err = Fulfil.Start(ctx, eng, order, workflow.Key("order-45"), workflow.KeepKey())
fmt.Fprintln(w, "conflict:", errors.Is(err, workflow.ErrKeyConflict))

byKey := workflow.RunRef{Flow: Fulfil.Name(), Key: "order-45"}
err = workflow.Send(ctx, eng, byKey, Packed, "maria", workflow.DeliveryID("scan-7"))
```

<!-- snippet: examples/workers/output.txt#starts -->
```text
exists: true the same run: true
conflict: true
```

- **[`Key`](https://pkg.go.dev/github.com/ubgo/workflow#Key)** makes a double click start one run. The second `Start` returns the first run and [`ErrExists`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables), which you treat as success. The same key with another input is `ErrKeyConflict`, and the handle names the run that has the key. It matches `ErrExists` too, so check for it first. Put only what the caller sent into the input: with a price or a time that your handler adds, the second click is another input. Read those in a call.
- **[`KeepKey`](https://pkg.go.dev/github.com/ubgo/workflow#KeepKey)** keeps the key after the run has ended, for 90 days if you prune old runs. Without it, the key is free again when the run is done or cancelled. A failed run keeps its key. Take `KeepKey` when the thing happens once, such as paying order 45. A run that was cancelled keeps such a key too: [a new one](../concepts/giving-back.md#what-goes-together) needs another. Leave it out when it may happen again, such as lending the same drill to Bob a second time. Then keep the ref, and send with that.
- **[`At`](https://pkg.go.dev/github.com/ubgo/workflow#At)** delays the start.
- **[`Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send)** goes to one run. Use its ref. By key it works only for runs started with `KeepKey`. For others it returns [`ErrMisuse`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables): the run you mean may be over, and a later one may hold its key, so a late "packed" would send the wrong lamp. `Cancel` follows the same rule. `Info` by key always works, and names the run it found. A signal may come before the flow waits for it: it is kept.
- **[`DeliveryID`](https://pkg.go.dev/github.com/ubgo/workflow#DeliveryID)** makes a webhook that arrives twice count once. The second `Send` returns no error, also when the run has ended meanwhile. Once the run is pruned, it returns `ErrNotFound`, or `ErrRunEnded` by a kept key.

To save an order and start its run together, start with [`eng.Tx(tx)`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx) in place of `eng`: the run exists only if your transaction commits. On SQLite, write in that transaction before you read: one that reads first can fail at once with "database is locked" ([why, and what else helps](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#hdr-A_run_in_the_app_s_own_transaction)). If your tables live in another database than the runs, use [`outbox`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/outbox), and for pgx transactions [`pgxtx`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/pgxtx), a module of its own. A key means the same there as in `Start`. An entry that starts no run, since another run holds its key, is logged, and told to [`WithOnDropped`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/outbox#WithOnDropped).

**A page that shows a run.** `Info` has the status and what the run waits for, but not the result. `Result` waits for the end, so ask only when there is one:

<!-- snippet: examples/workers/main.go#status -->
```go
// status is what a page says about one order.
func status(ctx context.Context, eng *engine.Engine, id workflow.RunID) (string, error) {
	run := Fulfil.Attach(eng, workflow.RunRef{ID: id})
	info, err := run.Info(ctx)
	if err != nil {
		return "", err // workflow.ErrNotFound for an id nobody knows
	}
	if !info.Status.Stopped() { // queued, running or waiting
		return string(info.Status), nil
	}
	result, err := run.Result(ctx) // returns at once: the run has stopped
	if err != nil {
		return string(info.Status), nil // err is for your log, and not for the buyer
	}
	return string(info.Status) + ", " + result, nil
}
```

The id is enough to find a run: `workflow.RunRef{ID: id}` works for the one in a URL. Check first that the person asking may see it.

## Schedules

A schedule starts a run at set times, always with the same input. What differs is the planned time, which the flow reads from [`Info`](https://pkg.go.dev/github.com/ubgo/workflow#Info). Never take it from the clock: the run may start late. It is in UTC, so ask for the day in your own zone, or a report made at half past midnight names the day before.

<!-- snippet: examples/workers/main.go#report -->
```go
var berlin = zone("Europe/Berlin")

func zone(name string) *time.Location {
	loc, err := cron.LoadZone(name)
	if err != nil {
		panic(err)
	}
	return loc
}

var Report = workflow.Define("report", func(ctx workflow.Ctx, shop string) (string, error) {
	day := workflow.Info(ctx).Tick.In(berlin).Format(time.DateOnly)
	return workflow.Do(ctx, "mail", mail, "the report of "+shop+" for "+day)
})
```

You give the schedule to the worker before `Start`:

<!-- snippet: examples/workers/main.go#schedule -->
```go
nightly := workflow.Schedule(Report, "nightly", cron.Spec{Expr: "30 0 * * *", Loc: berlin}, "acme", workflow.Revision(1))
if err := errors.Join(worker.Register(Report), worker.Schedule(nightly)); err != nil {
	return err
}
```

All workers may declare it: each tick starts one run. A tick that was missed because no worker ran is made up later, and several missed ticks give one run. After three days off, Friday's look sends one report, for the last tick:

<!-- snippet: examples/workers/output.txt#schedules -->
```text
-- Tuesday, 1 day(s) after the last look
mail: the report of acme for 2027-01-05
-- Friday, 3 day(s) after the last look
mail: the report of acme for 2027-01-08
```

[`Misfire`](https://pkg.go.dev/github.com/ubgo/workflow#Misfire) changes that to none or to every tick. [`SkipIfRunning`](https://pkg.go.dev/github.com/ubgo/workflow#SkipIfRunning) skips a tick while the run of an earlier one still goes on. When you edit a schedule, raise its [`Revision`](https://pkg.go.dev/github.com/ubgo/workflow#Revision), or the worker refuses to start. The highest revision counts, so an old worker that starts again during a deploy changes nothing.

**A schedule stays when you delete its line of code.** It is a row in the store, and it fires as long as any worker runs. Remove it with [`eng.DeleteSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.DeleteSchedule)`(ctx, "report", "nightly")`, after the last worker that declares it is gone. [`PauseSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.PauseSchedule) stops it until [`ResumeSchedule`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.ResumeSchedule). [Schedules and limits](../concepts/schedules-and-limits.md) tells the rest: missed ticks, the change of the clock, and who waits for whom.

## Queues and limits

A worker takes runs of the flows it registered, from every queue, ten at a time. Heavy work gets a queue and a worker of its own:

<!-- snippet: examples/workers/main.go#limit -->
```go
var Resize = workflow.Define("photo.resize", func(ctx workflow.Ctx, p Photo) (string, error) {
	return workflow.Do(ctx, "resize", scaler, p)
}, workflow.Queue("photos")).LimitBy(2, func(p Photo) string { return "resize:" + p.Shop })
```

<!-- snippet: examples/workers/main.go#queues -->
```go
photos := eng.Worker(engine.Queues("photos"), engine.Slots(4)) // 4 passes at once; the default is 10
if err := photos.Register(Resize); err != nil {
	return err
}
```

A worker without `Queues` takes from every queue, so it may be busy with photos too. The default queue, where runs go that name none, has the name `""`: a worker with `engine.Queues("")` leaves the photos to the others. Both may be in one program.

[`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) lets at most two runs of one shop go on at once, over all workers. The others wait their turn. With [`SkipWhenFull`](https://pkg.go.dev/github.com/ubgo/workflow#SkipWhenFull) they are not started, and `Start` returns `ErrSkipped`. A run holds its place to its end, also while it waits for a signal. [`ReleaseWhileWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#ReleaseWhileWaiting) gives it back meanwhile.

<!-- snippet: examples/workers/output.txt#limits -->
```text
12 photos of acme, at most 2 at once
```

## What happens at a stop, and at a kill

Nothing runs before `worker.Start`. It writes the schedules, then looks for due runs once a second, and at once when this process starts or signals one.

**A clean stop** needs a few lines, because cancelling the ctx of `Start` cuts the calls that are running. [`Drain`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Worker.Drain) takes no new runs, and lets the ones at work go on until they end or wait:

<!-- snippet: examples/workers/main.go#serve -->
```go
func serve(ctx context.Context, worker *engine.Worker) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	select {
	case err := <-ended: // it could not start
		return err
	case <-ctx.Done():
	}
	limit, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	return errors.Join(worker.Drain(limit), <-ended)
}
```

Runs that already wait occupy no worker, so they do not delay it. A call still running after 20 seconds is cut: its ctx ends, and the run is free for the next worker as soon as the call returns. So let your actions obey their ctx: one that ignores it holds up the stop. `serve` then returns `context.DeadlineExceeded`. Log it. It is no reason to call the deploy failed.

**A stop you can take back.** In a deploy you may want the old process to take nothing new, but stay ready in case the new version is broken. Call `Drain(context.Background())`: it has no time limit, and what runs keeps its lease until it ends. Other processes are not affected. To go on, make another worker from the same engine with `eng.Worker()`, register the same flows and call its `Start`. A drained worker itself does not start again. A process that should begin stopped does the same: it calls `Start` only when it may take work. It can start and signal runs all the while.

**A kill** gives nobody time to say so. A worker holds each run it executes by a lease of 30 seconds, which it renews while it lives. After a kill the lease runs out, and another worker takes the run. The program moves a clock by hand to show it:

<!-- snippet: examples/workers/output.txt#takeover -->
```text
-- 09:00:00, a worker charges order 44 and is killed
bank: took 40 EUR for order 44
-- 09:00:29, another worker looks
order 44 is running
-- 09:00:31, another worker looks
bank: order 44, a key I know, nothing taken
order 44 is waiting
```

The bank had taken the money, but its answer was never saved. So the call was made again, with the same [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey), and the bank knew it. A saved call never runs again by itself. The one that was running can run again, after a kill or after a stop that cut it.

A worker that lives but cannot reach the database stops its calls before the lease ends. An action that ignores its ctx goes on, beside the one that repeats it. So pass the ctx on, and pass the key to everything that costs money.

## Postgres and several machines

<!-- snippet: examples/workers/main.go#postgres -->
```go
func openPostgres(dsn string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("pgx", dsn) // import _ "github.com/jackc/pgx/v5/stdlib"
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)
	return sqlstore.Open(db, pg.Dialect{}, opts...)
}
```

The rest is the same. Start as many processes as you like, on any machine. The database's clock decides what is due and when a lease ends, so the machines' clocks need not agree.

- **Pool.** Give each process enough connections, and as many idle ones as open ones. The store keeps a quarter of them for taking runs and renewing leases. `database/sql` keeps only two idle, and a busy worker would log in all the time.
- **Notify.** A run started or signalled by another process is seen at the next look, up to a second later. The option `sqlstore.WithListener(pgnotify.New(db))` wakes the workers at once. [`pgnotify`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/pgnotify) is a module of its own, so `go get` it too. It needs the pgx driver, holds one connection for each [`Engine`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine) with running workers, however many they are, and does not work behind a pooler in transaction mode.

## Which one

| | Survives a restart | Who shares the runs | Take it for |
|---|---|---|---|
| [`RunInline`](../concepts/inline.md) | with a file store | one process, no worker | scripts, commands, tests |
| `memory` | no | one process | tests, work you can lose |
| SQLite | yes | processes of one machine | an app on one server |
| Postgres | yes | many machines | everything larger |

These are the stores there are. You can change later without touching a flow, but the runs do not move: let them finish first.

## Pitfalls

- **An old SQLite driver.** Use `modernc.org/sqlite` v1.46.1 or later. Before it, a failed commit could leave the file locked. Keep the busy timeout and WAL mode as shown, and the file on a local disk.
- **A flow nobody registered.** Its runs stay queued, with no error for the caller. The same goes for a queue that no worker takes. During a change, register both versions: `worker.Register(v1, v2)`. [`Versions`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Versions) counts the runs left on each, see [Changing a flow](../concepts/versions.md).
- **`Result` in a web handler.** It waits as long as the run takes, unless its ctx ends. Answer the request, and read `Info` later.
- **A process that dies on every try.** A call that was running at five crashes fails for good. [`MaxReclaims`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxReclaims) sets the number. Crashes add up over all tries of a call, so raise it for one that is tried for weeks.
- **A large result on a slow line.** What a run saves must reach the store within a [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease). When it does not for five passes in a row, the run fails, and the error says the size and the time. Give the engine a longer lease, or save the value elsewhere and return a reference to it. An outage of the database does not count.
- **Finished runs stay for ever**, unless you set [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention).

## Next

- [Production](production.md): deploys, pool sizes, retention, and what to alert on.
- [Flows and calls](../concepts/flows-and-calls.md): write an action that a provider can deduplicate.
- [Waiting](../concepts/waiting.md): deadlines, and the first of several signals.
- [Recovering a failed run](../concepts/recovery.md): what to do when a run stopped with an error.
