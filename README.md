<h1 align="center">ubgo/workflow</h1>
<p align="center"><strong>Background jobs, schedules and long workflows for Go, written as plain functions</strong></p>

<p align="center">
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <img alt="Go 1.24+" src="https://img.shields.io/badge/go-1.24%2B-00ADD8?logo=go&logoColor=white">
  <img alt="Runs on: memory, files, SQLite, Postgres" src="https://img.shields.io/badge/runs%20on-memory%20%7C%20files%20%7C%20SQLite%20%7C%20Postgres-555">
  <img alt="Core: standard library only" src="https://img.shields.io/badge/core-stdlib%20only-success">
</p>

Bob buys a lamp. The shop charges his card, waits until somebody has packed the lamp, which may take two days, and then mails him. Meanwhile the shop is deployed twice, and once its server dies in the middle. Bob must still pay once and get one mail.

With `ubgo/workflow` that is one Go function:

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

Each `Do`, `Wait` and `Sleep` is a **saved call**. When it is finished, its result is kept. If the process stops, another one runs the function again from the top, and every finished call returns its saved result at once. The card is not charged again, and while the run waits it holds no goroutine and no worker. The last line lets a call that fails try up to five times; without it a call is tried once.

A function with no saved call in it is a plain background job. So there is one thing to learn for a mail that should go out in the background, a report every night at 2, and an order that takes a week.

> **Version 0.3 is new from the ground up.** It has another API and other tables than v0.2. v0.2 lives on the branch [`release/v0.2`](https://github.com/ubgo/workflow/tree/release/v0.2) and at its tags. If you use it, read [Moving from v0.2](docs/guides/moving-from-v0.2.md) before you upgrade. Its drivers for MySQL, Redis and Hatchet have no v0.3: an app that needs one stays on v0.2, or moves to Postgres, and [Leaving Hatchet](docs/guides/leaving-hatchet.md) shows that for Hatchet.

## Contents

- [Where it runs](#where-it-runs)
- [Install](#install)
- [What you get](#what-you-get)
- [What to know before you choose it](#what-to-know-before-you-choose-it)
- [Documentation](#documentation)
- [Modules](#modules)
- [Status and the compatibility promise](#status-and-the-compatibility-promise)
- [Development](#development)

## Where it runs

The same function runs in four places. Only the code around it changes.

| Where | Good for | After a crash |
|---|---|---|
| In the calling process, with nothing saved: `workflow.RunInline` | tests, dry runs | gone |
| In the calling process, saved in a folder: `RunInline` with `filestore` | scripts, command line tools, a deploy from a laptop | run it again with the same id, and it goes on |
| An engine on `memory` | tests, and work you can lose | gone |
| An engine on SQLite or Postgres: `sqlstore` | apps, with one worker or many | another worker goes on |

There is no server to install. An engine and its workers are values in your own program, on a database you already have. The packages below are `github.com/ubgo/workflow/engine` and `github.com/ubgo/workflow/engine/backend`:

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

This one stops when its order is done. A worker that stays must not get the ctx that an interrupt ends, since that cuts the calls that are running. It is told to finish them, with a limit:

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

`be` is `memory.New()` in a test and `store.Backend()` on a database, with the dialect of `github.com/ubgo/sqlb/sqlite` or `github.com/ubgo/sqlb/pg`. The whole program is [examples/workers](examples/workers/main.go), and [Workers and storage](docs/start/workers.md) explains it.

## Install

```sh
go get github.com/ubgo/workflow@v0.3
go get github.com/ubgo/workflow/sqlstore@v0.3   # only for SQLite or Postgres
go get github.com/ubgo/workflow/lib@v0.3        # only for the rate limits and the start guard
```

The first module needs Go 1.24 and imports the standard library only. `sqlstore` needs Go 1.25. It brings `github.com/ubgo/sqlb` with the two dialects, so do not `go get` that one yourself. It brings no driver: you give it your own `*sql.DB`. With `modernc.org/sqlite` take v1.46.1 or later. The file store needs Linux, macOS or another Unix.

Then follow the [Quickstart](docs/start/quickstart.md). It needs no database. Offline, `go doc github.com/ubgo/workflow` has a list, "Which one do I need", with the function for each task.

## What you get

- **Typed from end to end.** A flow is bound to its input and its result, a signal to its value. A wrong type does not compile.
- **Retries where they belong.** Each call has its own retry policy, and one idempotency key for all its tries, to send to your payment provider. See [Errors and retries](docs/concepts/errors-and-retries.md).
- **Waiting for days.** `Sleep` until a date, `Wait` for a person or a webhook, `Select` whichever comes first. See [Waiting](docs/concepts/waiting.md).
- **Work side by side.** `Go` for a few things at once, `Call` and `Spawn` for one or thousands of child runs. See [Branches and child runs](docs/concepts/children.md).
- **Schedules and limits.** Cron in a time zone you name, with a rule for missed ticks, and limits such as five runs at a time for each customer. See [Schedules and limits](docs/concepts/schedules-and-limits.md).
- **Your own transaction.** Start a run inside the `*sql.Tx` that saves the order, so both happen or neither does. With the outbox this also works when the runs live in another database.
- **New code while old runs wait.** A run stays on the version of the flow that started it. If the code no longer fits what was saved, the run stops and says so. It never guesses. See [Changing a flow](docs/concepts/versions.md).
- **A way back from a failure.** Look at a failed run, correct the code, and run it again from the call you choose. A preview shows first what would run twice. See [Recovering a failed run](docs/concepts/recovery.md).
- **Tests that do not wait.** A fake clock turns three days into nothing, and `workflowtest.Check` finds code that would decide differently the second time. See [Testing flows](docs/start/testing.md).
- **Tools for the people who run it.** A web page, a JSON API and a command to find, cancel, resume and reset runs, with OpenTelemetry and Sentry. See [Operations](docs/guides/operations.md).

## What to know before you choose it

- **One rule for every flow:** between saved calls, decide only on the input and on what calls returned. The time, a random number or a database read goes inside a call. [Decide only on what is saved](docs/concepts/determinism.md) shows why, and what finds a mistake.
- **A call can run twice.** If the process dies after the bank took the money and before the result was saved, nobody can know, and the call runs again. Send the call's key to the provider, and it counts once. [Writing an action for a payment provider](docs/guides/payment-provider.md) shows how.
- **It is not for the highest rates.** Every step is a row in your database. On a machine with 4 CPUs that Postgres shares, one worker wrote and ran about 400 empty jobs a second. River, a job queue for Go and Postgres, ran 8 times as many with its fetch pause set to 2 ms, and 160 with its default. It also writes jobs about 2 times as fast. Our goal was to be at most 2 times slower at running jobs, and v0.3.0 misses it. If you need thousands of small jobs a second on one database, River is the better choice today. Beside v0.2.8, both on one other machine, v0.3 ran 956 jobs a second and v0.2.8 ran 303, and v0.3 was faster in every test of jobs there. [Benchmarks](docs/reference/benchmarks.md) has all numbers and how they were measured.
- **SQLite and Postgres are the only databases.** There is no MySQL, Redis or hosted engine in v0.3.
- All known limits are on [one page](docs/reference/limits.md).

## Documentation

- **[The learning path](docs/README.md#learning-path)**: from a first job to several workers, in order.
- **[Production](docs/start/production.md)**: what to set up, what to measure and what to alert on.
- **[Features](docs/reference/features.md)**: every feature with its page and its example.
- **[Reference flows](examples/reference)**: an order, a nightly sync, a support ticket, a deploy and more, each one complete and tested.
- **[API reference](https://pkg.go.dev/github.com/ubgo/workflow)** on pkg.go.dev.

Every Go block in the guides, and on this page, is copied from a program in [examples/](examples) that runs in the tests. One piece of v0.2 code is not, and says so.

## Modules

You download only what you import. Each line is a Go module with a tag of its own.

| Module | What it is |
|---|---|
| `github.com/ubgo/workflow` | flows and saved calls, `engine`, `memory`, `filestore`, `codec`, `workflowtest`, `undo`, `update`, `clock`, `cron` |
| `…/workflow/sqlstore` | the backend for SQLite and Postgres, and the `outbox` |
| `…/workflow/sqlstore/pgnotify` | wakes workers at once through Postgres LISTEN/NOTIFY |
| `…/workflow/sqlstore/pgxtx` | starts a run inside a pgx transaction |
| `…/workflow/lib` | `ratelimit` for outside APIs, `guard` for who may start what |
| `…/workflow/x` | experiments, with no promise: `cronext` reads crons with seconds, years, L, W and # |
| `…/workflow/admin` | operator calls, a JSON API and a web page |
| `…/workflow/cli` | the `workflow` command, a client of that API |
| `…/workflow/otel` | OpenTelemetry traces and metrics |
| `…/workflow/sentry` | failures to Sentry |
| `…/workflow/recorder` | a history of runs that you keep |
| `…/workflow/recorder/sqlrecorder` | that history in SQLite, Postgres or MySQL |
| `…/workflow/workflowvet` | finds mistakes in flows before a deploy |

## Status and the compatibility promise

The library is at v0.x. This is what a version number means until v1:

- **A patch release** (v0.3.1 to v0.3.2) removes and renames nothing and changes no table. Your code compiles and behaves as before. Old and new workers can run side by side.
- **A minor release** (v0.3 to v0.4) may remove a name or change a table. Its entry in the [changelog](CHANGELOG.md) has an "Upgrade" heading that says what to do. A name is marked as deprecated for at least one minor release before it goes.
- **What was saved stays readable.** A run saved by v0.3 can go on under every later version, v1 included.
- **Not promised:** speed, the text of log lines, how the web page looks, and packages under `x/`.

[Upgrading](docs/reference/upgrading.md) has the details.

## Development

Commands use [Task](https://taskfile.dev).

| Command | What it does |
|---|---|
| `task check` | the gate: format, vet, race tests of every module, the oldest Go of each module, and the checks of the guides |
| `task test` | the race tests alone |
| `task docs:snippets:sync` | copies the examples into the guides again |
| `task --list` | everything else |

[CONTRIBUTING.md](CONTRIBUTING.md) says how to send a change. Please report a security problem as [SECURITY.md](SECURITY.md) says, not in an issue.

## License

[Apache-2.0](LICENSE)
