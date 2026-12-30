# Contributing to ubgo/workflow

> **v0.3 is being built on this branch.** This page still describes v0.2 in many places, and some tasks it names are now only in [legacy/](legacy/README.md). `task --list` prints the tasks of today.

## The gate

```sh
task check
```

That runs the gofmt check, `bin:check` (no compiled program in the tree), `go vet` and race tests of every module in `go.work`, then `gomin` (each module vetted under the Go version its `go.mod` declares: core and sqlstore 1.24, otel 1.25, hatchet 1.26) and `docs:drift` (the docsync check, which needs the `ds` CLI). Everything must be green before a change is proposed. `task check` is the real gate: the GitHub Actions workflow in `.github/workflows/test.yml` is `workflow_dispatch` only, because Actions minutes are metered on this repository, so nothing runs automatically on a push or pull request.

The backend suites skip without their server; [Tasks while you work](#tasks-while-you-work) lists the tasks that start one.

## Before you start

- Go 1.21 or later. `go.work` pins the release that builds, formats and tests the workspace (`toolchain go1.27.4`), and the `go` command downloads it by itself when yours is older, so your machine and the GitHub Actions run use the same Go and the same gofmt; `task gomin` fetches the older toolchains it vets the module minimums with. Also [Task](https://taskfile.dev) v3, and Docker for the suites that start a throwaway database, Redis or Hatchet.
- Nothing for locking. The heavy tasks (`test`, `vet`, `check`, `gomin`, `examples:test`, `redis:test`, `sqlstore:test`, `recorder:test` and the live suites) wrap their command in `testlock` when it is on your `PATH`: a machine-wide lock the maintainers use so two suites never run at once on one machine. It is not part of this repository; without it the commands run directly (the Taskfiles' `LOCK` variable).
- The `ds` CLI for `docs:drift` (`go install github.com/ubgo/docsync/cli/cmd/ds@latest`).

## Tasks while you work

`task check` is the gate before a change is proposed. While you work, run the task that covers what you touched; `task --list` prints every task with its description.

### Step 1: format and compile

| Command | What it does | When |
|---|---|---|
| `task fmt` | `gofmt -w .` with the gofmt of the Go release `go.work` pins (not the first gofmt on `PATH`: gofmt output differs between releases): formats every Go file in place | After editing Go code |
| `task fmt:check` | Fails and lists every Go file that is not gofmt clean (`gofmt -l .`, with the same pinned gofmt); changes nothing | Before proposing; `check` runs it first |
| `task bin:check` | Fails and names every file git tracks or would track that is a compiled program (ELF, Mach-O, PE or WebAssembly, by its first bytes): `go build` in a folder with a main package writes one named after the folder. `.gitignore` lists every such folder; a new main folder gets its line there | Before proposing; `check` runs it second |
| `task build` | `go build` of every package of every module in `go.work` | After a change to an exported API, to see every module that uses it still compiles |
| `task vet` | `go vet` over every module in `go.work` | After any Go change; `check` runs it |

A clean tree prints only the command Task runs:

```sh
task fmt:check
```

```text
task: [fmt:check] test -z "$("/home/you/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.27.4.linux-amd64/bin/gofmt" -l .)" || ("/home/you/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.27.4.linux-amd64/bin/gofmt" -l . && exit 1)
```

### Step 2: test what you changed

| Command | What it runs | When |
|---|---|---|
| `go test -race ./<package>/...` | One package's tests, from the module that holds it | While you work on that package |
| `task test` | Race tests of every module in `go.work`, the examples module included; the live suites skip without their server | Before proposing; `check` runs it |
| `task examples:test` | `go vet` and `go test` of the examples module alone: every program under `examples/` and the doc checkers | After changing an example or a doc checker |
| `task sqlstore:test` | The SQL driver's race tests on SQLite (the `sqlstore`, `enginetest`, `pgnotify` and `pgxtx` modules); the Postgres and MySQL cases skip without their DSN | After a change to `sqlstore` |
| `task redis:test` | The Redis driver's race tests against a throwaway Redis 8 from the root `compose.yml` (profile `redis`, 127.0.0.1:36379), each test under its own key prefix, the container removed after the run; with `WFTEST_REDIS_URL` set it uses that Redis and starts nothing | After a change to `redis` |
| `task recorder:test` | Race tests of `recorder`, `recorder/sqlrecorder` and `recorder/e2e` on SQLite, the memory driver and the SQL driver on SQLite; the live cases skip | After a change to the recorder |
| `task recorder:e2e:all` | Every live recorder suite, one service at a time: `recorder:e2e:pg`, `recorder:e2e:mysql`, `recorder:e2e:redis`, `recorder:e2e:hatchet`, each against a throwaway container removed after the run | After a change to the recorder's stores or to a driver the recorder reads |
| `task gomin` | `go vet` of every module, test files included, under the Go version its `go.mod` declares, so a stated minimum is proven | After using a newer language or library feature; `check` runs it |
| `task deps:check` | Fails when a released module's `go.mod` is not tidy without `go.work`, or requires a module none of its library packages import | After adding or removing a dependency; `check` runs it |

The backend suites need their server, so a change to a driver is also run against the real backend:

| Command | What it runs |
|---|---|
| `task sqlstore:test:pg` | sqlstore race tests on SQLite and Postgres (database `ubgo_workflow_test`, each test in its own table prefix, dropped after) |
| `task sqlstore:test:mysql` | sqlstore race tests on SQLite and MySQL 8 (a throwaway server from `sqlstore/compose.yml` on 127.0.0.1:33072, removed after the run, pass or fail) |
| `task hatchet:test:live` | The conformance suite plus the run-finished, batch, batch coordinator and crash live tests against a running Hatchet engine |

### Compare with the last release

A patch release takes nothing away: a removed or changed exported name, and any change of the tables, needs a new minor version and an `### Upgrade` heading in `CHANGELOG.md` that says what to do.

| Command | What it does | When |
|---|---|---|
| `task api:compare` | Compares the exported API of each tagged module with its last tag, and fails on a removal the changelog does not prepare | After changing an exported name; `check` runs it |
| `task migrations:compare` | The same for the tables, read from `testdata/schema` of each package that owns some | After changing a table; `check` runs it |

Both compare with tags from v0.3.0 on, and say so when there is none. After a change of a table, write its files again with `WFTEST_UPDATE_SCHEMA=1 go test -run TestSchemaFiles . ./outbox` in `sqlstore`, and raise the package's `Generation` when the last tag has other tables.

### Step 3: check the docs

The guides copy their Go code from the example programs, so a snippet cannot drift from code that compiles and runs. An example marks a region with `// snippet:<name>` and `// snippet:end`; a guide puts `<!-- snippet: examples/<name>/main.go#<region> -->` on the line before the code fence.

| Command | What it does | When |
|---|---|---|
| `task docs:snippets` | Fails and names every marked block in `README.md`, `docs/` and `examples/` that differs from its source region, or whose file or region is missing | After changing an example or a guide; `check` runs it |
| `task docs:snippets:sync` | Rewrites every stale marked block from its source region; still fails on a missing file or region | After changing an example region on purpose. Read the diff: it rewrites every guide that copies the region |
| `task docs:wrap` | Fails on hard-wrapped Markdown: every paragraph, bullet and table row is one physical line | After editing Markdown |
| `task docs:links` | Fails when a relative link or `#anchor` in `README.md`, `docs/` or `examples/` does not resolve | After renaming a heading or moving a page |
| `task docs:words` | Fails when a word from a private list appears in the public Markdown or Go files; skipped when no list is set | Run by the maintainers |
| `task docs:cells` | Fails when a table row has another number of cells than its header (write `\|` for a bar inside a cell), or a cell has more than 40 words | After editing a table; `check` runs it |
| `task docs:length` | Fails when a page has more than twice the words it was planned with; the plan is in `examples/internal/doccheck/pagewords` | After writing on a page; `check` runs it |
| `task docs:retired` | Fails when a page or a Go comment uses a name of v0.2 that is gone, or states a rule the library dropped. A line that says "v0.2" is about that version and passes | After writing a page or a comment; `check` runs it |
| `task docs:version` | Fails when `README.md` names another version of a module than the newest in `CHANGELOG.md` | With a release; `check` runs it |
| `task docs:drift` | Fails when code a doc sentence cites changed since the sentence was checked (needs `ds`) | Before proposing; `check` runs it |
| `task docs:def -- <file>#<Symbol> [stable\|api] [--label <label>]` | Gives the declaration a docsync id (a `//ds:def` directive, which godoc hides) and prints it; idempotent, one writer at a time under `flock` (needs `ds`) | When a sentence you write states what library code does: link the name it already uses to that id with a `ds:block` link, as the guides do; `stable` for behaviour, defaults and lists, `api` for a type's or function's shape |

To sync only the files you touched, run the checker on them directly:

```sh
go run ./examples/internal/doccheck/snippets -root . -sync docs/reliability/failover.md examples/failover-observer
```

## The gate in detail

`task check` runs, in order: `fmt:check`, `bin:check`, `vet`, `test`, `test:lives`, `bench:check`, `gomin`, `api:compare`, `migrations:compare`, `docs:wrap`, `docs:links`, `docs:snippets`, `docs:words`, `docs:cells`, `docs:length`, `docs:retired`, `docs:version`. It stops at the first failure.

## The rules a change is reviewed against

**The core imports only the standard library.** The root module may not import a third-party package or any other ubgo package; `deps_test.go` is the check ([`TestGuard_CoreModuleIsStdlibOnly`](ds:block?id=testguard-coremoduleisstdlibonly-pje3bjqj)). Logging, tracing and metrics reach the core through middleware and stdlib interfaces (`log/slog`, `context.Context`, `time`). Anything that needs a dependency is a separate module (`hatchet`, `otel`, `sqlstore`).

**Capabilities are honest.** A driver declares only what it really does, and every declared capability is proven by the shared `workflowtest` conformance suite ([`workflowtest.Run`](ds:block?id=workflowtest-run-2dxkjk9h)) against the real backend. A field a driver cannot honour returns an error wrapping [`workflow.ErrUnsupported`](ds:block?id=errunsupported-wacxcsch) that names it ([`UnsupportedError`](ds:block?id=unsupportederror-46jkqrxt)); nothing is silently dropped or emulated badly. A new refusal is listed in that driver's `doc.go`.

**Scheduling code meets a correctness bar.** Time is injected through `clock.Clock`, never read from `time.Now` in logic. Every schedule is evaluated in an explicit time zone and tested across DST gaps and overlaps. "Runs once across N workers" and "survives a crash mid-step" are claims proven by tests that run several workers against a real database, never by prose.

**Nothing runs until [`Start(ctx)`](ds:block?id=client-start-qges69hj), and everything stops with that ctx.** No package-level scheduler, no global registry that changes behaviour, no cache files.

**No project-specific decisions in the library.** Queue names, tenant layout and the choice of engine belong to the application.

**Every closed-set value is a named constant, and every exported symbol has a doc comment** that says why it exists and what stays true, not what the code does.

**Schema changes are changes to the declarations.** `sqlstore` and `sqlstore/outbox` declare every table once, one file per table (`sqlstore/table_<stem>.go`, `sqlstore/outbox/table_outbox.go`: a comment saying what one row is, the columns one per line with their kind and nullability, the key, and each unique key and index with the query it serves), `sqlstore/tables.go` lists each owner's tables ([`queueTables`](ds:block?id=sql-queuetables-k4w8dn2p)), and sqlb's `contrib/migrate` auto mode brings a database to them. A new table gets its own file in the same shape and one line in its owner's list. `recorder/sqlrecorder` declares its tables the same way (`table_<name>.go`, rendered by `schemadef.go`), with its own `SchemaVersion` instead of auto mode. A change raises the owner's [`Generation`](ds:block?id=sql-generation-t2v7mq4k) in the same commit (`TestGenerations` and `testdata/generations.txt` in `sqlstore/enginetest` fail otherwise), and although auto mode makes every kind of change on all three engines, a change other than an addition rebuilds the table on SQLite, so new data goes in a new table or a new column where it can; an inline `UNIQUE` added to an existing MySQL table is refused, so declare a named unique index. The numbered migrations of the releases before auto mode are frozen history in `sqlstore/legacy.go` ([`migrations`](ds:block?id=sql-store-migrations-sysbsdpd)): never edit them, since adoption checks each recorded row's checksum against them. **Names follow one convention.** A table's `Stem` is the snake_case plural of its `Type` (`run_exts` for `RunExt`; the prefix's words belong to the type); `internal/decl` names its indexes `<type>_<columns>` and its unique keys as before (`<table>_<column>_key`, the column on MySQL). `TestNamingConvention` (`sqlstore/enginetest`) checks every name and pins the list in `testdata/names.txt` (rewrite it with `WFTEST_UPDATE_NAMES=1` and review the diff). Renaming a table or index that exists in a released database is a breaking change: declare its former name (`Was`, `Index.Formerly`) so `Migrate` renames it in place, give a one-time statement that names the table its old text (`Statement.Formerly`), raise the generation, and add an upgrade fixture and test (`scripts/upgrade-fixtures`, `TestUpgrade_*`).

## Tests

A new exported function or behaviour needs a test that pins it; new logic without one does not ship. A change to a driver's semantics needs a conformance case in `workflowtest`, so every driver is held to it.

Never suppress a diagnostic to make a gate pass. No `//nolint`, no loosened assertion, no skipped test. Fix the cause, or say why the tool is wrong and leave it failing for review.

## Docs

A change to a package, task or contract updates the places that list it: the packages and commands tables in `README.md`, the driver's `doc.go`, the [`Client`](ds:block?id=client-w9gg8dzm) doc comments in `client.go`, and `CHANGELOG.md` under Unreleased.

## Commits

Describe what changed and why. The repository history is read by people deciding whether a behaviour was deliberate.

## Pitfalls

- `task test` and `task check` take minutes (the SQLite engine suite alone takes about five minutes under `-race`); run the package you touched while you work and the gate once before proposing.
- `go build` inside a folder with a main package leaves a program named after the folder; build with `go build -o /dev/null` or `go vet` instead. `.gitignore` lists every main folder, and `bin:check` fails on a compiled program that git would add.
- `task fmt` rewrites files in place; `fmt:check` only reports. A gate failure on `fmt:check` is fixed by `task fmt`, not by hand.
- `docs:snippets:sync` rewrites every block that copies a changed region, in any guide. Renaming or changing the meaning of a region another guide copies changes that guide too: grep `docs/` for `snippet: examples/<name>/` first.
- The live tasks start and remove Docker containers on fixed local ports (Redis 36379, MySQL 33072, Postgres 35432); a server already on that port makes the start fail.
- Without `testlock` on `PATH` two heavy tasks started at once on one machine run side by side and compete for CPU and the fixed container ports; start them one after the other.

## Related

- [README](README.md): what the library is and the packages and commands it ships.
- [Feature index](legacy/docs/reference/features.md): every feature with its guide and example, the repository tasks included.
- [Examples](legacy/examples/README.md): every runnable program the guides copy from.
- [Security policy](SECURITY.md): how to report a vulnerability.
