# Migrations

The SQL driver declares its tables once and hands them to sqlb's `contrib/migrate` auto mode, which compares the declarations with the live database and makes what is missing. You apply them in one of three ways: [`Client.Migrate`](ds:block?id=sql-client-migrate-vdt8uy3d), which runs `migrate.Auto` for the SQL driver alone; your application's own `migrate.Auto` call, which takes the driver's [`Contributions`](ds:block?id=sql-client-contributions-r8n3vq6x) beside your own modules' tables; or [`sqlstore.InstallScript`](ds:block?id=sql-installscript-m3c7wq9z), which hands the DDL of an empty database to your own tool (goose, Atlas, Flyway, Liquibase, a DBA review). Either way, nothing is applied behind your back: `Start` never migrates ([`Start`](ds:block?id=sql-client-start-ab8ayzsy)).

Releases up to v0.2.7 built the same tables with numbered migrations. A database they migrated switches on the first `Migrate` of this release, with nothing run again ([Upgrading from numbered migrations](#upgrading-from-numbered-migrations)).

## Before you start

- A [SQL driver](../drivers/sqlstore.md) client, or a [UniqueStore or DebounceStore](#each-stores-owner) on its own.
- For [`WithSchema`](ds:block?id=sql-withschema-es3gsbyz), a Postgres schema that already exists: `Migrate` does not create it.

## Run the migrations

Call `Migrate` at deploy time, before `Start`. It is safe to run from every process at once: each change is applied once, with its ledger row, serialised by the engine's own lock (an advisory lock on Postgres, a named lock on MySQL, a lock table on SQLite; see [The migration lock](#the-migration-lock)), and a second call finds nothing to do ([`Migrate`](ds:block?id=sql-client-migrate-vdt8uy3d)).

<!-- snippet: examples/migrations-export/main.go#migrate -->
```go
c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
if err != nil {
	return err
}
// Run it at deploy time, before Start, from as many processes as you
// like: each change is applied once, with its ledger row, under the
// engine's lock.
if err := c.Migrate(ctx); err != nil {
	return err
}
if err := c.Migrate(ctx); err != nil { // a second call finds nothing to do
	return err
}
```

The ledger is sqlb's, a table named `<prefix>sqlb_migrations` (`wf_sqlb_migrations` by default, in the store's schema under `WithSchema`: [`MigrateConfig`](ds:block?id=sql-client-migrateconfig-p4x8tn2w), [`defaultTablePrefix`](ds:block?id=sql-defaulttableprefix-2cbmbc9h)). For each owner it records every change it applied (a table created, a column added), the data steps it ran, and the state the owner's declarations reached, keyed by owner and name. After `Migrate` on an empty database it holds, per owner:

```text
ubgo/workflow/sqlstore change x38
ubgo/workflow/sqlstore state x1
ubgo/workflow/sqlstore statement x4
ubgo/workflow/sqlstore step x1
ubgo/workflow/sqlstore/unique change x2
ubgo/workflow/sqlstore/unique state x1
...
```

[`sqlstore.MigrationOwner`](ds:block?id=sql-migrationowner-abfzxxtf) (`ubgo/workflow/sqlstore`) owns the queue's tables, so an app that keeps its own modules in a ledger of the same name never collides with them. Every owner states the [`Generation`](ds:block?id=sql-generation-t2v7mq4k) of its declarations; a release that changes a table raises it, and an older release then knows the database is newer than it ([Rolling back the code](#rolling-back-the-code)). There are no down migrations, and nothing is ever dropped.

Auto mode makes every kind of change sqlb knows on all three engines: tables, columns, indexes, defaults, nullability, types, constraints and renames (on SQLite by a table rebuild, on MySQL by `ALTER TABLE ... MODIFY COLUMN` and friends). The one difference it still refuses there is an inline `UNIQUE` key added to an existing MySQL table (`migrate.ErrNotInPhase1`); declare a named unique index instead. sqlstore's history only ever added tables, so every database a numbered release made switches on all three engines.

The deploy order for a release that changes a table:

1. Run `Migrate` with the new code (a release step, an init container, or the first process to start).
2. Then start the new workers. `Start` checks that every table it needs is readable and fails with "table ... is not readable (run Migrate, or apply InstallScript, first)" otherwise ([`checkSchema`](ds:block?id=sql-client-checkschema-5y2gj6z7)).
3. Workers of the old release that are already running are not checked again: the version check happens only in `Migrate` and `Start`. One that restarts after step 1 is refused, as [Rolling back the code](#rolling-back-the-code) explains, unless it runs with `WithNewerSchema`.

## One migrate.Auto call for the whole application

An application that declares its own tables with `contrib/migrate` passes sqlstore's contributions in its one `migrate.Auto` call, so the whole database is on one ledger and planned together. [`Client.Contributions`](ds:block?id=sql-client-contributions-r8n3vq6x) is every owner `Client.Migrate` applies; [`Client.MigrateConfig`](ds:block?id=sql-client-migrateconfig-p4x8tn2w) is the `migrate.Config` it runs with, which names the ledger, the lock every sqlstore release has taken and, in `Legacy`, the rows the numbered releases left ([`LegacyLedgers`](ds:block?id=sql-client-legacyledgers-c5w9kd3m)):

<!-- snippet: examples/migrations-export/main.go#auto -->
```go
// The application's own tables, declared once like sqlstore's.
orders := sqlb.Table{Name: "orders"}
orderID := sqlb.Col[string](orders, "id")
app := migrate.Contribution{Owner: "acme/orders", Generation: 1, Tables: []migrate.Table{
	sqlite.CreateTable(orders).Column(ddl.Column(orderID)).Clause(sqlite.PrimaryKey(orderID)),
}}

// sqlstore's config names its ledger, its lock and the rows its
// numbered releases left (Config.Legacy); the app adds its own module.
cfg := c.MigrateConfig()
res, err := migrate.Auto(ctx, db, cfg, append(c.Contributions(), app)...)
if err != nil {
	return err
}
```

Use the same contributions and config with `migrate.PlanDB`, `Check` and `Inspect`, or with the embedded `contrib/migrate` command line, so they plan exactly as the start does. A store that `Client.Migrate` does not apply (the outbox, `AggregateStore`, `LineageStore`, `DisableStore`) adds its own `Contribution()` to the list and its `LegacyLedger()` to `cfg.Legacy`.

**The application's own ledger.** An application that keeps one ledger for every module and library (say `sqlb_migrations`) runs `Auto` with that ledger, not `<prefix>sqlb_migrations`. Give the client [`WithMigrationLedger`](ds:block?id=sql-withmigrationledger-k7q2xv9m) with the same table, so `MigrationStatus`, `MigrateConfig` and `Start`'s check for a database a newer release migrated read the rows that run writes; without it they read `<prefix>sqlb_migrations`, which nobody writes, and never see a newer release. An application none of whose databases ever ran a numbered release passes no `Legacy` entry and sets `Config.NoHistory` (`contrib/migrate` v0.1.21), so the store's `IsMigration` backfills are accepted and run once on the fresh database, and no `<prefix>migrations` table is made (`TestMigrationLedgerOfTheApplication`).

## Each store's owner

The stores that apps use without the queue are owners of their own, in the same ledger and under the same lock:

| Store | Owner constant | Applied by |
|---|---|---|
| The queue | `sqlstore.MigrationOwner` | `Client.Migrate` |
| `UniqueStore` (durable unique jobs) | `sqlstore.UniqueMigrationOwner` | `Client.Migrate` or `UniqueStore.Migrate` |
| `DebounceStore` (durable debounce) | `sqlstore.DebounceMigrationOwner` | `Client.Migrate` or `DebounceStore.Migrate` |
| `OutputStore` (captured step output) | `sqlstore.OutputMigrationOwner` (`ubgo/workflow/sqlstore/output`) | `Client.Migrate` or `OutputStore.Migrate` |
| `JournalStore` (memoised results; `PromiseStore` shares its table: [`PromiseStore.Migrate`](ds:block?id=sql-promisestore-migrate-vbtntpgy)) | `sqlstore.JournalMigrationOwner` | `Client.Migrate` or `JournalStore.Migrate` |
| `BucketStore` (upstream limits) | `sqlstore.BucketMigrationOwner` | `Client.Migrate` or `BucketStore.Migrate` |
| `DataStore` (run, folder and global data) | `sqlstore.DataMigrationOwner` | `Client.Migrate` or `DataStore.Migrate` |
| `Inbox` (consumer inbox) | `sqlstore.InboxMigrationOwner` | `Client.Migrate` or `Inbox.Migrate` |
| The transactional outbox | `outbox.MigrationOwner` (`ubgo/workflow/sqlstore/outbox`) | `Outbox.Migrate` only |
| `AggregateStore` (aggregated jobs) | `sqlstore.AggregateMigrationOwner` | `AggregateStore.Migrate` only |
| `DisableStore` (endpoint switches for `AutoDisable`) | `sqlstore.DisableMigrationOwner` | `DisableStore.Migrate` only |
| `LineageStore` (dataset lineage) | `sqlstore.LineageMigrationOwner` | `LineageStore.Migrate` only |

`Client.Migrate` applies the first eight, a set fixed at v0.2.0. The others migrate only through their own `Migrate` (or your `migrate.Auto` call with their `Contribution`), and so will every store added later: upgrading the library never makes `Client.Migrate` create tables your app did not ask for. Each store's `Migrate` takes the same ledger lock, so all are safe from every process at start-up. A store built on its own migrates only its own tables, which is how an app running on Hatchet gets durable unique jobs from its database:

<!-- snippet: examples/migrations-export/main.go#unique -->
```go
locks, err := sqlstore.NewUniqueStore(db, sqlb.SQLiteDialect{})
if err != nil {
	return err
}
if err := locks.Migrate(ctx); err != nil { // its own owner: only the lock tables
	return err
}
```

The ledger then holds the unique store's rows only.

Under the default table prefix and no schema the owners are the names above. Under another prefix or `WithSchema` each ends in `@<prefix>` or `@<schema>.<prefix>`, so two sqlstore instances in one ledger keep separate rows:

<!-- snippet: examples/migrations-export/main.go#owners -->
```go
c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
if err != nil {
	return err
}
box, err := outbox.New(db, sqlb.SQLiteDialect{})
if err != nil {
	return err
}
fmt.Println("owners Client.Migrate applies:")
for _, ct := range c.Contributions() {
	fmt.Printf("  %s, tables: %d\n", ct.Owner, len(ct.Tables)) // the ledger keys every row by its owner
}
fmt.Printf("Outbox.Migrate applies %s\n", box.Contribution().Owner)
```

## The migration lock

Every run takes one lock per table prefix, the one every release has taken, named `<prefix>migrate` (`<schema>.<prefix>migrate` under `WithSchema`), so a store's `Migrate`, `Client.Migrate` and the outbox's `Migrate` on one prefix exclude each other ([`MigrateConfig`](ds:block?id=sql-client-migrateconfig-p4x8tn2w)). On Postgres it is an advisory lock and on SQLite the table `<prefix>migrate_lock`, both the database's own. On MySQL a `GET_LOCK` name belongs to the server, not to a database, so the lock is that name qualified by the connection's database (sqlb's `MySQLNamedLock.PerDatabase`), and two applications on one MySQL server, each in a database of its own, never wait on each other's migrations.

Releases up to v0.2.8 took the MySQL name unqualified, server-wide. So that a worker of such a release, starting during a rolling deploy, still waits for this one and this one for it (on a fresh database both would create the same tables), every run also takes that old name, as the `Lock` of each [`LegacyLedgers`](ds:block?id=sql-client-legacyledgers-c5w9kd3m) entry. While it does, two databases on one server still meet on it, and a run waits for a run in another database. Once no release before this one can start against any database of the server, give [`WithoutLegacyMigrationLock`](ds:block?id=sql-withoutlegacymigrationlock-hswjhfux) (and the outbox's [`outbox.WithoutLegacyMigrationLock`](ds:block?id=outbox-withoutlegacymigrationlock-f9nn2tkb)) and only the per-database lock is taken:

```go
c, err := sqlstore.New(db, sqlb.MySQLDialect{}, sqlstore.WithoutLegacyMigrationLock())
```

On Postgres and SQLite the old lock is the one the ledger takes, so the option changes nothing there. An application that puts `LegacyLedgers` in its own `Config.Legacy` gets the same: its run takes its own ledger's lock and the old `<prefix>migrate` with it, and none once the option is given.

## Upgrading from numbered migrations

Releases up to v0.2.7 applied numbered migrations (`001_initial` to `015_run_scopes`, each store's `001_…`) and recorded them in `<prefix>migrations`. This release keeps those scripts as history only, in `sqlstore/legacy.go`, for [`LegacyLedgers`](ds:block?id=sql-client-legacyledgers-c5w9kd3m) and declares the tables they made. Its first `Migrate` on such a database:

1. copies each numbered row from `<prefix>migrations` into the new ledger as a baseline row, after checking its checksum against the script that release ran (a changed one refuses that owner with `migrate.ErrChecksumMismatch`, nothing of it adopted);
2. compares the tables with the declarations, which match but for their names, so the only change is the rename in place to the convention's names ([Table and index names](#table-and-index-names));
3. records the data work the numbered migrations did as done: the run_ext, run_info and schedule_last backfills of `003`, `008` and `006` and the discarded status of `004` are each that migration's work (`migrate.Once(...).IsMigration`), so they are recorded without running where the migration ran, and run where the database is older than it. The label index backfill of `005` ([`Client.IndexLabels`](ds:block?id=sql-client-indexlabels-ccg4tdkz)) is a Go step and runs once over the runs past its watermark.

On a database a numbered release migrated, `<prefix>migrations` is only read. A worker of a numbered release cannot run beside this one, since this release renames the tables it reads ([Table and index names](#table-and-index-names)): stop the old workers before the first `Migrate`. On a database this release made, or brought forward from an earlier numbered release, every `Migrate` writes there each numbered migration it lacks, as those releases recorded it, creating the table when it is not there (sqlb's `LegacyLedger.Complete`), so a numbered release started afterwards, a rollback, finds every migration done and runs none of them again, its backfills included. Not under `WithSchema`: the numbered releases found that ledger on the search path, where the role that migrates a schema need hold no rights, so there a numbered release started afterwards runs its migrations again, every one guarded, changing nothing. Either way, the new release also takes the migration lock the old one took, `<prefix>migrate` ([The migration lock](#the-migration-lock)). A database at any numbered release switches directly, without first running the last numbered release. A numbered row this code does not know (a numbered migration from elsewhere under sqlstore's owner) is refused as a newer release's, with `ErrSchemaTooNew`.

## Table and index names

Every table, index and unique key follows one naming convention, so each name is predictable from its table's type and its columns. The prefix's words are part of the type: `wf_runs` is the table of `WfRun`, `wf_run_exts` of `WfRunExt`. A table is the snake_case plural of its type; an index is the type in lower case and its columns (`wfrun_status_workflow`, `wfrunext_queue`); a one-column unique key is `<table>_<column>_key` on Postgres and SQLite (`wf_runs_id_key`) and the column's name on MySQL; a unique key of several columns is named as an index (`wfrun_workflow_idem_active`). [Names and labels](../reference/names.md#tables) lists every table.

Releases up to sqlstore v0.2.13 named 26 tables in the singular or after a word (`wf_run_ext`, `wf_debounce`, `wf_outbox`, `wf_lineage`) and their indexes `<prefix><table>_<suffix>` (`wf_runs_status`). The first `Migrate` of this release renames each in place, rows and all, with sqlb's rename hints: the tables, their indexes and unique keys, and on Postgres the primary key, the NOT NULL constraints (Postgres 18) and the sequences of the serial keys named after the table. Nothing is dropped or created again, and a second `Migrate` finds nothing to do. Every owner's generation becomes 2. On a database a numbered release made, the adoption and the renames happen in the same run.

A rename is breaking: a release before this one refuses a renamed database with `ErrSchemaTooNew` (a numbered release fails at `Start` on the tables it can no longer find), and [`WithNewerSchema`](ds:block?id=sql-withnewerschema-ynj789gm) does not change that. So for this upgrade:

- stop every worker of the older release before the first `Migrate` of this one, and do not go back to it afterwards without a restore;
- on Postgres, run that first `Migrate` as the role that owns the tables: renaming a table takes its owner, so a role that may only read and write the rows (one that adopted tables an administrator made, under `WithSchema` say) fails with `must be owner of table`; once renamed, such a role migrates as before;
- triggers made with [`outbox.ChangeTrigger`](../reliability/change-triggers.md) name the outbox table in their body: on Postgres and MySQL re-create them with this release's statements after the upgrade (SQLite rewrites them with the rename);
- SQL of your own that names a table or an index (a report, a grant, an index hint) takes the new name;
- `recorder/sqlrecorder` moves to `SchemaVersion` 2 the same way on its next `Migrate`: `<prefix>schema` becomes `<prefix>schemas`, `<prefix>archive` becomes `<prefix>archives`, and its indexes take the convention's names.

## Rolling back the code

A database that a newer release migrated is refused, not overwritten: older code could write rows the new schema does not expect. `Migrate` and `Start` both return an error matching [`sqlstore.ErrSchemaTooNew`](ds:block?id=sql-errschematoonew-ry9z2uyp); it is a [`sqlstore.SchemaTooNewError`](ds:block?id=sql-schematoonewerror-uzbczmue) pointer whose `Unknown` names what the newer release recorded (a generation, or a numbered migration this code does not know), and whose `Unwrap` is sqlb's `migrate.ErrNewerDatabase` or `migrate.ErrUnknownMigration`. Nothing is changed.

<!-- snippet: examples/migrations-export/main.go#too-new -->
```go
err = c.Migrate(ctx)
if tooNew, ok := errors.AsType[*sqlstore.SchemaTooNewError](err); ok {
	// The code is older than the schema: deploy the newer release again
	// rather than run this one. Nothing was changed.
	fmt.Println("refused, the database has:", tooNew.Unknown)
}
```

The check is per owner: a store's change only counts against code that knows that store's owner. Another store's is named with its owner's last path element, such as `unique/generation 3`. So a rollback is a roll forward: fix the newer release and deploy it again.

### Going back after a failed upgrade

Some platforms upgrade a service and move it back to the previous version by themselves when the new one fails its check. By then the new version's `Migrate` has run, and the previous version refuses the database as above, so going back would need a restore that loses everything written since. sqlstore's changes only add (tables, columns with defaults, indexes), so the previous version can run on that schema. Give it [`WithNewerSchema`](ds:block?id=sql-withnewerschema-ynj789gm), in the release you may go back to:

```go
c, err := sqlstore.New(db, sqlb.PostgresDialect{}, sqlstore.WithNewerSchema())
st, err := c.MigrationStatus(ctx) // st.UnknownNames(): what the newer release recorded
err = c.Migrate(ctx)              // applies nothing to an owner the database is newer for, returns nil
err = c.Start(ctx)                // starts
```

With the option, `Migrate` runs auto mode under `migrate.NewerRefuseBreaking`: it changes nothing for an owner the database is newer for, runs none of its data steps, and returns nil, and `Start` starts. A newer release that recorded a breaking change (a rename, a drop) is still refused: the error is a `SchemaTooNewError` whose `Missing` names it. A database that is not newer is migrated as without the option. [`Client.MigrationStatus`](ds:block?id=sql-client-migrationstatus-vrppc2d3) compares the database with the code without changing anything (no lock, no table created), for a health check or a log line that says what the newer release added. Without the option nothing changes: a newer schema is refused.

## Ship the SQL through your own tool

When DDL goes through goose, Atlas, Flyway, Liquibase or a DBA review, or the app's database user has no DDL rights, take the DDL of an empty database from [`InstallScript(dialect, opts...)`](ds:block?id=sql-installscript-m3c7wq9z): every table `Client.Migrate` creates, rendered from the declarations by `migrate.Install`, with table names resolved for the `WithTablePrefix` and `WithSchema` options you pass (others are ignored). Pass the same table options the app gives `New`. The outbox has its own [`outbox.InstallScript`](ds:block?id=outbox-installscript-b8n2kt4r).

<!-- snippet: examples/migrations-export/main.go#export -->
```go
script, err := sqlstore.InstallScript(sqlb.PostgresDialect{},
	sqlstore.WithTablePrefix("jobs_"), // the same table options the app's New gets
)
if err != nil {
	return err
}
if err := os.MkdirAll(dir, 0o755); err != nil { // rwxr-xr-x: anyone may read the script
	return err
}
var body strings.Builder
for _, st := range script {
	body.WriteString(st.SQL + ";\n\n")
}
if err := os.WriteFile(filepath.Join(dir, "sqlstore_install.sql"), []byte(body.String()), 0o644); err != nil { // rw-r--r--
	return err
}
```

`Start` checks the tables, not the ledger ([`checkSchema`](ds:block?id=sql-client-checkschema-5y2gj6z7)), so a schema applied this way starts without `Migrate`:

<!-- snippet: examples/migrations-export/main.go#apply -->
```go
script, err := sqlstore.InstallScript(sqlb.SQLiteDialect{})
if err != nil {
	return err
}
for _, st := range script {
	if _, err := db.ExecContext(ctx, st.SQL); err != nil {
		return err
	}
}
// Start checks that the tables are readable, not the ledger, so a client
// starts on a schema applied this way without calling Migrate.
c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
if err != nil {
	return err
}
if err := c.Register(workflow.Workflow{Name: "noop", Steps: []workflow.Step{{Name: "only", Run: func(_ context.Context, in []byte) ([]byte, error) { return in, nil }}}}); err != nil {
	return err
}
if err := c.Start(ctx); err != nil {
	return err
}
c.Stop()
```

`Migrate` is still safe on such a database later: it finds the tables equal to the declarations and only records them. For a database that already exists, the change a new release needs is `migrate.PlanDB(ctx, db, c.MigrateConfig(), c.Contributions()...)`, whose `Changes.SQL()` is the plan as SQL, or the `sql` command of the `contrib/migrate` command line.

## Table names and schemas

[`WithTablePrefix(p)`](ds:block?id=sql-withtableprefix-27tumk8t) starts every table name (default `wf_`, [`defaultTablePrefix`](ds:block?id=sql-defaulttableprefix-2cbmbc9h)), so two independent queues can share one database, each with its own ledger, `<prefix>sqlb_migrations`, and its own lock. It must match `^[a-z][a-z0-9_]{0,30}$` ([`prefixPattern`](ds:block?id=sql-prefixpattern-yghnagrg)); `New` refuses anything else ([`build`](ds:block?id=sql-build-8nb2xeb9)).

[`WithSchema(name)`](ds:block?id=sql-withschema-es3gsbyz) puts every table in a Postgres schema of its own (`"jobs"."wf_runs"`), for apps that keep queue tables apart for grants, backup or ownership, or one schema per tenant, without changing the pool's `search_path`. The schema must exist. The ledger lives in that schema too, as `"jobs"."<prefix>sqlb_migrations"`, beside the tables, so the role that runs `Migrate` needs `CREATE` on that schema only and nothing on the `search_path`, and each schema keeps its own history; its rows are owned as `<owner>@<schema>.<prefix>`, so they stay apart in an app's own ledger too. A database a numbered release migrated under `WithSchema` has its old ledger, `<prefix>migrations`, on the `search_path`: the first `Migrate` reads it there (`SELECT` is enough) and copies its rows into the schema's ledger. `New` refuses `WithSchema` on SQLite, which has no schemas, and on MySQL, whose schema is the database ([`build`](ds:block?id=sql-build-8nb2xeb9)): point the pool at that database instead.

<!-- snippet: examples/migrations-export/main.go#schema -->
```go
script, err := sqlstore.InstallScript(sqlb.PostgresDialect{},
	sqlstore.WithTablePrefix("wf_"),
	sqlstore.WithSchema("jobs"), // the schema must exist; Migrate does not create it
)
if err != nil {
	return err
}
fmt.Println("postgres:", firstLine(script[0].SQL))

_, err = sqlstore.InstallScript(sqlb.SQLiteDialect{}, sqlstore.WithSchema("jobs"))
fmt.Println("sqlite:", err)
```

## Try it

```sh
cd examples
go run ./migrations-export
```

The output is in the example's [README](../../examples/migrations-export/README.md). The program stands in for a newer release by inserting the queue's state row one generation past this release's into the ledger.

## Pitfalls

- `Start` never migrates. Forgetting `Migrate` (or the new DDL) after an upgrade fails `Start` on the missing table ([`checkSchema`](ds:block?id=sql-client-checkschema-5y2gj6z7)).
- Never edit the numbered scripts in `legacy.go`: adoption checks every recorded row against them and refuses a database whose checksum no longer matches.
- A change other than an addition rewrites rows on SQLite (a table rebuild) and can take long locks on MySQL; on a large table prefer adding a table or a column, as every sqlstore release so far has, and never add an inline `UNIQUE` key to an existing MySQL table (refused): declare a named unique index.
- Under `WithSchema` the ledger is in that schema beside the tables. A database a numbered release migrated also has the old `<prefix>migrations` on the `search_path`: the role that runs the switching `Migrate` must be able to read it, and a numbered release you may still roll back to keeps writing there.
- Restarting a worker of the old release after the new `Migrate` fails with [`ErrSchemaTooNew`](ds:block?id=sql-errschematoonew-ry9z2uyp), unless that release runs with `WithNewerSchema` ([Going back after a failed upgrade](#going-back-after-a-failed-upgrade)).
- The label index cannot be filled in SQL, since the labels are JSON decoded in Go. `Migrate` runs the backfill ([`Client.IndexLabels`](ds:block?id=sql-client-indexlabels-ccg4tdkz)) as a step; with your own tool, call `IndexLabels` once after applying the DDL to a database that holds runs, or label searches miss them ([Search by label](../jobs/manage-runs.md#the-label-index-on-the-sql-driver)).

## Related

- [The SQL driver](../drivers/sqlstore.md)
- [Deploy workers](deploy.md)
- [Unique jobs](../reliability/unique-jobs.md#a-store-shared-by-every-process), [Debounce](../reliability/debounce.md#a-store-shared-by-every-process), [Outbox](../reliability/outbox.md)
- sqlb's guide to auto mode: the `contrib/migrate` README, and its page on moving from numbered migrations
- Example: [migrations-export](../../examples/migrations-export/)
