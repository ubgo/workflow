# migrations-export

How the SQL driver's schema reaches a database. sqlstore declares its tables once and hands them to contrib/migrate's auto mode: `Migrate` brings the database to them under a ledger and the engine's lock, and is safe to call twice; an application that declares its own tables passes sqlstore's `Contributions` in its one `migrate.Auto` call, with `MigrateConfig`; and `InstallScript` hands the DDL of an empty database to a tool of your own: the program writes it to a `.sql` file, the way a team on goose, Atlas, Flyway or a DBA review would, then applies it with plain `Exec` calls and starts a client that never ran `Migrate`.

It also migrates a `UniqueStore` on its own (only the lock tables), lists the owners `Client.Migrate` applies and the outbox's, shows that `Migrate` and `Start` refuse a database a newer release migrated (`ErrSchemaTooNew`), and shows `WithSchema`: schema-qualified DDL on Postgres, refused on SQLite.

```sh
cd examples
go run ./migrations-export
```

```text
ledger after Migrate:
  ubgo/workflow/sqlstore baseline x15
  ubgo/workflow/sqlstore change x38
  ubgo/workflow/sqlstore state x1
  ubgo/workflow/sqlstore statement x4
  ubgo/workflow/sqlstore step x1
  ubgo/workflow/sqlstore/bucket baseline x1
  ubgo/workflow/sqlstore/bucket change x1
  ubgo/workflow/sqlstore/bucket state x1
  ubgo/workflow/sqlstore/data baseline x1
  ubgo/workflow/sqlstore/data change x1
  ubgo/workflow/sqlstore/data state x1
  ubgo/workflow/sqlstore/debounce baseline x1
  ubgo/workflow/sqlstore/debounce change x1
  ubgo/workflow/sqlstore/debounce state x1
  ubgo/workflow/sqlstore/inbox baseline x1
  ubgo/workflow/sqlstore/inbox change x1
  ubgo/workflow/sqlstore/inbox state x1
  ubgo/workflow/sqlstore/journal baseline x1
  ubgo/workflow/sqlstore/journal change x1
  ubgo/workflow/sqlstore/journal state x1
  ubgo/workflow/sqlstore/output baseline x1
  ubgo/workflow/sqlstore/output change x1
  ubgo/workflow/sqlstore/output state x1
  ubgo/workflow/sqlstore/unique baseline x2
  ubgo/workflow/sqlstore/unique change x2
  ubgo/workflow/sqlstore/unique state x1
one Auto call: 52 changes, 9 owners
wrote sqlstore_install.sql: 68 statements
started on a schema applied without Migrate
ledger after UniqueStore.Migrate:
  ubgo/workflow/sqlstore/unique baseline x2
  ubgo/workflow/sqlstore/unique change x2
  ubgo/workflow/sqlstore/unique state x1
owners Client.Migrate applies:
  ubgo/workflow/sqlstore, tables: 38
  ubgo/workflow/sqlstore/unique, tables: 2
  ubgo/workflow/sqlstore/debounce, tables: 1
  ubgo/workflow/sqlstore/output, tables: 1
  ubgo/workflow/sqlstore/journal, tables: 1
  ubgo/workflow/sqlstore/bucket, tables: 1
  ubgo/workflow/sqlstore/data, tables: 1
  ubgo/workflow/sqlstore/inbox, tables: 1
Outbox.Migrate applies ubgo/workflow/sqlstore/outbox
refused, the database has: [generation 3]
Start refused too: sqlstore: the database schema is newer than this code
postgres: CREATE TABLE "jobs"."wf_attempt_err_nodes" ("run_id" VARCHAR(64) NOT NULL, "step" VARCHAR(191) NOT NULL, "attempt" BIGINT NOT NULL, "node" VARCHAR(191) NOT NULL, PRIMARY KEY ("run_id", "step", "attempt"))
sqlite: workflow: WithSchema on sqlite unsupported by this driver: only Postgres has schemas inside a database; on MySQL point the pool at the database
```

Everything runs on SQLite files in a temporary directory; the Postgres DDL is only generated, never applied, so no server is needed. The "newer release" is simulated by inserting the queue's state row one generation past this release's (3) into the ledger, as a newer release's `Migrate` would.

`main_test.go` runs the program and checks every line. The guide [docs/operations/migrations.md](../../docs/operations/migrations.md) copies its code from the regions marked `snippet:`.
