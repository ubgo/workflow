# upgrade-fixtures

Writes the databases the upgrade tests start from: what a released `sqlstore` (its queue, every store, the outbox) and `recorder/sqlrecorder` (with its archive table) leave on Postgres, MySQL and SQLite, plain and under the `t_` prefix, holding rows written through that release's API. `sqlstore/enginetest`'s `TestUpgrade_ThePreviousReleaseIsRenamedInPlace` loads each one, runs this repository's `Migrate`, and checks that the database then reads exactly as a fresh install, rows intact.

It is a module of its own, never released and not in `go.work`: `go.mod` requires the published release (now `sqlstore` v0.2.12, `recorder/sqlrecorder` v0.2.5), never this repository's code, so the fixture is what that release really made.

```sh
task upgrade:fixtures -- v0.2.12
# or
scripts/upgrade-fixtures/make.sh v0.2.12
```

`make.sh` starts a throwaway Postgres 17 and MySQL 8.4 in Docker on free local ports, runs `main.go` on each engine plain and prefixed, and writes `sqlstore/enginetest/testdata/upgrade/<release>/`:

| File | What |
|---|---|
| `postgres-plain.sql.gz`, `postgres-t.sql.gz` | `pg_dump --inserts --no-owner --no-privileges` of Postgres 17, which 17 and 18 both load; without the `search_path` line and the `\restrict` lines, which only `psql` reads |
| `mysql-plain.sql.gz`, `mysql-t.sql.gz` | `mysqldump` of MySQL 8.4 |
| `sqlite-plain.db.gz`, `sqlite-t.db.gz` | the SQLite database file |

The containers and the scratch folder are removed at exit, pass or fail. To start the tests from a newer release, raise the versions in `go.mod`, run the script with that release's tag, and point `upgradeRelease` in `sqlstore/enginetest/upgrade_test.go` at the new folder.
