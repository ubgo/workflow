// Package sqlstore keeps runs in a SQL database: SQLite and Postgres
// through database/sql, with the app's own driver. It is a backend of the
// engine (workflow/engine): runs, their journals, limits, pauses and
// schedules live in about fifteen tables of its own, on a migration ledger
// of its own, beside any v0.2 tables in the same database, which it never
// touches.
//
// The rules of a journal (what a Put, a Reset or a Deliver does to a run)
// are written once, in journal.Store; this package keeps the runs that
// store works on in SQL rows, each change one transaction that holds the
// rows it reads. What only a database can do well is written here as
// statements: the claim of due runs through one index, lease ends and due
// times on the database's clock, and limit counters changed in the writes
// that admit a run and that stop or park it.
//
// # Drivers
//
// The module requires no database driver: the app picks one and its version.
// With modernc.org/sqlite use v1.41.0 or later. Before it, a query the app
// cancels can leave a connection of the pool reading an old snapshot of the
// file, and a run that continues on that connection may make a saved call
// again. The store never cancels its own statements on SQLite, so an older
// version is safe for it alone; an app that must stay on one gives the store
// a *sql.DB of its own. On Postgres any database/sql driver whose errors have
// a SQLState method works; github.com/jackc/pgx/v5/stdlib is the tested one.
//
// Nothing runs until asked: Open reads nothing, Migrate is the deploy's
// decision, and the store starts no goroutine.
package sqlstore
