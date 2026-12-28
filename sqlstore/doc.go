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
// times on the database's clock, and limit counters changed in the claim
// and settle statements.
//
// Nothing runs until asked: Open reads nothing, Migrate is the deploy's
// decision, and the store starts no goroutine.
package sqlstore
