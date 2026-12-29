// Package sqlrecorder is a recorder.Store in a SQL database, on database/sql:
// SQLite, Postgres and MySQL 8, chosen by a Dialect. The app opens the
// database with its own driver; this module imports none.
//
//	store, err := sqlrecorder.New(db, sqlrecorder.Postgres)
//	err = store.Migrate(ctx) // once; or run store.Schema() in your pipeline
//	rec, err := recorder.New(store)
//
// Four tables, under a prefix (WithPrefix, "recorder_" by default): runs, calls,
// labels (for label filters) and archive (WithArchiveTable). Every write is
// one transaction that reads the row under a lock, merges it with
// recorder.MergeRun or recorder.MergeCall and writes it back, tried again
// after a failure and a short random pause (WithRetries), so two writers that
// both create one run end with one row. On SQLite, writers take turns: open
// the database with immediate transactions and a busy timeout (with
// modernc.org/sqlite, "?_txlock=immediate&_pragma=busy_timeout(10000)"), or
// with one connection; otherwise racing writers get SQLITE_BUSY and lean on
// the retries.
package sqlrecorder
