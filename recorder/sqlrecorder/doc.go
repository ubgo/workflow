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
// recorder.MergeRun or recorder.MergeCall and writes it back, and starts again
// after a failure and a short random pause, so two writers that both create
// one run end with one row. A write ends after WithWriteTimeout (30 s by
// default) instead of holding up its caller, which at shutdown is the app.
//
// The store sets what each of its transactions needs and puts the connection
// back as the app had it, so it asks for no setting of the database or the
// DSN: READ COMMITTED on Postgres and MySQL, a transaction that takes the
// write lock at its start on SQLite, and short waits for locks on all three.
// A MySQL server that keeps a binary log needs its default row format for
// READ COMMITTED.
//
// Migrate may be called by every replica as it starts: it takes no lock when
// nothing is missing, and else they take turns.
//
// A name a caller chose (a run's source, its flow, a signal's name) never
// keeps a run out of the history: one past KeyLimit bytes, or that is not
// UTF-8 text without NUL, is kept cleaned and cut, with a hash of the original
// at its end, and a filter for the original finds it.
//
// Tables an earlier development build of v0.3 wrote still work, but runs it
// recorded may show a signal twice and keep the bodies of child ends: drop the
// four tables and Migrate again to have the Reconciler copy what the engine holds.
//
// On SQLite, writers take turns. Give the database a busy timeout for the
// reads: with modernc.org/sqlite, "?_pragma=busy_timeout(10000)". With
// modernc.org/sqlite use v1.46.1 or later. Before it, a COMMIT refused because
// a reader outlasted busy_timeout (in any journal mode but WAL) leaves its
// connection inside the transaction, and the database locked. Before v1.40.1
// a query whose ctx ends can also leave its statement open, and with it a lock.
package sqlrecorder
