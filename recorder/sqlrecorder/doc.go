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
// both create one run end with one row. Write transactions are READ COMMITTED
// on Postgres and MySQL whatever the database's default is; a MySQL server
// that keeps a binary log needs its default row format for that.
//
// A write that makes no progress for WithWriteTimeout (30 s by default) fails
// instead of holding up its caller, which at shutdown is the app. MySQL does
// not notice that a client gave up while its session waits for a lock, and
// waits on, holding its rows, for innodb_lock_wait_timeout, 50 s by default:
// set it below the write timeout in the DSN ("innodb_lock_wait_timeout=20").
//
// Migrate may be called by every replica as it starts: it takes no lock when
// nothing is missing, and else they take turns under one of the database. A name a caller chose (a run's source, its flow, a
// signal's name) never keeps a run out of the history: one past KeyLimit
// bytes, or that is not UTF-8 text without NUL, is kept cleaned and cut, with
// a hash of the original at its end, and a filter for the original finds it.
//
// Tables an earlier development build of v0.3 wrote still work, but runs it
// recorded may show a signal twice and keep the bodies of child ends: drop the
// four tables and Migrate again to have the Reconciler copy what the engine holds.
//
// On SQLite, writers take turns: open
// the database with immediate transactions and a busy timeout (with
// modernc.org/sqlite, "?_txlock=immediate&_pragma=busy_timeout(10000)"), or
// with one connection; otherwise racing writers get SQLITE_BUSY and lean on
// the retries. With modernc.org/sqlite use v1.42.2 or later: before, a query
// whose ctx ends can leave its statement open, and the database locked, or
// break off another query.
package sqlrecorder
