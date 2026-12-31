// Package sqlrecorder is a recorder.Store in a SQL database, on database/sql:
// SQLite, Postgres and MySQL 8, chosen by a Dialect. The app opens the
// database with its own driver; this module imports none.
//
//	store, err := sqlrecorder.New(db, sqlrecorder.Postgres)
//	err = store.Migrate(ctx) // once; or run store.Schema() in your pipeline
//	rec, err := recorder.New(store)
//
// Its tables, under a prefix (WithPrefix, "recorder_" by default), are runs, calls and
// labels (for label filters), and for WithArchiveTable archive, archive_calls and
// archive_left (runs whose archived calls are still to be deleted from calls). Every write is
// one transaction that reads the row under a lock, merges it with
// recorder.MergeRun or recorder.MergeCall and writes it back, and starts again
// after a failure and a short random pause, so two writers that both create
// one run end with one row.
//
// # What it promises
//
//   - A call returns within 3 seconds of the end of its ctx; on SQLite a
//     statement under way is finished first. Once Retention.Archive took a
//     batch, though, Prune goes on deleting it for at most one write timeout;
//     what is left then is handed over again by the next prune.
//   - PutRun, PutCalls, and each transaction of a Prune, end within
//     WithWriteTimeout (30 s by default) and 3 seconds, whatever holds them up.
//     A Prune works on a run in one transaction, in one more before it to read
//     the run for Retention.Archive, and in one for each 5000 calls it drops,
//     or part of a big run it moves to the archive table. Migrate, and a call
//     that only reads, have the ctx alone.
//   - Once a call returned, no session of the store waits for a lock, or
//     holds one while it does nothing, for longer than 3 seconds, while the
//     network lives. MySQL finishes a statement that was at work, not
//     waiting, when its caller left. On a network that died, the database
//     lets go 10 seconds after it last heard from the client, whether it
//     waits for a statement or is sending an answer: Postgres 12 or later on
//     Linux over TCP, and MySQL. An older Postgres, one on another system,
//     and a pooler or proxy that stays connected in the client's place, let
//     go when their own settings say. A statement of 1 MiB or more may
//     take longer to send than that: while one is sent, the
//     database waits for the write timeout (one hour without one).
//   - A connection goes back to the pool with the app's own settings and no
//     transaction, or is closed. The store asks for no setting of the
//     database or the DSN: any isolation level, any character set of a MySQL
//     database, autocommit=0 on MySQL, a pool
//     of one connection and a short statement_timeout on Postgres are fine. A
//     driver's own read timeout under 2 seconds is not: it cuts a wait for a
//     lock, which then counts as a failure.
//   - A Prune deletes only what it read under the run's lock. No run, and no
//     call it still has, is deleted that was not archived, when an archive
//     was asked for, and the archive table holds each run once. Calls that
//     the retention's Calls age drops before their run is due are not
//     archived, nor are those of a run that never got a row (OrphanAge). A
//     run that cannot be archived or deleted, or that got a call meanwhile,
//     stays; the error of every Prune names such runs, up to ten, and counts
//     the rest, and the runs behind them are pruned. An error of
//     Retention.Archive itself ends the prune and deletes nothing of that
//     batch.
//   - A run of any size gets into the archive table, in parts
//     (WithArchiveTable). Whenever the prune dies, a reader finds the run
//     whole in the history or whole in the archive, and the next prune goes
//     on with it. Without that table, or with a Retention.Archive, a run
//     that is too big for one write timeout is not lost, and never pruned
//     either, until WithWriteTimeout gives more time. The error names the
//     option.
//   - Any number of replicas may call Migrate as they start, beside writers.
//     With nothing missing it locks no table; else they take turns, and a
//     change waits a second at a time, letting others pass.
//
// A MySQL server that keeps a binary log needs its default row format, since
// the store writes under READ COMMITTED.
//
// # Names and older tables
//
// A name a caller chose (a run's source, its flow, a signal's name) never
// keeps a run out of the history: one past KeyLimit bytes, or that is not
// UTF-8 text without NUL, is kept cleaned and cut, with a hash of the original
// at its end, and a filter for the original finds it.
//
// Tables an earlier development build of v0.3 wrote still work, but runs it
// recorded may show a signal twice and keep the bodies of child ends: drop the
// tables and Migrate again to have the Reconciler copy what the engine holds.
//
// On SQLite, writers take turns. Give the database a busy timeout for the
// reads: with modernc.org/sqlite, "?_pragma=busy_timeout(10000)". With
// modernc.org/sqlite use v1.46.1 or later. Before it, a COMMIT refused because
// a reader outlasted busy_timeout (in any journal mode but WAL) leaves its
// connection inside the transaction, and the database locked. Before v1.40.1
// a query whose ctx ends can also leave its statement open, and with it a lock.
package sqlrecorder
