// Package sqlstore keeps runs in a SQL database: SQLite for an app on one
// machine, Postgres for an app on several. Use it when runs must outlive the
// process, when more than one process works on them, or when a run must start in
// the same transaction as the app's own writes. For tests, and for work that may
// be lost, package memory is enough.
//
// # Setting it up
//
// The app opens its database as it always does. Open puts a store on it, Migrate
// makes the tables, and Backend is what an engine runs on:
//
//	db, err := sql.Open("sqlite", "shop.db?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
//	// ...
//	store, err := sqlstore.Open(db, sqlite.Dialect{}) // pg.Dialect{} for Postgres
//	// ...
//	err = store.Migrate(ctx)
//	// ...
//	eng := engine.New(store.Backend())
//
// The dialects are github.com/ubgo/sqlb/sqlite and github.com/ubgo/sqlb/pg.
//
// Call Migrate once in each deploy, before the new workers start. It makes about
// fifteen tables whose names begin with DefaultTablePrefix, changes nothing the
// second time, and may be called by several processes at once. Nothing else
// migrates, and Open reads nothing. An app that already has a migrate.Auto call
// adds the Contribution to it instead.
//
// A worker is the engine's: eng.Worker, Register, Start. Any number of processes
// may work on one database. Each run is worked on by one of them, under a lease,
// and a run whose process dies is taken over when its lease ends.
//
// # A run in the app's own transaction
//
// A flow started on eng.Tx(tx) is written with the app's own rows: it exists when
// tx commits, and never when it rolls back. The app begins and commits tx on the
// store's database. That may be a *sql.DB of its own, such as a second one on the same
// SQLite file with _txlock=immediate, but for a database in memory:
//
//	tx, err := db.BeginTx(ctx, nil)
//	// ... the app's own writes on tx ...
//	run, err := shipOrder.Start(ctx, eng.Tx(tx), order)
//	err = tx.Commit()
//	eng.Wake() // the workers of this process look now, not at their next poll
//
// On SQLite, let such a transaction write before it reads. One that reads first fails
// at its first write with "database is locked", at once and whatever the busy timeout,
// when somebody else is writing or has written since that read. If it must read first,
// open the database with _txlock=immediate as well (modernc.org/sqlite and
// mattn/go-sqlite3 know it). Each transaction then waits for the write lock when it
// begins, also the short ones in which the store only reads.
//
// Commit soon: other writes to the store may wait for this one. When the runs live
// in another database than the app's rows, package outbox does the same job, and
// package pgxtx is for an app whose transactions are pgx ones.
//
// # Drivers
//
// The module brings no driver: the app picks one, and its version.
//
//   - Postgres: any database/sql driver whose errors have a SQLState method;
//     github.com/jackc/pgx/v5/stdlib is the tested one, on Postgres 18. Allow as
//     many idle connections as open ones (SetMaxIdleConns), or most statements
//     log in first. An app's transaction that starts a run must be read
//     committed, which is what Postgres does unless told otherwise. A call that is
//     cancelled just as it ends may make pgx fail the next one on that connection
//     with an "i/o timeout". The store sends its own BEGIN and its reads again, no
//     write; the app's own statement or transaction is the app's to begin again.
//   - SQLite: a file on a local disk, opened with a busy timeout and in WAL mode,
//     and all processes on one machine. One process writes at a time.
//     The driver's errors need a Code() int method that gives the code of SQLite, or a
//     busy file is not tried again; modernc.org/sqlite is the tested one.
//
// The driver must bring SQLite 3.39 or later (IS DISTINCT FROM). With
// modernc.org/sqlite use v1.46.1 or later. Before it, a COMMIT refused because a
// reader outlasted busy_timeout (in any journal mode but WAL) leaves its connection
// inside the transaction, and the database locked. Before v1.41.0, a query the app
// cancels can also leave a connection reading an old snapshot of the file, and a
// run that continues on it may make a saved call again. The store guards its own
// statements against both; an app that must stay on an older version gives the
// store a *sql.DB of its own.
//
// SQLite has one write lock for a file, and no line for it: who finds it taken sleeps, up
// to 100 ms, and tries again. A busy worker takes it many times a second, each time for a
// moment. So that a write of the app's own on the same file gets its turn, a busy store
// writes nothing for a tenth of a second every 1.5 seconds; only lease renewals, and
// writes that are nearly out of time, go on. That makes a store that is busy all the time 7
// to 9 % slower, and an idle one not at all. The app's write may still wait for about two
// seconds: give each handle that writes to the file busy_timeout(10000). When that is over,
// the write fails with SQLITE_BUSY. Roll its transaction back then and do the whole of it
// again: nothing of it was saved.
//
// The stores of several processes pause at the same moments of the machine's clock. When
// single writes are slow, a tenth of a second and more, the pauses may not meet, and the
// app waits longer: give its handles busy_timeout(30000) when several processes run
// workers on one file, and run a refused write again all the same. When they are busy most
// of the time, use Postgres.
// With _txlock=immediate the store's own reads take the lock too, so the app waits longer:
// do not set it for the store's handle. When such a read is refused, the pass ends, and its
// run goes on after the engine's GiveBackDelay.
//
// An app with many writes of its own beside a busy worker keeps its tables in another
// SQLite file, or uses Postgres, where a write waits only for the rows it shares with
// others. With two files a run can no longer start in the app's own transaction: package
// outbox does that job.
//
// Lease ends and due times are read from the database's clock, so workers whose
// own clocks differ do not take each other's runs.
//
// Workers look for work once a second, and at once for work of their own process.
// On Postgres, WithListener with package pgnotify wakes them for the work of other
// processes too.
//
// # In a test
//
// A test on a real file or database moves the time by hand as one on package memory
// does: how to go over days and years is in its doc, under "Tests with a clock that jumps".
// The store and the engine get the same fake clock:
//
//	clk := clock.NewFake(start)
//	store, err := sqlstore.Open(db, sqlite.Dialect{}, sqlstore.WithClock(clk))
//	// ...
//	eng := engine.New(store.Backend(), engine.Clock(clk))
//
// # Errors
//
// Compare them with errors.Is.
//
//   - ErrInvalid: Open, an option or a call was given something it cannot use: a
//     nil database, a prefix that would need quotes, a transaction that is not
//     read committed. The text says what. Correct the setting.
//   - ErrSchemaTooNew: Migrate found a database that a newer release changed. It
//     changed nothing. Deploy that release, or a newer one.
//   - The errors of a run are those of package workflow, whatever the backend:
//     ErrExists and ErrKeyConflict from a start with a key in use, ErrNotFound for
//     a run that is not there, ErrRunEnded for one that is over.
//   - journal.ErrLeaseLost: another worker has the run now, and nothing was
//     saved. The engine deals with it. An app meets it only from a change of a
//     flow's version setting (package engine/versions): somebody changed the
//     setting since it was read.
//
// Any other error is the driver's: errors.As finds it. A transaction that the database gave up
// for a deadlock or a busy file is run again by the store, and is an error only
// after several tries.
package sqlstore
