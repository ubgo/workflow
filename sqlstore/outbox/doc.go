// Package outbox is a transactional outbox for flow starts: Write keeps a
// start as a row inside the app's own database transaction, and a Relay
// starts the run on any workflow.Host (an engine on sqlstore, on memory, or
// another backend) after that transaction commits. The start happens if and
// only if the app's writes commit, even when the host lives elsewhere.
//
//	ob, _ := outbox.New(db, pg.Dialect{})
//	_ = ob.Migrate(ctx)
//
//	tx, _ := db.BeginTx(ctx, nil)
//	// ... the app's own writes on tx ...
//	_, _ = outbox.Write(ctx, ob, tx, ShipOrder, Order{ID: "o1"})
//	_ = tx.Commit()
//
//	relay, _ := ob.NewRelay(eng, []outbox.Route{outbox.Target(ShipOrder)})
//	_ = relay.Start(ctx)
//	relay.Notify() // after a commit: relay now, not at the next poll
//
// Delivery is at least once, and an entry makes at most one run: the run's id
// is made from the entry's ID. A relay that dies after the host started the
// run, or whose delete fails, sends the entry again, and the relay finds that
// run, also when it has ended. Only a run that was pruned meanwhile is not
// found, unless its key is kept.
//
// A key means the same as for Start. outbox.Key is free again when the run has
// ended, outbox.KeepKey keeps it, and without a key the entry's ID is one that
// is kept. An entry starts no run when another run with the same input holds
// its key, or when the flow's own limit refuses it (LimitBy with
// SkipWhenFull): Start would answer the same. The entry is done then, and the
// relay tells WithOnDropped, or logs a warning. A key conflict (the key held
// by a run with another input) is a failure, retried with backoff.
//
// With modernc.org/sqlite use v1.46.1 or later. Before it, a COMMIT refused
// because a reader outlasted busy_timeout (in any journal mode but WAL)
// leaves its connection inside the transaction, and the database locked.
// The documentation of sqlstore has the rest, under "Drivers".
//
// A relay claims a batch under a lease (FOR UPDATE SKIP LOCKED on Postgres,
// one conditional UPDATE on SQLite), so any number of relays in any number
// of processes share one table. Each relay claims only the flows it has a
// Route for, one flow at a time, first due first, and the claim reads only
// the rows it takes: entries of other flows and the rest of a backlog are
// not scanned. Due times and lease ends are the database's clock
// (clock_timestamp() on Postgres), never a relay's machine clock, so a
// relay whose clock runs fast cannot take another relay's live batch.
//
// A failing entry is retried with backoff and, after WithMaxAttempts
// failures, is dead: ListDead reads dead entries and Requeue sends one
// again. ChangeTrigger renders a row trigger that writes an entry
// for every change of an app table, made by any program.
//
// The table, <prefix>outboxes, is created by Migrate under the store's own
// ledger and lock (the same <prefix>migrations and <prefix>migrate sqlstore
// uses for the same prefix), on its own owner. Postgres and SQLite only.
// For an app whose transactions are pgx ones, sqlstore/pgxtx hands Write a
// *sql.Tx that runs on the pgx transaction.
package outbox
