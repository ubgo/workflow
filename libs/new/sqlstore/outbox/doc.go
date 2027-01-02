// Package outbox starts a flow if, and only if, a transaction of the app
// commits, also when the runs are kept in another database than the app's data.
//
// An app that saves an order and then starts a run can stop between the two: the
// order is there and nobody ships it. The other way round, a run may start for an
// order that was rolled back. With an outbox the app writes the start as a row (an
// entry) in the transaction that saves the order. A [Relay] reads the entries of
// committed transactions, starts their runs and deletes them.
//
// When the runs are in the app's own database, you do not need this package: start
// on the engine's Tx (engine.Engine.Tx), and the run is written in your transaction
// itself.
//
// # Use
//
//  1. [New] opens the outbox in the app's database, Postgres or SQLite, and
//     [Outbox.Migrate] creates its table when you deploy.
//  2. [Write] keeps a start in your transaction. Its options are those of a start:
//     [Key], [At], [Queue] and so on.
//  3. [Outbox.NewRelay] makes a relay with a [Target] for each flow, and
//     [Relay.Start] runs it in the background. Call [Relay.Notify] after a commit, or
//     the entry waits for the next poll, a second at most by default.
//
// The host must keep its runs durably (package sqlstore, not memory): the entry is
// deleted once the host has accepted the start, and from then on only the host knows
// of the run.
//
// An entry holds its input as plain JSON, also when the host's codec encrypts
// (package codec), and a dead entry holds it until it is requeued.
//
// Any number of relays, in any number of processes, may share one table. Each entry is
// leased to one relay at a time, by the database's clock and not by theirs. An entry of
// a flow that no relay has a Target for stays in the table.
//
// An app whose transactions are those of pgx gives Write a *sql.Tx from the package
// sqlstore/pgxtx. For changes that other programs make to a table, [ChangeTrigger] is a
// database trigger that writes the entries.
//
// # Deploys
//
// The run starts with the input as the relay's own code knows it: a relay that runs an older
// release drops a field that it does not know, and nothing says so. So when the input of a
// flow gets a new field, deploy the relays first, and then the programs that call [Write].
//
// # How often a run starts
//
// Once. A relay that dies after it started a run relays the entry again, and finds that
// run: the run's id is made from the entry's ID. Only when the host has pruned the run
// in between, and its key is not kept, does a second one start.
//
// Two entries are two runs, unless they have the same key. A key means what it means
// for Flow.Start:
//
//   - [Key] names the run until it ends. After that the key is free, and a later entry
//     with it starts a new run. So an action gives KeepKey too: see [Write].
//   - [KeepKey] keeps the key taken after the end too, for as long as the host keeps such
//     keys (90 days by default).
//   - Without a key the entry's own ID is the key, and is kept.
//
// The key counts when the entry is relayed, not when it is written. If another run with
// the same input holds it then, the entry starts nothing and is done. So is an entry whose
// flow has a full limit with SkipWhenFull. [WithOnDropped] hears of both; without it they
// are warnings in the log.
//
// # When a start fails
//
// The host may be down, or a run with another input may hold the key
// (workflow.ErrKeyConflict). The entry waits ([WithBackoff]) and is tried again, for ever
// by default. With [WithMaxAttempts] it is dead after so many failures: [WithOnDead] hears
// of it, [Outbox.ListDead] lists such entries, and [Outbox.Requeue] sends one again when
// the cause is gone. Each failure is a warning in the log ([WithLogger]).
//
// An entry whose key no run may have is dead at its first start, with or without
// WithMaxAttempts, since no later start goes better. [Write] refuses such a key; a trigger
// takes what the row has (TriggerSpec.KeyColumn).
//
// # Errors
//
//   - [ErrInvalid]: a call or an option that cannot be used. The text says why.
//   - [ErrSchemaTooNew]: Migrate found the table of a newer release.
//   - [ErrAlreadyStarted]: one relay was started twice.
//   - workflow.ErrMisuse: Write was given a key that no start may have.
//   - workflow.ErrNotFound: ListDead or Requeue was given an ID that no dead entry has.
//
// Write also returns the flow's own error, and refuses an input the flow could not read.
// Any other error comes from the database.
//
// # SQLite
//
// With modernc.org/sqlite use v1.46.1 or later. Before it, a COMMIT that is refused
// because a reader has the file (in any journal mode but WAL) leaves its connection inside
// the transaction, and the file locked. The documentation of sqlstore says more, under
// "Drivers".
package outbox
