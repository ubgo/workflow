// Package pgxtx is for an app that writes to Postgres with pgx transactions
// and wants to start a run in the same transaction. The functions that do that
// (outbox.Write, and a start on the host Engine.Tx gives) take a *sql.Tx of
// database/sql. Run hands them one whose statements run on the app's own
// pgx.Tx, so the start and the app's writes commit together or not at all.
//
//	err := pgxtx.Run(ctx, tx, func(stx *sql.Tx) error {
//		_, err := outbox.Write(ctx, ob, stx, ShipOrder, order)
//		return err
//	})
//
// You do not need it when the app uses database/sql, also with the pgx driver:
// pass the *sql.Tx you have.
//
// # What the *sql.Tx can do
//
// It is a view of the pgx transaction and not a transaction of its own:
//
//   - Its Commit and Rollback change nothing in the database. The app commits
//     or rolls back its pgx transaction, after Run.
//   - It is valid only inside the function given to Run.
//   - It has one connection, so read a result to its end, or close it, before
//     the next statement.
//   - A prepared statement is refused with ErrUnsupported, and so is a result
//     column of a type that database/sql has no value for.
//
// Run returns the error of the function as it is, and an error of Postgres is
// the *pgconn.PgError that pgx gives. After a failed statement of yours
// Postgres refuses the rest of the transaction, so roll it back. The
// transaction must be open on the database that the store or the outbox lives
// in.
package pgxtx
