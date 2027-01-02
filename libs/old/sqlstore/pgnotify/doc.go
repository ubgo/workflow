// Package pgnotify wakes the processes that share a Postgres database, over
// LISTEN and NOTIFY. One process writes a change and calls Notify, and every
// process that runs Listen on the same channel is told at once, instead of
// finding the change at its next poll.
//
// Most apps use it through sqlstore, so that a worker picks up a run that
// another process started without waiting for its poll. The store sends the
// notifications itself then, and one option is all there is to write:
//
//	store, err := sqlstore.Open(db, pg.Dialect{}, sqlstore.WithListener(pgnotify.New(db)))
//
// Use a Notifier directly to wake loops of your own. You do not need this
// package on SQLite, nor when a delay of one poll does not matter.
//
// # Keep polling
//
// A notification is a hint, not a message. It carries no data, and it is lost
// for a process that is not listening at that moment. So a loop looks for work
// at a slow poll too, and a wake only makes the next look come sooner. Call
// Notify after the commit: a listener that looks before it finds nothing.
//
// # What Listen needs
//
//   - A pool opened with the pgx driver, github.com/jackc/pgx/v5/stdlib. On
//     another driver Listen returns ErrDriver. Notify works on any Postgres
//     driver.
//   - One connection of the pool for as long as it runs. Give the pool one
//     more than the rest of the app takes. Through sqlstore that is one for
//     each engine, however many workers it has. The connection is closed when
//     Listen ends, and no other query ever gets it.
//   - A direct connection to Postgres. LISTEN does not work through PgBouncer
//     in transaction or statement mode.
//
// Listen calls the function once when it starts to hear the channel, for what
// was sent before, and then once for each notification. It returns nil when its
// context ends, and an error when the connection fails. It does not connect
// again by itself: call it again after a pause.
package pgnotify
