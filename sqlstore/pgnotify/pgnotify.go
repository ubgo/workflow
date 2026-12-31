package pgnotify

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// ErrDriver is returned by Listen for a pool of another driver than pgx's stdlib. The
// others give database/sql no way to wait for a notification.
var ErrDriver = errors.New("pgnotify: Listen needs a pool opened with the pgx stdlib driver")

// Notifier sends and receives notifications over one Postgres pool. New makes one; it
// holds nothing but the pool, so several goroutines may use it.
type Notifier struct {
	db *sql.DB
}

// New returns a Notifier over db, a pool on the database that the processes share.
func New(db *sql.DB) *Notifier { return &Notifier{db: db} }

// Pool is the pool Listen takes its connection from. sqlstore asks for it
// (sqlstore.PoolListener), so that it does not count on that connection.
func (n *Notifier) Pool() *sql.DB { return n.db }

// Notify sends an empty notification on channel. Postgres gives it to every session that
// listens there, this Notifier's own included. Any Postgres driver will do. An error is
// one of the database.
func (n *Notifier) Notify(ctx context.Context, channel string) error {
	if _, err := n.db.ExecContext(ctx, "SELECT pg_notify($1, '')", channel); err != nil {
		return fmt.Errorf("pgnotify: notify %s: %w", channel, err)
	}
	return nil
}

// Listen calls wake for each notification on channel until ctx ends, and then returns nil.
// It calls it once at the beginning too, for what was sent before it listened. It holds a
// connection of the pool all the time. When that breaks it returns the error: call it
// again. A pool of another driver is ErrDriver.
func (n *Notifier) Listen(ctx context.Context, channel string, wake func()) error {
	conn, err := n.db.Conn(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("pgnotify: take a connection: %w", err)
	}
	defer func() { _ = conn.Close() }()
	var listenErr error
	// ErrBadConn makes database/sql close the connection and not put it back in
	// the pool: it still listens, or a cancelled wait left it in no known state.
	_ = conn.Raw(func(dc any) error {
		sc, ok := dc.(*stdlib.Conn)
		if !ok {
			listenErr = fmt.Errorf("%w (got %T)", ErrDriver, dc)
			return driver.ErrBadConn
		}
		listenErr = listen(ctx, sc.Conn(), channel, wake)
		return driver.ErrBadConn
	})
	return listenErr
}

// listen listens on one connection of pgx.
func listen(ctx context.Context, pc *pgx.Conn, channel string, wake func()) error {
	if _, err := pc.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("pgnotify: listen %s: %w", channel, err)
	}
	wake()
	for {
		if _, err := pc.WaitForNotification(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("pgnotify: wait on %s: %w", channel, err)
		}
		wake()
	}
}
