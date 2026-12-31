package pgnotify

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// ErrDriver is returned by Listen for a pool of another driver than pgx's stdlib. The
// others give database/sql no way to wait for a notification.
var ErrDriver = errors.New("pgnotify: Listen needs a pool opened with the pgx stdlib driver")

// Notifier sends and receives notifications over one Postgres pool. New makes one; it
// holds nothing but the pool, so several goroutines may use it.
type Notifier struct {
	db     *sql.DB
	quiet  time.Duration // after a silence of this long Listen asks whether the connection is there
	answer time.Duration // for how long it waits for an answer
}

// New returns a Notifier over db, a pool on the database that the processes share.
func New(db *sql.DB) *Notifier {
	return &Notifier{db: db, quiet: time.Minute, answer: 30 * time.Second}
}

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
// again. A connection may break and say nothing, so after a minute without a notification
// Listen asks the database for an answer, and returns an error when none comes in 30
// seconds. A pool of another driver is ErrDriver.
func (n *Notifier) Listen(ctx context.Context, channel string, wake func()) error {
	var conn *sql.Conn
	err := within(ctx, n.answer, func(ctx context.Context) (err error) { conn, err = n.db.Conn(ctx); return err })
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
		listenErr = n.listen(ctx, sc.Conn(), channel, wake)
		return driver.ErrBadConn
	})
	return listenErr
}

// listen listens on one connection of pgx.
func (n *Notifier) listen(ctx context.Context, pc *pgx.Conn, channel string, wake func()) error {
	err := within(ctx, n.answer, func(ctx context.Context) error {
		_, err := pc.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize())
		return err
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("pgnotify: listen %s: %w", channel, err)
	}
	wake()
	for {
		quiet := false
		err := within(ctx, n.quiet, func(ctx context.Context) error {
			_, err := pc.WaitForNotification(ctx)
			quiet = err != nil && ctx.Err() != nil
			return err
		})
		if quiet && ctx.Err() == nil { // pgx keeps a connection whose wait timed out
			if err = within(ctx, n.answer, pc.Ping); err == nil {
				continue
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("pgnotify: wait on %s: %w", channel, err)
		}
		wake()
	}
}

// within runs fn with a ctx that ends after d, if not before.
func within(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	return fn(ctx)
}
