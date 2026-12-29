package sqlrecorder

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"strings"
	"time"
)

// CREATE TABLE IF NOT EXISTS is not safe to race: two on Postgres can both
// miss the table and one fails on the catalog, and a column added by one
// replica fails the other. So every Migrate that changes one set of tables
// holds one lock of the database, each engine's own kind.

// giveBack bounds a rollback and the return of a lock, which go on after the
// caller's ctx ended. A connection that does not answer by then is closed.
const giveBack = 2 * time.Second

// alone runs fn, which uses c, while no other Migrate changes these tables.
func (s *Store) alone(ctx context.Context, c *sql.Conn, fn func() error) error {
	switch s.d.name {
	case Postgres.name:
		return s.alonePostgres(ctx, c, fn)
	case MySQL.name:
		return s.aloneMySQL(ctx, c, fn)
	}
	// SQLite: a transaction that takes the write lock at its start
	return inTx(ctx, c, "BEGIN IMMEDIATE", fn)
}

// alonePostgres runs fn in one transaction under an advisory lock that
// the transaction's end releases, whatever way it ends, so it also works
// behind a pooler that hands each transaction another connection.
func (s *Store) alonePostgres(ctx context.Context, c *sql.Conn, fn func() error) error {
	// READ COMMITTED, so what the holder before made is seen
	return inTx(ctx, c, "BEGIN ISOLATION LEVEL READ COMMITTED", func() error {
		if _, err := c.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", lockKey("migrate:"+s.prefix)); err != nil {
			return err
		}
		return fn()
	})
}

// aloneMySQL runs fn under a named lock of its connection: a schema change
// ends a transaction there, so none can hold it. Each change waits for one
// table and holds no other, and a write that uses the table has every table
// it needs already (openTables), so neither can wait for the other in turn.
func (s *Store) aloneMySQL(ctx context.Context, c *sql.Conn, fn func() error) error {
	// named locks belong to the server, not to one of its databases
	name := "CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/', ?), 256), 40))"
	for {
		var got sql.NullInt64 // 1: held, 0: a second went by, NULL: an error
		if err := c.QueryRowContext(ctx, "SELECT GET_LOCK("+name+", 1)", s.prefix).Scan(&got); err != nil {
			discard(c) // it may hold the lock all the same
			return err
		}
		if !got.Valid {
			return errors.New("GET_LOCK failed")
		}
		if got.Int64 == 1 {
			break
		}
	}
	defer after(ctx, c, func(ctx context.Context) error {
		var ok sql.NullInt64
		err := c.QueryRowContext(ctx, "SELECT RELEASE_LOCK("+name+")", s.prefix).Scan(&ok)
		if err == nil && ok.Int64 != 1 {
			err = errors.New("RELEASE_LOCK failed")
		}
		return err
	})
	return fn()
}

// conflict reports whether a change lost to other work of the database and
// may be tried again: a deadlock on Postgres, or SQLite's write lock held by
// another, which a database opened without a busy timeout reports at once.
func conflict(err error) bool {
	var state interface{ SQLState() string } // both common Postgres drivers have it
	if errors.As(err, &state) {
		return state.SQLState() == "40P01"
	}
	return strings.Contains(err.Error(), "database is locked")
}

// lockKey is the number of an advisory lock of the store.
func lockKey(name string) int64 {
	h := sha256.Sum256([]byte("sqlrecorder:" + name))
	return int64(binary.BigEndian.Uint64(h[:8]))
}

// inTx runs fn between begin and COMMIT on one connection. It rolls back
// after a failed begin too: a driver may answer with the end of ctx though
// the transaction began.
func inTx(ctx context.Context, c *sql.Conn, begin string, fn func() error) error {
	_, err := c.ExecContext(ctx, begin)
	if err == nil {
		err = fn()
	}
	if err == nil {
		_, err = c.ExecContext(ctx, "COMMIT")
	}
	if err != nil {
		after(ctx, c, func(ctx context.Context) error {
			_, err := c.ExecContext(ctx, "ROLLBACK")
			if err != nil && strings.Contains(err.Error(), "no transaction is active") {
				return nil // SQLite: it never began, or has ended
			}
			return err
		})
	}
	return err
}

// after runs the last step of a lock's holder, within giveBack and also when
// ctx ended. A connection where it fails is discarded, and the lock goes
// with it.
func after(ctx context.Context, c *sql.Conn, fn func(ctx context.Context) error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), giveBack)
	defer cancel()
	if fn(ctx) != nil {
		discard(c)
	}
}

// discard closes a connection for good instead of giving it back to the
// pool.
func discard(c *sql.Conn) { _ = c.Raw(func(any) error { return driver.ErrBadConn }) }

func onConn(ctx context.Context, db *sql.DB, fn func(c *sql.Conn) error) error {
	c, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	return fn(c)
}
