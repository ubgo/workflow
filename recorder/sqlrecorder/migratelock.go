package sqlrecorder

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"strings"
)

// CREATE TABLE IF NOT EXISTS is not safe to race: two on Postgres can both
// miss the table and one fails on the catalog, and a column added by one
// replica fails the other. So every Migrate of one set of tables holds one
// lock of the database, each engine's own kind.

// alone runs fn on one connection while no other Migrate of these tables
// runs.
func (s *Store) alone(ctx context.Context, fn func(c *sql.Conn) error) error {
	switch s.d.name {
	case Postgres.name:
		return s.alonePostgres(ctx, fn)
	case MySQL.name:
		return s.aloneMySQL(ctx, fn)
	}
	return s.aloneSQLite(ctx, fn)
}

// alonePostgres runs fn in one transaction under an advisory lock that
// the transaction's end releases, whatever way it ends, so it also works
// behind a pooler that hands each transaction another connection.
func (s *Store) alonePostgres(ctx context.Context, fn func(c *sql.Conn) error) error {
	key := int64(binary.BigEndian.Uint64([]byte(s.migrateLock())))
	return onConn(ctx, s.db, func(c *sql.Conn) error {
		// READ COMMITTED, so what the holder before made is seen
		return s.inTx(ctx, c, "BEGIN ISOLATION LEVEL READ COMMITTED", func() error {
			if _, err := c.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", key); err != nil {
				return err
			}
			return fn(c)
		})
	})
}

// aloneMySQL runs fn under a named lock of its connection: a schema change
// ends a transaction there, so none can hold it.
func (s *Store) aloneMySQL(ctx context.Context, fn func(c *sql.Conn) error) error {
	return onConn(ctx, s.db, func(c *sql.Conn) error {
		// named locks belong to the server, not to one of its databases
		name := "CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/', ?), 256), 40))"
		for {
			var got sql.NullInt64 // 1: held, 0: a second went by, NULL: an error
			if err := c.QueryRowContext(ctx, "SELECT GET_LOCK("+name+", 1)", s.prefix).Scan(&got); err != nil {
				return err
			}
			if !got.Valid {
				return errors.New("GET_LOCK failed")
			}
			if got.Int64 == 1 {
				break
			}
		}
		defer func() {
			var ok sql.NullInt64
			err := c.QueryRowContext(context.WithoutCancel(ctx), "SELECT RELEASE_LOCK("+name+")", s.prefix).Scan(&ok)
			if err != nil || ok.Int64 != 1 {
				discard(c) // the lock goes with its connection
			}
		}()
		return fn(c)
	})
}

// aloneSQLite runs fn in a transaction that takes the write lock at its
// start. A database opened without a busy timeout reports a held lock at
// once, so it is asked for again until ctx ends.
func (s *Store) aloneSQLite(ctx context.Context, fn func(c *sql.Conn) error) error {
	for try := 1; ; try++ {
		err := onConn(ctx, s.db, func(c *sql.Conn) error {
			return s.inTx(ctx, c, "BEGIN IMMEDIATE", func() error { return fn(c) })
		})
		if err == nil || !strings.Contains(err.Error(), "database is locked") || !pause(ctx, pauseBound(try)) {
			return err
		}
	}
}

// migrateLock names the lock of the store's set of tables.
func (s *Store) migrateLock() string { return digest("sqlrecorder:" + s.prefix) }

// inTx runs fn between begin and COMMIT on one connection.
func (s *Store) inTx(ctx context.Context, c *sql.Conn, begin string, fn func() error) error {
	if _, err := c.ExecContext(ctx, begin); err != nil {
		return err
	}
	err := fn()
	if err == nil {
		_, err = c.ExecContext(ctx, "COMMIT")
	}
	if err != nil {
		if _, rerr := c.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rerr != nil {
			discard(c)
		}
	}
	return err
}

func onConn(ctx context.Context, db *sql.DB, fn func(c *sql.Conn) error) error {
	c, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	return fn(c)
}

// discard closes a connection for good instead of giving it back to the
// pool.
func discard(c *sql.Conn) { _ = c.Raw(func(any) error { return driver.ErrBadConn }) }
