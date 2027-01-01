package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/ubgo/workflow/sqlstore/internal/dbx"
	"github.com/ubgo/workflow/sqlstore/internal/sqliteconn"
)

// begin begins a write transaction. On SQLite the caller's ctx bounds the wait
// for a connection, which the app may share, and nothing after it. release
// gives its connection back once it has ended; on SQLite, when it failed, only
// after nothing of it is left open: a refused COMMIT keeps the transaction
// (sqliteconn).
func (s *Store) begin(ctx context.Context) (tx *sql.Tx, release func(failed bool), err error) {
	if s.pg() {
		// Whatever the server's default is: a statement that waited for a lock
		// must see what the one before it wrote (needsReadCommitted).
		err = dbx.Fresh(ctx, func() (err error) {
			tx, err = s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			return err
		})
		return tx, func(bool) {}, err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	ctx = context.WithoutCancel(ctx)
	release = func(failed bool) {
		if failed {
			sqliteconn.End(ctx, conn)
		}
		_ = conn.Close()
	}
	if tx, err = conn.BeginTx(ctx, nil); err != nil {
		release(true)
		return nil, nil, err
	}
	return tx, release, nil
}

// lockWrite takes SQLite's write lock before the transaction reads
// anything (the meta row), so two transactions never both read and then
// deadlock upgrading to a write. Postgres locks rows as they are read.
func (s *Store) lockWrite(ctx context.Context, tx *sql.Tx) error {
	return s.lockWriteBy(ctx, tx, time.Time{})
}

// lockWriteBy is lockWrite that waits for the SQLite write lock at most
// until deadline (none when zero): the busy timeout of the transaction's
// connection is cut to the time left while it waits, then put back. A wait
// that reaches the deadline fails with context.DeadlineExceeded.
func (s *Store) lockWriteBy(ctx context.Context, tx *sql.Tx, deadline time.Time) (err error) {
	if s.pg() {
		return nil
	}
	if !deadline.IsZero() {
		left := time.Until(deadline)
		if left <= 0 {
			return context.DeadlineExceeded
		}
		var was int64
		if err := tx.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&was); err != nil {
			return err
		}
		if ms := left.Milliseconds() + 1; ms < was {
			if _, err := tx.ExecContext(ctx, "PRAGMA busy_timeout = "+strconv.FormatInt(ms, 10)); err != nil {
				return err
			}
			defer func() {
				if _, rerr := tx.ExecContext(ctx, "PRAGMA busy_timeout = "+strconv.FormatInt(was, 10)); rerr != nil {
					err = errors.Join(err, rerr)
				}
				if err != nil && !time.Now().Before(deadline) {
					err = errors.Join(context.DeadlineExceeded, err)
				}
			}()
		}
	}
	res, err := tx.ExecContext(ctx, s.sql("UPDATE {meta} SET n = n + 1 WHERE id = 1"))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 1 {
		return err
	}
	// No meta row: the tables came from Contribution in the app's own
	// migration, not from Migrate. The update above already holds the write
	// lock; the row is made here, once.
	_, err = tx.ExecContext(ctx, s.sql("INSERT INTO {meta} (id, n) VALUES (1, 1) ON CONFLICT (id) DO NOTHING"))
	return err
}

// whole is the ctx a statement of the store runs under: ctx on Postgres, and
// on SQLite ctx without its cancel, so a statement always runs to its end.
//
// modernc.org/sqlite before v1.41.0 drops the rows of a query whose ctx ends
// just after its first row without closing them. The pool then hands out a
// connection that still reads an old snapshot of the file: reads on it are
// stale, so a pass started again without the results saved since and made its
// calls again, and every write on it fails with SQLITE_BUSY_SNAPSHOT. A
// statement here is short, and a ctx that has ended still stops a transaction
// before it begins (once, read). TestNoStatementIsCancelledOnSQLite reads the
// code for a statement that is given another ctx.
func (s *Store) whole(ctx context.Context) context.Context {
	return s.base.Whole(ctx)
}
