package sqlrecorder

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"
)

// errHeld is that another Migrate holds MySQL's lock.
var errHeld = errors.New("another Migrate is at work")

// begin starts a transaction whose session waits for a lock no longer than
// lockWait and for its client no longer than silence, neither longer than
// the write timeout. restore puts the session back; it is to be called
// whatever begin returned.
//
// Postgres and MySQL take READ COMMITTED: each statement then reads what is
// committed when it starts, so what is read after a lock is never older than
// the lock, and a locking read that finds no row locks nothing (under MySQL's
// REPEATABLE READ it locks the gap, and writers of different runs deadlock).
func (s *Store) begin(ctx context.Context, c *sql.Conn, what purpose) (restore func(ctx context.Context) error, err error) {
	wait, quiet := lockWait, silence
	if s.timeout > 0 {
		wait, quiet = max(min(wait, s.timeout), time.Millisecond), max(min(quiet, s.timeout), time.Millisecond) // 0 is no bound
	}
	restore = func(context.Context) error { return nil }
	exec := func(ctx context.Context, stmts ...string) error {
		for _, q := range stmts {
			if _, err := c.ExecContext(ctx, q); err != nil {
				return err
			}
		}
		return nil
	}
	switch s.d.name {
	case Postgres.name:
		// SET LOCAL ends with the transaction
		if err := exec(ctx, fmt.Sprintf("BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout = %d; "+
			"SET LOCAL idle_in_transaction_session_timeout = %d", wait.Milliseconds(), quiet.Milliseconds())); err != nil || what != changing {
			return restore, err
		}
		return restore, s.advisory(ctx, c, "migrate:"+s.prefix)

	case MySQL.name:
		// Named locks belong to the server, not to one of its databases. This
		// one is the session's: a schema change ends a transaction.
		lock := "CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/" + s.prefix + "'), 256), 40))"
		restore = func(ctx context.Context) error {
			err := exec(ctx, "SET SESSION lock_wait_timeout = @sqlrecorder_table, SESSION innodb_lock_wait_timeout = @sqlrecorder_row, "+
				"SESSION wait_timeout = @sqlrecorder_client")
			if what == changing && err == nil {
				err = exec(ctx, "DO RELEASE_LOCK("+lock+")")
			}
			return err
		}
		// transaction_isolation without a scope is the next transaction's
		if err := exec(ctx, fmt.Sprintf("SET @@transaction_isolation = 'READ-COMMITTED', @sqlrecorder_table = @@SESSION.lock_wait_timeout, "+
			"@sqlrecorder_row = @@SESSION.innodb_lock_wait_timeout, @sqlrecorder_client = @@SESSION.wait_timeout, "+
			"SESSION lock_wait_timeout = %d, SESSION innodb_lock_wait_timeout = %[1]d, SESSION wait_timeout = %d", seconds(wait), seconds(quiet)),
			"START TRANSACTION"); err != nil {
			return restore, err
		}
		switch what {
		case reading:
			return restore, nil
		case writing:
			return restore, exec(ctx, s.openTables())
		}
		var got sql.NullInt64 // 1: held, 0: the wait is over, NULL: an error
		if err := c.QueryRowContext(ctx, fmt.Sprintf("SELECT GET_LOCK(%s, %d)", lock, seconds(wait))).Scan(&got); err != nil {
			return restore, err
		}
		if got.Int64 != 1 {
			return restore, errHeld
		}
		return restore, nil
	}
	begin := "BEGIN"
	if what != reading {
		begin = "BEGIN IMMEDIATE" // one transaction writes at a time, from its start
	}
	var busy int64
	if err := c.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil {
		return restore, err
	}
	restore = func(ctx context.Context) error { return exec(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", busy)) }
	return restore, exec(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", wait.Milliseconds()), begin)
}

// rollback ends a transaction that failed, or never began.
func (s *Store) rollback(ctx context.Context, c *sql.Conn) error {
	_, err := c.ExecContext(ctx, "ROLLBACK")
	if err != nil && strings.Contains(err.Error(), "no transaction is active") {
		return nil // SQLite's word for it; the others say nothing
	}
	return err
}

// openTables takes the metadata lock of each table a write may use, before
// the write holds any row. MySQL looks for deadlocks among row locks and
// among metadata locks, never across the two: a write that held a row and
// then came to its next table could wait there behind an ALTER TABLE, the
// ALTER for another write, and that one for the row. FOR UPDATE makes it the
// lock a change needs (one for reading would have to be raised later, which
// an ALTER under way refuses as a deadlock); no row matches, so none is
// locked.
func (s *Store) openTables() string {
	q := "SELECT 1 FROM " + s.table("runs") + ", " + s.table("calls") + ", " + s.table("labels")
	if s.archiveTable {
		q += ", " + s.table("archive")
	}
	return q + " WHERE 1 = 0 FOR UPDATE"
}

// advisory takes a lock of Postgres that is no row's, until the transaction
// ends.
func (s *Store) advisory(ctx context.Context, c *sql.Conn, name string) error {
	h := sha256.Sum256([]byte("sqlrecorder:" + name))
	_, err := c.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", int64(binary.BigEndian.Uint64(h[:8])))
	return err
}

// seconds is d as MySQL counts it: whole seconds, at least one.
func seconds(d time.Duration) int64 { return max(1, int64(d/time.Second)) }

// lost reports whether a transaction failed because another held a lock too
// long or a deadlock chose it, or because its connection had died in the
// pool: nothing is wrong with it, and it may start again.
func lost(err error) bool {
	if errors.Is(err, errHeld) || errors.Is(err, driver.ErrBadConn) {
		return true
	}
	var state interface{ SQLState() string } // both common Postgres drivers have it
	if errors.As(err, &state) {
		s := state.SQLState()
		return s == "55P03" || s == "40P01"
	}
	for _, text := range []string{"Error 1205", "Error 1213", "database is locked", "database table is locked"} {
		if strings.Contains(err.Error(), text) {
			return true
		}
	}
	return false
}
