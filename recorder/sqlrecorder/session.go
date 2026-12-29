package sqlrecorder

import (
	"context"
	"crypto/sha256"
	"database/sql"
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
// the write timeout, whatever limits the app gave it. restore puts the
// session back; it is to be called whatever begin returned.
//
// Postgres and MySQL take READ COMMITTED: each statement then reads what is
// committed when it starts, so what is read after a lock is never older than
// the lock, and a locking read that finds no row locks nothing (under MySQL's
// REPEATABLE READ it locks the gap, and writers of different runs deadlock).
func (s *Store) begin(ctx context.Context, c *conn, what purpose) (restore func(ctx context.Context) error, err error) {
	wait, quiet := lockWait, silence
	if s.timeout > 0 {
		wait, quiet = max(min(wait, s.timeout), time.Millisecond), max(min(quiet, s.timeout), time.Millisecond) // 0 is no bound
	}
	switch s.d.name {
	case Postgres.name:
		return func(context.Context) error { return nil }, s.beginPostgres(ctx, c, what, wait, quiet)
	case MySQL.name:
		return s.beginMySQL(ctx, c, what, wait, quiet)
	}
	begin := "BEGIN"
	if what != reading {
		begin = "BEGIN IMMEDIATE" // one transaction writes at a time, from its start
	}
	var busy int64
	if err := c.row(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil {
		return func(context.Context) error { return nil }, err
	}
	return func(ctx context.Context) error { return c.all(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", busy)) },
		c.all(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", wait.Milliseconds()), begin)
}

// beginPostgres needs no restore: SET LOCAL ends with the transaction. The
// settings an older server lacks are left out; tcp_user_timeout ends a
// session whose client does not take an answer.
func (s *Store) beginPostgres(ctx context.Context, c *conn, what purpose, wait, quiet time.Duration) error {
	total := int64(0) // none
	if what == writing && s.timeout > 0 {
		total = max(1, s.timeout.Milliseconds())
	}
	err := c.all(ctx, fmt.Sprintf("BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout = %d; SET LOCAL statement_timeout = %d; "+
		"SET LOCAL idle_in_transaction_session_timeout = %d; SELECT set_config(n, v, true) FROM (VALUES ('tcp_user_timeout', '%[3]d'), "+
		"('transaction_timeout', '0')) s (n, v) WHERE current_setting(n, true) IS NOT NULL", wait.Milliseconds(), total, quiet.Milliseconds()))
	if err != nil || what != changing {
		return err
	}
	return s.advisory(ctx, c, "migrate:"+s.prefix)
}

func (s *Store) beginMySQL(ctx context.Context, c *conn, what purpose, wait, quiet time.Duration) (restore func(ctx context.Context) error, err error) {
	// Named locks belong to the server, not to one of its databases. This
	// one is the session's: a schema change ends a transaction.
	lock := "CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/" + s.prefix + "'), 256), 40))"
	// transaction_isolation without a scope is the next transaction's
	keep, set, back := "SET ", "@@transaction_isolation = 'READ-COMMITTED'", "SET "
	for _, v := range []struct {
		name string
		to   int64
	}{
		{"lock_wait_timeout", seconds(wait)}, {"innodb_lock_wait_timeout", seconds(wait)}, {"max_execution_time", 0}, // of a SELECT, its lock waits too
		{"wait_timeout", seconds(quiet)}, {"net_read_timeout", seconds(quiet)}, {"net_write_timeout", seconds(quiet)},
	} {
		keep += fmt.Sprintf("@sqlrecorder_%s = @@SESSION.%[1]s, ", v.name)
		set += fmt.Sprintf(", SESSION %s = %d", v.name, v.to)
		back += fmt.Sprintf("SESSION %s = @sqlrecorder_%[1]s, ", v.name)
	}
	// with autocommit off the app's last read left a transaction open
	if err := c.all(ctx, "ROLLBACK", keep+set); err != nil {
		return func(context.Context) error { return err }, err // what is set is unknown: the connection is closed
	}
	restore = func(ctx context.Context) error {
		if err := c.all(ctx, strings.TrimSuffix(back, ", ")); err != nil || what != changing {
			return err
		}
		return c.all(ctx, "DO RELEASE_LOCK("+lock+")")
	}
	if err := c.all(ctx, "START TRANSACTION"); err != nil || what == reading {
		return restore, err
	}
	if what == writing {
		return restore, c.all(ctx, s.openTables())
	}
	var got sql.NullInt64 // 1: held, 0: the wait is over, NULL: an error
	if err := c.row(ctx, fmt.Sprintf("SELECT GET_LOCK(%s, %d)", lock, seconds(wait))).Scan(&got); err != nil {
		return restore, err
	}
	if got.Int64 != 1 {
		return restore, errHeld
	}
	return restore, nil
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
func (s *Store) advisory(ctx context.Context, c *conn, name string) error {
	h := sha256.Sum256([]byte("sqlrecorder:" + name))
	_, err := c.exec(ctx, "SELECT pg_advisory_xact_lock(?)", int64(binary.BigEndian.Uint64(h[:8])))
	return err
}

// seconds is d as MySQL counts it: whole seconds, at least one.
func seconds(d time.Duration) int64 { return max(1, int64(d/time.Second)) }

// lost reports whether a transaction failed because another held a lock too
// long or a deadlock chose it, or because its connection had died before it
// began: nothing is wrong with it, and it may start again.
func lost(err error) bool {
	if errors.Is(err, errHeld) || errors.Is(err, errStale) {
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
