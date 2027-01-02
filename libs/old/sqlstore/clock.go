package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Lease ends and due times are the database's: the processes that share it may have
// clocks that differ.
//
//  1. A time that is stored, or compared in a statement, is read from the database in
//     the same transaction (sqlTx.now).
//  2. The journal's clock and the question whether a run is due at the commit take no
//     statement: they use an estimate, the last reading plus the time since.
//  3. The estimate has two ends, since a reading was taken somewhere in its round trip:
//     now is the earliest the database's time can be, latest the latest.
//  4. A reading older than clockResync is taken again before a write (syncClock).

// clockResync is how long a reading is trusted. In between it moves on this process's
// monotonic clock, which is off by some millionths.
const clockResync = time.Minute

// dbClock is the estimate of the database's time.
type dbClock struct {
	db    *sql.DB
	query string      // reads the time, in Unix microseconds
	fixed clock.Clock // WithClock: read in place of the database

	mu   sync.Mutex
	base time.Time     // the last reading, set back to the earliest it can mean
	at   time.Time     // this process's time in the middle of that reading's round trip
	half time.Duration // half of that round trip
}

// read reads the database's time with q.
func (c *dbClock) read(ctx context.Context, q rowReader) (time.Time, error) {
	var us int64
	if err := q.QueryRowContext(ctx, c.query).Scan(&us); err != nil {
		return time.Time{}, fmt.Errorf("sqlstore: read the database clock: %w", err)
	}
	return time.UnixMicro(us).UTC(), nil
}

// Now is the database's time (backend.Backend). An error is one of the database: a caller
// must not go on with its own clock.
func (s *Store) Now(ctx context.Context) (time.Time, error) {
	if s.clock.fixed != nil {
		return s.clock.fixed.Now().UTC(), nil
	}
	return s.readClock(ctx, laneWork)
}

// readClock takes a reading through the gate, in lane l, and keeps it.
func (s *Store) readClock(ctx context.Context, l lane) (t time.Time, err error) {
	err = s.single(ctx, l, func(ctx context.Context, q dbx.Conn) error {
		t, err = s.readClockOn(ctx, q)
		return err
	})
	return t, err
}

// rowReader is a pool, a connection or a transaction.
type rowReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// readClockOn takes a reading with q and keeps it.
func (s *Store) readClockOn(ctx context.Context, q rowReader) (time.Time, error) {
	sent := time.Now()
	t, err := s.clock.read(ctx, q)
	if err == nil {
		s.clock.record(t, sent, time.Since(sent)/2)
	}
	return t, err
}

// syncClock takes a reading, in lane l, when the last one is too old.
func (s *Store) syncClock(ctx context.Context, l lane) error {
	if s.clock.fresh() {
		return nil
	}
	_, err := s.readClock(ctx, l)
	return err
}

// syncClockOn is syncClock on the caller's transaction.
func (s *Store) syncClockOn(ctx context.Context, tx *sql.Tx) error {
	if s.clock.fresh() {
		return nil
	}
	_, err := s.readClockOn(ctx, tx)
	return err
}

// fresh reports whether the last reading is young enough.
func (c *dbClock) fresh() bool {
	if c.fixed != nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.at.IsZero() && time.Since(c.at) < clockResync
}

// record keeps a reading that was asked for at sent and took twice half.
func (c *dbClock) record(t, sent time.Time, half time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.base, c.at, c.half = t.Add(-half-clockMargin), sent.Add(half), half
}

// clockMargin is taken off a reading, with half its round trip, to make sure that now is
// not ahead of the database. A run created due now is then due for the next claim, which
// reads the database's own time.
const clockMargin = time.Millisecond

// now is the earliest the database's time can be. It runs a thousandth slower than this
// process's clock, more than a clock is ever adjusted by. Before the first reading it is
// that clock; no write sees this, since syncClock comes first.
func (c *dbClock) now() time.Time {
	if c.fixed != nil {
		return c.fixed.Now().UTC()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.at.IsZero() {
		return time.Now().UTC()
	}
	e := time.Since(c.at)
	return c.base.Add(e - e/1000)
}

// latest is the latest the database's time can be; it runs a thousandth faster. A write
// asks it whether to notify: a run due at a time just read from the database must count as
// due, or a worker waits for its poll. A notification too many costs one empty claim.
func (c *dbClock) latest() time.Time {
	if c.fixed != nil {
		return c.fixed.Now().UTC()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.at.IsZero() {
		return time.Now().UTC()
	}
	e := time.Since(c.at)
	return c.base.Add(2*(c.half+clockMargin) + e + e/1000)
}

// dueBy reports whether a run that a claim may take from at on (Unix nanoseconds) may be
// due by now, so that the write notifies.
func (c *dbClock) dueBy(at int64) bool { return at <= nanos(c.latest()) }

// now is the database's time for this transaction, read at the first call and kept to its
// end. Every time the store writes comes from here;
// TestStoredTimesComeFromTheTransaction fails on any other source.
func (x *sqlTx) now() (time.Time, error) {
	if x.at.IsZero() {
		t, err := x.s.txNow(x.ctx, x.tx)
		if err != nil {
			return time.Time{}, err
		}
		x.at = t
	}
	return x.at, nil
}

// txNow is the database's time, read in tx. Use sqlTx.now where there is a sqlTx.
func (s *Store) txNow(ctx context.Context, tx *sql.Tx) (time.Time, error) { return s.timeOn(ctx, tx) }

// timeOn is the database's time read with q, or WithClock's.
func (s *Store) timeOn(ctx context.Context, q rowReader) (time.Time, error) {
	if s.clock.fixed != nil {
		return s.clock.fixed.Now().UTC(), nil
	}
	return s.clock.read(ctx, q)
}
