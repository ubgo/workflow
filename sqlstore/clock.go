package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/clock"
)

// clockResync is how long a reading of the database's clock is trusted:
// between two reads it advances on this process's monotonic clock, which
// drifts by parts per million.
const clockResync = time.Minute

// dbClock is the database server's clock. Now reads it in one statement;
// now (the journal's clock, which takes no ctx) is the last reading plus
// the monotonic time since, read again before a write when it is older
// than clockResync. Lease ends and due times are never compared on it:
// statements compare them against the database's clock itself (C2).
type dbClock struct {
	db    *sql.DB
	query string
	fixed clock.Clock // WithClock: read in place of the database

	mu   sync.Mutex
	base time.Time     // the database's time at the midpoint of the last read, less the margin
	at   time.Time     // the local time then, with its monotonic reading
	half time.Duration // half the last read's round trip
}

func newDBClock(db *sql.DB, engine string) *dbClock {
	return &dbClock{db: db, query: nowQuery(engine)}
}

// nowQuery returns the server's time as Unix microseconds. On Postgres it
// is clock_timestamp(), not now(), which is the transaction's start (fresh
// review 3, M7). A SQLite file lives on one machine, whose clock it is.
func nowQuery(engine string) string {
	if engine == sqlb.DialectPostgres {
		return "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)"
	}
	return "SELECT CAST((julianday('now') - 2440587.5) * 86400000000.0 AS INTEGER)"
}

// read reads the database's clock once.
func (c *dbClock) read(ctx context.Context, q rowReader) (time.Time, error) {
	var us int64
	if err := q.QueryRowContext(ctx, c.query).Scan(&us); err != nil {
		return time.Time{}, fmt.Errorf("sqlstore: read the database clock: %w", err)
	}
	return time.UnixMicro(us).UTC(), nil
}

// Now is the backend's clock (engine.Backend.Now): the database's, read in
// one statement. An error is a store error; the caller never falls back to
// its own clock (M11).
func (s *Store) Now(ctx context.Context) (time.Time, error) {
	if s.clock.fixed != nil {
		return s.clock.fixed.Now().UTC(), nil
	}
	return s.readClock(ctx, laneWork)
}

// readClock reads the database's clock through the gate, in lane l.
func (s *Store) readClock(ctx context.Context, l lane) (t time.Time, err error) {
	err = s.single(ctx, l, func(ctx context.Context, q pooled) error {
		t, err = s.readClockOn(ctx, q)
		return err
	})
	return t, err
}

// rowReader is a pool or a transaction.
type rowReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) readClockOn(ctx context.Context, q rowReader) (time.Time, error) {
	sent := time.Now()
	t, err := s.clock.read(ctx, q)
	if err == nil {
		s.clock.record(t, sent, time.Since(sent)/2)
	}
	return t, err
}

// syncClock reads the database's clock, in lane l, when the last reading is
// stale.
func (s *Store) syncClock(ctx context.Context, l lane) error {
	if s.clock.fresh() {
		return nil
	}
	_, err := s.readClock(ctx, l)
	return err
}

// syncClockOn is syncClock on the caller's own transaction.
func (s *Store) syncClockOn(ctx context.Context, tx *sql.Tx) error {
	if s.clock.fresh() {
		return nil
	}
	_, err := s.readClockOn(ctx, tx)
	return err
}

// fresh reports whether the last reading is still trusted.
func (c *dbClock) fresh() bool {
	if c.fixed != nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.at.IsZero() && time.Since(c.at) < clockResync
}

// record keeps a reading taken half a round trip after sent.
func (c *dbClock) record(t, sent time.Time, half time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.base, c.at, c.half = t.Add(-half-clockMargin), sent.Add(half), half
}

// clockMargin keeps the estimate behind the database: a reading may have
// been taken anywhere in its round trip, so the estimate starts half a
// round trip and a millisecond back, and then runs a thousandth slower
// than the local clock (more than NTP ever slews it). A run created due
// now is then due at once for the next claim, which reads the database's
// own time; the estimate never runs ahead of it.
const clockMargin = time.Millisecond

// now is the database's time from the last reading. Before any reading it
// is the local clock: the store reads the database before its first write
// (syncClock), so a write never sees that.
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

// latest is the latest the database's time can be now: the last reading
// plus half its round trip, the margin and the time since, run a thousandth
// faster. now is the earliest. A write judges "due now" on latest, so a run
// due at a time just read from the database (Backend.Now) counts as due and
// its notification is sent; judged on now, a write within a millisecond of
// the reading found it a little in the future and sent none, and the worker
// waited for its poll. A notification too many costs one empty claim.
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

// dueBy reports whether a run claimable from at (Unix nanoseconds) may be
// claimable now, judged on latest: the write that made it so notifies.
func (c *dbClock) dueBy(at int64) bool { return at <= nanos(c.latest()) }

// now is the database's time for this transaction, read at its first
// call and kept for the rest of it: the one source of every time the store
// writes (a signal's arrival, a cancel, a resume, a lease end, a pause, a
// node's last claim, a start's creation; design 6.5, C2).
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

// txNow is the database's time read inside a transaction, for the writes
// that set a lease's end or compare due times against it (C2): the claim
// and the renewal.
func (s *Store) txNow(ctx context.Context, tx *sql.Tx) (time.Time, error) { return s.timeOn(ctx, tx) }

// timeOn is the database's time read with q.
func (s *Store) timeOn(ctx context.Context, q rowReader) (time.Time, error) {
	if s.clock.fixed != nil {
		return s.clock.fixed.Now().UTC(), nil
	}
	return s.clock.read(ctx, q)
}
