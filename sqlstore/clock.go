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
	base time.Time // the database's time at the midpoint of the last read
	at   time.Time // the local time then, with its monotonic reading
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
func (c *dbClock) read(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (time.Time, error) {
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
	t, err := s.clock.read(ctx, s.db)
	if err == nil {
		s.clock.record(t, time.Now(), 0)
	}
	return t, err
}

// sync reads the database's clock when the last reading is stale.
func (c *dbClock) sync(ctx context.Context) error {
	if c.fixed != nil {
		return nil
	}
	c.mu.Lock()
	fresh := !c.at.IsZero() && time.Since(c.at) < clockResync
	c.mu.Unlock()
	if fresh {
		return nil
	}
	sent := time.Now()
	t, err := c.read(ctx, c.db)
	if err != nil {
		return err
	}
	c.record(t, sent, time.Since(sent)/2)
	return nil
}

// record keeps a reading taken half a round trip after sent.
func (c *dbClock) record(t, sent time.Time, half time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.base, c.at = t.Add(-half-clockMargin), sent.Add(half)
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
// (sync), so a write never sees that.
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

// txNow is the database's time read inside a transaction, for the writes
// that set a lease's end or compare due times against it (C2): the claim
// and the renewal.
func (s *Store) txNow(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	if s.clock.fixed != nil {
		return s.clock.fixed.Now().UTC(), nil
	}
	return s.clock.read(ctx, tx)
}
