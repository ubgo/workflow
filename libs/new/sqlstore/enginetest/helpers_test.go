package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// until asks cond until it holds or ctx ends. cond must ask the database: that
// round trip is all that lies between two tries. What the test's own process
// knows is waited for by a bell.
func until(t *testing.T, ctx context.Context, what string, cond func() bool) {
	t.Helper()
	if err := asked(ctx, cond); err != nil {
		t.Fatalf("waiting for %s: %v", what, err)
	}
}

// within waits for ch at most quick, measured from since.
func within(t *testing.T, ch <-chan struct{}, since time.Time, what string) {
	t.Helper()
	select {
	case <-ch:
		t.Logf("%s after %v", what, time.Since(since).Round(time.Millisecond))
	case <-time.After(quick):
		t.Fatalf("%s not within %v under a %v poll: no wake-up reached the worker", what, quick, slowPoll)
	}
}

// slowPoll is far longer than any wait these tests allow, so a run picked up
// within quick was picked up by a wake-up, never by a poll.
const (
	slowPoll = 30 * time.Second
	quick    = 5 * time.Second
)

// bell is rung after each change of what a test watches in its own process.
type bell struct {
	mu   sync.Mutex
	rung chan struct{}
}

func (b *bell) next() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rung == nil {
		b.rung = make(chan struct{})
	}
	return b.rung
}

func (b *bell) ring() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rung != nil {
		close(b.rung)
		b.rung = nil
	}
}

// until looks at cond now and after each ring, until it holds or ctx ends.
func (b *bell) until(t *testing.T, ctx context.Context, what string, cond func() bool) {
	t.Helper()
	if err := b.wait(ctx, cond); err != nil {
		t.Fatalf("waiting for %s: %v", what, err)
	}
}

// wait is until for a goroutine that is not the test's.
func (b *bell) wait(ctx context.Context, cond func() bool) error {
	for {
		rung := b.next() // before the look: no change is missed
		if cond() {
			return nil
		}
		select {
		case <-rung:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ringAt rings at each notice of a run of one of the flows.
func (b *bell) ringAt(flows ...string) engine.Option {
	return engine.Observe(func(o workflow.Observed) {
		if slices.Contains(flows, o.Flow) {
			b.ring()
		}
	})
}

// heard is a pgnotify listener that counts its wake-ups, the one of the
// subscription included.
type heard struct {
	*pgnotify.Notifier
	n    atomic.Int64
	told bell
}

func (h *heard) Listen(ctx context.Context, channel string, wake func()) error {
	return h.Notifier.Listen(ctx, channel, func() { wake(); h.n.Add(1); h.told.ring() })
}

// atLeast waits for the n-th wake-up. The worker was woken by then.
func (h *heard) atLeast(t *testing.T, ctx context.Context, n int64, what string) {
	t.Helper()
	h.told.until(t, ctx, what, func() bool { return h.n.Load() >= n })
}

// waiting waits until the listener is subscribed and eng's worker, with nothing
// left to do, waits for a wake-up or its poll.
func (h *heard) waiting(t *testing.T, ctx context.Context, eng *engine.Engine) {
	t.Helper()
	h.atLeast(t, ctx, 1, "the store to listen")
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
}

func newHeard(db *sql.DB) *heard { return &heard{Notifier: pgnotify.New(db)} }

// ph is the n-th placeholder of the engine's dialect.
func ph(e enginetest.Engine, n int) string {
	if e.Name == "postgres" {
		return "$" + strconv.Itoa(n)
	}
	return "?"
}

// arrives waits for ch.
func arrives(t *testing.T, ctx context.Context, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", what, ctx.Err())
	}
}

// later waits until the database's clock has moved on, so that what is written
// next is due after what was written before: SQLite counts milliseconds.
func later(t *testing.T, ctx context.Context, be *sqlstore.Backend) {
	t.Helper()
	was, err := be.Now(ctx)
	if err != nil {
		t.Fatal(err)
	}
	until(t, ctx, "the database's clock to move on", func() bool { now, err := be.Now(ctx); return err == nil && now.After(was) })
}

// asked is until for a goroutine that is not the test's. It refuses a cond that
// answers faster than any database.
func asked(ctx context.Context, cond func() bool) error {
	const some = 5_000
	began := time.Now()
	for n := 1; !cond(); n++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if n == some && time.Since(began) < some*time.Microsecond {
			return errors.New("the condition does not ask the database: use a bell")
		}
	}
	return nil
}

// envMeasure runs the measurements, which take minutes and assert nothing
// but that they finish: WFTEST_MEASURE=1.
const envMeasure = "WFTEST_MEASURE"

// scaleN is the size of a scale test's backlog: 100,000 under
// WFTEST_MEASURE, 2,000 otherwise.
func scaleN() int {
	if os.Getenv(envMeasure) != "" {
		return 100_000
	}
	return 2_000
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// readCount is a counter of Postgres for one table: column of its row in view. The
// connection of db, which must be its only one, reports what it has read first.
func readCount(t *testing.T, ctx context.Context, db *sql.DB, view, column, table string) (n int64) {
	t.Helper()
	for _, q := range []string{"SELECT pg_stat_force_next_flush()", "SELECT pg_stat_clear_snapshot()"} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	q := "SELECT COALESCE(SUM(" + column + "), 0)::bigint FROM " + view + " WHERE relname = $1"
	if err := db.QueryRowContext(ctx, q, table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// wholeReads is how often the one connection of db has read a table from end to end.
func wholeReads(t *testing.T, ctx context.Context, db *sql.DB, table string) int64 {
	t.Helper()
	return readCount(t, ctx, db, "pg_stat_user_tables", "seq_scan", table)
}

// wholeReadShows fails the test when a read of the whole table does not move the count
// of wholeReads: a count that stands still would let every test of it pass.
func wholeReadShows(t *testing.T, ctx context.Context, db *sql.DB, table string) {
	t.Helper()
	before := wholeReads(t, ctx, db, table)
	for _, q := range []string{"SET enable_indexscan = off", "SET enable_indexonlyscan = off", "SET enable_bitmapscan = off", "SELECT COUNT(*) FROM " + table} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if wholeReads(t, ctx, db, table) == before {
		t.Fatalf("a read of the whole of %s is not counted: the counts of this test say nothing", table)
	}
}
