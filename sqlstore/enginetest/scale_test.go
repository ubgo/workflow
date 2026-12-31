package enginetest_test

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// runsTable is the runs table of a store each opened at loc.
func runsTable(e enginetest.Engine, loc string) string {
	if e.Name == "postgres" {
		return loc + "runs"
	}
	return sqlstore.DefaultTablePrefix + "runs"
}

// ph is the n-th placeholder of the engine's dialect.
func ph(e enginetest.Engine, n int) string {
	if e.Name == "postgres" {
		return "$" + strconv.Itoa(n)
	}
	return "?"
}

// cloneRun copies the row of run tmpl n times in one statement, as rows of
// their own ids and no key: a backlog made at the speed of the database. A
// clone is never begun (its state names tmpl), only read by the claim index.
func cloneRun(t *testing.T, s *sqlstore.Store, table, tmpl string, n int) {
	t.Helper()
	ctx := context.Background()
	rows, err := s.DB().QueryContext(ctx, "SELECT * FROM "+table+" WHERE 1 = 0")
	if err != nil {
		t.Fatal(err)
	}
	cols, err := rows.Columns()
	_ = rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	sel := make([]string, len(cols))
	for i, c := range cols {
		switch c {
		case "id":
			sel[i] = "'c' || i"
		case "key_hash", "key_ref":
			sel[i] = "NULL"
		default:
			sel[i] = c
		}
	}
	q := "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < " + strconv.Itoa(n) + ") INSERT INTO " + table +
		" (" + strings.Join(cols, ", ") + ") SELECT " + strings.Join(sel, ", ") + " FROM " + table + ", n WHERE id = '" + tmpl + "'"
	if _, err := s.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
}

// scaleN is the size of a scale test's backlog: 100,000 under
// WFTEST_MEASURE, 2,000 otherwise.
func scaleN() int {
	if os.Getenv(envMeasure) != "" {
		return 100_000
	}
	return 2_000
}

// startWorker runs a worker of eng serving flows until the test ends or the
// returned stop is called.
func startWorker(t *testing.T, ctx context.Context, eng *engine.Engine, flows ...workflow.Definition) (stop func()) {
	t.Helper()
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(wctx) }()
	var once atomic.Bool
	stop = func() {
		if once.Swap(true) {
			return
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}
	t.Cleanup(stop)
	return stop
}

// until asks cond until it holds or ctx ends. cond must ask the database: that
// round trip is all that lies between two tries. What the test's own process
// knows is waited for by a bell.
func until(t *testing.T, ctx context.Context, what string, cond func() bool) {
	t.Helper()
	if err := asked(ctx, cond); err != nil {
		t.Fatalf("waiting for %s: %v", what, err)
	}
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
	for {
		rung := b.next() // before the look: no change is missed
		if cond() {
			return
		}
		select {
		case <-rung:
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		}
	}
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

// TestFreedSlotWakesFewWaiters: a key with a cap of one and n runs
// waiting for it. When the holder ends, only as many waiters as there are
// free slots become claimable, not all n: a slot's cost
// does not grow with the waiters.
func TestFreedSlotWakesFewWaiters(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		n := scaleN()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := runsTable(e, loc)
		release := make(chan struct{})
		inHold := make(chan struct{}, 1)
		key := func(int) string { return "scale:k" }
		hold := workflow.Define("scale-hold", func(ctx workflow.Ctx, i int) (int, error) {
			return workflow.Run(ctx, "hold", func(ctx context.Context) (int, error) {
				inHold <- struct{}{}
				select {
				case <-release:
					return i, nil
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			})
		}).LimitBy(1, key)
		wait := workflow.Define("scale-wait", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).LimitBy(1, key)
		holder := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("holder"))
		startWorker(t, ctx, holder, hold)
		a, err := hold.Start(ctx, holder, 0)
		if err != nil {
			t.Fatal(err)
		}
		arrives(t, ctx, inHold, "the holder to run")
		waiter := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("waiter"))
		stopWaiter := startWorker(t, ctx, waiter, wait)
		b, err := wait.Start(ctx, waiter, 1)
		if err != nil {
			t.Fatal(err)
		}
		until(t, ctx, "the waiter to wait for the key", func() bool {
			var blocked int
			_ = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE id = "+ph(e, 1)+" AND blocked IS NOT NULL AND claim_at IS NULL", string(b.Ref().ID)).Scan(&blocked)
			return blocked == 1
		})
		stopWaiter()
		cloneRun(t, s, table, string(b.Ref().ID), n-1)
		began := time.Now()
		close(release)
		if _, err := a.Result(ctx); err != nil {
			t.Fatal(err)
		}
		took := time.Since(began)
		var woken int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'scale-wait' AND claim_at IS NOT NULL").Scan(&woken); err != nil {
			t.Fatal(err)
		}
		t.Logf("%d waiters: the holder's end made %d claimable; from its release to its result %s", n, woken, took.Round(time.Millisecond))
		if woken != 1 {
			t.Fatalf("one freed slot made %d of %d waiters claimable, want 1", woken, n)
		}
	})
}

// TestWokenWaitersThatLeaveWakeTheNext: waiters made claimable by a freed
// slot that are cancelled before a claim takes them pass the wake to the
// next waiters, so every waiter left still runs.
func TestWokenWaitersThatLeaveWakeTheNext(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const n = 30
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := runsTable(e, loc)
		release := make(chan struct{})
		inHold := make(chan struct{}, 1)
		key := func(int) string { return "leave:k" }
		hold := workflow.Define("leave-hold", func(ctx workflow.Ctx, i int) (int, error) {
			return workflow.Run(ctx, "hold", func(ctx context.Context) (int, error) {
				inHold <- struct{}{}
				select {
				case <-release:
					return i, nil
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			})
		}).LimitBy(1, key)
		wait := workflow.Define("leave-wait", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).LimitBy(1, key)
		holder := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("holder"))
		startWorker(t, ctx, holder, hold)
		a, err := hold.Start(ctx, holder, 0)
		if err != nil {
			t.Fatal(err)
		}
		arrives(t, ctx, inHold, "the holder to run")
		waiter := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("waiter"))
		stopWaiter := startWorker(t, ctx, waiter, wait)
		var refs []workflow.RunRef
		for i := range n {
			h, err := wait.Start(ctx, waiter, i)
			if err != nil {
				t.Fatal(err)
			}
			refs = append(refs, h.Ref())
		}
		until(t, ctx, "every waiter to wait for the key", func() bool {
			var c int
			_ = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'leave-wait' AND blocked IS NOT NULL AND claim_at IS NULL").Scan(&c)
			return c == n
		})
		stopWaiter()
		close(release)
		if _, err := a.Result(ctx); err != nil {
			t.Fatal(err)
		}
		// Cancel every waiter the freed slot made claimable, in turn, before any
		// claim takes it; then a fresh worker must still run every one left.
		cancelled := map[workflow.RunID]bool{}
		for round := 0; round < 3; round++ {
			rows, err := s.DB().QueryContext(ctx, "SELECT id FROM "+table+" WHERE flow = 'leave-wait' AND claim_at IS NOT NULL AND status = 'queued'")
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for rows.Next() {
				var id string
				_ = rows.Scan(&id)
				ids = append(ids, id)
			}
			_ = rows.Close()
			for _, id := range ids {
				if err := waiter.Cancel(ctx, workflow.RunRef{ID: workflow.RunID(id)}); err != nil {
					t.Fatal(err)
				}
				cancelled[workflow.RunID(id)] = true
			}
		}
		if len(cancelled) == 0 || len(cancelled) >= n {
			t.Fatalf("%d of %d waiters were claimable to cancel; the test needs some, not all", len(cancelled), n)
		}
		fresh := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("fresh"))
		startWorker(t, ctx, fresh, wait)
		for _, r := range refs {
			if cancelled[r.ID] {
				continue
			}
			if _, err := wait.Attach(fresh, r).Result(ctx); err != nil {
				t.Fatalf("waiter %s: %v", r.ID, err)
			}
		}
	})
}

// TestClaimPassesOverABadRow: a due run whose row cannot be read (a state
// that does not decode, as a newer release's might) is passed over; the
// runs after it are claimed and run, and the bad row is left as it is.
func TestClaimPassesOverABadRow(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := runsTable(e, loc)
		fl := workflow.Define("bad-row", func(ctx workflow.Ctx, i int) (int, error) { return i, nil })
		starter := engine.New(s.Backend(), engine.StartOnly())
		var bad []string
		for i := range 12 { // more than a claim's slack
			h, err := fl.Start(ctx, starter, i)
			if err != nil {
				t.Fatal(err)
			}
			bad = append(bad, string(h.Ref().ID))
		}
		for _, id := range bad {
			if _, err := s.DB().ExecContext(ctx, "UPDATE "+table+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("{not json"), id); err != nil {
				t.Fatal(err)
			}
		}
		later(t, ctx, s.Backend()) // the good run is due after every bad one
		good, err := fl.Start(ctx, starter, 99)
		if err != nil {
			t.Fatal(err)
		}
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond))
		startWorker(t, ctx, eng, fl)
		rctx, rcancel := context.WithTimeout(ctx, 30*time.Second)
		defer rcancel()
		if got, err := fl.Attach(eng, good.Ref()).Result(rctx); err != nil || got != 99 {
			t.Fatalf("the run after the bad rows: %d, %v", got, err)
		}
		var left int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'bad-row' AND status = 'queued' AND claim_at IS NOT NULL").Scan(&left); err != nil {
			t.Fatal(err)
		}
		if left != len(bad) {
			t.Fatalf("%d bad rows left queued and claimable later, want %d", left, len(bad))
		}
	})
}

// TestMeasureClaimPassesOverUnservedPins (6.9, measured): a claim for version 2 of
// a flow with n due runs pinned to version 1, which no worker serves, costs
// about what it costs with none.
func TestMeasureClaimPassesOverUnservedPins(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		n := scaleN()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := runsTable(e, loc)
		v1 := workflow.Define("pins", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }, workflow.Version(1))
		starter := engine.New(s.Backend(), engine.StartOnly())
		tmpl, err := v1.Start(ctx, starter, 0)
		if err != nil {
			t.Fatal(err)
		}
		req := backend.ClaimRequest{Node: "pins", Flows: map[string]backend.ServedFlow{"pins": {Versions: []backend.ServedVersion{{Version: 2}}}},
			Max: 10, Lease: time.Minute, LiveWithin: time.Minute}
		claim := func() time.Duration {
			const k = 20
			began := time.Now()
			for range k {
				got, _, err := s.Backend().Claim(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != 0 {
					t.Fatalf("a claim for version 2 took %d runs of version 1", len(got))
				}
			}
			return time.Since(began) / k
		}
		base := claim()
		cloneRun(t, s, table, string(tmpl.Ref().ID), n)
		backlog := claim()
		t.Logf("a claim for version 2: %s with one due run of version 1, %s with %d", base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+50*time.Millisecond {
			t.Fatalf("a claim with %d due runs of an unserved version took %s, against %s with one", n+1, backlog, base)
		}
	})
}
