package enginetest_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// slotLine is a key with one slot: a run that holds it until it is let go, and an
// engine whose flow wait asks for it too.
type slotLine struct {
	wait       workflow.Flow[int, int] // name+"-wait"
	waiter     *engine.Engine
	stopWaiter func()               // stops the worker that serves wait
	held       workflow.Handle[int] // the run that holds the slot
	release    chan struct{}        // closed: it ends
}

// newSlotLine starts the holder, waits until it runs, and starts a worker for the
// waiters.
func newSlotLine(t *testing.T, ctx context.Context, s *sqlstore.Store, name string) *slotLine {
	t.Helper()
	l := &slotLine{release: make(chan struct{})}
	inHold := make(chan struct{}, 1)
	key := func(int) string { return name + ":k" }
	hold := workflow.Define(name+"-hold", func(ctx workflow.Ctx, i int) (int, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (int, error) {
			inHold <- struct{}{}
			select {
			case <-l.release:
				return i, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	}).LimitBy(1, key)
	l.wait = workflow.Define(name+"-wait", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).LimitBy(1, key)
	holder := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("holder"))
	startWorker(t, ctx, holder, hold)
	held, err := hold.Start(ctx, holder, 0)
	if err != nil {
		t.Fatal(err)
	}
	l.held = held
	arrives(t, ctx, inHold, "the holder to run")
	l.waiter = engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("waiter"))
	l.stopWaiter = startWorker(t, ctx, l.waiter, l.wait)
	return l
}

// startWaiter starts a run that asks for the slot.
func (l *slotLine) startWaiter(t *testing.T, ctx context.Context, i int) workflow.RunRef {
	t.Helper()
	h, err := l.wait.Start(ctx, l.waiter, i)
	if err != nil {
		t.Fatal(err)
	}
	return h.Ref()
}

// free lets the holder end, and waits for its result.
func (l *slotLine) free(t *testing.T, ctx context.Context) {
	t.Helper()
	close(l.release)
	if _, err := l.held.Result(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestFreedSlotWakesFewWaiters: a key with a cap of one and n runs
// waiting for it. When the holder ends, only as many waiters as there are
// free slots become claimable, not all n: a slot's cost
// does not grow with the waiters.
func TestFreedSlotWakesFewWaiters(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		n := scaleN()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := e.Table(loc, "runs")
		line := newSlotLine(t, ctx, s, "scale")
		first := string(line.startWaiter(t, ctx, 1).ID)
		isBlocked := "SELECT COUNT(*) FROM " + table + " WHERE id = " + ph(e, 1) + " AND blocked IS NOT NULL AND claim_at IS NULL"
		until(t, ctx, "the waiter to wait for the key", func() bool {
			var blocked int
			_ = s.DB().QueryRowContext(ctx, isBlocked, first).Scan(&blocked)
			return blocked == 1
		})
		line.stopWaiter()
		cloneRun(t, s, table, first, n-1)
		began := time.Now()
		line.free(t, ctx)
		freed := time.Since(began)
		var woken int
		q := "SELECT COUNT(*) FROM " + table + " WHERE flow = 'scale-wait' AND claim_at IS NOT NULL"
		if err := s.DB().QueryRowContext(ctx, q).Scan(&woken); err != nil {
			t.Fatal(err)
		}
		t.Logf("%d waiters: the holder's end made %d claimable; from its release to its result %s", n, woken, freed.Round(time.Millisecond))
		if woken != 1 {
			t.Fatalf("one freed slot made %d of %d waiters claimable, want 1", woken, n)
		}
	})
}

// cancelWoken cancels every waiter of the flow "leave-wait" that can be claimed now.
func cancelWoken(t *testing.T, ctx context.Context, s *sqlstore.Store, table string, by *engine.Engine) (cancelled []workflow.RunID) {
	t.Helper()
	q := "SELECT id FROM " + table + " WHERE flow = 'leave-wait' AND claim_at IS NOT NULL AND status = 'queued'"
	rows, err := s.DB().QueryContext(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		cancelled = append(cancelled, workflow.RunID(id))
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatal(err)
	}
	for _, id := range cancelled {
		if err := by.Cancel(ctx, workflow.RunRef{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	return cancelled
}

// TestWokenWaitersThatLeaveWakeTheNext: waiters made claimable by a freed
// slot that are cancelled before a claim takes them pass the wake to the
// next waiters, so every waiter left still runs.
func TestWokenWaitersThatLeaveWakeTheNext(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const n = 30
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := e.Table(loc, "runs")
		line := newSlotLine(t, ctx, s, "leave")
		var refs []workflow.RunRef
		for i := range n {
			refs = append(refs, line.startWaiter(t, ctx, i))
		}
		countBlocked := "SELECT COUNT(*) FROM " + table + " WHERE flow = 'leave-wait' AND blocked IS NOT NULL AND claim_at IS NULL"
		until(t, ctx, "every waiter to wait for the key", func() bool {
			var c int
			_ = s.DB().QueryRowContext(ctx, countBlocked).Scan(&c)
			return c == n
		})
		line.stopWaiter()
		line.free(t, ctx)
		// Cancel every waiter the freed slot made claimable, in turn, before any
		// claim takes it; then a fresh worker must still run every one left.
		cancelled := map[workflow.RunID]bool{}
		for range 3 {
			for _, id := range cancelWoken(t, ctx, s, table, line.waiter) {
				cancelled[id] = true
			}
		}
		if len(cancelled) == 0 || len(cancelled) >= n {
			t.Fatalf("%d of %d waiters were claimable to cancel; the test needs some, not all", len(cancelled), n)
		}
		fresh := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("fresh"))
		startWorker(t, ctx, fresh, line.wait)
		for _, r := range refs {
			if cancelled[r.ID] {
				continue
			}
			if _, err := line.wait.Attach(fresh, r).Result(ctx); err != nil {
				t.Fatalf("waiter %s: %v", r.ID, err)
			}
		}
	})
}

// TestClaimPassesOverABadRow: a due run whose row cannot be read (a state
// that does not decode, as a newer release's might) is passed over; the
// runs after it are claimed and run, and the bad row is left as it is.
func TestClaimPassesOverABadRow(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := e.Table(loc, "runs")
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
		spoil := "UPDATE " + table + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
		for _, id := range bad {
			if _, err := s.DB().ExecContext(ctx, spoil, []byte("{not json"), id); err != nil {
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
		q := "SELECT COUNT(*) FROM " + table + " WHERE flow = 'bad-row' AND status = 'queued' AND claim_at IS NOT NULL"
		if err := s.DB().QueryRowContext(ctx, q).Scan(&left); err != nil {
			t.Fatal(err)
		}
		if left != len(bad) {
			t.Fatalf("%d bad rows left queued and claimable later, want %d", left, len(bad))
		}
	})
}

// TestMeasureClaimPassesOverUnservedPins (measured): a claim for version 2 of
// a flow with n due runs pinned to version 1, which no worker serves, costs
// about what it costs with none.
func TestMeasureClaimPassesOverUnservedPins(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		n := scaleN()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := e.Table(loc, "runs")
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
		t.Logf("a claim for version 2: %s with one due run of version 1, %s with %d",
			base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+50*time.Millisecond {
			t.Fatalf("a claim with %d due runs of an unserved version took %s, against %s with one", n+1, backlog, base)
		}
	})
}
