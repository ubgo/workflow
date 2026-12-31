package enginetest_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestPauseWritesLiveRunsOnly: a pause writes only the live runs it covers,
// so its cost does not grow with the flow's history, and a stopped run that a reset makes live again during the pause
// reads the pause afresh: it waits until the unpause, then runs.
func TestPauseWritesLiveRunsOnly(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := e.Table(loc, "runs")
		var fail atomic.Bool
		var ran atomic.Int64
		pl := workflow.Define("pl", func(ctx workflow.Ctx, i int) (int, error) {
			ran.Add(1)
			if fail.Load() {
				return 0, errors.New("not yet")
			}
			return i, nil
		})
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("pl"))
		startWorker(t, ctx, eng, pl)
		for i := range 3 { // history: three done runs
			h, err := pl.Start(ctx, eng, i)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(ctx); err != nil {
				t.Fatal(err)
			}
		}
		fail.Store(true)
		h, err := pl.Start(ctx, eng, 7)
		if err != nil {
			t.Fatal(err)
		}
		until(t, ctx, "the run to fail", func() bool {
			row, err := eng.Get(ctx, h.Ref())
			return err == nil && row.Status == journal.RunFailed
		})
		if err := eng.Pause(ctx, backend.PauseTarget{Flow: "pl"}); err != nil {
			t.Fatal(err)
		}
		var touched int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'pl' AND paused = 1").Scan(&touched); err != nil {
			t.Fatal(err)
		}
		if touched != 0 {
			t.Fatalf("the pause wrote %d stopped runs, want none", touched)
		}
		fail.Store(false)
		before := ran.Load()
		if err := eng.Reset(ctx, h.Ref(), journal.ResetRequest{From: journal.FromBody}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Idle(ctx); err != nil { // a claimable run would have run by then
			t.Fatal(err)
		}
		if n := ran.Load(); n != before {
			t.Fatalf("the reset run ran %d times while its flow was paused", n-before)
		}
		if err := eng.Unpause(ctx, backend.PauseTarget{Flow: "pl"}); err != nil {
			t.Fatal(err)
		}
		if got, err := h.Result(ctx); err != nil || got != 7 {
			t.Fatalf("after the unpause: %v, %v; want 7", got, err)
		}
	})
}

// TestPauseRacesCreate: on Postgres a run created while its queue is being
// paused must end paused or be created before the pause, never claimable
// in a paused queue.
// Also on a server, role or database whose default isolation is repeatable read.
func TestPauseRacesCreate(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	t.Run("read committed", func(t *testing.T) { pauseRacesCreate(t, enginetest.Postgres(dsn)) })
	t.Run("repeatable read by default", func(t *testing.T) { pauseRacesCreate(t, enginetest.Postgres(withDefaultIsolation(t, dsn))) })
}

// TestFreedSlotPassesOverPausedWaiters: a freed slot wakes the key's first
// waiters that a claim can take, so waiters of a paused flow, however many
// and however early, never use up the wake while a waiter of another flow
// waits beside the free slot. Twelve
// waiters of a paused flow queue ahead of one of another flow on a key of
// one slot; when the holder ends, the other flow's waiter must run.
func TestFreedSlotPassesOverPausedWaiters(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const ahead = 12
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := e.Table(loc, "runs")
		release := make(chan struct{})
		inHold := make(chan struct{}, 1)
		key := func(int) string { return "paused:k" }
		hold := workflow.Define("pw-hold", func(ctx workflow.Ctx, i int) (int, error) {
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
		pa := workflow.Define("pw-a", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).LimitBy(1, key)
		pb := workflow.Define("pw-b", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).LimitBy(1, key)
		holder := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("holder"))
		startWorker(t, ctx, holder, hold)
		h, err := hold.Start(ctx, holder, 0)
		if err != nil {
			t.Fatal(err)
		}
		arrives(t, ctx, inHold, "the holder to run")
		waiter := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node("waiter"))
		stopWaiter := startWorker(t, ctx, waiter, pa, pb)
		for i := range ahead {
			if _, err := pa.Start(ctx, waiter, i); err != nil {
				t.Fatal(err)
			}
		}
		until(t, ctx, "the paused flow's waiters to wait for the key", func() bool {
			var c int
			_ = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'pw-a' AND blocked IS NOT NULL AND claim_at IS NULL").Scan(&c)
			return c == ahead
		})
		b, err := pb.Start(ctx, waiter, 1)
		if err != nil {
			t.Fatal(err)
		}
		until(t, ctx, "the other flow's waiter to wait for the key", func() bool {
			var c int
			_ = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'pw-b' AND blocked IS NOT NULL AND claim_at IS NULL").Scan(&c)
			return c == 1
		})
		if err := waiter.Pause(ctx, backend.PauseTarget{Flow: "pw-a"}); err != nil {
			t.Fatal(err)
		}
		close(release)
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
		bctx, bcancel := context.WithTimeout(ctx, 20*time.Second)
		defer bcancel()
		if got, err := b.Result(bctx); err != nil || got != 1 {
			var woken int
			_ = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE flow = 'pw-a' AND claim_at IS NOT NULL").Scan(&woken)
			t.Fatalf("the other flow's waiter beside a free slot: %v, %v (paused waiters woken: %d)", got, err, woken)
		}
		stopWaiter()
	})
}

// TestAPauseHoldsUpOnlyItsOwnStarts (Postgres): the app's own transaction has started a
// run of one flow and is still open. A pause of that flow waits for it, as it must. A
// start of another flow and queue, and a pause of another queue, have nothing to do with
// either and do not wait.
func TestAPauseHoldsUpOnlyItsOwnStarts(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := e.Open(t, e.Loc(t))
	be := s.Backend()
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	report := newRun("reports", "reports")
	if _, err := be.StartTx(ctx, tx, report); err != nil {
		t.Fatal(err)
	}
	var holder int
	if err := tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&holder); err != nil {
		t.Fatal(err)
	}
	paused := make(chan error, 1)
	go func() { paused <- be.SetPaused(ctx, backend.PauseTarget{Flow: "reports"}, true) }()
	until(t, ctx, "the pause to wait for the open transaction", func() bool {
		var waits bool
		q := "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)))"
		err := s.DB().QueryRowContext(ctx, q, holder).Scan(&waits)
		return err == nil && waits
	})
	short, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	if _, err := be.Create(short, newRun("mail", "mail")); err != nil {
		t.Errorf("a start of another flow, while the pause of reports waits: %v", err)
	}
	if err := be.SetPaused(short, backend.PauseTarget{Queue: "slow"}, true); err != nil {
		t.Errorf("a pause of a queue nobody starts in, while the pause of reports waits: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-paused; err != nil {
		t.Fatal(err)
	}
	if cs, _, err := be.Claim(ctx, claimOf("reports", 1)); err != nil || len(cs) != 0 {
		t.Fatalf("a claim took %d runs of the paused flow, %v: the pause did not see the start it waited for", len(cs), err)
	}
}

// TestAPauseAndChildStartsMeetNoDeadlock (Postgres): two parents start children in the
// default queue while it is paused and unpaused. A start locks its parent, and a pause
// writes the parent's row, so a start that asked for the lock of its queue after that of
// its parent would close a circle with the pause.
func TestAPauseAndChildStartsMeetNoDeadlock(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	be := e.Open(t, e.Loc(t)).Backend()
	const kids = 60
	before := enginetest.Deadlocks()
	var starts, pauses sync.WaitGroup
	for range 2 {
		p := planRun()
		if _, err := be.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		c := claimID(t, ctx, be, p.ID)[p.ID]
		putChildCall(t, ctx, be, c, "kids#0", journal.KindSpawn)
		starts.Go(func() {
			for i := range kids {
				kid := childRun(c, "kids#0", "kid-"+string(p.ID)+"-"+strconv.Itoa(i), kids, i)
				if _, err := be.Create(ctx, kid); err != nil {
					t.Errorf("start child %d: %v", i, err)
					return
				}
			}
		})
	}
	over := make(chan struct{})
	pauses.Go(func() {
		for on := true; ; on = !on {
			select {
			case <-over:
				return
			default:
			}
			if err := be.SetPaused(ctx, backend.PauseTarget{}, on); err != nil {
				t.Errorf("pause %v: %v", on, err)
				return
			}
		}
	})
	starts.Wait()
	close(over)
	pauses.Wait()
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks: a start of a child takes a pause lock after a row", n)
	}
}

// TestAPauseOfManyRunsMeetsNoDeadlock (Postgres): the default queue is paused and
// unpaused over 20,000 live runs, while trees of runs in it end from below and are
// cancelled from above. A pause that wrote its rows in the order of an index met those
// writes in a circle, and could use up its tries.
func TestAPauseOfManyRunsMeetsNoDeadlock(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	r := newRig(t, ctx, e, nil)
	later := planRun()
	later.DueAt = time.Now().Add(time.Hour)
	r.add(later)
	cloneRun(t, r.s, e.Table(r.loc, "runs"), string(later.ID), 20_000)
	trees := make([]oldTree, 16)
	for i := range trees {
		trees[i] = newOldTree(&r)
	}
	before := enginetest.Deadlocks()
	over := make(chan struct{})
	var pauses, writes sync.WaitGroup
	var longest time.Duration
	changed := 0
	pauses.Go(func() {
		for on := true; ; on = !on {
			began := time.Now()
			if err := r.be.SetPaused(ctx, backend.PauseTarget{}, on); err != nil {
				t.Errorf("pause %v: %v", on, err)
				return
			}
			longest = max(longest, time.Since(began))
			changed++
			select {
			case <-over:
				return
			default:
			}
		}
	})
	for i, o := range trees {
		writes.Go(func() {
			for _, c := range o.live {
				done := doneSettle
				done.Run = c.Row.ID
				if _, err := r.be.Settle(ctx, c.Lease, done); err != nil && !errors.Is(err, journal.ErrLeaseLost) {
					t.Errorf("tree %d: an end below: %v", i, err)
				}
			}
		})
		writes.Go(func() {
			if _, err := r.be.Cancel(ctx, o.child); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
				t.Errorf("tree %d: the cancel: %v", i, err)
			}
		})
	}
	writes.Wait()
	close(over)
	pauses.Wait()
	t.Logf("%d changes of the pause over 20,000 live runs, the longest took %v", changed, longest.Round(time.Millisecond))
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks: a pause does not lock its runs in the lock order", n)
	}
}

// TestAMoveAndAPauseMeetNoDeadlock (Postgres): MoveMatching moves runs of a flow that
// are roots and children, and a pause of the flow writes the same runs meanwhile. A move
// that took them by id alone would lock a root before the child of another tree.
func TestAMoveAndAPauseMeetNoDeadlock(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	r := newRig(t, ctx, e, nil)
	const pairs = 60
	for i := range pairs { // the ids grow, so those of roots and children are mixed
		p := planRun()
		r.add(p)
		c := claimID(t, ctx, r.be, p.ID)[p.ID]
		putChildCall(t, ctx, r.be, c, "kid#0", journal.KindCall)
		kid := childRun(c, "kid#0", "kid-"+strconv.Itoa(i), 0, 0)
		kid.DueAt = time.Now().Add(time.Hour)
		r.add(kid)
		r.settle(c, journal.Settlement{Status: journal.RunWaiting})
	}
	before := enginetest.Deadlocks()
	over := make(chan struct{})
	var pauses sync.WaitGroup
	pauses.Go(func() {
		for on := true; ; on = !on {
			if err := r.be.SetPaused(ctx, backend.PauseTarget{Flow: "plan"}, on); err != nil {
				t.Errorf("pause %v: %v", on, err)
				return
			}
			select {
			case <-over:
				return
			default:
			}
		}
	})
	for pin := 1; pin <= 40; pin++ {
		if n, err := r.be.MoveMatching(ctx, backend.MoveFilter{Flow: "plan", Pin: pin}, pin+1, 2*pairs); err != nil || n != 2*pairs {
			t.Errorf("move from version %d: %d runs, %v; want %d", pin, n, err, 2*pairs)
			break
		}
	}
	close(over)
	pauses.Wait()
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks: a move does not lock its runs in the lock order", n)
	}
}
