package enginetest_test

import (
	"context"
	"errors"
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

// TestPauseWritesLiveRunsOnly: a pause writes only the live runs it covers, so
// its cost does not grow with the flow's history, and a stopped run that a
// reset makes live again during the pause reads the pause afresh: it waits
// until the unpause, then runs.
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

// TestPauseRacesCreate (Postgres): a run started while a pause of its queue begins is
// marked when the pause has returned, whichever of the two came first, and a run started
// while a pause ends keeps no mark of it. Three starts meet a pause for sure, the others
// race it. Also on a server, role or database whose default isolation is repeatable
// read.
func TestPauseRacesCreate(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	t.Run("read committed", func(t *testing.T) { pauseRacesCreate(t, enginetest.Postgres(dsn)) })
	t.Run("repeatable read by default", func(t *testing.T) { pauseRacesCreate(t, enginetest.Postgres(withDefaultIsolation(t, dsn))) })
}

// TestFreedSlotPassesOverPausedWaiters: a freed slot wakes the key's first
// waiters that a claim can take, so waiters of a paused flow, however many and
// however early, never use up the wake while a waiter of another flow waits
// beside the free slot. Twelve waiters of a paused flow queue ahead of one of
// another flow on a key of one slot; when the holder ends, the other flow's
// waiter must run.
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
// start of another flow, and a pause of another queue, have nothing to do with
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

// TestAPauseOfManyRuns (Postgres): the default queue is paused and unpaused over 20,000
// live runs. One of them runs, and renews its lease all the while. Trees of runs in the
// queue end from below and are cancelled from above: half of them beside the first pause,
// the others from its end on, beside the unpause. None of them fails, and the log says how
// long a pause and a renewal take.
func TestAPauseOfManyRuns(t *testing.T) {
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
	runner := planRun()
	r.add(runner)
	running := claimID(t, ctx, r.be, runner.ID)[runner.ID]
	before := enginetest.Deadlocks()
	over, unpausing := make(chan struct{}), make(chan struct{})
	pausedOnce := sync.OnceFunc(func() { close(unpausing) })
	var pauses, writes sync.WaitGroup
	var ends, cancels atomic.Int64
	var longest time.Duration
	changed := 0
	var slowest time.Duration
	pauses.Go(func() { // the running run
		for {
			began := time.Now()
			if _, err := r.be.Renew(ctx, running.Row.ID, running.Lease, time.Minute); err != nil {
				t.Errorf("a renewal beside the pauses: %v", err)
				return
			}
			slowest = max(slowest, time.Since(began))
			select {
			case <-over:
				return
			default:
			}
		}
	})
	pauses.Go(func() {
		defer pausedOnce() // also after an error
		for on := true; ; on = !on {
			began := time.Now()
			if err := r.be.SetPaused(ctx, backend.PauseTarget{}, on); err != nil {
				t.Errorf("pause %v: %v", on, err)
				return
			}
			longest = max(longest, time.Since(began))
			changed++
			pausedOnce()
			select {
			case <-over:
				if changed >= 2 {
					return
				}
			default:
			}
		}
	})
	wait := func(tree int) {
		if tree%2 == 1 {
			<-unpausing
		}
	}
	for i, o := range trees {
		writes.Go(func() {
			wait(i)
			for _, c := range o.live {
				done := doneSettle
				done.Run = c.Row.ID
				if _, err := r.be.Settle(ctx, c.Lease, done); err == nil {
					ends.Add(1)
				} else if !errors.Is(err, journal.ErrLeaseLost) {
					t.Errorf("tree %d: an end below: %v", i, err)
				}
			}
		})
		writes.Go(func() {
			wait(i)
			if _, err := r.be.Cancel(ctx, o.child); err == nil {
				cancels.Add(1)
			} else if !errors.Is(err, workflow.ErrRunEnded) {
				t.Errorf("tree %d: the cancel: %v", i, err)
			}
		})
	}
	writes.Wait()
	close(over)
	pauses.Wait()
	t.Logf("%d changes of the pause over 20,000 live runs, the longest took %v; the slowest renewal took %v; %d ends and %d cancels went through",
		changed, longest.Round(time.Millisecond), slowest.Round(time.Millisecond), ends.Load(), cancels.Load())
	if ends.Load() == 0 || cancels.Load() == 0 {
		t.Errorf("%d ends and %d cancels went through beside the pauses, want some of each", ends.Load(), cancels.Load())
	}
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks: a pause waits for a run while it holds another", n)
	}
}
