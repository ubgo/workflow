package enginetest_test

import (
	"context"
	"errors"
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
// so its cost does not grow with the flow's history (6.9), and a stopped run that a reset makes live again during the pause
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
// waits beside the free slot (design 6.8). Twelve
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
