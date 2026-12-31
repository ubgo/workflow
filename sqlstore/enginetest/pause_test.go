package enginetest_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestFreedSlotPassesOverPausedWaiters: a freed slot wakes the key's first
// waiters that a claim can take, so waiters of a paused flow, however many
// and however early, never use up the wake while a waiter of another flow
// waits beside the free slot (design 6.8; M3 final review, I1). Twelve
// waiters of a paused flow queue ahead of one of another flow on a key of
// one slot; when the holder ends, the other flow's waiter must run.
func TestFreedSlotPassesOverPausedWaiters(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const ahead = 12
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := runsTable(e, loc)
		release := make(chan struct{})
		var inHold atomic.Int64
		key := func(int) string { return "paused:k" }
		hold := workflow.Define("pw-hold", func(ctx workflow.Ctx, i int) (int, error) {
			return workflow.Run(ctx, "hold", func(ctx context.Context) (int, error) {
				inHold.Add(1)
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
		until(t, ctx, "the holder to run", func() bool { return inHold.Load() > 0 })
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
