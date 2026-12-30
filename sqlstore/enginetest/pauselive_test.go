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
// so its cost does not grow with the flow's history (6.9; M3 final review,
// I2), and a stopped run that a reset makes live again during the pause
// reads the pause afresh: it waits until the unpause, then runs.
func TestPauseWritesLiveRunsOnly(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		table := runsTable(e, loc)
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
