package enginetest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestALateWriteOnARunACallerCancelled: a worker stalls, its run is asked to
// stop, and the next claim ends it as cancelled. Nothing the stalled worker sends
// later is taken (design 6.5: every write is fenced).
func TestALateWriteOnARunACallerCancelled(t *testing.T) {
	check := func(t *testing.T, b interface {
		backend.Backend
		View(context.Context, journal.RunID) (journal.View, error)
	}, clk *clock.Fake) {
		ctx := context.Background()
		req := planClaim(1)
		req.Lease = time.Second
		nr := planRun()
		if _, err := b.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		got, _, err := b.Claim(ctx, req)
		if err != nil || len(got) != 1 {
			t.Fatal(len(got), err)
		}
		if _, err := b.Cancel(ctx, nr.ID); err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Minute)
		for range 3 {
			if _, _, err := b.Claim(ctx, req); err != nil {
				t.Fatal(err)
			}
		}
		if v, err := b.View(ctx, nr.ID); err != nil || v.Status != journal.RunCancelled {
			t.Fatal(v.Status, err)
		}
		late(t, b.Put(ctx, nr.ID, got[0].Lease, lateRecord()))
	}
	t.Run("memory", func(t *testing.T) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		check(t, memory.New(memory.WithClock(clk)), clk)
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		check(t, e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend(), clk)
	})
}

// TestALateWriteOnARunItsClaimCancelled: more runs than one claim ends as dead
// are asked to stop while their worker stalls, so the claim meets the rest as
// runs to take, and ends them there. Their late writes are refused too.
func TestALateWriteOnARunItsClaimCancelled(t *testing.T) {
	const runs = 24
	check := func(t *testing.T, b interface {
		backend.Backend
		View(context.Context, journal.RunID) (journal.View, error)
	}, clk *clock.Fake) {
		ctx := context.Background()
		req := planClaim(runs)
		req.Lease = time.Second
		for range runs {
			if _, err := b.Create(ctx, planRun()); err != nil {
				t.Fatal(err)
			}
		}
		got, _, err := b.Claim(ctx, req)
		if err != nil || len(got) != runs {
			t.Fatal(len(got), err)
		}
		for _, c := range got {
			if _, err := b.Cancel(ctx, c.Row.ID); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(time.Minute)
		if _, _, err := b.Claim(ctx, req); err != nil {
			t.Fatal(err)
		}
		ended := 0
		for _, c := range got {
			v, err := b.View(ctx, c.Row.ID)
			if err != nil {
				t.Fatal(err)
			}
			if v.Status == journal.RunCancelled {
				ended++
				late(t, b.Put(ctx, c.Row.ID, c.Lease, lateRecord()))
			}
		}
		if ended == 0 {
			t.Error("the claim ended no run")
		}
	}
	t.Run("memory", func(t *testing.T) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		check(t, memory.New(memory.WithClock(clk)), clk)
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		check(t, e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend(), clk)
	})
}

// TestALateWriteOnAnInlineRunThatWasCancelled is the same with RunInline's calls:
// the next process ends the run, and the first one goes on.
func TestALateWriteOnAnInlineRunThatWasCancelled(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, loc := context.Background(), e.Loc(t)
		first, next := e.Open(t, loc), e.Open(t, loc)
		req := journal.BeginRequest{Run: "o", Flow: "order", Version: 1, Input: []byte(`1`), InputFP: "f", Now: time.Now(), Inline: true}
		b, err := first.Begin(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := first.Backend().Cancel(ctx, "o"); err != nil {
			t.Fatal(err)
		}
		if b, err := next.Begin(ctx, req); err != nil || b.Status != journal.RunCancelled {
			t.Fatal(b.Status, err)
		}
		late(t, first.Put(ctx, "o", b.Lease, lateRecord()))
		if v, err := next.View(ctx, "o"); err != nil || len(v.Records) != 0 {
			t.Errorf("the cancelled run got %d records, %v", len(v.Records), err)
		}
	})
}

func lateRecord() journal.Record {
	return journal.Record{Key: "ship#0", ID: "ship", Kind: journal.KindDo, Status: journal.StatusRunning, Attempt: 1, Request: "late"}
}

func late(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("the late write: %v; want ErrLeaseLost", err)
	}
}
