package enginetest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestALateWriteOnARunACallerCancelled: a worker stalls, its run is asked to
// stop, and the next claim ends it as cancelled. Nothing the stalled worker sends
// later is taken (lateWrites): its lease is not the run's any more.
func TestALateWriteOnARunACallerCancelled(t *testing.T) {
	check := func(t *testing.T, b viewed, clk *clock.Fake) {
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
		callKid(t, b, got[0])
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
		lateWrites(t, b, got[0])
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

// TestALateWriteOnRunsThatManyClaimsCancel: more runs than one claim ends as dead
// are asked to stop while their worker stalls. In memory the same claim meets the
// rest as runs to take, and ends them there. In SQL no claim takes such a run: the
// next claims end them. Late writes on each are refused, whichever way it ended.
func TestALateWriteOnRunsThatManyClaimsCancel(t *testing.T) {
	const (
		runs = 24
		dead = 16 // deadMax of sqlstore: how many one claim ends
	)
	check := func(t *testing.T, b viewed, clk *clock.Fake, first int) {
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
			callKid(t, b, c)
			if _, err := b.Cancel(ctx, c.Row.ID); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(time.Minute)
		ended := map[journal.RunID]bool{}
		for claims := 1; len(ended) < runs; claims++ {
			before, begun := len(ended), time.Now()
			if taken, _, err := b.Claim(ctx, req); err != nil || len(taken) != 0 {
				t.Fatalf("claim %d took %d cancelled runs, %v", claims, len(taken), err)
			}
			took := time.Since(begun)
			for _, c := range got {
				v, err := b.View(ctx, c.Row.ID)
				if err != nil {
					t.Fatal(err)
				}
				if v.Status == journal.RunCancelled && !ended[c.Row.ID] {
					ended[c.Row.ID] = true
					lateWrites(t, b, c)
				}
			}
			t.Logf("claim %d ended %d runs", claims, len(ended)-before)
			// A claim of the store that worked for a second (deadBudget) may leave the rest to the next.
			if claims == 1 && len(ended) != first && (len(ended) > first || took < time.Second) {
				t.Errorf("the first claim ended %d runs in %v, want %d", len(ended), took, first)
			}
			if len(ended) == before {
				t.Fatalf("claim %d ended no run; %d of %d are ended", claims, before, runs)
			}
		}
	}
	t.Run("memory", func(t *testing.T) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		check(t, memory.New(memory.WithClock(clk)), clk, runs)
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		check(t, e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend(), clk, dead)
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
		late(t, "Put", first.Put(ctx, "o", b.Lease, lateRecord()))
		if v, err := next.View(ctx, "o"); err != nil || len(v.Records) != 0 {
			t.Errorf("the cancelled run got %d records, %v", len(v.Records), err)
		}
	})
}

func lateRecord() journal.Record {
	return journal.Record{Key: "ship#0", ID: "ship", Kind: journal.KindDo, Status: journal.StatusRunning, Attempt: 1, Request: "late"}
}

// viewed is a backend whose runs can be read whole.
type viewed interface {
	backend.Backend
	View(context.Context, journal.RunID) (journal.View, error)
}

const kidCall = "kids#0"

// callKid saves the call that starts a child, under the lease while it is good. The
// start itself comes late: without the call it would be refused for that alone.
func callKid(t *testing.T, b viewed, c backend.Claimed) {
	t.Helper()
	if err := b.Put(t.Context(), c.Row.ID, c.Lease, journal.Record{Key: kidCall, ID: "kids", Kind: journal.KindCall, Action: "plan",
		Status: journal.StatusWaiting, Attempt: c.Begun.Attempt}); err != nil {
		t.Fatal(err)
	}
}

// lateWrites sends each write of a pass under the lease of c, whose run was
// cancelled: a Put, a Renew, the start of a child and a Settle. Each is ErrLeaseLost
// and changes nothing.
func lateWrites(t *testing.T, b viewed, c backend.Claimed) {
	t.Helper()
	ctx, run := t.Context(), c.Row.ID
	before, err := b.View(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	late(t, "Put", b.Put(ctx, run, c.Lease, lateRecord()))
	_, err = b.Renew(ctx, run, c.Lease, time.Minute)
	late(t, "Renew", err)
	kid := childRun(c, kidCall, "kid-of-"+string(run), 0, 0)
	_, err = b.Create(ctx, kid)
	late(t, "Create of a child", err)
	done := doneSettle
	done.Run = run
	_, err = b.Settle(ctx, c.Lease, done)
	late(t, "Settle", err)

	if after, err := b.View(ctx, run); err != nil || after.Status != before.Status || len(after.Records) != len(before.Records) {
		t.Errorf("after the late writes the run is %s with %d records, %v; it was %s with %d",
			after.Status, len(after.Records), err, before.Status, len(before.Records))
	}
	if _, err := b.Get(ctx, workflow.RunRef{Flow: kid.Flow, Key: kid.Key}); !errors.Is(err, journal.ErrNotFound) {
		t.Errorf("the child of a late start: %v; want ErrNotFound", err)
	}
}

func late(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("the late %s: %v; want ErrLeaseLost", what, err)
	}
}
