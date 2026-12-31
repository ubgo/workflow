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
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestOperatorLeaseEndFreesTheKey: an operator that takes a done run for a
// reset and dies holds the run's key only for its lease (design 6.10). A
// start of the key after the lease ends creates a new run, and the late
// operator's reset and give-back are refused with ErrLeaseLost and change
// nothing.
func TestOperatorLeaseEndFreesTheKey(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		nr := func() backend.NewRun {
			return backend.NewRun{ID: journal.NewRunID(), Flow: "op-key", Key: "acct-1", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
				InputFP: "sha256:op-key/acct-1", Codec: "json", KeyHash: "sha256", Version: 1}
		}
		create := func() workflow.RunID {
			t.Helper()
			cs, err := be.Create(ctx, nr())
			if err != nil {
				t.Fatal(err)
			}
			return cs[0].ID
		}
		old := create()
		cs, _, err := be.Claim(ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
			Flows: map[string]backend.ServedFlow{"op-key": {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil || len(cs) != 1 {
			t.Fatalf("claim: %d runs, %v", len(cs), err)
		}
		if _, err := be.Settle(ctx, cs[0].Lease, journal.Settlement{Run: old, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
			t.Fatal(err)
		}
		lease, err := be.AcquireForOperator(ctx, old) // the operator's process dies here
		if err != nil {
			t.Fatal(err)
		}
		if got := create(); got != old {
			t.Fatalf("a start while the operator holds the done run made run %s, want the held run %s", got, old)
		}
		clk.Advance(6 * time.Minute) // past the operator lease
		next := create()
		if next == old {
			t.Fatalf("a start after the operator lease ended returned the old run %s: its key is held for good", old)
		}
		if _, err := be.Reset(ctx, old, lease, journal.ResetRequest{From: journal.FromBody, Now: clk.Now()}); !errors.Is(err, journal.ErrLeaseLost) {
			t.Fatalf("a reset under the ended operator lease: %v, want ErrLeaseLost", err)
		}
		if _, err := be.Settle(ctx, lease, journal.Settlement{Run: old, Abandon: true}); !errors.Is(err, journal.ErrLeaseLost) {
			t.Fatalf("a give-back under the ended operator lease: %v, want ErrLeaseLost", err)
		}
		for id, want := range map[workflow.RunID]journal.RunStatus{old: journal.RunDone, next: journal.RunQueued} {
			r, err := be.Get(ctx, workflow.RunRef{ID: id})
			if err != nil || r.Status != want {
				t.Fatalf("run %s: %s, %v; want %s", id, r.Status, err, want)
			}
		}
		if r, err := be.Get(ctx, workflow.RunRef{Flow: "op-key", Key: "acct-1"}); err != nil || r.ID != next {
			t.Fatalf("the key names run %s (%v), want the new run %s", r.ID, err, next)
		}

		// With no start in between, the late reset is refused too: the lease's
		// time is up even though nothing moved its token on.
		cs, _, err = be.Claim(ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
			Flows: map[string]backend.ServedFlow{"op-key": {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil || len(cs) != 1 || cs[0].Row.ID != next {
			t.Fatalf("claim of the new run: %d runs, %v", len(cs), err)
		}
		if _, err := be.Settle(ctx, cs[0].Lease, journal.Settlement{Run: next, Status: journal.RunDone, Output: []byte(`2`)}); err != nil {
			t.Fatal(err)
		}
		lease, err = be.AcquireForOperator(ctx, next)
		if err != nil {
			t.Fatal(err)
		}
		clk.Advance(6 * time.Minute)
		if _, err := be.Reset(ctx, next, lease, journal.ResetRequest{From: journal.FromBody, Now: clk.Now()}); !errors.Is(err, journal.ErrLeaseLost) {
			t.Fatalf("a reset under an operator lease whose time is up: %v, want ErrLeaseLost", err)
		}
		if r, err := be.Get(ctx, workflow.RunRef{ID: next}); err != nil || r.Status != journal.RunDone {
			t.Fatalf("run %s after the refused reset: %s, %v; want done", next, r.Status, err)
		}
	})
}

// TestOperatorHoldsAWaitingRun: an operator's lease on a waiting run holds
// it like a worker's would: its due time passing under that lease does not
// let a worker claim it until the lease ends.
func TestOperatorHoldsAWaitingRun(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		nr := queuedRun("op", "sha256")
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, claimOf("op", 1))
		if err != nil || len(cs) != 1 {
			t.Fatalf("claim: %d, %v", len(cs), err)
		}
		now, err := be.Now(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := be.Settle(ctx, cs[0].Lease, journal.Settlement{Run: nr.ID, Status: journal.RunWaiting, DueAt: now.Add(300 * time.Millisecond)}); err != nil {
			t.Fatal(err)
		}
		if _, err := be.AcquireForOperator(ctx, nr.ID); err != nil {
			t.Fatal(err)
		}
		clk.Advance(600 * time.Millisecond)
		cs, _, err = be.Claim(ctx, claimOf("op", 1))
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 0 {
			t.Fatal("a worker claimed a waiting run an operator holds, once its due time passed")
		}
	})
}

// TestMoveMatchingLeavesOthersAlone (design 6.9): a move of the runs that
// saved no call neither moves nor waits for one that did (on Postgres another
// client holds its row).
func TestMoveMatchingLeavesOthersAlone(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		saved := r.create("plan")
		cs := r.claim(1, "plan")
		if err := r.be.Put(r.ctx, saved, cs[0].Lease, journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusDone, Attempt: 1}); err != nil {
			t.Fatal(err)
		}
		r.settle(cs[0], journal.Settlement{Status: journal.RunWaiting})
		fresh := r.create("plan")
		if _, err := r.be.Deliver(r.ctx, fresh, journal.Record{ID: "go", DeliveryID: "d1", Output: []byte(`1`), Codec: "json"}); err != nil {
			t.Fatal(err) // a kept signal is no saved call
		}
		if e.Name == "postgres" {
			tx, err := e.Open(t, r.loc).DB().BeginTx(r.ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+e.Table(r.loc, "runs")+" WHERE id = $1 FOR UPDATE", string(saved)); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		defer cancel()
		if n, err := r.be.MoveMatching(ctx, backend.MoveFilter{Flow: "plan", Pin: 1, NoRecords: true}, 2, 10); err != nil || n != 1 {
			t.Fatalf("moved %d runs (%v), want the one with no saved call", n, err)
		}
		for id, want := range map[workflow.RunID]int{saved: 1, fresh: 2} {
			if row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); err != nil || row.Pin != want {
				t.Errorf("run %s is pinned to %d (%v), want %d", id, row.Pin, err, want)
			}
		}
	})
}
