package enginetest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestOperatorLeaseEndFreesTheKey: an operator that takes a done run for a
// reset and dies holds the run's key only for its lease (design 6.10). A
// start of the key after the lease ends creates a new run, and the late
// operator's reset and give-back are refused with ErrLeaseLost and change
// nothing (round 3 review I1).
func TestOperatorLeaseEndFreesTheKey(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		nr := func() engine.NewRun {
			return engine.NewRun{ID: journal.NewRunID(), Flow: "op-key", Key: "acct-1", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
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
		cs, _, err := be.Claim(ctx, engine.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
			Flows: map[string]engine.ServedFlow{"op-key": {Versions: []engine.ServedVersion{{Version: 1}}}}})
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
		cs, _, err = be.Claim(ctx, engine.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
			Flows: map[string]engine.ServedFlow{"op-key": {Versions: []engine.ServedVersion{{Version: 1}}}}})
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
