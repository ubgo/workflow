package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Attempt 1 is refused. Attempt 2 charges under the next key, and a child of it still runs
// when the operator resets. Attempt 3 is refused under that same key, hears that an earlier
// attempt did it, and refunds. Then the child of attempt 2 ends: its end goes to the history
// of attempt 2. That end is no reason to give the money back again.
func TestALateEndOfAChildDoesNotHideARefund(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charges, refunds := 0, 0
	charge := act{name: "charge", keyed: true, book: b, runs: &charges, fail: func(string) error {
		if charges != 2 {
			return workflow.Permanent(errors.New("declined"))
		}
		return nil
	}}
	refund := act{name: "refund", keyed: true, runs: &refunds}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			if workflow.IsPermanent(err) { // nothing was charged
				return "", err
			}
			ref, ok := workflow.LastCall(ctx)
			if !ok {
				return "", errors.New("no last call")
			}
			if _, rerr := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); rerr != nil {
				return "", errors.Join(err, rerr)
			}
			return "", err
		}
		return workflow.Run(ctx, "courier", func(context.Context) (string, error) { return "", errors.New("courier gone") }, workflow.ReadOnly())
	})
	store := newStore()
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("order-1"))...)
		return err
	}
	for attempt, more := range [][]workflow.InlineOption{nil, {workflow.ResetFrom("charge#0")}, {workflow.ResetFrom("charge#0")}} {
		wantRefunds := attempt / 2 // the third attempt alone refunds
		if err := run(more...); err == nil || charges != attempt+1 || refunds != wantRefunds {
			t.Fatalf("setting, attempt %d: %v, %d charges, %d refunds", attempt+1, err, charges, refunds)
		}
	}
	planned := func() int {
		t.Helper()
		plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		return len(plan.Effects)
	}
	if n := planned(); n != 0 {
		t.Fatalf("setting: before the late end the plan already undoes %d effects", n)
	}
	v, err := store.View(ctx, "order-1")
	if err != nil {
		t.Fatal(err)
	}
	late := journal.Address{Instance: v.Instance, Attempt: 2, Key: "ship#0"}
	if _, err := store.Deliver(ctx, "order-1", journal.Record{ID: late.EndSignal(), DeliveryID: "late", Output: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	after, err := store.View(ctx, "order-1")
	if err != nil {
		t.Fatal(err)
	}
	kept := 0
	for _, s := range after.Past {
		for _, r := range s.Records {
			if r.ID == late.EndSignal() && s.Attempt == 2 {
				kept++
			}
		}
	}
	if kept != 1 {
		t.Fatalf("setting: the history of attempt 2 has the late end %d times", kept)
	}
	if n := planned(); n != 0 {
		t.Errorf("after the late end the plan undoes %d effects, and the flow gave the charge back itself", n)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil {
		t.Fatalf("undo: %v", err)
	}
	if got := b.list(); len(got) != 0 {
		t.Errorf("given back a second time: %v", got)
	}
}
