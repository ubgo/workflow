// Belongs to package directory: undo (package undo_test).

package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// Attempt 1 charges, and the courier fails. After a reset the provider refuses the same
// charge under the same key; the flow hears that an earlier attempt did it, and refunds.
// Undo must not give the money back once more.
func TestUndoSkipsWhatALaterAttemptGaveBack(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charges, refunds := 0, 0
	charge := act{name: "charge", keyed: true, book: b, runs: &charges, fail: func(string) error {
		if charges == 2 {
			return workflow.Permanent(errors.New("declined"))
		}
		return nil
	}}
	refund := act{name: "refund", keyed: true, runs: &refunds}
	var heard error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			heard = err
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
	if err := run(); err == nil || charges != 1 || refunds != 0 {
		t.Fatalf("setting, attempt 1: %v, %d charges, %d refunds", err, charges, refunds)
	}
	if err := run(workflow.ResetFrom("charge#0")); err == nil || charges != 2 || refunds != 1 {
		t.Fatalf("setting, attempt 2: %v, %d charges, %d refunds", err, charges, refunds)
	}
	if heard == nil || !strings.Contains(heard.Error(), "an earlier attempt did it under the same key") {
		t.Fatalf("setting: the flow heard %v", heard)
	}
	plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(plan.Effects) != 0 {
		t.Errorf("the plan undoes %+v, and the flow gave the charge back itself", plan.Effects)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if err != nil {
		t.Fatalf("undo: %v", err)
	}
	if got := b.list(); len(got) != 0 || slices.ContainsFunc(res.Undone, func(k string) bool { return strings.Contains(k, "charge#0") }) {
		t.Errorf("given back a second time: %v (undone %v)", got, res.Undone)
	}
}
