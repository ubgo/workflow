// Belongs to package directory: internal/contracttest (package contracttest).

package contracttest

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A charge of attempt 1 is refused under its key in attempt 2, and the flow gives it
// back there. Nothing of the run stands, so its own "refused" is a plain no: not
// "may still stand: charge#0".
func TestARefundInTheAttemptThatWasRefusedCounts(t *testing.T) {
	st, charges, refunds := journal.NewMemoryJournal(), 0, 0
	var keys []string
	charge := funcAct[string, string]{"charge", true, func(ctx context.Context, _ string) (string, error) {
		keys = append(keys, callKey(ctx))
		if charges++; charges == 2 {
			return "", errNo
		}
		return "charged", nil
	}}
	refund := funcAct[string, string]{"refund", true, func(ctx context.Context, _ string) (string, error) {
		_ = callKey(ctx)
		refunds++
		return "refunded", nil
	}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			ref, _ := workflow.LastCall(ctx)
			if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
				return "", err
			}
			return "", workflow.Permanent(errors.New("the order is refused, and the money is back"))
		}
		return workflow.Run(ctx, "courier", func(context.Context) (string, error) { return "", errLost }, workflow.ReadOnly())
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
		return err
	}
	_ = run()
	err := run(workflow.ResetFrom("charge#0"))
	if err == nil || charges != 2 || refunds != 1 || keys[0] != keys[1] {
		t.Fatalf("setting: %v, %d charges under %q, %d refunds", err, charges, keys, refunds)
	}
	if !workflow.IsPermanent(err) {
		t.Errorf("all was given back, and who waits for the run hears %v", err)
	}
	v, verr := st.View(bg, "r")
	if verr != nil {
		t.Fatal(verr)
	}
	seen := false
	for _, s := range v.Stands() {
		if s.Record.Key == "charge#0" {
			seen = true
			if !s.GivenBack {
				t.Errorf("charge#0 of attempt %d is listed as one that may stand", s.Attempt)
			}
		}
	}
	if !seen {
		t.Error("charge#0 is in no list")
	}
}
