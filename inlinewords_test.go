package workflow_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A refused inline reset says how to go on, and each way works there: the refund
// nobody knows about is sent again under its own key, and a new run ships.
func TestInlineAnswersARefusal(t *testing.T) {
	st := journal.NewMemoryJournal()
	var ships atomic.Int32
	charges, refunds := map[string]bool{}, map[string]int{}
	fl := workflow.Define("words", func(ctx workflow.Ctx, _ string) (string, error) {
		once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
		if _, err := workflow.Do(ctx, "charge", tryAct{true, func(ctx context.Context) (string, error) {
			charges[callKey(ctx)] = true
			return "ok", nil
		}}, "x", once); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := workflow.Run(ctx, "ship", func(context.Context) (string, error) {
			if ships.Add(1) == 1 {
				return "", workflow.Permanent(errors.New("no courier"))
			}
			return "ok", nil
		}, once); err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, ref), "refund", tryAct{true, func(ctx context.Context) (string, error) {
				if refunds[callKey(ctx)]++; refunds[callKey(ctx)] == 1 {
					return "", errors.New("the reply was lost")
				}
				return "ok", nil
			}}, "x", once)
			return "", errors.Join(err, uerr)
		}
		return "shipped", nil
	})
	run := func(id workflow.RunID, o ...workflow.InlineOption) (string, error) {
		return workflow.RunInline(bg, fl, "x", append(o, workflow.Store(st), workflow.RunIDOf(id))...)
	}
	refused := func(from, way string) {
		t.Helper()
		_, err := run("r", workflow.ResetFrom(from))
		var no *journal.ForwardError
		if !errors.Is(err, workflow.ErrMisuse) || !errors.As(err, &no) || !slices.ContainsFunc(no.Ways, func(w string) bool { return strings.HasPrefix(w, way) }) {
			t.Fatalf("a reset from %s: %v, want the way on %q", from, err, way)
		}
	}
	if _, err := run("r"); err == nil {
		t.Fatal("it shipped at once")
	}
	refused("ship#0", "reset from refund#0, which sends it again under its own key")
	if _, err := run("r", workflow.ResetFrom("refund#0")); err == nil || strings.Contains(err.Error(), "lost") {
		t.Fatalf("the refund sent again: %v", err)
	}
	refused("refund#0", "start a new run, with a new RunIDOf")
	if out, err := run("r2"); err != nil || out != "shipped" || len(charges) != 2 || len(refunds) != 1 {
		t.Errorf("%q, %v, %d charges and %d refunds, want the new run's charge beside the first, and one refund", out, err, len(charges), len(refunds))
	}
	none := workflow.Define("none", func(workflow.Ctx, string) (string, error) { return "", nil })
	if _, err := workflow.RunInline(bg, none, "x", workflow.NextKey("a#0")); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "ResetFrom") {
		t.Errorf("NextKey without a reset: %v", err)
	}
}
