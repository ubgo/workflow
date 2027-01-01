package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// An action without a key: the reply of its first try is lost, and the second try charges.
// The flow gives back the charge that it knows of. The first try may have charged too, so
// nobody may say that all is back: undo asks a person, as it does without the refund.
func TestARefundOfOneTryDoesNotSpeakForTheOther(t *testing.T) {
	twice := workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}
	for _, how := range []string{"a Do", "a Run", "a Do in a child", "a child that is a plain job"} {
		for name, c := range map[string]struct{ lost, refunds bool }{
			"one try, given back":                 {false, true},
			"a lost try, nothing given back":      {true, false},
			"a lost try, the second's given back": {true, true},
		} {
			t.Run(how+"/"+name, func(t *testing.T) {
				ctx, tries := context.Background(), 0
				charge := act{name: "charge", book: &book{}, runs: &tries, fail: func(string) error {
					if c.lost && tries == 1 {
						return errors.New("no reply")
					}
					return nil
				}}
				do := func(ctx workflow.Ctx, in string) (string, error) {
					return workflow.Do(ctx, "charge", charge, in, workflow.Retry(twice))
				}
				inDo := workflow.Define("pay", do)
				inBody := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) { return charge.Run(ctx, in) }, workflow.JobRetry(twice))
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (id string, err error) {
					switch how {
					case "a Do":
						id, err = do(ctx, in)
					case "a Run":
						id, err = workflow.Run(ctx, "charge", func(ctx context.Context) (string, error) { return charge.Run(ctx, in) }, workflow.Retry(twice))
					case "a Do in a child":
						id, err = workflow.Call(ctx, "pay", inDo, in)
					default:
						id, err = workflow.Call(ctx, "pay", inBody, in)
					}
					if err != nil {
						return "", err
					}
					if c.refunds {
						paid, _ := workflow.LastCall(ctx)
						if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, id); err != nil {
							return "", err
						}
					}
					return "", workflow.Permanent(errors.New("no courier goes there"))
				})
				store := newStore()
				_, failed := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
				if failed == nil || !strings.Contains(failed.Error(), "no courier") || (tries == 2) != c.lost {
					t.Fatalf("setting: %v after %d tries", failed, tries)
				}
				if workflow.IsPermanent(failed) != (c.refunds && !c.lost) {
					t.Errorf("the order's error is %q, permanent %v", failed, workflow.IsPermanent(failed))
				}
				plan, err := undo.Plan(ctx, store, "o", actions(t, charge))
				if how == "a Run" && !(c.lost && c.refunds) { // which undo cannot give back, so it says that it passes it by
					if passed := slices.Equal(plan.Passed, []string{"charge#0"}); err != nil || passed != c.lost {
						t.Errorf("undo passes by %q, %v", plan.Passed, err)
					}
					return
				}
				at := map[string]string{"a Do": "charge#0", "a Run": "charge#0", "a Do in a child": "pay#0/charge#0", "a child that is a plain job": "pay#0/~body"}[how]
				var not *undo.NotCoveredError
				if refused := errors.As(err, &not) && slices.Equal(not.Keys, []string{at}); refused != c.lost {
					t.Errorf("undo.Plan: %v; a lost try %v", err, c.lost)
				}
				if _, err := undo.Plan(ctx, store, "o", actions(t, charge), undo.Skip(at)); c.lost && err != nil {
					t.Errorf("a person looked, and undo still refuses: %v", err)
				}
			})
		}
	}
}
