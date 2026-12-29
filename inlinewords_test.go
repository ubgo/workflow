package workflow_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What a refusal of an inline reset tells its operator to say can be said
// there: NextKey and KeepCompensated.
func TestInlineAnswersARefusal(t *testing.T) {
	for name, c := range map[string]struct {
		say     func(req journal.ResetRequest) []workflow.InlineOption
		charges int32
	}{
		"it was undone": {func(req journal.ResetRequest) []workflow.InlineOption {
			return []workflow.InlineOption{workflow.ResetFrom(req.From), workflow.NextKey(req.NextKey...)}
		}, 2},
		"it was not": {func(req journal.ResetRequest) []workflow.InlineOption {
			return []workflow.InlineOption{workflow.ResetFrom("ship#0"), workflow.KeepCompensated("charge#0")}
		}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			st := journal.NewMemoryJournal()
			var charges, ships atomic.Int32
			keys := map[string]bool{}
			fl := workflow.Define("words", func(ctx workflow.Ctx, _ string) (string, error) {
				once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
				if _, err := workflow.Do(ctx, "charge", tryAct{true, func(ctx context.Context) (string, error) {
					k, _ := workflow.CallKey(ctx)
					if !keys[k] {
						keys[k] = true
						charges.Add(1)
					}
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
					_, uerr := workflow.Do(workflow.Compensating(ctx, ref), "refund", tryAct{true, func(context.Context) (string, error) {
						return "", errors.New("the reply was lost")
					}}, "x", once)
					return "", errors.Join(err, uerr)
				}
				return "shipped", nil
			})
			run := func(o ...workflow.InlineOption) (string, error) {
				return workflow.RunInline(bg, fl, "x", append(o, workflow.Store(st), workflow.RunIDOf("r"))...)
			}
			if _, err := run(); err == nil {
				t.Fatal("it shipped at once")
			}
			_, err := run(workflow.ResetFrom("ship#0"))
			if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "nobody knows whether refund#0 undid charge#0") {
				t.Fatal(err)
			}
			if out, err := run(c.say(wayOn(t, err))...); err != nil || out != "shipped" || charges.Load() != c.charges {
				t.Errorf("%q, %v, %d charges, want %d", out, err, charges.Load(), c.charges)
			}
		})
	}
	fl := workflow.Define("none", func(workflow.Ctx, string) (string, error) { return "", nil })
	for _, o := range []workflow.InlineOption{workflow.NextKey("a#0"), workflow.KeepCompensated("a#0")} {
		if _, err := workflow.RunInline(bg, fl, "x", o); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "ResetFrom") {
			t.Errorf("without a reset: %v", err)
		}
	}
}
