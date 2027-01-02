package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
)

// An After hears Snoozed of a try that runs again, and not of a call that fails at once though
// a Snooze is in its error: a metric would count the failure as a pause.
func TestACallThatFailedIsNotHeardAsSnoozed(t *testing.T) {
	no, pause := errors.New("no"), workflow.Snooze(time.Millisecond)
	for name, c := range map[string]struct {
		err       error
		isSnoozed bool
	}{
		"the setting: a snooze":                 {pause, true},
		"the setting: a no":                     {workflow.Permanent(no), false},
		"a no around a snooze":                  {workflow.Permanent(pause), false},
		"a no beside a snooze, which has a say": {errors.Join(workflow.Permanent(no), pause), true},
		"the setting: an error":                 {no, false},
	} {
		t.Run(name, func(t *testing.T) {
			tries := 0
			var heard []workflow.CallResult
			fl := workflow.Define("pays", func(ctx workflow.Ctx, _ int) (int, error) {
				return workflow.Run(ctx, "pay", func(context.Context) (int, error) {
					if tries++; tries == 1 {
						return 0, c.err
					}
					return 1, nil
				}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			})
			_, err := workflow.RunInline(t.Context(), fl, 0, workflow.Hook(workflow.Hooks{
				After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) { heard = append(heard, r) },
			}))
			if (err == nil) != c.isSnoozed || (tries == 2) != c.isSnoozed || len(heard) != tries { // one try only: a snooze alone is not counted
				t.Fatalf("setting: %d tries, %d heard, %v", tries, len(heard), err)
			}
			if heard[0].Snoozed != c.isSnoozed {
				t.Errorf("the After of the first try hears Snoozed %v, want %v", heard[0].Snoozed, c.isSnoozed)
			}
		})
	}
}
