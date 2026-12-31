package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The first try sends the charge and loses the reply. The second says a definite no before
// it reads its key. The flow hears that the no does not speak for the charge; what an After
// and the saved record are told of the same call should not deny that.
func TestAnAfterHearsOfACallWhatItsFlowHears(t *testing.T) {
	st, n := journal.NewMemoryJournal(), 0
	act := tryAct(true, func(ctx context.Context) (string, error) {
		if n++; n == 1 {
			callKey(ctx)
			return "", errLost
		}
		return "", workflow.Permanent(errors.New("the customer is closed"))
	})
	var heard, watched error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Do(ctx, "charge", act, in, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Nanosecond}))
		heard = err
		return "", err
	})
	hook := workflow.Hook(workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) { watched = r.Err }})
	_, err := workflow.RunInline(bg, fl, "o", workflow.Store(st), workflow.RunIDOf("r"), hook)
	if n != 2 || err == nil || heard == nil || watched == nil || workflow.IsPermanent(heard) {
		t.Fatalf("setting: %d tries, the run %v, the flow heard %v, the After %v", n, err, heard, watched)
	}
	if workflow.IsPermanent(watched) {
		t.Errorf("the charge may stand: IsPermanent is false for the flow (%v) and true for the After (%v)", heard, watched)
	}
}
