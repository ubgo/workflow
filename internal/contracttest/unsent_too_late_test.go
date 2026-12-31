package contracttest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// The input of a call could not be sealed, so nothing was sent. The call ends on the same
// definite no whether its policy allows no other try, or the worker comes back for that try
// only after the policy's Until.
func TestAnUnsentCallThatComesTooLateSentNothing(t *testing.T) {
	end := func(p workflow.RetryPolicy, late bool) (journal.Record, error) {
		ck, ran, waited := clock.NewFake(startOf2026), 0, false
		act := keyedAct("a", func(context.Context, string) (string, error) { ran++; return "", nil })
		fl := bodyFlow(func(c workflow.Ctx) (string, error) { return workflow.Do(c, "d", act, "x", workflow.Retry(p)) })
		r := runOn(journal.WithCodec(journal.NewMemoryJournal(), unsealable{}), fl, workflow.Clock(ck), workflow.Observe(func(e workflow.Observed) {
			if e.Record.Status == journal.StatusRetry && !waited {
				waited = true
				ck.Advance(time.Hour)
			}
		}))
		if waited != late || ran != 0 || len(r.view.Records) != 1 || r.view.Records[0].Status != journal.StatusFailed {
			t.Fatalf("setting: waited %v, ran %d times, %+v, %v", waited, ran, r.view.Records, r.err)
		}
		return r.view.Records[0], r.err
	}
	once, onceErr := end(workflow.RetryPolicy{Attempts: 1}, false)
	late, lateErr := end(workflow.RetryPolicy{Until: time.Minute, Initial: time.Second}, true)
	if !once.Definite || once.Unknown() {
		t.Fatalf("setting: with one try it is a definite no: %+v", once)
	}
	if !late.Definite || late.Unknown() {
		t.Errorf("nothing was sent, and the record says that it may have happened: definite %v, unknown %v, %v", late.Definite, late.Unknown(), lateErr)
	}
	if got, want := workflow.IsPermanent(lateErr), workflow.IsPermanent(onceErr); got != want {
		t.Errorf("the run that came too late ends permanent %v, and with one try %v: %v", got, want, lateErr)
	}
}
