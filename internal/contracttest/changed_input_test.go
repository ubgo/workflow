package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// An order charges 10. After a reset it reads its amount again, asks for 20 at the same
// place, and the bank refuses that. The 10 stand, or may, so the flow must not hear that
// nothing was done: it would pay with another card beside them. The plan says of the first
// charge that another amount is taken beside it. A no is a plain one when the first charge
// was refused too, and when a person gave the call a new key.
func TestARefusedChargeOfAnotherAmountIsNoPlainNo(t *testing.T) {
	for name, c := range map[string]struct {
		first error // what the first charge got
		next  bool  // the last reset names the call in NextKey
		plain bool
		says  string // what the flow reads
	}{
		"the first was taken":     {says: "an earlier attempt did it with another input"},
		"the first got no answer": {first: errLost, says: "an earlier attempt sent it with another input and got no answer"},
		"the first was refused":   {first: errNo, plain: true},
		"a person gave a new key": {next: true, plain: true},
	} {
		for where, inChild := range map[string]bool{"a call": false, "a child": true} {
			t.Run(name+", "+where, func(t *testing.T) {
				st, attempt := journal.NewMemoryJournal(), 0
				var heard error
				bank := keyedAct("bank", func(ctx context.Context, amount string) (string, error) {
					_ = callKey(ctx)
					switch {
					case amount == "20":
						return "", errNo
					case c.first != nil:
						return "", c.first
					}
					return "charged", nil
				})
				charge := func(ctx workflow.Ctx, amount string) (string, error) {
					return workflow.Do(ctx, "bank", bank, amount, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
				}
				child := workflow.Define("pay", charge)
				fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
					amount := "10"
					if attempt > 1 {
						amount = "20"
					}
					var err error
					if inChild {
						_, err = workflow.Call(ctx, "charge", child, amount)
					} else {
						_, err = workflow.Do(ctx, "charge", bank, amount, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
					}
					if heard = err; err != nil {
						return "", err
					}
					return "", errors.New("the parcel is lost")
				})
				run := func(more ...workflow.InlineOption) {
					attempt++
					if _, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...); err == nil {
						t.Fatalf("setting: attempt %d fails", attempt)
					}
				}
				run()
				again := []workflow.InlineOption{workflow.ResetFrom("charge#0")}
				if c.next {
					again = append(again, workflow.NextKey("charge#0"))
				}
				run(again...)
				if heard == nil || !errors.Is(heard, errNo) && !strings.Contains(heard.Error(), errNo.Error()) {
					t.Fatalf("setting: the 20 are refused: %v", heard)
				}
				if got := workflow.IsPermanent(heard); got != c.plain {
					t.Errorf("the flow hears a plain no: %v, want %v: %v", got, c.plain, heard)
				}
				if inChild {
					c.says = strings.Replace(c.says, "sent it with another input and got no answer", "started it with another input, and work of that run stands or may", 1)
				}
				if !strings.Contains(heard.Error(), c.says) {
					t.Errorf("the flow reads %q, want it to say %q", heard, c.says)
				}

				v, err := st.View(bg, "r")
				if err != nil {
					t.Fatal(err)
				}
				read := func(id journal.RunID) (journal.View, error) { return st.View(bg, id) }
				plan, err := journal.PlanReset(v, journal.ResetRequest{From: "charge#0"}, read)
				if err != nil {
					t.Fatal(err)
				}
				told := strings.Join(append(plan.Notes, plan.Unknown...), "\n")
				if !c.plain && !strings.Contains(told, "attempt 1") {
					t.Errorf("the plan does not name the charge of attempt 1:\n%s", told)
				}
				if c.first == nil && !c.next && !strings.Contains(told, "with another") {
					t.Errorf("the plan does not say that another amount is taken beside the first:\n%s", told)
				}
			})
		}
	}
}
