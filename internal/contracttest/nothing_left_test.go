package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Attempt 1 of an order calls a payment child, which charges 10 and gives them back itself.
// After a reset the order asks for 20 at the same place, and that child is refused before it
// did anything. Nothing stands of either, and the first child said so in its end, so the flow
// must hear a plain no and may take another card. The last case is the other side: the 10
// were kept, and the no is not plain.
func TestAnOlderChildThatGaveAllBackIsNotSaidToStand(t *testing.T) {
	for name, c := range map[string]struct {
		givesBack, ends bool // the first child gives the 10 back; it ends done
	}{
		"it gave back and failed":    {givesBack: true},
		"it gave back and was done":  {givesBack: true, ends: true},
		"it kept the 10 and is done": {ends: true},
	} {
		t.Run(name, func(t *testing.T) {
			st, attempt, charged, refunded := journal.NewMemoryJournal(), 0, 0, 0
			var heard error
			bank := keyedAct("bank", func(ctx context.Context, amount string) (string, error) {
				_ = callKey(ctx)
				if amount == "20" {
					return "", errNo
				}
				charged++
				return "charged", nil
			})
			back := keyedAct("back", func(ctx context.Context, _ string) (string, error) {
				_ = callKey(ctx)
				refunded++
				return "back", nil
			})
			pay := workflow.Define("pay", func(ctx workflow.Ctx, amount string) (string, error) {
				if _, err := workflow.Do(ctx, "bank", bank, amount); err != nil {
					return "", err
				}
				if c.givesBack {
					call, _ := workflow.LastCall(ctx)
					if _, err := workflow.Do(workflow.Compensating(ctx, call), "back", back, amount); err != nil {
						return "", err
					}
				}
				if !c.ends {
					return "", workflow.Permanent(errors.New("no parcel"))
				}
				return "ended", nil
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				amount := "10"
				if attempt > 1 {
					amount = "20"
				}
				if _, heard = workflow.Call(ctx, "pay", pay, amount); heard != nil {
					return "", heard
				}
				return "", errors.New("the order stops")
			})
			run := func(more ...workflow.InlineOption) {
				attempt++
				if _, err := workflow.RunInline(bg, order, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...); err == nil {
					t.Fatalf("setting: attempt %d fails", attempt)
				}
			}

			run()
			v, err := st.View(bg, "r")
			if err != nil {
				t.Fatal(err)
			}
			i := 0
			for i < len(v.Records) && v.Records[i].Key != "pay#0" {
				i++
			}
			if i == len(v.Records) || v.Records[i].NothingLeft != c.givesBack || charged != 1 || (refunded == 1) != c.givesBack {
				t.Fatalf("setting: the first child tells whether something is left: %+v, charged %d, given back %d", v.Records, charged, refunded)
			}
			if first := heard; !c.ends && !workflow.IsPermanent(first) {
				t.Fatalf("setting: the first child failed with a plain no: %v", first)
			}

			run(workflow.ResetFrom("pay#0"))
			if v, err = st.View(bg, "r"); err != nil {
				t.Fatal(err)
			}
			plan, err := journal.PlanReset(v, journal.ResetRequest{From: "pay#0"}, func(id workflow.RunID) (journal.View, error) { return st.View(bg, id) })
			if err != nil || len(plan.Unknown) != 0 {
				t.Errorf("the plan of the next reset asks about %q, %v, want nothing: everything had an answer", plan.Unknown, err)
			}
			if attempt != 2 || heard == nil || !strings.Contains(heard.Error(), "declined") || charged != 1 {
				t.Fatalf("setting: the 20 are refused: %v, charged %d", heard, charged)
			}
			if got := workflow.IsPermanent(heard); got != c.givesBack {
				t.Errorf("the flow hears a plain no: %v, want %v: %v", got, c.givesBack, heard)
			}
			if got := strings.Contains(heard.Error(), "an earlier attempt"); got == c.givesBack {
				t.Errorf("the flow hears of an earlier attempt: %v, want %v: %v", got, !c.givesBack, heard)
			}
		})
	}
}
