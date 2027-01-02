package contracttest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Attempt 1 of an order calls a payment child, which charges 10, gives them back itself and
// ends done. The order fails, and a reset with KeepDone leaves that child as it is. Now the
// order asks for 20 at the same place, and that child is refused before it did anything.
// Nothing stands of either, and the first child said so at its end, so the flow hears a plain
// no and may take another card. When the 10 were kept, the no is no plain one.
func TestAnOlderChildThatGaveAllBackIsNotSaidToStand(t *testing.T) {
	for name, givesBack := range map[string]bool{"it gave the 10 back": true, "it kept the 10": false} {
		t.Run(name, func(t *testing.T) {
			z, amount, charged := newScripted(t), "10", 0
			var heard error
			bank := keyedAct("bank", func(ctx context.Context, amount string) (string, error) {
				_ = callKey(ctx)
				if amount == "20" {
					return "", errNo
				}
				charged++
				return "charged", nil
			})
			back := keyedAct("back", func(ctx context.Context, _ string) (string, error) { return callKey(ctx), nil })
			pay := workflow.Define("pay", func(ctx workflow.Ctx, amount string) (string, error) {
				if _, err := workflow.Do(ctx, "bank", bank, amount); err != nil {
					return "", err
				}
				if givesBack {
					call, _ := workflow.LastCall(ctx)
					return workflow.Do(workflow.Compensating(ctx, call), "back", back, amount)
				}
				return "paid", nil
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, heard = workflow.Call(ctx, "pay", pay, amount); heard != nil {
					return "", heard
				}
				return "", errors.New("the order stops")
			})

			_, _ = z.run(order)
			v, err := z.st.View(bg, "o")
			i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == "pay#0" })
			if err != nil || heard != nil || charged != 1 || i < 0 || v.Records[i].NothingLeft != givesBack {
				t.Fatalf("setting: the first child ends done and tells whether something is left: %+v, %v, %v, charged %d", v.Records, err, heard, charged)
			}
			again := journal.ResetRequest{From: "pay#0", KeepDone: true}
			if err := z.reset(again); err != nil {
				t.Fatalf("setting: %v", err)
			}
			amount = "20"
			_, _ = z.run(order)
			if heard == nil || !strings.Contains(heard.Error(), "pay#0") || charged != 1 {
				t.Fatalf("setting: the 20 are refused: %v, charged %d", heard, charged)
			}
			if got := workflow.IsPermanent(heard); got != givesBack {
				t.Errorf("the flow hears a plain no: %v, want %v: %v", got, givesBack, heard)
			}
			if got := strings.Contains(heard.Error(), "an earlier attempt"); got == givesBack {
				t.Errorf("the flow hears of an earlier attempt: %v, want %v: %v", got, !givesBack, heard)
			}
		})
	}
}
