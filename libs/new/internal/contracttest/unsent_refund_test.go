package contracttest

import (
	"cmp"
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// TestARefundThatCouldNotBeSentWasMadeAgain: an earlier attempt gave the payment back, or may
// have. This one makes the same refund, whose time is over, so nothing is sent and the flow
// goes on. A Do and a Call count alike: the code still makes the refund, so the run ends
// done. With another refund owed, which the code does not make, it stops as changed.
func TestARefundThatCouldNotBeSentWasMadeAgain(t *testing.T) {
	late := workflow.Timeout(-time.Hour)
	back := workflow.Define("gives-back", func(workflow.Ctx, string) (string, error) { return "", nil })
	refund := keyedAct("refund", func(context.Context, string) (string, error) { return "", nil })
	pay := func(context.Context) (string, error) { return "paid", nil }
	for name, c := range map[string]struct {
		kind   journal.Kind
		action string
		refund func(ctx workflow.Ctx) error
	}{
		"a Do": {journal.KindDo, "refund", func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "refund", refund, "p1", late)
			return err
		}},
		"a Call": {journal.KindCall, "gives-back", func(ctx workflow.Ctx) error {
			_, err := workflow.Call(ctx, "refund", back, "p1", late)
			return err
		}},
	} {
		fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := workflow.Run(ctx, "pay", pay); err != nil {
				return "", err
			}
			paid, _ := workflow.LastCall(ctx)
			if err := c.refund(workflow.Compensating(ctx, paid)); err == nil {
				t.Errorf("setting, %s: the refund was sent", name)
			}
			return "goes on", nil
		})
		pass := func(owed ...journal.OwedCall) (journal.PassResult, journal.InlineStore) {
			st, now := journal.NewMemoryJournal(), time.Unix(1000, 0)
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "order", Version: 1, Input: []byte(`"o"`), Now: now})
			if err != nil {
				t.Fatal(err)
			}
			b.Instance, b.Owed = "i", owed
			return fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: now, Codec: codec.JSON()}), st
		}
		res, st := pass()
		r := refundIn(t, st)
		request := cmp.Or(r.Request, r.Meant)
		if res.End != journal.PassDone || request == "" {
			t.Fatalf("setting, %s: %s, %v, the refund stands for %q", name, res.End, res.Err, request)
		}
		owed := journal.OwedCall{Key: "refund#0", Request: request, Attempt: 1, Kind: c.kind, Action: c.action, Keyed: c.kind == journal.KindDo, Effect: "pay#0"}
		if res, _ := pass(owed); res.End != journal.PassDone {
			t.Errorf("%s made again and not sent: %s, %v, want done", name, res.End, res.Err)
		}
		owed.Request += "x"
		if res, _ := pass(owed); res.End != journal.PassChanged {
			t.Errorf("%s, and another is owed: %s, %v, want changed", name, res.End, res.Err)
		}
	}
}
