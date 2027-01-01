package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The first attempt paid for cart A at pay#0, and left that payment at work. A reset gives
// that place to cart B and asks the payment of A to stop, which first ends the step it is in:
// it asks for a refund, and nobody knows what came of it. Then the order comes to cart A again
// at pay#1. The start of that child is refused, and so is every reset that would only come to
// the same refusal.
func TestTheChildOfACallThatMovedMayHaveGivenBack(t *testing.T) {
	r := newRig(t)
	b := newBank()
	var second atomic.Bool
	labels, printed := make(chan struct{}), make(chan struct{})
	next := workflow.NewSignal[string]("next")
	pay := workflow.Define("mc-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "B" {
			return out{}, nil
		}
		if _, err := workflow.Do(ctx, "card", bankAct("card", b.charge), v); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		err := ro(ctx, "label", func() error {
			close(labels)
			<-printed
			return errC
		})
		_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund", keyedFn{"refund", func(context.Context, in) (out, error) { return out{}, errLostReply }}, v)
		return out{}, err
	})
	order := workflow.Define("mc-order", func(ctx workflow.Ctx, v in) (out, error) {
		if !second.Load() {
			return workflow.Call(ctx, "pay", pay, in{ID: "A"}, workflow.Detach(), workflow.Timeout(100*time.Millisecond))
		}
		if _, err := workflow.Call(ctx, "pay", pay, in{ID: "B"}); err != nil {
			return out{}, err
		}
		if _, err := workflow.Wait(ctx, "on", next); err != nil {
			return out{}, err
		}
		return workflow.Call(ctx, "pay", pay, in{ID: "A"})
	}, workflow.Accepts(next))
	r.worker(r.eng, defs(pay, order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err == nil {
		t.Fatal("setting: the first attempt did not fail")
	}
	recv(t, labels, "the label of the first payment")
	first := r.only("mc-pay")
	second.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"}); err != nil {
		t.Fatal(err)
	}
	close(printed)
	r.eventually("the first payment to end", func() bool { return r.status(first).Ended() })
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), next, "now"); err != nil {
		t.Fatal(err)
	}
	r.eventually("the order to stop at pay#1", func() bool { return r.status(h.Ref()) == journal.RunChanged })
	for name, req := range map[string]journal.ResetRequest{
		"as it is": {From: "pay#1"}, "under a new key": {From: "pay#1", NextKey: []string{"pay#1"}},
	} {
		p, err := r.eng.PlanReset(r.ctx, h.Ref(), req)
		var no *journal.ForwardError
		if !errors.As(err, &no) || !strings.Contains(err.Error(), "pay#0/refund#0") {
			t.Errorf("a reset from pay#1 %s: %v, notes %q; want it refused for pay#0/refund#0", name, err, p.Notes)
			continue
		}
		for _, w := range no.Ways {
			if w.Reset == nil {
				continue
			}
			if _, err := r.eng.PlanReset(r.ctx, h.Ref(), *w.Reset); err != nil {
				t.Errorf("the way %q is refused too: %v", w, err)
			}
		}
	}
}
