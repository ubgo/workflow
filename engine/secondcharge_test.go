package engine_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// keyedCard is a provider that dedupes by key.
type keyedCard struct {
	mu      sync.Mutex
	charges map[string]int
}

func (c *keyedCard) Name() string { return "card.charge" }
func (c *keyedCard) Keyed() bool  { return true }
func (c *keyedCard) Run(ctx context.Context, v in) (out, error) {
	k, _ := workflow.CallKey(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.charges[k]++
	return out{N: 100}, nil
}

// An order is never charged twice without a person who said so. Attempt 1: pay
// charges the card, the courier fails for good. The operator
// resets from pay#0. Attempt 2: pay does not charge (its start is refused, or,
// the control, it fails before its charge) and the order voids what pay
// returned: nothing. Reset from pay#0 again, the obstacle gone.
func TestNoSecondChargeAfterARefusal(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		var phase atomic.Int32
		icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
			if refuse && q.Flow == "sc-pay" && phase.Load() == 1 {
				return workflow.RunRef{}, errBlocked
			}
			return next(ctx, q)
		}
		r := newRig(t, engine.InterceptStart(icp))
		card := &keyedCard{charges: map[string]int{}}
		pay := workflow.Define("sc-pay", func(ctx workflow.Ctx, v in) (out, error) {
			if _, err := workflow.Run(ctx, "risk", func(context.Context) (out, error) {
				if phase.Load() == 1 {
					return out{}, workflow.Permanent(errors.New("risk check down"))
				}
				return out{}, nil
			}); err != nil {
				return out{}, err
			}
			return workflow.Do(ctx, "charge", card, v)
		})
		order := workflow.Define("sc-order", func(ctx workflow.Ctx, v in) (out, error) {
			paid, err := workflow.Call(ctx, "pay", pay, v)
			ref, _ := workflow.LastCall(ctx)
			if err != nil {
				_, _ = workflow.Run(workflow.Compensating(ctx, ref), "void", func(context.Context) (out, error) { return paid, nil }) // nothing was returned: nothing to void
				return out{}, err
			}
			return workflow.Run(ctx, "courier", func(context.Context) (out, error) {
				if phase.Load() == 0 {
					return out{}, workflow.Permanent(errors.New("no courier"))
				}
				return out{N: 1}, nil
			})
		})
		r.worker(r.eng, defs(pay, order))
		h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
		if err != nil {
			t.Fatal(err)
		}
		_, e1 := h.Result(r.ctx)
		phase.Store(1)
		if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"}); err != nil {
			t.Fatal(err)
		}
		_, e2 := h.Result(r.ctx)
		phase.Store(2)
		re := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"})
		_, e3 := h.Result(r.ctx)
		card.mu.Lock()
		t.Logf("refused=%v: %v; %v; reset: %v; %v; charges %v", refuse, e1, e2, re, e3, card.charges)
		if !errors.Is(re, workflow.ErrMisuse) {
			t.Errorf("refused=%v: the reset over a charge that stands: %v, want ErrMisuse", refuse, re)
		}
		if len(card.charges) > 1 {
			t.Errorf("refused=%v: the customer was charged %d times for one order, and no reset was refused", refuse, len(card.charges))
		}
		card.mu.Unlock()
	}
}
