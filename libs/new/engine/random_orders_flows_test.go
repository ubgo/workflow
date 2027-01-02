package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// The flows of a story's shop (see TestRandomOrdersOnTheEngine): another run may
// call the order, the order calls pay, and pay a leaf or spawns some. An order that
// fails gives back what was paid.

const (
	leafName   = "lf-leaf"
	refundName = "lf-back"
	payName    = "lf-pay"
	orderName  = "lf-order"
	topName    = "lf-top"
)

// sigGo is what a leaf or a refund may wait for.
var sigGo = workflow.NewSignal[in]("go")

// leafFlow is a charge below pay.
func (s *orderSim) leafFlow() workflow.Flow[in, out] {
	return workflow.Define(leafName, func(ctx workflow.Ctx, v in) (out, error) {
		if err := gate(ctx, s.choices.leafWaits); err != nil {
			return out{}, err
		}
		return s.doCharge(ctx, "leaf/"+v.ID, v)
	}, workflow.Accepts(sigGo))
}

// refundFlow gives back what refundOf says.
func (s *orderSim) refundFlow() workflow.Flow[in, out] {
	return workflow.Define(refundName, func(ctx workflow.Ctx, v in) (out, error) {
		if err := gate(ctx, s.choices.refundWaits); err != nil {
			return out{}, err
		}
		what, run, _ := strings.Cut(v.ID, ":")
		o, err := workflow.Do(ctx, "back", s.refundAction("back", whose(what), workflow.RunID(run)), v, s.retry())
		if err != nil {
			return o, err
		}
		return o, s.mayFail(ctx, "receipt", 6)
	}, workflow.Accepts(sigGo))
}

// refundOf is the input of a refundFlow.
func refundOf(what whose, run workflow.RunID) in { return in{ID: string(what) + ":" + string(run)} }

// payFlow charges for the cart, has more charged below it, and may do both again in
// a second month. When something fails after the charge it gives its own back.
func (s *orderSim) payFlow(leaf, refund workflow.Flow[in, out]) workflow.Flow[in, out] {
	var self workflow.Flow[in, out]
	self = workflow.Define(payName, func(ctx workflow.Ctx, v in) (out, error) {
		price, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) {
			if s.rand(3) == 2 {
				return "100", nil
			}
			return "90", nil
		}, workflow.ReadOnly())
		if err != nil {
			return out{}, err
		}
		if _, err = s.doCharge(ctx, "pay/"+v.ID+"/"+price, in{ID: v.ID + "/" + price}); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if err = s.leaves(ctx, leaf, v); err == nil {
			err = s.mayFail(ctx, "label", 3)
		}
		if err != nil {
			s.undo(workflow.Compensating(ctx, paid), s.choices.own, s.choices.ownOpts, refund, ownCharge, workflow.Info(ctx).Ref.ID)
			return out{}, err
		}
		if s.choices.secondMonth && !strings.HasSuffix(v.ID, "+") {
			return out{}, self.ContinueAsNew(ctx, in{ID: v.ID + "+"})
		}
		return out{}, nil
	})
	return self
}

// leaves makes the charges below pay.
func (s *orderSim) leaves(ctx workflow.Ctx, leaf workflow.Flow[in, out], v in) error {
	c := s.choices
	switch c.leaf {
	case leafCalled:
		_, err := workflow.Call(ctx, "leaf", leaf, v, c.leafOpts.options()...)
		return err
	case leavesSpawned:
		items := []in{v}
		if c.twoLeaves {
			items = append(items, in{ID: v.ID + "x"})
		}
		var opts []workflow.SpawnOption
		if c.leafOpts.detached {
			opts = append(opts, workflow.Detach())
		}
		g, err := workflow.Spawn(ctx, "leaves", leaf, items, opts...)
		if err != nil || !c.spawnWaits {
			return err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		if err == nil && all.Failed > 0 {
			err = errors.New("a leaf failed")
		}
		return err
	}
	return nil
}

// orderFlow has its cart paid and ships it. When something fails before that it
// gives back what was paid.
func (s *orderSim) orderFlow(pay, refund workflow.Flow[in, out]) workflow.Flow[in, out] {
	return workflow.Define(orderName, func(ctx workflow.Ctx, v in) (out, error) {
		if err := s.mayFail(ctx, "stock", 20); err != nil {
			return out{}, err
		}
		cart, err := workflow.Run(ctx, "cart", func(context.Context) (string, error) {
			return []string{"A", "A", "A", "A", "B"}[s.rand(5)], nil // it may differ when the order is reset
		}, workflow.ReadOnly())
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Call(ctx, "pay", pay, in{ID: cart}, s.choices.payOpts.options()...)
		paid, _ := workflow.LastCall(ctx)
		if err == nil {
			err = s.mayFail(ctx, "courier", 2)
		}
		payRun := s.childOf(workflow.Info(ctx).Ref.ID, paid.Key())
		if err != nil {
			s.undo(workflow.Compensating(ctx, paid), s.choices.void, s.choices.voidOpts, refund, allBelow, payRun)
			return out{}, err
		}
		s.ship(payRun)
		return out{}, s.mayFail(ctx, "close", 3)
	})
}

// ship checks that the charges of a payment still stand.
func (s *orderSim) ship(payRun workflow.RunID) {
	ps := s.paidBy(payRun, false)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range ps {
		if p.refunded {
			s.failLocked("shipped unpaid", "%s of %s a%d was given back", p.label, p.run, p.attempt)
		}
	}
	s.logfLocked("  shipped")
}

// topFlow is a run that calls the order and may fail after it.
func (s *orderSim) topFlow(order workflow.Flow[in, out]) workflow.Flow[in, out] {
	return workflow.Define(topName, func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Call(ctx, "order", order, v); err != nil {
			return out{}, err
		}
		return out{}, s.mayFail(ctx, "bill", 3)
	})
}

// gate waits for the operator's signal when on is set.
func gate(ctx workflow.Ctx, on bool) error {
	if !on {
		return nil
	}
	_, err := workflow.Wait(ctx, "gate", sigGo)
	return err
}

// mayFail is a step that fails for good once in n.
func (s *orderSim) mayFail(ctx workflow.Ctx, id string, n int) error {
	return ro(ctx, id, func() error {
		if s.oneIn(n) {
			s.logf("  %s fails", id)
			return errC
		}
		return nil
	})
}

// retry is the policy of a charge and of a refund.
func (s *orderSim) retry() workflow.RetryOption {
	return workflow.Retry(workflow.RetryPolicy{Attempts: s.choices.tries, Initial: 10 * time.Second})
}

// doCharge charges for label, in the run of ctx.
func (s *orderSim) doCharge(ctx workflow.Ctx, label string, v in) (out, error) {
	run := workflow.Info(ctx).Ref.ID
	return workflow.Do(ctx, "card", keyedFn{"card", func(c context.Context, _ in) (out, error) { return s.charge(c, run, label) }}, v, s.retry())
}

func (s *orderSim) refundAction(name string, what whose, run workflow.RunID) keyedFn {
	return keyedFn{name, func(c context.Context, _ in) (out, error) { return s.refund(c, what, run) }}
}

// undo gives back what run charged, the way how says. Whether it worked is the
// operator's to find out: the flow fails with the error it had.
func (s *orderSim) undo(ctx workflow.Ctx, how undoMode, opts childOpts, refund workflow.Flow[in, out], what whose, run workflow.RunID) {
	id, v := string(what), refundOf(what, run)
	switch how {
	case undoneByAction:
		_, _ = workflow.Do(ctx, id, s.refundAction(id, what, run), v, s.retry())
	case undoneByFlow:
		_, _ = workflow.Call(ctx, id, refund, v, opts.options()...)
	}
}

// childOf is the run a call last started; "": none.
func (s *orderSim) childOf(run workflow.RunID, call string) workflow.RunID {
	v, _ := s.view(run)
	for _, c := range slices.Backward(v.Children) {
		if c.Record == call {
			return c.Run
		}
	}
	return ""
}
