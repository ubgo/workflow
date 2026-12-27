package workflowtest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// refundKeys: a compensation gets a new key with its effect. Every refund here
// names the order and not the charge, so nothing but its key tells the provider
// that the second one is another.
func refundKeys(t *testing.T, h Harness) {
	const twice, once = "2 effects, key ~d1", "1 effects, one key"
	again := func(s *suite, refund string) { // charged twice, and refunded as often
		s.Helper()
		s.equal("charges", s.keys("charge 7"), twice)
		s.equal("refunds", s.keys("refund 7"), refund)
	}
	fails := func(s *suite) {
		s.Helper()
		s.world.failNext("courier", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
	}

	h.run(t, "a new charge gets a new refund", func(s *suite) {
		fails(s)
		plan, err := journal.PlanReset(s.view("o"), journal.ResetRequest{From: "courier#0"}, s.read)
		if err != nil || len(plan.Raises) != 2 || plan.Again[2].NewKey != s.record("o", "refund#0").Request+"~d1" {
			s.Fatalf("the plan raises %v and shows %+v: %v", plan.Raises, plan.Again, err)
		}
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		fails(s)
		again(s, twice)
	})

	h.run(t, "a refund an earlier reset sent to history gets one too, and only once", func(s *suite) {
		fails(s)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		fails(s) // the same refund again, under its key: the charge it gives back is the same
		s.equal("refunds", s.keys("refund 7"), once)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		s.mustReset("o", journal.ResetRequest{From: journal.FromStart})
		fails(s)
		again(s, twice)
	})

	h.run(t, "NextKey on a charge whose refund nobody knows about", func(s *suite) {
		s.world.failNext("refund", errBoom)
		fails(s)
		s.mustReset("o", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
		fails(s)
		k := s.world.keysOf("refund 7")
		s.equal("charges", s.keys("charge 7"), twice)
		s.equal("another key", k[1], k[0]+"~d1")
	})

	h.run(t, "a charge that keeps its key leaves its refund's key as it is", func(s *suite) {
		s.world.failNext("refund", errBoom)
		fails(s)
		s.mustReset("o", journal.ResetRequest{From: "charge#0", KeepCompensated: []string{"charge#0"}})
		fails(s)
		s.equal("charges", s.keys("charge 7"), once)
		s.equal("refunds", s.keys("refund 7"), once)
	})

	// The charge was refunded, the customer paid again by phone, and the
	// operator keeps the charge. When the next attempt fails too, its refund
	// gives back the second payment: another request, under another key.
	for _, from := range []string{"courier#0", "charge#0"} {
		h.run(t, "a refunded charge that KeepCompensated keeps gets a new refund, from "+from, func(s *suite) {
			fails(s)
			s.mustReset("o", journal.ResetRequest{From: from, KeepCompensated: []string{"charge#0"}})
			fails(s)
			s.equal("charges", s.keys("charge 7"), once)
			s.equal("refunds", s.keys("refund 7"), twice)
		})
	}
	// An earlier attempt of a child left card B charged (its refund was
	// declined for good, or nobody knows whether the charge went through); a
	// later attempt got by with card A, and the parent undid the child by what
	// it returned. Making that child a new one would charge card B again under a
	// new key, so the reset asks first. So it does when nobody knows whether
	// the refund of card B went through and the operator kept the charge as
	// it is, or when the refund went through and the operator keeps the charge
	// because the customer paid again: neither counts as given back.
	for _, how := range []string{"declined", "unknown", "kept", "paid again"} {
		h.run(t, "a child that left a charge standing in an earlier attempt is not made new silently, "+how, func(s *suite) {
			declined := workflow.Permanent(errors.New("declined"))
			pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
				for _, card := range []string{"A", "B"} {
					paid, err := do(ctx, "charge", s.keyed("charge"), card)
					if err != nil {
						return "", err
					}
					ref, _ := workflow.LastCall(ctx)
					if _, err := do(ctx, "receipt", s.keyed("receipt"), card); err == nil {
						return paid, nil
					}
					if _, err := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), paid); err != nil {
						return "", err
					}
				}
				return "", errBoom
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				paid, err := workflow.Call(ctx, "pay", pay, in)
				if err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := do(ctx, "ship", s.keyed("ship"), in); err != nil {
					_, uerr := do(workflow.Compensating(ctx, ref), "back", s.keyed("back"), paid)
					return "", errors.Join(err, uerr)
				}
				return paid, nil
			})
			if how == "declined" {
				s.world.failNext("receipt", declined, declined)
				s.world.failNext("refund", nil, declined)
			} else if how == "unknown" { // nobody knows whether card B was charged
				s.world.failNext("receipt", declined)
				s.world.failNext("charge", nil, errBoom)
			} else if how == "kept" { // nobody knows whether card B was refunded, and the operator keeps it as it is
				s.world.failNext("receipt", declined, declined)
				s.world.failNext("refund", nil, errBoom)
			} else { // card B was refunded, the customer paid it again by phone, and the operator keeps the charge
				s.world.failNext("receipt", declined, declined)
			}
			stops(s, order, "o", "7", workflow.StatusFailed)
			keep := []string(nil)
			switch how {
			case "kept":
				keep = []string{"pay#0"}
			case "paid again":
				keep = []string{"pay#0/charge#1"}
			}
			s.mustReset("o", journal.ResetRequest{From: "pay#0", KeepCompensated: keep})
			s.world.failNext("ship", errBoom)
			stops(s, order, "o", "7", workflow.StatusFailed)
			_, perr := journal.PlanReset(s.view("o"), journal.ResetRequest{From: "ship#0"}, s.read)
			err := s.reset("o", journal.ResetRequest{From: "ship#0"})
			if !errors.Is(err, workflow.ErrMisuse) || !errors.Is(perr, workflow.ErrMisuse) || !strings.Contains(err.Error(), `NextKey("pay#0")`) {
				s.Fatalf("a new child would charge card B again: the reset says %v, the plan %v", err, perr)
			}
			s.mustReset("o", journal.ResetRequest{From: "ship#0", NextKey: []string{"pay#0"}})
		})
	}
	h.run(t, "a refunded charge in a child that KeepCompensated keeps gets a new refund", func(s *suite) {
		kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
				_, uerr := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), in)
				return "", errors.Join(err, uerr)
			}
			return "shipped", nil
		})
		fl := workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", kid, in) })
		s.world.failNext("courier", errBoom, errBoom)
		stops(s, fl, "b", "7", workflow.StatusFailed)
		s.mustReset("b", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}})
		stops(s, fl, "b", "7", workflow.StatusFailed)
		s.equal("charges", s.keys("charge 7"), once)
		s.equal("refunds", s.keys("refund 7"), twice)
	})

	// the other kinds of call that give back, and that charge
	undo := func(s *suite, ctx workflow.Ctx, how, in string) (err error) {
		switch how {
		case "Call":
			_, err = workflow.Call(ctx, "back", workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
				return do(ctx, "refund", s.keyed("refund"), in)
			}), in)
		case "Run":
			_, err = workflow.Run(ctx, "refund", func(ctx context.Context) (string, error) { return s.world.call(ctx, "refund", in, true) })
		default:
			_, err = do(ctx, "refund", s.keyed("refund"), in)
		}
		return err
	}
	for _, how := range []string{"Call", "Run"} {
		h.run(t, "a refund made in a "+how, func(s *suite) {
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
					return "", errors.Join(err, undo(s, workflow.Compensating(ctx, ref), how, in))
				}
				return "shipped", nil
			})
			for range 2 {
				s.world.failNext("courier", errBoom)
				stops(s, fl, "o", "7", workflow.StatusFailed)
				s.mustReset("o", journal.ResetRequest{From: "courier#0"})
			}
			again(s, "2 effects, another key")
		})
	}
	h.run(t, "a charge made in a Run, which has a new key at every reset", func(s *suite) {
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Run(ctx, "charge", func(ctx context.Context) (string, error) { return s.world.call(ctx, "charge", in, true) }); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
				return "", errors.Join(err, undo(s, workflow.Compensating(ctx, ref), "Do", in))
			}
			return "shipped", nil
		})
		for range 2 {
			s.world.failNext("courier", errBoom)
			stops(s, fl, "o", "7", workflow.StatusFailed)
			s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		}
		s.equal("charges", s.world.count("charge 7"), 2)
		s.equal("refunds", s.keys("refund 7"), twice)
	})

	h.run(t, "in a child that starts again", func(s *suite) {
		fl := workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", s.pay(), in) })
		for range 2 {
			s.world.failNext("label", errBoom)
			stops(s, fl, "b", "7", workflow.StatusFailed)
			s.mustReset("b", journal.ResetRequest{From: "pay#0"})
		}
		again(s, twice)
	})

	h.run(t, "in a child whose generation ended after the refund", func(s *suite) {
		self := workflow.Ref[string, string]("sub")
		sub := workflow.Define("sub", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "2" {
				return do(ctx, "ship", s.keyed("ship"), in)
			}
			var g saga
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			g.did(ctx, "refund", s.keyed("refund"), in)
			return "", errors.Join(g.back(ctx, nil), self.ContinueAsNew(ctx, "2"))
		})
		fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "sub", sub, in) })
		s.world.failNext("ship", errBoom)
		stops(s, fl, "t", "7", workflow.StatusFailed)
		s.mustReset("t", journal.ResetRequest{From: "sub#0"})
		done(s, fl, "t", "7")
		again(s, twice)
	})
}
