package workflowtest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// monthly is a child with one generation per month: each charges, ships, and
// refunds when the shipment fails. The last month fails when it was refunded.
func (s *suite) monthly() workflow.Flow[int, string] {
	self := workflow.Ref[int, string]("sub")
	return workflow.Define("sub", func(ctx workflow.Ctx, n int) (string, error) {
		month := fmt.Sprint("m", n)
		var g saga
		if _, err := do(ctx, "charge", s.keyed("charge"), month); err != nil {
			return "", err
		}
		g.did(ctx, "refund", s.keyed("refund"), month)
		if _, err := do(ctx, "ship", s.keyed("ship"), month); err != nil {
			err = g.back(ctx, err)
			if n == 2 {
				return "", err
			}
		}
		if n == 1 {
			return "", self.ContinueAsNew(ctx, 2)
		}
		return "ok", nil
	})
}

// keepNames: one name in a KeepCompensated answers one question.
func keepNames(t *testing.T, h Harness) {
	top := func(s *suite) workflow.Flow[string, string] {
		return workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "sub", s.monthly(), 1) })
	}
	// month 1: charged, and nobody knows whether it was refunded; month 2: refunded
	twoMonths := func(s *suite) {
		s.world.failNext("ship", errBoom, errBoom)
		s.world.failNext("refund", errBoom)
		stops(s, top(s), "t", "x", workflow.StatusFailed)
	}
	h.run(t, "a name in a child of several generations says which one", func(s *suite) {
		twoMonths(s)
		s.refuses("t", journal.ResetRequest{From: "sub#0"}, "sub#0/g1/charge#0", `KeepCompensated("sub#0/g1/charge#0")`)
		s.refuses("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/charge#0"}}, "sub#0/g1/charge#0", "sub#0/g2/charge#0", "generation")
		s.refuses("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/g1/charge#0", "sub#0/g3/charge#0"}}, "sub#0/g3/charge#0", "it can name sub#0/g1/charge#0, sub#0/g2/charge#0")
		s.refuses("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/g1/charge#0", "sub#0/g1"}}, "it can name")
		req := journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/g1/charge#0"}} // month 1's refund did not happen
		plan, err := journal.PlanReset(s.view("t"), req, s.read)
		if err != nil || fmt.Sprint(plan.Unsafe) != "map[sub#0/g1/charge#0:[refund#0]]" {
			s.Fatalf("the plan: %+v %v", plan, err)
		}
		s.mustReset("t", req)
		done(s, top(s), "t", "x")
		s.equal("month 1", s.keys("charge m1"), "1 effects, one key")
		s.equal("month 2, which was refunded", s.keys("charge m2"), "2 effects, key ~d1")
	})
	h.run(t, "both generations are named, each by itself", func(s *suite) {
		twoMonths(s)
		s.mustReset("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/g1/charge#0", "sub#0/g2/charge#0"}})
		done(s, top(s), "t", "x")
		s.equal("month 1 and 2", s.keys("charge m1")+", "+s.keys("charge m2"), "1 effects, one key, 1 effects, one key")
	})
	h.run(t, "a bare call name answers for nothing inside the child", func(s *suite) {
		twoMonths(s)
		s.refuses("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0"}}, `or with KeepCompensated("sub#0/g1/charge#0")`)
		s.refuses("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/g1/charge#0", "sub#0"}}, `names "sub#0", which no compensation`)
	})
	h.run(t, "a name below a child of several generations", func(s *suite) {
		self := workflow.Ref[string, string]("mid")
		mid := workflow.Define("mid", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Call(ctx, "pay", s.pay(), in)
			if in == "a" {
				return "", self.ContinueAsNew(ctx, "b")
			}
			return "ok", err
		})
		fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "mid", mid, "a") })
		s.world.failNext("label", errBoom, errBoom)
		s.world.failNext("refund", errBoom)
		stops(s, fl, "t", "x", workflow.StatusFailed)
		s.refuses("t", journal.ResetRequest{From: "mid#0"}, `KeepCompensated("mid#0/g1/pay#0/charge#0")`)
		s.refuses("t", journal.ResetRequest{From: "mid#0", KeepCompensated: []string{"mid#0/pay#0/charge#0"}}, "mid#0/g1/pay#0/charge#0", "mid#0/g2/pay#0/charge#0")
		s.mustReset("t", journal.ResetRequest{From: "mid#0", KeepCompensated: []string{"mid#0/g1/pay#0/charge#0"}})
		done(s, fl, "t", "x")
		s.equal("a", s.keys("charge a"), "1 effects, one key")
		s.equal("b", s.keys("charge b"), "2 effects, key ~d1")
	})
	h.run(t, "a child of one generation takes either form", func(s *suite) {
		fl := workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", s.pay(), in) })
		for run, name := range map[string]string{"1": "pay#0/charge#0", "2": "pay#0/g1/charge#0"} {
			s.world.failNext("label", errBoom)
			s.world.failNext("refund", errBoom)
			stops(s, fl, run, run, workflow.StatusFailed)
			s.refuses(run, journal.ResetRequest{From: "pay#0"}, `KeepCompensated("pay#0/charge#0")`)
			s.mustReset(run, journal.ResetRequest{From: "pay#0", KeepCompensated: []string{name}})
			done(s, fl, run, run)
			s.equal(name, s.keys("charge "+run), "1 effects, one key")
		}
	})

	h.run(t, "a bare call name does not keep what the child gave back itself", func(s *suite) {
		// pay tries card A, and card B when A's receipt fails.
		pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			for _, card := range []string{"A", "B"} {
				if _, err := do(ctx, "charge", s.keyed("charge"), card); err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := do(ctx, "receipt", s.keyed("receipt"), card); err == nil {
					return "paid by " + card, nil
				}
				if _, err := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), card); err != nil {
					return "", err
				}
			}
			return "", errBoom
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			paid, err := workflow.Call(ctx, "pay", pay, in)
			if err != nil {
				return "", err
			}
			g.did(ctx, "back", s.keyed("back"), in)
			if _, err := do(ctx, "ship", s.keyed("ship"), in); err != nil {
				return "", g.back(ctx, err)
			}
			return paid, nil
		})
		for run, x := range map[string]struct {
			keep []string
			cost string // of card A
		}{
			"bare":           {[]string{"pay#0"}, "2 effects, key ~d1"},
			"named as well":  {[]string{"pay#0", "pay#0/charge#0"}, "1 effects, one key"},
			"in another way": {[]string{"pay#0/charge#0", "pay#0"}, "1 effects, one key"},
		} {
			s.world = newProvider()
			s.world.failNext("receipt", errBoom) // A is charged and refunded, B pays
			s.world.failNext("ship", errBoom)
			s.world.failNext("back", errBoom) // nobody knows, and it did not happen
			run := fmt.Sprint(len(run))
			stops(s, fl, run, "7", workflow.StatusFailed)
			s.refuses(run, journal.ResetRequest{From: journal.FromStart}, `KeepCompensated("pay#0")`)
			req := journal.ResetRequest{From: journal.FromStart, KeepCompensated: x.keep}
			plan, err := journal.PlanReset(s.view(run), req, s.read)
			plan.Notes = slices.DeleteFunc(plan.Notes, func(n string) bool { return strings.Contains(n, "runs again and may answer otherwise") })
			if err != nil || len(plan.Unsafe["pay#0/charge#0"])+len(plan.Notes) != 1 {
				s.Fatalf("the plan names card A's charge once: unsafe %v, notes %q, %v", plan.Unsafe, plan.Notes, err)
			}
			s.mustReset(run, req)
			done(s, fl, run, "7")
			s.equal("card A", s.keys("charge A"), x.cost)
			s.equal("card B", s.keys("charge B"), "1 effects, one key")
		}
	})
	h.run(t, "a bare call name that was given back does not answer for the child's own lost refund", func(s *suite) {
		pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "receipt", s.keyed("receipt"), in); err != nil { // it may stand, so the order gives it back too
				_, _ = do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), in)
			}
			return "paid", nil
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			paid, err := workflow.Call(ctx, "pay", pay, in)
			if err != nil {
				return "", err
			}
			g.did(ctx, "back", s.keyed("back"), in)
			if _, err := do(ctx, "ship", s.keyed("ship"), in); err != nil {
				return "", g.back(ctx, err)
			}
			return paid, nil
		})
		s.world.failNext("receipt", errBoom)
		s.world.failNext("refund", errBoom)
		s.world.failNext("ship", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}}, "refund#0 undid it", `KeepCompensated("pay#0", "pay#0/charge#0")`, `NextKey("pay#0")`)
		s.mustReset("o", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0", "pay#0/charge#0"}})
		done(s, fl, "o", "7")
		s.equal("the charge", s.keys("charge 7"), "1 effects, one key")
	})
	h.run(t, "a bare call name that answers nothing is refused", func(s *suite) {
		fl := workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", s.pay(), in) })
		s.world.failNext("label", errBoom)
		stops(s, fl, "b", "7", workflow.StatusFailed)
		s.refuses("b", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}}, "it can name pay#0/charge#0")
	})

	for name, derived := range map[string]func(workflow.Ctx) workflow.Ctx{
		"on it":             func(ctx workflow.Ctx) workflow.Ctx { return ctx },
		"on one of its own": func(ctx workflow.Ctx) workflow.Ctx { return workflow.WithValues(ctx, context.Background()) },
	} {
		h.run(t, "a Spawn does not compensate: "+name, func(s *suite) {
			kid := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "refund", s.keyed("refund"), in) })
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				_, _ = workflow.Spawn(derived(workflow.Compensating(ctx, ref)), "back", kid, []string{in}, workflow.Detach())
				return "the body goes on", nil
			})
			err := stops(s, fl, "o", "7", workflow.StatusFailed, workflow.ErrMisuse)
			s.equal("children, and refunds", fmt.Sprint(len(s.view("o").Children), s.world.asked("refund 7")), "0 0")
			s.equal("records", len(s.view("o").Records), 1)
			if !strings.Contains(err.Error(), "make each item a Call") || !strings.Contains(err.Error(), "back") {
				s.Fatalf("%v", err)
			}
		})
	}
}
