package workflowtest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// courier is a charge that a child gives back when the courier fails.
func (s *suite) courier(back workflow.Flow[string, string]) workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
			_, e := workflow.Call(workflow.Compensating(ctx, ref), "back", back, in)
			return "", errors.Join(err, e)
		}
		return "shipped", nil
	})
}

var errAlready = workflow.Permanent(errors.New("this charge was refunded already"))

// resetRefunds: a no from the provider settles the request it answers, and
// nothing that is known to have happened.
func resetRefunds(t *testing.T, h Harness) {
	h.run(t, "a refund child that is told 'refunded already' did refund", func(s *suite) {
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "refund", s.keyed("refund"), in); err != nil {
				return "", err
			}
			return do(ctx, "mail", s.keyed("mail"), in)
		})
		fl := s.courier(back)
		s.world.failNext("courier", errBoom)
		s.world.failNext("mail", workflow.Permanent(errors.New("no such mailbox")))
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.equal("refunds", s.world.count("refund 7"), 1)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "nobody knows whether back#0 undid charge#0")
		s.mustReset("o", journal.ResetRequest{From: "back#0"})
		s.world.failNext("refund", errAlready)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "nobody knows whether back#0 undid charge#0")
	})

	h.run(t, "a refund child that refunded in an earlier generation did refund", func(s *suite) {
		self := workflow.Ref[string, string]("giveback")
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "rest" {
				return "", workflow.Permanent(errors.New("nothing left to do"))
			}
			if _, err := do(ctx, "refund", s.keyed("refund"), in); err != nil {
				return "", err
			}
			return "", self.ContinueAsNew(ctx, "rest")
		})
		s.world.failNext("courier", errBoom)
		stops(s, s.courier(back), "o", "7", workflow.StatusFailed)
		s.equal("refunds", s.world.count("refund 7"), 1)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "nobody knows whether back#0 undid charge#0")
	})

	h.run(t, "a no to a refund under a new key says nothing about the one before", func(s *suite) {
		lost := true
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
				_, e := workflow.Run(workflow.Compensating(ctx, ref), "refund", func(ctx context.Context) (string, error) {
					out, err := s.world.call(ctx, "refund", in, true)
					if lost && err == nil {
						lost = false
						return "", errors.New("the reply was lost")
					}
					return out, err
				})
				return "", errors.Join(err, e)
			}
			return "shipped", nil
		})
		s.world.failNext("courier", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		s.world.failNext("refund", errAlready)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "nobody knows whether refund#0 of attempt 1 undid charge#0")
	})

	h.run(t, "a refund that is done stays done when it is asked for again", func(s *suite) {
		s.world.failNext("courier", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		for _, answer := range []error{errBoom, errAlready} { // no reply, then a no
			s.mustReset("o", journal.ResetRequest{From: "refund#0"})
			s.world.failNext("refund", answer)
			stops(s, s.order(), "o", "7", workflow.StatusFailed)
		}
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		done(s, s.order(), "o", "7")
		s.equal("the refunded charge is made again", s.keys("charge 7"), "2 effects, key ~d1")
	})

	h.run(t, "nor does one to a Do that NextKey gave a new key", func(s *suite) {
		s.world.failNext("courier", errBoom)
		s.world.failNext("refund", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "refund#0", NextKey: []string{"refund#0"}})
		s.world.failNext("refund", errAlready)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "nobody knows whether refund#0 of attempt 1 undid charge#0")
	})

	h.run(t, "a reset by a body of another version changes nothing", func(s *suite) {
		mk := func(v int) workflow.Flow[string, string] {
			return workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := do(ctx, "a", s.plain("a"), in); err != nil {
					return "", err
				}
				return do(ctx, "b", s.plain("b"), in)
			}, workflow.Version(v))
		}
		s.world.failNext("b", errBoom)
		stops(s, mk(1), "r", "x", workflow.StatusFailed)
		before := s.dump("r")
		if _, err := inline(s, mk(2), "r", "x", workflow.ResetFrom("a#0")); !errors.Is(err, journal.ErrPinned) {
			s.Fatal(err)
		}
		s.equal("the run", s.dump("r"), before)
	})

	h.run(t, "NextKey of a child says what of it is made again", func(s *suite) {
		sub := workflow.Define("sub", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "fee", s.keyed("fee"), in) })
		mid := workflow.Define("mid", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "deposit", s.keyed("deposit"), in); err != nil {
				return "", err
			}
			if _, err := workflow.Call(ctx, "sub", sub, in); err != nil {
				return "", err
			}
			return workflow.Call(ctx, "pay", s.pay(), in)
		})
		top := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "mid", mid, in) })
		s.world.failNext("label", errBoom)
		s.world.failNext("refund", errBoom)
		stops(s, top, "t", "7", workflow.StatusFailed)
		s.refuses("t", journal.ResetRequest{From: "mid#0"}, "a new child that does everything again under new keys")
		req := journal.ResetRequest{From: "mid#0", NextKey: []string{"mid#0"}}
		plan, err := journal.PlanReset(s.view("t"), req, s.read)
		s.equal("the plan's error", err, error(nil))
		s.equal("notes", plan.Notes, []string{
			"child mid#0 becomes a new one: deposit#0 of it is done, and is made again under a new key",
			"child mid#0/pay#0 becomes a new one: charge#0 of it is done, and is made again under a new key",
			"child mid#0/pay#0 becomes a new one: nobody knows whether label#0 of it happened, and it is made again under a new key",
			"child mid#0/sub#0 becomes a new one: fee#0 of it is done, and is made again under a new key",
		})
	})

	h.run(t, "a Run that runs again cannot be kept", func(s *suite) {
		fl := workflow.Define("held", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			if _, err := workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) { return s.world.call(ctx, "hold", in, true) }); err != nil {
				return "", err
			}
			g.did(ctx, "void", s.keyed("void"), in)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
				return "", g.back(ctx, err)
			}
			return "shipped", nil
		})
		s.world.failNext("courier", errBoom)
		s.world.failNext("void", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "hold#0"}, `NextKey("hold#0")`, "hold#0 is a Run, which has a new key in every attempt", "only a reset from a later call keeps it")
		if err := s.reset("o", journal.ResetRequest{From: "hold#0"}); strings.Contains(err.Error(), "hold#0 with KeepCompensated") {
			s.Fatalf("it offers what it refuses: %v", err)
		}
		s.refuses("o", journal.ResetRequest{From: "hold#0", KeepCompensated: []string{"hold#0"}}, "KeepCompensated names hold#0", "only a reset from a later call keeps it")
		s.mustReset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"hold#0"}})
		done(s, fl, "o", "7")
		s.equal("holds", s.world.count("hold 7"), 1)
	})

	h.run(t, "a refusal offers no way that is refused too", func(s *suite) {
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			var charge, hold saga
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			charge.did(ctx, "refund", s.keyed("refund"), in)
			if _, err := workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) { return s.world.call(ctx, "hold", in, true) }); err != nil {
				return "", err
			}
			hold.did(ctx, "void", s.keyed("void"), in)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
				return "", charge.back(ctx, hold.back(ctx, err)) // it goes on after an undo that failed
			}
			return "shipped", nil
		})
		s.world.failNext("courier", errBoom)
		s.world.failNext("void", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		// the charge was given back, so the point moves to it, and the hold is made again whatever became of it
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, `reset from hold#0 with NextKey("hold#0")`, "or reset from void#0", "hold#0 is a Run", "refund#0 undid charge#0")
		if err := s.reset("o", journal.ResetRequest{From: "courier#0"}); strings.Contains(err.Error(), "KeepCompensated") || strings.Contains(err.Error(), "only a reset from a later call") {
			s.Fatalf("it offers what it refuses: %v", err)
		}
		err := s.reset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"hold#0"}})
		if !errors.Is(err, workflow.ErrMisuse) || strings.Contains(err.Error(), "only a reset from a later call") {
			s.Fatalf("no later call keeps it: %v", err)
		}
		for _, req := range []journal.ResetRequest{{From: "hold#0", NextKey: []string{"hold#0"}}, {From: "void#0"}} {
			if _, err := journal.PlanReset(s.view("o"), req, s.read); err != nil {
				s.Fatalf("%+v: %v", req, err)
			}
		}
	})

	h.run(t, "a Run in a child that starts again is made again, and the plan says so", func(s *suite) {
		pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			if _, err := workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) { return s.world.call(ctx, "hold", in, true) }); err != nil {
				return "", err
			}
			g.did(ctx, "void", s.keyed("void"), in)
			if _, err := do(ctx, "receipt", s.keyed("receipt"), in); err != nil {
				return "", g.back(ctx, err)
			}
			return "paid", nil
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", pay, in) })
		run, card := "o", "7"
		s.world.failNext("receipt", errBoom)
		s.world.failNext("void", errBoom) // nobody knows, and it did not happen
		stops(s, fl, run, card, workflow.StatusFailed)
		s.refuses(run, journal.ResetRequest{From: "pay#0"}, `KeepCompensated("pay#0/hold#0")`)
		req := journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/hold#0"}}
		plan, err := journal.PlanReset(s.view(run), req, s.read)
		s.equal("the plan's error", err, error(nil))
		s.equal("notes", plan.Notes, []string{"child pay#0: hold#0 is a Run, which has a new key in every attempt, so this reset makes it again whatever the answer",
			"child pay#0: a call before receipt#0 runs again and may answer otherwise: with another input that is another request, made beside what stands"})
		s.mustReset(run, req)
		done(s, fl, run, card)
		s.equal("holds", s.world.count("hold "+card), 2)
	})
}
