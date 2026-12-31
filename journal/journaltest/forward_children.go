package journaltest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// pay is a child with a saga of its own: a charge, refunded when the label fails.
func (s *suite) pay() workflow.Flow[string, string] {
	return workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		var g saga
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		g.did(ctx, "refund", s.keyed("refund"), in)
		if _, err := do(ctx, "label", s.keyed("label"), in); err != nil {
			return "", g.back(ctx, err)
		}
		return "paid", nil
	})
}

// forwardBelowCases reset a run over children, and runs below them, that gave
// something back.
var forwardBelowCases = slices.Concat(
	givenBackChildCases(),
	[]suiteCase{
		{"two levels down, detached, and in an earlier attempt", refundIsFoundTwoLevelsDown},
		{"one payout of ten gave itself back", onePayoutGaveItselfBack},
		{"a refund flow that continued as new is not made again", continuedRefundFlowIsNotMadeAgain},
		{"a refund flow makes again what it did, under the same keys", refundFlowRepeatsUnderTheSameKeys},
		{"a child that may have given something back after the plan stops the parent", childRefundAfterThePlanStopsTheParent},
	},
)

func refundIsFoundTwoLevelsDown(s *suite) {
	mid := workflow.Define("mid", func(ctx workflow.Ctx, in string) (string, error) {
		if in == "stay" {
			return "", workflow.Permanent(errBoom)
		}
		_, _ = workflow.Call(ctx, "pay", s.pay(), in, workflow.Detach())
		return do(ctx, "last", s.keyed("last"), in)
	})
	top := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "mid", mid, in) })
	s.world.failNext("label", errBoom)
	stops2 := done(s, top, "t", "7")
	s.equal("output", stops2 != "", true)
	s.forward("t", journal.ResetRequest{From: "mid#0"}, "mid#0/pay#0/refund#0")
	s.equal("kept as it ended, it is not opened", s.reset("t", journal.ResetRequest{From: "mid#0", KeepDone: true}), error(nil))
	done(s, top, "t", "7")
	s.forward("t", journal.ResetRequest{From: "mid#0"}, "mid#0/pay#0/refund#0")
	s.forward("t", journal.ResetRequest{From: "mid#0", KeepDone: true, NextKey: []string{"mid#0"}}, "mid#0/pay#0/refund#0")
}

func onePayoutGaveItselfBack(s *suite) {
	fl := workflow.Define("all", func(ctx workflow.Ctx, _ string) (string, error) {
		g, err := workflow.Spawn(ctx, "payouts", s.pay(), []string{"0", "1", "2", "3"})
		if err != nil {
			return "", err
		}
		r, err := workflow.Wait(ctx, "paid", g.Done())
		if err == nil && r.Failed > 0 {
			err = fmt.Errorf("%d failed", r.Failed)
		}
		return fmt.Sprint(r.Succeeded), err
	})
	s.world.failNext("label", nil, errBoom)
	stops(s, fl, "x", "", workflow.StatusFailed)
	e := s.forward("x", journal.ResetRequest{From: "payouts#0", KeepDone: true}, "a new run sends again what still stands")
	s.equal("effects", len(e.Effects), 8)
}

func continuedRefundFlowIsNotMadeAgain(s *suite) {
	self := workflow.Ref[string, string]("giveback")
	back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "refund", s.keyed("refund"), in); err != nil {
			return "", err
		}
		if in == "7" {
			return "", self.ContinueAsNew(ctx, "page 2")
		}
		return "", nil
	})
	fl := s.refund(func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err })
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", nil, errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.forward("o", journal.ResetRequest{From: "refund#0"}, "continued as new")
}

func refundFlowRepeatsUnderTheSameKeys(s *suite) {
	back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
		for _, x := range []string{"void", "refund"} {
			if _, err := do(ctx, x, s.keyed(x), in); err != nil {
				return "", err
			}
		}
		return "", nil
	})
	fl := s.refund(func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "back", back, in); return err })
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "back#0"})
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.equal("each once", s.keys("void 7")+", "+s.keys("refund 7"), "1 effects, one key, 1 effects, one key")
	s.forward("o", journal.ResetRequest{From: "back#0"}, "back#0 gave back charge#0")
}

func childRefundAfterThePlanStopsTheParent(s *suite) {
	kid := workflow.Define("hold", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", approve)
	}, workflow.Accepts(approve))
	fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "hold", kid, in) })
	stops(s, fl, "t", "7", workflow.StatusWaiting)
	// Another worker has the child when the reset comes. The cancel stops it
	// with a refund in hand.
	ctx, v := context.Background(), s.view(s.child("t", "hold#0"))
	b, err := s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Flow: v.Flow, Version: v.Version, Input: v.StartInput, InputFP: v.StartFP, Now: s.clock.Now()})
	if err != nil {
		s.Fatal(err)
	}
	s.mustReset("t", journal.ResetRequest{From: "hold#0"})
	if err := s.store.Put(ctx, v.Run, b.Lease, journal.Record{
		Key:         "refund#0",
		ID:          "refund",
		Kind:        journal.KindDo,
		Status:      journal.StatusRunning,
		Attempt:     v.Attempt,
		Request:     "x",
		Compensates: "charge#0",
	}); err != nil {
		s.Fatal(err)
	}
	if _, err := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true, Now: s.clock.Now()}); err != nil {
		s.Fatal(err)
	}
	before := s.dump(string(v.Run))
	perr := stops(s, fl, "t", "7", workflow.StatusChanged, workflow.ErrChanged, journal.ErrUnsettled)
	named := strings.Contains(perr.Error(), "hold#0/refund#0") && strings.Contains(perr.Error(), "may have given back charge#0")
	if !named || errors.As(perr, new(*workflow.CallError)) {
		s.Fatalf("it must name the effect, and be no failure of the call: %v", perr)
	}
	s.equal("nothing was started", s.dump(string(v.Run)) == before, true)
	s.refuses("t", journal.ResetRequest{From: "hold#0"}, "hold#0/refund#0")
	s.refuses("t", journal.ResetRequest{From: "hold#0", NextKey: []string{"hold#0"}}, "hold#0/refund#0")
	s.equal("the charge", s.keys("charge 7"), "1 effects, one key")
}

// buy is pay as a child.
func (s *suite) buy() workflow.Flow[string, string] {
	return workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", s.pay(), in) })
}

// givenBackChildCases reset the call of a child that gave its charge back.
func givenBackChildCases() (cases []suiteCase) {
	for _, lost := range []bool{false, true} {
		cases = append(cases, suiteCase{fmt.Sprintf("a child that gave its charge back is not started again (its reply lost: %v)", lost), func(s *suite) {
			givenBackChildIsNotStartedAgain(s, lost)
		}})
	}
	return cases
}

func givenBackChildIsNotStartedAgain(s *suite, lost bool) {
	s.world.failNext("label", errBoom)
	word := "gave back"
	if lost {
		word = "may have given back"
		s.world.failNext("refund", errBoom)
	}
	stops(s, s.buy(), "b", "7", workflow.StatusFailed)
	for _, req := range []journal.ResetRequest{
		{From: "pay#0"},
		{From: journal.FromStart},
		{From: "pay#0", NextKey: []string{"pay#0"}},
		{From: "pay#0", KeepDone: true},
	} {
		e := s.forward("b", req, "pay#0/refund#0 (run "+s.child("b", "pay#0")+") "+word+" charge#0", "pay#0/label#0")
		s.equal("effects", len(e.Effects), 2)
	}
	s.equal("charges", s.keys("charge 7"), "1 effects, one key")
}

// timedOutOrder calls a payment whose label waits: the call times out, and the
// order gives the payment back.
func (s *suite) timedOutOrder() workflow.Flow[string, string] {
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "ok", approve); err != nil {
			return "", err
		}
		return do(ctx, "label", s.keyed("label"), in)
	}, workflow.Accepts(approve))
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", pay, in, workflow.Detach(), workflow.Timeout(time.Hour))
		ref, _ := workflow.LastCall(ctx)
		_, uerr := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), in)
		return "", errors.Join(errBoom, err, uerr)
	})
}

// forwardAloneCases act on a child without its parent.
func forwardAloneCases() []suiteCase { return slices.Concat(undoneChildCases(), refundAloneCases()) }

// undoneChildCases reset and resume a child whose call its parent gave back.
func undoneChildCases() (cases []suiteCase) {
	for _, lost := range []bool{false, true} {
		cases = append(cases, suiteCase{fmt.Sprintf("a child whose parent gave its call back goes no further (the refund's reply lost: %v)", lost), func(s *suite) {
			undoneChildGoesNoFurther(s, lost)
		}})
	}
	return cases
}

func undoneChildGoesNoFurther(s *suite, lost bool) {
	if lost {
		s.world.failNext("refund", errBoom)
	}
	stops(s, s.timedOutOrder(), "o", "7", workflow.StatusFailed)
	kid := s.child("o", "pay#0")
	for _, from := range []string{"ok#0", "charge#0", journal.FromStart} {
		s.forward(kid, journal.ResetRequest{From: from}, "refund#0 of run o, above this one", "pay#0, which leads here")
	}
	ctx, v := context.Background(), s.view(kid)
	b, err := s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Flow: v.Flow, Version: v.Version, Input: v.StartInput, InputFP: v.StartFP, Now: s.clock.Now()})
	if err != nil {
		s.Fatal(err)
	}
	if _, err := s.store.Settle(ctx, b.Lease, journal.Settlement{
		Run:    v.Run,
		Status: journal.RunFailed,
		Err:    &journal.SavedError{Msg: "boom"},
		Now:    s.clock.Now(),
	}); err != nil {
		s.Fatal(err)
	}
	_, err = s.store.Begin(ctx, journal.BeginRequest{
		Run:     v.Run,
		Flow:    v.Flow,
		Version: v.Version,
		Input:   v.StartInput,
		InputFP: v.StartFP,
		Now:     s.clock.Now(),
		Resume:  true,
	})
	var e *journal.ForwardError
	if !errors.As(err, &e) || !errors.Is(err, workflow.ErrMisuse) {
		s.Fatalf("a resume: %v", err)
	}
	s.equal("still failed", s.view(kid).Status, journal.RunFailed)
}

// refundAloneCases ask a refund flow that failed again, without the order above
// it.
func refundAloneCases() (cases []suiteCase) {
	for _, keyed := range []bool{true, false} {
		cases = append(cases, suiteCase{fmt.Sprintf("a refund flow asked alone gives nothing back twice (keyed: %v)", keyed), func(s *suite) {
			refundAskedAloneGivesBackOnce(s, keyed)
		}})
	}
	return cases
}

// wantTakenEnd checks why the refund flow kid cannot be reset, when the plan said
// planned. The provider knows the key of its refund, so nothing would be given
// back twice. Only the order's Call, which has the end of this run, is in the way,
// and the reset says the same.
func wantTakenEnd(s *suite, kid string, planned error) {
	refused := s.reset(kid, journal.ResetRequest{From: "send#0"})
	forward := errors.As(planned, new(*journal.ForwardError))
	if forward || !errors.Is(planned, workflow.ErrMisuse) || !strings.Contains(planned.Error(), "run o took the end") {
		s.Fatalf("the plan says %v, want it to say who took the end", planned)
	}
	if refused == nil || refused.Error() != planned.Error() {
		s.Fatalf("the reset says %v, want what the plan says: %v", refused, planned)
	}
}

func refundAskedAloneGivesBackOnce(s *suite, keyed bool) {
	back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
		return do(ctx, "send", action{s.world, "refund", keyed}, in)
	})
	fl := s.refund(func(ctx workflow.Ctx, in string) error {
		_, err := workflow.Call(ctx, "refund", back, in, workflow.Timeout(time.Hour))
		return err
	})
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	kid := s.child("o", "refund#0")
	s.equal("it is part of a compensation", s.view(kid).Parent.Undoing, true)
	_, err := journal.PlanReset(s.view(kid), journal.ResetRequest{From: "send#0"}, s.read)
	if keyed {
		wantTakenEnd(s, kid, err)
	} else if !errors.As(err, new(*journal.ForwardError)) || !strings.Contains(err.Error(), "heck the provider") {
		s.Fatalf("the plan: %v", err)
	} else {
		s.forward(kid, journal.ResetRequest{From: "send#0"}, "heck the provider")
	}
	if _, err = journal.PlanReset(s.view(kid), journal.ResetRequest{From: "send#0", NextKey: []string{"send#0"}}, s.read); !errors.Is(err, workflow.ErrMisuse) {
		s.Fatalf("a new key: %v", err)
	}
	s.equal("asked", s.world.asked("refund 7"), 1)
}
