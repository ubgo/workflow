package journaltest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// saga runs what undoes a flow's effects when the flow fails, newest first. One
// that fails ends it: the rest stay to be done.
type saga struct {
	undo []func(ctx workflow.Ctx) error
}

// did registers what undoes the call just made.
func (g *saga) did(ctx workflow.Ctx, id string, a action, in string) {
	ref, _ := workflow.LastCall(ctx)
	g.undo = append(g.undo, func(ctx workflow.Ctx) error {
		_, err := do(workflow.Compensating(ctx, ref), id, a, in)
		return err
	})
}

func (g *saga) back(ctx workflow.Ctx, cause error) error {
	for _, u := range slices.Backward(g.undo) {
		if err := u(ctx); err != nil {
			return errors.Join(cause, err)
		}
	}
	return cause
}

// order is a charge that is refunded when the courier fails.
func (s *suite) order() workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		var g saga
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		g.did(ctx, "refund", s.keyed("refund"), in)
		if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
			return "", g.back(ctx, err)
		}
		return "shipped", nil
	})
}

// refuses is a reset that must change nothing and name what it is about.
func (s *suite) refuses(run string, req journal.ResetRequest, says ...string) {
	s.Helper()
	runs := []string{run}
	for _, c := range s.view(run).Children {
		runs = append(runs, string(c.Run))
	}
	all := func() (out string) {
		for _, r := range runs {
			out += s.dump(r)
		}
		return out
	}
	before := all()
	err := s.reset(run, req)
	if !errors.Is(err, workflow.ErrMisuse) {
		s.Fatalf("reset %+v: %v, want it refused", req, err)
	}
	for _, w := range says {
		if !strings.Contains(err.Error(), w) {
			s.Fatalf("reset %+v: %v, want it to say %q", req, err, w)
		}
	}
	if all() != before {
		s.Fatalf("a refused reset changed the run")
	}
}

// keys are how often a request had an effect, and whether its last key is the
// first one.
func (s *suite) keys(req string) string {
	k := s.world.keysOf(req)
	if len(k) == 0 {
		return "never"
	}
	last := "another key"
	switch k[len(k)-1] {
	case k[0]:
		last = "one key"
	case k[0] + "~d1":
		last = "key ~d1"
	}
	return fmt.Sprintf("%d effects, %s", s.world.count(req), last)
}

// refund is an order whose undo step is fn, made on a Compensating ctx when the
// courier fails.
func (s *suite) refund(fn func(ctx workflow.Ctx, in string) error) workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
			return "", errors.Join(err, fn(workflow.Compensating(ctx, ref), in))
		}
		return "shipped", nil
	})
}

// forward is what the plan and the reset both say of a request that would go back
// over a compensation.
func (s *suite) forward(run string, req journal.ResetRequest, says ...string) *journal.ForwardError {
	s.Helper()
	_, perr := journal.PlanReset(s.view(run), req, s.read)
	s.refuses(run, req, says...)
	err := s.reset(run, req)
	var plan, reset *journal.ForwardError
	if !errors.As(perr, &plan) || !errors.As(err, &reset) || !errors.Is(perr, workflow.ErrMisuse) {
		s.Fatalf("the plan says %v, the reset %v", perr, err)
	}
	s.equal("the plan and the reset say the same", perr.Error(), err.Error())
	return reset
}

func (s *suite) states(e *journal.ForwardError) string {
	out := make([]string, len(e.Effects))
	for i, x := range e.Effects {
		out[i] = x.String()
	}
	slices.Sort(out)
	return strings.Join(out, ", ")
}

// orderPoints are the calls of order a reset can name, and its start.
var orderPoints = []string{"courier#0", "charge#0", "refund#0", journal.FromStart}

// unkeyedRefunds are the ways to give money back with no key to know a repeat by.
var unkeyedRefunds = map[string]func(s *suite) func(workflow.Ctx, string) error{
	"a Do": func(s *suite) func(workflow.Ctx, string) error {
		return func(ctx workflow.Ctx, in string) error {
			_, err := do(ctx, "refund", s.plain("refund"), in)
			return err
		}
	},
	"a Run": func(s *suite) func(workflow.Ctx, string) error {
		return func(ctx workflow.Ctx, in string) error {
			_, err := workflow.Run(ctx, "refund", func(ctx context.Context) (string, error) { return s.world.call(ctx, "refund", in, false) })
			return err
		}
	},
	"a Do in a child": func(s *suite) func(workflow.Ctx, string) error {
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "send", s.plain("refund"), in) })
		return func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err }
	},
	"a child of a child": func(s *suite) func(workflow.Ctx, string) error {
		low := workflow.Define("low", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "send", s.plain("refund"), in) })
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "low", low, in) })
		return func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err }
	},
	"a plain job": func(s *suite) func(workflow.Ctx, string) error {
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
			return s.world.call(context.Background(), "refund", in, false)
		})
		return func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err }
	},
}

// rereadRefunds are the ways to give back an amount that is read anew at each try.
var rereadRefunds = map[string]func(s *suite, amount *string) func(workflow.Ctx, string) error{
	"a Do": func(s *suite, amount *string) func(workflow.Ctx, string) error {
		return func(ctx workflow.Ctx, in string) error {
			_, err := do(ctx, "refund", s.keyed("refund"), *amount)
			return err
		}
	},
	"a Call": func(s *suite, amount *string) func(workflow.Ctx, string) error {
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "send", s.keyed("refund"), in) })
		return func(ctx workflow.Ctx, in string) error {
			_, err := workflow.Call(ctx, "refund", back, *amount)
			return err
		}
	},
	"inside a Call": func(s *suite, amount *string) func(workflow.Ctx, string) error {
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
			return do(ctx, "send", s.keyed("refund"), *amount)
		})
		return func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err }
	},
	"two levels down": func(s *suite, amount *string) func(workflow.Ctx, string) error {
		low := workflow.Define("low", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "send", s.keyed("refund"), *amount) })
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "low", low, in) })
		return func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err }
	},
	"an item of a Spawn": func(s *suite, amount *string) func(workflow.Ctx, string) error {
		low := workflow.Define("low", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "send", s.keyed("refund"), in) })
		back := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
			g, err := workflow.Spawn(ctx, "parts", low, strings.Fields(*amount))
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "all", g.Done())
			if err == nil && r.Failed > 0 {
				err = errBoom
			}
			return "", err
		})
		return func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "refund", back, in); return err }
	},
}

// forwardCases are what a reset may do once a compensation has started: a run
// then only goes forward.
var forwardCases = slices.Concat(
	[]suiteCase{
		{"a refund that is done is never gone back over", doneRefundIsNeverGoneBackOver},
		{"a refund nobody knows about is made again under its own key, and nothing else is", unknownRefundIsMadeAgainAlone},
		{"a declined refund gave nothing back", declinedRefundGaveNothingBack},
	},
	unkeyedRefundCases(),
	rereadRefundCases(),
	[]suiteCase{
		{"two refunds of one charge, both asked for again in any order", twoUnknownRefundsAreMadeAgain},
		{"one refund of two is done: the other one alone is made again", unknownRefundOfTwoIsMadeAgainAlone},
		{"what was made after the last compensation can be made again", callsAfterLastCompensationRunAgain},
		{"a call that only reads gives nothing back", readOnlyCallGivesNothingBack},
		{"an earlier month's refund is over", earlierGenerationsRefundIsOver},
	},
	forwardBelowCases,
	forwardAloneCases(),
	[]suiteCase{
		{"a path that forgets a refund nobody knows about stops the run too", forgottenRefundStopsTheRun},
		{"a generation does not end over a refund its path forgot", forgottenRefundStopsTheGeneration},
		{"a Spawn is not compensated", spawnIsNotCompensated},
		{"a refund child that was declined for good is a definite no", declinedRefundChildIsADefiniteNo},
		{"a refund child that did a part of its work is no definite no", partlyDoneRefundChildIsNoDefiniteNo},
		{"a refund child that gave a part back in children it spawned is no definite no", refundChildWithSpawnedPartsIsNoDefiniteNo},
		{"a refund child that failed on its own is no definite no", refundChildThatFailedIsNoDefiniteNo},
		{"a reset by a body of another version changes nothing", resetByAnotherVersionChangesNothing},
	},
	spawnCompensatesCases(),
)

func doneRefundIsNeverGoneBackOver(s *suite) {
	s.world.failNext("courier", errBoom)
	stops(s, s.order(), "o", "7", workflow.StatusFailed)
	s.equal("refund links to the charge", s.record("o", "refund#0").Compensates, "charge#0")
	for _, from := range orderPoints {
		for _, req := range []journal.ResetRequest{{From: from}, {From: from, KeepDone: true, DropSignals: true}} {
			e := s.forward("o", req, "refund#0 gave back charge#0", "start a new run")
			s.equal("the list", s.states(e), "charge#0 given back by refund#0, courier#0 may stand")
			s.equal("the ways on", len(e.Ways), 1)
		}
	}
	s.forward("o", journal.ResetRequest{From: journal.FromStart, NextKey: []string{"charge#0"}})
	s.refuses("o", journal.ResetRequest{From: "refund#0", NextKey: []string{"refund#0"}}, "a second time")
	s.equal("charges and refunds", s.keys("charge 7")+", "+s.keys("refund 7"), "1 effects, one key, 1 effects, one key")
}

func unknownRefundIsMadeAgainAlone(s *suite) {
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, s.order(), "o", "7", workflow.StatusFailed)
	for _, from := range []string{"courier#0", "charge#0", journal.FromStart} {
		e := s.forward("o", journal.ResetRequest{From: from}, "refund#0 may have given back charge#0", "reset from refund#0, which sends it again under its own key")
		s.equal("the list", s.states(e), "charge#0 may have been given back by refund#0, courier#0 may stand")
	}
	s.refuses("o", journal.ResetRequest{From: "refund#0", NextKey: []string{"refund#0"}}, "a second time")
	plan, err := journal.PlanReset(s.view("o"), journal.ResetRequest{From: "refund#0"}, s.read)
	s.equal("the plan, and its list", fmt.Sprint(len(plan.Again), len(plan.Effects), err), "1 2 <nil>")
	s.mustReset("o", journal.ResetRequest{From: "refund#0"})
	for _, from := range []string{"courier#0", "charge#0", journal.FromStart} { // before anything ran: only the history holds it
		s.forward(
			"o",
			journal.ResetRequest{From: from},
			"refund#0 of attempt 1 may have given back charge#0",
			"let the run go on: it stops unless its path makes refund#0 again",
		)
	}
	stops(s, s.order(), "o", "7", workflow.StatusFailed)
	s.equal("refunds", s.keys("refund 7"), "1 effects, one key")
	s.forward("o", journal.ResetRequest{From: "refund#0"}, "refund#0 gave back charge#0")
}

func declinedRefundGaveNothingBack(s *suite) {
	s.world.failNext("courier", errBoom, errBoom)
	s.world.failNext("refund", errBoom, workflow.Permanent(errors.New("declined")))
	stops(s, s.order(), "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "refund#0"})
	stops(s, s.order(), "o", "7", workflow.StatusFailed) // a no under the same key answers for the lost reply too
	s.mustReset("o", journal.ResetRequest{From: "courier#0"})
	stops(s, s.order(), "o", "7", workflow.StatusFailed)
	s.equal("charges", s.keys("charge 7"), "1 effects, one key")
	s.equal("another request at last", s.keys("refund 7"), "1 effects, key ~d1")
}

func twoUnknownRefundsAreMadeAgain(s *suite) {
	first, second := "A", "B"
	fl := s.refund(func(ctx workflow.Ctx, in string) error {
		_, a := do(ctx, "refund"+first, s.keyed("refund"+first), in)
		_, b := do(ctx, "refund"+second, s.keyed("refund"+second), in)
		return errors.Join(a, b)
	})
	s.world.failNext("courier", errBoom)
	s.world.failNext("refundA", errBoom)
	s.world.failNext("refundB", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "refundA#0"})
	first, second = "B", "A"
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.equal("refunds", s.keys("refundA 7")+", "+s.keys("refundB 7"), "1 effects, one key, 1 effects, one key")
}

func unknownRefundOfTwoIsMadeAgainAlone(s *suite) {
	fl := s.refund(func(ctx workflow.Ctx, in string) error {
		_, a := do(ctx, "refundA", s.keyed("refundA"), in)
		_, b := do(ctx, "refundB", s.keyed("refundB"), in)
		return errors.Join(a, b)
	})
	s.world.failNext("courier", errBoom)
	s.world.failNext("refundB", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.forward("o", journal.ResetRequest{From: "refundA#0"}, "refundA#0 gave back charge#0", "reset from refundB#0")
	e := s.forward("o", journal.ResetRequest{From: "courier#0"})
	s.equal("one nobody knows about is enough", s.states(e), "charge#0 may have been given back by refundB#0, courier#0 may stand")
	s.mustReset("o", journal.ResetRequest{From: "refundB#0"})
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.equal("refunds", s.keys("refundA 7")+", "+s.keys("refundB 7"), "1 effects, one key, 1 effects, one key")
}

func callsAfterLastCompensationRunAgain(s *suite) {
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		for _, card := range []string{"A", "B"} {
			if _, err := do(ctx, "charge", s.keyed("charge"), card); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "receipt", s.keyed("receipt"), card); err == nil {
				break
			}
			if _, err := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), card); err != nil {
				return "", err
			}
		}
		return do(ctx, "ship", s.keyed("ship"), in)
	})
	s.world.failNext("receipt", errBoom)
	s.world.failNext("ship", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.forward("o", journal.ResetRequest{From: "charge#0"}, "reset from charge#1, which was made after the last compensation")
	s.mustReset("o", journal.ResetRequest{From: "charge#1"})
	done(s, fl, "o", "7")
	s.equal("charges", s.keys("charge A")+", "+s.keys("charge B"), "1 effects, one key, 1 effects, one key")
}

func readOnlyCallGivesNothingBack(s *suite) {
	fl := s.refund(func(ctx workflow.Ctx, in string) error {
		_, err := workflow.Run(ctx, "look", func(context.Context) (string, error) { return "", nil }, workflow.ReadOnly())
		_, uerr := do(ctx, "refund", s.keyed("refund"), in)
		return errors.Join(err, uerr)
	})
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", workflow.Permanent(errors.New("declined")))
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "courier#0"})
	s.equal("output", done(s, fl, "o", "7"), "shipped")
}

func earlierGenerationsRefundIsOver(s *suite) {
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
	s.world.failNext("ship", errBoom)
	stops(s, sub, "t", "1", workflow.StatusFailed)
	s.mustReset("t", journal.ResetRequest{From: "ship#0"}) // of the run itself: month 2 alone
	done(s, sub, "t", "1")
	s.world.failNext("ship", errBoom)
	top := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "sub", sub, in) })
	stops(s, top, "p", "1", workflow.StatusFailed)
	e := s.forward("p", journal.ResetRequest{From: "sub#0"}, "sub#0/g1/refund#0") // a call starts its child from month 1
	s.equal("the list", s.states(e), "sub#0/g1/charge#0 given back by sub#0/g1/refund#0, sub#0/g2/ship#0 may stand")
}

func forgottenRefundStopsTheRun(s *suite) {
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, s.order(), "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "refund#0"})
	ships := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := do(ctx, "charge", s.keyed("charge"), in)
		_, _ = do(ctx, "courier", s.keyed("courier"), in)
		return "shipped anyway", err
	})
	err := stops(s, ships, "o", "7", workflow.StatusChanged, workflow.ErrChanged, journal.ErrUnsettled)
	if !strings.Contains(err.Error(), "charge#0") || !strings.Contains(err.Error(), "refund#0 of attempt 1") {
		s.Fatalf("it must name the effect and the attempt: %v", err)
	}
}

func forgottenRefundStopsTheGeneration(s *suite) {
	self := workflow.Ref[string, string]("month")
	month := func(refunds bool) workflow.Flow[string, string] {
		return workflow.Define("month", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "2" {
				return "paid", nil
			}
			var g saga
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			g.did(ctx, "refund", s.keyed("refund"), in)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil && refunds {
				return "", g.back(ctx, err)
			}
			return "", self.ContinueAsNew(ctx, "2")
		})
	}
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, month(true), "o", "1", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "refund#0"})
	stops(s, month(false), "o", "1", workflow.StatusChanged, workflow.ErrChanged, journal.ErrUnsettled)
	s.equal("generation", s.view("o").Generation, 1)
}

func spawnIsNotCompensated(s *suite) {
	kid := workflow.Define("kid", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
	fl := workflow.Define("fan", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Spawn(ctx, "kids", kid, []string{"a"}); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		return do(workflow.Compensating(ctx, ref), "reverse", s.keyed("reverse"), in)
	})
	err := stops(s, fl, "f", "7", workflow.StatusFailed, workflow.ErrMisuse)
	if !strings.Contains(err.Error(), "make each item a Call") || s.world.asked("reverse 7") != 0 {
		s.Fatalf("%v", err)
	}
}

func declinedRefundChildIsADefiniteNo(s *suite) {
	giveBack := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "refund", s.keyed("refund"), in) })
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
			_, e := workflow.Call(workflow.Compensating(ctx, ref), "back", giveBack, in)
			return "", errors.Join(err, e)
		}
		return "shipped", nil
	})
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", workflow.Permanent(errors.New("refund declined")))
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "courier#0"}) // as for the same refund in a Do
	done(s, fl, "o", "7")
	s.equal("the charge stands", s.keys("charge 7"), "1 effects, one key")
}

func partlyDoneRefundChildIsNoDefiniteNo(s *suite) {
	giveBack := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "half", s.keyed("half"), in); err != nil {
			return "", err
		}
		return do(ctx, "refund", s.keyed("refund"), in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Call(workflow.Compensating(ctx, ref), "back", giveBack, in)
		return "", errors.Join(errBoom, err)
	})
	s.world.failNext("refund", workflow.Permanent(errors.New("refund declined")))
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.refuses("o", journal.ResetRequest{From: "charge#0"}, "back#0 may have given back charge#0")
}

func refundChildWithSpawnedPartsIsNoDefiniteNo(s *suite) {
	part := workflow.Define("part", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "refund", s.keyed("refund"), in) })
	giveBack := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
		g, err := workflow.Spawn(ctx, "parts", part, []string{in + " half", in + " rest"})
		if err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return "", err
		}
		return do(ctx, "close", s.keyed("close"), in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Call(workflow.Compensating(ctx, ref), "back", giveBack, in)
		return "", errors.Join(errBoom, err)
	})
	s.world.failNext("close", workflow.Permanent(errors.New("closed already")))
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.equal("given back", s.world.count("refund 7 half"), 1)
	s.refuses("o", journal.ResetRequest{From: "charge#0"}, "back#0 may have given back charge#0")
}

func refundChildThatFailedIsNoDefiniteNo(s *suite) {
	giveBack := workflow.Define("giveback", func(ctx workflow.Ctx, in string) (string, error) {
		return "", errBoom
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Call(workflow.Compensating(ctx, ref), "back", giveBack, in)
		return "", errors.Join(errBoom, err)
	})
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.refuses("o", journal.ResetRequest{From: "charge#0"}, "back#0 may have given back charge#0")
}

func resetByAnotherVersionChangesNothing(s *suite) {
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
	if _, err := inline(s, mk(2), "r", "x", resetFrom("a#0")); !errors.Is(err, journal.ErrPinned) {
		s.Fatal(err)
	}
	s.equal("the run", s.dump("r"), before)
}

// unkeyedRefundCases lose the answer of a refund that has no key.
func unkeyedRefundCases() (cases []suiteCase) {
	for _, how := range slices.Sorted(maps.Keys(unkeyedRefunds)) {
		cases = append(cases, suiteCase{"a refund without a key that nobody knows about is not sent again: " + how, func(s *suite) {
			unkeyedRefundIsNotSentAgain(s, how)
		}})
	}
	return cases
}

func unkeyedRefundIsNotSentAgain(s *suite, how string) {
	fl := s.refund(unkeyedRefunds[how](s))
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	for _, from := range orderPoints {
		e := s.forward("o", journal.ResetRequest{From: from}, "refund#0 may have given back charge#0", "start a new run")
		s.equal("no way on through the refund", len(e.Ways), 1)
	}
	s.forward("o", journal.ResetRequest{From: "refund#0"}, "heck the provider")
	s.equal("asked", s.world.asked("refund 7"), 1)
}

// rereadRefundCases ask again for a refund whose amount has changed: 90 the first
// time, 85 the next.
func rereadRefundCases() (cases []suiteCase) {
	for _, how := range slices.Sorted(maps.Keys(rereadRefunds)) {
		cases = append(cases, suiteCase{"a second refund with another amount is never sent beside one nobody knows about: " + how, func(s *suite) {
			secondAmountIsNeverSent(s, how)
		}})
	}
	return cases
}

func secondAmountIsNeverSent(s *suite, how string) {
	amount := "90"
	fl := s.refund(rereadRefunds[how](s, &amount))
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom)
	stops(s, fl, "o", "7", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "refund#0"})
	amount = "85"
	stops(s, fl, "o", "7", workflow.StatusChanged, workflow.ErrChanged)
	s.equal("85 was never asked for", s.world.asked("refund 85"), 0)
	amount = "90"
	if how == "an item of a Spawn" { // a longer list starts, as it holds what was started before
		amount = "90 5"
	}
	s.resumeChanged("o")
	for range 3 { // a child ends, and the pass of its parent after that
		if _, err := inline(s, fl, "o", "7"); err != nil && s.view("o").Status == journal.RunChanged {
			s.equal("still changed", errors.Is(err, workflow.ErrChanged), true)
		}
	}
	s.equal("the run goes on, to the end that its order had", s.view("o").Status, journal.RunFailed)
	s.equal("90 is given back once", s.keys("refund 90"), "1 effects, one key")
}

// spawnCompensatesCases Spawn on a ctx that compensates.
func spawnCompensatesCases() []suiteCase {
	return []suiteCase{
		{"a Spawn does not compensate: on it", func(s *suite) {
			spawnDoesNotCompensate(s, func(ctx workflow.Ctx) workflow.Ctx { return ctx })
		}},
		{"a Spawn does not compensate: on one of its own", func(s *suite) {
			spawnDoesNotCompensate(s, func(ctx workflow.Ctx) workflow.Ctx { return workflow.WithValues(ctx, context.Background()) })
		}},
	}
}

func spawnDoesNotCompensate(s *suite, derived func(workflow.Ctx) workflow.Ctx) {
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
}
