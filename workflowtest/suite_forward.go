package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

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

// goesForward: after a compensation a run only goes forward (design 4.7).
func goesForward(t *testing.T, h Harness) {
	points := []string{"courier#0", "charge#0", "refund#0", journal.FromStart}
	h.run(t, "a refund that is done is never gone back over", func(s *suite) {
		s.world.failNext("courier", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.equal("refund links to the charge", s.record("o", "refund#0").Compensates, "charge#0")
		for _, from := range points {
			for _, req := range []journal.ResetRequest{{From: from}, {From: from, KeepDone: true, DropSignals: true}} {
				e := s.forward("o", req, "refund#0 gave back charge#0", "start a new run")
				s.equal("the list", s.states(e), "charge#0 given back by refund#0, courier#0 may stand")
				s.equal("the ways on", len(e.Ways), 1)
			}
		}
		s.forward("o", journal.ResetRequest{From: journal.FromStart, NextKey: []string{"charge#0"}})
		s.refuses("o", journal.ResetRequest{From: "refund#0", NextKey: []string{"refund#0"}}, "a second time")
		s.equal("charges and refunds", s.keys("charge 7")+", "+s.keys("refund 7"), "1 effects, one key, 1 effects, one key")
	})

	h.run(t, "a refund nobody knows about is made again under its own key, and nothing else is", func(s *suite) {
		s.world.failNext("courier", errBoom)
		s.world.failNext("refund", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		for _, from := range []string{"courier#0", "charge#0", journal.FromStart} {
			e := s.forward("o", journal.ResetRequest{From: from}, "refund#0 may have given back charge#0", "reset from refund#0, which sends it again under its own key")
			s.equal("the list", s.states(e), "charge#0 may be given back by refund#0, courier#0 may stand")
		}
		s.refuses("o", journal.ResetRequest{From: "refund#0", NextKey: []string{"refund#0"}}, "a second time")
		plan, err := journal.PlanReset(s.view("o"), journal.ResetRequest{From: "refund#0"}, s.read)
		s.equal("the plan, and its list", fmt.Sprint(len(plan.Again), len(plan.Effects), err), "1 2 <nil>")
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		for _, from := range []string{"courier#0", "charge#0", journal.FromStart} { // before anything ran: only the history holds it
			s.forward("o", journal.ResetRequest{From: from}, "refund#0 of attempt 1 may have given back charge#0", "let the run go on: it stops unless its path makes refund#0 again")
		}
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.equal("refunds", s.keys("refund 7"), "1 effects, one key")
		s.forward("o", journal.ResetRequest{From: "refund#0"}, "refund#0 gave back charge#0")
	})

	h.run(t, "a declined refund gave nothing back", func(s *suite) {
		s.world.failNext("courier", errBoom, errBoom)
		s.world.failNext("refund", errBoom, workflow.Permanent(errors.New("declined")))
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		stops(s, s.order(), "o", "7", workflow.StatusFailed) // a no under the same key answers for the lost reply too
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.equal("charges", s.keys("charge 7"), "1 effects, one key")
		s.equal("another request at last", s.keys("refund 7"), "1 effects, key ~d1")
	})

	unkeyed := map[string]func(s *suite) func(workflow.Ctx, string) error{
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
	for _, how := range slices.Sorted(maps.Keys(unkeyed)) {
		h.run(t, "a refund without a key that nobody knows about is not sent again: "+how, func(s *suite) {
			fl := s.refund(unkeyed[how](s))
			s.world.failNext("courier", errBoom)
			s.world.failNext("refund", errBoom)
			stops(s, fl, "o", "7", workflow.StatusFailed)
			for _, from := range points {
				e := s.forward("o", journal.ResetRequest{From: from}, "refund#0 may have given back charge#0", "start a new run")
				s.equal("no way on through the refund", len(e.Ways), 1)
			}
			s.forward("o", journal.ResetRequest{From: "refund#0"}, "heck the provider")
			s.equal("asked", s.world.asked("refund 7"), 1)
		})
	}

	// The amount is read again: 90 the first time, 85 the next.
	amounts := map[string]func(s *suite, amount *string) func(workflow.Ctx, string) error{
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
	for _, how := range slices.Sorted(maps.Keys(amounts)) {
		h.run(t, "a second refund with another amount is never sent beside one nobody knows about: "+how, func(s *suite) {
			amount := "90"
			fl := s.refund(amounts[how](s, &amount))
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
			for range 3 { // a changed child ends with its parent's next pass
				if _, err := inline(s, fl, "o", "7"); err != nil && s.view("o").Status == journal.RunChanged {
					s.equal("still changed", errors.Is(err, workflow.ErrChanged), true)
				}
			}
			if s.view("o").Status == journal.RunFailed {
				s.equal("90 is given back once", s.keys("refund 90"), "1 effects, one key")
			}
		})
	}

	h.run(t, "two refunds of one charge, both asked for again in any order", func(s *suite) {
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
	})

	h.run(t, "one refund of two is done: the other one alone is made again", func(s *suite) {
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
		s.equal("one nobody knows about is enough", s.states(e), "charge#0 may be given back by refundB#0, courier#0 may stand")
		s.mustReset("o", journal.ResetRequest{From: "refundB#0"})
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.equal("refunds", s.keys("refundA 7")+", "+s.keys("refundB 7"), "1 effects, one key, 1 effects, one key")
	})

	h.run(t, "what was made after the last compensation can be made again", func(s *suite) {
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
	})

	h.run(t, "a call that only reads gives nothing back", func(s *suite) {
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
	})

	h.run(t, "an earlier month's refund is over", func(s *suite) {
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
	})

	forwardBelow(t, h)
	forwardAlone(t, h)

	h.run(t, "a path that forgets a refund nobody knows about stops the run too", func(s *suite) {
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
	})

	h.run(t, "a generation does not end over a refund its path forgot", func(s *suite) {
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
	})

	h.run(t, "a Spawn is not compensated", func(s *suite) {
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
	})

	h.run(t, "a refund child that was declined for good is a definite no", func(s *suite) {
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
	})

	h.run(t, "a refund child that did a part of its work is no definite no", func(s *suite) {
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
	})

	h.run(t, "a refund child that gave a part back in children it spawned is no definite no", func(s *suite) {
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
	})

	h.run(t, "a refund child that failed on its own is no definite no", func(s *suite) {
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

// forwardBelow are resets over children, and runs below them, that gave something
// back.
func forwardBelow(t *testing.T, h Harness) {
	buy := func(s *suite, opts ...workflow.ChildOption) workflow.Flow[string, string] {
		return workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Call(ctx, "pay", s.pay(), in, opts...)
		})
	}
	for _, lost := range []bool{false, true} {
		h.run(t, fmt.Sprintf("a child that gave its charge back is not started again (its reply lost: %v)", lost), func(s *suite) {
			s.world.failNext("label", errBoom)
			word := "gave back"
			if lost {
				word = "may have given back"
				s.world.failNext("refund", errBoom)
			}
			stops(s, buy(s), "b", "7", workflow.StatusFailed)
			for _, req := range []journal.ResetRequest{{From: "pay#0"}, {From: journal.FromStart}, {From: "pay#0", NextKey: []string{"pay#0"}}, {From: "pay#0", KeepDone: true}} {
				e := s.forward("b", req, "pay#0/refund#0 (run "+s.child("b", "pay#0")+") "+word+" charge#0", "pay#0/label#0")
				s.equal("effects", len(e.Effects), 2)
			}
			s.equal("charges", s.keys("charge 7"), "1 effects, one key")
		})
	}

	h.run(t, "two levels down, detached, and in an earlier attempt", func(s *suite) {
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
	})

	h.run(t, "one payout of ten gave itself back", func(s *suite) {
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
	})

	h.run(t, "a refund flow that continued as new is not made again", func(s *suite) {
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
	})

	h.run(t, "a refund flow makes again what it did, under the same keys", func(s *suite) {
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
	})

	h.run(t, "a child that may have given something back after the plan stops the parent", func(s *suite) {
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
		if err := s.store.Put(ctx, v.Run, b.Lease, journal.Record{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Status: journal.StatusRunning, Attempt: v.Attempt, Request: "x", Compensates: "charge#0"}); err != nil {
			s.Fatal(err)
		}
		if _, err := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true, Now: s.clock.Now()}); err != nil {
			s.Fatal(err)
		}
		before := s.dump(string(v.Run))
		perr := stops(s, fl, "t", "7", workflow.StatusChanged, workflow.ErrChanged, journal.ErrUnsettled)
		if !strings.Contains(perr.Error(), "hold#0/refund#0") || !strings.Contains(perr.Error(), "may have given back charge#0") || errors.As(perr, new(*workflow.CallError)) {
			s.Fatalf("it must name the effect, and be no failure of the call: %v", perr)
		}
		s.equal("nothing was started", s.dump(string(v.Run)) == before, true)
		s.refuses("t", journal.ResetRequest{From: "hold#0"}, "hold#0/refund#0")
		s.refuses("t", journal.ResetRequest{From: "hold#0", NextKey: []string{"hold#0"}}, "hold#0/refund#0")
		s.equal("the charge", s.keys("charge 7"), "1 effects, one key")
	})
}

// forwardAlone are children that an operator acts on without their parent.
func forwardAlone(t *testing.T, h Harness) {
	// The payment's label waits, the call times out, and the order gives the
	// payment back.
	order := func(s *suite) workflow.Flow[string, string] {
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
	for _, lost := range []bool{false, true} {
		h.run(t, fmt.Sprintf("a child whose parent gave its call back goes no further (the refund's reply lost: %v)", lost), func(s *suite) {
			if lost {
				s.world.failNext("refund", errBoom)
			}
			stops(s, order(s), "o", "7", workflow.StatusFailed)
			kid := s.child("o", "pay#0")
			for _, from := range []string{"ok#0", "charge#0", journal.FromStart} {
				s.forward(kid, journal.ResetRequest{From: from}, "refund#0 of run o, above this one", "pay#0, which leads here")
			}
			ctx, v := context.Background(), s.view(kid)
			b, err := s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Flow: v.Flow, Version: v.Version, Input: v.StartInput, InputFP: v.StartFP, Now: s.clock.Now()})
			if err != nil {
				s.Fatal(err)
			}
			if _, err := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "boom"}, Now: s.clock.Now()}); err != nil {
				s.Fatal(err)
			}
			_, err = s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Flow: v.Flow, Version: v.Version, Input: v.StartInput, InputFP: v.StartFP, Now: s.clock.Now(), Resume: true})
			var e *journal.ForwardError
			if !errors.As(err, &e) || !errors.Is(err, workflow.ErrMisuse) {
				s.Fatalf("a resume: %v", err)
			}
			s.equal("still failed", s.view(kid).Status, journal.RunFailed)
		})
	}

	// A refund flow that failed, asked again without the order above it.
	for _, keyed := range []bool{true, false} {
		h.run(t, fmt.Sprintf("a refund flow asked alone gives nothing back twice (keyed: %v)", keyed), func(s *suite) {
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
				s.equal("the plan", err, error(nil))
			} else if !errors.As(err, new(*journal.ForwardError)) || !strings.Contains(err.Error(), "heck the provider") {
				s.Fatalf("the plan: %v", err)
			}
			if _, err = journal.PlanReset(s.view(kid), journal.ResetRequest{From: "send#0", NextKey: []string{"send#0"}}, s.read); !errors.Is(err, workflow.ErrMisuse) {
				s.Fatalf("a new key: %v", err)
			}
		})
	}
}
