package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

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

// resetTwice are resets over a compensation an earlier reset sent to history.
func resetTwice(t *testing.T, h Harness) {
	for _, from := range []string{"courier#0", journal.FromStart} {
		h.run(t, "a second reset knows what the first sent to history: "+from, func(s *suite) {
			s.world.failNext("courier", errBoom)
			stops(s, s.order(), "o", "7", workflow.StatusFailed)
			s.mustReset("o", journal.ResetRequest{From: "refund#0"})
			s.equal("a reset from a compensation does not move", s.view("o").Attempts[0].From, "refund#0")
			s.equal("the mark", s.record("o", "charge#0").Compensation[0], journal.Compensation{By: "refund#0", Request: s.record("o", "charge#0").Compensation[0].Request, Attempt: 1, Outcome: journal.UndoneDone})
			s.mustReset("o", journal.ResetRequest{From: from})
			if from != journal.FromStart {
				s.equal("moved", s.view("o").Attempts[1].From, "charge#0")
			}
			s.equal("output", done(s, s.order(), "o", "7"), "shipped")
			s.equal("charges", s.keys("charge 7"), "2 effects, key ~d1")
			s.equal("refunds", s.keys("refund 7"), "1 effects, one key")
		})
	}

	unknown := func(s *suite) {
		s.world.failNext("courier", errBoom)
		s.world.failNext("refund", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
	}
	h.run(t, "a mark nobody knows about refuses every later reset", func(s *suite) {
		unknown(s)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		s.equal("the mark", s.record("o", "charge#0").Compensation[0].Outcome, journal.UndoneUnknown)
		for _, from := range []string{"courier#0", "charge#0", journal.FromStart} {
			s.refuses("o", journal.ResetRequest{From: from}, "refund#0", "attempt 1", `NextKey("charge#0")`, `KeepCompensated("charge#0")`)
		}
		s.refuses("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"courier#0"}})
		s.refuses("o", journal.ResetRequest{From: "charge#0", KeepCompensated: []string{"charge#0"}, NextKey: []string{"charge#0"}}, "undone or it was not")
		stops(s, s.order(), "o", "7", workflow.StatusFailed) // left alone, its path makes the refund again, under its key
		s.equal("refunds", s.keys("refund 7"), "1 effects, one key")
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		s.equal("output", done(s, s.order(), "o", "7"), "shipped")
		s.equal("charges", s.keys("charge 7"), "2 effects, key ~d1")
	})
	h.run(t, "an unknown compensation of the call reset from", func(s *suite) {
		unknown(s)
		s.refuses("o", journal.ResetRequest{From: "charge#0"}, "refund#0", `NextKey("charge#0")`)
		s.mustReset("o", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
		done(s, s.order(), "o", "7")
		s.equal("it was undone: a new key", s.keys("charge 7"), "2 effects, key ~d1")
	})
	h.run(t, "an unknown compensation that did not happen", func(s *suite) {
		unknown(s)
		s.mustReset("o", journal.ResetRequest{From: "charge#0", KeepCompensated: []string{"charge#0"}})
		done(s, s.order(), "o", "7")
		s.equal("the old key", s.keys("charge 7"), "1 effects, one key")
	})
	for _, refund := range []error{nil, errBoom} {
		h.run(t, fmt.Sprintf("what an operator settled stays settled (the refund said %v)", refund), func(s *suite) {
			s.world.failNext("courier", errBoom)
			s.world.failNext("refund", refund)
			stops(s, s.order(), "o", "7", workflow.StatusFailed)
			s.mustReset("o", journal.ResetRequest{From: "refund#0"})
			s.mustReset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"charge#0"}})
			s.equal("the mark", s.record("o", "charge#0").Compensation[0].Outcome, journal.UndoneSettled)
			done(s, s.order(), "o", "7")
			s.mustReset("o", journal.ResetRequest{From: "courier#0"})
			s.equal("not moved", s.view("o").Attempts[2].From, "courier#0")
			done(s, s.order(), "o", "7")
			s.equal("charges", s.keys("charge 7"), "1 effects, one key")
		})
	}

	h.run(t, "one compensation of two that nobody knows about is enough", func(s *suite) {
		fl := workflow.Define("two", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			_, err := do(ctx, "courier", s.keyed("courier"), in)
			if err != nil {
				_, a := do(workflow.Compensating(ctx, ref), "refundA", s.keyed("refundA"), in)
				_, b := do(workflow.Compensating(ctx, ref), "refundB", s.keyed("refundB"), in)
				return "", errors.Join(err, a, b)
			}
			return "shipped", nil
		})
		s.world.failNext("courier", errBoom)
		s.world.failNext("refundB", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "refundB#0")
		s.mustReset("o", journal.ResetRequest{From: "refundA#0"})
		s.equal("marks", len(s.record("o", "charge#0").Compensation), 2)
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "refundB#0")
		stops(s, fl, "o", "7", workflow.StatusFailed) // both made again, both done
		s.mustReset("o", journal.ResetRequest{From: "refundB#0"})
		s.equal("replaced, not added", len(s.record("o", "charge#0").Compensation), 2)
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		done(s, fl, "o", "7")
		s.equal("charges", s.keys("charge 7"), "2 effects, key ~d1")
		s.equal("refunds", s.keys("refundA 7")+", "+s.keys("refundB 7"), "1 effects, one key, 1 effects, one key")
	})

	h.run(t, "compensations in any order move the point as far as it must go", func(s *suite) {
		fl := workflow.Define("any", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "reserve", s.keyed("reserve"), in); err != nil {
				return "", err
			}
			reserved, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			charged, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "courier", s.keyed("courier"), in); err != nil {
				_, a := do(workflow.Compensating(ctx, charged), "refund", s.keyed("refund"), in)
				_, b := do(workflow.Compensating(ctx, reserved), "release", s.keyed("release"), in)
				return "", errors.Join(err, a, b)
			}
			return "shipped", nil
		})
		s.world.failNext("courier", errBoom)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"charge#0"}})
		s.equal("moved for the one not named", s.view("o").Attempts[0].From, "reserve#0")
		done(s, fl, "o", "7")
		s.equal("reservations", s.keys("reserve 7"), "2 effects, key ~d1")
		s.equal("charges", s.keys("charge 7"), "1 effects, one key")
	})

	h.run(t, "KeepCompensated names only what was undone", func(s *suite) {
		s.world.failNext("courier", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.refuses("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"courier#0"}}, "it can name charge#0")
		s.refuses("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{}}, "names no effect")
	})

	h.run(t, "a Run's compensation is remembered too", func(s *suite) {
		hold := func(ctx workflow.Ctx) error {
			_, err := workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) { return s.world.call(ctx, "hold", "7", false) })
			return err
		}
		fl := workflow.Define("held", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			if err := hold(ctx); err != nil {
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
		s.refuses("o", journal.ResetRequest{From: "courier#0"}, "void#0", `"hold#0"`)
		s.mustReset("o", journal.ResetRequest{From: "void#0"})
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "void#0"})
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		s.equal("moved by the mark", s.view("o").Attempts[2].From, "hold#0")
		done(s, fl, "o", "7")
		s.equal("holds", s.world.count("hold 7"), 2)
	})

	h.run(t, "a path that no longer compensates stops the run", func(s *suite) {
		s.world.failNext("courier", errBoom)
		stops(s, s.order(), "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		ships := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := do(ctx, "charge", s.keyed("charge"), in)
			_, _ = do(ctx, "courier", s.keyed("courier"), in)
			return "shipped anyway", err
		})
		err := stops(s, ships, "o", "7", workflow.StatusChanged, workflow.ErrChanged)
		if !strings.Contains(err.Error(), "charge#0") || !strings.Contains(err.Error(), "attempt 1") {
			s.Fatalf("it must name the effect and the attempt: %v", err)
		}
		s.mustReset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"charge#0"}})
		s.equal("output", done(s, ships, "o", "7"), "shipped anyway")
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
}

// resetChildSagas are resets of a parent over children whose own sagas ran.
func resetChildSagas(t *testing.T, h Harness) {
	// pay charges and takes a fee, and gives both back when the label fails.
	pay := func(s *suite) workflow.Flow[string, string] {
		return workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			for _, x := range []string{"charge", "fee"} {
				if _, err := do(ctx, x, s.keyed(x), in); err != nil {
					return "", g.back(ctx, err)
				}
				g.did(ctx, "un"+x, s.keyed("un"+x), in)
			}
			if _, err := do(ctx, "label", s.keyed("label "+in), in); err != nil {
				return "", g.back(ctx, err)
			}
			return "paid", nil
		})
	}
	buy := func(s *suite) workflow.Flow[string, string] {
		return workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", pay(s), in) })
	}

	h.run(t, "a child that gave its charge back charges again under a new key", func(s *suite) {
		s.world.failNext("label 7", errBoom)
		stops(s, buy(s), "b", "7", workflow.StatusFailed)
		plan, err := journal.PlanReset(s.view("b"), journal.ResetRequest{From: "pay#0"}, s.read)
		if err != nil || len(plan.Notes) != 2 || !strings.Contains(strings.Join(plan.Notes, "\n"), "uncharge#0 undid charge#0") {
			s.Fatalf("the plan: %q (%v)", plan.Notes, err)
		}
		s.mustReset("b", journal.ResetRequest{From: "pay#0"})
		s.equal("output", done(s, buy(s), "b", "7"), "paid")
		s.equal("charge and fee", s.keys("charge 7")+", "+s.keys("fee 7"), "2 effects, key ~d1, 2 effects, key ~d1")
	})
	h.run(t, "KeepCompensated reaches one effect inside a child", func(s *suite) {
		s.world.failNext("label 7", errBoom)
		stops(s, buy(s), "b", "7", workflow.StatusFailed)
		s.refuses("b", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/label#0"}}, "pay#0/charge#0")
		s.mustReset("b", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}})
		done(s, buy(s), "b", "7")
		s.equal("the charge", s.keys("charge 7"), "1 effects, one key")
		s.equal("the fee", s.keys("fee 7"), "2 effects, key ~d1")
	})
	h.run(t, "KeepCompensated of a call keeps every effect of its child", func(s *suite) {
		s.world.failNext("label 7", errBoom)
		stops(s, buy(s), "b", "7", workflow.StatusFailed)
		s.mustReset("b", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}})
		done(s, buy(s), "b", "7")
		s.equal("charge and fee", s.keys("charge 7")+", "+s.keys("fee 7"), "1 effects, one key, 1 effects, one key")
	})
	for name, x := range map[string]struct {
		req    journal.ResetRequest
		charge string
		same   bool // the child
	}{
		"it was undone: a new child":  {journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, "2 effects, another key", false},
		"it was not: the same charge": {journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}}, "1 effects, one key", true},
	} {
		h.run(t, "nobody knows about a refund inside a child, "+name, func(s *suite) {
			s.world.failNext("label 7", errBoom)
			s.world.failNext("uncharge", errBoom)
			stops(s, buy(s), "b", "7", workflow.StatusFailed)
			old := s.child("b", "pay#0")
			for _, from := range []string{"pay#0", journal.FromStart} {
				s.refuses("b", journal.ResetRequest{From: from}, "uncharge#0", `NextKey("pay#0")`, `KeepCompensated("pay#0/charge#0")`)
			}
			s.mustReset("b", x.req)
			done(s, buy(s), "b", "7")
			s.equal("the charge", s.keys("charge 7"), x.charge)
			s.equal("the child", s.child("b", "pay#0") == old, x.same)
		})
	}

	h.run(t, "one payout of ten nobody knows about is settled alone", func(s *suite) {
		items := []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}
		fl := workflow.Define("all", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "payouts", pay(s), items)
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "paid", g.Done())
			if err == nil && r.Failed > 0 {
				err = fmt.Errorf("%d failed", r.Failed)
			}
			return fmt.Sprint(r.Succeeded), err
		})
		for _, x := range []string{"next", "keep"} {
			s.world = newProvider()
			s.world.failNext("label 3", errBoom)
			s.world.failNext("uncharge", errBoom)
			stops(s, fl, x, "", workflow.StatusFailed)
			err := s.reset(x, journal.ResetRequest{From: "payouts#0"})
			if err == nil {
				s.Fatal("the reset went through")
			}
			_, name, ok := strings.Cut(err.Error(), `NextKey("`)
			name, _, _ = strings.Cut(name, `"`)
			if !ok || !strings.HasPrefix(name, "payouts#0/") || len(name) > len("payouts#0/")+8 {
				s.Fatalf("the refusal must name the item, short: %v", err)
			}
			req, want := journal.ResetRequest{From: "payouts#0", NextKey: []string{name}}, "2 effects, another key"
			if x == "keep" {
				req, want = journal.ResetRequest{From: "payouts#0", KeepCompensated: []string{name}}, "1 effects, one key"
			}
			s.mustReset(x, req)
			s.equal("output", done(s, fl, x, ""), "10")
			for _, i := range items {
				if i == "3" {
					s.equal("payout 3", s.keys("charge 3"), want)
				} else {
					s.equal("payout "+i, s.keys("charge "+i), "1 effects, one key")
				}
			}
		}
	})

	h.run(t, "a refund that becomes unknown after the reset stops the parent", func(s *suite) {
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
		if err := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true, Now: s.clock.Now()}); err != nil {
			s.Fatal(err)
		}
		before := s.dump(string(v.Run))
		perr := stops(s, fl, "t", "7", workflow.StatusChanged, workflow.ErrChanged)
		if !strings.Contains(perr.Error(), "charge#0") || errors.As(perr, new(*workflow.CallError)) {
			s.Fatalf("it must name the effect, and be no failure of the call: %v", perr)
		}
		s.equal("nothing was started", s.dump(string(v.Run)) == before, true)
		s.refuses("t", journal.ResetRequest{From: "hold#0"}, `KeepCompensated("hold#0/charge#0")`)
		s.mustReset("t", journal.ResetRequest{From: "hold#0", KeepCompensated: []string{"hold#0"}})
		stops(s, fl, "t", "7", workflow.StatusWaiting)
		s.equal("the charge", s.keys("charge 7"), "1 effects, one key")
	})

	h.run(t, "an ended generation's compensation is final", func(s *suite) {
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
			_ = g.back(ctx, nil)
			return "", self.ContinueAsNew(ctx, "2")
		})
		fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "sub", sub, in) })
		s.world.failNext("ship", errBoom)
		stops(s, fl, "t", "7", workflow.StatusFailed)
		plan, err := journal.PlanReset(s.view("t"), journal.ResetRequest{From: "sub#0"}, s.read)
		if err != nil || !strings.Contains(strings.Join(plan.Notes, " "), "generation 1: charge#0") {
			s.Fatalf("%q %v", plan.Notes, err)
		}
		s.refuses("t", journal.ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/charge#0"}})
		s.mustReset("t", journal.ResetRequest{From: "sub#0"})
		done(s, fl, "t", "7")
		s.equal("charges", s.keys("charge 7"), "2 effects, key ~d1")
	})

	h.run(t, "a stop passed on to a child gives its seat back", func(s *suite) {
		stop := workflow.NewSignal[string]("stop")
		kid := workflow.Define("seat", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "reserve", s.keyed("reserve"), in); err != nil {
				return "", err
			}
			var g saga
			g.did(ctx, "release", s.keyed("release"), in)
			return workflow.Select(ctx, "paid-or-stop",
				workflow.On(approve, func(workflow.Ctx, string) (string, error) { return "seated", nil }),
				workflow.On(stop, func(ctx workflow.Ctx, _ string) (string, error) { return "stopped", g.back(ctx, nil) }))
		}, workflow.Accepts(approve, stop))
		fl := workflow.Define("trip", func(ctx workflow.Ctx, in string) (string, error) {
			g, err := workflow.Spawn(ctx, "seat", kid, []string{in})
			if err != nil {
				return "", err
			}
			out := func(_ workflow.Ctx, r workflow.GroupResult[string]) (string, error) { return r.Children[0].Out, nil }
			return workflow.Select(ctx, "seated-or-stop", workflow.On(g.Done(), out), workflow.On(stop, func(ctx workflow.Ctx, why string) (string, error) {
				if _, err := workflow.Run(ctx, "forward", func(context.Context) (string, error) { return "", s.send(s.child("t", "seat#0"), "stop", `"`+why+`"`) }); err != nil {
					return "", err
				}
				r, err := workflow.Wait(ctx, "tidied", g.Done())
				if err != nil {
					return "", err
				}
				return out(ctx, r)
			}))
		}, workflow.Accepts(stop))
		stops(s, fl, "t", "7", workflow.StatusWaiting)
		s.mustSend("t", "stop", `"rain"`)
		if _, err := inline(s, fl, "t", "7"); errors.Is(err, workflow.ErrWaiting) { // the child takes the stop at its next turn
			s.equal("the parent waits for its child", s.view("t").Status, journal.RunWaiting)
		} else if err != nil {
			s.Fatal(err)
		}
		s.equal("output", done(s, fl, "t", "7"), "stopped")
		s.equal("released", s.keys("release 7"), "1 effects, one key")
		kidRun := s.child("t", "seat#0")
		s.equal("the child ended by itself", s.view(kidRun).Status, journal.RunDone)
		s.mustReset("t", journal.ResetRequest{From: journal.FromStart, DropSignals: true})
		stops(s, fl, "t", "7", workflow.StatusWaiting)
		s.equal("a new seat, not the released one", s.keys("reserve 7"), "2 effects, key ~d1")
	})
}
