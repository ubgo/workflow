package contracttest

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

func (z *scripted) pages() string {
	var out []string
	var walk func(workflow.RunID)
	seen := map[workflow.RunID]bool{}
	walk = func(id workflow.RunID) {
		if seen[id] {
			return
		}
		seen[id] = true
		v, err := z.st.View(bg, id)
		if err != nil {
			return
		}
		for _, e := range v.Page {
			out = append(out, fmt.Sprintf("%s %s: %s", v.Flow, id, e.Output))
		}
		for _, l := range v.Children {
			walk(l.Run)
		}
		for _, p := range v.Past {
			for _, l := range p.Children {
				walk(l.Run)
			}
		}
	}
	walk("o")
	return strings.Join(out, "\n")
}

// inline runs the order as an operator of RunInline does.
func (z *scripted) inline(fl workflow.Flow[string, string], o ...workflow.InlineOption) (string, error) {
	out, err := workflow.RunInline(bg, fl, "1", append(o, workflow.Store(z.st), workflow.RunIDOf("o"))...)
	z.log = append(z.log, fmt.Sprintf("== order ends: %q %v", out, err))
	return out, err
}

// Items of a Spawn that changed: is what they charged told?
func TestForwardSpawnItemsOfAnotherInput(t *testing.T) {
	z := newScripted(t)
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) { return z.do(ctx, "card", v) })
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		cart, err := z.step(ctx, "cart")
		if err != nil {
			return "", err
		}
		g, err := workflow.Spawn(ctx, "pays", pay, []string{cart, "fee"})
		if err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return "", err
		}
		return z.step(ctx, "close")
	})
	z.script("cart", "A", "B")
	z.script("close", "no")
	_, _ = z.run(order)
	p, err := z.plan(journal.ResetRequest{From: "cart#0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := z.reset(journal.ResetRequest{From: "cart#0"}); err != nil {
		t.Fatal(err)
	}
	if _, err := z.run(order); err != nil {
		t.Fatal(err)
	}
	if s := strings.Join(p.Notes, "") + z.pages(); z.count("card A") == 1 && z.count("card B") == 1 && !strings.Contains(s, "stands") {
		t.Errorf("A and B are charged, and neither the plan nor a page says that A stands:\n%q\n%s", p.Notes, z.pages())
	}
}

// The payment's own quote changes: same child, its card is charged again.
func TestForwardCallOfAnotherInputInAChild(t *testing.T) {
	z := newScripted(t)
	charge := z.payment()
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", charge, v); err != nil {
			return "", err
		}
		return z.step(ctx, "courier")
	})
	z.script("quote", "90", "100")
	z.script("courier", "no")
	_, _ = z.run(order)
	p, err := z.plan(journal.ResetRequest{From: "pay#0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := z.reset(journal.ResetRequest{From: "pay#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = z.run(order)
	if s := strings.Join(p.Notes, "") + z.pages(); z.count("card 90") == 1 && z.count("card 100") == 1 && !strings.Contains(s, "card#0") {
		t.Errorf("charged 90 and 100, and neither the plan nor a page names card#0:\n%q\n%s", p.Notes, z.pages())
	}
}

// An operator of RunInline whose refund flow left a detached run that sleeps.
func TestForwardInlineRefusalWithADetachedRunBelowTheRefund(t *testing.T) {
	z := newScripted(t)
	mail := workflow.Define("mail", func(ctx workflow.Ctx, v string) (string, error) {
		return "", workflow.Sleep(ctx, "tomorrow", 24*time.Hour)
	})
	back := workflow.Define("back", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := workflow.Spawn(ctx, "mail", mail, []string{v}, workflow.Detach()); err != nil {
			return "", err
		}
		return z.do(ctx, "refund", v)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "card", v); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			_, _ = workflow.Call(workflow.Compensating(ctx, ref), "back", back, v)
			return "", err
		}
		return "shipped", nil
	})
	z.script("courier", "no")
	z.script("refund", "lost", "lost", "lost", "lost", "lost", "lost")
	_, _ = z.inline(order)
	_, err := z.inline(order, workflow.ResetFrom("courier#0"))
	if s := fmt.Sprint(err); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(s, "which still gives something back: back#0/mail") ||
		!strings.Contains(s, "with a new RunIDOf") {
		t.Fatalf("the refusal does not say what still runs, or how to go on: %v", err)
	}
	if _, err := workflow.RunInline(bg, order, "1", workflow.Store(z.st), workflow.RunIDOf("o2")); err != nil {
		t.Errorf("the new run it speaks of: %v", err)
	}
}

// The order pays with card A, gives it back, pays with card B and waits for the
// courier. A reset from the courier goes over none of it: the refund stays, and
// the order ships on B.
func TestForwardResetAfterARefundThatStays(t *testing.T) {
	for name, first := range map[string]string{"lost": "lost", "made, lost": "made, lost", "done at once": ""} {
		t.Run(name, func(t *testing.T) {
			z := newScripted(t)
			order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
				if _, err := z.do(ctx, "cardA", v); err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				paid := "A"
				if _, err := z.step(ctx, "stock"); err != nil {
					if _, err := z.do(workflow.Compensating(ctx, ref), "refund", v); err != nil {
						return "", err
					}
					if _, err := z.do(ctx, "cardB", v); err != nil {
						return "", err
					}
					paid = "B"
				}
				if _, err := z.step(ctx, "courier"); err != nil {
					return "", err
				}
				return "shipped on " + paid, nil
			})
			z.script("stock", "no")
			z.script("refund", first)
			z.script("courier", "no")
			_, _ = z.run(order)
			if first != "" {
				if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
					t.Fatal(err)
				}
				_, _ = z.run(order)
			} // the refund is done now, B is paid, the courier fails
			if err := z.reset(journal.ResetRequest{From: "courier#0"}); err != nil {
				t.Fatalf("the refund is before the point and stays, and the reset is refused: %v", err)
			}
			if out, err := z.run(order); err != nil || out != "shipped on B" || z.count("cardA 1") != 1 || z.count("cardB 1") != 1 || z.count("refund 1") != 1 {
				t.Errorf("%q %v\n%s", out, err, z.dump())
			}
			if err := z.reset(journal.ResetRequest{From: "cardA#0"}); err == nil {
				t.Errorf("card A was given back, and the reset makes it again")
			}
		})
	}
}

// What the forward rule means for ordinary use: which resets it leaves, and which
// it refuses.
func TestForwardOrdinaryUse(t *testing.T) {
	try := func(z *scripted, name string, req journal.ResetRequest, ok bool) {
		t.Helper()
		_, err := z.plan(req)
		if ok != (err == nil) || !ok && !errors.As(err, new(*journal.ForwardError)) {
			t.Errorf("%s, from %s, keepdone %v, next %v: want allowed %v, got %v", name, req.From, req.KeepDone, req.NextKey, ok, err)
		}
	}
	// a child that tried card A, gave it back, paid with B and ended done
	{
		z := newScripted(t)
		pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.do(ctx, "cardA", v); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := z.step(ctx, "receipt"); err != nil {
				if _, err := z.do(workflow.Compensating(ctx, ref), "backA", v); err != nil {
					return "", err
				}
				return z.do(ctx, "cardB", v)
			}
			return "A", nil
		})
		order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.step(ctx, "cart"); err != nil {
				return "", err
			}
			if _, err := workflow.Call(ctx, "pay", pay, v); err != nil {
				return "", err
			}
			return z.step(ctx, "courier")
		})
		z.script("receipt", "no")
		z.script("courier", "no")
		_, _ = z.run(order)
		try(z, "child retried another card, done; after it", journal.ResetRequest{From: "courier#0"}, true)
		try(z, "child retried another card, done; before it", journal.ResetRequest{From: "cart#0"}, false)
		try(z, "child retried another card, done; before it", journal.ResetRequest{From: "cart#0", KeepDone: true}, true)
	}
	// ten payouts, one failed after it cleaned up behind itself
	{
		z := newScripted(t)
		pay := workflow.Define("payout", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.do(ctx, "send", v); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if v == "c" {
				if _, err := z.step(ctx, "book"); err != nil {
					_, _ = z.do(workflow.Compensating(ctx, ref), "back", v)
					return "", err
				}
			}
			return v, nil
		})
		all := workflow.Define("payouts", func(ctx workflow.Ctx, v string) (string, error) {
			g, err := workflow.Spawn(ctx, "each", pay, []string{"a", "b", "c", "d"})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "all", g.Done())
			if err != nil {
				return "", err
			}
			if r.Failed > 0 {
				return "", errNo
			}
			return "ok", nil
		})
		z.script("book", "no")
		_, _ = z.run(all)
		try(z, "one payout of four failed and gave itself back", journal.ResetRequest{From: "each#0"}, false)
		try(z, "one payout of four failed and gave itself back", journal.ResetRequest{From: "each#0", KeepDone: true}, false)
		try(z, "one payout of four failed and gave itself back", journal.ResetRequest{From: "each#0", KeepDone: true, NextKey: []string{"each#0"}}, false)
	}
	// a subscription that refunded in month 1
	for _, asChild := range []bool{false, true} {
		z := newScripted(t)
		self := workflow.Ref[string, string]("sub")
		sub := workflow.Define("sub", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.do(ctx, "card", "month "+v); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if v == "1" {
				if _, err := z.do(workflow.Compensating(ctx, ref), "back", v); err != nil {
					return "", err
				}
				return "", self.ContinueAsNew(ctx, "2")
			}
			return z.step(ctx, "mail")
		})
		z.script("mail", "no")
		if asChild {
			_, _ = z.run(workflow.Define("boss", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Call(ctx, "sub", sub, "1") }))
			try(z, "a subscription as a child, refunded in month 1", journal.ResetRequest{From: "sub#0"}, false)
			continue
		}
		_, _ = z.run(sub)
		try(z, "a subscription, refunded in month 1, failed in month 2", journal.ResetRequest{From: "card#0"}, true)
	}
	// a refund flow that has a saga of its own
	{
		z := newScripted(t)
		refund := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.do(ctx, "points", v); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := z.do(ctx, "back", v); err != nil {
				_, _ = z.do(workflow.Compensating(ctx, ref), "unpoints", v)
				return "", err
			}
			return "", nil
		})
		order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.do(ctx, "card", v); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			_, err := workflow.Call(workflow.Compensating(ctx, ref), "void", refund, v)
			return "", err
		})
		z.script("back", "lost")
		_, _ = z.run(order)
		try(z, "a refund flow that cleaned up behind itself", journal.ResetRequest{From: "void#0"}, false)
	}
	// something small was released: a seat, not money
	{
		z := newScripted(t)
		order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
			if _, err := z.do(ctx, "seat", v); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := z.do(ctx, "card", v); err != nil {
				_, _ = z.do(workflow.Compensating(ctx, ref), "release", v)
				return "", err
			}
			return "ok", nil
		})
		z.script("card", "no")
		_, _ = z.run(order)
		try(z, "card declined, the seat was released", journal.ResetRequest{From: "card#0"}, false)
		try(z, "card declined, the seat was released", journal.ResetRequest{From: "seat#0"}, false)
	}
}

// A new run is the way on, and it has its price: it sends the payouts again that
// still stand. The refusal says so, by name.
func TestForwardListsWhatANewRunSendsAgain(t *testing.T) {
	z := newScripted(t)
	pay := workflow.Define("payout", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "send", v); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if v == "c" {
			if _, err := z.step(ctx, "book"); err != nil {
				_, _ = z.do(workflow.Compensating(ctx, ref), "back", v)
				return "", err
			}
		}
		return v, nil
	})
	all := workflow.Define("payouts", func(ctx workflow.Ctx, v string) (string, error) {
		g, err := workflow.Spawn(ctx, "each", pay, []string{"a", "b", "c"})
		if err != nil {
			return "", err
		}
		r, err := workflow.Wait(ctx, "all", g.Done())
		if err == nil && r.Failed > 0 {
			err = errNo
		}
		return "", err
	})
	z.script("book", "no")
	_, _ = z.run(all)
	err := z.reset(journal.ResetRequest{From: "each#0", KeepDone: true})
	var no *journal.ForwardError
	if !errors.As(err, &no) {
		t.Fatalf("a payout gave itself back, and its reset: %v", err)
	}
	got := map[string]int{}
	for _, e := range no.Effects {
		if got[string(e.State)]++; !strings.Contains(err.Error(), e.Name()) {
			t.Errorf("the refusal does not name %s: %v", e, err)
		}
	}
	if got["stands"] != 2 || got["given back"] != 1 || !strings.Contains(err.Error(), "a new run sends again what still stands") {
		t.Errorf("two stand and one is given back: %v", err)
	}
	if _, err := workflow.RunInline(bg, all, "1", workflow.Store(z.st), workflow.RunIDOf("o2")); err != nil {
		t.Fatal(err)
	}
	if z.count("send a") != 2 || z.count("send b") != 2 || z.count("send c") != 2 || z.count("back c") != 1 {
		t.Errorf("not what the refusal says:\n%s", z.dump())
	}
}

// The refund flow runs again from the refund, and reads another amount: the first
// was sent, so the second is not.
func TestForwardOneRefundOfTwoAmounts(t *testing.T) {
	z := newScripted(t)
	refund := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
		how, err := z.step(ctx, "how")
		if err != nil {
			return "", err
		}
		if _, err := z.do(ctx, "back", how); err != nil {
			return "", err
		}
		_, err = z.step(ctx, "receipt")
		return "", err
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "card", v); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			_, _ = workflow.Call(workflow.Compensating(ctx, ref), "refund", refund, v)
			return "", err
		}
		return "", nil
	})
	z.script("courier", "no")
	z.script("how", "90", "85")
	z.script("receipt", "no")
	_, _ = z.run(order)
	if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
		t.Fatal(err) // nobody knows what became of it, and it has a key
	}
	_, _ = z.run(order)
	if z.count("back 90") != 1 || z.count("back 85") != 0 {
		t.Errorf("one charge, two refunds:\n%s", z.dump())
	}
}
