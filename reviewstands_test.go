package workflow_test

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// scripted is a scripted world: what each named step answers next ("" = ok).
type scripted struct {
	t     *testing.T
	st    *journal.MemoryJournal
	say   map[string][]string
	keyed bool
	keys  map[string]string // key: the effect made under it
	made  []string          // every effect really made, in order: "card 90"
	log   []string
	hook  func(id string)
}

func newScripted(t *testing.T) *scripted {
	return &scripted{t: t, st: journal.NewMemoryJournal(), say: map[string][]string{}, keyed: true, keys: map[string]string{}}
}

func (z *scripted) next(id string) string {
	if z.hook != nil {
		z.hook(id)
	}
	q := z.say[id]
	if len(q) == 0 {
		return ""
	}
	z.say[id] = q[1:]
	return q[0]
}

func (z *scripted) script(id string, s ...string) { z.say[id] = append(z.say[id], s...) }

// act is an effect at a provider that dedupes by key.
func (z *scripted) act(ctx context.Context, id, in string) (string, error) {
	what := id + " " + in
	key := callKey(ctx)
	if z.keyed {
		if e, ok := z.keys[key]; ok {
			z.log = append(z.log, what+": stored answer")
			return e, nil
		}
	}
	a := z.next(id)
	switch a {
	case "no":
		z.log = append(z.log, what+": no")
		return "", errNo
	case "lost": // nothing happened, nobody knows
		z.log = append(z.log, what+": lost, not made")
		return "", errLost
	}
	z.keys[key] = what
	z.made = append(z.made, what)
	z.log = append(z.log, what+": made")
	if a == "made, lost" {
		return "", errLost
	}
	return what, nil
}

func (z *scripted) do(ctx workflow.Ctx, id, in string) (string, error) {
	return workflow.Do(ctx, id, provider{z.keyed, func(ctx context.Context, in string) (string, error) { return z.act(ctx, id, in) }}, in)
}

// step is a read-only step that answers what the script says.
func (z *scripted) step(ctx workflow.Ctx, id string) (string, error) {
	return workflow.Run(ctx, id, func(context.Context) (string, error) {
		a := z.next(id)
		if a == "no" {
			z.log = append(z.log, id+": no")
			return "", errNo
		}
		return a, nil
	}, workflow.ReadOnly())
}

func (z *scripted) run(fl workflow.Flow[string, string]) (string, error) {
	out, err := workflow.RunInline(bg, fl, "1", workflow.Store(z.st), workflow.RunIDOf("o"))
	z.log = append(z.log, fmt.Sprintf("== order ends: %q %v", out, err))
	return out, err
}

func (z *scripted) plan(req journal.ResetRequest) (journal.ResetPlan, error) {
	v, err := z.st.View(bg, "o")
	if err != nil {
		z.t.Fatal(err)
	}
	return journal.PlanReset(v, req, func(id workflow.RunID) (journal.View, error) { return z.st.View(bg, id) })
}

func (z *scripted) reset(req journal.ResetRequest) error {
	b, err := z.st.Begin(bg, journal.BeginRequest{Run: "o", Operator: true, Now: time.Now()})
	if err != nil {
		z.t.Fatal(err)
	}
	req.Now = time.Now()
	if _, err = z.st.Reset(bg, "o", b.Lease, req); err != nil {
		_, _ = z.st.Settle(bg, b.Lease, journal.Settlement{Run: "o", Abandon: true, Now: time.Now()})
	}
	z.log = append(z.log, fmt.Sprintf("== reset from %s next %q keepdone %v: %v", req.From, req.NextKey, req.KeepDone, err))
	return err
}

func (z *scripted) count(what string) (n int) {
	for _, m := range z.made {
		if m == what {
			n++
		}
	}
	return n
}

func (z *scripted) dump() string { return strings.Join(z.log, "\n") }

// payment pays through a child whose price is asked anew in every attempt.
func (z *scripted) payment() workflow.Flow[string, string] {
	return workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) {
		price, err := z.step(ctx, "quote")
		if err != nil {
			return "", err
		}
		if _, err := z.do(ctx, "card", price); err != nil {
			return "", err
		}
		_, err = z.step(ctx, "label")
		return price, err
	})
}

// A refund's run acts, and then fails: nobody knows whether the money went back.
// Made again it reads another amount, which would be a second refund beside the
// first: it stops instead, and only one is ever sent.
func TestReviewRefundThatAsksForSomethingElse(t *testing.T) {
	z := newScripted(t)
	charge := z.payment()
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
		_, err := workflow.Call(ctx, "pay", charge, v)
		if err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			_, _ = workflow.Call(workflow.Compensating(ctx, ref), "refund", refund, v)
			return "", err
		}
		return "shipped", nil
	})
	z.script("quote", "90", "100", "110")
	z.script("label", "no")
	z.script("courier", "no", "no", "no")
	z.script("how", "a", "b")
	z.script("receipt", "no")
	_, _ = z.run(order)
	must := func(req journal.ResetRequest) {
		t.Helper()
		if err := z.reset(req); err != nil {
			t.Fatalf("%v\n%s", err, z.dump())
		}
	}
	must(journal.ResetRequest{From: "pay#0"})
	_, _ = z.run(order) // refund "a" made, receipt fails: unknown
	if err := z.reset(journal.ResetRequest{From: "courier#0"}); err == nil || !strings.Contains(err.Error(), "reset from refund#0, which sends it again") {
		t.Fatalf("a reset over a refund nobody knows about: %v", err)
	}
	must(journal.ResetRequest{From: "refund#0"})
	_, _ = z.run(order) // refund "b" beside "a"
	if a, b := z.count("back a"), z.count("back b"); a != 1 || b != 0 || !strings.Contains(z.dump(), "back#0 of attempt 1 gave back something for a run above") {
		t.Errorf("refund a sent %d times and b %d times, want a once and a stop\n%s", a, b, z.dump())
	}
}

// A call without a key inside a child runs again; does anybody say so?
func TestReviewKeylessInAChildIsTold(t *testing.T) {
	z := newScripted(t)
	z.keyed = false
	charge := z.payment()
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Call(ctx, "pay", charge, v) })
	z.script("quote", "90", "90")
	z.script("label", "no")
	_, _ = z.run(order)
	p, err := z.plan(journal.ResetRequest{From: "pay#0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := z.reset(journal.ResetRequest{From: "pay#0"}); err != nil {
		return
	}
	_, _ = z.run(order)
	if s := fmt.Sprintf("%+v", p); z.count("card 90") == 2 && !strings.Contains(s, "card#0") {
		t.Errorf("charged twice, and the plan never named card#0: %s", s)
	}
}

// The month's own saga gave back what the payment's last attempt charged,
// and the month then continued as new. What an earlier attempt of the payment
// charged stands. Starting again from month 1 makes a new payment child: the
// guard must ask, as it does when the month did not continue.
func TestReviewGuardOverAGenerationsSaga(t *testing.T) {
	for _, continues := range []bool{false, true} {
		t.Run(fmt.Sprint("continues ", continues), func(t *testing.T) {
			z := newScripted(t)
			charge := z.payment()
			var self workflow.Flow[string, string]
			pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
				if v == "2" {
					_, err := z.step(ctx, "month2")
					return "", err
				}
				price, err := workflow.Call(ctx, "charge", charge, v)
				if err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := z.step(ctx, "courier"); err != nil {
					if _, err := z.do(workflow.Compensating(ctx, ref), "back", price); err != nil {
						return "", err
					}
					if continues {
						return "", self.ContinueAsNew(ctx, "2")
					}
					return "", err
				}
				return price, nil
			})
			self = pay
			order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Call(ctx, "pay", pay, v) })
			z.script("quote", "90", "100", "90")
			z.script("label", "no") // attempt 1 charged 90 and failed
			z.script("courier", "no")
			z.script("month2", "no")
			_, _ = z.run(order)
			if err := z.reset(journal.ResetRequest{From: "pay#0"}); err != nil {
				t.Fatal(err)
			}
			_, _ = z.run(order) // charges 100, gives 100 back
			p, perr := z.plan(journal.ResetRequest{From: "pay#0"})
			err := z.reset(journal.ResetRequest{From: "pay#0"})
			if err != nil {
				return
			}
			out, _ := z.run(order)
			if z.count("card 90") > 1 {
				t.Errorf("nobody asked, and 90 is charged %d times, given back 0 times; order %q; plan %v notes %q\n%s", z.count("card 90"), out, perr, p.Notes, z.dump())
			}
		})
	}
}

// A call names every run ever made for it, a Call's child for another input
// too. The order kept its done payment child (KeepDoneChildren), then asked for
// another amount, then for the first one again.
func TestReviewCallOfAnEarlierInput(t *testing.T) {
	for _, detour := range []bool{false, true} {
		t.Run(fmt.Sprint("by another input ", detour), func(t *testing.T) {
			z := newScripted(t)
			charge := z.payment()
			pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
				price, err := workflow.Call(ctx, "charge", charge, v)
				if err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := z.step(ctx, "courier"); err != nil {
					_, err := z.do(workflow.Compensating(ctx, ref), "back", price)
					return "not shipped", err
				}
				return "shipped", nil
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
				cart, err := z.step(ctx, "cart")
				if err != nil {
					return "", err
				}
				if _, err := workflow.Call(ctx, "pay", pay, cart); err != nil {
					return "", err
				}
				return z.step(ctx, "close")
			})
			z.script("quote", "90", "100")
			z.script("label", "no")
			z.script("courier", "no")
			z.script("close", "no", "no")
			must := func(req journal.ResetRequest) {
				t.Helper()
				if err := z.reset(req); err != nil {
					t.Fatalf("%v\n%s", err, z.dump())
				}
			}
			z.script("cart", "A", "A")
			_, _ = z.run(order) // cart A: 90 charged, label fails
			must(journal.ResetRequest{From: "cart#0"})
			_, _ = z.run(order) // cart A: 100 charged and given back; pay is done; the order fails after it
			if detour {
				z.script("cart", "B")
				z.script("quote", "50")
				must(journal.ResetRequest{From: "cart#0", KeepDone: true})
				_, _ = z.run(order) // cart B
			}
			z.script("cart", "A")
			z.script("quote", "90")
			p, _ := z.plan(journal.ResetRequest{From: "cart#0"})
			if err := z.reset(journal.ResetRequest{From: "cart#0"}); err != nil {
				return
			}
			_, _ = z.run(order)
			if z.count("card 90") > 1 {
				t.Errorf("nobody asked, and 90 is charged %d times; notes %q\n%s", z.count("card 90"), p.Notes, z.dump())
			}
		})
	}
}

// Two resets in a row before a worker took the run. The first keeps the done
// payment child, so the guard has nothing to ask; the second does not keep it,
// and its plan sees no call at all.
func TestReviewTwoResetsForgetTheGuard(t *testing.T) {
	for _, two := range []bool{false, true} {
		t.Run(fmt.Sprint("two resets ", two), func(t *testing.T) {
			z := newScripted(t)
			charge := z.payment()
			pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
				price, err := workflow.Call(ctx, "charge", charge, v)
				if err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := z.step(ctx, "courier"); err != nil {
					_, err := z.do(workflow.Compensating(ctx, ref), "back", price)
					return "not shipped", err
				}
				return "shipped", nil
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
				if _, err := workflow.Call(ctx, "pay", pay, v); err != nil {
					return "", err
				}
				return z.step(ctx, "close")
			})
			z.script("quote", "90", "100", "90")
			z.script("label", "no")
			z.script("courier", "no")
			z.script("close", "no")
			_, _ = z.run(order) // 90 charged, label fails
			if err := z.reset(journal.ResetRequest{From: "pay#0"}); err != nil {
				t.Fatal(err)
			}
			_, _ = z.run(order) // 100 charged and given back, pay is done, the order fails after it
			from := "pay#0"
			if two {
				if err := z.reset(journal.ResetRequest{From: from, KeepDone: true}); err != nil {
					t.Fatal(err)
				}
				from = journal.FromBody
			}
			p, _ := z.plan(journal.ResetRequest{From: from})
			if err := z.reset(journal.ResetRequest{From: from}); err != nil {
				return
			}
			_, _ = z.run(order)
			if z.count("card 90") > 1 {
				t.Errorf("nobody asked, and 90 is charged %d times; again %v notes %q\n%s", z.count("card 90"), p.Again, p.Notes, z.dump())
			}
		})
	}
}

var firstOffer = regexp.MustCompile(`reset (?:run \S+ )?from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(KeepDoneChildren\(\))?(?: and )?(DropTakenSignals\(\))?`)

// wayOn is the first whole request a refusal writes out, for an operator who does
// what it says and thinks no further.
func wayOn(t *testing.T, refusal error) journal.ResetRequest {
	t.Helper()
	m := firstOffer.FindStringSubmatch(refusal.Error())
	if m == nil {
		t.Fatalf("a refusal with no way on: %v", refusal)
	}
	names := func(list string) (out []string) {
		for _, q := range strings.Split(list, ", ") {
			if q != "" {
				out = append(out, strings.Trim(q, `"`))
			}
		}
		return out
	}
	return journal.ResetRequest{From: m[1], NextKey: names(m[2]), KeepDone: m[3] != "", DropSignals: m[4] != ""}
}

// A refund that was itself undone (the customer is charged again) as a
// compensation of the refund: such a chain is refused at once, since the new
// charge would be an effect that nothing ever asks about.
func TestReviewRefundThatWasUndone(t *testing.T) {
	z := newScripted(t)
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		price, err := z.step(ctx, "quote")
		if err != nil {
			return "", err
		}
		if _, err := z.do(ctx, "card", price); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "label"); err != nil {
			if _, err := z.do(workflow.Compensating(ctx, ref), "back", price); err != nil {
				return "", err
			}
			back, _ := workflow.LastCall(ctx)
			if _, err := z.do(workflow.Compensating(ctx, back), "recharge", price); err != nil {
				return "", err
			}
			return "", err
		}
		return price, nil
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		_, err := workflow.Call(ctx, "pay", pay, v)
		if err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			_, _ = z.do(workflow.Compensating(ctx, ref), "void", v)
			return "", err
		}
		return "shipped", nil
	})
	z.script("quote", "90")
	z.script("label", "no")
	if _, err := z.run(order); err == nil || !strings.Contains(z.dump(), "back#0, which itself undoes card#0") || z.count("recharge 90") != 0 {
		t.Errorf("the chain is not refused: %v\n%s", err, z.dump())
	}
}
