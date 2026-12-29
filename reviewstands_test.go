package workflow_test

import (
	"context"
	"fmt"
	"regexp"
	"slices"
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
	z.log = append(z.log, fmt.Sprintf("== reset from %s next %q keep %q keepdone %v: %v", req.From, req.NextKey, req.KeepCompensated, req.KeepDone, err))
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

// The way on of a refusal that needs two names, followed to the letter.
func TestReviewBothNames(t *testing.T) {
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
	must(journal.ResetRequest{From: "refund#0"})
	_, _ = z.run(order) // refund "b" made and done: "a" stands in its attempt 1
	req := journal.ResetRequest{From: "courier#0"}
	for i := range 6 {
		err := z.reset(req)
		if err == nil {
			t.Logf("accepted after %d\n%s", i, z.dump())
			return
		}
		n := wayOn(t, err)
		if n.From == req.From && slices.Equal(n.NextKey, req.NextKey) {
			break
		}
		req = n
	}
	if err := z.reset(journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0", "refund#0"}}); err != nil {
		t.Errorf("both names at once: %v", err)
	}
	t.Errorf("each refusal's own advice, followed as written, never gets a plan:\n%s", z.dump())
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

// A month gave its charge back in two parts: one is done, nobody knows
// about the other. The customer pays by phone, and the operator keeps the
// charge. The month fails once more: the first part must go out as a new request.
func TestReviewKeptInAnEndedGeneration(t *testing.T) {
	for _, continues := range []bool{false, true} {
		t.Run(fmt.Sprint("continues ", continues), func(t *testing.T) {
			z := newScripted(t)
			var self workflow.Flow[string, string]
			pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
				if v == "2" {
					_, err := z.step(ctx, "month2")
					return "", err
				}
				if _, err := z.do(ctx, "card", "90"); err != nil {
					return "", err
				}
				ref, _ := workflow.LastCall(ctx)
				if _, err := z.step(ctx, "courier"); err != nil {
					_, _ = z.do(workflow.Compensating(ctx, ref), "part1", "45")
					_, _ = z.do(workflow.Compensating(ctx, ref), "part2", "45")
					if continues {
						return "", self.ContinueAsNew(ctx, "2")
					}
					return "", err
				}
				return "", nil
			})
			self = pay
			order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Call(ctx, "pay", pay, v) })
			z.script("courier", "no", "no")
			z.script("part2", "lost")
			z.script("month2", "no", "no")
			_, _ = z.run(order)
			name := "pay#0/charge#0"
			err := z.reset(journal.ResetRequest{From: "pay#0"})
			if err == nil {
				t.Fatal("not refused")
			}
			_, after, _ := strings.Cut(err.Error(), `KeepCompensated("`)
			name, _, _ = strings.Cut(after, `"`)
			if err := z.reset(journal.ResetRequest{From: "pay#0", KeepCompensated: []string{name}}); err != nil {
				t.Fatal(err)
			}
			_, _ = z.run(order)
			if n := z.count("part1 45"); n != 2 {
				t.Errorf("the second refund of part 1 never reached the provider: %d sent\n%s", n, z.dump())
			}
		})
	}
}

// saga2 pays through a child that gives its own charge back when the label
// fails; the payment then gives the child's charge back too, goes on, and is done.
func (z *scripted) saga2(own bool) workflow.Flow[string, string] {
	charge := workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "card", "90"); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := z.step(ctx, "label")
		if err != nil && own {
			_, _ = z.do(workflow.Compensating(ctx, ref), "own", "90")
		}
		return "", err
	})
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		_, err := workflow.Call(ctx, "charge", charge, v)
		ref, _ := workflow.LastCall(ctx)
		if err == nil {
			_, err = z.step(ctx, "stock")
		}
		if err != nil {
			_, _ = z.do(workflow.Compensating(ctx, ref), "back", "90")
			if own {
				return "nothing", nil
			}
			return "", err
		}
		return "paid", nil
	})
	return workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		got, err := workflow.Call(ctx, "pay", pay, v)
		ref, _ := workflow.LastCall(ctx)
		if err == nil {
			_, err = z.step(ctx, "courier")
		}
		if err != nil {
			_, _ = z.do(workflow.Compensating(ctx, ref), "void", v)
			return "", err
		}
		return "shipped, " + got, nil
	})
}

// The operator names the charge the customer paid by phone, and the reset
// takes the name, since the done payment child is kept. The next reset throws it
// away without a word: it charges again.
func TestReviewAcceptedNameThrownAway(t *testing.T) {
	z := newScripted(t)
	order := z.saga2(true)
	z.script("label", "no")
	z.script("courier", "no", "no")
	z.script("void", "no", "no", "no")
	_, _ = z.run(order)
	name := []string{"pay#0/charge#0/card#0"}
	if err := z.reset(journal.ResetRequest{From: "pay#0", KeepDone: true, KeepCompensated: name}); err != nil {
		return // refused aloud
	}
	_, _ = z.run(order) // the kept payment, no courier
	p, _ := z.plan(journal.ResetRequest{From: "pay#0"})
	if err := z.reset(journal.ResetRequest{From: "pay#0"}); err != nil {
		return
	}
	_, _ = z.run(order)
	if n := z.count("card 90"); n > 1 {
		t.Errorf("the charge the customer paid by phone and the operator kept is made again: %d charges; unsafe %v, notes %q\n%s", n, p.Unsafe, p.Notes, z.dump())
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

var firstOffer = regexp.MustCompile(`reset (?:run \S+ )?from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(?:KeepCompensated\(([^)]*)\))?(?: and )?(KeepDoneChildren\(\))?(?: and )?(DropTakenSignals\(\))?`)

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
	return journal.ResetRequest{From: m[1], NextKey: names(m[2]), KeepCompensated: names(m[3]), KeepDone: m[4] != "", DropSignals: m[5] != ""}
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

// The refusal asks about void#0 only. Its answer, KeepCompensated("pay#0"),
// also answers for back#0 in the child, which nobody asked about and which did
// go through: the order ships on a charge that was given back.
func TestReviewOneNameTwoAnswers(t *testing.T) {
	z := newScripted(t)
	order := z.saga2(false)
	z.script("stock", "no")
	z.script("back", "made, lost")
	z.script("void", "lost")
	_, _ = z.run(order)
	err := z.reset(journal.ResetRequest{From: "pay#0"})
	if err == nil || strings.Contains(err.Error(), "back#0") {
		t.Fatalf("%v", err)
	}
	if err := z.reset(journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}}); err != nil {
		if !strings.Contains(err.Error(), "back#0") {
			t.Fatal(err)
		}
		return // asked
	}
	if out, _ := z.run(order); out == "shipped, paid" && z.count("card 90") == 1 && z.count("back 90") == 1 {
		t.Errorf("shipped on a charge that was given back; nobody asked about back#0\n%s", z.dump())
	}
}

// The same bare name with KeepDoneChildren: the plan does not even list
// what else it answers for, and a later reset acts on it.
func TestReviewOneNameSilentAnswer(t *testing.T) {
	z := newScripted(t)
	charge := workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) { return z.do(ctx, "card", v) })
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		_, err := workflow.Call(ctx, "charge", charge, v)
		if err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "stock"); err != nil {
			_, _ = z.do(workflow.Compensating(ctx, ref), "back", v)
			return "nothing", nil
		}
		return "paid", nil
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		got, err := workflow.Call(ctx, "pay", pay, v)
		if err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			_, _ = z.do(workflow.Compensating(ctx, ref), "void", v)
			return "", err
		}
		return "shipped, " + got, nil
	})
	z.script("stock", "no")
	z.script("back", "made, lost")
	z.script("courier", "no", "no")
	_, _ = z.run(order)
	req := journal.ResetRequest{From: "pay#0", KeepDone: true, KeepCompensated: []string{"pay#0"}}
	p, _ := z.plan(req)
	if err := z.reset(req); err != nil {
		return
	}
	z.script("void", "no", "no")
	_, _ = z.run(order)
	if err := z.reset(journal.ResetRequest{From: "pay#0"}); err != nil {
		return
	}
	if out, _ := z.run(order); out == "shipped, paid" && z.count("card 1") == 1 && z.count("back 1") == 1 {
		t.Errorf("shipped on a charge that was given back; nobody asked about back#0, the first plan named only %v\n%s", p.Unsafe, z.dump())
	}
}
