package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// An order charges 10. After a reset it reads its amount again, asks for 20 at the same
// place, and the bank refuses that. The 10 stand, or may, so the flow must not hear that
// nothing was done: it would pay with another card beside them. The plan says of the first
// charge that another amount is taken beside it. A no is a plain one when the first charge
// was refused too, and when a person gave the call a new key.
func TestARefusedChargeOfAnotherAmountIsNoPlainNo(t *testing.T) {
	for name, c := range map[string]struct {
		first error // what the first charge got
		next  bool  // the last reset names the call in NextKey
		plain bool
		says  string // what the flow reads
	}{
		"the first was taken":     {says: "an earlier attempt did it with another input"},
		"the first got no answer": {first: errLost, says: "an earlier attempt sent it with another input and got no answer"},
		"the first was refused":   {first: errNo, plain: true},
		"a person gave a new key": {next: true, plain: true},
	} {
		for where, inChild := range map[string]bool{"a call": false, "a child": true} {
			t.Run(name+", "+where, func(t *testing.T) {
				st, attempt := journal.NewMemoryJournal(), 0
				var heard error
				bank := keyedAct("bank", func(ctx context.Context, amount string) (string, error) {
					_ = callKey(ctx)
					switch {
					case amount == "20":
						return "", errNo
					case c.first != nil:
						return "", c.first
					}
					return "charged", nil
				})
				charge := func(ctx workflow.Ctx, amount string) (string, error) {
					return workflow.Do(ctx, "bank", bank, amount, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
				}
				child := workflow.Define("pay", charge)
				fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
					amount := "10"
					if attempt > 1 {
						amount = "20"
					}
					var err error
					if inChild {
						_, err = workflow.Call(ctx, "charge", child, amount)
					} else {
						_, err = workflow.Do(ctx, "charge", bank, amount, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
					}
					if heard = err; err != nil {
						return "", err
					}
					return "", errors.New("the parcel is lost")
				})
				run := func(more ...workflow.InlineOption) {
					attempt++
					if _, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...); err == nil {
						t.Fatalf("setting: attempt %d fails", attempt)
					}
				}
				run()
				again := []workflow.InlineOption{workflow.ResetFrom("charge#0")}
				if c.next {
					again = append(again, workflow.NextKey("charge#0"))
				}
				run(again...)
				if heard == nil || !errors.Is(heard, errNo) && !strings.Contains(heard.Error(), errNo.Error()) {
					t.Fatalf("setting: the 20 are refused: %v", heard)
				}
				if got := workflow.IsPermanent(heard); got != c.plain {
					t.Errorf("the flow hears a plain no: %v, want %v: %v", got, c.plain, heard)
				}
				says := c.says
				if inChild {
					says = strings.Replace(says, "sent it with another input and got no answer", "started it with another input, and work of that run stands or may", 1)
				}
				if !strings.Contains(heard.Error(), says) {
					t.Errorf("the flow reads %q, want it to say %q", heard, says)
				}

				v, err := st.View(bg, "r")
				if err != nil {
					t.Fatal(err)
				}
				read := func(id journal.RunID) (journal.View, error) { return st.View(bg, id) }
				plan, err := journal.PlanReset(v, journal.ResetRequest{From: "charge#0"}, read)
				if err != nil {
					t.Fatal(err)
				}
				told := strings.Join(append(plan.Notes, plan.Unknown...), "\n")
				if !c.plain && !strings.Contains(told, "attempt 1") {
					t.Errorf("the plan does not name the charge of attempt 1:\n%s", told)
				}
				if c.first == nil && !c.next && !strings.Contains(told, "with another") {
					t.Errorf("the plan does not say that another amount is taken beside the first:\n%s", told)
				}
			})
		}
	}
}

// An order charged 10 and then 20. After a reset it asks for the 20 first, where the 10 were,
// and the bank has forgotten the key and refuses. Both stand, so the flow hears of both: it
// heard of the 10 alone.
func TestAnErrorNamesTheSameRequestAndTheOneAtItsPlace(t *testing.T) {
	st, amounts, isForgotten := journal.NewMemoryJournal(), []string{"10", "20"}, false
	var heard error
	bank := keyedAct("bank", func(ctx context.Context, _ string) (string, error) {
		_ = callKey(ctx)
		if isForgotten {
			return "", errNo
		}
		return "charged", nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		for _, amount := range amounts {
			if _, err := workflow.Do(ctx, "charge", bank, amount); err != nil {
				heard = err
				return "", err
			}
		}
		return "", errors.New("the parcel is lost")
	})
	if _, err := workflow.RunInline(bg, fl, "o", workflow.Store(st), workflow.RunIDOf("r")); err == nil {
		t.Fatal("setting: attempt 1 fails")
	}
	amounts, isForgotten = []string{"20"}, true
	_, _ = workflow.RunInline(bg, fl, "o", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("charge#0"))
	const both = "an earlier attempt did it under the same key, and one did it with another input"
	if heard == nil || workflow.IsPermanent(heard) || !strings.Contains(heard.Error(), both) {
		t.Errorf("the flow hears %v, want %q", heard, both)
	}
}

// The first child took 10. After a reset the child of the 20 charges a fee, and is refused
// after that: the error names the fee and the 10, each once, however often it is reset.
func TestAChildThatLeftSomethingDoesNotHideTheOneBeforeIt(t *testing.T) {
	const did = "an earlier attempt did it with another input"
	const may = "an earlier attempt started it with another input, and work of that run stands or may"
	for name, c := range map[string]struct {
		first error // what the 10 got
		next  bool  // the reset names the call in NextKey
		says  string
	}{
		"the first was taken":     {says: did},
		"the first got no answer": {first: errLost, says: may},
		"the first was refused":   {first: errNo},
		"a person gave a new key": {next: true},
	} {
		t.Run(name, func(t *testing.T) {
			st, amount := journal.NewMemoryJournal(), "10"
			var heard error
			bank := keyedAct("bank", func(ctx context.Context, amount string) (string, error) {
				_ = callKey(ctx)
				switch amount {
				case "20":
					return "", errNo
				case "10":
					return "charged", c.first
				}
				return "charged", nil
			})
			once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
			child := workflow.Define("pay", func(ctx workflow.Ctx, amount string) (string, error) {
				if amount == "20" {
					if _, err := workflow.Do(ctx, "fee", bank, "1", once); err != nil {
						return "", err
					}
				}
				return workflow.Do(ctx, "bank", bank, amount, once)
			})
			fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, heard = workflow.Call(ctx, "charge", child, amount); heard != nil {
					return "", heard
				}
				return "", errors.New("the parcel is lost")
			})
			run := func(more ...workflow.InlineOption) {
				if _, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...); err == nil {
					t.Fatal("setting: each attempt fails")
				}
			}
			run()
			amount = "20"
			again := []workflow.InlineOption{workflow.ResetFrom("charge#0")}
			if c.next {
				again = append(again, workflow.NextKey("charge#0"))
			}
			for range 3 {
				run(again...)
				again = again[:1]
				if heard == nil || workflow.IsPermanent(heard) || strings.Count(heard.Error(), "may still stand: fee#0") != 1 {
					t.Fatalf("the fee stands, and the flow hears: %v", heard)
				}
				told := strings.Count(heard.Error(), "an earlier attempt")
				if c.says == "" && told != 0 || c.says != "" && (told != 1 || !strings.Contains(heard.Error(), c.says)) {
					t.Errorf("the flow hears %q, want %q in it once", heard, c.says)
				}
			}
		})
	}
}

// Attempt 1 charges 5 and then 10. In attempt 2 the first call asks for 10, and the second,
// at the place of the 10, asks for 20 and is refused. When the first call sent the key of
// the 10 it speaks for them, and the no is a plain one. When it only looked, it says
// nothing of them.
func TestACallThatOnlyLooksDoesNotSpeakForTheChargeOfAnotherPlace(t *testing.T) {
	for name, looks := range map[string]bool{"it charges": false, "it only looks": true} {
		t.Run(name, func(t *testing.T) {
			st, amounts := journal.NewMemoryJournal(), []string{"5", "10"}
			var heard error
			bank := keyedAct("bank", func(ctx context.Context, amount string) (string, error) {
				_ = callKey(ctx)
				if amount == "20" {
					return "", errNo
				}
				return "charged", nil
			})
			fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				for i, a := range amounts {
					var opts []workflow.CallOption
					if looks && i == 0 && a == "10" {
						opts = append(opts, workflow.ReadOnly())
					}
					if _, heard = workflow.Do(ctx, "charge", bank, a, opts...); heard != nil {
						return "", heard
					}
				}
				return "", errLost
			})
			run := func(more ...workflow.InlineOption) {
				if _, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...); err == nil {
					t.Fatal("setting: each attempt fails")
				}
			}
			run()
			amounts = []string{"10", "20"}
			run(workflow.ResetFrom("charge#0"))
			if heard == nil || !strings.HasPrefix(heard.Error(), "charge#1") {
				t.Fatalf("setting: the 20 are refused at the place of the 10: %v", heard)
			}
			if got := workflow.IsPermanent(heard); got == looks {
				t.Errorf("the flow hears a plain no: %v: %v", got, heard)
			}
		})
	}
}
