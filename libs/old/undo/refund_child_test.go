package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A Call says of its child that nothing it did stands. That is what became of the child,
// and not what the call was made for: here every refund is made by a child, and one that
// changed nothing was no look.

// TestARefundThatAChildWasRefused: a payer charges, and the child that is to give the money
// back is refused by the bank. The payer ends done, and the order gives back its Call. The
// order was not told that the payer had tried, so nobody knows whether it gave back the
// charge: undo asks, and the error of the order does not say that nothing is left.
func TestARefundThatAChildWasRefused(t *testing.T) {
	ctx, store := context.Background(), newStore()
	charge := act{name: "charge", keyed: true, book: &book{}}
	no := sendsKey{act{name: "bank", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("too late")) }}}
	back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "bank", no, in) })
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Call(workflow.Compensating(ctx, paid), "back", back, out); err == nil {
			t.Error("setting: the child was not refused")
		}
		return out, nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Call(ctx, "pay", pay, in)
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, out); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier"))
	})
	_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
	if err == nil {
		t.Fatal("setting: the order did not fail")
	}
	if workflow.IsPermanent(err) {
		t.Errorf("the order says for sure that nothing is left: %v", err)
	}
	var nc *undo.NotCoveredError
	if p, err := undo.Plan(ctx, store, "o", actions(t, charge)); !errors.As(err, &nc) {
		t.Errorf("undo asks nobody: %+v, %v", p, err)
	}
}

// TestARefundAskedAgainOfAChild: the child that gives the money back got no answer. After a
// reset it asks again under the same key, and the bank says no. The refund was made again
// as it was, so the order goes on as its code says, and undo gives the charge back.
func TestARefundAskedAgainOfAChild(t *testing.T) {
	ctx, store, asked := context.Background(), newStore(), 0
	charge := act{name: "charge", keyed: true, book: &book{}}
	bank := sendsKey{act{name: "bank", keyed: true, runs: &asked, fail: func(string) error {
		if asked == 1 {
			return errors.New("no answer")
		}
		return workflow.Permanent(errors.New("too late"))
	}}}
	back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "bank", bank, in) })
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Call(workflow.Compensating(ctx, paid), "back", back, out); err != nil && !workflow.IsPermanent(err) {
			return "", err
		}
		return "the shop looks into it", nil
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...)
		return err
	}
	if err := run(); err == nil || asked != 1 {
		t.Fatalf("setting: %v after the bank was asked %d times", err, asked)
	}
	if err := run(workflow.ResetFrom("back#0")); err != nil || asked != 2 {
		t.Errorf("the bank was asked %d times, and the order ended with %v; want 2 and no error", asked, err)
	}
	if p, err := undo.Plan(ctx, store, "o", actions(t, charge)); err != nil || len(p.Effects) != 1 {
		t.Errorf("the charge stands, and undo says %+v, %v", p, err)
	}
}

// TestTheOldWordOfAChildThatRanAgain: a payer got no answer to its charge and told so when
// it ended. After a reset it asked again under the same key, and was paid. The order gives
// that back. The new word of the payer speaks for all that it ever did: the error of the
// order says that nothing is left, as undo does.
func TestTheOldWordOfAChildThatRanAgain(t *testing.T) {
	ctx, store, attempt := context.Background(), newStore(), 1
	paying := act{name: "charge", keyed: true, book: &book{}, fail: func(string) error {
		if attempt == 1 {
			return errors.New("no answer")
		}
		return nil
	}}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		_, _ = workflow.Do(ctx, "charge", sendsKey{paying}, in)
		return in, nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Call(ctx, "pay", pay, in)
		if err != nil {
			return "", err
		}
		if attempt == 1 {
			return "", errors.New("the shop is down")
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, out); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier"))
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...)
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: the first attempt did not fail")
	}
	attempt = 2
	err := run(workflow.ResetFrom("pay#0"))
	if err == nil {
		t.Fatal("setting: the second attempt did not fail")
	}
	if !workflow.IsPermanent(err) {
		t.Errorf("all was given back, and the error of the order is %q, not permanent", err)
	}
	if p, err := undo.Plan(ctx, store, "o", actions(t, paying)); err != nil || len(p.Effects) != 0 || len(p.GivenBack) == 0 {
		t.Errorf("all was given back, and undo says %+v, %v", p, err)
	}
}

// TestSkipTakesTheNameOfARefundByAChild: the child that is to give the money back looks and
// finds that it is back already. It ends done, so the plan names its Call as the one that
// gave the charge back, and Skip takes that name.
func TestSkipTakesTheNameOfARefundByAChild(t *testing.T) {
	ctx, store := context.Background(), newStore()
	charge := act{name: "charge", keyed: true, book: &book{}}
	back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "look", looking{act{name: "look"}}, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		return workflow.Call(workflow.Compensating(ctx, paid), "back", back, out)
	})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatal(err)
	}
	p, err := undo.Plan(ctx, store, "o", actions(t, charge))
	if err != nil || len(p.GivenBack) != 1 || p.GivenBack[0].By != "back#0" {
		t.Fatalf("the plan says %+v, %v; want the charge given back by back#0", p, err)
	}
	if _, err := undo.Plan(ctx, store, "o", actions(t, charge), undo.Skip("back#0")); err != nil {
		t.Errorf("Skip takes no back#0: %v", err)
	}
}

// The child that gives a charge back takes its refund back when a later step fails. When it
// ends failed, and tells that nothing of its work is left, the charge stands for sure, and undo
// gives it back and asks nobody. When it ends done, the order was told that the charge is back.
func TestARefundThatItsChildTookBack(t *testing.T) {
	for name, c := range map[string]struct {
		done bool
		back []string // what undo.Run gives back
	}{
		"the child failed":     {back: []string{"card#0"}},
		"the child ended done": {done: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			charge := act{name: "charge", keyed: true, book: &book{}}
			giver := workflow.Define("giver", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "refund", sendsKey{act{name: "refund", keyed: true}}, in); err != nil {
					return "", err
				}
				given, _ := workflow.LastCall(ctx)
				if _, err := workflow.Do(workflow.Compensating(ctx, given), "again", sendsKey{act{name: "again", keyed: true}}, in); err != nil {
					return "", err
				}
				if c.done {
					return in, nil
				}
				return "", errors.New("the books are closed")
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "card", sendsKey{charge}, in); err != nil {
					return "", err
				}
				paid, _ := workflow.LastCall(ctx)
				_, _ = workflow.Call(workflow.Compensating(ctx, paid), "giver", giver, in)
				return "", errors.New("no courier")
			})
			if _, err := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
				t.Fatal("setting: the order did not fail")
			}
			v, err := store.View(ctx, "o")
			i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == "giver#0" })
			if err != nil || i < 0 || !v.Records[i].NothingLeft {
				t.Fatalf("setting: the child told that nothing is left: %+v, %v", v.Records, err)
			}
			res, err := undo.Run(ctx, store, "o", actions(t, charge))
			if err != nil || !slices.Equal(res.Undone, c.back) {
				t.Errorf("undo gave back %v, %v; want %v", res.Undone, err, c.back)
			}
		})
	}
}
