package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A refund worked in one attempt, sent by code that had forgotten the link to its charge. In
// another attempt the same refund has the link, and the bank says no. undo asks about the one
// that worked. Its words name the charge too and say that both names belong in Skip: who passes
// over the refund alone has the charge given back a second time. Of a refund that never had a
// link nobody knows more than that it worked, and nothing is added.
func TestTheRefusalOfARefundWithoutItsLinkNamesTheCharge(t *testing.T) {
	type try struct{ linked, pays bool }
	for name, c := range map[string]struct {
		tries  []try
		asks   []string
		linked string // the try with the link, "" for none
	}{
		"the link came with a refusal":        {[]try{{false, true}, {true, false}}, []string{"a1/back#0", "charge#0"}, "back#0"},
		"the link went, and then it was paid": {[]try{{true, false}, {false, true}}, []string{"back#0"}, "a1/back#0"},
		"no try has a link":                   {[]try{{false, false}, {false, true}}, []string{"back#0"}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, now, paidBack := context.Background(), newStore(), try{}, 0
			charge := act{name: "charge", keyed: true, book: &book{}}
			bank := act{name: "bank", keyed: true, book: &book{}, fail: func(string) error {
				if !now.pays {
					return workflow.Permanent(errors.New("nothing to give back"))
				}
				paidBack++
				return nil
			}}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				if now.linked {
					paid, _ := workflow.LastCall(ctx)
					ctx = workflow.Compensating(ctx, paid)
				}
				if _, err := workflow.Do(ctx, "back", bank, in); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			for i, x := range c.tries {
				if i > 0 {
					operatorReset(t, store, "o", journal.ResetRequest{From: "back#0"})
				}
				now = x
				if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
					t.Fatalf("setting: attempt %d did not fail", i+1)
				}
			}
			if paidBack != 1 {
				t.Fatalf("setting: paid back %d times", paidBack)
			}

			_, err := undo.Plan(ctx, store, "o", actions(t, charge))
			if got := asksAbout(t, err); !slices.Equal(got, c.asks) {
				t.Fatalf("setting: asks about %v, want %v", got, c.asks)
			}
			const words = " asked for the same to give back charge#0, and gave nothing back: if this one did, pass its name and charge#0 to undo.Skip"
			if c.linked == "" {
				if strings.Contains(err.Error(), "charge#0") {
					t.Errorf("no try says that it gives the charge back, and the refusal does: %v", err)
				}
				return
			}
			if !strings.Contains(err.Error(), c.linked+words) {
				t.Errorf("the refusal does not say that the charge may be back: %v", err)
			}
			// An undo of the refund takes the money again, so it is never made while nobody knows
			// whether the charge is back.
			both := actions(t, charge, bank)
			if _, err := undo.Plan(ctx, store, "o", both); len(c.asks) > 1 && !slices.Equal(asksAbout(t, err), c.asks) {
				t.Errorf("with an undo of the refund it asks about %v, want %v", asksAbout(t, err), c.asks)
			}
			if p, err := undo.Plan(ctx, store, "o", both, undo.Skip("charge#0")); len(c.asks) > 1 && (err == nil || len(p.Effects) > 0) {
				t.Errorf("with the charge alone in Skip it would undo %v (%v), want a question about the refund", keysOf(p), err)
			}
			if p, err := undo.Plan(ctx, store, "o", actions(t, charge), undo.Skip(append(c.asks, "charge#0")...)); err != nil || len(p.Effects) > 0 {
				t.Errorf("with both names in Skip it would give back %v (%v), want nothing", keysOf(p), err)
			}
		})
	}
}

// One refund was sent three times under one key: without a link it worked, then it was linked to
// the one charge and refused, and then to the other one and refused. Each charge may be back, so
// undo asks about both, and it never undoes the refund by itself, whichever charge somebody
// settled by hand.
func TestARefundThatTwoChargesMayHaveHadIsNotUndone(t *testing.T) {
	ctx, store, tries := context.Background(), newStore(), 0
	charge := act{name: "charge", keyed: true, book: &book{}}
	bank := act{name: "bank", keyed: true, book: &book{}, fail: func(string) error {
		if tries > 1 {
			return workflow.Permanent(errors.New("nothing to give back"))
		}
		return nil
	}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		var paid [2]workflow.CallRef
		for i, name := range []string{"first", "second"} {
			if _, err := workflow.Do(ctx, name, charge, in); err != nil {
				return "", err
			}
			paid[i], _ = workflow.LastCall(ctx)
		}
		if tries > 1 {
			ctx = workflow.Compensating(ctx, paid[tries-2])
		}
		if _, err := workflow.Do(ctx, "back", bank, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	for tries = 1; tries <= 3; tries++ {
		if tries > 1 {
			operatorReset(t, store, "o", journal.ResetRequest{From: "back#0"})
		}
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
			t.Fatalf("setting: attempt %d did not fail", tries)
		}
	}
	does := actions(t, charge, bank)
	for _, skip := range [][]string{nil, {"first#0"}, {"second#0"}, {"first#0", "second#0"}} {
		p, err := undo.Plan(ctx, store, "o", does, undo.Skip(skip...))
		if got := asksAbout(t, err); !slices.Contains(got, "a1/back#0") || slices.Contains(keysOf(p), "a1/back#0") {
			t.Errorf("with %v in Skip it asks about %v and would undo %v, want a question about the refund", skip, got, keysOf(p))
		}
	}
}

// keyedBank notes the key of each refund it is asked for, and refuses what it is told to.
type keyedBank struct {
	act
	keys *[]string
}

func (b keyedBank) Run(ctx context.Context, in string) (string, error) {
	k, _ := workflow.CallKey(ctx)
	*b.keys = append(*b.keys, k)
	return b.act.Run(ctx, in)
}

// A refund that worked without its link and was refused with it is in doubt, so a reset from the
// charge is refused and names the refund as the place to start from. That way sends the refund
// under the key that it had: with a new one the bank would pay it a second time.
func TestARefundInDoubtIsSentAgainUnderItsOwnKey(t *testing.T) {
	ctx, store, tries, keys := context.Background(), newStore(), 0, []string{}
	charge := act{name: "charge", keyed: true, book: &book{}}
	bank := keyedBank{act{name: "bank", keyed: true, fail: func(string) error {
		if tries > 1 {
			return workflow.Permanent(errors.New("nothing to give back"))
		}
		return nil
	}}, &keys}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if tries > 1 {
			paid, _ := workflow.LastCall(ctx)
			ctx = workflow.Compensating(ctx, paid)
		}
		if _, err := workflow.Do(ctx, "back", bank, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	for tries = 1; tries <= 3; tries++ {
		if tries > 1 {
			operatorReset(t, store, "o", journal.ResetRequest{From: "back#0"})
		}
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
			t.Fatalf("setting: attempt %d did not fail", tries)
		}
	}
	if len(keys) != 3 || keys[1] != keys[0] || keys[2] != keys[0] {
		t.Errorf("the refund went out under %q, want one key three times", keys)
	}
	v, err := store.View(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	_, err = journal.PlanReset(v, journal.ResetRequest{From: "charge#0"}, func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) })
	if !errors.As(err, new(*journal.ForwardError)) || !strings.Contains(err.Error(), "back#0") {
		t.Errorf("a reset from the charge: %v, want a refusal that names back#0, since the charge may be back", err)
	}
}
