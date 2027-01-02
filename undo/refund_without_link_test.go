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
		asks   string
		linked string // the try with the link, "" for none
	}{
		"the link came with a refusal":        {[]try{{false, true}, {true, false}}, "a1/back#0", "back#0"},
		"the link went, and then it was paid": {[]try{{true, false}, {false, true}}, "back#0", "a1/back#0"},
		"no try has a link":                   {[]try{{false, false}, {false, true}}, "back#0", ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, now, paidBack := context.Background(), newStore(), try{}, 0
			charge := act{name: "charge", keyed: true, book: &book{}}
			bank := act{name: "bank", keyed: true, fail: func(string) error {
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
			if got := asksAbout(t, err); !slices.Equal(got, []string{c.asks}) {
				t.Fatalf("setting: asks about %v, want %s", got, c.asks)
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
			if p, err := undo.Plan(ctx, store, "o", actions(t, charge), undo.Skip(c.asks, "charge#0")); err != nil || len(p.Effects) > 0 {
				t.Errorf("with both names in Skip it would give back %v (%v), want nothing", keysOf(p), err)
			}
		})
	}
}
