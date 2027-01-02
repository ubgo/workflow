package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A payer charged in generation 1, went on as generation 2, and generation 1 was pruned. A
// reset of the order then started it again, so it asked for the charge once more under the same
// key: there is one payment. Undo refuses over what was pruned. A person who does what the
// refusal says, and undo after that, give the payment back once.
func TestAPrunedAttemptAndALaterOneThatAskedForTheSame(t *testing.T) {
	const again = "pay#0/g1/charge#0"
	for name, c := range map[string]struct {
		instance string // that the line has
		calls    bool   // the payer calls a child that charges
		unkeyed  bool
		refunded bool   // the flow gave the later charge back
		names    string // what the refusal says that the payment may be
	}{
		"the same key":                     {instance: "pay", names: again},
		"a line that older code wrote":     {names: again},
		"the charge of a child":            {instance: "pay", calls: true, names: "pay#0/g1/card#0"},
		"the flow gave it back":            {instance: "pay", refunded: true, names: again},
		"without a key it is another one":  {instance: "pay", unkeyed: true},
		"another generation of the number": {instance: "other"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			order, pay, card := ended("order"), ended("pay"), ended("card")
			charge := did("pay", "charge", "done", 5)
			charge.Attempt, charge.Keyed = 2, !c.unkeyed
			pay.Attempt, pay.Records = 2, []journal.Record{charge}
			if c.refunded {
				back := giveBack("pay", "charge", "done", 6)
				back.Attempt = 2
				pay.Records = append(pay.Records, back)
			}
			if c.calls {
				card.Records, pay.Records = []journal.Record{did("card", "charge", "done", 1)}, nil
				calls(&pay, "card", &card, 5)
				pay.Records[0].Attempt = 2
			}
			pay.Past = []journal.Stretch{
				{Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true, Instance: c.instance}},
				{Instance: "pay-g2", Generation: 2, Attempt: 1},
			}
			calls(&order, "pay", &pay, 1)
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay, "card": card}}
			does := actions(t, act{name: "charge", keyed: true, book: b})

			_, err := undo.Plan(ctx, store, "order", does)
			var left *undo.NotCoveredError
			if !errors.As(err, &left) || !slices.Equal(left.Keys, []string{"pay#0/g1/a1"}) {
				t.Fatalf("want a refusal over the pruned attempt alone: %v", err)
			}
			if c.names == "" {
				if strings.Contains(err.Error(), "asked again") {
					t.Errorf("nothing else can be that payment, and the refusal says %v", err)
				}
				return
			}
			if !strings.Contains(err.Error(), "may be "+c.names+", or") || !strings.Contains(err.Error(), "only what is none of that") || strings.Contains(err.Error(), "refund") {
				t.Errorf("the refusal does not say that the payment may be %s: %v", c.names, err)
			}
			plan, err := undo.Plan(ctx, store, "order", does, undo.Skip(left.Keys...))
			if err != nil || len(plan.Effects)+len(plan.GivenBack) != 1 {
				t.Fatalf("undo does not know the payment by another name: %+v, %v", plan, err)
			}
			known := append([]string(nil), left.Keys...)
			for _, e := range plan.Effects {
				known = append(known, e.Key)
			}
			if plan, err = undo.Plan(ctx, store, "order", does, undo.Skip(known...)); err != nil || len(plan.Effects) > 0 {
				t.Errorf("who gave the payment back by hand and named both: %+v, %v", plan, err)
			}
		})
	}
}
