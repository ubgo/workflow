package undo_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// An order charged a card, gave a deposit back itself, and sent a mail that no action can take
// back. The page of the operator shows all three from one Plan, before the undo and after it,
// though Plan refuses for the mail.
func TestPlanTellsWhatItKnowsBesideItsRefusal(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	charge, deposit := act{name: "charge", keyed: true, book: b}, act{name: "deposit", keyed: true, book: b}
	payout, mail := act{name: "payout", keyed: true}, act{name: "mail", keyed: true}
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "deposit", deposit, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "payout", payout, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "card", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		return "", errors.New("no driver")
	})
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order has no driver")
	}
	acts := actions(t, charge, deposit)
	look := func(isUndone bool) undo.Preview {
		t.Helper()
		p, err := undo.Plan(ctx, store, "o", acts)
		var open *undo.NotCoveredError
		if !errors.As(err, &open) || !reflect.DeepEqual(open.Keys, []string{"mail#0"}) {
			t.Fatalf("the plan is refused with %v, want the mail alone", err)
		}
		if len(p.NotCovered) != 1 || p.NotCovered[0].Key != "mail#0" || p.NotCovered[0].Why == "" {
			t.Errorf("not covered: %+v, want the mail with a reason", p.NotCovered)
		}
		if len(p.Effects) != 1 || p.Effects[0].Key != "card#0" || p.Effects[0].Undone != isUndone {
			t.Errorf("the effects are %+v, want the charge, undone: %v", p.Effects, isUndone)
		}
		if want := []undo.GivenBack{{Key: "deposit#0", Action: "deposit", By: "payout#0"}}; !reflect.DeepEqual(p.GivenBack, want) {
			t.Errorf("given back: %+v, want %+v", p.GivenBack, want)
		}
		return p
	}
	seen := look(false)
	if _, err := undo.Run(ctx, store, "o", acts, undo.Seen(seen.Mark)); !errors.Is(err, undo.ErrNotCovered) || len(b.list()) != 0 {
		t.Fatalf("Run with the mark of a refused plan: %v, given back %v; want the same refusal and nothing", err, b.list())
	}
	if _, err := undo.Run(ctx, store, "o", acts, undo.Seen(seen.Mark), undo.Skip("mail#0")); err != nil || len(b.list()) != 1 {
		t.Fatalf("Run with the mail dealt with: %v, given back %v; want the charge", err, b.list())
	}
	look(true)
}

// An effect whose payload cannot be opened is named as not covered, and not as one that Run
// would undo. Any other refusal comes with an empty plan.
func TestARefusedPlanShowsNothingTwice(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charge := act{name: "charge", keyed: true, book: b}
	bad := did("o", "card", string(journal.StatusDone), 1)
	bad.Action, bad.Input = "charge", []byte("{")
	store := views{runs: map[journal.RunID]journal.View{"o": ended("o", bad)}}
	p, err := undo.Plan(ctx, store, "o", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || len(p.Effects) != 0 || len(p.NotCovered) != 1 {
		t.Errorf("the plan is %+v, %v; want the charge as not covered alone", p, err)
	}
	p, err = undo.Plan(ctx, store, "o", actions(t, charge, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !reflect.DeepEqual(p, undo.Preview{}) {
		t.Errorf("two actions with one name: %+v, %v; want ErrMisuse and no plan", p, err)
	}
	child := ended("kid", did("kid", "card", string(journal.StatusDone), 1))
	child.Parent = &journal.Parent{Run: "gone", Address: "gone@a1/pay#0", Identity: "kid"}
	p, err = undo.Plan(ctx, views{runs: map[journal.RunID]journal.View{"kid": child}}, "kid", actions(t, charge))
	var open *undo.NotCoveredError
	if !errors.As(err, &open) || len(open.Keys) != 0 || !reflect.DeepEqual(p, undo.Preview{}) {
		t.Errorf("a child whose parent is gone: %+v, %v; want a refusal without names and no plan", p, err)
	}
}
