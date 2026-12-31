package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// Every effect a refusal names is in its Keys, and Skip takes them as they
// are; each effect undone has its undo run beside it, as Plan said.
func TestNotCoveredKeys(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "r", nil)
	var nc *undo.NotCoveredError
	if !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"charge#0", "mail#0"}) {
		t.Fatalf("refusal %v", err)
	}
	if res, err := undo.Run(ctx, store, "r", nil, undo.Skip(nc.Keys...)); err != nil || len(res.Undone) != 0 {
		t.Fatalf("with every key skipped: %+v %v", res, err)
	}
	plan, err := undo.Plan(ctx, store, "r", actions(t, charge, mail))
	if err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "r", actions(t, charge, mail))
	if err != nil || len(plan.Effects) != 2 || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("planned %+v, did %+v (%v)", plan, res, err)
	}
	for i, e := range plan.Effects {
		if e.Key != res.Undone[i] || e.Undo != res.Runs[i] || e.Action+"#0" != e.Key {
			t.Fatalf("effect %d: planned %+v, did %s by %v", i, e, res.Undone[i], res.Runs[i])
		}
	}
}
