package libtest_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// An order is undone, and a prune takes it while its undos are still there. The app then gives
// the same id to a new order, which charges again. The undos of the old one say nothing of the
// new charges, neither in the plan nor in Run, and no later prune changes that.
func TestANewRunUnderTheIDOfAPrunedOneIsGivenBack(t *testing.T) {
	ctx := t.Context()
	var l ledger
	card, seat := service{"card", &l}, service{"seat", &l}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, id string) (string, error) { return workflow.Do(ctx, "charge", card, id) })
	fl := workflow.Define("order", func(ctx workflow.Ctx, id string) (string, error) { // the charge is a child's
		if _, err := workflow.Call(ctx, "pay", pay, id); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "seat", seat, id)
	})
	takeCard, ok := undo.Undoable(card)
	takeSeat, ok2 := undo.Undoable(seat)
	if !ok || !ok2 {
		t.Fatal("setting: a service has no undo")
	}
	acts := []undo.Action{takeCard, takeSeat}
	clk := clock.NewFake(time.Now())
	be := memory.New(memory.WithClock(clk))
	eng, store := engine.New(be, engine.Clock(clk)), be.Inline()
	order := func() {
		t.Helper()
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"), workflow.Clock(clk)); err != nil {
			t.Fatal(err)
		}
	}
	isThere := func(run workflow.RunID) bool {
		t.Helper()
		_, err := store.View(ctx, run)
		if err != nil && !errors.Is(err, journal.ErrNotFound) {
			t.Fatal(err)
		}
		return err == nil
	}

	order()
	first, err := undo.Run(ctx, store, "order-1", acts)
	if err != nil || len(first.Runs) != 2 {
		t.Fatalf("setting: %+v, %v; want two undos", first, err)
	}
	clk.Advance(48 * time.Hour)
	for n := 0; isThere("order-1"); n++ { // one run at a time, as a prune that reaches its bound
		if took, err := eng.Prune(ctx, clk.Now().Add(-24*time.Hour), 1); err != nil || n > 10 {
			t.Fatalf("setting: the order stays: %d, %v", took, err)
		}
	}
	if !slices.ContainsFunc(first.Runs, func(r workflow.RunRef) bool { return isThere(r.ID) }) {
		t.Fatal("setting: no undo of the pruned order is left")
	}

	order()
	plan, err := undo.Plan(ctx, store, "order-1", acts)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Effects) != 2 || slices.ContainsFunc(plan.Effects, func(e undo.PlannedEffect) bool { return e.Undone }) {
		t.Errorf("the plan says %+v; want two effects that nothing gave back", plan.Effects)
	}
	for range 2 { // the second finds nothing to do
		if _, err := undo.Run(ctx, store, "order-1", acts); err != nil {
			t.Fatal(err)
		}
		if got, want := l.list(), []string{"seat for o1", "card for o1", "seat for o1", "card for o1"}; !slices.Equal(got, want) {
			t.Errorf("given back %v, want %v", got, want)
		}
	}
}
