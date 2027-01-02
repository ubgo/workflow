package libtest_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// outage is a service whose Undo gets no answer while down is set.
type outage struct {
	service
	down *bool
}

func (o outage) Undo(ctx context.Context, in, made string) error {
	if *o.down {
		return errors.New("the bank does not answer")
	}
	return o.service.Undo(ctx, in, made)
}

// An order of two days ago is undone. The seat goes back, and the bank is down. Runs that ended
// more than a day ago are pruned then. The order stays, so the next day's undo gives the money
// back, and a day after that one the order and its undos go.
func TestAPruneLeavesAnOldRunWhoseUndoHasJustFailed(t *testing.T) {
	ctx, down := t.Context(), true
	var l ledger
	card, seat := outage{service{"card", &l}, &down}, service{"seat", &l}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, id string) (string, error) { return workflow.Do(ctx, "charge", card, id) })
	order := workflow.Define("old-order", func(ctx workflow.Ctx, id string) (string, error) { // the charge is a child's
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
	clk := clock.NewFake(time.Now()) // undo.Run stamps the end of its runs by the clock of the process
	be := memory.New(memory.WithClock(clk))
	eng := engine.New(be, engine.Clock(clk))
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(be.Inline()), workflow.RunIDOf("order-1"), workflow.Clock(clk)); err != nil {
		t.Fatal(err)
	}
	giveBack := func() error {
		_, err := undo.Run(ctx, be.Inline(), "order-1", []undo.Action{takeCard, takeSeat})
		return err
	}
	prune := func() (n int) {
		t.Helper()
		for range 4 { // one level of the family each
			took, err := eng.Prune(ctx, clk.Now().Add(-24*time.Hour), 100)
			if err != nil {
				t.Fatal(err)
			}
			n += took
		}
		return n
	}
	clk.Advance(48 * time.Hour)
	if err := giveBack(); err == nil || !slices.Equal(l.list(), []string{"seat for o1"}) {
		t.Fatalf("setting: given back %v, %v; want the seat alone", l.list(), err)
	}
	clk.Advance(time.Hour)
	if n := prune(); n != 0 {
		t.Errorf("the prune took %d runs of an order whose undo has just failed", n)
	}
	clk.Advance(20 * time.Hour)
	down = false
	if err := giveBack(); err != nil || !slices.Equal(l.list(), []string{"seat for o1", "card for o1"}) {
		t.Fatalf("the second undo: given back %v, %v; want the card too", l.list(), err)
	}
	clk.Advance(20 * time.Hour)
	if n := prune(); n != 0 {
		t.Errorf("the prune took %d runs, 20 hours after the last undo", n)
	}
	clk.Advance(5 * time.Hour)
	if n := prune(); n != 4 {
		t.Errorf("a day after the last undo the prune took %d runs, want the order, its child and the two undos", n)
	}
}
