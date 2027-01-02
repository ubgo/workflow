package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// An order pays and the courier has no driver. Bob reads what undo would give back.
// Meanwhile a colleague resets the order from the courier, who comes this time. With the
// mark of Bob's plan Run gives nothing back; his next plan has the mark that it takes. The
// same mark goes on after an undo that was cut off, since what is undone is no change.
func TestUndoGivesBackOnlyWhatWasSeen(t *testing.T) {
	ctx, store, b, down := context.Background(), newStore(), &book{}, true
	charge := act{name: "charge", keyed: true, book: b}
	courier := act{name: "courier", keyed: true, book: b, fail: func(string) error {
		if down {
			return workflow.Permanent(errors.New("no driver"))
		}
		return nil
	}}
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "card", sendsKey{charge}, "10"); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "van", sendsKey{courier}, "10")
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	if _, err := workflow.RunInline(ctx, order, "o1", opts...); err == nil {
		t.Fatal("setting: the courier has no driver")
	}
	look := func() undo.Option {
		p, err := undo.Plan(ctx, store, "o", actions(t, charge, courier))
		if err != nil || p.Mark == "" {
			t.Fatalf("the plan %+v: %v", p, err)
		}
		if again, err := undo.Plan(ctx, store, "o", actions(t, charge, courier)); err != nil || again.Mark != p.Mark {
			t.Fatalf("a second plan of the same run has the mark %q, the first %q (%v)", again.Mark, p.Mark, err)
		}
		return undo.Seen(p.Mark)
	}
	old := look()
	down = false
	if _, err := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("van#0"))...); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(ctx, store, "o", actions(t, charge, courier), old); !errors.Is(err, journal.ErrPlanChanged) || len(b.list()) != 0 {
		t.Fatalf("the order went out after the plan, and undo gave back %v: %v", b.list(), err)
	}
	now := look()
	for range 2 {
		if _, err := undo.Run(ctx, store, "o", actions(t, charge, courier), now); err != nil || len(b.list()) != 2 {
			t.Fatalf("undo gave back %v: %v", b.list(), err)
		}
	}
}
