package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// An undo leaves the calls of the run as they are: the run's error goes on to name what it gave
// back, the list of what stands says only that an undo began, and Plan says that it is undone.
func TestOnlyPlanKnowsOfAnUndo(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no stock"))
	})
	store := newStore()
	_, runErr := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("r"))
	if runErr == nil || !strings.Contains(runErr.Error(), "may still stand: charge#0") {
		t.Fatalf("the run ended with %v", runErr)
	}
	if res, err := undo.Run(ctx, store, "r", actions(t, charge)); err != nil || len(res.Undone) != 1 || len(b.list()) != 1 {
		t.Fatalf("the undo: %+v %v, gave back %v", res, err, b.list())
	}

	var standing []journal.Standing
	read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
	err := journal.Standings(read, "r", func(s journal.Standing) error {
		standing = append(standing, s)
		return nil
	})
	if err != nil || len(standing) != 1 || standing[0].Record.Key != "charge#0" || standing[0].Word != "" || standing[0].GivenBack || !standing[0].UndoBegan {
		t.Errorf("what stands: %+v %v", standing, err)
	}
	v, err := store.View(ctx, "r")
	if err != nil || v.Err == nil || !strings.Contains(v.Err.Msg, "may still stand: charge#0") {
		t.Errorf("the run's error: %+v %v", v.Err, err)
	}
	plan, err := undo.Plan(ctx, store, "r", actions(t, charge))
	if err != nil || len(plan.Effects) != 1 || !plan.Effects[0].Undone {
		t.Errorf("the plan: %+v %v", plan, err)
	}
}
