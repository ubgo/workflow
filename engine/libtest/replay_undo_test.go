package libtest_test

import (
	"context"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/undo"
	"github.com/ubgo/workflow/workflowtest"
)

// A replay of all that a store has meets the runs of package undo, for which the app has no
// definition. Each of them is returned, and nothing else is: without them the store is fine.
func TestReplayOfAStoreWithUndos(t *testing.T) {
	var l ledger
	card := service{"card", &l}
	sell := workflow.Define("replay-sell", func(ctx workflow.Ctx, order string) (string, error) {
		return workflow.Do(ctx, "charge", card, order)
	})
	be, actions := undoBackend(t, card)
	ctx, eng := undoEngine(t, be, sell)
	run, err := sell.Start(ctx, eng, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(context.WithoutCancel(ctx), be.Inline(), run.Ref().ID, actions); err != nil {
		t.Fatal(err)
	}

	page, err := eng.Query(ctx, backend.RunQuery{})
	if err != nil {
		t.Fatal(err)
	}
	var all, own []workflowtest.History
	for _, r := range page.Runs {
		v, err := history.Read(ctx, be, workflow.RunRef{ID: r.ID})
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, v)
		if r.Flow != undo.FlowName {
			own = append(own, v)
		}
	}
	if len(all) != 2 || len(own) != 1 {
		t.Fatalf("%d runs, %d of them the app's; want 2 and 1", len(all), len(own))
	}
	defs := []workflow.Definition{sell}
	if got := workflowtest.Replay(ctx, defs, own); len(got) != 0 {
		t.Errorf("the app's own runs: %v, want nothing", got)
	}
	got := workflowtest.Replay(ctx, defs, all)
	if len(got) != 1 || got[0].Flow != undo.FlowName || !strings.Contains(got[0].Reason, "no body serves") {
		t.Errorf("all runs: %v, want the run of package undo alone, which no body serves", got)
	}
}
