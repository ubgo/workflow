package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// TestRunRefusesAFlowsCtx: undo.Run is not a saved call, so with a flow's own Ctx every
// pass would make it again. It is refused also where there is nothing to undo.
func TestRunRefusesAFlowsCtx(t *testing.T) {
	store := newStore()
	one := func(context.Context) (int, error) { return 1, nil }
	idle := workflow.Define("did-nothing", func(ctx workflow.Ctx, _ string) (int, error) {
		return workflow.Run(ctx, "look", one, workflow.ReadOnly())
	})
	if _, err := workflow.RunInline(t.Context(), idle, "", workflow.Store(store), workflow.RunIDOf("target")); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(t.Context(), store, "target", nil); err != nil {
		t.Fatalf("setting: with a plain ctx: %v", err)
	}
	undoes := workflow.Define("undoes-in-its-body", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Run(ctx, "one", one); err != nil {
			return "", err
		}
		_, err := undo.Run(ctx, store, "target", nil)
		return "", err
	})
	if _, err := workflow.RunInline(t.Context(), undoes, ""); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("undo.Run with a flow's Ctx: %v, want ErrMisuse", err)
	}
}
