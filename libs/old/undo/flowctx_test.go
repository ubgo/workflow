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

// refusingCodec writes JSON under a name that no store keeps.
type refusingCodec struct{ journal.Codec }

func (refusingCodec) Name() string { return "" }

// TestARefusedRunLeavesNoMark: a Run that could never begin says so before it marks the
// target as undone. With the mark and nothing given back, the run could not go on any more.
func TestARefusedRunLeavesNoMark(t *testing.T) {
	charge := act{name: "charge", keyed: true, book: &book{}}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	inFlow := func(body func(ctx workflow.Ctx, undoes func(context.Context) error) error) func(journal.InlineStore) error {
		return func(s journal.InlineStore) error {
			job := workflow.Define("gives-back", func(ctx workflow.Ctx, _ string) (string, error) {
				return "", body(ctx, func(ctx context.Context) error {
					_, err := undo.Run(ctx, s, "target", actions(t, charge))
					return err
				})
			})
			_, err := workflow.RunInline(context.Background(), job, "")
			return err
		}
	}
	for name, c := range map[string]struct {
		run  func(journal.InlineStore) error
		says string // "": it gives the charge back
	}{
		"in the body of a plain job": {inFlow(func(ctx workflow.Ctx, undoes func(context.Context) error) error { return undoes(ctx) }), "undo.Run"},
		"with a codec that has no name": {func(s journal.InlineStore) error {
			_, err := undo.Run(context.Background(), journal.WithCodec(s, refusingCodec{}), "target", actions(t, charge))
			return err
		}, "codec"},
		"in a call": {inFlow(func(ctx workflow.Ctx, undoes func(context.Context) error) error {
			_, err := workflow.Run(ctx, "undo", func(ctx context.Context) (int, error) { return 0, undoes(ctx) })
			return err
		}), ""},
	} {
		t.Run(name, func(t *testing.T) {
			store := newStore()
			charge.book = &book{}
			if _, err := workflow.RunInline(t.Context(), pay, "o", workflow.Store(store), workflow.RunIDOf("target")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			err := c.run(store)
			v, verr := store.View(t.Context(), "target")
			if verr != nil {
				t.Fatal(verr)
			}
			back := len(charge.book.list())
			if c.says == "" {
				if err != nil || back != 1 || v.Undone == nil {
					t.Errorf("%v, gave back %d, marked %v; want one and the mark", err, back, v.Undone != nil)
				}
				return
			}
			if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), c.says) || back != 0 || v.Undone != nil {
				t.Errorf("%v, gave back %d, marked %v; want ErrMisuse that names %q, and no mark", err, back, v.Undone != nil, c.says)
			}
		})
	}
}
