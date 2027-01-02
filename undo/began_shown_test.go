package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// The heat of a house was paid by three neighbours, and the year is undone. The bank gives one
// payment back and its answer is lost. An operator looks at the plan, and asks of each payment:
// does it stand, is it back, or does nobody know? Who sees "stands" for the lost one pays it back
// by hand, and the next Run may pay it a second time.
func TestThePlanTellsAPaymentThatMayBeBackFromOneThatStands(t *testing.T) {
	type shown struct{ undone, began bool }
	back := shown{undone: true}
	for name, c := range map[string]struct {
		answer error // of the bank, to the first undo
		last   shown // the newest payment after it: Run gives that one back first, and stops there
	}{
		"no answer":  {errors.New("no answer"), shown{began: true}},
		"a clear no": {workflow.Permanent(errors.New("no")), shown{}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, answer := context.Background(), newStore(), c.answer
			bank := act{name: "bank", keyed: true, book: &book{}, undoFail: func() error { return answer }}
			year := workflow.Define("year", func(ctx workflow.Ctx, names []string) (int, error) {
				for _, n := range names {
					if _, err := workflow.Do(ctx, "pay", bank, n); err != nil {
						return 0, err
					}
				}
				return len(names), nil
			})
			if _, err := workflow.RunInline(ctx, year, []string{"ann", "ben", "cas"}, workflow.Store(store), workflow.RunIDOf("year-1")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			look := func(when string, want map[string]shown) {
				t.Helper()
				p, err := undo.Plan(ctx, store, "year-1", actions(t, bank))
				if err != nil || len(p.Effects) != 3 {
					t.Fatalf("setting, %s: %+v, %v", when, p, err)
				}
				for _, e := range p.Effects {
					if got := (shown{e.Undone, e.Began}); got != want[e.Key] {
						t.Errorf("%s, %s: %+v, want %+v", when, e.Key, got, want[e.Key])
					}
				}
			}
			look("before any undo", nil)
			if res, err := undo.Run(ctx, store, "year-1", actions(t, bank)); err == nil || len(res.Undone) != 0 {
				t.Fatalf("setting: the first undo ended with %+v, %v", res, err)
			}
			look("after the first undo", map[string]shown{"pay#2": c.last})
			answer = nil
			if _, err := undo.Run(ctx, store, "year-1", actions(t, bank)); err != nil {
				t.Fatalf("setting: the next undo ends it: %v", err)
			}
			look("after the next undo", map[string]shown{"pay#0": back, "pay#1": back, "pay#2": back})
		})
	}
}
