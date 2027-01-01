package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The run above a child may have given back what the child did, in a call that is not in
// its history: then nobody can tell, and the child is not undone alone.
func TestAChildThatNoCallOfItsParentStarted(t *testing.T) {
	for name, c := range map[string]struct {
		linked bool
		past   []journal.Stretch
		says   string // "": the child is undone
	}{
		"a call started it": {linked: true},
		"no call did":       {says: "has no call that started it"},
		"a pruned one may":  {past: []journal.Stretch{{Pruned: &journal.PrunedStretch{Children: 1}}}, says: "had its generation that started it pruned"},
	} {
		t.Run(name, func(t *testing.T) {
			order, pay := ended("order"), ended("pay", did("pay", "charge", "done", 1))
			calls(&order, "pay", &pay, 1)
			if !c.linked {
				order.Records, order.Children = nil, nil
			}
			order.Past = c.past
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}
			p, err := undo.Plan(context.Background(), store, "pay", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			if c.says == "" {
				if err != nil || len(p.Effects) != 1 {
					t.Fatalf("the plan is %+v, %v: want the charge in it", p.Effects, err)
				}
				return
			}
			if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), c.says) {
				t.Errorf("the plan is refused with %v, want ErrNotCovered that says %q", err, c.says)
			}
		})
	}
}
