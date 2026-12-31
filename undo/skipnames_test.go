package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// A person gave the charge back by hand and says so with Skip, under a name that no effect
// of the run has. Run must not give the money back a second time in silence: it says which
// name it does not know.
func TestSkipOfANameTheRunDoesNotHave(t *testing.T) {
	for name, c := range map[string]struct {
		child bool
		skip  string // what the person says
		right string // what the charge is called
	}{
		"a misspelt name":           {false, "chrage#0", "charge#0"},
		"the id without its number": {false, "charge", "charge#0"},
		"the child's own name":      {true, "charge#0", "pay#0/charge#0"},
		"the call of the child":     {true, "pay#0", "pay#0/charge#0"}, // it names nothing that was done
	} {
		t.Run(name, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			charge := act{name: "charge", keyed: true, book: b}
			pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
				return workflow.Do(ctx, "charge", charge, in)
			})
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if c.child {
					return workflow.Call(ctx, "pay", pay, in)
				}
				return workflow.Do(ctx, "charge", charge, in)
			})
			store := newStore()
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
				t.Fatal(err)
			}
			plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
			if err != nil || len(plan.Effects) != 1 || plan.Effects[0].Key != c.right {
				t.Fatalf("setting: the plan is %+v (%v), want one effect %s", plan.Effects, err, c.right)
			}
			if plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge), undo.Skip(c.right)); err != nil || len(plan.Effects) != 0 {
				t.Fatalf("setting: with the right name skipped the plan is %+v (%v), want nothing", plan.Effects, err)
			}

			_, err = undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip(c.skip))
			if got := b.list(); len(got) != 0 {
				t.Errorf("Skip(%q): given back a second time: %v", c.skip, got)
			}
			if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), c.skip) {
				t.Errorf("Skip(%q): %v, want ErrMisuse that names it", c.skip, err)
			}
		})
	}
}

// Attempt 1 charges. A reset makes the charge again under the same key, so there is one
// payment, and the run page shows two calls of it: a1/charge#0 and charge#0. A person gave
// it back by hand and names it by the call of attempt 1. Undo must not give it back again.
func TestSkipByTheNameOfAnOlderTryOfTheSameCharge(t *testing.T) {
	for _, skip := range []string{"charge#0", "a1/charge#0"} { // the first is the setting: it works
		t.Run(skip, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			keys := map[string]bool{}
			calls := 0
			charge := act{name: "charge", keyed: true, book: b, runs: &calls}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				return workflow.Run(ctx, "courier", func(context.Context) (string, error) { return "", errors.New("courier gone") }, workflow.ReadOnly())
			})
			store := newStore()
			run := func(more ...workflow.InlineOption) {
				if _, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("order-1"))...); err == nil {
					t.Fatal("setting: the courier came")
				}
			}
			run()
			run(workflow.ResetFrom("charge#0"))
			v, err := store.View(ctx, "order-1")
			if err != nil || calls != 2 || len(v.Past) != 1 {
				t.Fatalf("setting: %d calls, %d old attempts, %v", calls, len(v.Past), err)
			}
			for _, r := range v.Records {
				if r.Key == "charge#0" {
					keys[v.SentKey(r)] = true
				}
			}
			for _, r := range v.Past[0].Records {
				if r.Key == "charge#0" {
					keys[v.Past[0].SentKey(r)] = true
				}
			}
			if len(keys) != 1 {
				t.Fatalf("setting: the two calls went out under %v, want one key", keys)
			}

			res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip(skip))
			if got := b.list(); err != nil || len(got) != 0 || len(res.Undone) != 0 {
				t.Errorf("Skip(%q): given back a second time: %v (undone %v, %v)", skip, got, res.Undone, err)
			}
		})
	}
}
