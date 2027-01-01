package undo_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/undo"
)

// forget removes the folder of a run, as docs/concepts/inline.md says to forget one.
func forget(t *testing.T, dir string, run workflow.RunID) {
	t.Helper()
	folder := filepath.Join(dir, string(run))
	if _, err := os.Stat(folder); err != nil {
		t.Fatalf("setting: the run has no folder of its name: %v", err)
	}
	if err := os.RemoveAll(folder); err != nil {
		t.Fatal(err)
	}
}

// A run is undone and its folder removed. The same id then begins a new run, which
// charges again. The undo of the new run must give back the new charge, and not take the
// undo run of the old one for its own.
func TestANewRunWithAnOldIDIsGivenBack(t *testing.T) {
	for _, keyed := range []bool{true, false} {
		t.Run(map[bool]string{true: "keyed", false: "unkeyed"}[keyed], func(t *testing.T) {
			ctx, dir, runs, b := context.Background(), t.TempDir(), 0, &book{}
			charge := act{name: "charge", keyed: keyed, book: b, runs: &runs}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				return workflow.Do(ctx, "charge", charge, in)
			})
			store := filestore.Dir(dir)
			order := func() string {
				t.Helper()
				if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
					t.Fatal(err)
				}
				v, err := store.View(ctx, "order-1")
				if err != nil {
					t.Fatal(err)
				}
				return v.Instance
			}

			first := order()
			if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil {
				t.Fatal(err)
			}
			if runs != 1 || len(b.list()) != 1 {
				t.Fatalf("setting: %d charges and %v given back, want one of each", runs, b.list())
			}
			forget(t, dir, "order-1")
			store = filestore.Dir(dir) // the next start of the program
			if second := order(); second == first || runs != 2 {
				t.Fatalf("setting: instance %s then %s, %d charges: want a new run that charged again", first, second, runs)
			}

			plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
			if err != nil {
				t.Fatal(err)
			}
			if len(plan.Effects) != 1 || plan.Effects[0].Undone {
				t.Errorf("the plan says %+v: the second charge was never given back", plan.Effects)
			}
			done, err := undo.Run(ctx, store, "order-1", actions(t, charge))
			if err != nil {
				t.Fatal(err)
			}
			if got := b.list(); len(got) != 2 {
				t.Errorf("Run says undone: %v, but of %d charges only %v was given back", done.Undone, runs, got)
			}
		})
	}
}

// A parent gave back the Call of its child, and its folder was removed. Another run has
// its id now. It says nothing about the old child, so the undo of that child must refuse,
// as it does while no run has the id.
func TestAChildWhoseParentsIDWasUsedAgain(t *testing.T) {
	ctx, dir, b := context.Background(), t.TempDir(), &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true, book: b}
	child := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	refunds := 0
	refund.runs = &refunds
	parent := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if in == "small" {
			return workflow.Do(ctx, "look", readOnly{}, in)
		}
		if _, err := workflow.Call(ctx, "pay", child, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		return workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in)
	})
	store := filestore.Dir(dir)
	if _, err := workflow.RunInline(ctx, parent, "big", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 || refunds != 1 {
		t.Fatalf("setting: %v, children %v, %d refunds: want one child and one refund", err, v.Children, refunds)
	}
	pay := v.Children[0].Run

	// While the true parent is there, nothing is left to give back.
	if _, err := undo.Run(ctx, store, pay, actions(t, charge)); err != nil {
		t.Logf("with its parent: %v", err)
	}
	if got := b.list(); len(got) != 0 {
		t.Fatalf("setting: %v given back while the parent was there", got)
	}
	forget(t, dir, "order-1")
	store = filestore.Dir(dir)
	if _, err := undo.Run(ctx, store, pay, actions(t, charge)); err == nil {
		t.Fatal("setting: the undo of a child whose parent is gone did not refuse")
	}
	if _, err := workflow.RunInline(ctx, parent, "small", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}

	done, err := undo.Run(ctx, store, pay, actions(t, charge))
	if err == nil {
		t.Errorf("undone %v: the parent had given this charge back already", done.Undone)
	}
	if got := b.list(); slices.Contains(got, "charge:big=charge(big)") {
		t.Errorf("given back a second time: %v", got)
	}
}
