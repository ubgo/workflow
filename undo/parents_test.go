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

// A child run undone alone keeps its parent's saga link: what the parent's
// compensation of the Call already refunded is not refunded again, and a
// child whose Call nothing compensated is undone.
func TestUndoOfAChildKeepsItsParentsCompensation(t *testing.T) {
	ctx := context.Background()
	for _, compensate := range []bool{true, false} {
		b := &book{}
		charge := act{name: "charge", keyed: true, book: b}
		refund := act{name: "refund", keyed: true}
		pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "charge", charge, in)
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
				return "", err
			}
			if compensate {
				ref, _ := workflow.LastCall(ctx)
				if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
					return "", err
				}
			}
			return "", workflow.Permanent(errors.New("no carrier"))
		})
		store := newStore()
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
			t.Fatal("the run did not fail")
		}
		v, err := store.View(ctx, "order-1")
		if err != nil || len(v.Children) != 1 {
			t.Fatalf("children %v %v", v.Children, err)
		}
		child := v.Children[0].Run
		var res undo.Result
		if !compensate {
			// A parent that has not stopped may still compensate it.
			if _, err := undo.Run(ctx, waitingChild{store, "order-1"}, child, actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "under run order-1") || len(b.list()) != 0 {
				t.Fatalf("a child of a waiting parent: %v, book %v", err, b.list())
			}
			// A parent that moves while its child is undone stops the undo.
			moved := false
			charge.undoFail = func() error { moved = true; return nil }
			res, err = undo.Run(ctx, movingChild{store, "order-1", &moved}, child, actions(t, charge))
		} else {
			res, err = undo.Run(ctx, store, child, actions(t, charge))
		}
		if compensate {
			if !errors.Is(err, workflow.ErrMisuse) || len(b.list()) != 0 {
				t.Fatalf("a child its parent compensated: %v %v, book %v", res, err, b.list())
			}
			continue
		}
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "order-1 changed") || len(b.list()) != 1 {
			t.Fatalf("a parent that moved mid-undo: %v %v, book %v", res, err, b.list())
		}
		if res, err := undo.Run(ctx, store, child, actions(t, charge)); err != nil || len(b.list()) != 1 {
			t.Fatalf("a child nothing compensated: %v %v, book %v", res, err, b.list())
		}
	}
}

// A grandchild undone alone keeps the saga link of every run above it.
func TestUndoOfAGrandchildKeepsItsAncestorsCompensation(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true}
	card := workflow.Define("card", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Call(ctx, "card", card, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no carrier"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the run did not fail")
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	pv, err := store.View(ctx, v.Children[0].Run)
	if err != nil || len(pv.Children) != 1 {
		t.Fatalf("grandchildren %v %v", pv.Children, err)
	}
	res, err := undo.Run(ctx, store, pv.Children[0].Run, actions(t, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "order-1") || len(b.list()) != 0 {
		t.Fatalf("a grandchild its grandparent compensated: %v %v, book %v", res, err, b.list())
	}
	// An ancestor that has not stopped is refused too.
	if _, err := undo.Run(ctx, waitingChild{store, "order-1"}, v.Children[0].Run, actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("under a waiting run: %v", err)
	}
}

// A run that a compensating Call started is the compensation: it is not undone
// alone either.
func TestUndoRefusesACompensatingRunAlone(t *testing.T) {
	order, back := ended("order", did("order", "charge", "done", 1)), ended("back", did("back", "charge", "done", 1))
	calls(&order, "back", &back, 2)
	order.Records[1].Compensates = "charge#0"
	_, err := undo.Plan(context.Background(), views{runs: map[journal.RunID]journal.View{"order": order, "back": back}}, "back", actions(t, act{name: "charge", keyed: true, book: &book{}}))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "under a compensation run order made at back#0") {
		t.Fatalf("got %v", err)
	}
}
